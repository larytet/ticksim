package dfs

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
)

// PullMode says what to do with files that are not cached (DATA-4).
type PullMode string

const (
	PullBlock PullMode = "block" // pull and wait (default)
	PullAsync PullMode = "async" // start the pull and return a pending MissingError
	PullNever PullMode = "never" // return a MissingError
)

// ParsePullMode checks a --pull value.
func ParsePullMode(s string) (PullMode, error) {
	switch m := PullMode(s); m {
	case PullBlock, PullAsync, PullNever:
		return m, nil
	}
	return "", fmt.Errorf("--pull must be block, async or never, not %q", s)
}

// Plan groups missing keys into one pass per day, the symbols of each day sorted and unique.
// A pass over a day costs the same for one symbol or a thousand, so a day is never pulled twice (DATA-4).
func Plan(missing []Key) (days []string, symbols map[string][]string) {
	symbols = map[string][]string{}
	seen := map[Key]bool{}
	for _, k := range missing {
		if seen[k] {
			continue
		}
		seen[k] = true
		symbols[k.Day] = append(symbols[k.Day], k.Symbol)
	}
	for d := range symbols {
		days = append(days, d)
		sort.Strings(symbols[d])
	}
	sort.Strings(days)
	return days, symbols
}

// Runner starts a command. Tests replace it with a fake datafeedfs-go.
type Runner interface {
	// Run runs the command to completion, its output appended to logPath.
	Run(ctx context.Context, logPath, name string, args ...string) error
	// Start starts the command detached from ticksim, its output appended to logPath.
	Start(logPath, name string, args ...string) error
}

// ExecRunner runs real processes.
type ExecRunner struct{}

func openLog(path string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	return os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
}

func (ExecRunner) Run(ctx context.Context, logPath, name string, args ...string) error {
	log, err := openLog(logPath)
	if err != nil {
		return err
	}
	defer log.Close()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout, cmd.Stderr = log, log
	cmd.Env = append(os.Environ(), "PATH="+filepath.Dir(name)+":"+os.Getenv("PATH")) // the parser calls datafeedfs-go ingest
	return cmd.Run()
}

func (ExecRunner) Start(logPath, name string, args ...string) error {
	log, err := openLog(logPath)
	if err != nil {
		return err
	}
	defer log.Close()
	cmd := exec.Command(name, args...)
	cmd.Stdout, cmd.Stderr = log, log
	cmd.Env = append(os.Environ(), "PATH="+filepath.Dir(name)+":"+os.Getenv("PATH"))
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true} // survives ticksim
	if err := cmd.Start(); err != nil {
		return err
	}
	return cmd.Process.Release()
}

// PullError is a failed datafeedfs pass. ticksim never retries it on its own (DATA-4).
type PullError struct {
	Day     string
	Symbols []string
	Log     string // ticksim's log of the prefetch command
	Err     error
}

func (e *PullError) Error() string {
	return fmt.Sprintf("datafeedfs pull of stream %s for %s failed: %v (log: %s; datafeedfs pass logs are under its cache dir, _logs/%s-*.log)",
		e.Day, strings.Join(e.Symbols, ","), e.Err, e.Log, e.Day)
}

// Puller ensures that stream files are cached, pulling the missing ones through datafeedfs.
type Puller struct {
	Config      Config
	Mode        PullMode
	Runner      Runner
	MaxParallel int                           // passes at once; 0 reads [extract] max_parallel from the datafeedfs config
	Progress    func(format string, a ...any) // optional
}

func (p *Puller) logf(format string, a ...any) {
	if p.Progress != nil {
		p.Progress(format, a...)
	}
}

func (p *Puller) prefetchArgs(day string, symbols []string) []string {
	args := []string{"prefetch", "--kind", "stream"}
	if p.Config.Feed != "" {
		args = append(args, "--feed", p.Config.Feed)
	}
	args = append(args, p.Config.ConfigFile, day)
	return append(args, symbols...)
}

func (p *Puller) logPath(day string) string {
	return filepath.Join(p.Config.StateDir, "pull-stream-"+day+".log")
}

// Ensure makes sure every key is cached. It returns nil when all are, after pulling in Block mode.
// In Async mode it starts the pulls and returns a pending *MissingError; in Never mode a *MissingError.
// A local directory never pulls.
func (p *Puller) Ensure(ctx context.Context, keys []Key) error {
	missing, err := p.Config.Missing(keys)
	if err != nil || len(missing) == 0 {
		return err
	}
	if p.Config.Local() || p.Mode == PullNever {
		return &MissingError{Keys: missing}
	}
	runner := p.Runner
	if runner == nil {
		runner = ExecRunner{}
	}
	days, symbols := Plan(missing)
	if p.Mode == PullAsync {
		for _, d := range days {
			p.logf("starting datafeedfs pull: stream %s %s\n", d, strings.Join(symbols[d], " "))
			if err := runner.Start(p.logPath(d), p.Config.Bin, p.prefetchArgs(d, symbols[d])...); err != nil {
				return &PullError{Day: d, Symbols: symbols[d], Log: p.logPath(d), Err: err}
			}
		}
		return &MissingError{Keys: missing, Pending: true}
	}

	parallel := p.MaxParallel
	if parallel <= 0 {
		parallel = 2
		if s, err := ReadDFSSettings(p.Config.ConfigFile); err == nil {
			parallel = s.MaxParallel
		}
	}
	sem := make(chan struct{}, parallel)
	errs := make([]error, len(days))
	var wg sync.WaitGroup
	for i, d := range days {
		wg.Add(1)
		go func(i int, d string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			p.logf("pulling through datafeedfs (one pass over the day, can take one to two hours): stream %s %s\n", d, strings.Join(symbols[d], " "))
			err := runner.Run(ctx, p.logPath(d), p.Config.Bin, p.prefetchArgs(d, symbols[d])...)
			if err == nil {
				err = p.failedInStatus(d)
			}
			if err != nil {
				errs[i] = &PullError{Day: d, Symbols: symbols[d], Log: p.logPath(d), Err: err}
				return
			}
			p.logf("pulled stream %s\n", d)
		}(i, d)
	}
	wg.Wait()
	for _, e := range errs {
		if e != nil {
			return e
		}
	}
	// a pass that ends without error but leaves files uncached is a failure too
	still, err := p.Config.Missing(missing)
	if err != nil {
		return err
	}
	if len(still) > 0 {
		d := still[0].Day
		return &PullError{Day: d, Symbols: symbols[d], Log: p.logPath(d), Err: fmt.Errorf("pass ended but %d file(s) are still not cached", len(still))}
	}
	return nil
}

// failedInStatus reports a failure that datafeedfs lists in /.status for a stream pass of the day.
func (p *Puller) failedInStatus(day string) error {
	b, err := os.ReadFile(p.Config.StatusPath())
	if err != nil {
		return nil // the status file is optional (prefetch without a mount)
	}
	var st struct {
		Failed map[string]any `json:"failed"`
	}
	if json.Unmarshal(b, &st) != nil {
		return nil
	}
	for k, v := range st.Failed {
		if strings.Contains(k, day) && strings.Contains(k, "stream") {
			return fmt.Errorf("datafeedfs status lists the pass as failed: %v", v)
		}
	}
	return nil
}
