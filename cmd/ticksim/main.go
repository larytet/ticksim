// Command ticksim replays recorded order-level exchange data from datafeedfs and simulates our orders in that book.
// See docs/requirements.md.
package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
	"time"
	_ "time/tzdata"

	"github.com/larytet/ticksim/book"
	"github.com/larytet/ticksim/dfs"
	"github.com/larytet/ticksim/empirical"
	"github.com/larytet/ticksim/event"
	"github.com/larytet/ticksim/overlay"
	simrun "github.com/larytet/ticksim/run"
	"github.com/larytet/ticksim/sample"
	_ "github.com/larytet/ticksim/strategies"
	"github.com/larytet/ticksim/strategy"
	"github.com/larytet/ticksim/validate"
)

const version = "0.1.0"

const usage = `usage: ticksim COMMAND ARGS [flags]

commands:
  version
  symbols                          symbols in the stream tree (no file is opened)
  days SYMBOL                      days of a symbol and whether each is cached (no file is opened)
  pull DAY SYMBOL...               make sure the stream files are cached, pulling the missing ones in datafeedfs
  integrity DAY SYMBOL...          rebuild the book and print the integrity report of each symbol
  integrity --ref FILE             the same for every "DAY SYMBOL..." line of FILE
  sample --out DIR DAY SYMBOL      cut a few milliseconds of a day into DIR/stream/SYMBOL/DAY.parquet
  empirical --out DIR DAY SYMBOL... the fate of every real order: DIR/SYMBOL/DAY/*.parquet and a summary
  shadow DAY SYMBOL...             clones just behind and ahead of sampled real orders must fill as the real order
                                   says (VAL-2, VAL-3); exit 1 on any mismatch not explained by an execution
                                   out of queue order in the recorded data
  run STRATEGY DAY SYMBOL...       run a strategy over the symbols of one day merged by time; three variants (OUT-4):
                                   pessimistic, point, optimistic; DIR/STRATEGY/DAY/{fills,orders,summary}.parquet
  strategies                       the registered strategies
  gate DAY SYMBOL...               replay against matched curves where a real order is in our place (VAL-7): the
                                   gate for the analog model; the verdict is printed, exit 0 either way

flags (anywhere: before or after the command and its arguments; "--" ends the flags):
                     (env TICKSIM_DFS_DIR: the datafeedfs directory, default ~/datafeedfs; the next three
                     default under it)
  --mount DIR        datafeedfs mount            (env TICKSIM_DFS_MOUNT, default DIR/mnt)
  --dfs-config FILE  datafeedfs config.toml      (env TICKSIM_DFS_CONFIG)
  --dfs-bin FILE     datafeedfs-go binary        (env TICKSIM_DFS_BIN)
  --feed NAME        datafeedfs feed (venue)     (env TICKSIM_DFS_FEED)
  --data DIR         local stream/SYMBOL/DAY.parquet tree instead of datafeedfs; no pulls (env TICKSIM_DATA)
  --pull MODE        block (default), async or never: what to do with files not in the datafeedfs cache
  --ref FILE         reference days file
  -j N               symbols and days processed in parallel (default: number of CPUs)
  --cpuprofile FILE  write a CPU profile
  --timing           integrity: also repeat read and rebuild for 2 s and print events/s on stderr
  --at TIME          sample: window start, HH:MM:SS[.fffffffff] New York time, or "start" (default: the
                     first message of the day, so the whole book is seen from empty)
  --ms N             sample: window length in milliseconds (default 5)
  --out DIR          sample, empirical: output directory
  --fraction X       shadow, gate: share of the real orders sampled (default 0.1)
  --param K=V,...    run: strategy parameters
  --latency D,O,C    run: decide, order and cancel latency (default 0,20us,20us)
  --group S:G,...    run: symbols netted together for inventory
  --rebate X         empirical, run: maker rebate, dollars per share (default 0.0020)
  --take-fee X       run: fee of taking orders, dollars per share (default 0.0030)
  --min-rest LIST    empirical: late-entry times for the fill curves, e.g. 20us,100us (0 is always included)
`

// exit statuses
const (
	exitOK      = 0
	exitError   = 1
	exitUsage   = 2
	exitPending = 3 // --pull=async started pulls that are not finished
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

type options struct {
	cfg     dfs.Config
	pull    dfs.PullMode
	ref     string
	timing  bool
	at      string
	ms      float64
	out     string
	minRest string
	cpuProf string
	rebate  float64
	frac    float64
	param   string
	latency string
	group   string
	takeFee float64
	jobs    int
	args    []string
}

func parse(name string, args []string, getenv func(string) string, stderr io.Writer) (*options, error) {
	o := &options{cfg: dfs.ConfigFrom(getenv)}
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.cfg.Mount, "mount", o.cfg.Mount, "")
	fs.StringVar(&o.cfg.ConfigFile, "dfs-config", o.cfg.ConfigFile, "")
	fs.StringVar(&o.cfg.Bin, "dfs-bin", o.cfg.Bin, "")
	fs.StringVar(&o.cfg.Feed, "feed", o.cfg.Feed, "")
	fs.StringVar(&o.cfg.Data, "data", o.cfg.Data, "")
	pull := fs.String("pull", string(dfs.PullBlock), "")
	fs.StringVar(&o.ref, "ref", "", "")
	fs.BoolVar(&o.timing, "timing", false, "")
	fs.StringVar(&o.at, "at", "start", "")
	fs.Float64Var(&o.ms, "ms", 5, "")
	fs.StringVar(&o.out, "out", "", "")
	fs.StringVar(&o.minRest, "min-rest", "", "")
	fs.StringVar(&o.cpuProf, "cpuprofile", "", "")
	fs.Float64Var(&o.rebate, "rebate", 0.0020, "")
	fs.Float64Var(&o.frac, "fraction", 0.1, "")
	fs.StringVar(&o.param, "param", "", "")
	fs.StringVar(&o.latency, "latency", "0,20us,20us", "")
	fs.StringVar(&o.group, "group", "", "")
	fs.Float64Var(&o.takeFee, "take-fee", 0.0030, "")
	fs.IntVar(&o.jobs, "j", runtime.NumCPU(), "")
	fs.Usage = func() { fmt.Fprint(stderr, usage) }
	// flags may come anywhere: the standard flag package stops at the first argument, so parse again after each one
	rest := args
	for {
		if err := fs.Parse(rest); err != nil {
			return nil, err
		}
		rest = fs.Args()
		if len(rest) == 0 {
			break
		}
		if len(args) > len(rest) && args[len(args)-len(rest)-1] == "--" {
			o.args = append(o.args, rest...)
			break
		}
		o.args = append(o.args, rest[0])
		rest = rest[1:]
	}
	var err error
	if o.pull, err = dfs.ParsePullMode(*pull); err != nil {
		return nil, err
	}
	return o, nil
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return runEnv(ctx, args, os.Getenv, stdout, stderr)
}

func runEnv(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		fmt.Fprint(stdout, usage)
		return exitOK
	}
	o, err := parse("ticksim", args, getenv, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		fmt.Fprintln(stderr, "ticksim:", err)
		return exitUsage
	}
	if len(o.args) == 0 {
		fmt.Fprint(stderr, usage)
		return exitUsage
	}
	cmd := o.args[0]
	o.args = o.args[1:]
	if cmd == "version" {
		fmt.Fprintln(stdout, "ticksim", version)
		return exitOK
	}
	if o.cpuProf != "" {
		f, err := os.Create(o.cpuProf)
		if err != nil {
			fmt.Fprintln(stderr, "ticksim:", err)
			return exitError
		}
		defer f.Close()
		if err := pprof.StartCPUProfile(f); err != nil {
			fmt.Fprintln(stderr, "ticksim:", err)
			return exitError
		}
		defer pprof.StopCPUProfile()
	}
	switch cmd {
	case "symbols":
		err = cmdSymbols(o, stdout)
	case "days":
		err = cmdDays(o, stdout)
	case "pull":
		err = cmdPull(ctx, o, stderr)
	case "integrity":
		err = cmdIntegrity(ctx, o, stdout, stderr)
	case "sample":
		err = cmdSample(ctx, o, stdout, stderr)
	case "empirical":
		err = cmdEmpirical(ctx, o, stdout, stderr)
	case "shadow":
		err = cmdShadow(ctx, o, stdout, stderr)
	case "run":
		err = cmdRun(ctx, o, stdout, stderr)
	case "strategies":
		for _, l := range strategy.List() {
			fmt.Fprintln(stdout, l)
		}
	case "gate":
		err = cmdGate(ctx, o, stdout, stderr)
	default:
		fmt.Fprintf(stderr, "ticksim: unknown command %q\n%s", cmd, usage)
		return exitUsage
	}
	return exitCode(err, stderr)
}

type usageError string

func (e usageError) Error() string { return string(e) }

func exitCode(err error, stderr io.Writer) int {
	if err == nil {
		return exitOK
	}
	fmt.Fprintln(stderr, "ticksim:", err)
	var ue usageError
	var me *dfs.MissingError
	switch {
	case errors.As(err, &ue):
		fmt.Fprint(stderr, usage)
		return exitUsage
	case errors.As(err, &me) && me.Pending:
		return exitPending
	}
	return exitError
}

func cmdSymbols(o *options, w io.Writer) error {
	syms, err := o.cfg.Symbols()
	if err != nil {
		return err
	}
	for _, s := range syms {
		fmt.Fprintln(w, s)
	}
	return nil
}

func cmdDays(o *options, w io.Writer) error {
	if len(o.args) != 1 {
		return usageError("days takes one SYMBOL")
	}
	days, err := o.cfg.Days(o.args[0])
	if err != nil {
		return err
	}
	for _, d := range days {
		state := "not cached"
		if d.Cached {
			state = fmt.Sprintf("cached %d bytes", d.Size)
		}
		fmt.Fprintf(w, "%s %s\n", d.Day, state)
	}
	return nil
}

// keys reads DAY SYMBOL... from the arguments, or every line of the --ref file.
func keys(o *options) ([]dfs.Key, error) {
	var lines [][]string
	if o.ref != "" {
		b, err := os.ReadFile(o.ref)
		if err != nil {
			return nil, err
		}
		sc := bufio.NewScanner(bytes.NewReader(b))
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			lines = append(lines, strings.Fields(line))
		}
	}
	if len(o.args) > 0 {
		lines = append(lines, o.args)
	}
	var out []dfs.Key
	for _, f := range lines {
		if len(f) < 2 {
			return nil, usageError("expected DAY SYMBOL...")
		}
		if _, err := time.Parse("2006-01-02", f[0]); err != nil {
			return nil, usageError(fmt.Sprintf("bad day %q: want YYYY-MM-DD", f[0]))
		}
		for _, s := range f[1:] {
			out = append(out, dfs.Key{Symbol: s, Day: f[0]})
		}
	}
	if len(out) == 0 {
		return nil, usageError("expected DAY SYMBOL... or --ref FILE")
	}
	return out, nil
}

func (o *options) puller(stderr io.Writer) *dfs.Puller {
	return &dfs.Puller{Config: o.cfg, Mode: o.pull, Progress: func(f string, a ...any) { fmt.Fprintf(stderr, f, a...) }}
}

func cmdPull(ctx context.Context, o *options, stderr io.Writer) error {
	ks, err := keys(o)
	if err != nil {
		return err
	}
	return o.puller(stderr).Ensure(ctx, ks)
}

// integrity rebuilds the book of one symbol and day and returns its report.
func integrity(cfg dfs.Config, cacheDir string, k dfs.Key) (*book.Report, error) {
	b := book.New()
	// the book is rebuilt row group by row group while the later groups are still being decoded (PERF-5)
	_, err := dfs.ReadStreamEach(cfg.StreamPath(k.Symbol, k.Day), func(part []event.Event) error {
		for i := range part {
			b.Apply(&part[i])
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	r := b.Finish()
	r.Symbol, r.Day = k.Symbol, k.Day
	if cacheDir != "" {
		if pr, err := dfs.ReadPassResult(cacheDir, k.Day); err == nil && pr.Found {
			r.PassChecked, r.PassSeqGaps, r.PassDuplicates, r.PassLogs = true, pr.SeqGaps, pr.Duplicates, pr.Logs
		}
	}
	return r, nil
}

func cmdIntegrity(ctx context.Context, o *options, stdout, stderr io.Writer) error {
	ks, err := keys(o)
	if err != nil {
		return err
	}
	if err := o.puller(stderr).Ensure(ctx, ks); err != nil {
		return err
	}
	cacheDir := ""
	if !o.cfg.Local() {
		if s, err := dfs.ReadDFSSettings(o.cfg.ConfigFile); err == nil {
			cacheDir = s.CacheDir
		}
	}
	reports := make([]*book.Report, len(ks))
	errs := make([]error, len(ks))
	sem := make(chan struct{}, max(1, o.jobs))
	var wg sync.WaitGroup
	for i, k := range ks {
		wg.Add(1)
		go func(i int, k dfs.Key) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			reports[i], errs[i] = integrity(o.cfg, cacheDir, k)
		}(i, k)
	}
	wg.Wait()
	unusable := 0
	for i := range ks {
		if errs[i] != nil {
			return fmt.Errorf("%s: %w", ks[i], errs[i])
		}
		reports[i].Write(stdout)
		if ok, _ := reports[i].Usable(); !ok {
			unusable++
		}
	}
	if o.timing {
		for _, k := range ks {
			if err := timing(o.cfg, k, stderr); err != nil {
				return err
			}
		}
	}
	if unusable > 0 {
		return fmt.Errorf("%d of %d symbol-days unusable", unusable, len(ks))
	}
	return nil
}

// timingMin is how long --timing repeats the read and the rebuild (CI-5).
const timingMin = 2 * time.Second

// timing repeats read and rebuild of one symbol and day for at least timingMin and prints events per second on
// stderr, so that stdout stays deterministic (C-3).
func timing(cfg dfs.Config, k dfs.Key, stderr io.Writer) error {
	var events, runs int64
	start := time.Now()
	for time.Since(start) < timingMin {
		b := book.New()
		evs, err := dfs.ReadStreamEach(cfg.StreamPath(k.Symbol, k.Day), func(part []event.Event) error {
			for i := range part {
				b.Apply(&part[i])
			}
			return nil
		})
		if err != nil {
			return err
		}
		b.Finish()
		events += int64(len(evs))
		runs++
	}
	el := time.Since(start)
	fmt.Fprintf(stderr, "timing %s %s: %d events x %d runs in %.2fs: %.0f events/s (GOMAXPROCS %d)\n",
		k.Symbol, k.Day, events/runs, runs, el.Seconds(), float64(events)/el.Seconds(), runtime.GOMAXPROCS(0))
	return nil
}

func cmdSample(ctx context.Context, o *options, stdout, stderr io.Writer) error {
	if len(o.args) != 2 || o.out == "" {
		return usageError("sample takes --out DIR DAY SYMBOL")
	}
	if o.ms <= 0 {
		return usageError("--ms must be positive")
	}
	k := dfs.Key{Day: o.args[0], Symbol: o.args[1]}
	day, err := time.ParseInLocation("2006-01-02", k.Day, newYork)
	if err != nil {
		return usageError(fmt.Sprintf("bad day %q: want YYYY-MM-DD", k.Day))
	}
	if err := o.puller(stderr).Ensure(ctx, []dfs.Key{k}); err != nil {
		return err
	}
	evs, err := dfs.ReadStream(o.cfg.StreamPath(k.Symbol, k.Day))
	if err != nil {
		return err
	}
	if len(evs) == 0 {
		return fmt.Errorf("%s: no messages that day", k)
	}
	from := evs[0].Ts
	if o.at != "start" {
		var at time.Time
		for _, layout := range []string{"15:04:05.999999999", "15:04:05"} {
			if at, err = time.Parse(layout, o.at); err == nil {
				break
			}
		}
		if err != nil {
			return usageError(fmt.Sprintf("bad --at %q: want HH:MM:SS[.fff] or start", o.at))
		}
		from = day.Add(time.Duration(at.Hour())*time.Hour + time.Duration(at.Minute())*time.Minute +
			time.Duration(at.Second())*time.Second + time.Duration(at.Nanosecond())).UnixNano()
	}
	to := from + int64(o.ms*float64(time.Millisecond))
	rows := sample.Cut(evs, from, to)
	path := dfs.Config{Data: o.out}.StreamPath(k.Symbol, k.Day)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if err := dfs.WriteStream(f, rows); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	snapshot := 0
	for _, r := range rows {
		if r.Timestamp < from {
			snapshot++
		}
	}
	fmt.Fprintf(stdout, "%s: %d rows (%d snapshot, %d in the window from %s for %g ms)\n", path, len(rows), snapshot,
		len(rows)-snapshot, time.Unix(0, from).In(newYork).Format("15:04:05.000000000"), o.ms)
	return nil
}

var newYork = func() *time.Location {
	l, err := time.LoadLocation("America/New_York")
	if err != nil {
		panic(err)
	}
	return l
}()

func cmdEmpirical(ctx context.Context, o *options, stdout, stderr io.Writer) error {
	if o.out == "" {
		return usageError("empirical needs --out DIR")
	}
	var rests []int64
	if o.minRest != "" {
		for _, f := range strings.Split(o.minRest, ",") {
			d, err := time.ParseDuration(strings.TrimSpace(f))
			if err != nil {
				return usageError(fmt.Sprintf("bad --min-rest %q: %v", f, err))
			}
			rests = append(rests, int64(d))
		}
	}
	ks, err := keys(o)
	if err != nil {
		return err
	}
	if err := o.puller(stderr).Ensure(ctx, ks); err != nil {
		return err
	}
	opt := empirical.Options{MinRests: rests, Rebate: o.rebate}
	results := make([]*empirical.Result, len(ks))
	dirs := make([]string, len(ks))
	errs := make([]error, len(ks))
	sem := make(chan struct{}, max(1, o.jobs))
	var wg sync.WaitGroup
	for i, k := range ks {
		wg.Add(1)
		go func(i int, k dfs.Key) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			tr := empirical.NewTracker()
			// the tracker follows the orders row group by row group while later groups are decoded (PERF-5)
			_, err := dfs.ReadStreamEach(o.cfg.StreamPath(k.Symbol, k.Day), func(part []event.Event) error {
				for j := range part {
					tr.Apply(&part[j])
				}
				return nil
			})
			if err != nil {
				errs[i] = err
				return
			}
			tr.Finish()
			results[i] = empirical.Finish(k.Symbol, k.Day, tr, opt)
			dirs[i], errs[i] = results[i].Write(o.out)
		}(i, k)
	}
	wg.Wait()
	for i := range ks {
		if errs[i] != nil {
			return fmt.Errorf("%s: %w", ks[i], errs[i])
		}
		results[i].Summary(stdout)
		fmt.Fprintf(stdout, "  tables: %s\n", dirs[i])
	}
	return nil
}

func cmdShadow(ctx context.Context, o *options, stdout, stderr io.Writer) error {
	ks, err := keys(o)
	if err != nil {
		return err
	}
	if err := o.puller(stderr).Ensure(ctx, ks); err != nil {
		return err
	}
	stats := make([]overlay.ShadowStats, len(ks))
	errs := make([]error, len(ks))
	sem := make(chan struct{}, max(1, o.jobs))
	var wg sync.WaitGroup
	for i, k := range ks {
		wg.Add(1)
		go func(i int, k dfs.Key) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			sh := overlay.NewShadower(o.frac)
			_, errs[i] = dfs.ReadStreamEach(o.cfg.StreamPath(k.Symbol, k.Day), func(part []event.Event) error {
				for j := range part {
					sh.Step(&part[j])
				}
				return nil
			})
			if errs[i] == nil {
				stats[i] = sh.Finish()
			}
		}(i, k)
	}
	wg.Wait()
	bad := 0
	for i, k := range ks {
		if errs[i] != nil {
			return fmt.Errorf("%s: %w", k, errs[i])
		}
		stats[i].Write(stdout, k.String())
		bad += stats[i].BackMismatch - stats[i].BackExplained + stats[i].FrontMismatch - stats[i].FrontExplained
	}
	if bad > 0 {
		return fmt.Errorf("%d unexplained shadow mismatches", bad)
	}
	return nil
}

func cmdGate(ctx context.Context, o *options, stdout, stderr io.Writer) error {
	ks, err := keys(o)
	if err != nil {
		return err
	}
	if err := o.puller(stderr).Ensure(ctx, ks); err != nil {
		return err
	}
	res := make([]validate.Val7Result, len(ks))
	errs := make([]error, len(ks))
	sem := make(chan struct{}, max(1, o.jobs))
	var wg sync.WaitGroup
	for i, k := range ks {
		wg.Add(1)
		go func(i int, k dfs.Key) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			v := validate.NewVal7(o.frac)
			_, errs[i] = dfs.ReadStreamEach(o.cfg.StreamPath(k.Symbol, k.Day), func(part []event.Event) error {
				for j := range part {
					v.Step(&part[j])
				}
				return nil
			})
			if errs[i] == nil {
				res[i] = v.Finish()
			}
		}(i, k)
	}
	wg.Wait()
	for i, k := range ks {
		if errs[i] != nil {
			return fmt.Errorf("%s: %w", k, errs[i])
		}
		res[i].Write(stdout, k.String())
	}
	return nil
}

// streamSource reads one symbol's day with pipelined decoding and serves its row groups as chunks.
func streamSource(path, symbol string) simrun.Source {
	ch := make(chan []event.Event, 4)
	errc := make(chan error, 1)
	go func() {
		_, err := dfs.ReadStreamEach(path, func(part []event.Event) error {
			ch <- part
			return nil
		})
		errc <- err
		close(ch)
	}()
	return simrun.Source{Symbol: symbol, Next: func() ([]event.Event, error) {
		for c := range ch {
			if len(c) > 0 {
				return c, nil
			}
		}
		select {
		case err := <-errc:
			errc <- err
			return nil, err
		default:
			return nil, nil
		}
	}}
}

func cmdRun(ctx context.Context, o *options, stdout, stderr io.Writer) error {
	if len(o.args) < 3 {
		return usageError("run needs STRATEGY DAY SYMBOL...")
	}
	name := o.args[0]
	f, ok := strategy.Lookup(name)
	if !ok {
		return usageError(fmt.Sprintf("no strategy %q; `ticksim strategies` lists them", name))
	}
	params, err := strategy.ParseParams(o.param)
	if err != nil {
		return usageError(err.Error())
	}
	var lat [3]int64
	parts := strings.Split(o.latency, ",")
	if len(parts) != 3 {
		return usageError("--latency wants decide,order,cancel")
	}
	for i, p := range parts {
		p = strings.TrimSpace(p)
		if p == "0" {
			continue
		}
		d, err := time.ParseDuration(p)
		if err != nil {
			return usageError(fmt.Sprintf("bad --latency %q: %v", p, err))
		}
		lat[i] = int64(d)
	}
	groups := map[string]string{}
	if o.group != "" {
		for _, sg := range strings.Split(o.group, ",") {
			s, g, ok := strings.Cut(sg, ":")
			if !ok {
				return usageError("--group wants SYMBOL:GROUP,...")
			}
			groups[strings.TrimSpace(s)] = strings.TrimSpace(g)
		}
	}
	day := o.args[1]
	ks := make([]dfs.Key, 0, len(o.args)-2)
	for _, s := range o.args[2:] {
		ks = append(ks, dfs.Key{Symbol: s, Day: day})
	}
	if err := o.puller(stderr).Ensure(ctx, ks); err != nil {
		return err
	}
	sources := make([]simrun.Source, len(ks))
	for i, k := range ks {
		sources[i] = streamSource(o.cfg.StreamPath(k.Symbol, k.Day), k.Symbol)
	}
	base := simrun.Config{
		Sim:    overlay.Config{Latency: overlay.Latency{Decide: lat[0], Order: lat[1], Cancel: lat[2]}, Rules: overlay.DefaultRules()},
		Fees:   simrun.Fees{Rebate: o.rebate, TakeFee: o.takeFee},
		Groups: groups,
	}
	res, err := simrun.Run(name, day, f, params, simrun.Range(base), sources)
	if err != nil {
		return err
	}
	res.WriteText(stdout)
	if o.out != "" {
		dir, err := res.Write(o.out)
		if err != nil {
			return err
		}
		fmt.Fprintf(stdout, "tables: %s\n", dir)
	}
	return nil
}
