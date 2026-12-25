// Package dfs is ticksim's access to datafeedfs: where the files are, whether they are cached, pulling the missing
// ones through datafeedfs, and reading stream parquet files into normalized events (requirements DATA-*, EVT-*).
package dfs

import (
	"bufio"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Config says where datafeedfs is (DATA-6) or which local directory to use instead (DATA-7).
type Config struct {
	Mount      string // datafeedfs mount point
	ConfigFile string // datafeedfs config.toml (for prefetch, the cache dir and max_parallel)
	Bin        string // datafeedfs-go binary
	Feed       string // per-venue feed name; empty for the anonymous feed
	Data       string // when set: a local directory with the stream/SYMBOL/DAY.parquet layout; no pulls
	StateDir   string // where ticksim writes the logs of the pulls it starts
}

// Environment variables that override the defaults (DATA-6).
const (
	EnvDir    = "TICKSIM_DFS_DIR" // the datafeedfs directory: mount, config and binary default under it
	EnvMount  = "TICKSIM_DFS_MOUNT"
	EnvConfig = "TICKSIM_DFS_CONFIG"
	EnvBin    = "TICKSIM_DFS_BIN"
	EnvFeed   = "TICKSIM_DFS_FEED"
	EnvData   = "TICKSIM_DATA"
)

// DefaultConfig is the layout under ~/datafeedfs (or $TICKSIM_DFS_DIR), overridden by the environment.
func DefaultConfig() Config {
	return ConfigFrom(os.Getenv)
}

// ConfigFrom builds the defaults and applies the environment read through getenv.
func ConfigFrom(getenv func(string) string) Config {
	home := getenv("HOME")
	base := filepath.Join(home, "datafeedfs")
	if d := getenv(EnvDir); d != "" {
		base = d
	}
	c := Config{
		Mount:      filepath.Join(base, "mnt"),
		ConfigFile: filepath.Join(base, "config.toml"),
		Bin:        filepath.Join(base, "datafeedfs-go"),
		StateDir:   filepath.Join(home, ".cache", "ticksim"),
	}
	set := func(dst *string, name string) {
		if v := getenv(name); v != "" {
			*dst = v
		}
	}
	set(&c.Mount, EnvMount)
	set(&c.ConfigFile, EnvConfig)
	set(&c.Bin, EnvBin)
	set(&c.Feed, EnvFeed)
	set(&c.Data, EnvData)
	return c
}

// Local reports whether the configuration reads a local directory instead of datafeedfs.
func (c Config) Local() bool { return c.Data != "" }

func (c Config) root() string {
	r := c.Mount
	if c.Local() {
		r = c.Data
	}
	if c.Feed != "" {
		r = filepath.Join(r, c.Feed)
	}
	return r
}

// StreamDir is the directory of the stream files of one symbol.
func (c Config) StreamDir(symbol string) string { return filepath.Join(c.root(), "stream", symbol) }

// StreamPath is the stream parquet file of one symbol and day (YYYY-MM-DD).
func (c Config) StreamPath(symbol, day string) string {
	return filepath.Join(c.StreamDir(symbol), day+".parquet")
}

// TickPath is the tick parquet file of one symbol and day, used by the cross-check of the rebuilt book.
func (c Config) TickPath(symbol, day string) string {
	return filepath.Join(c.root(), "tick", symbol, day+".parquet")
}

// StatusPath is the datafeedfs status file (running, pending and failed passes).
func (c Config) StatusPath() string { return filepath.Join(c.Mount, ".status") }

// DFSSettings are the few datafeedfs config.toml values ticksim needs.
type DFSSettings struct {
	CacheDir    string
	MaxParallel int
}

// ReadDFSSettings reads [cache] dir and [extract] max_parallel from the datafeedfs config.toml. It is a minimal
// line reader, not a TOML parser: datafeedfs writes these as simple `key = value` lines.
func ReadDFSSettings(path string) (DFSSettings, error) {
	s := DFSSettings{MaxParallel: 2}
	f, err := os.Open(path)
	if err != nil {
		return s, err
	}
	defer f.Close()
	section := ""
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if i := strings.Index(line, "#"); i >= 0 {
			line = strings.TrimSpace(line[:i])
		}
		if strings.HasPrefix(line, "[") {
			section = strings.Trim(line, "[] ")
			continue
		}
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key, val = strings.TrimSpace(key), strings.Trim(strings.TrimSpace(val), `"`)
		switch {
		case section == "cache" && key == "dir":
			if strings.HasPrefix(val, "~/") {
				home, _ := os.UserHomeDir()
				val = filepath.Join(home, val[2:])
			} else if !filepath.IsAbs(val) {
				val = filepath.Join(filepath.Dir(path), val)
			}
			s.CacheDir = val
		case section == "extract" && key == "max_parallel":
			if n, err := strconv.Atoi(val); err == nil && n > 0 {
				s.MaxParallel = n
			}
		}
	}
	return s, sc.Err()
}
