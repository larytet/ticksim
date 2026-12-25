package dfs

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"sort"
	"strings"
)

// Key names one symbol and day.
type Key struct{ Symbol, Day string }

func (k Key) String() string { return k.Symbol + "/" + k.Day }

// Stat is os.Stat; tests replace it to prove that no file is opened (DATA-5).
var Stat = os.Stat

// Cached reports whether the stream file of a symbol and day is in the datafeedfs cache. It only stats the file:
// datafeedfs shows size 0 for a file that is not cached, and a stat never starts an extraction (DATA-3, DATA-5).
// In a local directory (DATA-7) a file that exists counts as cached.
func (c Config) Cached(k Key) (bool, error) {
	st, err := Stat(c.StreamPath(k.Symbol, k.Day))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if c.Local() {
		return true, nil
	}
	return st.Size() > 0, nil
}

// Missing returns the keys whose stream file is not cached, in the given order.
func (c Config) Missing(keys []Key) ([]Key, error) {
	var out []Key
	for _, k := range keys {
		ok, err := c.Cached(k)
		if err != nil {
			return nil, err
		}
		if !ok {
			out = append(out, k)
		}
	}
	return out, nil
}

// Symbols lists the symbols of the stream tree (a directory listing: no file is opened).
func (c Config) Symbols() ([]string, error) {
	entries, err := os.ReadDir(c.root() + "/stream")
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range entries {
		if e.IsDir() {
			out = append(out, e.Name())
		}
	}
	sort.Strings(out)
	return out, nil
}

// DayInfo is one day of a symbol and whether its stream file is cached.
type DayInfo struct {
	Day    string
	Cached bool
	Size   int64
}

// Days lists the days of one symbol with their cache state (a listing and stats: no file is opened).
func (c Config) Days(symbol string) ([]DayInfo, error) {
	entries, err := os.ReadDir(c.StreamDir(symbol))
	if err != nil {
		return nil, err
	}
	var out []DayInfo
	for _, e := range entries {
		day, ok := strings.CutSuffix(e.Name(), ".parquet")
		if !ok || e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			return nil, err
		}
		cached := info.Size() > 0 || c.Local()
		out = append(out, DayInfo{Day: day, Cached: cached, Size: info.Size()})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Day < out[j].Day })
	return out, nil
}

// MissingError lists files that are not cached when pulls are not allowed or still running.
type MissingError struct {
	Keys    []Key
	Pending bool // a pull was started and is still running (--pull=async)
}

func (e *MissingError) Error() string {
	names := make([]string, len(e.Keys))
	for i, k := range e.Keys {
		names[i] = k.String()
	}
	if e.Pending {
		return fmt.Sprintf("pull started in datafeedfs, not cached yet: %s", strings.Join(names, " "))
	}
	return fmt.Sprintf("not in the datafeedfs cache: %s", strings.Join(names, " "))
}
