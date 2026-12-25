package empirical

// Host test TEST-M-5 (docs/testplan.md): the empirical tables of a real day. It skips, and never triggers a pull,
// when the day is not cached (ENV-3, DATA-5).

import (
	"bufio"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/larytet/ticksim/dfs"
	"github.com/larytet/ticksim/event"
)

// hostKey returns the first cached reference day of AAPL, or of any symbol.
func hostKey(t *testing.T) (dfs.Config, dfs.Key) {
	cfg := dfs.DefaultConfig()
	if _, err := os.Stat(cfg.Mount); err != nil {
		t.Skipf("no datafeedfs mount at %s", cfg.Mount)
	}
	f, err := os.Open("../testdata/reference_days.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var keys []dfs.Key
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fs := strings.Fields(sc.Text())
		if len(fs) < 2 || strings.HasPrefix(fs[0], "#") {
			continue
		}
		for _, s := range fs[1:] {
			k := dfs.Key{Symbol: s, Day: fs[0]}
			if ok, err := cfg.Cached(k); err == nil && ok {
				keys = append(keys, k)
			}
		}
	}
	for _, k := range keys {
		if k.Symbol == "AAPL" {
			return cfg, k
		}
	}
	if len(keys) == 0 {
		t.Skip("no reference day is cached")
	}
	return cfg, keys[0]
}

func TestHost_EMP_Tables(t *testing.T) {
	cfg, k := hostKey(t)
	tr := NewTracker()
	var execShares int64
	if _, err := dfs.ReadStreamEach(cfg.StreamPath(k.Symbol, k.Day), func(part []event.Event) error {
		for i := range part {
			if part[i].Kind == event.Exec || part[i].Kind == event.ExecPrice {
				execShares += int64(part[i].Size)
			}
			tr.Apply(&part[i])
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	tr.Finish()
	r := Finish(k.Symbol, k.Day, tr, Options{MinRests: []int64{20000}, Rebate: 0.002})
	if len(tr.Chains) == 0 || len(r.Curves) == 0 {
		t.Fatalf("%s: no chains", k)
	}
	var filled int64
	for i := range tr.Chains {
		filled += tr.Chains[i].Filled
	}
	if filled > execShares {
		t.Fatalf("chains filled %d shares, more than the %d executed", filled, execShares)
	}
	prev := map[string]float64{}
	for _, c := range r.Curves {
		if c.FillProb < 0 || c.FillProb > 1 || c.Lo > c.FillProb+1e-12 || c.Hi < c.FillProb-1e-12 {
			t.Fatalf("out of bounds: %+v", c)
		}
		id := fmt.Sprint(c.Grouping, "|", c.Key, "|", c.Unit, "|", c.MinRestNs)
		if p, ok := prev[id]; ok && c.FillProb < p-1e-12 {
			t.Fatalf("falls with the horizon: %+v after %v", c, p)
		}
		prev[id] = c.FillProb
	}
	share, pass := MatchSummary(r.Match)
	t.Logf("%s: %d chains, %d links; matching shares %v, gate passes: %v", k, len(tr.Chains), len(tr.Linkz), share, pass)
	out := t.TempDir()
	if _, err := r.Write(out); err != nil {
		t.Fatal(err)
	}
}
