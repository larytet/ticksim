package overlay

// Host tests TEST-V-1, TEST-V-2: shadow tests on the reference days. They skip, and never trigger a pull, when a day
// is not cached (ENV-3, DATA-5).

import (
	"bufio"
	"os"
	"strings"
	"testing"

	"github.com/larytet/ticksim/dfs"
	"github.com/larytet/ticksim/event"
)

func cachedKeys(t *testing.T) (dfs.Config, []dfs.Key) {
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
	if len(keys) == 0 {
		t.Skip("no reference day is cached")
	}
	return cfg, keys
}

func TestHost_VAL2_VAL3_Shadow(t *testing.T) {
	cfg, keys := cachedKeys(t)
	for _, k := range keys {
		t.Run(k.String(), func(t *testing.T) {
			t.Parallel()
			sh := NewShadower(0.1)
			if _, err := dfs.ReadStreamEach(cfg.StreamPath(k.Symbol, k.Day), func(part []event.Event) error {
				for i := range part {
					sh.Step(&part[i])
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			st := sh.Finish()
			var b strings.Builder
			st.Write(&b, k.String())
			t.Log(b.String())
			if ub, uf := st.BackMismatch-st.BackExplained, st.FrontMismatch-st.FrontExplained; ub != 0 || uf != 0 {
				t.Errorf("%d back and %d front unexplained mismatches", ub, uf)
			}
		})
	}
}
