package validate

// Host test TEST-V-7 on the reference days: the gate's verdict is reported, not asserted (it is a finding).

import (
	"bufio"
	"os"
	"strings"
	"testing"

	"github.com/larytet/ticksim/dfs"
	"github.com/larytet/ticksim/event"
)

func TestHost_VAL7_Gate(t *testing.T) {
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
			if ok, err := cfg.Cached(k); err == nil && ok && s == "AAPL" {
				keys = append(keys, k)
			}
		}
	}
	if len(keys) == 0 {
		t.Skip("AAPL reference day not cached")
	}
	for _, k := range keys {
		v := NewVal7(0.2)
		if _, err := dfs.ReadStreamEach(cfg.StreamPath(k.Symbol, k.Day), func(part []event.Event) error {
			for i := range part {
				v.Step(&part[i])
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		r := v.Finish()
		var b strings.Builder
		r.Write(&b, k.String())
		t.Log(b.String())
	}
}
