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

// TEST-V-4: conservation on a full simulated day. A probe strategy joins the best bid or ask every 1000th ADD with
// 100 shares, cancels each order 2 s later, and sends a 100-share taking order every 5000th event; both rule
// settings run (OVL-7). No recorded execution may fill our orders more than once.
func TestHost_VAL5_Conservation(t *testing.T) {
	cfg, keys := cachedKeys(t)
	var k dfs.Key
	for _, x := range keys {
		if x.Symbol == "AAPL" {
			k = x
		}
	}
	if k.Symbol == "" {
		t.Skip("AAPL reference day not cached")
	}
	type due struct {
		at int64
		id int32
	}
	probe := func() func(*Sim, *event.Event) {
		var adds, n int
		var cancels []due
		return func(s *Sim, ev *event.Event) {
			n++
			for len(cancels) > 0 && cancels[0].at <= ev.Ts {
				s.Cancel(cancels[0].id)
				cancels = cancels[1:]
			}
			if ev.Kind == event.Add {
				adds++
				if adds%1000 == 0 {
					var px int64
					var ok bool
					if adds%2000 == 0 {
						px, _, ok = s.Book.BestBid()
					} else {
						px, _, ok = s.Book.BestAsk()
					}
					if ok {
						side := event.Bid
						if adds%2000 != 0 {
							side = event.Ask
						}
						cancels = append(cancels, due{ev.Ts + 2e9, s.Post(side, px, 100)})
					}
				}
			}
			if n%5000 == 0 {
				side := event.Bid
				if n%10000 == 0 {
					side = event.Ask
				}
				s.Take(side, 100, 0)
			}
		}
	}
	p := &Pair{}
	lat := Latency{Decide: 2000, Order: 20000, Cancel: 20000}
	*p = *NewPair(Config{Latency: lat, Rules: DefaultRules()}, nil)
	p.With.OnEvent, p.Without.OnEvent = probe(), probe()
	if _, err := dfs.ReadStreamEach(cfg.StreamPath(k.Symbol, k.Day), func(part []event.Event) error {
		for i := range part {
			p.Step(&part[i])
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	p.Finish()
	var b strings.Builder
	p.Write(&b, k.String())
	t.Log(b.String())
	for _, s := range []*Sim{p.With, p.Without} {
		if c := s.Conservation(); c.Violations != 0 {
			t.Errorf("%d executions filled our orders more than once", c.Violations)
		}
	}
	if c := p.Without.Conservation(); c.Displaced[2] != 0 || c.Displaced[4] != 0 {
		t.Errorf("rules 2 and 4 off, still displaced: %+v", c)
	}
}
