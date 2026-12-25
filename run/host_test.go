package run

// Host benchmark PERF-3: a simple strategy over a real day, one engine. It skips when the day is not cached.

import (
	"os"
	"testing"

	"github.com/larytet/ticksim/dfs"
	"github.com/larytet/ticksim/event"
	"github.com/larytet/ticksim/overlay"
	"github.com/larytet/ticksim/strategy"
)

// joinTouch joins the best bid with 100 shares and follows it (a copy of the example "join", one side, to keep this
// package free of the strategies package).
type joinTouch struct {
	id   strategy.OrderID
	live bool
}

func (j *joinTouch) OnEvent(b strategy.Book, _ *event.Event, me strategy.Account) {
	px, _, ok := b.BestBid()
	if !ok {
		return
	}
	if j.live {
		if o := me.Order(j.id); o.Status != strategy.Pending && o.Status != strategy.Live {
			j.live = false
		}
	}
	switch {
	case !j.live:
		j.id, j.live = me.Post(event.Bid, px, 100), true
	case me.Order(j.id).Price != px:
		j.id = me.Replace(j.id, px, 100)
	}
}

func BenchmarkHost_PERF3_Run(b *testing.B) {
	cfg := dfs.DefaultConfig()
	k := dfs.Key{Symbol: "AAPL", Day: "2026-12-21"}
	if _, err := os.Stat(cfg.Mount); err != nil {
		b.Skip("no datafeedfs mount")
	}
	if ok, err := cfg.Cached(k); err != nil || !ok {
		b.Skip("AAPL 2026-12-21 not cached")
	}
	evs, err := dfs.ReadStream(cfg.StreamPath(k.Symbol, k.Day))
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e := NewEngine(Config{Name: "point", Sim: overlay.Config{Latency: overlay.Latency{Order: 20000, Cancel: 20000}, Rules: overlay.DefaultRules()}},
			[]string{"AAPL"}, &joinTouch{})
		if err := Drive([]Source{SliceSource("AAPL", evs)}, []*Engine{e}); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(len(evs))*float64(b.N)/b.Elapsed().Seconds(), "events/s")
}
