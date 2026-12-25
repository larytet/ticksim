package empirical

import (
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress/zstd"

	"github.com/larytet/ticksim/event"
)

// ChainRow is one row of chains.parquet: a real order and its replaces, the per-order table that windows of days
// are pooled from (EMP-1, EMP-17). Durations are ns from the ADD; -1 when the event did not happen.
type ChainRow struct {
	Symbol       string  `parquet:"symbol,dict"`
	Day          string  `parquet:"day,dict"`
	ChainID      uint64  `parquet:"chain_id"`
	Side         int8    `parquet:"side"`
	Ts           int64   `parquet:"ts,timestamp(nanosecond)"`
	Price        int64   `parquet:"price"` // ten-thousandths of a dollar
	Position     string  `parquet:"position,dict"`
	AtMid        bool    `parquet:"at_mid"`
	Rank         int32   `parquet:"rank"`
	Ahead        int64   `parquet:"ahead"`
	SpreadTicks  int32   `parquet:"spread_ticks"`
	Size         int32   `parquet:"size"`
	TOD          string  `parquet:"tod,dict"`
	Imbalance    string  `parquet:"imbalance,dict"`
	Vol          int32   `parquet:"vol"`
	Links        int32   `parquet:"links"`
	FirstFillNs  int64   `parquet:"first_fill_ns"`
	FullFillNs   int64   `parquet:"full_fill_ns"`
	EndNs        int64   `parquet:"end_ns"`
	Filled       int64   `parquet:"filled"`
	Fate         string  `parquet:"fate,dict"`
	FillPrice    int64   `parquet:"fill_price"`
	Markout100us float64 `parquet:"markout_100us"`
	Markout1ms   float64 `parquet:"markout_1ms"`
	Markout100ms float64 `parquet:"markout_100ms"`
	Markout1s    float64 `parquet:"markout_1s"`
	Markout10s   float64 `parquet:"markout_10s"`
	Markout60s   float64 `parquet:"markout_60s"`
	MarkoutClose float64 `parquet:"markout_close"`
}

// LinkRow is one row of links.parquet: one order of a chain with its own place in the queue.
type LinkRow struct {
	Symbol      string `parquet:"symbol,dict"`
	Day         string `parquet:"day,dict"`
	ChainID     uint64 `parquet:"chain_id"`
	N           int32  `parquet:"n"`
	Side        int8   `parquet:"side"`
	Ts          int64  `parquet:"ts,timestamp(nanosecond)"`
	Price       int64  `parquet:"price"`
	Position    string `parquet:"position,dict"`
	AtMid       bool   `parquet:"at_mid"`
	Rank        int32  `parquet:"rank"`
	Ahead       int64  `parquet:"ahead"`
	SpreadTicks int32  `parquet:"spread_ticks"`
	Size        int32  `parquet:"size"`
	TOD         string `parquet:"tod,dict"`
	Imbalance   string `parquet:"imbalance,dict"`
	Vol         int32  `parquet:"vol"`
	FirstFillNs int64  `parquet:"first_fill_ns"`
	EndNs       int64  `parquet:"end_ns"`
	End         string `parquet:"end,dict"`
}

// EscapeTableRow is one row of escapes.parquet: a ghost after a cancel or replace (EMP-14).
type EscapeTableRow struct {
	Symbol       string  `parquet:"symbol,dict"`
	Day          string  `parquet:"day,dict"`
	ChainID      uint64  `parquet:"chain_id"`
	LinkN        int32   `parquet:"link_n"`
	Side         int8    `parquet:"side"`
	Position     string  `parquet:"position,dict"`
	Price        int64   `parquet:"price"`
	Cancel       int64   `parquet:"cancel,timestamp(nanosecond)"`
	Replace      bool    `parquet:"replace"`
	DelayNs      int64   `parquet:"delay_ns"` // -1: no fill within 100 ms
	Markout100us float64 `parquet:"markout_100us"`
	Markout1ms   float64 `parquet:"markout_1ms"`
	Markout100ms float64 `parquet:"markout_100ms"`
	Markout1s    float64 `parquet:"markout_1s"`
	Markout10s   float64 `parquet:"markout_10s"`
	Markout60s   float64 `parquet:"markout_60s"`
	MarkoutClose float64 `parquet:"markout_close"`
}

// HiddenRow is one minute of regular hours of hidden prints (EMP-12).
type HiddenRow struct {
	Minute       int32 `parquet:"minute"` // minutes after 09:30 New York time
	MidPrints    int64 `parquet:"mid_prints"`
	MidShares    int64 `parquet:"mid_shares"`
	InsidePrints int64 `parquet:"inside_prints"`
	InsideShares int64 `parquet:"inside_shares"`
	TouchPrints  int64 `parquet:"touch_prints"`
	TouchShares  int64 `parquet:"touch_shares"`
}

func dur(t, from int64) int64 {
	if t < 0 {
		return -1
	}
	return t - from
}

func writeTable[T any](path string, rows []T) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := parquet.NewGenericWriter[T](f, parquet.Compression(&zstd.Codec{}))
	if _, err := w.Write(rows); err != nil {
		f.Close()
		return err
	}
	if err := w.Close(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// Result holds everything one day produced.
type Result struct {
	Symbol, Day string
	Tracker     *Tracker
	Curves      []CurveRow
	Markouts    []MarkoutRow
	Escapes     []EscapeRow
	Reactions   []ReactionRow
	Match       []MatchRow
	Rebate      float64
}

// Options of a day's run.
type Options struct {
	MinRests []int64 // late entry times for the curves (EMP-10); 0 is always included
	Rebate   float64 // maker rebate in dollars per share (EMP-5)
}

// Run follows every real order of one day's events and computes the tables.
func Run(symbol, day string, evs []event.Event, opt Options) *Result {
	tr := NewTracker()
	for i := range evs {
		tr.Apply(&evs[i])
	}
	tr.Finish()
	return Finish(symbol, day, tr, opt)
}

// Finish computes the tables of a tracker that has seen the whole day.
func Finish(symbol, day string, tr *Tracker, opt Options) *Result {
	rests := []int64{0}
	for _, l := range opt.MinRests {
		if l > 0 {
			rests = append(rests, l)
		}
	}
	r := &Result{Symbol: symbol, Day: day, Tracker: tr, Rebate: opt.Rebate}
	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); r.Curves = tr.Curves(rests) }()
	go func() {
		defer wg.Done()
		r.Markouts, r.Escapes = tr.Markouts(opt.Rebate)
		r.Reactions = tr.ReactionSummary()
	}()
	go func() { defer wg.Done(); r.Match = tr.MatchCheck() }()
	wg.Wait()
	return r
}

// Write writes the tables as parquet under dir/SYMBOL/DAY/ (EMP-16).
func (r *Result) Write(dir string) (string, error) {
	out := filepath.Join(dir, r.Symbol, r.Day)
	if err := os.MkdirAll(out, 0o755); err != nil {
		return "", err
	}
	tr := r.Tracker
	chains := make([]ChainRow, len(tr.Chains))
	for i := range tr.Chains {
		c := &tr.Chains[i]
		s := &c.State
		m := &c.Markout
		chains[i] = ChainRow{Symbol: r.Symbol, Day: r.Day, ChainID: c.ID, Side: c.Side, Ts: c.Ts, Price: c.Price,
			Position: posLabels[s.Pos], AtMid: s.AtMid, Rank: s.Rank, Ahead: s.Ahead, SpreadTicks: s.SpreadTicks, Size: s.Size,
			TOD: todLabels[s.TOD], Imbalance: imbLabels[s.Imb], Vol: s.Vol, Links: c.Links,
			FirstFillNs: dur(c.FirstFill, c.Ts), FullFillNs: dur(c.FullFill, c.Ts), EndNs: dur(c.End, c.Ts), Filled: c.Filled,
			Fate: fateLabels[c.Fate], FillPrice: c.FillPrice,
			Markout100us: m[0], Markout1ms: m[1], Markout100ms: m[2], Markout1s: m[3], Markout10s: m[4], Markout60s: m[5], MarkoutClose: m[6]}
	}
	links := make([]LinkRow, len(tr.Linkz))
	for i := range tr.Linkz {
		l := &tr.Linkz[i]
		s := &l.State
		links[i] = LinkRow{Symbol: r.Symbol, Day: r.Day, ChainID: tr.Chains[l.Chain].ID, N: l.N, Side: l.Side, Ts: l.Ts, Price: l.Price,
			Position: posLabels[s.Pos], AtMid: s.AtMid, Rank: s.Rank, Ahead: s.Ahead, SpreadTicks: s.SpreadTicks, Size: s.Size,
			TOD: todLabels[s.TOD], Imbalance: imbLabels[s.Imb], Vol: s.Vol,
			FirstFillNs: dur(l.FirstFill, l.Ts), EndNs: dur(l.End, l.Ts), End: endLabels[l.EndKind]}
	}
	escapes := make([]EscapeTableRow, len(tr.Escapes))
	for i := range tr.Escapes {
		e := &tr.Escapes[i]
		m := &e.Markout
		escapes[i] = EscapeTableRow{Symbol: r.Symbol, Day: r.Day, ChainID: tr.Chains[e.Chain].ID, LinkN: tr.Linkz[e.Link].N, Side: e.Side,
			Position: posLabels[e.Pos], Price: e.Price, Cancel: e.Cancel, Replace: e.Replace, DelayNs: e.Delay,
			Markout100us: m[0], Markout1ms: m[1], Markout100ms: m[2], Markout1s: m[3], Markout10s: m[4], Markout60s: m[5], MarkoutClose: m[6]}
	}
	hidden := make([]HiddenRow, len(tr.Hidden))
	for i, h := range tr.Hidden {
		hidden[i] = HiddenRow{Minute: int32(i), MidPrints: h.MidPrints, MidShares: h.MidShares, InsidePrints: h.InsidePrints,
			InsideShares: h.InsideShares, TouchPrints: h.TouchPrints, TouchShares: h.TouchShares}
	}
	steps := []struct {
		name string
		f    func(string) error
	}{
		{"chains.parquet", func(p string) error { return writeTable(p, chains) }},
		{"links.parquet", func(p string) error { return writeTable(p, links) }},
		{"escapes.parquet", func(p string) error { return writeTable(p, escapes) }},
		{"curves.parquet", func(p string) error { return writeTable(p, r.Curves) }},
		{"markouts.parquet", func(p string) error { return writeTable(p, r.Markouts) }},
		{"escape_shares.parquet", func(p string) error { return writeTable(p, r.Escapes) }},
		{"reactions.parquet", func(p string) error { return writeTable(p, r.Reactions) }},
		{"hidden.parquet", func(p string) error { return writeTable(p, hidden) }},
		{"matching.parquet", func(p string) error { return writeTable(p, r.Match) }},
	}
	errs := make([]error, len(steps))
	var wg sync.WaitGroup
	for i, st := range steps { // the tables are independent: written in parallel (PERF-5)
		wg.Add(1)
		go func(i int, name string, f func(string) error) {
			defer wg.Done()
			if err := f(filepath.Join(out, name)); err != nil {
				errs[i] = fmt.Errorf("%s: %w", name, err)
			}
		}(i, st.name, st.f)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return "", err
		}
	}
	return out, nil
}

func pct(x float64) string {
	if math.IsNaN(x) {
		return "    -"
	}
	return fmt.Sprintf("%5.1f", 100*x)
}

func cents(x float64) string {
	if math.IsNaN(x) {
		return "     -"
	}
	return fmt.Sprintf("%6.2f", 100*x)
}

// Summary prints the headline numbers of the day.
func (r *Result) Summary(w io.Writer) {
	tr := r.Tracker
	fmt.Fprintf(w, "empirical %s %s: %d chains, %d links, %d cancels followed as ghosts, %d new inside orders\n",
		r.Symbol, r.Day, len(tr.Chains), len(tr.Linkz), len(tr.Escapes), len(tr.Reactions))
	hs := FillHorizons
	fmt.Fprintf(w, "  fill probability by position, per chain, Kaplan-Meier %% (naive %% in brackets at 1 s)\n")
	fmt.Fprintf(w, "    %-12s %9s", "position", "chains")
	for _, h := range hs {
		fmt.Fprintf(w, " %7s", fmtDur(h))
	}
	fmt.Fprintf(w, "  naive@1s\n")
	for _, c := range r.Curves {
		if c.Grouping != "position" || c.Unit != "chain" || c.MinRestNs != 0 || c.HorizonNs != int64(hs[0]) {
			continue
		}
		fmt.Fprintf(w, "    %-12s %9d", c.Key[len("position="):], c.N)
		for _, d := range r.Curves {
			if d.Grouping == c.Grouping && d.Unit == c.Unit && d.MinRestNs == 0 && d.Key == c.Key {
				fmt.Fprintf(w, "   %s", pct(d.FillProb))
			}
		}
		for _, d := range r.Curves {
			if d.Grouping == c.Grouping && d.Unit == c.Unit && d.MinRestNs == 0 && d.Key == c.Key && d.HorizonNs == int64(time.Second) {
				fmt.Fprintf(w, "    (%s)", pct(d.Naive))
			}
		}
		fmt.Fprintln(w)
	}
	fmt.Fprintf(w, "  markout at 1 s, cents per share (taken: fills the real orders got; escaped: fills a cancel 100 us later would have taken)\n")
	for _, m := range r.Markouts {
		if m.Grouping != "position" || m.HorizonNs != int64(time.Second) || !(m.Kind == "taken" || (m.Kind == "escaped" && m.DelayNs == int64(100*time.Microsecond))) {
			continue
		}
		fmt.Fprintf(w, "    %-12s %-8s n=%-8d %s\n", m.Key, m.Kind, m.N, cents(m.Mean))
	}
	fmt.Fprintf(w, "  cancels a cancel landing later would not have escaped, %% (cancels, all positions)\n    ")
	for _, d := range CancelDelays {
		var n, would int64
		for _, e := range r.Escapes {
			if e.DelayNs == int64(d) && e.Kind == "cancel" {
				n += e.Cancels
				would += e.WouldFill
			}
		}
		share := math.NaN()
		if n > 0 {
			share = float64(would) / float64(n)
		}
		fmt.Fprintf(w, " %s:%s", fmtDur(d), pct(share))
	}
	fmt.Fprintln(w)
	share, pass := MatchSummary(r.Match)
	verdict := "FAILS"
	if pass {
		verdict = "passes"
	}
	fmt.Fprintf(w, "  matching check (EMP-15, gate %.0f%% of test orders within the combined 95%% interval at every horizon): %s\n   ", 100*MatchGate, verdict)
	for _, h := range FillHorizons {
		fmt.Fprintf(w, " %s:%s", fmtDur(h), pct(share[int64(h)]))
	}
	fmt.Fprintln(w)
	var mid, inside, touch int64
	for _, h := range tr.Hidden {
		mid += h.MidShares
		inside += h.InsideShares
		touch += h.TouchShares
	}
	fmt.Fprintf(w, "  hidden shares in regular hours: midpoint %d, other inside %d, at or through the touch %d\n", mid, inside, touch)
}

func fmtDur(d time.Duration) string {
	switch {
	case d < time.Millisecond:
		return fmt.Sprintf("%dus", d/time.Microsecond)
	case d < time.Second:
		return fmt.Sprintf("%dms", d/time.Millisecond)
	}
	return fmt.Sprintf("%ds", d/time.Second)
}
