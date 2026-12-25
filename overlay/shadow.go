package overlay

import (
	"fmt"
	"math"
	"sort"

	"github.com/larytet/ticksim/book"
	"github.com/larytet/ticksim/event"
)

// Shadow tests (VAL-2, VAL-3): a clone of a sampled real order is placed half a sequence number behind it (back) and
// one half a sequence number ahead of it (front), at zero latency, each as an independent experiment.
//
// Back: the clone must not fill before the real order is fully executed, and once it is, the clone's first fill
// must come from the first later execution on that side at the clone's price or worse (it is then first in line).
// Front: when the real order ends, the clone's first fill must be no later than the real order's, and its filled
// size no smaller than what the real order executed.

// ShadowStats is the outcome of the shadow tests of one day.
type ShadowStats struct {
	Sampled       int
	BackFilled    int // back clones filled at all
	BackMismatch  int
	FrontChecked  int // front clones whose real order executed
	FrontMismatch int
	// mismatches explained by an execution out of queue order at the clone's price while it was live (the recorded
	// data skipped orders ahead of the executed one), and the number of such executions in the day
	BackExplained, FrontExplained int
	Improved                      int // pairs not compared: the real order executed at a better, undisplayed price
	Executions, OutOfOrder        int
	Examples                      []string // the first mismatches
	BackRules                     [9]int64 // shares filled by rule
	FrontRules                    [9]int64
}

type pair struct {
	real        uint64
	side        int8
	price       int64
	back, front int32
	executed    int64
	first       int64
	fullTs      int64  // when the real order was fully executed, -1 if not
	expect      uint64 // seq of the execution that should fill the back clone first, 0 if none yet
	ended       bool   // the real order was cancelled or replaced
	improved    bool   // the real order executed at a better price than it displayed: it rested elsewhere
	ts          int64  // when the real order was added
}

// Shadower runs the shadow tests over a stream of events.
type Shadower struct {
	Sim      *Sim
	fraction uint64 // sampled when the hash of the order id is below this
	pairs    []pair
	live     map[uint64]int32 // real order id -> pair
	waiting  []int32          // pairs whose real order is fully executed and whose expected fill is not seen yet
	stats    ShadowStats
	ooo      map[pkey][]int64 // times of executions out of queue order, by side and price
}

// NewShadower samples about fraction of the real orders (by a seeded hash of their id, C-3).
func NewShadower(fraction float64) *Shadower {
	f := uint64(math.MaxUint64)
	if fraction < 1 {
		f = uint64(fraction * (1 << 63) * 2)
	}
	return &Shadower{
		Sim:      New(Config{Rules: DefaultRules(), Independent: true}),
		fraction: f,
		live:     map[uint64]int32{},
		ooo:      map[pkey][]int64{},
	}
}

func mix(x uint64) uint64 {
	x += 0x9E3779B97F4A7C15
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
	x = (x ^ (x >> 27)) * 0x94D049BB133111EB
	return x ^ (x >> 31)
}

func (sh *Shadower) note(format string, args ...any) {
	if len(sh.stats.Examples) < 20 {
		sh.stats.Examples = append(sh.stats.Examples, fmt.Sprintf(format, args...))
	}
}

// Step applies one recorded event.
func (sh *Shadower) Step(ev *event.Event) {
	s := sh.Sim
	var info book.OrderInfo
	var known bool
	switch ev.Kind {
	case event.Exec, event.ExecPrice, event.Cancel, event.Reduce, event.Replace:
		info, known = s.Book.Lookup(ev.OrderID)
	}
	if known && (ev.Kind == event.Exec || ev.Kind == event.ExecPrice) {
		sh.stats.Executions++
		if n, _, _ := s.Book.Ahead(ev.OrderID); n > 0 {
			sh.stats.OutOfOrder++
			k := pkey{info.Side, info.Price}
			sh.ooo[k] = append(sh.ooo[k], ev.Ts)
		}
	}
	if known && (ev.Kind == event.Exec || ev.Kind == event.ExecPrice) && len(sh.waiting) > 0 {
		// the first execution on that side at the clone's price or worse fills a back clone that is first in line
		keep := sh.waiting[:0]
		for _, pi := range sh.waiting {
			p := &sh.pairs[pi]
			px := info.Price // a C printed at a better price executed there (see Sim.exec)
			if ev.Kind == event.ExecPrice && (info.Side == event.Bid) == (ev.Price > info.Price) && ev.Price != info.Price {
				px = ev.Price
			}
			if p.side == info.Side && (px == p.price || (p.side == event.Bid) == (px < p.price)) {
				p.expect = ev.Seq
			} else {
				keep = append(keep, pi)
			}
		}
		sh.waiting = keep
	}
	s.Step(ev)
	switch ev.Kind {
	case event.Add:
		if mix(ev.OrderID) <= sh.fraction && sh.fraction > 0 {
			p := pair{real: ev.OrderID, side: ev.Side, price: ev.Price, first: -1, fullTs: -1, ts: ev.Ts}
			p.back = s.Insert(ev.Side, ev.Price, ev.Size, Key{ev.Ts, 2*ev.Seq + 1})
			p.front = s.Insert(ev.Side, ev.Price, ev.Size, Key{ev.Ts, 2*ev.Seq - 1})
			sh.live[ev.OrderID] = int32(len(sh.pairs))
			sh.pairs = append(sh.pairs, p)
			sh.stats.Sampled++
		}
	case event.Exec, event.ExecPrice, event.Cancel, event.Reduce, event.Replace:
		pi, ok := sh.live[ev.OrderID]
		if !ok || !known {
			return
		}
		p := &sh.pairs[pi]
		gone := false
		if _, still := s.Book.Lookup(ev.OrderID); !still {
			gone = true
		}
		if ev.Kind == event.ExecPrice && (info.Side == event.Bid) == (ev.Price > info.Price) && ev.Price != info.Price {
			p.improved = true // it rested at the printed price, not where its clones are
		}
		if ev.Kind == event.Exec || ev.Kind == event.ExecPrice {
			p.executed += min(int64(ev.Size), int64(info.Size))
			if p.first < 0 {
				p.first = ev.Ts
			}
			if gone {
				p.fullTs = ev.Ts
				sh.endFront(p)
				sh.waiting = append(sh.waiting, pi)
				delete(sh.live, ev.OrderID)
			}
			return
		}
		if ev.Kind == event.Reduce && !gone {
			return
		}
		p.ended = true
		sh.endFront(p)
		s.CancelNow(p.back)
		delete(sh.live, ev.OrderID)
	}
}

func (sh *Shadower) endFront(p *pair) {
	f := &sh.Sim.Orders[p.front]
	if p.improved {
		sh.Sim.CancelNow(p.front)
		return
	}
	if p.executed > 0 {
		sh.stats.FrontChecked++
		if f.FirstFill < 0 || f.FirstFill > p.first || int64(f.Filled) < min(p.executed, int64(f.Size)) {
			sh.stats.FrontMismatch++
			if sh.outOfOrder(p, p.ts, sh.Sim.Now()) {
				sh.stats.FrontExplained++
				sh.Sim.CancelNow(p.front)
				return
			}
			sh.note("front: real %d executed %d first at %d; clone filled %d first at %d", p.real, p.executed, p.first, f.Filled, f.FirstFill)
		}
	}
	sh.Sim.CancelNow(p.front)
}

// Finish checks the back clones and returns the statistics.
func (sh *Shadower) Finish() ShadowStats {
	s := sh.Sim
	for _, pi := range sh.live {
		sh.endFront(&sh.pairs[pi])
	}
	s.Finish()
	firstSeq := make(map[int32]uint64)
	for _, f := range s.Fills {
		if _, ok := firstSeq[f.Order]; !ok {
			firstSeq[f.Order] = f.Seq
		}
		if f.Order%2 == 0 { // back clones are inserted first
			sh.stats.BackRules[f.Rule] += int64(f.Size)
		} else {
			sh.stats.FrontRules[f.Rule] += int64(f.Size)
		}
	}
	for i := range sh.pairs {
		p := &sh.pairs[i]
		if p.improved {
			sh.stats.Improved++
			continue
		}
		b := &s.Orders[p.back]
		if b.Filled > 0 {
			sh.stats.BackFilled++
		}
		bad := false
		switch {
		case p.fullTs < 0:
			bad = b.Filled > 0 // the real order never finished executing: the clone behind it never fills
		case p.expect == 0:
			bad = b.Filled > 0
		default:
			bad = firstSeq[p.back] != p.expect || b.FirstFill < p.fullTs
		}
		if bad {
			sh.stats.BackMismatch++
			end := int64(math.MaxInt64)
			if b.FirstFill >= 0 {
				end = b.FirstFill
			}
			if sh.outOfOrder(p, p.ts, end) {
				sh.stats.BackExplained++
				continue
			}
			sh.note("back: real %d fully executed at %d, expected fill by seq %d; clone filled %d first by seq %d at %d",
				p.real, p.fullTs, p.expect, b.Filled, firstSeq[p.back], b.FirstFill)
		}
	}
	return sh.stats
}

// Write prints the statistics.
func (st ShadowStats) Write(w interface{ Write([]byte) (int, error) }, name string) {
	rate := func(a, b int) string {
		if b == 0 {
			return "-"
		}
		return fmt.Sprintf("%.4f%%", 100*float64(a)/float64(b))
	}
	fmt.Fprintf(w, "shadow %s: %d real orders sampled; %d of %d executions (%s) skipped orders ahead in the queue\n",
		name, st.Sampled, st.OutOfOrder, st.Executions, rate(st.OutOfOrder, st.Executions))
	fmt.Fprintf(w, "  back  (VAL-2): %d unexplained mismatches (%s), %d explained by such executions; %d clones filled; shares by rule 2: %d, rule 3: %d\n",
		st.BackMismatch-st.BackExplained, rate(st.BackMismatch-st.BackExplained, st.Sampled), st.BackExplained, st.BackFilled, st.BackRules[2], st.BackRules[3])
	fmt.Fprintf(w, "  front (VAL-3): %d unexplained mismatches (%s), %d explained, of %d real orders that executed; shares by rule 2: %d, rule 3: %d\n",
		st.FrontMismatch-st.FrontExplained, rate(st.FrontMismatch-st.FrontExplained, st.FrontChecked), st.FrontExplained, st.FrontChecked, st.FrontRules[2], st.FrontRules[3])
	fmt.Fprintf(w, "  not compared: %d real orders executed at a better price than they displayed (they rested there)\n", st.Improved)
	for _, e := range st.Examples {
		fmt.Fprintf(w, "  %s\n", e)
	}
}

// outOfOrder tells whether an execution out of queue order happened at the pair's side and price in [from, to].
func (sh *Shadower) outOfOrder(p *pair, from, to int64) bool {
	ts := sh.ooo[pkey{p.side, p.price}]
	i := sort.Search(len(ts), func(i int) bool { return ts[i] >= from })
	return i < len(ts) && ts[i] <= to
}
