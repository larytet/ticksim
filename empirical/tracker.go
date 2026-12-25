package empirical

import (
	"math"
	"sort"
	"time"

	"github.com/larytet/ticksim/book"
	"github.com/larytet/ticksim/event"
)

// Fates of a chain (EMP-1).
const (
	FateFilled        uint8 = iota // fully executed
	FatePartCancelled              // partly executed, then cancelled
	FateCancelled                  // cancelled without any execution
	FateLive                       // still in the book at the end of the data, never executed
	FatePartLive                   // still in the book at the end, partly executed
)

var fateLabels = []string{"filled", "part_cancelled", "cancelled", "live", "part_live"}

// How a link ends.
const (
	EndFilled uint8 = iota
	EndReplaced
	EndCancelled
	EndLive
)

var endLabels = []string{"filled", "replaced", "cancelled", "live"}

// Horizons of the fill curves (EMP-2) and of the markouts (EMP-4; the last one is the close).
var (
	FillHorizons    = []time.Duration{100 * time.Microsecond, time.Millisecond, 10 * time.Millisecond, 100 * time.Millisecond, time.Second, 10 * time.Second, time.Minute}
	MarkoutHorizons = []time.Duration{100 * time.Microsecond, time.Millisecond, 100 * time.Millisecond, time.Second, 10 * time.Second, time.Minute, -1}
	CancelDelays    = []time.Duration{5 * time.Microsecond, 10 * time.Microsecond, 20 * time.Microsecond, 50 * time.Microsecond, 100 * time.Microsecond, time.Millisecond, 10 * time.Millisecond, 100 * time.Millisecond}
	ReactWindows    = []time.Duration{5 * time.Microsecond, 10 * time.Microsecond, 20 * time.Microsecond, 50 * time.Microsecond, 100 * time.Microsecond, time.Millisecond}
)

// NumMarkouts is the number of markout horizons.
const NumMarkouts = 7

// GhostLife is how long a cancelled order's place is followed (EMP-14).
const GhostLife = 100 * time.Millisecond

// Chain is a real order and every replace that followed from it: one participant's order (EMP-1a).
type Chain struct {
	ID        uint64 // the first order id
	Side      int8
	Ts        int64
	Price     int64
	State     State // at the ADD
	Links     int32
	FirstFill int64 // ts of the first execution, -1 if none
	FillPrice int64 // price of the first execution
	FullFill  int64 // ts of the execution that completed it, -1 if none
	Filled    int64 // shares executed over all links
	End       int64
	Fate      uint8
	Markout   [NumMarkouts]float64 // of the first fill, dollars per share, positive is good for the maker; NaN if none
}

// Link is one order of a chain: the ADD or a REPLACE, with its own place in the queue.
type Link struct {
	Chain     int32
	N         int32 // 0 for the ADD
	Side      int8
	Ts        int64
	Price     int64
	State     State
	FirstFill int64 // -1 if none during this link
	End       int64
	EndKind   uint8
}

// Escape is a ghost: the place of a cancelled (or replaced) link, followed to see whether a later cancel would have
// been filled there (EMP-14).
type Escape struct {
	Chain   int32
	Link    int32
	Side    int8
	Pos     uint8 // position at the link's arrival
	Price   int64
	Cancel  int64 // ts of the cancel
	Delay   int64 // ns from the cancel to the would-be fill; -1 if none within GhostLife
	Replace bool  // the link was replaced, not cancelled
	Markout [NumMarkouts]float64
}

// Reaction is what happened after a real order formed a new price inside the spread (EMP-6, EMP-11).
type Reaction struct {
	Side      int8
	Ts        int64
	Price     int64
	Joined    [6]int64 // shares joining at its price within each ReactWindows window
	StepAhead int64    // ns until an order on its side at a better price, -1 if none within 1 ms
	OppChange int64    // ns until the opposite best price changed, -1 if none within 1 ms
	oppPrice  int64
	oppOK     bool
}

// HiddenMinute counts hidden prints in one minute of regular hours (EMP-12).
type HiddenMinute struct {
	MidPrints, MidShares       int64 // at the midpoint
	InsidePrints, InsideShares int64 // strictly inside the spread, not at the midpoint
	TouchPrints, TouchShares   int64 // at or through the touch
}

type ref struct{ chain, link int32 }

type ghost struct {
	esc    int32 // index in Escapes
	side   int8
	price  int64
	ahead  int64 // shares ahead at the cancel
	start  int64 // executions at its level when it was created
	cancel int64
}

// Tracker follows every real order of one symbol and day.
type Tracker struct {
	Book      *book.Book
	Chains    []Chain
	Linkz     []Link
	Escapes   []Escape
	Reactions []Reaction
	Hidden    [390]HiddenMinute

	ids         map[uint64]ref
	open, close int64
	lastTs      int64

	midTs, mid2 []int64 // midpoint series (2 x mid, to stay integer)
	volHead     int

	ghosts    [2][]ghost // per side (0 bid, 1 ask), in time order
	ghostHead [2]int
	execCum   map[int64]int64 // executions per level since the day began

	watch [2]int32 // active reaction per side, -1 if none
}

// NewTracker returns a tracker with an empty book.
func NewTracker() *Tracker {
	return &Tracker{Book: book.New(), ids: make(map[uint64]ref, 1<<16), execCum: make(map[int64]int64), watch: [2]int32{-1, -1}}
}

func sideIdx(side int8) int {
	if side == event.Bid {
		return 0
	}
	return 1
}

func levelKey(side int8, price int64) int64 { return price*2 + int64(sideIdx(side)) }

func (tr *Tracker) touch() touch {
	var t touch
	t.bid, t.bidSz, t.hasBid = tr.Book.BestBid()
	t.ask, t.askSz, t.hasAsk = tr.Book.BestAsk()
	return t
}

// volCount is the number of midpoint changes in the second before ts.
func (tr *Tracker) volCount(ts int64) int32 {
	for tr.volHead < len(tr.midTs) && tr.midTs[tr.volHead] <= ts-int64(time.Second) {
		tr.volHead++
	}
	return int32(len(tr.midTs) - tr.volHead)
}

// newLink records an order joining the book (an ADD, or the new order of a REPLACE).
func (tr *Tracker) newLink(c int32, n int32, ev *event.Event, side int8, t *touch) int32 {
	shares, count, ok := tr.Book.Level(side, ev.Price)
	rank, ahead := int32(0), int64(0)
	if ok {
		rank, ahead = count-1, shares-int64(ev.Size)
	}
	st := arrival(t, side, ev.Price, ev.Size, rank, ahead, todOf(ev.Ts, tr.open, tr.close), tr.volCount(ev.Ts))
	tr.Linkz = append(tr.Linkz, Link{Chain: c, N: n, Side: side, Ts: ev.Ts, Price: ev.Price, State: st, FirstFill: -1, End: -1})
	l := int32(len(tr.Linkz) - 1)
	if n == 0 {
		tr.Chains = append(tr.Chains, Chain{ID: ev.OrderID, Side: side, Ts: ev.Ts, Price: ev.Price, State: st, Links: 1, FirstFill: -1, FullFill: -1, End: -1})
	}
	tr.react(ev, side, st)
	return l
}

// react updates the reaction watches with an order joining the book (EMP-6, EMP-11).
func (tr *Tracker) react(ev *event.Event, side int8, st State) {
	s := sideIdx(side)
	if w := tr.watch[s]; w >= 0 {
		r := &tr.Reactions[w]
		d := ev.Ts - r.Ts
		if ev.Price == r.Price {
			for i, win := range ReactWindows {
				if d <= int64(win) {
					r.Joined[i] += int64(ev.Size)
				}
			}
		} else if betterThan(side, ev.Price, r.Price) && r.StepAhead < 0 {
			r.StepAhead = d
		}
	}
	if st.Pos == PosInsideNew {
		t := tr.touch()
		opp, _, ok := t.other(side)
		tr.Reactions = append(tr.Reactions, Reaction{Side: side, Ts: ev.Ts, Price: ev.Price, StepAhead: -1, OppChange: -1, oppPrice: opp, oppOK: ok})
		tr.watch[s] = int32(len(tr.Reactions) - 1)
	}
}

// addGhost starts following the place of a link that is leaving the book (EMP-14).
func (tr *Tracker) addGhost(r ref, side int8, price, ahead, ts int64, replace bool) {
	l := &tr.Linkz[r.link]
	tr.Escapes = append(tr.Escapes, Escape{Chain: r.chain, Link: r.link, Side: side, Pos: l.State.Pos, Price: price, Cancel: ts, Delay: -1, Replace: replace})
	s := sideIdx(side)
	tr.ghosts[s] = append(tr.ghosts[s], ghost{esc: int32(len(tr.Escapes) - 1), side: side, price: price, ahead: ahead,
		start: tr.execCum[levelKey(side, price)], cancel: ts})
}

// ghostExec gives an execution of size shares of a resting order at (side, price) to the ghosts of that side.
func (tr *Tracker) ghostExec(side int8, price int64, size int32, ts int64) {
	key := levelKey(side, price)
	tr.execCum[key] += int64(size)
	cum := tr.execCum[key]
	s := sideIdx(side)
	gs := tr.ghosts[s]
	for tr.ghostHead[s] < len(gs) && ts-gs[tr.ghostHead[s]].cancel > int64(GhostLife) {
		tr.ghostHead[s]++
	}
	if tr.ghostHead[s] > 4096 && tr.ghostHead[s] > len(gs)/2 { // drop the expired ones
		tr.ghosts[s] = append(gs[:0], gs[tr.ghostHead[s]:]...)
		tr.ghostHead[s] = 0
		gs = tr.ghosts[s]
	}
	for i := tr.ghostHead[s]; i < len(gs); i++ {
		g := &gs[i]
		e := &tr.Escapes[g.esc]
		if e.Delay >= 0 || ts-g.cancel > int64(GhostLife) {
			continue
		}
		// filled when the executions at its price used up the shares that were ahead of it, or traded through it
		if (price == g.price && cum-g.start > g.ahead) || betterThan(side, g.price, price) {
			e.Delay = ts - g.cancel
		}
	}
}

// Apply processes one event: the order-level bookkeeping, then the book.
func (tr *Tracker) Apply(ev *event.Event) {
	b := tr.Book
	if tr.open == 0 {
		tr.open, tr.close = regularHours(ev.Ts)
	}
	tr.lastTs = ev.Ts
	t := tr.touch()
	switch ev.Kind {
	case event.Add:
		b.Apply(ev)
		if ev.Side == event.Bid || ev.Side == event.Ask {
			if _, dup := tr.ids[ev.OrderID]; !dup {
				c := int32(len(tr.Chains))
				tr.ids[ev.OrderID] = ref{c, tr.newLink(c, 0, ev, ev.Side, &t)}
			}
		}
	case event.Replace:
		r, known := tr.ids[ev.OrderID]
		info, inBook := b.Lookup(ev.OrderID)
		_, ahead, _ := b.Ahead(ev.OrderID)
		b.Apply(ev)
		if known && inBook {
			delete(tr.ids, ev.OrderID)
			l := &tr.Linkz[r.link]
			l.End, l.EndKind = ev.Ts, EndReplaced
			tr.addGhost(r, info.Side, info.Price, ahead, ev.Ts, true)
			c := &tr.Chains[r.chain]
			n := c.Links
			c.Links++
			tr.ids[ev.NewOrderID] = ref{r.chain, tr.newLink(r.chain, n, ev, info.Side, &t)}
		}
	case event.Exec, event.ExecPrice:
		info, inBook := b.Lookup(ev.OrderID)
		if inBook {
			tr.ghostExec(info.Side, info.Price, ev.Size, ev.Ts)
		}
		b.Apply(ev)
		if r, known := tr.ids[ev.OrderID]; known && inBook {
			c, l := &tr.Chains[r.chain], &tr.Linkz[r.link]
			price := info.Price
			if ev.Kind == event.ExecPrice {
				price = ev.Price
			}
			if c.FirstFill < 0 {
				c.FirstFill, c.FillPrice = ev.Ts, price
			}
			if l.FirstFill < 0 {
				l.FirstFill = ev.Ts
			}
			c.Filled += int64(ev.Size)
			if ev.Size >= info.Size {
				delete(tr.ids, ev.OrderID)
				l.End, l.EndKind = ev.Ts, EndFilled
				c.End, c.FullFill, c.Fate = ev.Ts, ev.Ts, FateFilled
			}
		}
	case event.Cancel:
		r, known := tr.ids[ev.OrderID]
		info, inBook := b.Lookup(ev.OrderID)
		_, ahead, _ := b.Ahead(ev.OrderID)
		b.Apply(ev)
		if known && inBook {
			delete(tr.ids, ev.OrderID)
			l, c := &tr.Linkz[r.link], &tr.Chains[r.chain]
			l.End, l.EndKind = ev.Ts, EndCancelled
			c.End = ev.Ts
			c.Fate = FateCancelled
			if c.Filled > 0 {
				c.Fate = FatePartCancelled
			}
			tr.addGhost(r, info.Side, info.Price, ahead, ev.Ts, false)
		}
	case event.TradeHidden:
		tr.hidden(ev, &t)
		b.Apply(ev)
	default:
		b.Apply(ev)
	}
	tr.after(ev.Ts)
}

// hidden counts a hidden print by where it fell against the touch (EMP-12).
func (tr *Tracker) hidden(ev *event.Event, t *touch) {
	if ev.Ts < tr.open || ev.Ts >= tr.close || !t.hasBid || !t.hasAsk {
		return
	}
	m := &tr.Hidden[(ev.Ts-tr.open)/int64(time.Minute)]
	sz := int64(ev.Size)
	switch {
	case 2*ev.Price == t.bid+t.ask:
		m.MidPrints++
		m.MidShares += sz
	case ev.Price > t.bid && ev.Price < t.ask:
		m.InsidePrints++
		m.InsideShares += sz
	default:
		m.TouchPrints++
		m.TouchShares += sz
	}
}

// after records the midpoint and closes or updates the reaction watches.
func (tr *Tracker) after(ts int64) {
	t := tr.touch()
	if t.hasBid && t.hasAsk {
		m := t.bid + t.ask
		if n := len(tr.mid2); n == 0 || tr.mid2[n-1] != m {
			tr.midTs = append(tr.midTs, ts)
			tr.mid2 = append(tr.mid2, m)
		}
	}
	for s := 0; s < 2; s++ {
		w := tr.watch[s]
		if w < 0 {
			continue
		}
		r := &tr.Reactions[w]
		if ts-r.Ts > int64(time.Millisecond) {
			tr.watch[s] = -1
			continue
		}
		if r.OppChange < 0 {
			opp, _, ok := t.other(r.Side)
			if ok != r.oppOK || opp != r.oppPrice {
				r.OppChange = ts - r.Ts
			}
		}
	}
}

// midAt returns the midpoint (dollars) in force at ts, NaN before the first one.
func (tr *Tracker) midAt(ts int64) float64 {
	i := sort.Search(len(tr.midTs), func(i int) bool { return tr.midTs[i] > ts }) - 1
	if i < 0 {
		return math.NaN()
	}
	return float64(tr.mid2[i]) / 2 / event.PriceScale
}

// markouts fills m with the markouts of a fill at price on side at ts (dollars per share, positive is good for the
// passive side: a bid that buys below the later midpoint).
func (tr *Tracker) markouts(m *[NumMarkouts]float64, side int8, price, ts int64) {
	p := float64(price) / event.PriceScale
	sgn := float64(side)
	for i, h := range MarkoutHorizons {
		at := ts + int64(h)
		if h < 0 {
			at = tr.close
		}
		m[i] = sgn * (tr.midAt(at) - p)
	}
}

// Finish closes the day: orders still in the book are censored at the last event, markouts are computed.
func (tr *Tracker) Finish() {
	refs := make([]ref, 0, len(tr.ids))
	for _, r := range tr.ids {
		refs = append(refs, r)
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].link < refs[j].link }) // determinism (C-3)
	for _, r := range refs {
		l, c := &tr.Linkz[r.link], &tr.Chains[r.chain]
		l.End, l.EndKind = tr.lastTs, EndLive
		c.End = tr.lastTs
		c.Fate = FateLive
		if c.Filled > 0 {
			c.Fate = FatePartLive
		}
	}
	for i := range tr.Chains {
		c := &tr.Chains[i]
		for k := range c.Markout {
			c.Markout[k] = math.NaN()
		}
		if c.FirstFill >= 0 {
			tr.markouts(&c.Markout, c.Side, c.FillPrice, c.FirstFill)
		}
	}
	for i := range tr.Escapes {
		e := &tr.Escapes[i]
		for k := range e.Markout {
			e.Markout[k] = math.NaN()
		}
		if e.Delay >= 0 {
			tr.markouts(&e.Markout, e.Side, e.Price, e.Cancel+e.Delay)
		}
	}
	tr.Book.Finish()
}

// LinkOf returns the link of a live real order.
func (tr *Tracker) LinkOf(id uint64) (int32, bool) {
	r, ok := tr.ids[id]
	return r.link, ok
}
