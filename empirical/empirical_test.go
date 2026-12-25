package empirical

import (
	"math"
	"testing"
	"time"

	"github.com/larytet/ticksim/event"
)

const px = 1500000 // $150.00

var t0 = time.Date(2026, 1, 5, 14, 50, 0, 0, time.UTC).UnixNano() // 09:50 New York: the "day" bucket
var seq uint64

func ev(kind event.Kind, dt time.Duration, id uint64, side int8, price int64, size int32) event.Event {
	seq++
	return event.Event{Ts: t0 + int64(dt), Seq: seq, Kind: kind, OrderID: id, Side: side, Price: price, Size: size}
}

func replace(dt time.Duration, old, nw uint64, price int64, size int32) event.Event {
	e := ev(event.Replace, dt, old, event.None, price, size)
	e.NewOrderID = nw
	return e
}

func feed(tr *Tracker, evs ...event.Event) {
	for i := range evs {
		tr.Apply(&evs[i])
	}
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

// TEST-M-6: Kaplan-Meier and Greenwood against a hand computation, and the naive share.
func TestEMP8_KaplanMeier(t *testing.T) {
	us := []Unit{{1, true}, {2, false}, {3, true}, {4, false}, {5, true}}
	p := KaplanMeier(us, []int64{0, 3, 10})
	if p[0].Prob != 0 || p[0].AtRisk != 5 {
		t.Fatalf("h=0 %+v", p[0])
	}
	// S(3) = (1 - 1/5)(1 - 1/3) = 0.5333; Greenwood: 1/(5*4) + 1/(3*2)
	s := 0.8 * 2.0 / 3
	se := s * math.Sqrt(1.0/20+1.0/6)
	if !near(p[1].Prob, 1-s) || !near(p[1].Lo, math.Max(0, 1-s-1.96*se)) || p[1].AtRisk != 2 || p[1].Fills != 2 || !near(p[1].Naive, 0.4) {
		t.Fatalf("h=3 %+v", p[1])
	}
	// S(10) = 0.5333 * (1 - 1/1) = 0: everyone still at risk was filled
	if !near(p[2].Prob, 1) || p[2].AtRisk != 0 || !near(p[2].Naive, 0.6) {
		t.Fatalf("h=10 %+v", p[2])
	}
	if p[1].Prob <= p[1].Naive {
		t.Fatal("Kaplan-Meier must exceed the naive share when cancels censor")
	}
}

// TEST-M-8, TEST-M-12: late entry at L.
func TestEMP10_LateEntry(t *testing.T) {
	us := []Unit{{1, true}, {1, false}, {2, false}, {3, true}, {4, false}, {5, true}}
	got, before := LateEntry(us, 2)
	want := []Unit{{0, false}, {1, true}, {2, false}, {3, true}}
	if before != 1 || len(got) != len(want) {
		t.Fatalf("%v %d", got, before)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%v", got)
		}
	}
	// the one censored at L leaves at once: P(fill by L+1 | resting at L) = 1/3
	if p := KaplanMeier(got, []int64{1}); !near(p[0].Prob, 1.0/3) {
		t.Fatalf("%+v", p)
	}
}

// TEST-M-7: state at arrival.
func TestEMP9_StateAtArrival(t *testing.T) {
	tr := NewTracker()
	feed(tr,
		ev(event.Add, 0, 1, event.Bid, px, 300),     // own side empty: inside_new
		ev(event.Add, 0, 2, event.Ask, px+400, 100), // spread 4 ticks
		ev(event.Add, 1, 3, event.Bid, px, 200),     // joins, rank 1, 300 ahead; touch 300 vs 100: own heavy
		ev(event.Add, 2, 4, event.Bid, px+200, 100), // inside, at the midpoint
		ev(event.Add, 3, 5, event.Bid, px-100*3, 100),
		ev(event.Add, 4, 6, event.Bid, px+100, 100), // 1 behind the new best (px+200)
	)
	ls := tr.Linkz
	check := func(i int, pos uint8, rank int32, ahead int64) {
		t.Helper()
		if ls[i].State.Pos != pos || ls[i].State.Rank != rank || ls[i].State.Ahead != ahead {
			t.Fatalf("link %d: %+v", i, ls[i].State)
		}
	}
	check(0, PosInsideNew, 0, 0)
	check(2, PosTouchJoin, 1, 300)
	check(3, PosInsideNew, 0, 0)
	check(4, PosBehind2to5, 0, 0)
	check(5, PosBehind1, 0, 0)
	if ls[0].State.SpreadTicks != -1 || ls[0].State.Imb != ImbNone {
		t.Fatalf("empty side: %+v", ls[0].State)
	}
	if ls[2].State.SpreadTicks != 4 || ls[2].State.Imb != ImbOwnHeavy || ls[2].State.AtMid {
		t.Fatalf("join: %+v", ls[2].State)
	}
	if !ls[3].State.AtMid {
		t.Fatalf("midpoint: %+v", ls[3].State)
	}
	if ls[2].State.TOD != TODDay {
		t.Fatalf("tod %d", ls[2].State.TOD)
	}
	if got := ls[2].State.Key([]Feature{FPosition, FRank}, event.Bid); got != "position=touch_join,rank=1" {
		t.Fatal(got)
	}
}

// TEST-M-0, TEST-M-1: chains, links and fates.
func TestEMP1_ChainsAndFates(t *testing.T) {
	tr := NewTracker()
	feed(tr,
		ev(event.Add, 0, 1, event.Bid, px, 100),
		ev(event.Add, 0, 9, event.Ask, px+100, 100),
		replace(time.Millisecond, 1, 2, px, 300), // same participant re-queues
		replace(2*time.Millisecond, 2, 3, px, 300),
		ev(event.Exec, 3*time.Millisecond, 3, event.Bid, px, 100), // partial
		ev(event.Exec, 5*time.Millisecond, 3, event.Bid, px, 200), // complete
		ev(event.Add, 6*time.Millisecond, 4, event.Bid, px, 100),
		ev(event.Cancel, 7*time.Millisecond, 4, event.Bid, px, 100),
		ev(event.Add, 8*time.Millisecond, 5, event.Bid, px, 100),
		ev(event.Exec, 9*time.Millisecond, 5, event.Bid, px, 40),
		ev(event.Cancel, 10*time.Millisecond, 5, event.Bid, px, 60),
	)
	tr.Finish()
	if len(tr.Chains) != 4 || len(tr.Linkz) != 6 {
		t.Fatalf("%d chains %d links", len(tr.Chains), len(tr.Linkz))
	}
	c := tr.Chains[0]
	if c.Links != 3 || c.Fate != FateFilled || c.FirstFill-c.Ts != int64(3*time.Millisecond) || c.FullFill-c.Ts != int64(5*time.Millisecond) || c.Filled != 300 {
		t.Fatalf("chain %+v", c)
	}
	if tr.Linkz[0].EndKind != EndReplaced || tr.Linkz[2].EndKind != EndReplaced || tr.Linkz[3].EndKind != EndFilled || tr.Linkz[3].FirstFill < 0 {
		t.Fatalf("links %+v", tr.Linkz)
	}
	if tr.Chains[1].Fate != FateLive || tr.Chains[2].Fate != FateCancelled || tr.Chains[3].Fate != FatePartCancelled {
		t.Fatalf("fates %d %d %d", tr.Chains[1].Fate, tr.Chains[2].Fate, tr.Chains[3].Fate)
	}
	// per chain: one fill; per link: the first two links were censored by their replace
	if u := chainUnit(&tr.Chains[0]); !u.Filled || u.Dur != int64(3*time.Millisecond) {
		t.Fatalf("chain unit %+v", u)
	}
	if u := linkUnit(&tr.Linkz[0]); u.Filled || u.Dur != int64(time.Millisecond) {
		t.Fatalf("link unit %+v", u)
	}
	if len(tr.Escapes) != 4 { // two replaces, two cancels
		t.Fatalf("escapes %d", len(tr.Escapes))
	}
}

// TEST-M-11: ghosts after a cancel.
func TestEMP14_Ghosts(t *testing.T) {
	tr := NewTracker()
	feed(tr,
		ev(event.Add, 0, 99, event.Ask, px+300, 1000),
		ev(event.Add, 0, 1, event.Bid, px, 100),
		ev(event.Add, 0, 2, event.Bid, px, 100),
		ev(event.Cancel, time.Microsecond, 2, event.Bid, px, 100),          // ghost: 100 ahead
		ev(event.Exec, 10*time.Microsecond, 1, event.Bid, px, 100),         // uses up the 100 ahead: not yet a fill
		ev(event.Add, 11*time.Microsecond, 3, event.Bid, px, 100),          // after the ghost: behind it
		ev(event.TradeHidden, 12*time.Microsecond, 0, event.None, px, 500), // hidden: never
		ev(event.Exec, 21*time.Microsecond, 3, event.Bid, px, 1),           // the next share at its price: filled
		ev(event.Add, 30*time.Microsecond, 4, event.Bid, px+100, 100),      // a better bid
		ev(event.Cancel, 31*time.Microsecond, 4, event.Bid, px+100, 100),   // ghost at px+100, nothing ahead
		ev(event.Cancel, 40*time.Microsecond, 3, event.Bid, px, 99),        // ghost at px, nothing ahead
		ev(event.Add, 50*time.Microsecond, 5, event.Bid, px-100, 100),      // lower bid
		ev(event.Exec, 60*time.Microsecond, 5, event.Bid, px-100, 100),     // trades through px+100 and px
		ev(event.Add, 61*time.Microsecond, 7, event.Bid, px-300, 100),
		ev(event.Cancel, 62*time.Microsecond, 7, event.Bid, px-300, 100), // ghost at px-300
		ev(event.Add, 63*time.Microsecond, 6, event.Bid, px-400, 100),
		ev(event.Exec, 200*time.Millisecond, 6, event.Bid, px-400, 100), // trades through px-300, but after 100 ms
	)
	tr.Finish()
	es := tr.Escapes
	if len(es) != 4 { // cancels of orders 2, 4, 3 and 7
		t.Fatalf("%d escapes", len(es))
	}
	if es[0].Delay != int64(20*time.Microsecond) {
		t.Fatalf("ghost of order 2: delay %d", es[0].Delay)
	}
	if es[1].Delay != int64(29*time.Microsecond) { // order 4's ghost, through-traded at 60us
		t.Fatalf("ghost of order 4: delay %d", es[1].Delay)
	}
	if es[2].Delay != int64(20*time.Microsecond) { // order 3's ghost at px, 0 ahead, traded through at 60us
		t.Fatalf("ghost of order 3: delay %d", es[2].Delay)
	}
	if es[3].Delay != -1 { // too late
		t.Fatalf("ghost of order 7: delay %d", es[3].Delay)
	}
	if math.IsNaN(es[0].Markout[0]) || !math.IsNaN(es[3].Markout[0]) {
		t.Fatal("escaped fill without markout")
	}
}

// TEST-M-9: reactions after a new inside order.
func TestEMP11_Reactions(t *testing.T) {
	tr := NewTracker()
	feed(tr,
		ev(event.Add, 0, 1, event.Bid, px, 100),
		ev(event.Add, 0, 2, event.Ask, px+400, 100),
		ev(event.Add, time.Microsecond, 3, event.Bid, px+100, 100),     // new inside: watch starts
		ev(event.Add, 4*time.Microsecond, 4, event.Bid, px+100, 200),   // joins after 3 us
		ev(event.Add, 31*time.Microsecond, 5, event.Bid, px+200, 100),  // steps ahead after 30 us (and is a new watch)
		ev(event.Add, 501*time.Microsecond, 6, event.Ask, px+300, 100), // opposite touch changes
	)
	// orders 1 and 2 arrived into empty sides: new inside orders too; order 3 is the third reaction
	r := tr.Reactions[2]
	if r.Price != px+100 || r.Joined[0] != 200 || r.Joined[5] != 200 || r.StepAhead != int64(30*time.Microsecond) {
		t.Fatalf("%+v", r)
	}
	if r.OppChange != -1 { // the watch moved to order 5 at 31 us
		t.Fatalf("first watch opposite change %d", r.OppChange)
	}
	if r2 := tr.Reactions[3]; r2.OppChange != int64(470*time.Microsecond) {
		t.Fatalf("second watch %+v", r2)
	}
	rows := tr.ReactionSummary()
	if rows[0].N != 5 || !near(rows[0].MeanJoined, 200.0/5) {
		t.Fatalf("%+v", rows[0])
	}
}

// TEST-M-10: hidden prints per minute.
func TestEMP12_HiddenMinutes(t *testing.T) {
	tr := NewTracker()
	feed(tr,
		ev(event.Add, 0, 1, event.Bid, px, 100),
		ev(event.Add, 0, 2, event.Ask, px+200, 100),
		ev(event.TradeHidden, time.Second, 0, event.None, px+100, 300), // midpoint
		ev(event.TradeHidden, time.Second, 0, event.None, px+50, 200),  // inside, not mid
		ev(event.TradeHidden, time.Minute, 0, event.None, px, 100),     // at the bid, next minute
	)
	m := (t0 - tr.open) / int64(time.Minute)
	if h := tr.Hidden[m]; h.MidShares != 300 || h.InsideShares != 200 || h.MidPrints != 1 {
		t.Fatalf("%+v", h)
	}
	if h := tr.Hidden[m+1]; h.TouchShares != 100 {
		t.Fatalf("%+v", h)
	}
}

// Markout sign: a bid filled at $150.00 with the midpoint later at $150.005 earns half a cent.
func TestEMP4_MarkoutSign(t *testing.T) {
	tr := NewTracker()
	feed(tr,
		ev(event.Add, 0, 1, event.Bid, px, 100),
		ev(event.Add, 0, 2, event.Ask, px+100, 100),
		ev(event.Exec, time.Microsecond, 1, event.Bid, px, 100),
		ev(event.Add, 2*time.Microsecond, 3, event.Bid, px, 100),
	)
	tr.Finish()
	if got := tr.Chains[0].Markout[1]; !near(got, 0.005) { // 1 ms: mid (150.00+150.01)/2
		t.Fatalf("markout %v", got)
	}
}

// The whole day of the committed sample runs, and twice gives the same tables (C-3).
func TestEMP_RunDeterministic(t *testing.T) {
	var evs []event.Event
	for i := 0; i < 2000; i++ {
		side := event.Bid
		price := int64(px - 100*int64(i%5))
		if i%2 == 1 {
			side, price = event.Ask, px+100+100*int64(i%5)
		}
		evs = append(evs, ev(event.Add, time.Duration(i)*time.Millisecond, uint64(i+1), side, price, 100))
		if i%3 == 0 {
			evs = append(evs, ev(event.Exec, time.Duration(i)*time.Millisecond+1, uint64(i+1), side, price, 100))
		} else if i%3 == 1 {
			evs = append(evs, ev(event.Cancel, time.Duration(i)*time.Millisecond+2, uint64(i+1), side, price, 100))
		}
	}
	a := Run("X", "2026-01-05", evs, Options{MinRests: []int64{int64(20 * time.Microsecond)}})
	b := Run("X", "2026-01-05", evs, Options{MinRests: []int64{int64(20 * time.Microsecond)}})
	if len(a.Curves) == 0 || len(a.Curves) != len(b.Curves) || len(a.Match) == 0 {
		t.Fatalf("%d %d curves, %d match rows", len(a.Curves), len(b.Curves), len(a.Match))
	}
	for i := range a.Curves {
		x, y := a.Curves[i], b.Curves[i]
		if x.Key != y.Key || x.N != y.N || !(x.FillProb == y.FillProb || math.IsNaN(x.FillProb) && math.IsNaN(y.FillProb)) {
			t.Fatalf("row %d differs: %+v %+v", i, x, y)
		}
	}
	if _, err := a.Write(t.TempDir()); err != nil {
		t.Fatal(err)
	}
}

// Group codes give the same keys as the string keys.
func TestEMP9_GroupCodeKeys(t *testing.T) {
	st := State{Pos: PosTouchJoin, Rank: 5, SpreadTicks: 2, Size: 300, TOD: TODClose15, Imb: ImbOwnLight, Vol: 12, AtMid: true}
	for _, g := range append(Groupings, MatchLevels...) {
		for _, side := range []int8{event.Bid, event.Ask} {
			if a, b := KeyOf(g, st.GroupCode(g, side)), st.Key(g, side); a != b {
				t.Fatalf("%v: %q vs %q", g, a, b)
			}
		}
	}
}

// TEST-M-13 (unit part): the split is stable and about even.
func TestEMP15_Split(t *testing.T) {
	n := 0
	for id := uint64(1); id <= 100000; id++ {
		n += half(id)
	}
	if n < 49000 || n > 51000 || half(12345) != half(12345) {
		t.Fatalf("split %d", n)
	}
}
