package overlay

import (
	"strings"
	"testing"

	"github.com/larytet/ticksim/event"
)

const (
	P   = 1000000 // $100.00
	T   = 100     // one tick
	B   = event.Bid
	A   = event.Ask
	sec = int64(1e9)
)

type seqGen struct{ n uint64 }

func (g *seqGen) ev(kind event.Kind, ts int64, id uint64, side int8, price int64, size int32) event.Event {
	g.n++
	return event.Event{Ts: ts, Seq: g.n, Kind: kind, OrderID: id, Side: side, Price: price, Size: size}
}

// base: bids 100 at P (ids 1, 2), asks 100 at P+T (id 9); returns the events.
func base(g *seqGen) []event.Event {
	return []event.Event{
		g.ev(event.Add, 10, 1, B, P, 100),
		g.ev(event.Add, 10, 2, B, P, 100),
		g.ev(event.Add, 10, 9, A, P+T, 100),
	}
}

func run(s *Sim, evs ...event.Event) {
	for i := range evs {
		s.Step(&evs[i])
	}
}

func rules(t *testing.T, s *Sim, want ...uint8) {
	t.Helper()
	if len(s.Fills) != len(want) {
		t.Fatalf("fills %+v, want rules %v", s.Fills, want)
	}
	for i, f := range s.Fills {
		if f.Rule != want[i] {
			t.Fatalf("fill %d rule %d, want %d (%+v)", i, f.Rule, want[i], s.Fills)
		}
	}
}

// postAfter makes the strategy post one order after the event with the given seq.
func postAfter(s *Sim, seq uint64, side int8, price int64, size int32, id *int32) {
	s.OnEvent = func(s *Sim, ev *event.Event) {
		if ev.Seq == seq {
			*id = s.Post(side, price, size)
		}
	}
}

// TEST-O-1: latency and arrival cost.
func TestOVL1_Latency(t *testing.T) {
	g := &seqGen{}
	s := New(Config{Latency: Latency{Decide: 5, Order: 20, Cancel: 7}, Rules: DefaultRules()})
	var id int32 = -1
	evs := base(g)
	postAfter(s, 3, B, P, 50, &id)
	evs = append(evs,
		g.ev(event.Add, 30, 3, B, P, 100), // 10+5+20 = 35: before our arrival, ahead of us
		g.ev(event.Exec, 35, 1, B, P, 40), // at 35: still applied before our order lands
		g.ev(event.Add, 35, 4, B, P, 100), // same ns, after: still ahead of us
		g.ev(event.Add, 36, 5, B, P, 100), // after us
	)
	run(s, evs...)
	o := s.Orders[id]
	if o.Decided != 10 || o.Lands != 35 || o.Status != Live {
		t.Fatalf("%+v", o)
	}
	if o.QueueArrival != 4 || o.AheadArrival != 60+100+100+100 {
		t.Fatalf("queue %d ahead %d", o.QueueArrival, o.AheadArrival)
	}
	if o.ArrivalAdded != 200 || o.ArrivalExecuted != 40 {
		t.Fatalf("arrival cost %d %d", o.ArrivalAdded, o.ArrivalExecuted)
	}
	// a cancel sent after the event at 36 takes effect at 36+5+7 = 48
	s.OnEvent = func(s *Sim, ev *event.Event) {
		if ev.Seq == g.n {
			s.Cancel(id)
		}
	}
	run(s, g.ev(event.Add, 40, 6, A, P+2*T, 100))
	s.OnEvent = nil
	run(s, g.ev(event.Add, 52, 7, A, P+2*T, 100)) // a cancel at 40+5+7 = 52 comes after the events at 52
	if s.Orders[id].Status != Live {
		t.Fatal("cancelled before its time")
	}
	run(s, g.ev(event.Add, 53, 8, A, P+2*T, 100))
	if o := s.Orders[id]; o.Status != Cancelled || o.End != 52 || o.CancelSent != 40 {
		t.Fatalf("%+v", o)
	}
}

// TEST-O-2, TEST-O-3, TEST-O-4, TEST-O-8: queue within a nanosecond, shares ahead, rule 1, rule 7.
func TestOVL3_QueueAndRule1(t *testing.T) {
	g := &seqGen{}
	s := New(Config{Rules: DefaultRules()})
	var id int32 = -1
	evs := base(g)
	postAfter(s, 3, B, P, 50, &id)
	run(s, evs...)
	run(s, g.ev(event.Add, 20, 3, B, P, 100)) // behind us
	if s.Orders[id].Ahead != 200 {
		t.Fatalf("ahead %d", s.Orders[id].Ahead)
	}
	run(s,
		g.ev(event.Reduce, 21, 1, B, P, 30), // 170
		g.ev(event.Exec, 22, 1, B, P, 70),   // 100: rule 1, no fill
		g.ev(event.Cancel, 23, 2, B, P, 60), // the order ahead cancels... size remaining 100
	)
	if len(s.Fills) != 0 || s.Orders[id].Ahead != 0 {
		t.Fatalf("ahead %d fills %v", s.Orders[id].Ahead, s.Fills)
	}
	run(s, g.ev(event.Exec, 24, 3, B, P, 30)) // the order behind us executes: rule 2 fills us first
	rules(t, s, 2)
	if o := s.Orders[id]; o.Rem != 20 || o.Status != Live {
		t.Fatalf("partial: %+v", o)
	}
	run(s, g.ev(event.Exec, 25, 3, B, P, 30)) // rule 7: the remainder kept its place
	rules(t, s, 2, 2)
	if o := s.Orders[id]; o.Status != Filled || o.End != 25 {
		t.Fatalf("%+v", o)
	}
}

// TEST-O-5, TEST-O-17: a trade through fills us first, once per share of a sweep.
func TestOVL4_Rule3AndSweeps(t *testing.T) {
	g := &seqGen{}
	s := New(Config{Rules: DefaultRules()})
	var id int32 = -1
	evs := base(g)
	postAfter(s, 3, B, P, 150, &id)
	run(s, evs...)
	run(s,
		g.ev(event.Add, 20, 3, B, P-T, 100),
		g.ev(event.Add, 20, 4, B, P-2*T, 100),
		g.ev(event.Exec, 30, 1, B, P, 100), // rule 1
		g.ev(event.Exec, 30, 2, B, P, 100), // rule 1
		g.ev(event.Exec, 30, 3, B, P-T, 100),
		g.ev(event.Exec, 30, 4, B, P-2*T, 100),
	)
	rules(t, s, 3, 3)
	if s.Fills[0].Size != 100 || s.Fills[1].Size != 50 || s.Fills[0].Sweep != s.Fills[1].Sweep {
		t.Fatalf("%+v", s.Fills)
	}
	w := s.Sweeps[s.Fills[0].Sweep]
	if w.Shares != 400 || w.Levels != 3 || w.Worst != P-2*T {
		t.Fatalf("sweep %+v", w)
	}
	run(s, g.ev(event.Add, 40, 5, B, P-T, 100), g.ev(event.Exec, 41, 5, B, P-T, 10))
	if len(s.Sweeps) != 2 {
		t.Fatalf("%d sweeps", len(s.Sweeps))
	}
}

// TEST-O-6, TEST-O-7, TEST-O-16: quote moves and hidden prints never fill (rule 8 only when switched on).
func TestOVL4_Rules5_6_8(t *testing.T) {
	for _, r8 := range []bool{false, true} {
		g := &seqGen{}
		rs := DefaultRules()
		rs.Rule8 = r8
		s := New(Config{Rules: rs})
		var id int32 = -1
		evs := base(g)
		postAfter(s, 3, B, P, 100, &id)
		run(s, evs...)
		run(s,
			g.ev(event.Add, 20, 3, A, P, 100), // the ask moves onto our price: no print
			g.ev(event.Cancel, 21, 3, A, P, 100),
			g.ev(event.TradeHidden, 22, 0, event.None, P, 30),    // at our price
			g.ev(event.TradeHidden, 23, 0, event.None, P-T, 20),  // through
			g.ev(event.TradeHidden, 24, 0, event.None, P+50, 10), // inside the spread above our bid
			g.ev(event.Cross, 25, 0, event.None, P, 1000),
		)
		s.Finish()
		o := s.Orders[id]
		if o.HiddenAt != 30 || o.HiddenThrough != 20 || o.HiddenInside != 10 || o.CrossShares != 1000 {
			t.Fatalf("traded past %+v", o)
		}
		if r8 {
			rules(t, s, 8)
		} else {
			rules(t, s)
		}
	}
}

// TEST-O-9: cancel race.
func TestOVL6_CancelRace(t *testing.T) {
	g := &seqGen{}
	s := New(Config{Latency: Latency{Cancel: 100}, Rules: DefaultRules()})
	var id int32 = -1
	evs := base(g)
	postAfter(s, 3, B, P+50, 100, &id) // new inside
	run(s, evs...)
	s.OnEvent = func(s *Sim, ev *event.Event) {
		if ev.Seq == 4 {
			s.Cancel(id)
		}
	}
	run(s,
		g.ev(event.Add, 20, 4, A, P+2*T, 100), // cancel sent: effective at 120
		g.ev(event.Exec, 119, 1, B, P, 40),    // the old touch trades: rule 4 fills us before the cancel lands
		g.ev(event.Exec, 120, 1, B, P, 40),    // at 120: still before the cancel
		g.ev(event.Exec, 121, 1, B, P, 20),    // too late
	)
	o := s.Orders[id]
	if o.Filled != 80 || o.FilledAfterCancelSent != 80 || o.Status != Cancelled || o.End != 120 {
		t.Fatalf("%+v", o)
	}
	rules(t, s, 4, 4)
}

// TEST-O-10, TEST-O-12, TEST-O-13, TEST-O-15: alone at a new price; a recorded order that got there first takes
// the front; rules 2 and 4, and with them off.
func TestOVL3_NewPriceAndSwitches(t *testing.T) {
	for _, on := range []bool{true, false} {
		g := &seqGen{}
		s := New(Config{Latency: Latency{Order: 10}, Rules: Rules{Rule2: on, Rule4: on}})
		var a, b int32 = -1, -1
		evs := base(g)
		s.OnEvent = func(s *Sim, ev *event.Event) {
			if ev.Seq == 3 {
				a = s.Post(B, P+70, 100) // lands at 20, alone and better than the recorded touch
				b = s.Post(B, P+60, 100) // lands at 20, but a recorded order gets there at 15
			}
		}
		run(s, evs...)
		s.OnEvent = nil
		run(s, g.ev(event.Add, 15, 5, B, P+60, 100), g.ev(event.Add, 25, 7, A, P+2*T, 100))
		oa, ob := s.Orders[a], s.Orders[b]
		if !oa.NewInside || ob.NewInside || ob.Ahead != 100 || ob.QueueArrival != 1 {
			t.Fatalf("%+v\n%+v", oa, ob)
		}
		run(s,
			g.ev(event.Exec, 30, 5, B, P+60, 100), // the old touch trades: a first (rule 4); for b it was ahead (rule 1)
			g.ev(event.Add, 32, 6, B, P+60, 100),
			g.ev(event.Exec, 33, 6, B, P+60, 50), // behind b: rule 2
		)
		if on {
			rules(t, s, 4, 2)
			if s.Fills[0].Order != a || s.Fills[1].Order != b || s.Fills[1].Size != 50 {
				t.Fatalf("%+v", s.Fills)
			}
		} else {
			rules(t, s, 3) // a trade through a is certain: rule 3 even with rule 4 off
			if s.Fills[0].Order != a || s.Fills[0].Size != 100 {
				t.Fatalf("%+v", s.Fills)
			}
		}
	}
}

// An execution printed at a better price than displayed (ITCH C) counts at the printed price: ours at the displayed
// price are not reached (no rule 2), ours at the printed price or through it fill (rule 3). An E fills by rules 2, 3.
func TestOVL_ExecPricePrint(t *testing.T) {
	for _, c := range []event.Kind{event.Exec, event.ExecPrice} {
		g := &seqGen{}
		s := New(Config{Rules: DefaultRules()})
		var id int32 = -1
		evs := base(g)
		postAfter(s, 3, B, P, 100, &id) // lands at 10, behind ids 1 and 2
		evs = append(evs,
			g.ev(event.Exec, 20, 1, B, P, 100),
			g.ev(event.Exec, 20, 2, B, P, 100),  // nothing ahead of us now
			g.ev(event.Add, 21, 3, B, P, 100),   // behind us
			g.ev(c, 30, 3, B, P, 50),            // the order behind us: E rule 2; C printed at P+T: not reached
			g.ev(event.Add, 40, 4, B, P-T, 100), // a worse level
			g.ev(c, 50, 4, B, P-T, 100),         // displayed through our price, printed at it for C: rule 3 both
		)
		if c == event.ExecPrice {
			evs[6].Price, evs[8].Price = P+T, P
		}
		run(s, evs...)
		if c == event.Exec {
			rules(t, s, 2, 3)
		} else {
			rules(t, s, 3)
		}
	}
}

// TEST-O-11: replace loses priority for our order too; replace of a filled order is rejected.
func TestOVL_ReplaceLosesPriority(t *testing.T) {
	g := &seqGen{}
	s := New(Config{Rules: DefaultRules()})
	var id, nid int32 = -1, -1
	evs := base(g)
	postAfter(s, 3, B, P, 100, &id)
	run(s, evs...)
	run(s, g.ev(event.Add, 20, 3, B, P, 100))
	s.OnEvent = func(s *Sim, ev *event.Event) {
		if ev.Seq == g.n {
			nid = s.Replace(id, P, 100)
		}
	}
	run(s, g.ev(event.Add, 21, 4, A, P+2*T, 100))
	s.OnEvent = nil
	run(s, g.ev(event.Add, 22, 5, A, P+2*T, 100))
	if s.Orders[id].Status != Cancelled || s.Orders[nid].Status != Live || s.Orders[nid].Ahead != 300 {
		t.Fatalf("%+v\n%+v", s.Orders[id], s.Orders[nid])
	}
}

// A marketable order is rejected until taking orders exist (step 4).
func TestOVL5_MarketableRejected(t *testing.T) {
	g := &seqGen{}
	s := New(Config{Rules: DefaultRules()})
	var id int32 = -1
	evs := base(g)
	postAfter(s, 3, B, P+T, 100, &id)
	run(s, evs...)
	run(s, g.ev(event.Add, 20, 3, B, P, 100))
	if s.Orders[id].Status != Rejected {
		t.Fatalf("%+v", s.Orders[id])
	}
}

// Shared fills: one execution's shares fill our orders once, in priority order; independent mode gives each its own.
func TestOVL_SharedBudget(t *testing.T) {
	for _, ind := range []bool{false, true} {
		g := &seqGen{}
		s := New(Config{Rules: DefaultRules(), Independent: ind})
		var a, b int32
		evs := base(g)
		s.OnEvent = func(s *Sim, ev *event.Event) {
			if ev.Seq == 3 {
				a = s.Post(B, P+50, 60)
				b = s.Post(B, P+20, 60)
			}
		}
		run(s, evs...)
		s.OnEvent = nil
		run(s, g.ev(event.Exec, 20, 1, B, P, 100))
		fa, fb := s.Orders[a].Filled, s.Orders[b].Filled
		if !ind && (fa != 60 || fb != 40) || ind && (fa != 60 || fb != 60) {
			t.Fatalf("independent=%v: %d %d", ind, fa, fb)
		}
	}
}

// TEST-O-14: taking orders consume displayed size level by level, never more than displayed, up to a limit; what
// they took is hidden until the next recorded event at that level.
func TestOVL5_Taking(t *testing.T) {
	g := &seqGen{}
	s := New(Config{Latency: Latency{Order: 5}, Rules: DefaultRules()})
	var a, b, c int32 = -1, -1, -1
	evs := []event.Event{
		g.ev(event.Add, 10, 1, B, P, 100),
		g.ev(event.Add, 10, 2, A, P+T, 100),
		g.ev(event.Add, 10, 3, A, P+2*T, 50),
		g.ev(event.Add, 10, 4, A, P+3*T, 500),
	}
	s.OnEvent = func(s *Sim, ev *event.Event) {
		if ev.Seq == 4 {
			a = s.Take(B, 200, P+2*T) // 100 at P+T, 50 at P+2*T; the limit stops it there
			b = s.Take(B, 120, 0)     // same time, after a: the first two levels are gone, 120 at P+3*T
		}
	}
	run(s, evs...)
	s.OnEvent = nil
	run(s, g.ev(event.Add, 20, 9, B, P-T, 100)) // lands both at 15
	oa, ob := s.Orders[a], s.Orders[b]
	if oa.Filled != 150 || oa.Status != Cancelled || ob.Filled != 120 || ob.Status != Filled {
		t.Fatalf("%+v\n%+v", oa, ob)
	}
	if len(s.Fills) != 3 || s.Fills[0].Price != P+T || s.Fills[1].Price != P+2*T || s.Fills[2].Price != P+3*T || !s.Fills[2].Taker {
		t.Fatalf("%+v", s.Fills)
	}
	if got := s.Available(A, P+3*T); got != 380 {
		t.Fatalf("available %d", got)
	}
	run(s, g.ev(event.Reduce, 21, 4, A, P+3*T, 10)) // the next event at that level: what we took is visible again
	if got := s.Available(A, P+3*T); got != 490 {
		t.Fatalf("available after recovery %d", got)
	}
	s.OnEvent = func(s *Sim, ev *event.Event) {
		if ev.Seq == g.n {
			c = s.Take(B, 1000, 0)
		}
	}
	run(s, g.ev(event.Add, 30, 10, B, P-T, 100))
	s.OnEvent = nil
	run(s, g.ev(event.Add, 40, 11, B, P-2*T, 100))
	if oc := s.Orders[c]; oc.Filled != 490 || oc.Status != Cancelled { // P+T and P+2*T stay hidden: no event there since
		t.Fatalf("%+v", oc)
	}
}

// Recovery after a time instead of the next event.
func TestOVL5_RecoverAfter(t *testing.T) {
	g := &seqGen{}
	s := New(Config{Rules: DefaultRules(), RecoverAfter: 100})
	s.OnEvent = func(s *Sim, ev *event.Event) {
		if ev.Seq == 2 {
			s.Take(B, 60, 0) // lands at 20, after every event at 20
		}
	}
	run(s, g.ev(event.Add, 10, 2, A, P+T, 100), g.ev(event.Add, 20, 3, B, P, 100))
	s.OnEvent = nil
	run(s, g.ev(event.Add, 21, 6, B, P-T, 1))
	if got := s.Available(A, P+T); got != 40 {
		t.Fatal(got)
	}
	run(s, g.ev(event.Add, 50, 4, A, P+T, 1)) // an event at the level does not recover it with this rule
	if got := s.Available(A, P+T); got != 41 {
		t.Fatal(got)
	}
	run(s, g.ev(event.Add, 200, 5, B, P, 1))
	if got := s.Available(A, P+T); got != 101 {
		t.Fatal(got)
	}
}

// TEST-V-4 (unit) and TEST-O-15: conservation and the paired run with rules 2 and 4 off.
func TestVAL5_ConservationAndPair(t *testing.T) {
	g := &seqGen{}
	evs := []event.Event{
		g.ev(event.Add, 10, 1, B, P, 100),
		g.ev(event.Add, 10, 9, A, P+T, 100),
		g.ev(event.Add, 12, 2, B, P, 100),
		g.ev(event.Exec, 20, 1, B, P, 100), // ours at P+50 is new inside: rule 4, 60 shares
		g.ev(event.Exec, 21, 2, B, P, 30),  // the rest of ours: rule 4, 40; ours at P: rule 2 (order 2 is behind it)
		g.ev(event.Add, 22, 3, B, P-T, 100),
		g.ev(event.Exec, 30, 2, B, P, 70),    // rule 2 again for ours at P
		g.ev(event.Exec, 30, 3, B, P-T, 100), // through P: rule 3
	}
	strategy := func(s *Sim, ev *event.Event) {
		if ev.Seq == 2 {
			s.Post(B, P+50, 100)
			s.Post(B, P, 150)
		}
	}
	p := NewPair(Config{Rules: DefaultRules()}, strategy)
	for i := range evs {
		p.Step(&evs[i])
	}
	p.Finish()
	c := p.With.Conservation()
	if c.Violations != 0 || c.Displaced[4] != 100 || c.Displaced[2] != 100 || c.Displaced[3] != 50 {
		t.Fatalf("%+v\n%+v", c, p.With.Fills)
	}
	a, b := p.With.Summary(), p.Without.Summary()
	if b.Shares[2] != 0 || b.Shares[4] != 0 || b.Shares[3] == 0 {
		t.Fatalf("without: %+v", b)
	}
	if a.Shares[1] != b.Shares[1] {
		t.Fatal("rule 1 changed")
	}
	var buf strings.Builder
	p.Write(&buf, "X")
	if !strings.Contains(buf.String(), "conservation (VAL-5): 0 of") {
		t.Fatal(buf.String())
	}
}

// Rule 9 (optimistic only): an opposite quote reaching our price fills us; an execution at our price fills us
// whatever is ahead.
func TestOVL_Rule9Touch(t *testing.T) {
	g := &seqGen{}
	s := New(Config{Rules: Rules{Touch: true}})
	var a, b int32
	evs := base(g)
	s.OnEvent = func(s *Sim, ev *event.Event) {
		if ev.Seq == 3 {
			a = s.Post(B, P, 50)      // behind 200 shares
			b = s.Post(A, P+2*T, 100) // above the ask
		}
	}
	run(s, evs...)
	s.OnEvent = nil
	run(s, g.ev(event.Exec, 20, 1, B, P, 30), g.ev(event.Add, 21, 5, B, P+2*T, 10))
	if s.Orders[a].Filled != 30 || s.Orders[b].Status != Filled {
		t.Fatalf("%+v\n%+v", s.Orders[a], s.Orders[b])
	}
	rules(t, s, 9, 9)
}
