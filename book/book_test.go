package book

import (
	"reflect"
	"testing"

	"github.com/larytet/ticksim/dfs"
	"github.com/larytet/ticksim/event"
)

const px = 100000 // $10.00

var seq uint64

func ev(kind event.Kind, ts int64, id uint64, side int8, price int64, size int32) event.Event {
	seq++
	return event.Event{Ts: ts, Seq: seq, Kind: kind, OrderID: id, Side: side, Price: price, Size: size}
}

func apply(b *Book, evs ...event.Event) {
	for i := range evs {
		b.Apply(&evs[i])
	}
}

func ids(q []OrderInfo) []uint64 {
	var out []uint64
	for _, o := range q {
		out = append(out, o.ID)
	}
	return out
}

func sizes(q []OrderInfo) []int32 {
	var out []int32
	for _, o := range q {
		out = append(out, o.Size)
	}
	return out
}

// TEST-B-1: FIFO inside a level, same nanosecond ordered by seq.
func TestBOOK1_FIFO(t *testing.T) {
	b := New()
	apply(b,
		ev(event.Add, 1, 1, event.Bid, px, 100),
		ev(event.Add, 1, 2, event.Bid, px, 200), // same ns, higher seq: behind 1
		ev(event.Add, 2, 3, event.Bid, px, 300),
		ev(event.Exec, 3, 1, event.Bid, px, 100),
	)
	q := b.Queue(event.Bid, px)
	if !reflect.DeepEqual(ids(q), []uint64{2, 3}) || !reflect.DeepEqual(sizes(q), []int32{200, 300}) {
		t.Fatalf("queue %+v", q)
	}
	if p, s, ok := b.BestBid(); !ok || p != px || s != 500 {
		t.Fatalf("best bid %d %d %v", p, s, ok)
	}
}

// TEST-B-2: REDUCE keeps priority, REPLACE goes to the back (even a size-down at the same price), CANCEL removes,
// EXEC to zero removes, an emptied level disappears and the best price moves.
func TestBOOK2_PriorityAndLevels(t *testing.T) {
	b := New()
	apply(b,
		ev(event.Add, 1, 1, event.Bid, px, 100),
		ev(event.Add, 1, 2, event.Bid, px, 200),
		ev(event.Add, 1, 3, event.Bid, px-100, 300),
		ev(event.Reduce, 2, 1, event.Bid, px, 30),
	)
	if got := ids(b.Queue(event.Bid, px)); !reflect.DeepEqual(got, []uint64{1, 2}) {
		t.Fatalf("reduce lost priority: %v", got)
	}
	r := ev(event.Replace, 3, 1, event.Bid, px, 50)
	r.NewOrderID = 11
	apply(b, r)
	if got := ids(b.Queue(event.Bid, px)); !reflect.DeepEqual(got, []uint64{2, 11}) {
		t.Fatalf("replace kept priority: %v", got)
	}
	apply(b, ev(event.Cancel, 4, 2, event.Bid, px, 200), ev(event.Exec, 5, 11, event.Bid, px, 50))
	if q := b.Queue(event.Bid, px); q != nil {
		t.Fatalf("level not removed: %v", q)
	}
	if p, _, _ := b.BestBid(); p != px-100 {
		t.Fatalf("best bid %d", p)
	}
	if b.Live() != 1 {
		t.Fatalf("live %d", b.Live())
	}
	rep := b.Finish()
	if rep.NegativeSize+rep.SideMismatch+rep.PriceMismatch+rep.CancelSizeMismatch+rep.UnknownTotal() != 0 {
		t.Fatalf("clean sequence reported problems: %+v", rep)
	}
}

// TEST-B-3: hidden trades and crosses do not touch the book.
func TestBOOK2_HiddenAndCross(t *testing.T) {
	b := New()
	apply(b, ev(event.Add, 1, 1, event.Bid, px, 100), ev(event.Add, 1, 2, event.Ask, px+100, 100))
	before := [2][]LevelInfo{b.Top(event.Bid, 5), b.Top(event.Ask, 5)}
	apply(b, ev(event.TradeHidden, 2, 0, event.Bid, px+50, 500), ev(event.Cross, 3, 0, event.None, px, 9000))
	after := [2][]LevelInfo{b.Top(event.Bid, 5), b.Top(event.Ask, 5)}
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("book changed: %v -> %v", before, after)
	}
}

// TEST-B-4: problems are counted and never repaired; crossed time is summed.
func TestBOOK4_IntegrityCounts(t *testing.T) {
	b := New()
	apply(b,
		ev(event.Add, 1000, 1, event.Bid, px, 100),
		ev(event.Exec, 1001, 99, event.Bid, px, 10),   // unknown order
		ev(event.Exec, 1002, 1, event.Ask, px, 10),    // side mismatch
		ev(event.Reduce, 1003, 1, event.Bid, px, 500), // more than remains: negative size, order removed
		ev(event.Add, 1004, 2, event.Bid, px, 100),
		ev(event.Add, 1005, 3, event.Ask, px, 100),        // locked
		ev(event.Add, 1010, 4, event.Ask, px-100, 100),    // crossed
		ev(event.Cancel, 1030, 4, event.Ask, px-100, 100), // locked again
		ev(event.Cancel, 1040, 3, event.Ask, px, 100),     // normal
		ev(event.Add, 1050, 2, event.Bid, px, 100),        // duplicate add
	)
	r := b.Finish()
	b2 := New()
	apply(b2, ev(event.Add, 1, 1, event.Bid, px, 0), ev(event.TradeHidden, 2, 0, event.None, px, 300), ev(event.Add, 3, 2, event.Ask, px+100, 100), ev(event.Exec, 4, 2, event.Ask, px+100, 100))
	if r2 := b2.Finish(); r2.ZeroSizeAdds != 1 || r2.SharesByKind[event.TradeHidden] != 300 || r2.SharesByKind[event.Exec] != 100 {
		t.Fatalf("zero adds / shares by kind: %+v", r2)
	}
	if r.UnknownOrder[event.Exec] != 1 || r.UnknownExecs() != 1 || r.SideMismatch != 1 || r.NegativeSize != 1 || r.DuplicateAdds != 1 {
		t.Fatalf("%+v", r)
	}
	if r.CrossedNs != 20 || r.LockedNs != 5+10 || r.CrossedEvents != 1 {
		t.Fatalf("crossed %d locked %d events %d", r.CrossedNs, r.LockedNs, r.CrossedEvents)
	}
	// not repaired: the crossed order stayed in the book while it was live
	if r.Events != 10 || r.ByKind[event.Add] != 5 {
		t.Fatalf("counts %+v", r.ByKind)
	}
}

// TEST-B-6: usable day.
func TestBOOK5_Usable(t *testing.T) {
	r := Report{Events: 100000}
	if ok, _ := r.Usable(); !ok {
		t.Fatal("clean day unusable")
	}
	r.PassSeqGaps = 1
	if ok, why := r.Usable(); ok || len(why) != 1 {
		t.Fatal("gaps not caught")
	}
	r.PassSeqGaps = 0
	r.UnknownOrder[event.Exec] = 10 // 0.01%: at the limit, still usable
	if ok, _ := r.Usable(); !ok {
		t.Fatal("limit is inclusive")
	}
	r.UnknownOrder[event.Exec] = 11
	if ok, _ := r.Usable(); ok {
		t.Fatal("unknown executions not caught")
	}
}

// TEST-B-8: snapshots.
func TestBOOK6_Snapshot(t *testing.T) {
	b := New()
	apply(b,
		ev(event.Add, 1, 1, event.Bid, px, 100),
		ev(event.Add, 1, 2, event.Bid, px, 50),
		ev(event.Add, 1, 3, event.Bid, px-100, 300),
		ev(event.Add, 1, 4, event.Bid, px-300, 10),
		ev(event.Add, 1, 5, event.Ask, px+200, 70),
		ev(event.Add, 1, 6, event.Ask, px+100, 80),
	)
	if got, want := b.Top(event.Bid, 2), []LevelInfo{{px, 150, 2}, {px - 100, 300, 1}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("bids %v", got)
	}
	if got, want := b.Top(event.Ask, 5), []LevelInfo{{px + 100, 80, 1}, {px + 200, 70, 1}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("asks %v", got)
	}
}

// The committed sample rebuilds to the expected end state with a clean report (sample level, DATA-7).
func TestBOOK_Sample(t *testing.T) {
	evs, err := dfs.ReadStream(dfs.Config{Data: "../testdata/sample"}.StreamPath("TEST", "2026-01-05"))
	if err != nil {
		t.Fatal(err)
	}
	b := New()
	for i := range evs {
		b.Apply(&evs[i])
	}
	r := b.Finish()
	if ok, why := r.Usable(); !ok {
		t.Fatal(why)
	}
	if r.LiveAtEnd != 2 || r.CrossedNs != 0 || r.LockedNs != 0 || r.CancelSizeMismatch != 0 || r.PriceMismatch != 0 {
		t.Fatalf("%+v", r)
	}
	if bid, _, _ := b.BestBid(); bid != 99900 {
		t.Fatalf("bid %d", bid)
	}
	if ask, _, _ := b.BestAsk(); ask != 100300 {
		t.Fatalf("ask %d", ask)
	}
}

// BenchmarkBookSynthetic: book rebuild speed on a synthetic stream (PERF-2 on any machine; the host benchmark
// on real data is in host_test.go).
func BenchmarkBookSynthetic(b *testing.B) {
	evs := synthetic(1_000_000)
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		bk := New()
		for i := range evs {
			bk.Apply(&evs[i])
		}
	}
	b.ReportMetric(float64(len(evs))*float64(b.N)/b.Elapsed().Seconds(), "events/s")
}

// synthetic makes a plausible stream: about 4000 live orders near the touch, adds, then executions, cancels and
// replaces, mostly of recent orders.
func synthetic(n int) []event.Event {
	evs := make([]event.Event, 0, n)
	var live []event.Event
	var id uint64
	x := uint64(88172645463325252)
	rnd := func() uint64 { x ^= x << 13; x ^= x >> 7; x ^= x << 17; return x }
	for len(evs) < n {
		r := rnd() % 100
		ts := int64(len(evs)) * 1000
		if (r < 45 && len(live) < 4000) || len(live) < 100 {
			id++
			side := event.Bid
			price := int64(px - 100*int64(rnd()%10))
			if rnd()%2 == 0 {
				side, price = event.Ask, px+100+100*int64(rnd()%10)
			}
			e := event.Event{Ts: ts, Seq: uint64(len(evs)), Kind: event.Add, OrderID: id, Side: side, Price: price, Size: 100}
			evs = append(evs, e)
			live = append(live, e)
			continue
		}
		// recent orders are touched more often, as in real feeds
		k := len(live) - 1 - int(rnd()%uint64(min(len(live), 1+int(rnd()%2)*500+int(rnd()%64))))
		o := live[k]
		live[k] = live[len(live)-1]
		live = live[:len(live)-1]
		e := event.Event{Ts: ts, Seq: uint64(len(evs)), OrderID: o.OrderID, Side: o.Side, Price: o.Price, Size: o.Size}
		switch {
		case r < 80:
			e.Kind = event.Cancel
		case r < 90:
			e.Kind = event.Exec
		default:
			id++
			e.Kind, e.NewOrderID = event.Replace, id
			o.OrderID = id
			live = append(live, o)
		}
		evs = append(evs, e)
	}
	return evs
}

// TEST-E-6 (inference part): the passive side of a hidden print.
func TestEVT7_HiddenPassiveSide(t *testing.T) {
	b := New()
	apply(b, ev(event.Add, 1, 1, event.Bid, px, 100), ev(event.Add, 1, 2, event.Ask, px+200, 100))
	cases := map[int64]int8{px: event.Bid, px - 100: event.Bid, px + 200: event.Ask, px + 300: event.Ask, px + 100: event.None}
	for price, want := range cases {
		if got := b.HiddenPassiveSide(price); got != want {
			t.Errorf("price %d: %d want %d", price, got, want)
		}
	}
	if New().HiddenPassiveSide(px) != event.None {
		t.Error("empty book must be unknown")
	}
}

func TestBOOK6_LevelAndAhead(t *testing.T) {
	b := New()
	apply(b, ev(event.Add, 1, 1, event.Bid, px, 100), ev(event.Add, 1, 2, event.Bid, px, 200), ev(event.Add, 1, 3, event.Bid, px, 300))
	if s, n, ok := b.Level(event.Bid, px); !ok || s != 600 || n != 3 {
		t.Fatalf("level %d %d %v", s, n, ok)
	}
	if n, s, ok := b.Ahead(3); !ok || n != 2 || s != 300 {
		t.Fatalf("ahead %d %d %v", n, s, ok)
	}
	if n, s, _ := b.Ahead(1); n != 0 || s != 0 {
		t.Fatalf("front %d %d", n, s)
	}
	if _, _, ok := b.Level(event.Ask, px); ok {
		t.Fatal("empty level")
	}
}
