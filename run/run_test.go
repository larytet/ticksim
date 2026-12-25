package run

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/larytet/ticksim/book"
	"github.com/larytet/ticksim/event"
	"github.com/larytet/ticksim/overlay"
	"github.com/larytet/ticksim/strategy"
)

const (
	P = 1000000
	T = 100
	B = event.Bid
	A = event.Ask
)

func ev(kind event.Kind, ts int64, seq, id uint64, side int8, price int64, size int32) event.Event {
	return event.Event{Ts: ts, Seq: seq, Kind: kind, OrderID: id, Side: side, Price: price, Size: size}
}

type recorder struct{ seen []string }

func (r *recorder) OnEvent(b strategy.Book, e *event.Event, _ strategy.Account) {
	r.seen = append(r.seen, b.Symbol()+":"+string(rune('0'+e.Seq)))
}

// STR-2: two symbols merged by (ts, seq).
func TestSTR2_Merge(t *testing.T) {
	x := []event.Event{ev(event.Add, 10, 1, 1, B, P, 1), ev(event.Add, 30, 4, 2, B, P, 1), ev(event.Add, 30, 6, 3, B, P, 1)}
	y := []event.Event{ev(event.Add, 10, 2, 1, B, P, 1), ev(event.Add, 20, 3, 2, B, P, 1), ev(event.Add, 30, 5, 3, B, P, 1)}
	r := &recorder{}
	e := NewEngine(Config{Name: "point", Sim: overlay.Config{Rules: overlay.DefaultRules()}}, []string{"X", "Y"}, r)
	if err := Drive([]Source{SliceSource("X", x), SliceSource("Y", y)}, []*Engine{e}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(r.seen, " "); got != "X:1 Y:2 Y:3 X:4 Y:5 X:6" {
		t.Fatal(got)
	}
}

// scripted posts a bid at P on X after event seq 3 and takes 50 on Y after event seq 4.
type scripted struct{}

func (s *scripted) OnEvent(b strategy.Book, e *event.Event, me strategy.Account) {
	switch {
	case e.Seq == 3:
		me.Post(B, P, 100) // lands at 11, behind order 2
	case e.Seq == 4:
		me.Take(B, 50, 0) // lands at 11: 50 at $200.00
	}
}

// Accounting: inventory, cash, rebate, take fee, group netting, the summary (OUT-1).
func TestOUT1_Accounting(t *testing.T) {
	x := []event.Event{
		ev(event.Add, 10, 1, 1, A, P+T, 100),
		ev(event.Add, 11, 3, 2, B, P, 100),
		ev(event.Add, 12, 5, 4, B, P-T, 100),
		ev(event.Exec, 20, 7, 2, B, P, 100),   // the order ahead of us: rule 1
		ev(event.Exec, 21, 8, 4, B, P-T, 100), // trades through our bid at P: rule 3, 100 bought at P
		ev(event.Add, 30, 9, 3, B, P, 100),
	}
	y := []event.Event{
		ev(event.Add, 10, 2, 1, A, 2*P, 100),
		ev(event.Add, 11, 4, 2, B, 2*P-T, 100),
		ev(event.Add, 21, 6, 3, A, 2*P, 100),
	}
	cfg := Config{Name: "point", Sim: overlay.Config{Rules: overlay.DefaultRules()}, Fees: Fees{Rebate: 0.002, TakeFee: 0.003},
		Groups: map[string]string{"X": "g", "Y": "g"}}
	e := NewEngine(cfg, []string{"X", "Y"}, &scripted{})
	if err := Drive([]Source{SliceSource("X", x), SliceSource("Y", y)}, []*Engine{e}); err != nil {
		t.Fatal(err)
	}
	ax, ay := e.Accts[0], e.Accts[1]
	if ax.Inv != 100 || ay.Inv != 50 || ax.GroupInventory() != 150 {
		t.Fatalf("inventory %d %d group %d", ax.Inv, ay.Inv, ax.GroupInventory())
	}
	if math.Abs(ax.Cash+10000) > 1e-6 || math.Abs(ax.Rebates-0.2) > 1e-9 || math.Abs(ay.TakeFees-0.15) > 1e-9 {
		t.Fatalf("cash %v rebates %v fees %v", ax.Cash, ax.Rebates, ay.TakeFees)
	}
	s := e.Summarize("2026-01-05")
	// X closes with bid P, ask P+T: mid P+50; 100 shares marked there: +$0.50, flatten cost half a cent a share
	if math.Abs(s[0].Trading-0.5) > 1e-6 || math.Abs(s[0].FlattenCost-0.5) > 1e-6 || s[0].Rule3Shares != 100 {
		t.Fatalf("%+v", s[0])
	}
	if math.Abs(s[0].Net-(0.5+0.2-0.5)) > 1e-6 {
		t.Fatalf("net %v", s[0].Net)
	}
}

// OUT-4: the optimistic variant fills on a touch the others ignore.
func TestOUT4_Range(t *testing.T) {
	x := []event.Event{
		ev(event.Add, 10, 1, 1, A, P+2*T, 100),
		ev(event.Add, 10, 2, 2, B, P, 100),
		ev(event.Add, 20, 3, 3, A, P+T, 100), // an ask reaches our bid at P+T: a touch, no print
		ev(event.Cancel, 30, 4, 3, A, P+T, 100),
	}
	f := func(strategy.Params) (strategy.Strategy, error) { return &poster{}, nil }
	r, err := Run("poster", "2026-01-05", f, nil, Range(Config{Sim: overlay.Config{Rules: overlay.DefaultRules()}}), []Source{SliceSource("X", x)})
	if err != nil {
		t.Fatal(err)
	}
	got := []int64{}
	for _, e := range r.Engines {
		got = append(got, e.Accts[0].Inv)
	}
	if got[0] != 0 || got[1] != 0 || got[2] != 100 {
		t.Fatalf("%v", got)
	}
	var b bytes.Buffer
	r.WriteText(&b)
	if !strings.Contains(b.String(), "optimistic") {
		t.Fatal(b.String())
	}
}

type poster struct{ done bool }

func (p *poster) OnEvent(_ strategy.Book, _ *event.Event, me strategy.Account) {
	if !p.done {
		me.Post(B, P+T, 100)
		p.done = true
	}
}

// VAL-6: two runs write byte-identical files.
func TestVAL6_RunDeterministic(t *testing.T) {
	var x []event.Event
	for i := uint64(0); i < 3000; i++ {
		side, px := B, int64(P-T*int64(i%3))
		if i%2 == 1 {
			side, px = A, P+T+T*int64(i%3)
		}
		x = append(x, ev(event.Add, int64(i)*1000, 3*i+1, i+1, side, px, 100))
		if i%3 == 0 {
			x = append(x, ev(event.Exec, int64(i)*1000+10, 3*i+2, i+1, side, px, 100))
		}
	}
	f := func(strategy.Params) (strategy.Strategy, error) { return &churn{}, nil }
	dirs := []string{t.TempDir(), t.TempDir()}
	for _, d := range dirs {
		r, err := Run("churn", "2026-01-05", f, nil, Range(Config{Sim: overlay.Config{Latency: overlay.Latency{Order: 500, Cancel: 300}, Rules: overlay.DefaultRules()}}), []Source{SliceSource("X", x)})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.Write(d); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{"fills", "orders", "summary"} {
		a, _ := os.ReadFile(filepath.Join(dirs[0], "churn", "2026-01-05", f+".parquet"))
		b, _ := os.ReadFile(filepath.Join(dirs[1], "churn", "2026-01-05", f+".parquet"))
		if len(a) == 0 || !bytes.Equal(a, b) {
			t.Fatalf("%s differs (%d, %d bytes)", f, len(a), len(b))
		}
	}
}

type churn struct{ n int }

func (c *churn) OnEvent(b strategy.Book, _ *event.Event, me strategy.Account) {
	c.n++
	if c.n%7 == 0 {
		if px, _, ok := b.BestBid(); ok {
			id := me.Post(B, px, 50)
			if c.n%14 == 0 {
				me.Cancel(id)
			}
		}
	}
	if c.n%101 == 0 {
		me.Take(A, 30, 0)
	}
}

// crossPoster remembers Y's account and, on X's event at ts 1000, posts on Y.
type crossPoster struct {
	y   strategy.Account
	id  strategy.OrderID
	now int64
}

func (c *crossPoster) OnEvent(b strategy.Book, e *event.Event, me strategy.Account) {
	if b.Symbol() == "Y" {
		c.y = me
	}
	if b.Symbol() == "X" && e.Ts == 1000 && c.y != nil {
		c.now = c.y.Now()
		c.id = c.y.Post(B, P-T, 100)
	}
}

// STR-2: an action on symbol Y decided on symbol X's event is timed from that event, not from Y's last one.
func TestSTR2_CrossSymbolClock(t *testing.T) {
	x := []event.Event{ev(event.Add, 5, 1, 1, B, P, 100), ev(event.Add, 1000, 3, 2, B, P, 100)}
	y := []event.Event{ev(event.Add, 10, 2, 1, B, P, 100), ev(event.Add, 1010, 4, 2, B, P-T, 100)}
	c := &crossPoster{}
	cfg := Config{Name: "point", Sim: overlay.Config{Latency: overlay.Latency{Order: 20}, Rules: overlay.DefaultRules()}}
	e := NewEngine(cfg, []string{"X", "Y"}, c)
	if err := Drive([]Source{SliceSource("X", x), SliceSource("Y", y)}, []*Engine{e}); err != nil {
		t.Fatal(err)
	}
	o := e.Accts[1].Sim.Orders[c.id]
	if c.now != 1000 || o.Decided != 1000 || o.Lands != 1020 {
		t.Fatalf("now %d, decided %d, lands %d", c.now, o.Decided, o.Lands)
	}
	// it lands after Y's add at 1010, which is ahead of it in the queue
	if o.Ahead != 100 || o.QueueArrival != 1 {
		t.Fatalf("%+v", o)
	}
}

// OUT-1: positions are marked and flattened at the 16:00 New York touch, not at an after-hours stub quote.
func TestOUT1_CloseMark(t *testing.T) {
	_, close := book.RegularHours(1797886800000000000) // 2026-12-21
	b := book.New()
	var m mids
	add := func(ts int64, id uint64, side int8, price int64) {
		e := ev(event.Add, ts, id, id, side, price, 100)
		b.Apply(&e)
		m.after(b, ts)
	}
	add(close-2e9, 1, B, P)
	add(close-1e9, 2, A, P+T) // the 16:00 touch: P / P+T
	cancel := func(ts int64, id uint64) {
		e := ev(event.Cancel, ts, 10+id, id, 0, 0, 100)
		b.Apply(&e)
		m.after(b, ts)
	}
	cancel(close+60e9, 1)
	add(close+61e9, 3, B, P/100) // after hours: a stub bid at 1% of the price
	mid, ok := m.close()
	bid, ask, _ := m.closeTouch()
	if !ok || bid != P || ask != P+T || mid != float64(2*P+T)/2/event.PriceScale {
		t.Fatalf("close %v %v, touch %d/%d", mid, ok, bid, ask)
	}
	// a day without regular hours falls back to its last valid touch
	var early mids
	b2 := book.New()
	for _, e := range []event.Event{ev(event.Add, close+1e9, 1, 1, B, P, 100), ev(event.Add, close+2e9, 2, 2, A, P+2*T, 100)} {
		b2.Apply(&e)
		early.after(b2, e.Ts)
	}
	if bid, ask, ok := early.closeTouch(); !ok || bid != P || ask != P+2*T {
		t.Fatalf("fallback %d/%d %v", bid, ask, ok)
	}
}
