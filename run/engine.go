// Package run runs a strategy over the market simulation: it is the only package that knows both sides. It merges
// the event streams of several symbols (STR-2), gives the strategy one account per symbol backed by an overlay
// simulation (package overlay), keeps the accounting, and writes the outputs (OUT-1). Several engines (variants
// of one run: the range of OUT-4, latencies, stress settings) step through one merged stream in parallel.
package run

import (
	"sort"

	"github.com/larytet/ticksim/book"
	"github.com/larytet/ticksim/event"
	"github.com/larytet/ticksim/overlay"
	"github.com/larytet/ticksim/strategy"
)

// Fees in dollars per share: the maker rebate received on passive fills and the fee paid by taking orders.
type Fees struct {
	Rebate  float64
	TakeFee float64
}

// DefaultFees are typical Nasdaq top-tier values.
var DefaultFees = Fees{Rebate: 0.0020, TakeFee: 0.0030}

// Config of one engine.
type Config struct {
	Name   string // the variant: "point", "pessimistic", "optimistic", "latency 20us", ...
	Sim    overlay.Config
	Fees   Fees
	Groups map[string]string // symbol -> group, for netted inventory (STR-2)
}

// Engine runs one strategy instance over the symbols of a run.
type Engine struct {
	Cfg     Config
	Strat   strategy.Strategy
	Symbols []string
	Accts   []*Account

	onFill strategy.FillListener
	groups map[string]*int64
}

// NewEngine makes an engine; the strategy must be a fresh instance.
func NewEngine(cfg Config, symbols []string, strat strategy.Strategy) *Engine {
	e := &Engine{Cfg: cfg, Strat: strat, Symbols: symbols, groups: map[string]*int64{}}
	e.onFill, _ = strat.(strategy.FillListener)
	for i, sym := range symbols {
		a := &Account{eng: e, idx: i, sym: sym, Sim: overlay.New(cfg.Sim)}
		if g, ok := cfg.Groups[sym]; ok {
			if e.groups[g] == nil {
				e.groups[g] = new(int64)
			}
			a.group = e.groups[g]
		}
		a.view = view{a}
		sim := a.Sim
		sim.OnEvent = func(_ *overlay.Sim, ev *event.Event) {
			a.settle()
			e.Strat.OnEvent(a.view, ev, a)
		}
		e.Accts = append(e.Accts, a)
	}
	return e
}

// Step applies one event of symbol i.
func (e *Engine) Step(i int, ev *event.Event) {
	a := e.Accts[i]
	// every other symbol's clock moves to this event first, so that an action the strategy takes on another
	// symbol now is timed from this event and not from that symbol's last one (no look-ahead across symbols)
	if len(e.Accts) > 1 {
		for j, b := range e.Accts {
			if j != i {
				b.Sim.Advance(ev.Ts)
				b.settle()
			}
		}
	}
	a.Sim.Step(ev)
	a.settle()
	a.mids.after(a.Sim.Book, ev.Ts)
}

// Finish ends the day: pending actions are carried out, fills settled.
func (e *Engine) Finish() {
	for _, a := range e.Accts {
		a.Sim.Finish()
		a.settle()
	}
}

// Account is one symbol of one engine: the strategy's account and the bookkeeping.
type Account struct {
	Sim *overlay.Sim

	eng   *Engine
	idx   int
	sym   string
	view  view
	group *int64

	settled   int     // fills of Sim already booked
	Inv       int64   // shares held
	Cash      float64 // dollars, excluding fees and rebates
	Rebates   float64
	TakeFees  float64
	MaxAbsInv int64
	Fills     []strategy.Fill
	mids      mids
}

func (a *Account) settle() {
	fs := a.Sim.Fills
	for ; a.settled < len(fs); a.settled++ {
		f := &fs[a.settled]
		o := &a.Sim.Orders[f.Order]
		sf := strategy.Fill{Order: strategy.OrderID(f.Order), Ts: f.Ts, Side: o.Side, Price: f.Price, Size: f.Size, Rule: f.Rule, Taker: f.Taker}
		n := int64(f.Size)
		px := float64(f.Price) / event.PriceScale
		if o.Side == event.Bid {
			a.Inv += n
			a.Cash -= float64(n) * px
		} else {
			a.Inv -= n
			a.Cash += float64(n) * px
		}
		if a.group != nil {
			*a.group += int64(o.Side) * n
		}
		if f.Taker {
			a.TakeFees += float64(n) * a.eng.Cfg.Fees.TakeFee
		} else {
			a.Rebates += float64(n) * a.eng.Cfg.Fees.Rebate
		}
		if v := abs(a.Inv); v > a.MaxAbsInv {
			a.MaxAbsInv = v
		}
		a.Fills = append(a.Fills, sf)
		if a.eng.onFill != nil {
			a.eng.onFill.OnFill(a.view, sf, a)
		}
	}
}

func abs(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}

// strategy.Account

func (a *Account) Now() int64 { return a.Sim.Now() }
func (a *Account) Post(side int8, price int64, size int32) strategy.OrderID {
	return strategy.OrderID(a.Sim.Post(side, price, size))
}
func (a *Account) Take(side int8, size int32, limit int64) strategy.OrderID {
	return strategy.OrderID(a.Sim.Take(side, size, limit))
}
func (a *Account) Cancel(id strategy.OrderID) { a.Sim.Cancel(int32(id)) }
func (a *Account) Replace(id strategy.OrderID, price int64, size int32) strategy.OrderID {
	return strategy.OrderID(a.Sim.Replace(int32(id), price, size))
}
func (a *Account) Order(id strategy.OrderID) strategy.Order {
	o := &a.Sim.Orders[id]
	return strategy.Order{ID: id, Side: o.Side, Price: o.Price, Size: o.Size, Filled: o.Filled, Status: strategy.Status(o.Status), Taker: o.Taker}
}
func (a *Account) OpenOrders() []strategy.OrderID {
	var out []strategy.OrderID
	for i := range a.Sim.Orders {
		if st := a.Sim.Orders[i].Status; st == overlay.Pending || st == overlay.Live {
			out = append(out, strategy.OrderID(i))
		}
	}
	return out
}
func (a *Account) Inventory() int64 { return a.Inv }
func (a *Account) GroupInventory() int64 {
	if a.group != nil {
		return *a.group
	}
	return a.Inv
}

// view is the strategy's read-only book.
type view struct{ a *Account }

func (v view) Symbol() string                { return v.a.sym }
func (v view) BestBid() (int64, int64, bool) { return v.a.Sim.Book.BestBid() }
func (v view) BestAsk() (int64, int64, bool) { return v.a.Sim.Book.BestAsk() }
func (v view) Level(side int8, price int64) (int64, int32, bool) {
	return v.a.Sim.Book.Level(side, price)
}
func (v view) Top(side int8, n int) []book.LevelInfo { return v.a.Sim.Book.Top(side, n) }

// mids is the midpoint series of one symbol, for markouts: twice the midpoint, to stay integer.
type mids struct {
	ts               []int64
	mid2             []int64
	last             int64
	lastBid, lastAsk int64 // the last valid (uncrossed) touch of the day
	// the close: the last valid touch at or before 16:00 New York time. After hours the touch is often a stub quote
	// far from the market, so positions are marked and flattened here, not at the day's last quote.
	closeAt            int64
	closeBid, closeAsk int64
}

func (m *mids) after(b *book.Book, ts int64) {
	bid, _, ok1 := b.BestBid()
	ask, _, ok2 := b.BestAsk()
	if !ok1 || !ok2 || bid >= ask {
		return
	}
	m.lastBid, m.lastAsk = bid, ask
	if m.closeAt == 0 {
		_, m.closeAt = book.RegularHours(ts)
	}
	if ts <= m.closeAt {
		m.closeBid, m.closeAsk = bid, ask
	}
	if v := bid + ask; v != m.last {
		m.ts = append(m.ts, ts)
		m.mid2 = append(m.mid2, v)
		m.last = v
	}
}

// at returns the midpoint (dollars) in force at ts, ok false before the first.
func (m *mids) at(ts int64) (float64, bool) {
	i := sort.Search(len(m.ts), func(i int) bool { return m.ts[i] > ts }) - 1
	if i < 0 {
		return 0, false
	}
	return float64(m.mid2[i]) / 2 / event.PriceScale, true
}

// closeTouch is the touch positions are marked at: the regular close, or the day's last valid touch for a day
// without one (a sample, a day that only trades after hours).
func (m *mids) closeTouch() (bid, ask int64, ok bool) {
	if m.closeAsk > 0 {
		return m.closeBid, m.closeAsk, true
	}
	return m.lastBid, m.lastAsk, m.lastAsk > 0
}

func (m *mids) close() (float64, bool) {
	bid, ask, ok := m.closeTouch()
	return float64(bid+ask) / 2 / event.PriceScale, ok
}
