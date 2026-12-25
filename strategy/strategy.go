// Package strategy is what a strategy sees (STR-1): a read-only view of one symbol's book, the event that just
// happened, and an account to act through. It does not depend on the simulator: package run connects the two, so
// a strategy can be written, tested and kept elsewhere (another module) without touching the market simulation.
package strategy

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/larytet/ticksim/book"
	"github.com/larytet/ticksim/event"
)

// OrderID identifies one of our orders within a run.
type OrderID int32

// Book is the displayed book of one symbol through the current event (OVL-1): our own orders are not in it.
type Book interface {
	Symbol() string
	BestBid() (price, size int64, ok bool)
	BestAsk() (price, size int64, ok bool)
	Level(side int8, price int64) (shares int64, orders int32, ok bool)
	Top(side int8, n int) []book.LevelInfo
}

// Status of one of our orders.
type Status uint8

const (
	Pending Status = iota // sent, not arrived yet
	Live
	Filled
	Cancelled
	Rejected
)

var statusNames = []string{"pending", "live", "filled", "cancelled", "rejected"}

func (s Status) String() string { return statusNames[s] }

// Order is the state of one of our orders as the strategy may know it.
type Order struct {
	ID     OrderID
	Side   int8
	Price  int64 // the limit; for a taking order 0 means none
	Size   int32
	Filled int32
	Status Status
	Taker  bool
}

// Fill is one fill of one of our orders. Rule is the fill rule of OVL-4 (0: a taking order took displayed size;
// 9: the optimistic "any touch" rule).
type Fill struct {
	Order OrderID
	Ts    int64
	Side  int8
	Price int64
	Size  int32
	Rule  uint8
	Taker bool
}

// Account acts for the strategy on one symbol. Actions take effect after the run's latencies (OVL-1).
type Account interface {
	Now() int64 // timestamp of the current event
	Post(side int8, price int64, size int32) OrderID
	// Take sends an immediate-or-cancel order that takes displayed size up to limit (0: none, OVL-5).
	Take(side int8, size int32, limit int64) OrderID
	Cancel(id OrderID)
	// Replace moves an order to a new price and size; the new order goes to the back of the queue (EVT-6).
	Replace(id OrderID, price int64, size int32) OrderID
	Order(id OrderID) Order
	OpenOrders() []OrderID // pending or live, oldest first
	Inventory() int64      // shares held in this symbol, signed
	GroupInventory() int64 // netted over the symbol's group (STR-2); the symbol's own when it has no group
}

// Strategy is called after every recorded event of every symbol in the run, with that symbol's book and account.
// One instance serves all symbols of a run: keep per-symbol state by b.Symbol().
type Strategy interface {
	OnEvent(b Book, ev *event.Event, me Account)
}

// FillListener is optional: OnFill is called once per fill, after the event or action that caused it.
type FillListener interface {
	OnFill(b Book, f Fill, me Account)
}

// Params are a strategy's settings, from the command line (--param k=v,k=v).
type Params map[string]string

// ParseParams reads "k=v,k=v".
func ParseParams(s string) (Params, error) {
	p := Params{}
	if strings.TrimSpace(s) == "" {
		return p, nil
	}
	for _, kv := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("bad parameter %q: want key=value", kv)
		}
		p[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return p, nil
}

// Int returns an integer parameter or def.
func (p Params) Int(k string, def int64) (int64, error) {
	v, ok := p[k]
	if !ok {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parameter %s: %w", k, err)
	}
	return n, nil
}

// Float returns a number parameter or def.
func (p Params) Float(k string, def float64) (float64, error) {
	v, ok := p[k]
	if !ok {
		return def, nil
	}
	x, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, fmt.Errorf("parameter %s: %w", k, err)
	}
	return x, nil
}

// Factory makes a fresh strategy. A run calls it once per variant (each variant needs its own state).
type Factory func(p Params) (Strategy, error)

type entry struct {
	help string
	f    Factory
}

var registry = map[string]entry{}

// Register adds a strategy by name (OUT-3); call it from an init function.
func Register(name, help string, f Factory) {
	if _, dup := registry[name]; dup {
		panic("strategy registered twice: " + name)
	}
	registry[name] = entry{help, f}
}

// Lookup returns a registered strategy's factory.
func Lookup(name string) (Factory, bool) {
	e, ok := registry[name]
	return e.f, ok
}

// List returns "name: help" for every registered strategy, sorted.
func List() []string {
	var out []string
	for n, e := range registry {
		out = append(out, n+": "+e.help)
	}
	sort.Strings(out)
	return out
}
