// Package book rebuilds the displayed order book from normalized events, message by message, and keeps the
// integrity report of the day (requirements BOOK-1 to BOOK-6).
package book

import (
	"sort"

	"github.com/larytet/ticksim/event"
)

const nilIdx = -1

type order struct {
	id         uint64
	price      int64
	ts         int64
	seq        uint64
	size       int32
	side       int8
	prev, next int32 // FIFO links inside the level, slab indexes
}

type level struct {
	price      int64
	total      int64 // shares
	count      int32 // orders
	head, tail int32
}

// Book is the displayed book of one symbol.
type Book struct {
	bids, asks bookSide
	slab       []order
	free       []int32
	index      *idMap
	Report     Report
	clock      crossClock
}

// New returns an empty book.
func New() *Book {
	b := &Book{
		bids:  newSide(1),
		asks:  newSide(-1),
		index: newIDMap(1 << 16),
	}
	b.Report.init()
	return b
}

func (b *Book) side(s int8) *bookSide {
	if s == event.Bid {
		return &b.bids
	}
	return &b.asks
}

// BestBid returns the best bid price and its total size.
func (b *Book) BestBid() (price, size int64, ok bool) { return b.bids.best() }

// BestAsk returns the best ask price and its total size.
func (b *Book) BestAsk() (price, size int64, ok bool) { return b.asks.best() }

// Live returns the number of live orders.
func (b *Book) Live() int { return b.index.len() }

// OrderInfo describes one live order.
type OrderInfo struct {
	ID    uint64
	Side  int8
	Price int64
	Size  int32
	Ts    int64
	Seq   uint64
}

// Lookup returns a live order.
func (b *Book) Lookup(id uint64) (OrderInfo, bool) {
	i, ok := b.index.get(id)
	if !ok {
		return OrderInfo{}, false
	}
	o := &b.slab[i]
	return OrderInfo{o.id, o.side, o.price, o.size, o.ts, o.seq}, true
}

func (b *Book) alloc() int32 {
	if n := len(b.free); n > 0 {
		i := b.free[n-1]
		b.free = b.free[:n-1]
		return i
	}
	b.slab = append(b.slab, order{})
	return int32(len(b.slab) - 1)
}

// add appends a new order to the back of its level. It returns false, changing nothing, if the id is already live.
func (b *Book) add(id uint64, side int8, price int64, size int32, ts int64, seq uint64) bool {
	i := b.alloc()
	if !b.index.insert(id, i) {
		b.free = append(b.free, i)
		return false
	}
	b.slab[i] = order{id: id, price: price, ts: ts, seq: seq, size: size, side: side, prev: nilIdx, next: nilIdx}
	l := b.side(side).insertLevel(price)
	if l.tail == nilIdx {
		l.head = i
	} else {
		b.slab[l.tail].next = i
		b.slab[i].prev = l.tail
	}
	l.tail = i
	l.total += int64(size)
	l.count++
	return true
}

func (b *Book) remove(i int32) {
	o := &b.slab[i]
	s := b.side(o.side)
	l := s.levelAt(o.price)
	if o.prev != nilIdx {
		b.slab[o.prev].next = o.next
	} else {
		l.head = o.next
	}
	if o.next != nilIdx {
		b.slab[o.next].prev = o.prev
	} else {
		l.tail = o.prev
	}
	l.total -= int64(o.size)
	l.count--
	if l.count == 0 {
		s.removeLevel(o.price)
	}
	b.index.del(o.id)
	b.free = append(b.free, i)
}

// reduce takes n shares off order i, removing it at zero. It returns false if n exceeded the remaining size.
func (b *Book) reduce(i int32, n int32) bool {
	o := &b.slab[i]
	if n >= o.size {
		over := n > o.size
		b.remove(i)
		return !over
	}
	o.size -= n
	b.side(o.side).levelAt(o.price).total -= int64(n)
	return true
}

// Apply changes the book by one event exactly as the feed says (BOOK-2), and updates the integrity report.
// Problems are counted, never repaired (BOOK-3, BOOK-4).
func (b *Book) Apply(ev *event.Event) {
	r := &b.Report
	r.count(ev)
	switch ev.Kind {
	case event.Add:
		if ev.Side != event.Bid && ev.Side != event.Ask {
			r.SideMismatch++
			break
		}
		if ev.Size <= 0 {
			r.ZeroSizeAdds++
		}
		if !b.add(ev.OrderID, ev.Side, ev.Price, ev.Size, ev.Ts, ev.Seq) {
			r.DuplicateAdds++
		}
	case event.Exec, event.ExecPrice, event.Reduce, event.Cancel:
		i, ok := b.index.get(ev.OrderID)
		if !ok {
			r.UnknownOrder[ev.Kind]++
			break
		}
		o := &b.slab[i]
		if ev.Side != event.None && ev.Side != o.side {
			r.SideMismatch++
		}
		if ev.Kind != event.ExecPrice && ev.Price != 0 && ev.Price != o.price {
			r.PriceMismatch++
		}
		n := ev.Size
		if ev.Kind == event.Cancel {
			// datafeedfs gives the shares remaining before the delete
			if n != o.size {
				r.CancelSizeMismatch++
			}
			b.remove(i)
			break
		}
		if !b.reduce(i, n) {
			r.NegativeSize++
		}
	case event.Replace:
		i, ok := b.index.get(ev.OrderID)
		if !ok {
			r.UnknownOrder[ev.Kind]++
			break
		}
		side := b.slab[i].side
		if ev.Side != event.None && ev.Side != side {
			r.SideMismatch++
		}
		b.remove(i)
		if ev.Size <= 0 {
			r.ZeroSizeAdds++
		}
		if !b.add(ev.NewOrderID, side, ev.Price, ev.Size, ev.Ts, ev.Seq) { // a replace loses priority (EVT-6)
			r.DuplicateAdds++
		}
	case event.TradeHidden, event.Cross:
		// never touches the displayed book
	}
	b.clock.after(b, ev)
}

// Finish closes the report at the end of the day.
func (b *Book) Finish() *Report {
	b.clock.close(&b.Report)
	b.Report.LiveAtEnd = int64(b.index.len())
	return &b.Report
}

// LevelInfo is one price level of a snapshot.
type LevelInfo struct {
	Price  int64
	Size   int64
	Orders int32
}

// Top returns up to n levels of one side, best first (BOOK-6).
func (b *Book) Top(side int8, n int) []LevelInfo {
	ls := b.side(side).top(n)
	out := make([]LevelInfo, len(ls))
	for i, l := range ls {
		out[i] = LevelInfo{l.price, l.total, l.count}
	}
	return out
}

// Queue returns the orders at one price, front of the queue first (BOOK-6).
func (b *Book) Queue(side int8, price int64) []OrderInfo {
	l := b.side(side).levelAt(price)
	if l == nil {
		return nil
	}
	var out []OrderInfo
	for i := l.head; i != nilIdx; i = b.slab[i].next {
		o := &b.slab[i]
		out = append(out, OrderInfo{o.id, o.side, o.price, o.size, o.ts, o.seq})
	}
	return out
}

// Orders returns every live order, sorted by arrival key (ts, seq): the snapshot of the book.
func (b *Book) Orders() []OrderInfo {
	out := make([]OrderInfo, 0, b.Live())
	for _, s := range []*bookSide{&b.bids, &b.asks} {
		s.each(func(l *level) {
			for i := l.head; i != nilIdx; i = b.slab[i].next {
				o := &b.slab[i]
				out = append(out, OrderInfo{o.id, o.side, o.price, o.size, o.ts, o.seq})
			}
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Ts != out[j].Ts {
			return out[i].Ts < out[j].Ts
		}
		return out[i].Seq < out[j].Seq
	})
	return out
}

// HiddenPassiveSide infers the passive side of a hidden execution at price from the displayed book just before it
// (EVT-7): at or below the best bid a hidden bid was hit, at or above the best ask a hidden ask was lifted; strictly
// inside the spread (or against an empty side) it is unknown: event.None.
func (b *Book) HiddenPassiveSide(price int64) int8 {
	if bid, _, ok := b.BestBid(); ok && price <= bid {
		return event.Bid
	}
	if ask, _, ok := b.BestAsk(); ok && price >= ask {
		return event.Ask
	}
	return event.None
}

// Level returns the total shares and order count at one price of one side.
func (b *Book) Level(side int8, price int64) (shares int64, orders int32, ok bool) {
	l := b.side(side).levelAt(price)
	if l == nil {
		return 0, 0, false
	}
	return l.total, l.count, true
}

// Ahead returns the number of orders and shares ahead of a live order in its level's queue. It walks the queue
// from the front: O(rank).
func (b *Book) Ahead(id uint64) (orders int32, shares int64, ok bool) {
	i, found := b.index.get(id)
	if !found {
		return 0, 0, false
	}
	for j := b.slab[i].prev; j != nilIdx; j = b.slab[j].prev {
		orders++
		shares += int64(b.slab[j].size)
	}
	return orders, shares, true
}
