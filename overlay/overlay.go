// Package overlay places our orders over the rebuilt book of recorded events (requirements section 6). Recorded
// events are never changed: our orders only watch them and decide, by fill rules tagged with their numbers, when
// they would have been filled.
package overlay

import (
	"container/heap"
	"math"

	"github.com/larytet/ticksim/book"
	"github.com/larytet/ticksim/event"
)

// Latency in ns (OVL-1). The strategy sees the book through event m; an order lands at ts(m)+Decide+Order, a cancel
// takes effect at ts(m)+Decide+Cancel.
type Latency struct{ Decide, Order, Cancel int64 }

// Rules switches the fill rules that can be switched (OVL-7, OVL-4 rule 8). Rules 1, 3, 5, 6, 7 are always on.
type Rules struct {
	Rule2 bool // an execution at our price against an order behind us fills us first
	Rule4 bool // alone at a new inside price, executions at the old touch or worse fill us first
	Rule8 bool // a hidden execution at our price fills us while we are displayed there
	// Touch: rule 9, the optimistic bound of OUT-4. Any touch of our price fills us: every execution at it (whatever
	// is ahead), a hidden print at it, and an opposite quote reaching it (for all our remaining shares).
	Touch bool
}

// DefaultRules: rules 2 and 4 on, rule 8 off.
func DefaultRules() Rules { return Rules{Rule2: true, Rule4: true} }

// Config of a simulation.
type Config struct {
	Latency Latency
	Rules   Rules
	// Independent: each of our orders is filled as if it were our only order (every execution may fill each of
	// them). Used by the shadow tests, where each clone is a separate experiment.
	Independent bool
	// RecoverAfter: shares our taking orders consumed stay hidden from us until the next recorded event at that
	// level (0, the default rule of OVL-5) or, when positive, for that many ns.
	RecoverAfter int64
}

// Key orders arrivals in the queue: recorded orders have (ts, 2*seq); our orders land behind every recorded event
// with the same timestamp (OVL-1), and shadow clones sit half a sequence number behind or ahead of their real order.
type Key struct {
	Ts   int64
	Seq2 uint64
}

func (a Key) less(b Key) bool {
	if a.Ts != b.Ts {
		return a.Ts < b.Ts
	}
	return a.Seq2 < b.Seq2
}

func recKey(o *book.OrderInfo) Key { return Key{o.Ts, 2 * o.Seq} }

// Status of one of our orders.
type Status uint8

const (
	Pending Status = iota // sent, not landed yet
	Live
	Filled
	Cancelled
	Rejected
)

var statusNames = []string{"pending", "live", "filled", "cancelled", "rejected"}

func (s Status) String() string { return statusNames[s] }

// Order is one of our orders.
type Order struct {
	ID      int32
	Side    int8
	Price   int64
	Size    int32
	Decided int64 // ts(m) of the event after which it was sent; -1 for shadow clones
	Lands   int64
	Key     Key
	Status  Status
	Reason  string // why it was rejected
	Taker   bool   // a taking order (immediate or cancel), see Take
	Limit   int64  // its worst price, 0 for none

	Rem, Filled  int32
	QueueArrival int32 // recorded orders ahead of us at our arrival
	AheadArrival int64 // their shares
	Ahead        int64 // recorded shares still ahead of us
	NewInside    bool  // no recorded order at our price at arrival, and our price better than the recorded touch

	ArrivalAdded, ArrivalExecuted int64 // OVL-2: shares added and executed at our price between decision and arrival

	FirstFill, End        int64 // -1 if not
	CancelSent            int64 // -1 if no cancel was sent
	CancelAt              int64
	FilledAfterCancelSent int32 // OVL-6: "cancel sent, filled anyway"

	// traded past us (rule 6): hidden shares printed at our price, strictly through it, inside the spread on our
	// side of it; and cross shares, all while we were live
	HiddenAt, HiddenThrough, HiddenInside, CrossShares int64
	base                                               [4]int64
}

// Fill is one fill of one of our orders.
type Fill struct {
	Order           int32
	Ts              int64
	Seq             uint64 // of the recorded event that filled us
	Price           int64
	Size            int32
	Rule            uint8
	Sweep           int32 // -1 for taking fills
	AfterCancelSent bool
	EventSize       int32 // shares of the recorded execution that filled us (0 for taking fills)
	Taker           bool  // rule 0: our taking order took displayed size
}

// Sweep is a group of consecutive executions at one timestamp on one passive side: taken to be one incoming order
// (OVL-8).
type Sweep struct {
	Ts     int64
	Side   int8
	Shares int64
	Levels int32
	Worst  int64
	last   int64
}

type lvl struct {
	price  int64
	orders []int32 // our live orders here, by key
	// cumulative hidden shares relative to this price (rule 6 reporting)
	hiddenAt, hiddenThrough, hiddenInside int64
}

type sideLevels struct {
	sign    int64   // +1 bids, -1 asks
	prices  []int64 // best first
	byPrice map[int64]*lvl
}

func (s *sideLevels) better(a, b int64) bool { return s.sign*a > s.sign*b }

func (s *sideLevels) get(price int64) *lvl {
	if l := s.byPrice[price]; l != nil {
		return l
	}
	l := &lvl{price: price}
	s.byPrice[price] = l
	i := 0
	for i < len(s.prices) && s.better(s.prices[i], price) {
		i++
	}
	s.prices = append(s.prices, 0)
	copy(s.prices[i+1:], s.prices[i:])
	s.prices[i] = price
	return l
}

type actKind uint8

const (
	actLand actKind = iota
	actCancel
	actReplace
)

type action struct {
	at    int64
	n     uint64
	kind  actKind
	order int32
	other int32 // replace: the new order
}

type actions []action

func (a actions) Len() int { return len(a) }
func (a actions) Less(i, j int) bool {
	if a[i].at != a[j].at {
		return a[i].at < a[j].at
	}
	return a[i].n < a[j].n
}
func (a actions) Swap(i, j int) { a[i], a[j] = a[j], a[i] }
func (a *actions) Push(x any)   { *a = append(*a, x.(action)) }
func (a *actions) Pop() any {
	old := *a
	x := old[len(old)-1]
	*a = old[:len(old)-1]
	return x
}

type pkey struct {
	side  int8
	price int64
}

// Sim runs our orders over the recorded events of one symbol and day.
type Sim struct {
	Cfg    Config
	Book   *book.Book
	Orders []Order
	Fills  []Fill
	Sweeps []Sweep
	// OnEvent is called after each recorded event is applied: the strategy sees the book through it (OVL-1).
	OnEvent func(s *Sim, ev *event.Event)

	sides    [2]sideLevels
	pending  actions
	nact     uint64
	waiting  map[pkey][]int32 // posts not landed yet, for the arrival cost
	now      int64
	crossCum int64
	evSize   int32
	consumed map[pkey]taken // displayed shares our taking orders consumed (OVL-5)
	emptied  bool           // a level of ours lost its last order: prune after the event
}

type taken struct {
	shares int64
	at     int64
}

// New returns a simulation over an empty book.
func New(cfg Config) *Sim {
	s := &Sim{Cfg: cfg, Book: book.New(), waiting: map[pkey][]int32{}, consumed: map[pkey]taken{}}
	s.sides[0] = sideLevels{sign: 1, byPrice: map[int64]*lvl{}}
	s.sides[1] = sideLevels{sign: -1, byPrice: map[int64]*lvl{}}
	return s
}

func (s *Sim) side(side int8) *sideLevels {
	if side == event.Bid {
		return &s.sides[0]
	}
	return &s.sides[1]
}

// Now is the timestamp of the last recorded event applied.
func (s *Sim) Now() int64 { return s.now }

func (s *Sim) schedule(at int64, kind actKind, order, other int32) {
	s.nact++
	heap.Push(&s.pending, action{at, s.nact, kind, order, other})
}

func (s *Sim) newOrder(side int8, price int64, size int32, decided, lands int64) int32 {
	id := int32(len(s.Orders))
	s.Orders = append(s.Orders, Order{ID: id, Side: side, Price: price, Size: size, Rem: size, Decided: decided, Lands: lands,
		Key: Key{lands, math.MaxUint64}, FirstFill: -1, End: -1, CancelSent: -1, CancelAt: -1})
	return id
}

// Post sends a limit order now: it lands at Now()+Decide+Order (OVL-1).
func (s *Sim) Post(side int8, price int64, size int32) int32 {
	lands := s.now + s.Cfg.Latency.Decide + s.Cfg.Latency.Order
	id := s.newOrder(side, price, size, s.now, lands)
	k := pkey{side, price}
	s.waiting[k] = append(s.waiting[k], id)
	s.schedule(lands, actLand, id, -1)
	return id
}

// Take sends a taking order now (immediate or cancel, OVL-5): it lands at Now()+Decide+Order and takes displayed
// size on the other side, best price first, never more than is displayed and never at a price worse than limit
// (0: no limit). What it cannot take at once is cancelled. Our own resting orders are not taken.
func (s *Sim) Take(side int8, size int32, limit int64) int32 {
	lands := s.now + s.Cfg.Latency.Decide + s.Cfg.Latency.Order
	id := s.newOrder(side, limit, size, s.now, lands)
	o := &s.Orders[id]
	o.Taker, o.Limit = true, limit
	s.schedule(lands, actLand, id, -1)
	return id
}

// Available returns the displayed shares at one level that our taking orders can still take.
func (s *Sim) Available(side int8, price int64) int64 {
	shares, _, _ := s.Book.Level(side, price)
	if t, ok := s.consumed[pkey{side, price}]; ok {
		if s.Cfg.RecoverAfter > 0 && s.now-t.at >= s.Cfg.RecoverAfter {
			delete(s.consumed, pkey{side, price})
		} else {
			shares -= t.shares
		}
	}
	return max(0, shares)
}

func (s *Sim) take(o *Order) {
	opp := -o.Side
	sl := s.side(o.Side)
	for _, lv := range s.Book.Top(opp, math.MaxInt32) {
		if o.Rem == 0 || o.Limit != 0 && sl.better(lv.Price, o.Limit) { // for us, a price better than our limit is worse
			break
		}
		f := min(s.Available(opp, lv.Price), int64(o.Rem))
		if f <= 0 {
			continue
		}
		k := pkey{opp, lv.Price}
		t := s.consumed[k]
		t.shares += f
		t.at = s.now
		s.consumed[k] = t
		sz := int32(f)
		o.Rem -= sz
		o.Filled += sz
		if o.FirstFill < 0 {
			o.FirstFill = s.now
		}
		s.Fills = append(s.Fills, Fill{Order: o.ID, Ts: s.now, Price: lv.Price, Size: sz, Rule: 0, Sweep: -1, Taker: true})
	}
	o.End = s.now
	if o.Rem == 0 {
		o.Status = Filled
	} else {
		o.Status = Cancelled
	}
}

// recover: a recorded event at a level makes the shares we took there visible again (OVL-5, default rule).
func (s *Sim) recover(side int8, price int64) {
	if s.Cfg.RecoverAfter == 0 && len(s.consumed) > 0 {
		delete(s.consumed, pkey{side, price})
	}
}

// Cancel sends a cancel now: it takes effect at Now()+Decide+Cancel (OVL-1, OVL-6).
func (s *Sim) Cancel(id int32) {
	o := &s.Orders[id]
	if o.CancelSent >= 0 || o.Status == Filled || o.Status == Cancelled || o.Status == Rejected {
		return
	}
	o.CancelSent = s.now
	o.CancelAt = s.now + s.Cfg.Latency.Decide + s.Cfg.Latency.Cancel
	s.schedule(o.CancelAt, actCancel, id, -1)
}

// Replace sends a replace now: at Now()+Decide+Order the old order leaves and the new one joins the back of its
// price (a replace loses priority, EVT-6). If the old order was filled by then, the new one is rejected.
func (s *Sim) Replace(id int32, price int64, size int32) int32 {
	o := &s.Orders[id]
	lands := s.now + s.Cfg.Latency.Decide + s.Cfg.Latency.Order
	nid := s.newOrder(o.Side, price, size, s.now, lands)
	k := pkey{o.Side, price}
	s.waiting[k] = append(s.waiting[k], nid)
	if o.CancelSent < 0 && o.Status <= Live {
		o.CancelSent = s.now
		o.CancelAt = lands
	}
	s.schedule(lands, actReplace, id, nid)
	return nid
}

// Insert places a clone at once with the given queue key, without latency (shadow tests, VAL-2, VAL-3).
func (s *Sim) Insert(side int8, price int64, size int32, key Key) int32 {
	id := s.newOrder(side, price, size, -1, s.now)
	s.Orders[id].Key = key
	s.land(id)
	return id
}

// CancelNow removes an order at once, without latency (shadow tests).
func (s *Sim) CancelNow(id int32) { s.cancel(id, s.now) }

func (s *Sim) unwait(o *Order) {
	k := pkey{o.Side, o.Price}
	w := s.waiting[k]
	for i, x := range w {
		if x == o.ID {
			s.waiting[k] = append(w[:i], w[i+1:]...)
			break
		}
	}
	if len(s.waiting[k]) == 0 {
		delete(s.waiting, k)
	}
}

func (s *Sim) land(id int32) {
	o := &s.Orders[id]
	if o.Decided >= 0 {
		s.unwait(o)
	}
	if o.Status != Pending {
		return
	}
	if o.Taker {
		s.take(o)
		return
	}
	var opp int64
	var oppOK bool
	if o.Side == event.Bid {
		opp, _, oppOK = s.Book.BestAsk()
	} else {
		opp, _, oppOK = s.Book.BestBid()
	}
	sl := s.side(o.Side)
	if oppOK && !sl.better(opp, o.Price) && o.Key.Seq2 == math.MaxUint64 {
		o.Status, o.Reason, o.End = Rejected, "marketable: send a taking order (Take) instead", o.Lands
		return
	}
	for _, r := range s.Book.Queue(o.Side, o.Price) {
		if recKey(&r).less(o.Key) {
			o.QueueArrival++
			o.AheadArrival += int64(r.Size)
		}
	}
	o.Ahead = o.AheadArrival
	if _, n, _ := s.Book.Level(o.Side, o.Price); n == 0 {
		var own int64
		var ownOK bool
		if o.Side == event.Bid {
			own, _, ownOK = s.Book.BestBid()
		} else {
			own, _, ownOK = s.Book.BestAsk()
		}
		o.NewInside = !ownOK || sl.better(o.Price, own)
	}
	l := sl.get(o.Price)
	i := len(l.orders)
	for i > 0 && o.Key.less(s.Orders[l.orders[i-1]].Key) {
		i--
	}
	l.orders = append(l.orders, 0)
	copy(l.orders[i+1:], l.orders[i:])
	l.orders[i] = id
	o.Status = Live
	o.base = [4]int64{l.hiddenAt, l.hiddenThrough, l.hiddenInside, s.crossCum}
}

// settle sets what traded past a live order so far.
func (s *Sim) settle(o *Order) {
	l := s.side(o.Side).byPrice[o.Price]
	o.HiddenAt = l.hiddenAt - o.base[0]
	o.HiddenThrough = l.hiddenThrough - o.base[1]
	o.HiddenInside = l.hiddenInside - o.base[2]
	o.CrossShares = s.crossCum - o.base[3]
}

// close ends a live order and settles what traded past it.
func (s *Sim) close(o *Order, st Status, ts int64) {
	if o.Status == Live {
		s.settle(o)
		l := s.side(o.Side).byPrice[o.Price]
		for i, x := range l.orders {
			if x == o.ID {
				l.orders = append(l.orders[:i], l.orders[i+1:]...)
				break
			}
		}
		if len(l.orders) == 0 {
			s.emptied = true
		}
	}
	o.Status, o.End = st, ts
}

func (s *Sim) cancel(id int32, ts int64) {
	o := &s.Orders[id]
	switch o.Status {
	case Pending:
		if o.Decided >= 0 {
			s.unwait(o)
		}
		o.Status, o.End = Cancelled, ts
	case Live:
		s.close(o, Cancelled, ts)
	}
}

func (s *Sim) do(a action) {
	if a.at > s.now {
		s.now = a.at
	}
	switch a.kind {
	case actLand:
		s.land(a.order)
	case actCancel:
		s.cancel(a.order, a.at)
	case actReplace:
		old := &s.Orders[a.order]
		if old.Status == Live || old.Status == Pending {
			s.cancel(a.order, a.at)
			s.land(a.other)
		} else {
			nw := &s.Orders[a.other]
			s.unwait(nw)
			nw.Status, nw.Reason, nw.End = Rejected, "replaced order was "+old.Status.String(), a.at
		}
	}
}

// Advance moves the clock to ts without a recorded event of this symbol, applying every action due strictly
// before ts, so that an action decided now (on another symbol's event) is timed from ts. It never moves back.
func (s *Sim) Advance(ts int64) {
	for len(s.pending) > 0 && s.pending[0].at < ts {
		s.do(heap.Pop(&s.pending).(action))
	}
	if ts > s.now {
		s.now = ts
	}
}

// Step applies one recorded event: first every action due strictly before it (an action at T comes after every
// recorded event at or before T), then its effect on our orders, then the event itself, then OnEvent.
func (s *Sim) Step(ev *event.Event) {
	for len(s.pending) > 0 && s.pending[0].at < ev.Ts {
		s.do(heap.Pop(&s.pending).(action))
	}
	s.now = ev.Ts
	s.watch(ev)
	s.Book.Apply(ev)
	if s.emptied {
		s.prune()
	}
	if s.OnEvent != nil {
		s.OnEvent(s, ev)
	}
}

// Finish carries out the actions still pending after the last event. Live orders stay live (End -1).
func (s *Sim) Finish() {
	for len(s.pending) > 0 {
		s.do(heap.Pop(&s.pending).(action))
	}
	for i := range s.Orders {
		if s.Orders[i].Status == Live {
			s.settle(&s.Orders[i])
		}
	}
}

func (s *Sim) sweep(ev *event.Event, side int8, price, n int64) int32 {
	k := len(s.Sweeps) - 1
	if k < 0 || s.Sweeps[k].Ts != ev.Ts || (side != event.None && s.Sweeps[k].Side != event.None && s.Sweeps[k].Side != side) {
		s.Sweeps = append(s.Sweeps, Sweep{Ts: ev.Ts, Side: side, Worst: price, last: -1})
		k++
	}
	w := &s.Sweeps[k]
	if w.Side == event.None {
		w.Side = side
	}
	w.Shares += n
	if price != w.last {
		w.Levels++
		w.last = price
	}
	if side != event.None && (side == event.Bid && price < w.Worst || side == event.Ask && price > w.Worst) {
		w.Worst = price
	}
	return int32(k)
}

func (s *Sim) fill(o *Order, ev *event.Event, n int64, rule uint8, sw int32) {
	sz := int32(n)
	o.Rem -= sz
	o.Filled += sz
	if o.FirstFill < 0 {
		o.FirstFill = ev.Ts
	}
	after := o.CancelSent >= 0
	if after {
		o.FilledAfterCancelSent += sz
	}
	s.Fills = append(s.Fills, Fill{Order: o.ID, Ts: ev.Ts, Seq: ev.Seq, Price: o.Price, Size: sz, Rule: rule, Sweep: sw, AfterCancelSent: after, EventSize: s.evSize})
	if o.Rem == 0 {
		s.close(o, Filled, ev.Ts)
	}
}

// watch applies the effect of a recorded event on our orders, with the book as it was just before the event.
func (s *Sim) watch(ev *event.Event) {
	switch ev.Kind {
	case event.Add:
		s.recover(ev.Side, ev.Price)
		s.arrival(ev.Side, ev.Price, int64(ev.Size), 0)
		if s.Cfg.Rules.Touch && (ev.Side == event.Bid || ev.Side == event.Ask) {
			s.quoteTouch(ev, ev.Side, ev.Price)
		}
	case event.Cancel, event.Reduce, event.Replace:
		info, ok := s.Book.Lookup(ev.OrderID)
		if !ok {
			return
		}
		s.recover(info.Side, info.Price)
		if ev.Kind == event.Replace {
			s.recover(info.Side, ev.Price)
		}
		n := int64(info.Size)
		if ev.Kind == event.Reduce && int64(ev.Size) < n {
			n = int64(ev.Size)
		}
		s.aheadGone(&info, n)
		if ev.Kind == event.Replace {
			s.arrival(info.Side, ev.Price, int64(ev.Size), 0)
			if s.Cfg.Rules.Touch {
				s.quoteTouch(ev, info.Side, ev.Price)
			}
		}
	case event.Exec, event.ExecPrice:
		info, ok := s.Book.Lookup(ev.OrderID)
		if !ok {
			return
		}
		n := int64(ev.Size)
		if n > int64(info.Size) {
			n = int64(info.Size)
		}
		s.recover(info.Side, info.Price)
		s.evSize = int32(n)
		s.arrival(info.Side, info.Price, 0, n)
		s.exec(ev, &info, n)
	case event.TradeHidden:
		s.evSize = ev.Size
		s.hidden(ev)
	case event.Cross:
		s.crossCum += int64(ev.Size)
	}
}

func (s *Sim) arrival(side int8, price, added, executed int64) {
	if len(s.waiting) == 0 {
		return
	}
	for _, id := range s.waiting[pkey{side, price}] {
		s.Orders[id].ArrivalAdded += added
		s.Orders[id].ArrivalExecuted += executed
	}
}

// aheadGone: a recorded order leaves (cancel, reduce, replace): if it was ahead of ours, the shares ahead fall by
// exactly that amount (OVL-3).
func (s *Sim) aheadGone(info *book.OrderInfo, n int64) {
	l := s.side(info.Side).byPrice[info.Price]
	if l == nil {
		return
	}
	rk := recKey(info)
	for _, id := range l.orders {
		o := &s.Orders[id]
		if rk.less(o.Key) {
			o.Ahead = max(0, o.Ahead-n)
		}
	}
}

func (s *Sim) exec(ev *event.Event, info *book.OrderInfo, n int64) {
	sw := s.sweep(ev, info.Side, info.Price, n)
	sl := s.side(info.Side)
	shared := n
	budget := func() int64 {
		if s.Cfg.Independent {
			return n
		}
		return shared
	}
	spend := func(left int64) {
		if !s.Cfg.Independent {
			shared = left
		}
	}
	// An execution printed at a better price than the order displays (ITCH C; nearly every C in regular hours) is an
	// order that rested at the printed price without displaying it there. The incoming order went down to the
	// printed price only: our orders through it fill (rules 3, 4), and so do ours displayed at it, which had priority
	// over the undisplayed price (rule 3, as certain as a trade through); ours at the displayed price were not
	// reached. A C printed at a worse price (a few rows, mostly in the closing cross) counts at its displayed price.
	px := info.Price
	improved := ev.Kind == event.ExecPrice && sl.better(ev.Price, info.Price)
	if improved {
		px = ev.Price
	}
	var ids []int32
	// trade through: our orders at better prices than the executed one, best first (rules 3 and 4)
	for _, p := range sl.prices {
		if !sl.better(p, px) && !(improved && p == px) {
			break
		}
		ids = append(ids[:0], sl.byPrice[p].orders...)
		for _, id := range ids {
			o := &s.Orders[id]
			// a trade through our price is certain whatever is switched on; rule 4 only names the case of an
			// order alone at a new inside price, so that it can be counted apart
			rule := uint8(3)
			if o.NewInside && s.Cfg.Rules.Rule4 {
				rule = 4
			}
			avail := budget()
			if o.Ahead > 0 { // shares ahead of us would have been taken first
				use := min(o.Ahead, avail)
				o.Ahead -= use
				avail -= use
			}
			if f := min(avail, int64(o.Rem)); f > 0 {
				s.fill(o, ev, f, rule, sw)
				avail -= f
			}
			spend(avail)
		}
	}
	// at our price: the executed order is ahead of ours (rule 1) or behind it (rule 2)
	l := sl.byPrice[info.Price]
	if l == nil {
		return
	}
	rk := recKey(info)
	ids = append(ids[:0], l.orders...)
	for _, id := range ids {
		o := &s.Orders[id]
		if improved { // the executed order was not really at this price: it leaves the queue, nothing reached us
			if rk.less(o.Key) {
				o.Ahead = max(0, o.Ahead-n)
			}
			continue
		}
		rule := uint8(2)
		if rk.less(o.Key) {
			o.Ahead = max(0, o.Ahead-n)
			if !s.Cfg.Rules.Touch {
				continue
			}
			rule = 9
		} else if !s.Cfg.Rules.Rule2 || o.Ahead > 0 {
			if !s.Cfg.Rules.Touch {
				continue
			}
			rule = 9
		}
		avail := budget()
		if f := min(avail, int64(o.Rem)); f > 0 {
			s.fill(o, ev, f, rule, sw)
			avail -= f
		}
		spend(avail)
	}
}

// quoteTouch (rule 9): a recorded order on the other side at or through our price fills all we have left there.
func (s *Sim) quoteTouch(ev *event.Event, oppSide int8, price int64) {
	ours := s.side(-oppSide)
	ids := []int32(nil)
	for _, p := range ours.prices {
		if ours.better(price, p) { // the other side's price does not reach ours
			break
		}
		ids = append(ids[:0], ours.byPrice[p].orders...)
		for _, id := range ids {
			o := &s.Orders[id]
			s.fill(o, ev, int64(o.Rem), 9, -1)
		}
	}
}

// hidden: a hidden execution never fills us (rule 6) unless rule 8 is on and it printed at our price; it is counted
// as traded past us by where it printed.
func (s *Sim) hidden(ev *event.Event) {
	sw := s.sweep(ev, event.None, ev.Price, int64(ev.Size))
	n := int64(ev.Size)
	bid, _, bidOK := s.Book.BestBid()
	ask, _, askOK := s.Book.BestAsk()
	for si := range s.sides {
		sl := &s.sides[si]
		for _, p := range sl.prices {
			l := sl.byPrice[p]
			switch {
			case ev.Price == p:
				l.hiddenAt += n
			case sl.better(p, ev.Price):
				l.hiddenThrough += n
			case sl.sign > 0 && (!askOK || ev.Price < ask), sl.sign < 0 && (!bidOK || ev.Price > bid):
				l.hiddenInside += n
			}
		}
	}
	if !s.Cfg.Rules.Rule8 && !s.Cfg.Rules.Touch {
		return
	}
	rule := uint8(8)
	if !s.Cfg.Rules.Rule8 {
		rule = 9
	}
	shared := n
	for si := range s.sides {
		l := s.sides[si].byPrice[ev.Price]
		if l == nil {
			continue
		}
		ids := append([]int32(nil), l.orders...)
		for _, id := range ids {
			o := &s.Orders[id]
			avail := shared
			if s.Cfg.Independent {
				avail = n
			}
			if f := min(avail, int64(o.Rem)); f > 0 {
				s.fill(o, ev, f, rule, sw)
				avail -= f
			}
			if !s.Cfg.Independent {
				shared = avail
			}
		}
	}
}

// prune drops our levels that hold no order. Their hidden-print counters only matter relative to each order's own
// baseline, so a level made again later starts afresh. Never called while a loop walks the levels.
func (s *Sim) prune() {
	s.emptied = false
	for si := range s.sides {
		sl := &s.sides[si]
		keep := sl.prices[:0]
		for _, p := range sl.prices {
			if len(sl.byPrice[p].orders) > 0 {
				keep = append(keep, p)
			} else {
				delete(sl.byPrice, p)
			}
		}
		sl.prices = keep
	}
}
