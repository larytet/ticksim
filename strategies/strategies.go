// Package strategies holds example strategies, registered by name for `ticksim run`. A strategy kept elsewhere
// (another module) registers itself the same way and builds its own binary with package cli.
package strategies

import (
	"github.com/larytet/ticksim/event"
	"github.com/larytet/ticksim/strategy"
)

func init() {
	strategy.Register("join", "join the best bid and ask with one order each, follow the touch, stop a side at max_inv (params: size=100, max_inv=500)", newJoin)
	strategy.Register("take", "take size shares every `every` events, alternating sides (params: size=100, every=10000)", newTake)
}

type joinSide struct {
	id   strategy.OrderID
	live bool
}

type join struct {
	size   int32
	maxInv int64
	state  map[string]*[2]joinSide // per symbol: bid, ask
}

func newJoin(p strategy.Params) (strategy.Strategy, error) {
	size, err := p.Int("size", 100)
	if err != nil {
		return nil, err
	}
	maxInv, err := p.Int("max_inv", 500)
	if err != nil {
		return nil, err
	}
	return &join{size: int32(size), maxInv: maxInv, state: map[string]*[2]joinSide{}}, nil
}

func (j *join) OnEvent(b strategy.Book, _ *event.Event, me strategy.Account) {
	st := j.state[b.Symbol()]
	if st == nil {
		st = &[2]joinSide{}
		j.state[b.Symbol()] = st
	}
	for i, side := range []int8{event.Bid, event.Ask} {
		s := &st[i]
		if s.live {
			if o := me.Order(s.id); o.Status != strategy.Pending && o.Status != strategy.Live {
				s.live = false
			}
		}
		var px int64
		var ok bool
		if side == event.Bid {
			px, _, ok = b.BestBid()
		} else {
			px, _, ok = b.BestAsk()
		}
		inv := me.GroupInventory()
		allowed := ok && (side == event.Bid && inv < j.maxInv || side == event.Ask && inv > -j.maxInv)
		switch {
		case !allowed && s.live:
			me.Cancel(s.id)
			s.live = false
		case allowed && !s.live:
			s.id, s.live = me.Post(side, px, j.size), true
		case allowed && me.Order(s.id).Price != px:
			s.id = me.Replace(s.id, px, j.size)
		}
	}
}

type take struct {
	size  int32
	every int64
	n     int64
}

func newTake(p strategy.Params) (strategy.Strategy, error) {
	size, err := p.Int("size", 100)
	if err != nil {
		return nil, err
	}
	every, err := p.Int("every", 10000)
	if err != nil {
		return nil, err
	}
	return &take{size: int32(size), every: max(1, every)}, nil
}

func (t *take) OnEvent(_ strategy.Book, _ *event.Event, me strategy.Account) {
	t.n++
	if t.n%t.every == 0 {
		side := event.Bid
		if (t.n/t.every)%2 == 0 {
			side = event.Ask
		}
		me.Take(side, t.size, 0)
	}
}
