package run

import (
	"container/heap"
	"sync"

	"github.com/larytet/ticksim/event"
)

// Source is one symbol's stream of events in (ts, seq) order, delivered in chunks; next returns nil at the end.
// Chunks must stay valid after they are returned: engines read them concurrently.
type Source struct {
	Symbol string
	Next   func() ([]event.Event, error)
}

type item struct {
	sym int32
	ev  *event.Event
}

type head struct {
	sym   int
	chunk []event.Event
	i     int
}

type heads []*head

func (h heads) Len() int { return len(h) }
func (h heads) Less(i, j int) bool {
	a, b := &h[i].chunk[h[i].i], &h[j].chunk[h[j].i]
	if a.Ts != b.Ts {
		return a.Ts < b.Ts
	}
	if a.Seq != b.Seq {
		return a.Seq < b.Seq
	}
	return h[i].sym < h[j].sym
}
func (h heads) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *heads) Push(x any)   { *h = append(*h, x.(*head)) }
func (h *heads) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

const batchSize = 1 << 14

// Drive merges the sources by (ts, seq) (STR-2) and steps every engine through the merged stream. Each engine runs
// in its own goroutine (PERF-5); the merge runs ahead by a few batches.
func Drive(sources []Source, engines []*Engine) error {
	chans := make([]chan []item, len(engines))
	var wg sync.WaitGroup
	for i, e := range engines {
		chans[i] = make(chan []item, 4)
		wg.Add(1)
		go func(e *Engine, ch chan []item) {
			defer wg.Done()
			for b := range ch {
				for _, it := range b {
					e.Step(int(it.sym), it.ev)
				}
			}
			e.Finish()
		}(e, chans[i])
	}
	err := merge(sources, func(b []item) {
		for _, ch := range chans {
			ch <- b
		}
	})
	for _, ch := range chans {
		close(ch)
	}
	wg.Wait()
	return err
}

func merge(sources []Source, emit func([]item)) error {
	var h heads
	for i, s := range sources {
		c, err := s.Next()
		if err != nil {
			return err
		}
		if len(c) > 0 {
			h = append(h, &head{sym: i, chunk: c})
		}
	}
	heap.Init(&h)
	b := make([]item, 0, batchSize)
	for h.Len() > 0 {
		top := h[0]
		// one source alone, or the top stays ahead: take as many of its events as stay before the runner-up
		for {
			ev := &top.chunk[top.i]
			b = append(b, item{int32(top.sym), ev})
			if len(b) == batchSize {
				emit(b)
				b = make([]item, 0, batchSize)
			}
			top.i++
			if top.i == len(top.chunk) {
				c, err := sources[top.sym].Next()
				if err != nil {
					return err
				}
				if len(c) == 0 {
					heap.Pop(&h)
					break
				}
				top.chunk, top.i = c, 0
			}
			if h.Len() > 1 && !stillFirst(h) {
				heap.Fix(&h, 0)
				break
			}
		}
	}
	if len(b) > 0 {
		emit(b)
	}
	return nil
}

// stillFirst tells whether the top of the heap is still ahead of both its children.
func stillFirst(h heads) bool {
	for _, c := range []int{1, 2} {
		if c < len(h) && h.Less(c, 0) {
			return false
		}
	}
	return true
}

// SliceSource serves events already in memory, in chunks.
func SliceSource(symbol string, evs []event.Event) Source {
	done := false
	return Source{Symbol: symbol, Next: func() ([]event.Event, error) {
		if done {
			return nil, nil
		}
		done = true
		return evs, nil
	}}
}
