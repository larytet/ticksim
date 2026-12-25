package book

import "sort"

// The levels of one side are kept on a price ladder (PERF-2, PERF-3). Prices are turned into keys, key = sign *
// price, so that a higher key is a better price on both sides. A window of ladderSize consecutive keys holds the
// best level and everything near it in a flat array of slots; levels worse than the window are kept in a map.
// Adding or removing a level is a slot or map operation wherever the price is: nothing is shifted.
//
// Invariant: no level has a key at or above kbase+ladderSize, so the best level is always in the window. When a new
// level would break it, or the window empties while the map does not, the window is moved (recenter), which is rare.

const ladderSize = 1 << 16 // keys: ten-thousandths of a dollar, so a window of about $6.55

type bookSide struct {
	sign  int64 // +1 bids, -1 asks
	slab  []level
	free  []int32
	slots []int32 // level index per key kbase+i, -1 when empty; allocated on the first level
	kbase int64
	far   map[int64]int32 // levels with key < kbase
	bestK int64
	n     int // levels
}

func newSide(sign int64) bookSide { return bookSide{sign: sign, far: map[int64]int32{}} }

func (s *bookSide) lookup(k int64) int32 {
	if s.n == 0 {
		return -1
	}
	if d := k - s.kbase; d >= 0 {
		if d < ladderSize {
			return s.slots[d]
		}
		return -1
	}
	if i, ok := s.far[k]; ok {
		return i
	}
	return -1
}

func (s *bookSide) levelAt(price int64) *level {
	if i := s.lookup(s.sign * price); i >= 0 {
		return &s.slab[i]
	}
	return nil
}

func (s *bookSide) place(k int64, i int32) {
	if d := k - s.kbase; d >= 0 {
		s.slots[d] = i
	} else {
		s.far[k] = i
	}
}

// insertLevel returns the level at price, making it if needed. The pointer is valid until the next insertLevel.
func (s *bookSide) insertLevel(price int64) *level {
	k := s.sign * price
	if i := s.lookup(k); i >= 0 {
		return &s.slab[i]
	}
	if s.slots == nil {
		s.slots = make([]int32, ladderSize)
		for j := range s.slots {
			s.slots[j] = -1
		}
	}
	switch {
	case s.n == 0:
		s.kbase = k - ladderSize/2
	case k-s.kbase >= ladderSize:
		s.recenter(k)
	}
	var i int32
	if m := len(s.free); m > 0 {
		i = s.free[m-1]
		s.free = s.free[:m-1]
	} else {
		s.slab = append(s.slab, level{})
		i = int32(len(s.slab) - 1)
	}
	s.slab[i] = level{price: price, head: nilIdx, tail: nilIdx}
	s.place(k, i)
	if s.n == 0 || k > s.bestK {
		s.bestK = k
	}
	s.n++
	return &s.slab[i]
}

func (s *bookSide) removeLevel(price int64) {
	k := s.sign * price
	i := s.lookup(k)
	if i < 0 {
		return
	}
	if d := k - s.kbase; d >= 0 {
		s.slots[d] = -1
	} else {
		delete(s.far, k)
	}
	s.free = append(s.free, i)
	s.n--
	if s.n == 0 || k != s.bestK {
		return
	}
	for d := k - 1 - s.kbase; d >= 0; d-- {
		if s.slots[d] >= 0 {
			s.bestK = s.kbase + d
			return
		}
	}
	// the window is empty: the best level is the best of the map
	first := true
	for fk := range s.far {
		if first || fk > s.bestK {
			s.bestK, first = fk, false
		}
	}
	s.recenter(s.bestK)
}

// recenter moves the window so that key k sits in its middle; every level stays, between slots and map.
func (s *bookSide) recenter(k int64) {
	for d, i := range s.slots {
		if i >= 0 {
			s.far[s.kbase+int64(d)] = i
			s.slots[d] = -1
		}
	}
	s.kbase = k - ladderSize/2
	for fk, i := range s.far {
		if d := fk - s.kbase; d >= 0 && d < ladderSize {
			s.slots[d] = i
			delete(s.far, fk)
		}
	}
}

func (s *bookSide) best() (price int64, size int64, ok bool) {
	if s.n == 0 {
		return 0, 0, false
	}
	l := &s.slab[s.slots[s.bestK-s.kbase]]
	return l.price, l.total, true
}

// top returns up to n levels, best first.
func (s *bookSide) top(n int) []*level {
	out := make([]*level, 0, min(n, s.n))
	if s.n == 0 {
		return out
	}
	for d := s.bestK - s.kbase; d >= 0 && len(out) < n; d-- {
		if i := s.slots[d]; i >= 0 {
			out = append(out, &s.slab[i])
		}
	}
	if len(out) < n && len(s.far) > 0 {
		keys := make([]int64, 0, len(s.far))
		for fk := range s.far {
			keys = append(keys, fk)
		}
		sort.Slice(keys, func(a, b int) bool { return keys[a] > keys[b] })
		for _, fk := range keys {
			if len(out) == n {
				break
			}
			out = append(out, &s.slab[s.far[fk]])
		}
	}
	return out
}

// each calls f for every level, in no particular order.
func (s *bookSide) each(f func(*level)) {
	if s.n == 0 {
		return
	}
	for _, i := range s.slots {
		if i >= 0 {
			f(&s.slab[i])
		}
	}
	for _, i := range s.far {
		f(&s.slab[i])
	}
}
