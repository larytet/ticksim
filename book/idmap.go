package book

// idMap maps an order id to its slab index: open addressing, linear probing, deletion by backward shift (no
// tombstones, so a day of adds and deletes does not slow it down). Id 0 is the empty marker; ITCH order
// references are never 0.
type idMap struct {
	keys  []uint64
	vals  []int32
	mask  uint64
	shift uint
	n     int
}

func newIDMap(capacity int) *idMap {
	m := &idMap{}
	size := 16
	for size < capacity*2 {
		size <<= 1
	}
	m.init(size)
	return m
}

func (m *idMap) init(size int) {
	m.keys = make([]uint64, size)
	m.vals = make([]int32, size)
	m.mask = uint64(size - 1)
	bits := uint(0)
	for 1<<bits < size {
		bits++
	}
	m.shift = 64 - bits
}

func (m *idMap) slot(id uint64) uint64 { return (id * 0x9E3779B97F4A7C15) >> m.shift }

func (m *idMap) get(id uint64) (int32, bool) {
	for i := m.slot(id); ; i = (i + 1) & m.mask {
		k := m.keys[i]
		if k == id {
			return m.vals[i], true
		}
		if k == 0 {
			return 0, false
		}
	}
}

func (m *idMap) put(id uint64, v int32) {
	if 2*(m.n+1) > len(m.keys) {
		m.grow()
	}
	for i := m.slot(id); ; i = (i + 1) & m.mask {
		k := m.keys[i]
		if k == id {
			m.vals[i] = v
			return
		}
		if k == 0 {
			m.keys[i], m.vals[i] = id, v
			m.n++
			return
		}
	}
}

// insert adds id unless it is present; it reports whether it added it. One probe for the duplicate check and the
// insert.
func (m *idMap) insert(id uint64, v int32) bool {
	if 2*(m.n+1) > len(m.keys) {
		m.grow()
	}
	for i := m.slot(id); ; i = (i + 1) & m.mask {
		k := m.keys[i]
		if k == id {
			return false
		}
		if k == 0 {
			m.keys[i], m.vals[i] = id, v
			m.n++
			return true
		}
	}
}

func (m *idMap) del(id uint64) {
	i := m.slot(id)
	for {
		k := m.keys[i]
		if k == 0 {
			return
		}
		if k == id {
			break
		}
		i = (i + 1) & m.mask
	}
	// backward shift: move later entries of the cluster into the hole when their home slot allows it
	for j := (i + 1) & m.mask; ; j = (j + 1) & m.mask {
		k := m.keys[j]
		if k == 0 {
			break
		}
		home := m.slot(k)
		// k may move to i if i lies cyclically in [home, j)
		if (j-home)&m.mask >= (j-i)&m.mask {
			m.keys[i], m.vals[i] = k, m.vals[j]
			i = j
		}
	}
	m.keys[i] = 0
	m.n--
}

func (m *idMap) grow() {
	keys, vals := m.keys, m.vals
	m.init(len(keys) * 2)
	m.n = 0
	for i, k := range keys {
		if k != 0 {
			m.put(k, vals[i])
		}
	}
}

func (m *idMap) len() int { return m.n }
