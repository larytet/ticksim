package book

import "testing"

// The id map agrees with a Go map under a long random mix of puts and deletes (growth and backward shifts).
func TestIDMapAgainstMap(t *testing.T) {
	m := newIDMap(4)
	ref := map[uint64]int32{}
	x := uint64(12345)
	rnd := func() uint64 { x ^= x << 13; x ^= x >> 7; x ^= x << 17; return x }
	for step := 0; step < 300000; step++ {
		id := rnd()%5000 + 1
		if rnd()%3 == 0 {
			m.del(id)
			delete(ref, id)
		} else {
			m.put(id, int32(step))
			ref[id] = int32(step)
		}
		if step%1000 == 0 {
			if m.len() != len(ref) {
				t.Fatalf("len %d want %d", m.len(), len(ref))
			}
			for id := uint64(1); id <= 5000; id++ {
				v, ok := m.get(id)
				w, wok := ref[id]
				if ok != wok || v != w {
					t.Fatalf("step %d id %d: %d %v want %d %v", step, id, v, ok, w, wok)
				}
			}
		}
	}
}
