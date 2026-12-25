package book

import (
	"math/rand"
	"sort"
	"testing"
)

// The ladder against a plain reference: random inserts and removes over a price range far wider than the window,
// clustered near a drifting touch like real books, on both sides.
func TestBOOK_LadderMatchesReference(t *testing.T) {
	for _, sign := range []int64{1, -1} {
		rng := rand.New(rand.NewSource(7 + sign))
		s := newSide(sign)
		ref := map[int64]int64{} // price -> total
		touch := int64(1500000)
		for step := 0; step < 200000; step++ {
			if step%1000 == 0 {
				touch += int64(rng.Intn(200001) - 100000) // the touch drifts by up to $10
				if touch < 100 {
					touch = 100
				}
			}
			var price int64
			switch r := rng.Intn(10); {
			case r < 7:
				price = touch + int64(rng.Intn(2001)-1000) // near the touch
			case r < 9:
				price = 100 + int64(rng.Intn(20000000)) // anywhere, up to $2000
			default:
				price = touch + int64(rng.Intn(800001)-400000) // around the window edge
			}
			if price <= 0 {
				price = 1
			}
			if _, ok := ref[price]; ok && rng.Intn(2) == 0 {
				s.removeLevel(price)
				delete(ref, price)
			} else {
				l := s.insertLevel(price)
				l.total++
				ref[price]++
			}
			if step%97 == 0 {
				check(t, &s, ref, sign, step)
			}
		}
		check(t, &s, ref, sign, -1)
	}
}

func check(t *testing.T, s *bookSide, ref map[int64]int64, sign int64, step int) {
	t.Helper()
	prices := make([]int64, 0, len(ref))
	for p := range ref {
		prices = append(prices, p)
	}
	sort.Slice(prices, func(i, j int) bool { return sign*prices[i] > sign*prices[j] }) // best first
	p, sz, ok := s.best()
	if ok != (len(prices) > 0) || ok && (p != prices[0] || sz != ref[p]) {
		t.Fatalf("step %d: best %d %d %v, want %v", step, p, sz, ok, prices[:min(1, len(prices))])
	}
	if s.n != len(ref) {
		t.Fatalf("step %d: %d levels, want %d", step, s.n, len(ref))
	}
	top := s.top(25)
	for i, l := range top {
		if l.price != prices[i] || l.total != ref[prices[i]] {
			t.Fatalf("step %d: top %d is %d, want %d", step, i, l.price, prices[i])
		}
	}
	if len(top) != min(25, len(prices)) {
		t.Fatalf("step %d: top has %d", step, len(top))
	}
	if step%970 == 0 {
		n := 0
		s.each(func(l *level) {
			n++
			if ref[l.price] != l.total {
				t.Fatalf("step %d: level %d total %d, want %d", step, l.price, l.total, ref[l.price])
			}
		})
		if n != len(ref) {
			t.Fatalf("step %d: each saw %d", step, n)
		}
		for _, p := range prices {
			if l := s.levelAt(p); l == nil || l.total != ref[p] {
				t.Fatalf("step %d: levelAt(%d)", step, p)
			}
		}
	}
}
