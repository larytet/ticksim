package overlay

import (
	"bytes"
	"fmt"
	"os"
	"testing"

	"github.com/larytet/ticksim/dfs"
	"github.com/larytet/ticksim/event"
)

// TEST-V-1/2 on a hand-written day: every order sampled.
func TestVAL2_VAL3_ShadowHandWritten(t *testing.T) {
	g := &seqGen{}
	evs := []event.Event{
		g.ev(event.Add, 10, 1, B, P, 100),
		g.ev(event.Add, 11, 2, B, P, 100),
		g.ev(event.Add, 12, 9, A, P+T, 100),
		g.ev(event.Exec, 20, 1, B, P, 60),
		g.ev(event.Exec, 21, 1, B, P, 40),   // 1 fully executed: the clone behind it is first in line
		g.ev(event.Reduce, 22, 2, B, P, 10), // not an execution
		g.ev(event.Exec, 23, 2, B, P, 50),   // fills the back clone of 1 (rule 2)
		g.ev(event.Add, 24, 3, B, P-T, 100),
		g.ev(event.Cancel, 25, 2, B, P, 40),
		g.ev(event.Exec, 26, 3, B, P-T, 100), // trades through P
		g.ev(event.Replace, 27, 9, A, P+T, 100),
	}
	evs[len(evs)-1].NewOrderID = 10
	sh := NewShadower(1)
	for i := range evs {
		sh.Step(&evs[i])
	}
	st := sh.Finish()
	if st.Sampled != 4 || st.BackMismatch != 0 || st.FrontMismatch != 0 || st.FrontChecked != 3 || st.BackFilled != 1 || st.BackRules[2] != 50 || st.BackRules[3] != 50 {
		t.Fatalf("%+v", st)
	}
}

// A clone that fills while its real order still rests ahead of it is a mismatch: the check can fail.
func TestVAL2_ShadowCatchesViolation(t *testing.T) {
	g := &seqGen{}
	evs := []event.Event{
		g.ev(event.Add, 10, 1, B, P, 100),
		g.ev(event.Add, 11, 2, B, P-T, 150),
		g.ev(event.Exec, 20, 2, B, P-T, 150), // trades through P while order 1 is still there: not FIFO
	}
	sh := NewShadower(1)
	for i := range evs {
		sh.Step(&evs[i])
	}
	if st := sh.Finish(); st.BackMismatch != 1 {
		t.Fatalf("%+v", st)
	}
}

// TEST-V-6: shadow tests on the committed samples, so CI runs them without the host.
func TestVAL6_ShadowSamples(t *testing.T) {
	for _, f := range []string{"../testdata/sample/stream/TEST/2026-01-05.parquet", "../testdata/e2e/stream/AAPL/2019-06-04.parquet"} {
		if b, err := os.ReadFile(f); err != nil || bytes.HasPrefix(b, []byte("version https://git-lfs")) {
			t.Logf("%s: not here or an LFS pointer (checked out without LFS): skipped", f)
			continue
		}
		evs, err := dfs.ReadStream(f)
		if err != nil {
			t.Fatal(err)
		}
		sh := NewShadower(1)
		for i := range evs {
			sh.Step(&evs[i])
		}
		st := sh.Finish()
		t.Logf("%s: %+v", f, st)
		if st.BackMismatch != 0 || st.FrontMismatch != 0 {
			t.Fatalf("%s: %v", f, st.Examples)
		}
	}
}

// TEST-V-5 (overlay part): two runs over the same events give identical orders, fills and sweeps.
func TestVAL6_Deterministic(t *testing.T) {
	evs, err := dfs.ReadStream("../testdata/sample/stream/TEST/2026-01-05.parquet")
	if err != nil {
		t.Fatal(err)
	}
	runOnce := func() *Sim {
		s := New(Config{Latency: Latency{Decide: 1000, Order: 5000, Cancel: 3000}, Rules: DefaultRules()})
		s.OnEvent = func(s *Sim, ev *event.Event) {
			if ev.Kind == event.Add {
				id := s.Post(ev.Side, ev.Price, 10)
				if ev.Seq%2 == 0 {
					s.Cancel(id)
				}
			}
		}
		for i := range evs {
			s.Step(&evs[i])
		}
		s.Finish()
		return s
	}
	a, b := runOnce(), runOnce()
	if fmt.Sprint(a.Orders, a.Fills, a.Sweeps) != fmt.Sprint(b.Orders, b.Fills, b.Sweeps) {
		t.Fatal("runs differ")
	}
}
