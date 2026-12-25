package validate

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/larytet/ticksim/event"
)

// TEST-V-7 (unit): on a synthetic day the gate runs end to end, follows only test-half orders and reports.
func TestVAL7_Runs(t *testing.T) {
	const px = 1500000
	t0 := time.Date(2026, 1, 5, 15, 0, 0, 0, time.UTC).UnixNano()
	var seq uint64
	ev := func(kind event.Kind, dt time.Duration, id uint64, side int8, price int64, size int32) event.Event {
		seq++
		return event.Event{Ts: t0 + int64(dt), Seq: seq, Kind: kind, OrderID: id, Side: side, Price: price, Size: size}
	}
	var evs []event.Event
	for i := 0; i < 4000; i++ {
		side, price := event.Bid, int64(px-100*int64(i%3))
		if i%2 == 1 {
			side, price = event.Ask, px+100+100*int64(i%3)
		}
		at := time.Duration(i) * time.Millisecond
		evs = append(evs, ev(event.Add, at, uint64(i+1), side, price, 100))
		switch i % 3 {
		case 0:
			evs = append(evs, ev(event.Exec, at+500*time.Microsecond, uint64(i+1), side, price, 100))
		case 1:
			evs = append(evs, ev(event.Cancel, at+700*time.Microsecond, uint64(i+1), side, price, 100))
		}
	}
	v := NewVal7(1)
	for i := range evs {
		v.Step(&evs[i])
	}
	r := v.Finish()
	if r.Followed < 1500 || r.Followed > 2500 || len(r.Rows) == 0 {
		t.Fatalf("followed %d, %d rows", r.Followed, len(r.Rows))
	}
	var b bytes.Buffer
	r.Write(&b, "X/2026-01-05")
	if !strings.Contains(b.String(), "replay / analog") {
		t.Fatal(b.String())
	}
	t.Log(b.String())
}
