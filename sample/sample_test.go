package sample

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/larytet/ticksim/book"
	"github.com/larytet/ticksim/dfs"
	"github.com/larytet/ticksim/event"
)

// TEST-C-1: the cut of the committed sample day rebuilds cleanly to the same book as the full day at the window end.
func TestCI4_CutSnapshotAndWindow(t *testing.T) {
	evs, err := dfs.ReadStream(dfs.Config{Data: "../testdata/sample"}.StreamPath("TEST", "2026-01-05"))
	if err != nil {
		t.Fatal(err)
	}
	from, to := evs[0].Ts+11_000, evs[0].Ts+16_000 // from the X of order 2 up to (not including) ts+16us
	rows := Cut(evs, from, to)

	// the snapshot: orders 1 (40 left after the execution of 60), 2, 3, 4, 5, in (ts, seq) order, original keys
	var snap []uint64
	for _, r := range rows {
		if r.Timestamp < from {
			if r.Event != "A" {
				t.Fatalf("snapshot row %+v", r)
			}
			snap = append(snap, r.Ref)
		}
	}
	if !reflect.DeepEqual(snap, []uint64{1, 2, 3, 4, 5}) || rows[0].Shares != 40 || rows[0].Seq != 100 {
		t.Fatalf("snapshot %v first %+v", snap, rows[0])
	}
	// the window: X, P, U, C, D (ts+11..15us)
	var window []string
	for _, r := range rows[len(snap):] {
		window = append(window, r.Event)
	}
	if !reflect.DeepEqual(window, []string{"X", "P", "U", "C", "D"}) {
		t.Fatalf("window %v", window)
	}

	// it decodes, rebuilds without problems, and equals the full day's book at the window end
	var buf bytes.Buffer
	if err := dfs.WriteStream(&buf, rows); err != nil {
		t.Fatal(err)
	}
	cut, err := dfs.DecodeStream(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	small, full := book.New(), book.New()
	for i := range cut {
		small.Apply(&cut[i])
	}
	for i := range evs {
		if evs[i].Ts < to {
			full.Apply(&evs[i])
		}
	}
	if r := small.Finish(); r.UnknownTotal() != 0 || r.DuplicateAdds != 0 || r.CancelSizeMismatch != 0 {
		t.Fatalf("sample report %+v", r)
	}
	for _, side := range []int8{event.Bid, event.Ask} {
		if !reflect.DeepEqual(small.Top(side, 10), full.Top(side, 10)) {
			t.Fatalf("side %d: %v vs %v", side, small.Top(side, 10), full.Top(side, 10))
		}
	}
	if !reflect.DeepEqual(small.Orders(), full.Orders()) {
		t.Fatal("orders differ")
	}
}

// ToRow is the inverse of Convert.
func TestCI4_RowRoundTrip(t *testing.T) {
	for _, r := range dfs.SampleRows() {
		ev, err := dfs.Convert(&r, 0)
		if err != nil {
			t.Fatal(err)
		}
		back := dfs.ToRow(&ev)
		ev2, err := dfs.Convert(&back, 0)
		if err != nil || ev2 != ev {
			t.Fatalf("%+v -> %+v -> %+v (%v)", r, back, ev2, err)
		}
	}
}

// TEST-C-1: from the start of the day there is no snapshot, only the first messages.
func TestCI4_CutFromDayStart(t *testing.T) {
	evs, err := dfs.ReadStream(dfs.Config{Data: "../testdata/sample"}.StreamPath("TEST", "2026-01-05"))
	if err != nil {
		t.Fatal(err)
	}
	rows := Cut(evs, evs[0].Ts, evs[0].Ts+3_000)
	if len(rows) != 4 || rows[0].Ref != 1 || rows[3].Ref != 4 {
		t.Fatalf("%+v", rows)
	}
}
