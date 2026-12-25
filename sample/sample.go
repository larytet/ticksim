// Package sample cuts a small self-contained piece of a recorded day: a snapshot of the book at the window start
// followed by every message inside the window (requirement CI-4).
package sample

import (
	"github.com/larytet/ticksim/book"
	"github.com/larytet/ticksim/dfs"
	"github.com/larytet/ticksim/event"
)

// Cut returns the rows of the sample for the window [from, to) in ns: one ADD per order live at from, with its
// remaining size and original (ts, seq), then the recorded messages with from <= ts < to. Because every order a
// window message refers to is either in the snapshot or added inside the window, the sample rebuilds without
// unknown orders, and to the same book as the whole day at the window end.
func Cut(evs []event.Event, from, to int64) []dfs.StreamRow {
	b := book.New()
	i := 0
	for ; i < len(evs) && evs[i].Ts < from; i++ {
		b.Apply(&evs[i])
	}
	var rows []dfs.StreamRow
	for _, o := range b.Orders() {
		ev := event.Event{Ts: o.Ts, Seq: o.Seq, Kind: event.Add, OrderID: o.ID, Side: o.Side, Price: o.Price, Size: o.Size}
		rows = append(rows, dfs.ToRow(&ev))
	}
	for ; i < len(evs) && evs[i].Ts < to; i++ {
		rows = append(rows, dfs.ToRow(&evs[i]))
	}
	return rows
}
