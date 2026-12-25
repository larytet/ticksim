package book

import (
	"fmt"
	"io"
	"time"
	_ "time/tzdata" // America/New_York inside the static binary

	"github.com/larytet/ticksim/event"
)

// Report is the integrity report of one symbol and day (BOOK-4).
type Report struct {
	Symbol, Day string

	Events             int64
	ByKind             [event.NumKinds]int64
	UnknownOrder       [event.NumKinds]int64 // events that act on an order not in the book
	NegativeSize       int64                 // an execution or reduce larger than the order's remaining size
	SideMismatch       int64                 // the event's side differs from the order's in the book
	PriceMismatch      int64                 // E, X or D price differs from the order's in the book
	CancelSizeMismatch int64                 // D shares differ from the order's remaining size
	DuplicateAdds      int64                 // ADD (or the new id of a REPLACE) of an id that is already live
	ZeroSizeAdds       int64                 // ADD or REPLACE with size 0 (added anyway, counted)
	SharesByKind       [event.NumKinds]int64 // shares of each kind of event

	LockedNs, CrossedNs       int64 // total time the book was locked (bid == ask) or crossed (bid > ask)
	LockedRegNs, CrossedRegNs int64 // the same, within regular hours 09:30 to 16:00 New York time
	CrossedEvents             int64 // events after which the book was crossed

	LiveAtEnd       int64
	FirstTs, LastTs int64

	// From the datafeedfs pass logs of the day (set by the caller; PassChecked false when no log was found).
	PassChecked    bool
	PassSeqGaps    int64
	PassDuplicates int64
	PassLogs       []string
	HaltsAvailable bool // HALT and RESUME are not in the stream kind: always false in version 1
}

func (r *Report) init() { r.FirstTs = -1 }

func (r *Report) count(ev *event.Event) {
	if r.FirstTs < 0 {
		r.FirstTs = ev.Ts
	}
	r.LastTs = ev.Ts
	r.Events++
	if ev.Kind < event.NumKinds {
		r.ByKind[ev.Kind]++
		r.SharesByKind[ev.Kind] += int64(ev.Size)
	}
}

// UnknownExecs is the number of executions on orders not in the book: the critical measure, because they hide fills.
func (r *Report) UnknownExecs() int64 {
	return r.UnknownOrder[event.Exec] + r.UnknownOrder[event.ExecPrice]
}

// UnknownTotal is the number of events of any kind on orders not in the book.
func (r *Report) UnknownTotal() int64 {
	var n int64
	for _, v := range r.UnknownOrder {
		n += v
	}
	return n
}

// MaxUnknownShare is the share of events on unknown orders above which a day is unusable (BOOK-5).
const MaxUnknownShare = 0.0001

// Usable says whether the day can be used, and why not (BOOK-5).
func (r *Report) Usable() (bool, []string) {
	var why []string
	if r.PassSeqGaps > 0 {
		why = append(why, fmt.Sprintf("datafeedfs pass reported %d sequence gap messages", r.PassSeqGaps))
	}
	if r.PassDuplicates > 0 {
		why = append(why, fmt.Sprintf("datafeedfs pass reported %d duplicates", r.PassDuplicates))
	}
	if r.Events > 0 && float64(r.UnknownTotal()) > MaxUnknownShare*float64(r.Events) {
		why = append(why, fmt.Sprintf("%d events on unknown orders (%.4f%%, limit %.2f%%)", r.UnknownTotal(),
			100*float64(r.UnknownTotal())/float64(r.Events), 100*MaxUnknownShare))
	}
	return len(why) == 0, why
}

// Write prints the report as text.
func (r *Report) Write(w io.Writer) {
	ok, why := r.Usable()
	fmt.Fprintf(w, "integrity %s %s: ", r.Symbol, r.Day)
	if ok {
		fmt.Fprintln(w, "usable")
	} else {
		fmt.Fprintln(w, "UNUSABLE")
		for _, s := range why {
			fmt.Fprintf(w, "  reason: %s\n", s)
		}
	}
	fmt.Fprintf(w, "  events %d", r.Events)
	if r.Events > 0 {
		fmt.Fprintf(w, ", %s to %s New York time", time.Unix(0, r.FirstTs).In(newYork).Format("15:04:05.000000000"), time.Unix(0, r.LastTs).In(newYork).Format("15:04:05.000000000"))
	}
	fmt.Fprintln(w)
	for k := event.Kind(1); k < event.NumKinds; k++ {
		if r.ByKind[k] > 0 || r.UnknownOrder[k] > 0 {
			fmt.Fprintf(w, "    %-13s %12d", k, r.ByKind[k])
			if r.UnknownOrder[k] > 0 {
				fmt.Fprintf(w, "   on unknown orders %d", r.UnknownOrder[k])
			}
			fmt.Fprintln(w)
		}
	}
	fmt.Fprintf(w, "  unknown-order events %d (executions %d)\n", r.UnknownTotal(), r.UnknownExecs())
	disp := r.SharesByKind[event.Exec] + r.SharesByKind[event.ExecPrice]
	hid := r.SharesByKind[event.TradeHidden]
	if disp+hid > 0 {
		fmt.Fprintf(w, "  executed shares: displayed %d, hidden %d (%.1f%% hidden), cross %d\n", disp, hid,
			100*float64(hid)/float64(disp+hid), r.SharesByKind[event.Cross])
	}
	fmt.Fprintf(w, "  negative sizes %d, side mismatches %d, price mismatches %d, delete size mismatches %d, duplicate adds %d, zero-size adds %d\n",
		r.NegativeSize, r.SideMismatch, r.PriceMismatch, r.CancelSizeMismatch, r.DuplicateAdds, r.ZeroSizeAdds)
	fmt.Fprintf(w, "  crossed %s (regular hours %s, %d events), locked %s (regular hours %s)\n",
		time.Duration(r.CrossedNs), time.Duration(r.CrossedRegNs), r.CrossedEvents, time.Duration(r.LockedNs), time.Duration(r.LockedRegNs))
	fmt.Fprintf(w, "  orders live at the end %d\n", r.LiveAtEnd)
	if r.PassChecked {
		fmt.Fprintf(w, "  datafeedfs pass: seq gaps %d, duplicates %d (%d log(s))\n", r.PassSeqGaps, r.PassDuplicates, len(r.PassLogs))
	} else {
		fmt.Fprintln(w, "  datafeedfs pass: no pass log found, sequence gaps not checked")
	}
	fmt.Fprintln(w, "  halts: not available in the stream kind (version 1)")
}

// crossClock measures how long the book is locked or crossed.
type crossClock struct {
	started           bool
	state             int8  // 0 normal, 1 locked, 2 crossed
	since             int64 // ts when the state began
	regOpen, regClose int64
}

var newYork, _ = time.LoadLocation("America/New_York")

// RegularHours returns 09:30 and 16:00 New York time of the day of ts, in ns since the epoch.
func RegularHours(ts int64) (open, close int64) { return regularHours(ts) }

func regularHours(ts int64) (open, close int64) {
	t := time.Unix(0, ts).In(newYork)
	y, m, d := t.Date()
	return time.Date(y, m, d, 9, 30, 0, 0, newYork).UnixNano(), time.Date(y, m, d, 16, 0, 0, 0, newYork).UnixNano()
}

func overlap(a, b, lo, hi int64) int64 {
	a, b = max(a, lo), min(b, hi)
	if b > a {
		return b - a
	}
	return 0
}

func (c *crossClock) account(r *Report, until int64) {
	if c.state == 0 {
		return
	}
	d, reg := until-c.since, overlap(c.since, until, c.regOpen, c.regClose)
	if c.state == 1 {
		r.LockedNs += d
		r.LockedRegNs += reg
	} else {
		r.CrossedNs += d
		r.CrossedRegNs += reg
	}
}

func (c *crossClock) after(b *Book, ev *event.Event) {
	if !c.started {
		c.started = true
		c.regOpen, c.regClose = regularHours(ev.Ts)
		c.since = ev.Ts
	}
	var state int8
	bid, _, okB := b.bids.best()
	ask, _, okA := b.asks.best()
	if okB && okA {
		if bid == ask {
			state = 1
		} else if bid > ask {
			state = 2
		}
	}
	if state == 2 {
		b.Report.CrossedEvents++
	}
	if state != c.state {
		c.account(&b.Report, ev.Ts)
		c.state, c.since = state, ev.Ts
	}
}

func (c *crossClock) close(r *Report) {
	if c.started {
		c.account(r, r.LastTs)
		c.state = 0
	}
}
