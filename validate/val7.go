// Package validate holds the checks that need both the empirical tables and the overlay (requirements section 7).
package validate

import (
	"fmt"
	"io"
	"math"
	"time"

	"github.com/larytet/ticksim/empirical"
	"github.com/larytet/ticksim/event"
	"github.com/larytet/ticksim/overlay"
)

// Val7 is the second gate (VAL-7): where a real order is in our place, the queue replay and the matched curves
// (the analog model's input, EMP-13) must agree.
//
// Our order is a clone placed half a sequence number behind a sampled real order of the test half (every link: the
// ADD and each replace), cancelled at once when that real order is cancelled or replaced, and left to fill by the
// replay otherwise. The analog side is the Kaplan-Meier curve of the training half's links in the matched bucket of
// the real order's state. Per bucket and horizon the two are compared as in EMP-15.
type Val7 struct {
	Tr  *empirical.Tracker
	Sim *overlay.Sim

	fraction uint64
	clones   map[uint64]int32 // live real order id -> index in recs
	recs     []rec
}

type rec struct {
	link  int32
	order int32
}

// NewVal7 follows about fraction of the test half's links.
func NewVal7(fraction float64) *Val7 {
	f := uint64(math.MaxUint64)
	if fraction < 1 {
		f = uint64(fraction * (1 << 63) * 2)
	}
	return &Val7{
		Tr:       empirical.NewTracker(),
		Sim:      overlay.New(overlay.Config{Rules: overlay.DefaultRules(), Independent: true}),
		fraction: f,
		clones:   map[uint64]int32{},
	}
}

func mix(x uint64) uint64 {
	x += 0x632BE59BD9B4E019
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
	x = (x ^ (x >> 27)) * 0x94D049BB133111EB
	return x ^ (x >> 31)
}

// Step applies one recorded event.
func (v *Val7) Step(ev *event.Event) {
	v.Tr.Apply(ev)
	v.Sim.Step(ev)
	switch ev.Kind {
	case event.Cancel, event.Replace:
		if ri, ok := v.clones[ev.OrderID]; ok {
			v.Sim.CancelNow(v.recs[ri].order)
			delete(v.clones, ev.OrderID)
		}
	}
	var id uint64
	switch ev.Kind {
	case event.Add:
		id = ev.OrderID
	case event.Replace:
		id = ev.NewOrderID
	default:
		return
	}
	if v.fraction == 0 || mix(id) > v.fraction {
		return
	}
	li, ok := v.Tr.LinkOf(id)
	if !ok {
		return
	}
	l := &v.Tr.Linkz[li]
	if empirical.Half(v.Tr.Chains[l.Chain].ID) != 1 {
		return
	}
	o := v.Sim.Insert(l.Side, ev.Price, ev.Size, overlay.Key{Ts: ev.Ts, Seq2: 2*ev.Seq + 1})
	v.clones[id] = int32(len(v.recs))
	v.recs = append(v.recs, rec{li, o})
}

// Val7Result is the outcome of the gate on one day.
type Val7Result struct {
	Followed int
	Rows     []empirical.MatchRow
	Share    map[int64]float64 // per horizon: share of the followed orders in buckets where replay and analog agree
	Pass     bool
}

// Finish compares replay with the matched curves.
func (v *Val7) Finish() Val7Result {
	v.Tr.Finish()
	v.Sim.Finish()
	end := v.Sim.Now()
	tr := v.Tr
	p := empirical.NewPredictor(len(tr.Linkz), func(i int) (empirical.Unit, *empirical.State, int8, bool) {
		l := &tr.Linkz[i]
		return empirical.LinkUnit(l), &l.State, l.Side, empirical.Half(tr.Chains[l.Chain].ID) == 0
	})
	test := map[empirical.Cell][]empirical.Unit{}
	for _, r := range v.recs {
		l := &tr.Linkz[r.link]
		o := &v.Sim.Orders[r.order]
		var u empirical.Unit
		switch {
		case o.FirstFill >= 0:
			u = empirical.Unit{Dur: o.FirstFill - l.Ts, Filled: true}
		case o.End >= 0:
			u = empirical.Unit{Dur: o.End - l.Ts}
		default:
			u = empirical.Unit{Dur: end - l.Ts}
		}
		if c, ok := p.Match(&l.State, l.Side); ok {
			test[c] = append(test[c], u)
		}
	}
	res := Val7Result{Followed: len(v.recs), Rows: p.Compare(test)}
	res.Share, res.Pass = empirical.MatchSummary(res.Rows)
	return res
}

// Write prints the verdict and, per position and horizon, the replay and analog fill probabilities weighted by the
// number of followed orders.
func (r Val7Result) Write(w io.Writer, name string) {
	verdict := "FAILS"
	if r.Pass {
		verdict = "passes"
	}
	fmt.Fprintf(w, "gate %s (VAL-7, replay against matched curves): %d real orders followed; the gate %s (%.0f%% of orders in agreeing buckets at every horizon)\n",
		name, r.Followed, verdict, 100*empirical.MatchGate)
	fmt.Fprintf(w, "    %-12s", "")
	for _, h := range empirical.FillHorizons {
		fmt.Fprintf(w, " %13s", fmtDur(h))
	}
	fmt.Fprintf(w, "\n    %-12s", "agree %")
	for _, h := range empirical.FillHorizons {
		fmt.Fprintf(w, " %13.1f", 100*r.Share[int64(h)])
	}
	fmt.Fprintln(w)
	type acc struct{ n, pred, obs float64 }
	by := map[string]map[int64]*acc{}
	var order []string
	for _, row := range r.Rows {
		if by[row.Position] == nil {
			by[row.Position] = map[int64]*acc{}
			order = append(order, row.Position)
		}
		a := by[row.Position][row.HorizonNs]
		if a == nil {
			a = &acc{}
			by[row.Position][row.HorizonNs] = a
		}
		a.n += float64(row.NTest)
		a.pred += float64(row.NTest) * row.Predicted
		a.obs += float64(row.NTest) * row.Observed
	}
	fmt.Fprintf(w, "    fill probability %%, replay / analog:\n")
	for _, pos := range order {
		fmt.Fprintf(w, "    %-12s", pos)
		for _, h := range empirical.FillHorizons {
			a := by[pos][int64(h)]
			fmt.Fprintf(w, " %6.1f/%6.1f", 100*a.obs/a.n, 100*a.pred/a.n)
		}
		fmt.Fprintln(w)
	}
}

func fmtDur(d time.Duration) string {
	switch {
	case d < time.Millisecond:
		return fmt.Sprintf("%dus", d/time.Microsecond)
	case d < time.Second:
		return fmt.Sprintf("%dms", d/time.Millisecond)
	}
	return fmt.Sprintf("%ds", d/time.Second)
}
