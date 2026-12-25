package overlay

import (
	"fmt"
	"io"

	"github.com/larytet/ticksim/event"
)

// Conservation checks that every share of a recorded execution fills our orders at most once, and reports the
// shares our passive fills took from recorded orders (VAL-5).
//
// Our orders never change the recorded events, so a passive fill by rules 2, 3, 4 or 8 is a share the recorded
// data gave to a real order (one behind us, at a worse price, at the old touch, or a hidden one) that would have
// reached us first: it is displaced, and reported by rule. Rule 3 displaces too (the price traded through ours went
// to orders at worse prices). Taking fills never exceed the displayed size not already taken (OVL-5).
type Conservation struct {
	Executions int      // recorded executions that filled our orders
	Violations int      // executions whose shares filled our orders more than once
	Displaced  [9]int64 // shares by rule
	Taken      int64    // shares our taking orders took
	Applicable bool     // false in Independent mode, where every order is its own experiment
}

// Conservation computes the report from the fills.
func (s *Sim) Conservation() Conservation {
	c := Conservation{Applicable: !s.Cfg.Independent}
	var seq uint64
	var sum int64
	var size int32
	flush := func() {
		if seq != 0 {
			c.Executions++
			if sum > int64(size) {
				c.Violations++
			}
		}
	}
	for _, f := range s.Fills {
		if f.Taker {
			c.Taken += int64(f.Size)
			continue
		}
		c.Displaced[f.Rule] += int64(f.Size)
		if f.Seq != seq {
			flush()
			seq, sum, size = f.Seq, 0, f.EventSize
		}
		sum += int64(f.Size)
	}
	flush()
	return c
}

// Summary is the outcome of one run.
type Summary struct {
	Orders, Takers, Filled, Rejected int
	Shares                           [9]int64 // filled shares by rule; rule 0 is taking
	FilledAfterCancelSent            int64
}

// Summary sums the orders and fills.
func (s *Sim) Summary() Summary {
	var r Summary
	for i := range s.Orders {
		o := &s.Orders[i]
		r.Orders++
		if o.Taker {
			r.Takers++
		}
		if o.Filled > 0 {
			r.Filled++
		}
		if o.Status == Rejected {
			r.Rejected++
		}
		r.FilledAfterCancelSent += int64(o.FilledAfterCancelSent)
	}
	for _, f := range s.Fills {
		r.Shares[f.Rule] += int64(f.Size)
	}
	return r
}

// Pair runs one strategy twice over the same events: with the configured rules and with rules 2 and 4 off, so
// that every result is reported both ways (OVL-7).
type Pair struct{ With, Without *Sim }

// NewPair returns the two simulations; strategy is called after each event of each of them.
func NewPair(cfg Config, strategy func(*Sim, *event.Event)) *Pair {
	off := cfg
	off.Rules.Rule2, off.Rules.Rule4 = false, false
	p := &Pair{New(cfg), New(off)}
	p.With.OnEvent, p.Without.OnEvent = strategy, strategy
	return p
}

// Step applies one recorded event to both.
func (p *Pair) Step(ev *event.Event) {
	p.With.Step(ev)
	p.Without.Step(ev)
}

// Finish finishes both.
func (p *Pair) Finish() {
	p.With.Finish()
	p.Without.Finish()
}

// Write prints both summaries side by side, with the totals of rules 1 and 3 only (the price traded through ours)
// and the conservation report of the run with all rules.
func (p *Pair) Write(w io.Writer, name string) {
	a, b := p.With.Summary(), p.Without.Summary()
	fmt.Fprintf(w, "%s: %d orders (%d taking), %d rejected\n", name, a.Orders, a.Takers, a.Rejected)
	fmt.Fprintf(w, "    %-34s %14s %14s\n", "", "rules 2, 4 on", "rules 2, 4 off")
	row := func(label string, x, y int64) { fmt.Fprintf(w, "    %-34s %14d %14d\n", label, x, y) }
	row("orders filled", int64(a.Filled), int64(b.Filled))
	for _, r := range []int{0, 2, 3, 4, 8} {
		label := fmt.Sprintf("shares filled by rule %d", r)
		if r == 0 {
			label = "shares taken"
		}
		row(label, a.Shares[r], b.Shares[r])
	}
	row("passive shares, rules 1 and 3 only", a.Shares[3], b.Shares[3])
	row("filled after a cancel was sent", a.FilledAfterCancelSent, b.FilledAfterCancelSent)
	c := p.With.Conservation()
	fmt.Fprintf(w, "    conservation (VAL-5): %d of %d executions filled us more than once; displaced shares by rule 2: %d, 3: %d, 4: %d, 8: %d\n",
		c.Violations, c.Executions, c.Displaced[2], c.Displaced[3], c.Displaced[4], c.Displaced[8])
}
