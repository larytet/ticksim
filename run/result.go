package run

import (
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress/zstd"

	"github.com/larytet/ticksim/event"
	"github.com/larytet/ticksim/overlay"
	"github.com/larytet/ticksim/strategy"
)

// MarkoutHorizons of our fills; -1 is the close (the midpoint at 16:00 New York time, see mids.closeTouch).
var MarkoutHorizons = []time.Duration{time.Millisecond, 100 * time.Millisecond, time.Second, 10 * time.Second, time.Minute, -1}

// Summary of one symbol in one variant (OUT-1).
type Summary struct {
	Variant         string  `parquet:"variant,dict"`
	Symbol          string  `parquet:"symbol,dict"`
	Day             string  `parquet:"day,dict"`
	Orders          int64   `parquet:"orders"`
	Taking          int64   `parquet:"taking"`
	Rejected        int64   `parquet:"rejected"`
	OrdersFilled    int64   `parquet:"orders_filled"`
	Bought          int64   `parquet:"bought"`
	Sold            int64   `parquet:"sold"`
	PassiveShares   int64   `parquet:"passive_shares"`
	TakenShares     int64   `parquet:"taken_shares"`
	Rule3Shares     int64   `parquet:"rule3_shares"` // the fills of rules 1 and 3 only: the price traded through ours
	FilledAfterCxl  int64   `parquet:"filled_after_cancel_sent"`
	EndInventory    int64   `parquet:"end_inventory"`
	MaxAbsInventory int64   `parquet:"max_abs_inventory"`
	Trading         float64 `parquet:"trading"` // cash plus the end inventory at the closing midpoint, dollars
	Rebates         float64 `parquet:"rebates"`
	TakeFees        float64 `parquet:"take_fees"`
	FlattenCost     float64 `parquet:"flatten_cost"` // half the closing spread on the end inventory
	Net             float64 `parquet:"net"`
	Markout1ms      float64 `parquet:"markout_1ms"` // dollars per share, size-weighted, positive is good for us
	Markout100ms    float64 `parquet:"markout_100ms"`
	Markout1s       float64 `parquet:"markout_1s"`
	Markout10s      float64 `parquet:"markout_10s"`
	Markout60s      float64 `parquet:"markout_60s"`
	MarkoutClose    float64 `parquet:"markout_close"`
}

// FillRow is one row of fills.parquet.
type FillRow struct {
	Variant     string `parquet:"variant,dict"`
	Symbol      string `parquet:"symbol,dict"`
	Day         string `parquet:"day,dict"`
	Order       int32  `parquet:"order"`
	Ts          int64  `parquet:"ts,timestamp(nanosecond)"`
	Side        int8   `parquet:"side"`
	Price       int64  `parquet:"price"`
	Size        int32  `parquet:"size"`
	Rule        uint8  `parquet:"rule"`
	Taker       bool   `parquet:"taker"`
	QueueRank   int32  `parquet:"queue_rank_at_arrival"`
	AheadShares int64  `parquet:"ahead_shares_at_arrival"`
	DelayNs     int64  `parquet:"delay_from_trigger_ns"`
	AfterCancel bool   `parquet:"after_cancel_sent"`
}

// OrderRow is one row of orders.parquet.
type OrderRow struct {
	Variant     string `parquet:"variant,dict"`
	Symbol      string `parquet:"symbol,dict"`
	Day         string `parquet:"day,dict"`
	Order       int32  `parquet:"order"`
	Side        int8   `parquet:"side"`
	Price       int64  `parquet:"price"`
	Size        int32  `parquet:"size"`
	Taker       bool   `parquet:"taker"`
	Decided     int64  `parquet:"decided,timestamp(nanosecond)"`
	Lands       int64  `parquet:"lands,timestamp(nanosecond)"`
	Status      string `parquet:"status,dict"`
	Reason      string `parquet:"reason,dict"`
	Filled      int32  `parquet:"filled"`
	End         int64  `parquet:"end_ns"` // -1: live at the end of the day
	CancelSent  int64  `parquet:"cancel_sent_ns"`
	FilledAfter int32  `parquet:"filled_after_cancel_sent"`
	QueueRank   int32  `parquet:"queue_rank_at_arrival"`
	AheadShares int64  `parquet:"ahead_shares_at_arrival"`
}

// Summarize computes the summary of every symbol of an engine.
func (e *Engine) Summarize(day string) []Summary {
	var out []Summary
	for _, a := range e.Accts {
		s := Summary{Variant: e.Cfg.Name, Symbol: a.sym, Day: day, Rebates: a.Rebates, TakeFees: a.TakeFees,
			EndInventory: a.Inv, MaxAbsInventory: a.MaxAbsInv}
		for i := range a.Sim.Orders {
			o := &a.Sim.Orders[i]
			s.Orders++
			if o.Taker {
				s.Taking++
			}
			if o.Status == overlay.Rejected {
				s.Rejected++
			}
			if o.Filled > 0 {
				s.OrdersFilled++
			}
			s.FilledAfterCxl += int64(o.FilledAfterCancelSent)
		}
		var mk [6]struct{ n, sum float64 }
		closeMid, closeOK := a.mids.close()
		for _, f := range a.Fills {
			n := int64(f.Size)
			if f.Side == event.Bid {
				s.Bought += n
			} else {
				s.Sold += n
			}
			switch {
			case f.Taker:
				s.TakenShares += n
			default:
				s.PassiveShares += n
				if f.Rule == 3 {
					s.Rule3Shares += n
				}
			}
			px := float64(f.Price) / event.PriceScale
			for hi, h := range MarkoutHorizons {
				var m float64
				var ok bool
				if h < 0 {
					m, ok = closeMid, closeOK
				} else {
					m, ok = a.mids.at(f.Ts + int64(h))
				}
				if ok {
					mk[hi].n += float64(n)
					mk[hi].sum += float64(n) * float64(f.Side) * (m - px)
				}
			}
		}
		ms := make([]float64, len(mk))
		for i := range mk {
			ms[i] = math.NaN()
			if mk[i].n > 0 {
				ms[i] = mk[i].sum / mk[i].n
			}
		}
		s.Markout1ms, s.Markout100ms, s.Markout1s, s.Markout10s, s.Markout60s, s.MarkoutClose = ms[0], ms[1], ms[2], ms[3], ms[4], ms[5]
		s.Trading = a.Cash
		if closeOK {
			s.Trading += float64(a.Inv) * closeMid
			// marked and flattened at the 16:00 touch: after hours the quote is often a stub far from the market
			bid, ask, _ := a.mids.closeTouch()
			s.FlattenCost = float64(abs(a.Inv)) * float64(ask-bid) / 2 / event.PriceScale
		}
		s.Net = s.Trading + s.Rebates - s.TakeFees - s.FlattenCost
		out = append(out, s)
	}
	return out
}

func (e *Engine) rows(day string) ([]FillRow, []OrderRow) {
	var fr []FillRow
	var or []OrderRow
	for _, a := range e.Accts {
		for _, f := range a.Sim.Fills {
			o := &a.Sim.Orders[f.Order]
			fr = append(fr, FillRow{Variant: e.Cfg.Name, Symbol: a.sym, Day: day, Order: f.Order, Ts: f.Ts, Side: o.Side, Price: f.Price,
				Size: f.Size, Rule: f.Rule, Taker: f.Taker, QueueRank: o.QueueArrival, AheadShares: o.AheadArrival,
				DelayNs: f.Ts - o.Decided, AfterCancel: f.AfterCancelSent})
		}
		for i := range a.Sim.Orders {
			o := &a.Sim.Orders[i]
			or = append(or, OrderRow{Variant: e.Cfg.Name, Symbol: a.sym, Day: day, Order: o.ID, Side: o.Side, Price: o.Price, Size: o.Size,
				Taker: o.Taker, Decided: o.Decided, Lands: o.Lands, Status: o.Status.String(), Reason: o.Reason, Filled: o.Filled,
				End: o.End, CancelSent: o.CancelSent, FilledAfter: o.FilledAfterCancelSent, QueueRank: o.QueueArrival, AheadShares: o.AheadArrival})
		}
	}
	return fr, or
}

func writeTable[T any](path string, rows []T) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := parquet.NewGenericWriter[T](f, parquet.Compression(&zstd.Codec{}))
	if _, err := w.Write(rows); err != nil {
		f.Close()
		return err
	}
	if err := w.Close(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// Result of a run: every engine, finished.
type Result struct {
	Strategy string
	Day      string
	Engines  []*Engine
}

// Write writes fills, orders and summary as parquet under dir/STRATEGY/DAY/, and returns that directory.
func (r *Result) Write(dir string) (string, error) {
	out := filepath.Join(dir, r.Strategy, r.Day)
	if err := os.MkdirAll(out, 0o755); err != nil {
		return "", err
	}
	var fills []FillRow
	var orders []OrderRow
	var sums []Summary
	for _, e := range r.Engines {
		f, o := e.rows(r.Day)
		fills, orders = append(fills, f...), append(orders, o...)
		sums = append(sums, e.Summarize(r.Day)...)
	}
	if err := writeTable(filepath.Join(out, "fills.parquet"), fills); err != nil {
		return "", err
	}
	if err := writeTable(filepath.Join(out, "orders.parquet"), orders); err != nil {
		return "", err
	}
	if err := writeTable(filepath.Join(out, "summary.parquet"), sums); err != nil {
		return "", err
	}
	return out, nil
}

func cents(x float64) string {
	if math.IsNaN(x) {
		return "-"
	}
	return fmt.Sprintf("%.3f", 100*x)
}

// WriteText prints the summaries side by side, one column per engine, per symbol.
func (r *Result) WriteText(w io.Writer) {
	sums := make([][]Summary, len(r.Engines))
	for i, e := range r.Engines {
		sums[i] = e.Summarize(r.Day)
	}
	if len(r.Engines) == 0 {
		return
	}
	for si, sym := range r.Engines[0].Symbols {
		fmt.Fprintf(w, "%s %s %s\n", r.Strategy, sym, r.Day)
		fmt.Fprintf(w, "    %-30s", "")
		for _, e := range r.Engines {
			fmt.Fprintf(w, " %14s", e.Cfg.Name)
		}
		fmt.Fprintln(w)
		row := func(label string, f func(s *Summary) string) {
			fmt.Fprintf(w, "    %-30s", label)
			for i := range r.Engines {
				fmt.Fprintf(w, " %14s", f(&sums[i][si]))
			}
			fmt.Fprintln(w)
		}
		d := func(x int64) string { return fmt.Sprint(x) }
		usd := func(x float64) string { return fmt.Sprintf("%.2f", x) }
		row("orders (taking)", func(s *Summary) string { return fmt.Sprintf("%d (%d)", s.Orders, s.Taking) })
		row("orders filled", func(s *Summary) string { return d(s.OrdersFilled) })
		row("shares bought / sold", func(s *Summary) string { return fmt.Sprintf("%d/%d", s.Bought, s.Sold) })
		row("passive shares (rule 3)", func(s *Summary) string { return fmt.Sprintf("%d (%d)", s.PassiveShares, s.Rule3Shares) })
		row("taken shares", func(s *Summary) string { return d(s.TakenShares) })
		row("filled after cancel sent", func(s *Summary) string { return d(s.FilledAfterCxl) })
		row("end / max |inventory|", func(s *Summary) string { return fmt.Sprintf("%d/%d", s.EndInventory, s.MaxAbsInventory) })
		row("markout 1 s, cents/share", func(s *Summary) string { return cents(s.Markout1s) })
		row("markout 60 s, cents/share", func(s *Summary) string { return cents(s.Markout60s) })
		row("trading $ (marked at close)", func(s *Summary) string { return usd(s.Trading) })
		row("rebates - take fees $", func(s *Summary) string { return usd(s.Rebates - s.TakeFees) })
		row("flatten cost $", func(s *Summary) string { return usd(s.FlattenCost) })
		row("net $", func(s *Summary) string { return usd(s.Net) })
	}
	for si, sym := range r.Engines[0].Symbols {
		var wins []string
		for i, e := range r.Engines {
			if sums[i][si].Net > 0 {
				wins = append(wins, e.Cfg.Name)
			}
		}
		switch {
		case len(wins) == 0:
			fmt.Fprintf(w, "    %s: loses in every variant\n", sym)
		case len(wins) == 1 && wins[0] == "optimistic":
			fmt.Fprintf(w, "    %s: wins only in the optimistic case (OUT-4)\n", sym)
		default:
			fmt.Fprintf(w, "    %s: net > 0 in: %s\n", sym, strings.Join(wins, ", "))
		}
	}
}

// Range returns the three engine configurations of OUT-4 from a base: pessimistic (rules 1 and 3 only, plus
// taking), point (the base rules) and optimistic (every rule and any touch of our price).
func Range(base Config) []Config {
	p, pt, o := base, base, base
	p.Name, pt.Name, o.Name = "pessimistic", "point", "optimistic"
	p.Sim.Rules = overlay.Rules{}
	o.Sim.Rules = overlay.Rules{Rule2: true, Rule4: true, Rule8: true, Touch: true}
	return []Config{p, pt, o}
}

// Run makes one engine per configuration with a fresh strategy each, drives them over the sources, and returns
// the result.
func Run(name, day string, f strategy.Factory, params strategy.Params, cfgs []Config, sources []Source) (*Result, error) {
	symbols := make([]string, len(sources))
	for i, s := range sources {
		symbols[i] = s.Symbol
	}
	r := &Result{Strategy: name, Day: day}
	for _, c := range cfgs {
		st, err := f(params)
		if err != nil {
			return nil, err
		}
		r.Engines = append(r.Engines, NewEngine(c, symbols, st))
	}
	if err := Drive(sources, r.Engines); err != nil {
		return nil, err
	}
	return r, nil
}
