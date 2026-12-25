package empirical

import (
	"cmp"
	"math"
	"runtime"
	"slices"
	"sort"
	"sync"
	"time"
)

// Unit is one observation for a survival curve: the time from arrival (or from late entry) to the first fill, or to
// the end of the order without a fill (censored).
type Unit struct {
	Dur    int64
	Filled bool
}

// KMPoint is the fill probability by one horizon (EMP-8).
type KMPoint struct {
	Horizon int64
	N       int     // units in the curve
	AtRisk  int     // units still resting, unfilled, at the horizon
	Fills   int     // fills observed by the horizon
	Prob    float64 // Kaplan-Meier fill probability 1 - S(h)
	Lo, Hi  float64 // 95% interval (Greenwood)
	Naive   float64 // fills by the horizon / N: biased low by cancels, given for comparison only
}

// KaplanMeier estimates the probability of a fill by each horizon, cancels and the end of the data being censored.
// Ties: fills at a time come before censorings at that time.
func KaplanMeier(units []Unit, horizons []int64) []KMPoint {
	us := append([]Unit(nil), units...)
	slices.SortFunc(us, unitCmp)
	return kaplanMeierSorted(us, horizons)
}

// unitCmp orders units by duration, fills before censorings at the same time.
func unitCmp(a, b Unit) int {
	if a.Dur != b.Dur {
		return cmp.Compare(a.Dur, b.Dur)
	}
	switch {
	case a.Filled == b.Filled:
		return 0
	case a.Filled:
		return -1
	}
	return 1
}

// sortedOrder returns the indexes of units in unitCmp order: grouping units in this order keeps every group sorted,
// so the curves of all groupings need one sort in all.
func sortedOrder(units []Unit) []int32 {
	idx := make([]int32, len(units))
	for i := range idx {
		idx[i] = int32(i)
	}
	slices.SortFunc(idx, func(a, b int32) int { return unitCmp(units[a], units[b]) })
	return idx
}

// kaplanMeierSorted is KaplanMeier on units already in unitCmp order.
func kaplanMeierSorted(us []Unit, horizons []int64) []KMPoint {
	out := make([]KMPoint, len(horizons))
	n := len(us)
	s, gw := 1.0, 0.0
	atRisk, fills, i := n, 0, 0
	for hi, h := range horizons {
		for i < n && us[i].Dur <= h {
			t := us[i].Dur
			d, c := 0, 0
			for i < n && us[i].Dur == t {
				if us[i].Filled {
					d++
				} else {
					c++
				}
				i++
			}
			if d > 0 {
				s *= 1 - float64(d)/float64(atRisk)
				if atRisk > d {
					gw += float64(d) / (float64(atRisk) * float64(atRisk-d))
				}
				fills += d
			}
			atRisk -= d + c
		}
		se := s * math.Sqrt(gw)
		p := KMPoint{Horizon: h, N: n, AtRisk: atRisk, Fills: fills, Prob: 1 - s,
			Lo: math.Max(0, 1-s-1.96*se), Hi: math.Min(1, 1-s+1.96*se)}
		if n > 0 {
			p.Naive = float64(fills) / float64(n)
		}
		out[hi] = p
	}
	return out
}

// LateEntry turns units into the units of a curve that starts at L (EMP-10): an order joins the risk set at L if it
// was still resting, unfilled, at L; its clock then starts at L. It also returns how many were filled before L.
func LateEntry(units []Unit, l int64) (out []Unit, filledBefore int) {
	if l <= 0 {
		return units, 0
	}
	for _, u := range units {
		switch {
		case u.Dur >= l:
			out = append(out, Unit{u.Dur - l, u.Filled})
		case u.Filled:
			filledBefore++
		}
	}
	return out, filledBefore
}

func horizonsNs(hs []time.Duration) []int64 {
	out := make([]int64, len(hs))
	for i, h := range hs {
		out[i] = int64(h)
	}
	return out
}

func chainUnit(c *Chain) Unit {
	if c.FirstFill >= 0 {
		return Unit{c.FirstFill - c.Ts, true}
	}
	return Unit{c.End - c.Ts, false}
}

func linkUnit(l *Link) Unit {
	if l.FirstFill >= 0 {
		return Unit{l.FirstFill - l.Ts, true}
	}
	return Unit{l.End - l.Ts, false}
}

// Groupings are the feature sets fill curves and markouts are given by (EMP-9).
var Groupings = [][]Feature{
	{FPosition},
	{FPosition, FRank},
	{FPosition, FSpread},
	{FPosition, FTOD},
	{FPosition, FImbalance},
	{FPosition, FVolatility},
	{FPosition, FSize},
	{FPosition, FMid},
	{FPosition, FSide},
}

// CurveRow is one point of one fill curve.
type CurveRow struct {
	Grouping            string  `parquet:"grouping,dict"`
	Key                 string  `parquet:"key,dict"`
	Unit                string  `parquet:"unit,dict"` // chain or link
	MinRestNs           int64   `parquet:"min_rest_ns"`
	HorizonNs           int64   `parquet:"horizon_ns"`
	N                   int64   `parquet:"n"`
	AtRisk              int64   `parquet:"at_risk"`
	Fills               int64   `parquet:"fills"`
	FillProb            float64 `parquet:"fill_prob"`
	Lo                  float64 `parquet:"lo"`
	Hi                  float64 `parquet:"hi"`
	Naive               float64 `parquet:"naive"`
	FilledBeforeMinRest int64   `parquet:"filled_before_min_rest"`
}

func groupingName(fs []Feature) string {
	s := ""
	for i, f := range fs {
		if i > 0 {
			s += "+"
		}
		s += string(f)
	}
	return s
}

// Curves computes the fill curves of every grouping, per chain and per link, for each minimum rest time. Groupings
// run in parallel (PERF-5); rows come out in a fixed order (C-3).
func (tr *Tracker) Curves(minRests []int64) []CurveRow {
	hs := horizonsNs(FillHorizons)
	type job struct {
		g    []Feature
		unit string
		l    int64
	}
	var jobs []job
	for _, g := range Groupings {
		for _, u := range []string{"chain", "link"} {
			for _, l := range minRests {
				jobs = append(jobs, job{g, u, l})
			}
		}
	}
	chainU := make([]Unit, len(tr.Chains))
	for i := range tr.Chains {
		chainU[i] = chainUnit(&tr.Chains[i])
	}
	linkU := make([]Unit, len(tr.Linkz))
	for i := range tr.Linkz {
		linkU[i] = linkUnit(&tr.Linkz[i])
	}
	var chainOrder, linkOrder []int32
	var sw sync.WaitGroup
	sw.Add(2)
	go func() { defer sw.Done(); chainOrder = sortedOrder(chainU) }()
	go func() { defer sw.Done(); linkOrder = sortedOrder(linkU) }()
	sw.Wait()
	results := make([][]CurveRow, len(jobs))
	sem := make(chan struct{}, runtime.GOMAXPROCS(0))
	var wg sync.WaitGroup
	for ji, j := range jobs {
		wg.Add(1)
		go func(ji int, j job) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			groups := map[uint64][]Unit{}
			if j.unit == "chain" {
				for _, i := range chainOrder {
					c := &tr.Chains[i]
					k := c.State.GroupCode(j.g, c.Side)
					groups[k] = append(groups[k], chainU[i])
				}
			} else {
				for _, i := range linkOrder {
					l := &tr.Linkz[i]
					k := l.State.GroupCode(j.g, l.Side)
					groups[k] = append(groups[k], linkU[i])
				}
			}
			codes := make([]uint64, 0, len(groups))
			for k := range groups {
				codes = append(codes, k)
			}
			keys := make([]string, len(codes))
			for i, c := range codes {
				keys[i] = KeyOf(j.g, c)
			}
			order := make([]int, len(codes))
			for i := range order {
				order[i] = i
			}
			sort.Slice(order, func(a, b int) bool { return keys[order[a]] < keys[order[b]] })
			var rows []CurveRow
			for _, oi := range order {
				k := keys[oi]
				us, before := LateEntry(groups[codes[oi]], j.l)
				for _, p := range kaplanMeierSorted(us, hs) {
					rows = append(rows, CurveRow{Grouping: groupingName(j.g), Key: k, Unit: j.unit, MinRestNs: j.l,
						HorizonNs: p.Horizon, N: int64(p.N), AtRisk: int64(p.AtRisk), Fills: int64(p.Fills),
						FillProb: p.Prob, Lo: p.Lo, Hi: p.Hi, Naive: p.Naive, FilledBeforeMinRest: int64(before)})
				}
			}
			results[ji] = rows
		}(ji, j)
	}
	wg.Wait()
	var out []CurveRow
	for _, r := range results {
		out = append(out, r...)
	}
	return out
}

// MarkoutRow is the mean markout of one kind of fill (EMP-4, EMP-14).
type MarkoutRow struct {
	Grouping  string  `parquet:"grouping,dict"` // position or rest
	Key       string  `parquet:"key,dict"`
	Kind      string  `parquet:"kind,dict"` // taken: fills the real orders got; escaped: fills a cancel landing DelayNs later would not have escaped
	DelayNs   int64   `parquet:"delay_ns"`
	HorizonNs int64   `parquet:"horizon_ns"` // -1: the close
	N         int64   `parquet:"n"`
	Mean      float64 `parquet:"mean"` // dollars per share, positive is good for the passive order
	Rebate    float64 `parquet:"rebate"`
	Income    float64 `parquet:"income"` // mean + rebate (EMP-5)
}

// EscapeRow is the share of cancels that a cancel landing DelayNs later would not have escaped (EMP-14).
type EscapeRow struct {
	Key       string  `parquet:"key,dict"`  // position at the link's arrival
	Kind      string  `parquet:"kind,dict"` // cancel or replace
	DelayNs   int64   `parquet:"delay_ns"`
	Cancels   int64   `parquet:"cancels"`
	WouldFill int64   `parquet:"would_fill"`
	Share     float64 `parquet:"share"`
}

var restBuckets = []struct {
	max   time.Duration
	label string
}{{10 * time.Microsecond, "<10us"}, {100 * time.Microsecond, "<100us"}, {time.Millisecond, "<1ms"}, {10 * time.Millisecond, "<10ms"},
	{100 * time.Millisecond, "<100ms"}, {time.Second, "<1s"}, {time.Duration(math.MaxInt64), ">=1s"}}

func restLabel(d int64) string {
	for _, b := range restBuckets {
		if d < int64(b.max) {
			return b.label
		}
	}
	return ">=1s"
}

type meanAcc struct {
	n   [NumMarkouts]int64
	sum [NumMarkouts]float64
}

func (a *meanAcc) add(m *[NumMarkouts]float64) {
	for i, v := range m {
		if !math.IsNaN(v) {
			a.n[i]++
			a.sum[i] += v
		}
	}
}

func markoutRows(grouping, key, kind string, delay int64, a *meanAcc, rebate float64) []MarkoutRow {
	var rows []MarkoutRow
	for i, h := range MarkoutHorizons {
		r := MarkoutRow{Grouping: grouping, Key: key, Kind: kind, DelayNs: delay, HorizonNs: int64(h), N: a.n[i], Mean: math.NaN(), Rebate: rebate, Income: math.NaN()}
		if a.n[i] > 0 {
			r.Mean = a.sum[i] / float64(a.n[i])
			r.Income = r.Mean + rebate
		}
		rows = append(rows, r)
	}
	return rows
}

// Markouts returns the markouts of taken fills by position and by rest time before the fill, and of escaped fills by
// position and cancel delay; and the escape shares (EMP-4, EMP-5, EMP-10, EMP-14).
func (tr *Tracker) Markouts(rebate float64) ([]MarkoutRow, []EscapeRow) {
	var rows []MarkoutRow
	var taken [NumPos]meanAcc
	rest := map[string]*meanAcc{}
	for i := range tr.Chains {
		c := &tr.Chains[i]
		if c.FirstFill < 0 {
			continue
		}
		taken[c.State.Pos].add(&c.Markout)
		k := restLabel(c.FirstFill - c.Ts)
		if rest[k] == nil {
			rest[k] = &meanAcc{}
		}
		rest[k].add(&c.Markout)
	}
	for p := uint8(0); p < NumPos; p++ {
		rows = append(rows, markoutRows("position", posLabels[p], "taken", 0, &taken[p], rebate)...)
	}
	for _, b := range restBuckets {
		if a := rest[b.label]; a != nil {
			rows = append(rows, markoutRows("rest", b.label, "taken", 0, a, rebate)...)
		}
	}
	var esc []EscapeRow
	for di, d := range CancelDelays {
		var acc [NumPos]meanAcc
		var cancels, would [NumPos][2]int64
		for i := range tr.Escapes {
			e := &tr.Escapes[i]
			k := 0
			if e.Replace {
				k = 1
			}
			cancels[e.Pos][k]++
			if e.Delay >= 0 && e.Delay <= int64(d) {
				would[e.Pos][k]++
				acc[e.Pos].add(&e.Markout)
			}
		}
		for p := uint8(0); p < NumPos; p++ {
			rows = append(rows, markoutRows("position", posLabels[p], "escaped", int64(d), &acc[p], rebate)...)
			for k, kind := range []string{"cancel", "replace"} {
				r := EscapeRow{Key: posLabels[p], Kind: kind, DelayNs: int64(d), Cancels: cancels[p][k], WouldFill: would[p][k]}
				if r.Cancels > 0 {
					r.Share = float64(r.WouldFill) / float64(r.Cancels)
				}
				esc = append(esc, r)
			}
		}
		_ = di
	}
	return rows, esc
}

// ReactionRow summarizes what followed new inside orders within one window (EMP-6, EMP-11).
type ReactionRow struct {
	WindowNs       int64   `parquet:"window_ns"`
	N              int64   `parquet:"n"`
	MeanJoined     float64 `parquet:"mean_joined_shares"`
	StepAheadShare float64 `parquet:"step_ahead_share"`
	OppChangeShare float64 `parquet:"opposite_change_share"`
}

// ReactionSummary aggregates the reactions.
func (tr *Tracker) ReactionSummary() []ReactionRow {
	var rows []ReactionRow
	n := int64(len(tr.Reactions))
	for wi, w := range ReactWindows {
		r := ReactionRow{WindowNs: int64(w), N: n}
		if n > 0 {
			var joined, step, opp int64
			for i := range tr.Reactions {
				x := &tr.Reactions[i]
				joined += x.Joined[wi]
				if x.StepAhead >= 0 && x.StepAhead <= int64(w) {
					step++
				}
				if x.OppChange >= 0 && x.OppChange <= int64(w) {
					opp++
				}
			}
			r.MeanJoined = float64(joined) / float64(n)
			r.StepAheadShare = float64(step) / float64(n)
			r.OppChangeShare = float64(opp) / float64(n)
		}
		rows = append(rows, r)
	}
	return rows
}

// MatchLevels are the matching keys from finest to coarsest (EMP-13).
var MatchLevels = [][]Feature{
	{FPosition, FRank, FSpread, FTOD, FSize, FImbalance, FVolatility},
	{FPosition, FRank, FSpread, FTOD, FSize, FImbalance},
	{FPosition, FRank, FSpread, FTOD, FSize},
	{FPosition, FRank},
	{FPosition},
}

// MinAtRisk is the number of orders still at risk at a horizon a matched bucket needs (EMP-13).
const MinAtRisk = 100

// MatchRow compares, for one matched bucket and horizon, the fill probability of the training half (the
// prediction) with that of the test half (the outcome), both Kaplan-Meier on the same bucket (EMP-15).
type MatchRow struct {
	Level     int32   `parquet:"level"` // index in MatchLevels: 0 is the finest
	Key       string  `parquet:"key,dict"`
	Position  string  `parquet:"position,dict"`
	HorizonNs int64   `parquet:"horizon_ns"`
	NTrain    int64   `parquet:"n_train"`
	NTest     int64   `parquet:"n_test"`
	Predicted float64 `parquet:"predicted"`
	Observed  float64 `parquet:"observed"`
	SE        float64 `parquet:"se"` // of the difference: both halves' Greenwood errors combined
	Within    bool    `parquet:"within"`
}

// MatchGate is the share of test orders, over cells, whose bucket's prediction must lie within the combined 95%
// interval for the matching to pass (EMP-15). With stable matching about 95% would, by chance alone.
const MatchGate = 0.90

// half splits chains by a seeded hash of their id (stable across runs and machines).
func half(id uint64) int {
	x := id + 0x9E3779B97F4A7C15
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
	x = (x ^ (x >> 27)) * 0x94D049BB133111EB
	return int((x ^ (x >> 31)) & 1)
}

// matchRef is the horizon at which a bucket must hold MinAtRisk orders to be used.
const matchRef = time.Second

func kmSE(p KMPoint) float64 { return (p.Hi - p.Lo) / (2 * 1.96) }

// Predictor holds the fill curves of a training set by every matching level (EMP-13).
type Predictor struct {
	train  []map[uint64][]KMPoint
	ntrain []map[uint64]int
	ref    int
}

// NewPredictor estimates the curves of the n training units: unit(i) gives the unit, its state and side, and
// whether it is in the training set. The levels are estimated in parallel.
func NewPredictor(n int, unit func(i int) (Unit, *State, int8, bool)) *Predictor {
	hs := horizonsNs(FillHorizons)
	p := &Predictor{train: make([]map[uint64][]KMPoint, len(MatchLevels)), ntrain: make([]map[uint64]int, len(MatchLevels))}
	for i, h := range FillHorizons {
		if h == matchRef {
			p.ref = i
		}
	}
	var wg sync.WaitGroup
	for li := range MatchLevels {
		wg.Add(1)
		go func(li int) {
			defer wg.Done()
			groups := map[uint64][]Unit{}
			for i := 0; i < n; i++ {
				u, st, side, ok := unit(i)
				if ok {
					k := st.GroupCode(MatchLevels[li], side)
					groups[k] = append(groups[k], u)
				}
			}
			m, c := map[uint64][]KMPoint{}, map[uint64]int{}
			for k, us := range groups {
				m[k], c[k] = KaplanMeier(us, hs), len(us)
			}
			p.train[li], p.ntrain[li] = m, c
		}(li)
	}
	wg.Wait()
	return p
}

// Cell is a matched bucket: a matching level, the bucket's code at that level and the position of the orders.
type Cell struct {
	Level int
	Code  uint64
	Pos   uint8
}

// Match returns the finest bucket whose training set holds at least MinAtRisk orders at risk at 1 s, falling back to
// the coarsest level (position only) when none does; ok is false when even that bucket has no training order.
func (p *Predictor) Match(st *State, side int8) (Cell, bool) {
	last := len(MatchLevels) - 1
	for li := range MatchLevels {
		k := st.GroupCode(MatchLevels[li], side)
		if pts, ok := p.train[li][k]; ok && (pts[p.ref].AtRisk >= MinAtRisk || li == last) {
			return Cell{li, k, st.Pos}, true
		}
	}
	return Cell{}, false
}

// Compare compares, per matched bucket and horizon, the training curve (the prediction) with the Kaplan-Meier
// curve of the test units in that bucket (the outcome).
func (p *Predictor) Compare(test map[Cell][]Unit) []MatchRow {
	hs := horizonsNs(FillHorizons)
	cells := make([]Cell, 0, len(test))
	for c := range test {
		cells = append(cells, c)
	}
	sort.Slice(cells, func(i, j int) bool {
		if cells[i].Level != cells[j].Level {
			return cells[i].Level < cells[j].Level
		}
		return KeyOf(MatchLevels[cells[i].Level], cells[i].Code) < KeyOf(MatchLevels[cells[j].Level], cells[j].Code)
	})
	var rows []MatchRow
	for _, c := range cells {
		us := test[c]
		obs := KaplanMeier(us, hs)
		pred := p.train[c.Level][c.Code]
		for hi, h := range hs {
			se := math.Sqrt(kmSE(pred[hi])*kmSE(pred[hi]) + kmSE(obs[hi])*kmSE(obs[hi]))
			d := math.Abs(pred[hi].Prob - obs[hi].Prob)
			rows = append(rows, MatchRow{Level: int32(c.Level), Key: KeyOf(MatchLevels[c.Level], c.Code), Position: posLabels[c.Pos], HorizonNs: h,
				NTrain: int64(p.ntrain[c.Level][c.Code]), NTest: int64(len(us)), Predicted: pred[hi].Prob, Observed: obs[hi].Prob,
				SE: se, Within: d <= 1.96*se+1e-12})
		}
	}
	return rows
}

// Half is the seeded split of chains by the id of their first order (EMP-15): 0 trains, 1 tests.
func Half(id uint64) int { return half(id) }

// LinkUnit is the survival unit of one link: to its first fill, or censored at its end.
func LinkUnit(l *Link) Unit { return linkUnit(l) }

// MatchCheck runs the out-of-sample matching check on chains (EMP-15). Each test order is matched to the finest
// bucket whose training half holds at least MinAtRisk orders at risk at 1 s; per matched bucket, the training
// curve is compared with the test curve of the same bucket.
func (tr *Tracker) MatchCheck() []MatchRow {
	p := NewPredictor(len(tr.Chains), func(i int) (Unit, *State, int8, bool) {
		c := &tr.Chains[i]
		return chainUnit(c), &c.State, c.Side, half(c.ID) == 0
	})
	test := map[Cell][]Unit{}
	for i := range tr.Chains {
		c := &tr.Chains[i]
		if half(c.ID) != 1 {
			continue
		}
		if cell, ok := p.Match(&c.State, c.Side); ok {
			test[cell] = append(test[cell], chainUnit(c))
		}
	}
	return p.Compare(test)
}

// MatchSummary returns, per horizon, the share of test orders whose bucket passed, and whether the gate passes at
// every horizon.
func MatchSummary(rows []MatchRow) (share map[int64]float64, pass bool) {
	n, in := map[int64]int64{}, map[int64]int64{}
	for _, r := range rows {
		n[r.HorizonNs] += r.NTest
		if r.Within {
			in[r.HorizonNs] += r.NTest
		}
	}
	share = map[int64]float64{}
	pass = len(n) > 0
	for h, t := range n {
		share[h] = float64(in[h]) / float64(t)
		if share[h] < MatchGate {
			pass = false
		}
	}
	return share, pass
}
