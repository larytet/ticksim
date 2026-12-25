// Package empirical follows every real displayed order of a day and records what it experienced: its state at
// arrival, its fate, the fills its cancel escaped, and the markouts of its fills (requirements EMP-*). The per-order
// tables are the building blocks: fill curves of any window of days are estimated from them (EMP-17).
package empirical

import (
	"time"

	"github.com/larytet/ticksim/event"
)

// Position of an order at arrival relative to its own side's best price (EMP-9).
const (
	PosInsideNew  uint8 = iota // a new price better than its side's best (or its side was empty): alone inside the spread
	PosTouchAlone              // at its side's best, alone there (a replace that kept the touch)
	PosTouchJoin               // joins the queue at its side's best
	PosBehind1                 // one tick behind its side's best
	PosBehind2to5
	PosBehind6
	NumPos
)

var posLabels = [NumPos]string{"inside_new", "touch_alone", "touch_join", "behind_1", "behind_2_5", "behind_6+"}

// PosLabel names a position.
func PosLabel(p uint8) string { return posLabels[p] }

// Time of day buckets, New York time (EMP-9).
const (
	TODPre uint8 = iota
	TODOpen15
	TODDay
	TODClose15
	TODPost
)

var todLabels = []string{"pre", "open15", "day", "close15", "post"}

// Imbalance of the touch at arrival, from the order's own side.
const (
	ImbOwnHeavy uint8 = iota
	ImbBalanced
	ImbOwnLight
	ImbNone // a side is empty
)

var imbLabels = []string{"own_heavy", "balanced", "own_light", "none"}

// State is what was public about an order when it arrived (EMP-9).
type State struct {
	Pos         uint8
	AtMid       bool
	Rank        int32 // orders ahead in the queue
	Ahead       int64 // shares ahead in the queue
	SpreadTicks int32 // -1 when a side is empty
	Size        int32
	TOD         uint8
	Imb         uint8
	Vol         int32 // midpoint changes in the last second
}

// tick is the minimum price increment: $0.01 from $1, $0.0001 below.
func tick(price int64) int64 {
	if price >= event.PriceScale {
		return 100
	}
	return 1
}

// betterThan reports whether price a is better than b for a side (higher for bids, lower for asks).
func betterThan(side int8, a, b int64) bool {
	if side == event.Bid {
		return a > b
	}
	return a < b
}

// touch is the book's touch just before an event.
type touch struct {
	bid, ask       int64
	bidSz, askSz   int64
	hasBid, hasAsk bool
}

func (t *touch) own(side int8) (int64, int64, bool) {
	if side == event.Bid {
		return t.bid, t.bidSz, t.hasBid
	}
	return t.ask, t.askSz, t.hasAsk
}

func (t *touch) other(side int8) (int64, int64, bool) {
	if side == event.Bid {
		return t.ask, t.askSz, t.hasAsk
	}
	return t.bid, t.bidSz, t.hasBid
}

// arrival computes the state of an order at price/size on side, from the touch before the event and its place in
// the queue after it (rank and shares ahead of it once it is in the book).
func arrival(t *touch, side int8, price int64, size int32, rank int32, ahead int64, tod uint8, vol int32) State {
	s := State{Rank: rank, Ahead: ahead, Size: size, TOD: tod, Vol: vol, SpreadTicks: -1, Imb: ImbNone}
	ob, osz, ok := t.own(side)
	switch {
	case !ok || betterThan(side, price, ob):
		s.Pos = PosInsideNew
	case price == ob && rank == 0:
		s.Pos = PosTouchAlone
	case price == ob:
		s.Pos = PosTouchJoin
	default:
		d := ob - price
		if d < 0 {
			d = -d
		}
		switch n := d / tick(price); {
		case n <= 1:
			s.Pos = PosBehind1
		case n <= 5:
			s.Pos = PosBehind2to5
		default:
			s.Pos = PosBehind6
		}
	}
	if t.hasBid && t.hasAsk {
		s.SpreadTicks = int32((t.ask - t.bid) / tick(t.bid))
		s.AtMid = 2*price == t.bid+t.ask
		_, xsz, _ := t.other(side)
		if osz+xsz > 0 {
			imb := float64(osz-xsz) / float64(osz+xsz)
			switch {
			case imb > 1.0/3:
				s.Imb = ImbOwnHeavy
			case imb < -1.0/3:
				s.Imb = ImbOwnLight
			default:
				s.Imb = ImbBalanced
			}
		}
	}
	return s
}

// todOf buckets a timestamp by New York time of day.
func todOf(ts int64, open, close int64) uint8 {
	switch {
	case ts < open:
		return TODPre
	case ts < open+int64(15*time.Minute):
		return TODOpen15
	case ts < close-int64(15*time.Minute):
		return TODDay
	case ts < close:
		return TODClose15
	}
	return TODPost
}

var newYork = func() *time.Location {
	l, err := time.LoadLocation("America/New_York")
	if err != nil {
		panic(err)
	}
	return l
}()

// regularHours returns 09:30 and 16:00 New York time on the day of ts.
func regularHours(ts int64) (open, close int64) {
	t := time.Unix(0, ts).In(newYork)
	y, m, d := t.Date()
	return time.Date(y, m, d, 9, 30, 0, 0, newYork).UnixNano(), time.Date(y, m, d, 16, 0, 0, 0, newYork).UnixNano()
}

// Feature labels for grouping and matching.

func rankLabel(r int32) string {
	switch {
	case r <= 0:
		return "0"
	case r == 1:
		return "1"
	case r <= 3:
		return "2-3"
	case r <= 9:
		return "4-9"
	case r <= 29:
		return "10-29"
	}
	return "30+"
}

func spreadLabel(s int32) string {
	switch {
	case s < 0:
		return "none"
	case s <= 1:
		return "1"
	case s == 2:
		return "2"
	case s <= 5:
		return "3-5"
	}
	return "6+"
}

func sizeLabel(s int32) string {
	switch {
	case s <= 100:
		return "<=100"
	case s <= 500:
		return "<=500"
	case s <= 2000:
		return "<=2000"
	}
	return ">2000"
}

func volLabel(v int32) string {
	switch {
	case v <= 2:
		return "0-2"
	case v <= 10:
		return "3-10"
	}
	return "11+"
}

func midLabel(m bool) string {
	if m {
		return "at_mid"
	}
	return "not_mid"
}

// Feature names a dimension of the state.
type Feature string

const (
	FPosition   Feature = "position"
	FRank       Feature = "rank"
	FSpread     Feature = "spread"
	FTOD        Feature = "tod"
	FSize       Feature = "size"
	FImbalance  Feature = "imbalance"
	FVolatility Feature = "volatility"
	FMid        Feature = "mid"
	FSide       Feature = "side"
)

// labelsOf lists the bucket labels of each feature, in code order.
var labelsOf = map[Feature][]string{
	FPosition:   posLabels[:],
	FRank:       {"0", "1", "2-3", "4-9", "10-29", "30+"},
	FSpread:     {"none", "1", "2", "3-5", "6+"},
	FTOD:        todLabels,
	FSize:       {"<=100", "<=500", "<=2000", ">2000"},
	FImbalance:  imbLabels,
	FVolatility: {"0-2", "3-10", "11+"},
	FMid:        {"not_mid", "at_mid"},
	FSide:       {"bid", "ask"},
}

func indexOf(labels []string, l string) uint8 {
	for i, x := range labels {
		if x == l {
			return uint8(i)
		}
	}
	panic("unknown label " + l)
}

// Code returns the bucket of one feature as a small integer (the index of its label).
func (s *State) Code(f Feature, side int8) uint8 {
	switch f {
	case FPosition:
		return s.Pos
	case FTOD:
		return s.TOD
	case FImbalance:
		return s.Imb
	case FMid:
		if s.AtMid {
			return 1
		}
		return 0
	case FSide:
		if side == event.Bid {
			return 0
		}
		return 1
	}
	return indexOf(labelsOf[f], s.Label(f, side))
}

// GroupCode packs the codes of several features into one integer, 4 bits each: grouping by it costs no strings.
func (s *State) GroupCode(fs []Feature, side int8) uint64 {
	var c uint64
	for _, f := range fs {
		c = c<<4 | uint64(s.Code(f, side))
	}
	return c
}

// KeyOf turns a group code back into its key, as State.Key would give it.
func KeyOf(fs []Feature, code uint64) string {
	k := ""
	for i := range fs {
		f := fs[len(fs)-1-i]
		l := labelsOf[f][code&15]
		code >>= 4
		if k == "" {
			k = string(f) + "=" + l
		} else {
			k = string(f) + "=" + l + "," + k
		}
	}
	return k
}

// Label returns the bucket label of one feature of a state on a side.
func (s *State) Label(f Feature, side int8) string {
	switch f {
	case FPosition:
		return posLabels[s.Pos]
	case FRank:
		return rankLabel(s.Rank)
	case FSpread:
		return spreadLabel(s.SpreadTicks)
	case FTOD:
		return todLabels[s.TOD]
	case FSize:
		return sizeLabel(s.Size)
	case FImbalance:
		return imbLabels[s.Imb]
	case FVolatility:
		return volLabel(s.Vol)
	case FMid:
		return midLabel(s.AtMid)
	case FSide:
		if side == event.Bid {
			return "bid"
		}
		return "ask"
	}
	return "?"
}

// Key joins the labels of several features: "position=touch_join,rank=2-3".
func (s *State) Key(fs []Feature, side int8) string {
	k := ""
	for i, f := range fs {
		if i > 0 {
			k += ","
		}
		k += string(f) + "=" + s.Label(f, side)
	}
	return k
}
