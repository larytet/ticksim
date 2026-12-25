// Package event holds the normalized order-level event the core works on (requirements EVT-1, EVT-2).
// The core never sees feed-specific columns: adapters (package dfs) produce these.
package event

import "fmt"

// Kind is the type of a normalized event.
type Kind uint8

const (
	Invalid     Kind = iota
	Add              // a displayed order joins the back of its level
	Cancel           // the order is removed (ITCH D); Size is what remained before the delete
	Reduce           // part of the order is cancelled, it keeps its place (ITCH X)
	Replace          // OrderID is removed, NewOrderID added at the back with the new price and size (ITCH U)
	Exec             // execution at the order's price (ITCH E)
	ExecPrice        // execution at another price (ITCH C); Price is the execution price
	TradeHidden      // execution against a non-displayed order (ITCH P): never touches the displayed book
	Cross            // opening, closing or halt cross (ITCH Q): never touches the displayed book
	Halt             // not produced by the stream adapter in version 1
	Resume           // not produced by the stream adapter in version 1
	NumKinds
)

var kindNames = [NumKinds]string{"INVALID", "ADD", "CANCEL", "REDUCE", "REPLACE", "EXEC", "EXEC_PRICE", "TRADE_HIDDEN", "CROSS", "HALT", "RESUME"}

func (k Kind) String() string {
	if k < NumKinds {
		return kindNames[k]
	}
	return fmt.Sprintf("Kind(%d)", uint8(k))
}

// Side of an order: Bid +1, Ask -1, None 0.
const (
	Bid  int8 = 1
	Ask  int8 = -1
	None int8 = 0
)

// PriceScale: prices are integers in ten-thousandths of a dollar (EVT-3).
const PriceScale = 10000

// Event is one normalized message. Fixed size (48 bytes), held by value in slices: no per-event allocation.
type Event struct {
	Ts         int64  // exchange time, ns since the Unix epoch (UTC)
	Seq        uint64 // feed sequence number; increasing per file, with gaps (other symbols' messages)
	OrderID    uint64 // exchange order reference; the old one for Replace; 0 when not applicable
	NewOrderID uint64 // Replace only
	Price      int64  // ten-thousandths of a dollar
	Size       int32
	Flags      uint32
	Kind       Kind
	Side       int8
}

// Before orders events by their arrival key (ts, seq).
func Before(a, b *Event) bool {
	if a.Ts != b.Ts {
		return a.Ts < b.Ts
	}
	return a.Seq < b.Seq
}

// FormatPrice renders an integer price as dollars with four decimals.
func FormatPrice(p int64) string {
	sign := ""
	if p < 0 {
		sign, p = "-", -p
	}
	return fmt.Sprintf("%s%d.%04d", sign, p/PriceScale, p%PriceScale)
}
