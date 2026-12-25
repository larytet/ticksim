package dfs

import (
	"bytes"
	"errors"
	"io"
	"os"

	"github.com/parquet-go/parquet-go"
)

// TickRow is one row of a datafeedfs tick file (best bid and ask after each change, and trades). Prices are NaN
// when absent. It is read only to cross-check the rebuilt book (BOOK-6, TEST-B-5).
type TickRow struct {
	Timestamp  int64   `parquet:"timestamp,timestamp(nanosecond)"`
	Event      string  `parquet:"event,dict"`
	Bid        float64 `parquet:"bid"`
	BidSize    int32   `parquet:"bid_size"`
	Ask        float64 `parquet:"ask"`
	AskSize    int32   `parquet:"ask_size"`
	TradePrice float64 `parquet:"trade_price"`
	TradeSize  int32   `parquet:"trade_size"`
	Seq        uint64  `parquet:"seq"`
}

// ReadTicks reads a whole tick file.
func ReadTicks(path string) ([]TickRow, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	f, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		return nil, err
	}
	r := parquet.NewGenericReader[TickRow](f)
	defer r.Close()
	out := make([]TickRow, f.NumRows())
	n, err := r.Read(out)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return out[:n], nil
}
