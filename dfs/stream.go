package dfs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"sync"

	"github.com/parquet-go/parquet-go"

	"github.com/larytet/ticksim/event"
)

// StreamRow is one row of a datafeedfs stream file, in its schema (datafeedfs src/schema.go, OrderEvent).
type StreamRow struct {
	Timestamp int64   `parquet:"timestamp,timestamp(nanosecond)"`
	Event     string  `parquet:"event,dict"`
	Seq       uint64  `parquet:"seq"`
	Ref       uint64  `parquet:"ref"`
	NewRef    uint64  `parquet:"new_ref"`
	Side      string  `parquet:"side,dict"`
	Price     float64 `parquet:"price"`
	Shares    int32   `parquet:"shares"`
}

// AdapterError is a row that cannot be converted. The day cannot be used.
type AdapterError struct {
	Row int64
	Msg string
}

func (e *AdapterError) Error() string { return fmt.Sprintf("stream row %d: %s", e.Row, e.Msg) }

var kindOf = [256]event.Kind{
	'A': event.Add, 'E': event.Exec, 'C': event.ExecPrice, 'X': event.Reduce,
	'D': event.Cancel, 'U': event.Replace, 'P': event.TradeHidden, 'Q': event.Cross,
}

// priceTolerance: a price off the ten-thousandth grid by more than this (in dollars) is an error (EVT-3).
const priceTolerance = 1e-6

// Convert turns one stream row into a normalized event (EVT-2, EVT-3, EVT-4). row is the index, for errors.
func Convert(r *StreamRow, row int64) (event.Event, error) {
	ev := event.Event{Ts: r.Timestamp, Seq: r.Seq, OrderID: r.Ref, Size: r.Shares}
	if len(r.Event) != 1 || kindOf[r.Event[0]] == event.Invalid {
		return ev, &AdapterError{row, fmt.Sprintf("unknown event %q", r.Event)}
	}
	ev.Kind = kindOf[r.Event[0]]
	switch r.Side {
	case "B":
		ev.Side = event.Bid
	case "S":
		ev.Side = event.Ask
	case "":
		ev.Side = event.None
	default:
		return ev, &AdapterError{row, fmt.Sprintf("unknown side %q", r.Side)}
	}
	if ev.Kind == event.Replace {
		ev.NewOrderID = r.NewRef
	}
	if ev.Kind == event.TradeHidden {
		// Nasdaq sends a constant buy/sell indicator on non-displayed trades (always B on every day checked): it says
		// nothing about the passive side, which is inferred from the price against the book where possible (EVT-7)
		ev.Side = event.None
	}
	if math.IsNaN(r.Price) {
		// only events that act on an order already in the book can do without a price
		switch {
		case ev.Kind == event.Exec, ev.Kind == event.Reduce, ev.Kind == event.Cancel:
		case ev.Kind == event.Cross && ev.Size == 0: // a cross that matched nothing has no price
		default:
			return ev, &AdapterError{row, fmt.Sprintf("%s without a price", ev.Kind)}
		}
	} else {
		p := math.Round(r.Price * event.PriceScale)
		if math.Abs(r.Price-p/event.PriceScale) > priceTolerance {
			return ev, &AdapterError{row, fmt.Sprintf("price %v is not a whole ten-thousandth", r.Price)}
		}
		ev.Price = int64(p)
	}
	if ev.Size < 0 {
		return ev, &AdapterError{row, fmt.Sprintf("negative shares %d", ev.Size)}
	}
	return ev, nil
}

// ReadStream reads a whole stream parquet file into normalized events. The file is read into memory in one
// sequential read first: through the FUSE mount (direct_io) that is much faster than many small random reads.
func ReadStream(path string) ([]event.Event, error) {
	return ReadStreamEach(path, nil)
}

// ReadStreamEach is ReadStream with DecodeStreamEach's per-row-group callback.
func ReadStreamEach(path string, each func(part []event.Event) error) ([]event.Event, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	evs, err := DecodeStreamEach(bytes.NewReader(b), int64(len(b)), each)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return evs, nil
}

// DecodeWorkers is the number of goroutines that decode row groups at once; 0 means GOMAXPROCS (PERF-5).
var DecodeWorkers = 0

// DecodeStream decodes stream parquet data into normalized events, checking that (ts, seq) never decreases (EVT-5).
// Row groups are decoded in parallel, each into its own part of the result, so the output does not depend on the
// number of workers (C-3).
func DecodeStream(r io.ReaderAt, size int64) ([]event.Event, error) {
	return DecodeStreamEach(r, size, nil)
}

// DecodeStreamEach is DecodeStream that also hands each row group's events to each, in file order, as soon as that
// group and all before it are decoded: a consumer such as the book rebuild then runs while later groups are still
// being decoded (PERF-5). each runs on the calling goroutine; an error from it stops the decode.
func DecodeStreamEach(r io.ReaderAt, size int64, each func(part []event.Event) error) ([]event.Event, error) {
	f, err := parquet.OpenFile(r, size)
	if err != nil {
		return nil, err
	}
	groups := f.RowGroups()
	offsets := make([]int64, len(groups)+1)
	for i, g := range groups {
		offsets[i+1] = offsets[i] + g.NumRows()
	}
	out := make([]event.Event, offsets[len(groups)])
	workers := DecodeWorkers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	errs := make([]error, len(groups))
	done := make([]chan struct{}, len(groups))
	for i := range done {
		done[i] = make(chan struct{})
	}
	stop := make(chan struct{})
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	// one launcher takes the worker slots in file order, so the group the consumer needs next is decoded first
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range groups {
			select {
			case sem <- struct{}{}:
			case <-stop:
				for ; i < len(groups); i++ {
					close(done[i])
				}
				return
			}
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				defer close(done[i])
				defer func() { <-sem }()
				errs[i] = decodeGroup(groups[i], out[offsets[i]:offsets[i+1]], offsets[i])
			}(i)
		}
	}()
	var firstErr error
	for i := range groups {
		<-done[i]
		if errs[i] != nil {
			firstErr = errs[i]
			break
		}
		// order across the row group boundary (inside a group decodeGroup checked it)
		if j := offsets[i]; i > 0 && j < int64(len(out)) && event.Before(&out[j], &out[j-1]) {
			firstErr = orderError(j, &out[j], &out[j-1])
			break
		}
		if each != nil {
			if err := each(out[offsets[i]:offsets[i+1]]); err != nil {
				firstErr = err
				break
			}
		}
	}
	if firstErr != nil {
		close(stop)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}

func orderError(row int64, ev, prev *event.Event) error {
	return &AdapterError{row, fmt.Sprintf("(ts, seq) decreases: (%d, %d) after (%d, %d)", ev.Ts, ev.Seq, prev.Ts, prev.Seq)}
}

// decodeGroup converts one row group into dst (exactly its rows); first is the index of its first row in the file.
// It decodes column by column with the typed page readers of parquet-go, which is several times faster than
// reconstructing each row by reflection (PERF-1).
func decodeGroup(g parquet.RowGroup, dst []event.Event, first int64) error {
	n := len(dst)
	rows := make([]StreamRow, n)
	cols := []struct {
		name string
		fill func(r parquet.ValueReader, at int) (int, error)
	}{
		{"timestamp", func(r parquet.ValueReader, at int) (int, error) {
			return readInt64s(r, at, n, func(i int, v int64) { rows[i].Timestamp = v })
		}},
		{"event", func(r parquet.ValueReader, at int) (int, error) {
			return readBytes(r, at, n, func(i int, v string) { rows[i].Event = v })
		}},
		{"seq", func(r parquet.ValueReader, at int) (int, error) {
			return readUint64s(r, at, n, func(i int, v uint64) { rows[i].Seq = v })
		}},
		{"ref", func(r parquet.ValueReader, at int) (int, error) {
			return readUint64s(r, at, n, func(i int, v uint64) { rows[i].Ref = v })
		}},
		{"new_ref", func(r parquet.ValueReader, at int) (int, error) {
			return readUint64s(r, at, n, func(i int, v uint64) { rows[i].NewRef = v })
		}},
		{"side", func(r parquet.ValueReader, at int) (int, error) {
			return readBytes(r, at, n, func(i int, v string) { rows[i].Side = v })
		}},
		{"price", func(r parquet.ValueReader, at int) (int, error) {
			return readDoubles(r, at, n, func(i int, v float64) { rows[i].Price = v })
		}},
		{"shares", func(r parquet.ValueReader, at int) (int, error) {
			return readInt32s(r, at, n, func(i int, v int32) { rows[i].Shares = v })
		}},
	}
	for _, c := range cols {
		if err := readColumn(g, c.name, n, c.fill); err != nil {
			return fmt.Errorf("column %s: %w", c.name, err)
		}
	}
	for k := range rows {
		row := first + int64(k)
		ev, err := Convert(&rows[k], row)
		if err != nil {
			return err
		}
		if k > 0 && event.Before(&ev, &dst[k-1]) {
			return orderError(row, &ev, &dst[k-1])
		}
		dst[k] = ev
	}
	return nil
}

// readColumn feeds every page of one column of the row group to fill, which returns the values it stored.
func readColumn(g parquet.RowGroup, name string, n int, fill func(r parquet.ValueReader, at int) (int, error)) error {
	leaf, ok := g.Schema().Lookup(name)
	if !ok {
		return errors.New("not in the file")
	}
	pages := g.ColumnChunks()[leaf.ColumnIndex].Pages()
	defer pages.Close()
	at := 0
	for {
		p, err := pages.ReadPage()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if p.NumNulls() > 0 {
			parquet.Release(p)
			return errors.New("null values")
		}
		r := p.Values()
		for {
			k, err := fill(r, at)
			at += k
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				parquet.Release(p)
				return err
			}
			if k == 0 {
				parquet.Release(p)
				return fmt.Errorf("more values than the %d rows of the row group", n)
			}
		}
		parquet.Release(p)
	}
	if at != n {
		return fmt.Errorf("%d values for %d rows", at, n)
	}
	return nil
}

const decodeChunk = 4096

// The readers below use the typed fast path when the page offers it, and parquet.Value otherwise
// (for example a dictionary-encoded column). Each stores at most n-at values.

func readInt64s(r parquet.ValueReader, at, n int, set func(int, int64)) (int, error) {
	var buf [decodeChunk]int64
	lim := min(decodeChunk, n-at)
	if tr, ok := r.(parquet.Int64Reader); ok {
		k, err := tr.ReadInt64s(buf[:lim])
		for i := 0; i < k; i++ {
			set(at+i, buf[i])
		}
		return k, err
	}
	return readValues(r, at, lim, func(i int, v parquet.Value) { set(i, v.Int64()) })
}

func readUint64s(r parquet.ValueReader, at, n int, set func(int, uint64)) (int, error) {
	var buf [decodeChunk]uint64
	lim := min(decodeChunk, n-at)
	if tr, ok := r.(interface{ ReadUint64s([]uint64) (int, error) }); ok {
		k, err := tr.ReadUint64s(buf[:lim])
		for i := 0; i < k; i++ {
			set(at+i, buf[i])
		}
		return k, err
	}
	return readValues(r, at, lim, func(i int, v parquet.Value) { set(i, v.Uint64()) })
}

func readInt32s(r parquet.ValueReader, at, n int, set func(int, int32)) (int, error) {
	var buf [decodeChunk]int32
	lim := min(decodeChunk, n-at)
	if tr, ok := r.(parquet.Int32Reader); ok {
		k, err := tr.ReadInt32s(buf[:lim])
		for i := 0; i < k; i++ {
			set(at+i, buf[i])
		}
		return k, err
	}
	return readValues(r, at, lim, func(i int, v parquet.Value) { set(i, v.Int32()) })
}

func readDoubles(r parquet.ValueReader, at, n int, set func(int, float64)) (int, error) {
	var buf [decodeChunk]float64
	lim := min(decodeChunk, n-at)
	if tr, ok := r.(parquet.DoubleReader); ok {
		k, err := tr.ReadDoubles(buf[:lim])
		for i := 0; i < k; i++ {
			set(at+i, buf[i])
		}
		return k, err
	}
	return readValues(r, at, lim, func(i int, v parquet.Value) { set(i, v.Double()) })
}

// oneChar holds the one-byte strings, so that the event and side columns cost no allocation per row.
var oneChar = func() (t [256]string) {
	for i := range t {
		t[i] = string(rune(i))
		if i >= 0x80 {
			t[i] = string([]byte{byte(i)})
		}
	}
	return
}()

func readBytes(r parquet.ValueReader, at, n int, set func(int, string)) (int, error) {
	return readValues(r, at, min(decodeChunk, n-at), func(i int, v parquet.Value) {
		b := v.ByteArray()
		if len(b) == 1 {
			set(i, oneChar[b[0]])
		} else {
			set(i, string(b))
		}
	})
}

func readValues(r parquet.ValueReader, at, lim int, set func(int, parquet.Value)) (int, error) {
	var buf [decodeChunk]parquet.Value
	k, err := r.ReadValues(buf[:lim])
	for i := 0; i < k; i++ {
		set(at+i, buf[i])
	}
	return k, err
}

// WriteStream writes rows in the datafeedfs stream schema. It is used to build the test samples (testdata/).
func WriteStream(w io.Writer, rows []StreamRow) error {
	pw := parquet.NewGenericWriter[StreamRow](w)
	if _, err := pw.Write(rows); err != nil {
		return err
	}
	return pw.Close()
}

var letterOf = [event.NumKinds]string{
	event.Add: "A", event.Exec: "E", event.ExecPrice: "C", event.Reduce: "X",
	event.Cancel: "D", event.Replace: "U", event.TradeHidden: "P", event.Cross: "Q",
}

// ToRow is the inverse of Convert: a normalized event as a datafeedfs stream row. It is used to cut samples.
func ToRow(ev *event.Event) StreamRow {
	r := StreamRow{Timestamp: ev.Ts, Event: letterOf[ev.Kind], Seq: ev.Seq, Ref: ev.OrderID, NewRef: ev.NewOrderID,
		Price: float64(ev.Price) / event.PriceScale, Shares: ev.Size}
	switch ev.Side {
	case event.Bid:
		r.Side = "B"
	case event.Ask:
		r.Side = "S"
	}
	if ev.Kind == event.Cross && ev.Size == 0 && ev.Price == 0 {
		r.Price = math.NaN()
	}
	return r
}
