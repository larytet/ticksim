package dfs

import "time"

// SampleRows is a small hand-written day in the datafeedfs stream schema, with every event kind. It is committed as
// testdata/sample/stream/TEST/2026-01-05.parquet (regenerate with `go test ./dfs -run TestWriteSample -update`).
func SampleRows() []StreamRow {
	t0 := time.Date(2026, 1, 5, 14, 30, 0, 0, time.UTC).UnixNano() // 09:30 New York
	us := int64(time.Microsecond)
	return []StreamRow{
		{t0, "A", 100, 1, 0, "B", 10.00, 100},
		{t0, "A", 101, 2, 0, "B", 10.00, 200}, // same ns, behind order 1
		{t0 + 1*us, "A", 105, 3, 0, "S", 10.02, 300},
		{t0 + 2*us, "A", 110, 4, 0, "S", 10.03, 400},
		{t0 + 3*us, "A", 111, 5, 0, "B", 9.99, 500},
		{t0 + 10*us, "E", 120, 1, 0, "B", 10.00, 60},  // partial execution of the front order
		{t0 + 11*us, "X", 121, 2, 0, "B", 10.00, 50},  // partial cancel keeps priority
		{t0 + 12*us, "P", 122, 0, 0, "B", 10.01, 700}, // hidden trade: no book change
		{t0 + 13*us, "U", 130, 3, 6, "S", 10.01, 250}, // replace inside the spread, new id 6
		{t0 + 14*us, "C", 131, 1, 0, "B", 10.005, 40}, // execution at another price, order 1 done
		{t0 + 15*us, "D", 140, 2, 0, "B", 10.00, 150}, // delete, 150 remaining
		{t0 + 16*us, "E", 141, 6, 0, "S", 10.01, 250}, // ask 10.01 taken
		{t0 + 20*us, "A", 150, 7, 0, "B", 10.01, 100},
		{t0 + 21*us, "Q", 151, 0, 0, "", 10.02, 1000}, // cross: no book change
		{t0 + 30*us, "D", 160, 7, 0, "B", 10.01, 100},
	}
}
