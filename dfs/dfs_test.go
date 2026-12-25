package dfs

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/parquet-go/parquet-go"

	"github.com/larytet/ticksim/event"
)

// fakeMount builds a datafeedfs-like tree: cached files have content, missing ones are empty (size 0).
func fakeMount(t *testing.T, cached, missing []Key) Config {
	t.Helper()
	dir := t.TempDir()
	write := func(k Key, data []byte) {
		p := filepath.Join(dir, "stream", k.Symbol, k.Day+".parquet")
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range cached {
		write(k, []byte("x"))
	}
	for _, k := range missing {
		write(k, nil)
	}
	return Config{Mount: dir, ConfigFile: filepath.Join(dir, "config.toml"), Bin: "/fake/datafeedfs-go", StateDir: filepath.Join(dir, "state")}
}

// TEST-D-1: cached is size > 0, missing is size 0 or absent, and only stat is used.
func TestDATA3_CacheCheckStatsOnly(t *testing.T) {
	a, b, c := Key{"AAPL", "2026-12-21"}, Key{"SPY", "2026-12-21"}, Key{"NONE", "2026-12-21"}
	cfg := fakeMount(t, []Key{a}, []Key{b})
	var stats []string
	old := Stat
	Stat = func(p string) (fs.FileInfo, error) { stats = append(stats, p); return old(p) }
	defer func() { Stat = old }()
	miss, err := cfg.Missing([]Key{a, b, c})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(miss, []Key{b, c}) {
		t.Fatalf("missing %v", miss)
	}
	if len(stats) != 3 {
		t.Fatalf("stats %v", stats)
	}
	// the fake files would read as "x" if opened; Missing never reads them. Days lists without opening too.
	days, err := cfg.Days("AAPL")
	if err != nil || len(days) != 1 || !days[0].Cached {
		t.Fatalf("days %v %v", days, err)
	}
	days, _ = cfg.Days("SPY")
	if days[0].Cached {
		t.Fatal("size 0 must be not cached")
	}
}

// TEST-D-6: environment over defaults; feed path.
func TestDATA6_Config(t *testing.T) {
	env := map[string]string{"HOME": "/h", EnvMount: "/m", EnvFeed: "nasdaq_tv"}
	c := ConfigFrom(func(k string) string { return env[k] })
	if c.Mount != "/m" || c.ConfigFile != "/h/datafeedfs/config.toml" || c.Bin != "/h/datafeedfs/datafeedfs-go" {
		t.Fatalf("%+v", c)
	}
	env[EnvDir] = "/d"
	if d := ConfigFrom(func(k string) string { return env[k] }); d.ConfigFile != "/d/config.toml" || d.Mount != "/m" {
		t.Fatalf("TICKSIM_DFS_DIR: %+v", d)
	}
	if got := c.StreamPath("SPY", "2026-12-21"); got != "/m/nasdaq_tv/stream/SPY/2026-12-21.parquet" {
		t.Fatal(got)
	}
	c.Data = "/local"
	if got := c.StreamPath("SPY", "2026-12-21"); got != "/local/nasdaq_tv/stream/SPY/2026-12-21.parquet" {
		t.Fatal(got)
	}
}

func TestDATA6_ReadDFSSettings(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.toml")
	os.WriteFile(p, []byte("[remote]\nssh_host = \"x\"\n[cache]\ndir = \"/c/cache\"   # comment\n[extract]\nmax_parallel = 3\n"), 0o644)
	s, err := ReadDFSSettings(p)
	if err != nil || s.CacheDir != "/c/cache" || s.MaxParallel != 3 {
		t.Fatalf("%+v %v", s, err)
	}
}

// TEST-D-2: one pass per day, all of its symbols, sorted.
func TestDATA4_PlanOnePassPerDay(t *testing.T) {
	days, syms := Plan([]Key{{"SPY", "2026-12-22"}, {"AAPL", "2026-12-21"}, {"A", "2026-12-21"}, {"AAPL", "2026-12-21"}})
	if !reflect.DeepEqual(days, []string{"2026-12-21", "2026-12-22"}) {
		t.Fatal(days)
	}
	if !reflect.DeepEqual(syms["2026-12-21"], []string{"A", "AAPL"}) || !reflect.DeepEqual(syms["2026-12-22"], []string{"SPY"}) {
		t.Fatal(syms)
	}
}

// fakeRunner records calls; on Run it "extracts" by writing the files, unless fail is set.
type fakeRunner struct {
	mu      sync.Mutex
	calls   [][]string
	started [][]string
	cfg     Config
	fail    bool
}

func (f *fakeRunner) Run(_ context.Context, _, name string, args ...string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, append([]string{name}, args...))
	if f.fail {
		return errors.New("exit status 1")
	}
	day := args[4]
	for _, s := range args[5:] {
		os.MkdirAll(f.cfg.StreamDir(s), 0o755)
		os.WriteFile(f.cfg.StreamPath(s, day), []byte("x"), 0o644)
	}
	return nil
}

func (f *fakeRunner) Start(_ string, name string, args ...string) error {
	f.started = append(f.started, append([]string{name}, args...))
	return nil
}

// TEST-D-2, TEST-D-3 (block): a pull runs prefetch once per day with all missing symbols, then the files are cached.
func TestDATA4_PullBlock(t *testing.T) {
	a, b, c := Key{"AAPL", "2026-12-21"}, Key{"SPY", "2026-12-21"}, Key{"NVDA", "2026-12-22"}
	cfg := fakeMount(t, []Key{a}, []Key{b})
	r := &fakeRunner{cfg: cfg}
	p := &Puller{Config: cfg, Mode: PullBlock, Runner: r, MaxParallel: 2}
	if err := p.Ensure(context.Background(), []Key{a, b, c}); err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{
		"/fake/datafeedfs-go prefetch --kind stream " + cfg.ConfigFile + " 2026-12-21 SPY":  true,
		"/fake/datafeedfs-go prefetch --kind stream " + cfg.ConfigFile + " 2026-12-22 NVDA": true,
	}
	if len(r.calls) != 2 {
		t.Fatalf("calls %v", r.calls)
	}
	for _, call := range r.calls {
		if !want[strings.Join(call, " ")] {
			t.Fatalf("unexpected call %v", call)
		}
	}
	// nothing missing: no call
	r.calls = nil
	if err := p.Ensure(context.Background(), []Key{a, b, c}); err != nil || len(r.calls) != 0 {
		t.Fatalf("second ensure: %v %v", err, r.calls)
	}
}

// TEST-D-3: async starts and reports pending; never reports missing and starts nothing.
func TestDATA4_PullAsyncNever(t *testing.T) {
	b := Key{"SPY", "2026-12-21"}
	cfg := fakeMount(t, nil, []Key{b})
	cfg.Feed = ""
	r := &fakeRunner{cfg: cfg}
	err := (&Puller{Config: cfg, Mode: PullAsync, Runner: r}).Ensure(context.Background(), []Key{b})
	var me *MissingError
	if !errors.As(err, &me) || !me.Pending || len(r.started) != 1 || len(r.calls) != 0 {
		t.Fatalf("async: %v started=%v", err, r.started)
	}
	r.started = nil
	err = (&Puller{Config: cfg, Mode: PullNever, Runner: r}).Ensure(context.Background(), []Key{b})
	if !errors.As(err, &me) || me.Pending || len(r.started)+len(r.calls) != 0 {
		t.Fatalf("never: %v", err)
	}
}

// TEST-D-4: a failed pass is an error naming the day and the log, and is not retried.
func TestDATA4_PullFailure(t *testing.T) {
	b := Key{"SPY", "2026-12-21"}
	cfg := fakeMount(t, nil, []Key{b})
	r := &fakeRunner{cfg: cfg, fail: true}
	err := (&Puller{Config: cfg, Mode: PullBlock, Runner: r, MaxParallel: 1}).Ensure(context.Background(), []Key{b})
	var pe *PullError
	if !errors.As(err, &pe) || pe.Day != "2026-12-21" || !strings.Contains(err.Error(), "pull-stream-2026-12-21.log") {
		t.Fatalf("%v", err)
	}
	if len(r.calls) != 1 {
		t.Fatalf("retried: %v", r.calls)
	}
	// failure listed in /.status
	r.fail = false
	os.WriteFile(cfg.StatusPath(), []byte(`{"running_days":[],"pending":{},"failed":{"stream 2026-12-21":"exit status 1"}}`), 0o644)
	err = (&Puller{Config: cfg, Mode: PullBlock, Runner: r, MaxParallel: 1}).Ensure(context.Background(), []Key{b})
	if !errors.As(err, &pe) {
		t.Fatalf("status failure not reported: %v", err)
	}
}

// TEST-D-7: a local directory never pulls.
func TestDATA7_LocalNeverPulls(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Data: dir}
	r := &fakeRunner{cfg: cfg}
	err := (&Puller{Config: cfg, Mode: PullBlock, Runner: r}).Ensure(context.Background(), []Key{{"SPY", "2026-12-21"}})
	var me *MissingError
	if !errors.As(err, &me) || len(r.calls)+len(r.started) != 0 {
		t.Fatalf("%v", err)
	}
}

// TEST-E-1: mapping of every stream event letter.
func TestEVT2_Mapping(t *testing.T) {
	cases := []struct {
		row  StreamRow
		want event.Event
	}{
		{StreamRow{1, "A", 10, 7, 0, "B", 12.34, 100}, event.Event{Ts: 1, Seq: 10, OrderID: 7, Price: 123400, Size: 100, Kind: event.Add, Side: event.Bid}},
		{StreamRow{1, "E", 11, 7, 0, "B", 12.34, 40}, event.Event{Ts: 1, Seq: 11, OrderID: 7, Price: 123400, Size: 40, Kind: event.Exec, Side: event.Bid}},
		{StreamRow{1, "C", 12, 7, 0, "S", 12.35, 40}, event.Event{Ts: 1, Seq: 12, OrderID: 7, Price: 123500, Size: 40, Kind: event.ExecPrice, Side: event.Ask}},
		{StreamRow{1, "X", 13, 7, 0, "B", 12.34, 10}, event.Event{Ts: 1, Seq: 13, OrderID: 7, Price: 123400, Size: 10, Kind: event.Reduce, Side: event.Bid}},
		{StreamRow{1, "D", 14, 7, 0, "B", 12.34, 50}, event.Event{Ts: 1, Seq: 14, OrderID: 7, Price: 123400, Size: 50, Kind: event.Cancel, Side: event.Bid}},
		{StreamRow{1, "U", 15, 7, 8, "B", 12.33, 60}, event.Event{Ts: 1, Seq: 15, OrderID: 7, NewOrderID: 8, Price: 123300, Size: 60, Kind: event.Replace, Side: event.Bid}},
		{StreamRow{1, "P", 16, 0, 0, "B", 12.345, 300}, event.Event{Ts: 1, Seq: 16, Price: 123450, Size: 300, Kind: event.TradeHidden, Side: event.None}},
		{StreamRow{1, "Q", 17, 0, 0, "", 12.3, 5000}, event.Event{Ts: 1, Seq: 17, Price: 123000, Size: 5000, Kind: event.Cross, Side: event.None}},
	}
	for _, c := range cases {
		got, err := Convert(&c.row, 0)
		if err != nil || got != c.want {
			t.Errorf("%s: got %+v err %v, want %+v", c.row.Event, got, err, c.want)
		}
	}
	if _, err := Convert(&StreamRow{Event: "Z"}, 0); err == nil {
		t.Error("unknown event accepted")
	}
	if _, err := Convert(&StreamRow{Event: "A", Side: "Y", Price: 1}, 0); err == nil {
		t.Error("unknown side accepted")
	}
}

// TEST-E-2: integer prices.
func TestEVT3_Prices(t *testing.T) {
	ok := map[float64]int64{123.4567: 1234567, 0.0001: 1, 199999.9999: 1999999999, 0.07: 700}
	for in, want := range ok {
		ev, err := Convert(&StreamRow{Event: "A", Side: "B", Price: in}, 0)
		if err != nil || ev.Price != want {
			t.Errorf("%v: %d %v", in, ev.Price, err)
		}
	}
	if _, err := Convert(&StreamRow{Event: "A", Side: "B", Price: 1.00005}, 0); err == nil {
		t.Error("off-grid price accepted")
	}
	if _, err := Convert(&StreamRow{Event: "A", Side: "B", Price: math.NaN()}, 0); err == nil {
		t.Error("ADD without price accepted")
	}
	if _, err := Convert(&StreamRow{Event: "Q", Price: math.NaN()}, 0); err != nil {
		t.Errorf("empty CROSS without price: %v", err)
	}
	if _, err := Convert(&StreamRow{Event: "Q", Price: math.NaN(), Shares: 10}, 0); err == nil {
		t.Error("CROSS with shares and without a price accepted")
	}
	if _, err := Convert(&StreamRow{Event: "D", Side: "B", Price: math.NaN()}, 0); err != nil {
		t.Errorf("CANCEL without price: %v", err)
	}
}

func writeSample(t *testing.T, rows []StreamRow) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := WriteStream(&buf, rows); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// TEST-E-3, TEST-E-4: decode a parquet in the datafeedfs schema; seq gaps are fine, a decrease is an error.
func TestEVT5_DecodeAndOrder(t *testing.T) {
	rows := []StreamRow{
		{100, "A", 5, 1, 0, "B", 10.00, 100},
		{100, "A", 9, 2, 0, "S", 10.01, 200}, // gap in seq: fine
		{200, "E", 12, 1, 0, "B", 10.00, 100},
	}
	b := writeSample(t, rows)
	evs, err := DecodeStream(bytes.NewReader(b), int64(len(b)))
	if err != nil || len(evs) != 3 || evs[1].Price != 100100 || evs[2].Kind != event.Exec {
		t.Fatalf("%v %+v", err, evs)
	}
	rows[2].Seq, rows[2].Timestamp = 4, 100
	b = writeSample(t, rows)
	if _, err := DecodeStream(bytes.NewReader(b), int64(len(b))); err == nil || !strings.Contains(err.Error(), "decreases") {
		t.Fatalf("decrease not caught: %v", err)
	}
}

// TEST-D-5: an empty table is a valid empty day.
func TestDATA4_EmptyDay(t *testing.T) {
	b := writeSample(t, nil)
	evs, err := DecodeStream(bytes.NewReader(b), int64(len(b)))
	if err != nil || len(evs) != 0 {
		t.Fatalf("%v %v", evs, err)
	}
}

// The committed sample (testdata/) reads as expected (TEST-E-4, DATA-7).
func TestDATA7_CommittedSample(t *testing.T) {
	cfg := Config{Data: "../testdata/sample"}
	evs, err := ReadStream(cfg.StreamPath("TEST", "2026-01-05"))
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != len(SampleRows()) {
		t.Fatalf("%d events", len(evs))
	}
}

// TEST-B-6 (pass log part): the worst figures over all logs of the day.
func TestBOOK5_PassLog(t *testing.T) {
	dir := t.TempDir()
	os.MkdirAll(filepath.Join(dir, "_logs"), 0o755)
	os.WriteFile(filepath.Join(dir, "_logs", "2026-12-21-extract-1.log"), []byte("progress: x\ndone: packets=1 messages=874 duplicates=0 seq_gap_messages=0 rows=3 orders_live=0 missing_level=0\n"), 0o644)
	os.WriteFile(filepath.Join(dir, "_logs", "2026-12-21-extract-2.log"), []byte("done: messages=874 duplicates=2 seq_gap_messages=17\n"), 0o644)
	r, err := ReadPassResult(dir, "2026-12-21")
	if err != nil || !r.Found || r.SeqGaps != 17 || r.Duplicates != 2 || len(r.Logs) != 2 {
		t.Fatalf("%+v %v", r, err)
	}
	r, _ = ReadPassResult(dir, "2026-12-22")
	if r.Found {
		t.Fatal("no log must be not found")
	}
}

// TEST-P-6 (sample part): decoding with one worker or many gives identical events, across many row groups.
func TestPERF5_ParallelDecodeIdentical(t *testing.T) {
	var rows []StreamRow
	for i := 0; i < 50000; i++ {
		rows = append(rows, StreamRow{int64(i / 3), "A", uint64(i + 1), uint64(i + 1), 0, "B", 10.00 + float64(i%7)/100, 100})
	}
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[StreamRow](&buf, parquet.MaxRowsPerRowGroup(1000))
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	w.Close()
	defer func(n int) { DecodeWorkers = n }(DecodeWorkers)
	DecodeWorkers = 1
	one, err := DecodeStream(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	DecodeWorkers = 8
	many, err := DecodeStream(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if len(one) != len(rows) || !reflect.DeepEqual(one, many) {
		t.Fatalf("%d vs %d events, or different", len(one), len(many))
	}
	// the per-group callback sees every event once, in file order
	var seen []event.Event
	if _, err := DecodeStreamEach(bytes.NewReader(buf.Bytes()), int64(buf.Len()), func(part []event.Event) error {
		seen = append(seen, part...)
		return nil
	}); err != nil || !reflect.DeepEqual(seen, one) {
		t.Fatalf("callback saw %d events, err %v", len(seen), err)
	}
	// a decrease exactly at a row group boundary is caught
	rows[1000].Timestamp, rows[1000].Seq = 0, 0
	buf.Reset()
	w = parquet.NewGenericWriter[StreamRow](&buf, parquet.MaxRowsPerRowGroup(1000))
	w.Write(rows)
	w.Close()
	if _, err := DecodeStream(bytes.NewReader(buf.Bytes()), int64(buf.Len())); err == nil {
		t.Fatal("decrease at a row group boundary not caught")
	}
}
