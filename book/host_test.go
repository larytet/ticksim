package book

// Host tests (docs/testplan.md, level "host"): real data from the datafeedfs cache on the test host. Each one skips,
// and never triggers a pull, when its symbol and day are not cached (ENV-3, DATA-5).

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"

	"github.com/larytet/ticksim/dfs"
	"github.com/larytet/ticksim/event"
)

// referenceKeys reads testdata/reference_days.txt.
func referenceKeys(t testing.TB) []dfs.Key {
	f, err := os.Open("../testdata/reference_days.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []dfs.Key
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 2 || strings.HasPrefix(fields[0], "#") {
			continue
		}
		for _, s := range fields[1:] {
			out = append(out, dfs.Key{Symbol: s, Day: fields[0]})
		}
	}
	return out
}

// cachedKeys returns the reference keys that are in the cache; it skips the test when none is.
func cachedKeys(t testing.TB) (dfs.Config, []dfs.Key) {
	cfg := dfs.DefaultConfig()
	if _, err := os.Stat(cfg.Mount); err != nil {
		t.Skipf("no datafeedfs mount at %s", cfg.Mount)
	}
	var out []dfs.Key
	for _, k := range referenceKeys(t) {
		ok, err := cfg.Cached(k)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			out = append(out, k)
		} else {
			t.Logf("%s not cached: skipped (pull it with `ticksim pull %s %s`)", k, k.Day, k.Symbol)
		}
	}
	if len(out) == 0 {
		t.Skip("no reference day is cached")
	}
	return cfg, out
}

type statusFile struct {
	Running []string       `json:"running_days"`
	Pending map[string]any `json:"pending"`
}

func readStatus(t *testing.T, cfg dfs.Config) statusFile {
	var s statusFile
	b, err := os.ReadFile(cfg.StatusPath())
	if err != nil {
		t.Skipf("no status file: %v", err)
	}
	if err := json.Unmarshal(b, &s); err != nil {
		t.Fatal(err)
	}
	return s
}

// TEST-D-8: listing symbols and days opens no file, so datafeedfs starts no pass.
func TestHost_DATA5_ListingStartsNoPass(t *testing.T) {
	cfg := dfs.DefaultConfig()
	if _, err := os.Stat(cfg.Mount); err != nil {
		t.Skipf("no datafeedfs mount at %s", cfg.Mount)
	}
	before := readStatus(t, cfg)
	syms, err := cfg.Symbols()
	if err != nil || len(syms) == 0 {
		t.Fatalf("symbols: %d %v", len(syms), err)
	}
	for _, k := range referenceKeys(t) {
		if _, err := cfg.Days(k.Symbol); err != nil {
			t.Fatal(err)
		}
		if _, err := cfg.Cached(k); err != nil {
			t.Fatal(err)
		}
	}
	after := readStatus(t, cfg)
	if len(after.Pending) > len(before.Pending) {
		t.Fatalf("a listing queued an extraction: %v -> %v", before.Pending, after.Pending)
	}
	for _, d := range after.Running {
		found := false
		for _, b := range before.Running {
			found = found || b == d
		}
		if !found {
			t.Fatalf("a listing started a pass: %s", d)
		}
	}
	t.Logf("%d symbols; status unchanged", len(syms))
}

// TEST-E-5: every row converts, and the counts by kind equal a count made on the event column alone.
func TestHost_EVT2_CountsByKind(t *testing.T) {
	cfg, keys := cachedKeys(t)
	for _, k := range keys {
		path := cfg.StreamPath(k.Symbol, k.Day)
		evs, err := dfs.ReadStream(path)
		if err != nil {
			t.Fatalf("%s: %v", k, err)
		}
		var got [event.NumKinds]int64
		for i := range evs {
			got[evs[i].Kind]++
		}
		direct := countEventColumn(t, path)
		letters := map[string]event.Kind{"A": event.Add, "E": event.Exec, "C": event.ExecPrice, "X": event.Reduce, "D": event.Cancel, "U": event.Replace, "P": event.TradeHidden, "Q": event.Cross}
		for l, n := range direct {
			if got[letters[l]] != n {
				t.Errorf("%s: %s: %d converted, %d in the column", k, l, got[letters[l]], n)
			}
		}
		t.Logf("%s: %d events %v", k, len(evs), direct)
	}
}

func countEventColumn(t *testing.T, path string) map[string]int64 {
	type onlyEvent struct {
		Event string `parquet:"event,dict"`
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r := parquet.NewGenericReader[onlyEvent](f)
	defer r.Close()
	out := map[string]int64{}
	buf := make([]onlyEvent, 8192)
	for {
		n, err := r.Read(buf)
		for i := 0; i < n; i++ {
			out[buf[i].Event]++
		}
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

// TEST-B-7: integrity of every cached reference day; a usable day.
func TestHost_BOOK5_Integrity(t *testing.T) {
	cfg, keys := cachedKeys(t)
	settings, _ := dfs.ReadDFSSettings(cfg.ConfigFile)
	for _, k := range keys {
		evs, err := dfs.ReadStream(cfg.StreamPath(k.Symbol, k.Day))
		if err != nil {
			t.Fatal(err)
		}
		b := New()
		for i := range evs {
			b.Apply(&evs[i])
		}
		r := b.Finish()
		r.Symbol, r.Day = k.Symbol, k.Day
		if pr, err := dfs.ReadPassResult(settings.CacheDir, k.Day); err == nil && pr.Found {
			r.PassChecked, r.PassSeqGaps, r.PassDuplicates, r.PassLogs = true, pr.SeqGaps, pr.Duplicates, pr.Logs
		}
		var sb strings.Builder
		r.Write(&sb)
		t.Log("\n" + sb.String())
		if ok, why := r.Usable(); !ok {
			t.Errorf("%s unusable: %v", k, why)
		}
	}
}

// TEST-B-5: the rebuilt touch equals the datafeedfs tick file at every quote row (joined on seq), where cached.
func TestHost_BOOK6_TouchMatchesTickFile(t *testing.T) {
	cfg, keys := cachedKeys(t)
	checked := 0
	for _, k := range keys {
		tp := cfg.TickPath(k.Symbol, k.Day)
		if st, err := os.Stat(tp); err != nil || st.Size() == 0 {
			t.Logf("%s: tick file not cached, skipped", k)
			continue
		}
		ticks, err := dfs.ReadTicks(tp)
		if err != nil {
			t.Fatal(err)
		}
		evs, err := dfs.ReadStream(cfg.StreamPath(k.Symbol, k.Day))
		if err != nil {
			t.Fatal(err)
		}
		b := New()
		i, quotes, mismatches := 0, 0, 0
		for _, row := range ticks {
			if row.Event != "Q" {
				continue
			}
			for i < len(evs) && evs[i].Seq <= row.Seq {
				b.Apply(&evs[i])
				i++
			}
			quotes++
			if !sameSide(b.BestBid, row.Bid, row.BidSize) || !sameSide(b.BestAsk, row.Ask, row.AskSize) {
				mismatches++
				if mismatches <= 5 {
					bp, bs, _ := b.BestBid()
					ap, as, _ := b.BestAsk()
					t.Errorf("%s seq %d: book %s x %d / %s x %d, tick %v x %d / %v x %d", k, row.Seq,
						event.FormatPrice(bp), bs, event.FormatPrice(ap), as, row.Bid, row.BidSize, row.Ask, row.AskSize)
				}
			}
		}
		t.Logf("%s: %d quote rows compared, %d mismatches", k, quotes, mismatches)
		checked++
	}
	if checked == 0 {
		t.Skip("no reference day has a cached tick file")
	}
}

func sameSide(best func() (int64, int64, bool), price float64, size int32) bool {
	p, s, ok := best()
	if math.IsNaN(price) {
		return !ok
	}
	return ok && p == int64(math.Round(price*event.PriceScale)) && s == int64(size)
}

// largestCached returns the path of the largest cached reference stream file.
func largestCached(b *testing.B) string {
	cfg, keys := cachedKeys(b)
	best, size := "", int64(0)
	for _, k := range keys {
		p := cfg.StreamPath(k.Symbol, k.Day)
		if st, err := os.Stat(p); err == nil && st.Size() > size {
			best, size = p, st.Size()
		}
	}
	return best
}

// TEST-P-1: parquet to events on real data (PERF-1).
func BenchmarkHost_PERF1_ReadStream(b *testing.B) {
	path := largestCached(b)
	var n int
	for i := 0; i < b.N; i++ {
		evs, err := dfs.ReadStream(path)
		if err != nil {
			b.Fatal(err)
		}
		n = len(evs)
	}
	b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "events/s")
	b.Logf("%s: %d events", path, n)
}

// TEST-P-2: book rebuild with the integrity report on real data (PERF-2).
func BenchmarkHost_PERF2_Rebuild(b *testing.B) {
	evs, err := dfs.ReadStream(largestCached(b))
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		bk := New()
		for i := range evs {
			bk.Apply(&evs[i])
		}
		bk.Finish()
	}
	b.ReportMetric(float64(len(evs))*float64(b.N)/b.Elapsed().Seconds(), "events/s")
}

// TEST-P-6: the same read with one decode worker, to show the speed-up of the parallel decode (PERF-5).
func BenchmarkHost_PERF5_ReadStreamOneWorker(b *testing.B) {
	defer func(n int) { dfs.DecodeWorkers = n }(dfs.DecodeWorkers)
	dfs.DecodeWorkers = 1
	BenchmarkHost_PERF1_ReadStream(b)
}

// TEST-E-7: the P rows' side column is constant on real days (the reason for EVT-7), and where hidden prints fall.
func TestHost_EVT7_HiddenSide(t *testing.T) {
	cfg, keys := cachedKeys(t)
	for _, k := range keys {
		path := cfg.StreamPath(k.Symbol, k.Day)
		sides := map[string]int{}
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		type row struct {
			Event string `parquet:"event,dict"`
			Side  string `parquet:"side,dict"`
		}
		r := parquet.NewGenericReader[row](f)
		buf := make([]row, 8192)
		for {
			n, err := r.Read(buf)
			for i := 0; i < n; i++ {
				if buf[i].Event == "P" {
					sides[buf[i].Side]++
				}
			}
			if err != nil {
				break
			}
		}
		r.Close()
		f.Close()
		if len(sides) > 1 {
			t.Errorf("%s: P side is not constant: %v (EVT-7 assumes it is)", k, sides)
		}
		evs, err := dfs.ReadStream(path)
		if err != nil {
			t.Fatal(err)
		}
		b := New()
		where := map[int8]int{}
		for i := range evs {
			if evs[i].Kind == event.TradeHidden {
				where[b.HiddenPassiveSide(evs[i].Price)]++
			}
			b.Apply(&evs[i])
		}
		t.Logf("%s: P side column %v; passive side bid %d, ask %d, unknown (inside the spread) %d", k, sides, where[event.Bid], where[event.Ask], where[event.None])
	}
}
