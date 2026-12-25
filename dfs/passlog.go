package dfs

import (
	"bufio"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// PassResult is what the datafeedfs pass logs say about the pcap of one day: every pass of a day reads the same
// pcap, so sequence gaps and duplicates are a property of the day, whatever kind the pass extracted (BOOK-4, BOOK-5).
type PassResult struct {
	Found      bool     // at least one finished pass was found
	SeqGaps    int64    // seq_gap_messages
	Duplicates int64    // duplicates
	Messages   int64    // messages in the pcap
	OrdersLive int64    // orders_live at the end
	MissingLvl int64    // missing_level
	Logs       []string // the logs read
}

// ReadPassResult reads the "done:" lines of the datafeedfs pass logs of one day under cacheDir/_logs.
// The worst figures over all passes of the day are kept.
func ReadPassResult(cacheDir, day string) (PassResult, error) {
	var res PassResult
	logs, err := filepath.Glob(filepath.Join(cacheDir, "_logs", day+"-extract-*.log"))
	if err != nil {
		return res, err
	}
	sort.Strings(logs)
	for _, path := range logs {
		f, err := os.Open(path)
		if err != nil {
			return res, err
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		for sc.Scan() {
			line := sc.Text()
			rest, ok := strings.CutPrefix(line, "done:")
			if !ok {
				continue
			}
			res.Found = true
			res.Logs = append(res.Logs, path)
			for _, field := range strings.Fields(rest) {
				k, v, ok := strings.Cut(field, "=")
				if !ok {
					continue
				}
				n, err := strconv.ParseInt(v, 10, 64)
				if err != nil {
					continue
				}
				switch k {
				case "seq_gap_messages":
					res.SeqGaps = max(res.SeqGaps, n)
				case "duplicates":
					res.Duplicates = max(res.Duplicates, n)
				case "messages":
					res.Messages = max(res.Messages, n)
				case "orders_live":
					res.OrdersLive = max(res.OrdersLive, n)
				case "missing_level":
					res.MissingLvl = max(res.MissingLvl, n)
				}
			}
		}
		f.Close()
		if err := sc.Err(); err != nil {
			return res, err
		}
	}
	return res, nil
}
