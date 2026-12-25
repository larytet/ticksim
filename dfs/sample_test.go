package dfs

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"testing"
)

var update = flag.Bool("update", false, "rewrite the committed sample files")

// TestWriteSample keeps testdata/sample in step with SampleRows.
func TestWriteSample(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteStream(&buf, SampleRows()); err != nil {
		t.Fatal(err)
	}
	path := Config{Data: "../testdata/sample"}.StreamPath("TEST", "2026-01-05")
	if *update {
		os.MkdirAll(filepath.Dir(path), 0o755)
		if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	old, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run with -update)", err)
	}
	evOld, err1 := DecodeStream(bytes.NewReader(old), int64(len(old)))
	evNew, err2 := DecodeStream(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err1 != nil || err2 != nil || len(evOld) != len(evNew) {
		t.Fatalf("sample out of date (run with -update): %v %v", err1, err2)
	}
	for i := range evOld {
		if evOld[i] != evNew[i] {
			t.Fatalf("sample row %d out of date (run with -update)", i)
		}
	}
}
