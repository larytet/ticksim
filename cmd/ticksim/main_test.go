package main

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
)

func TestCLI_Version(t *testing.T) {
	var out, errOut bytes.Buffer
	if rc := run(context.Background(), []string{"version"}, &out, &errOut); rc != 0 || !strings.HasPrefix(out.String(), "ticksim ") {
		t.Fatalf("rc=%d out=%q err=%q", rc, out.String(), errOut.String())
	}
	if rc := run(context.Background(), []string{"nope"}, &out, &errOut); rc != 2 {
		t.Fatalf("unknown command: rc=%d", rc)
	}
}

func TestCLI_IntegrityOnSample(t *testing.T) {
	var out, errOut bytes.Buffer
	rc := run(context.Background(), []string{"integrity", "--data", "../../testdata/sample", "2026-01-05", "TEST"}, &out, &errOut)
	if rc != 0 || !strings.Contains(out.String(), "integrity TEST 2026-01-05: usable") {
		t.Fatalf("rc=%d out=%s err=%s", rc, out.String(), errOut.String())
	}
	// a local directory never pulls: a missing file is an error (exit 1), not a pull
	out.Reset()
	errOut.Reset()
	rc = run(context.Background(), []string{"integrity", "--data", "../../testdata/sample", "2026-01-06", "TEST"}, &out, &errOut)
	if rc != 1 || !strings.Contains(errOut.String(), "not in the datafeedfs cache: TEST/2026-01-06") {
		t.Fatalf("rc=%d err=%s", rc, errOut.String())
	}
}

func TestCLI_Usage(t *testing.T) {
	var out, errOut bytes.Buffer
	if rc := run(context.Background(), []string{"integrity", "--pull", "maybe", "2026-01-05", "X"}, &out, &errOut); rc != 2 {
		t.Fatalf("bad --pull: rc=%d", rc)
	}
	if rc := run(context.Background(), []string{"integrity", "--data", "x", "20260105", "X"}, &out, &errOut); rc != 2 {
		t.Fatalf("bad day: rc=%d", rc)
	}
}

func TestCLI_SampleAndTiming(t *testing.T) {
	out := t.TempDir()
	var stdout, stderr bytes.Buffer
	rc := run(context.Background(), []string{"sample", "--data", "../../testdata/sample", "--ms", "0.003", "--out", out, "2026-01-05", "TEST"}, &stdout, &stderr)
	if rc != 0 || !strings.Contains(stdout.String(), "4 rows (0 snapshot, 4 in the window") {
		t.Fatalf("rc=%d out=%s err=%s", rc, stdout.String(), stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	rc = run(context.Background(), []string{"integrity", "--data", out, "--timing", "2026-01-05", "TEST"}, &stdout, &stderr)
	if rc != 0 || !strings.Contains(stdout.String(), "usable") || !strings.Contains(stderr.String(), "events/s") {
		t.Fatalf("rc=%d out=%s err=%s", rc, stdout.String(), stderr.String())
	}
	if strings.Contains(stdout.String(), "events/s") {
		t.Fatal("timing on stdout breaks determinism")
	}
}

func TestCLI_Empirical(t *testing.T) {
	out := t.TempDir()
	var stdout, stderr bytes.Buffer
	rc := run(context.Background(), []string{"empirical", "--data", "../../testdata/sample", "--out", out, "--min-rest", "20us", "2026-01-05", "TEST"}, &stdout, &stderr)
	if rc != 0 || !strings.Contains(stdout.String(), "empirical TEST 2026-01-05") {
		t.Fatalf("rc=%d out=%s err=%s", rc, stdout.String(), stderr.String())
	}
	for _, f := range []string{"chains", "links", "escapes", "curves", "markouts", "escape_shares", "reactions", "hidden", "matching"} {
		if _, err := os.Stat(out + "/TEST/2026-01-05/" + f + ".parquet"); err != nil {
			t.Fatal(err)
		}
	}
}

// Flags may come before the command, between the arguments or after them.
func TestCLI_FlagsAnywhere(t *testing.T) {
	for _, args := range [][]string{
		{"--data", "../../testdata/sample", "integrity", "2026-01-05", "TEST"},
		{"integrity", "--data", "../../testdata/sample", "2026-01-05", "TEST"},
		{"integrity", "2026-01-05", "TEST", "--data", "../../testdata/sample"},
		{"integrity", "2026-01-05", "--data", "../../testdata/sample", "TEST"},
	} {
		var stdout, stderr bytes.Buffer
		if rc := run(context.Background(), args, &stdout, &stderr); rc != 0 || !strings.Contains(stdout.String(), "TEST") {
			t.Fatalf("%v: rc=%d out=%s err=%s", args, rc, stdout.String(), stderr.String())
		}
	}
	var stdout, stderr bytes.Buffer
	if rc := run(context.Background(), []string{"--data", "x"}, &stdout, &stderr); rc != exitUsage {
		t.Fatalf("no command: rc=%d", rc)
	}
}

func TestCLI_Shadow(t *testing.T) {
	var stdout, stderr bytes.Buffer
	rc := run(context.Background(), []string{"shadow", "2026-01-05", "TEST", "--data", "../../testdata/sample", "--fraction", "1"}, &stdout, &stderr)
	if rc != 0 || !strings.Contains(stdout.String(), "back  (VAL-2): 0 unexplained mismatches") {
		t.Fatalf("rc=%d out=%s err=%s", rc, stdout.String(), stderr.String())
	}
}

func TestCLI_Run(t *testing.T) {
	out := t.TempDir()
	var stdout, stderr bytes.Buffer
	rc := run(context.Background(), []string{"run", "join", "2026-01-05", "TEST", "--data", "../../testdata/sample", "--out", out, "--param", "size=10"}, &stdout, &stderr)
	if rc != 0 || !strings.Contains(stdout.String(), "pessimistic") {
		t.Fatalf("rc=%d out=%s err=%s", rc, stdout.String(), stderr.String())
	}
	for _, f := range []string{"fills", "orders", "summary"} {
		if _, err := os.Stat(out + "/join/2026-01-05/" + f + ".parquet"); err != nil {
			t.Fatal(err)
		}
	}
	stdout.Reset()
	if rc := run(context.Background(), []string{"strategies"}, &stdout, &stderr); rc != 0 || !strings.Contains(stdout.String(), "join:") {
		t.Fatal(stdout.String())
	}
}
