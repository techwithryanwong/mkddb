package ts

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestTSAcceptanceSuite(t *testing.T) {
	opts := DefaultOptions()
	if testing.Short() {
		opts.Points = 500
		opts.WarmDocs = 64
		opts.ColdBlocks = 4
		opts.RangeRuns = 2
		opts.Runs = 1
	}
	report, err := RunSuite(opts)
	if err != nil {
		t.Fatalf("RunSuite: %v", err)
	}
	if len(report.Results) == 0 {
		t.Fatal("empty benchmark report")
	}
	want := map[string]bool{
		"ts_ingest":          false,
		"ts_range_query":     false,
		"ts_retention_proof": false,
		"warm_block_write":   false,
		"warm_block_read":    false,
		"cold_upload":        false,
		"cold_download":      false,
	}
	for _, res := range report.Results {
		if _, ok := want[res.Name]; ok {
			want[res.Name] = true
		}
		if !res.Passed {
			t.Errorf("result %s failed: %+v", res.Name, res)
		}
	}
	for name, seen := range want {
		if !seen {
			t.Errorf("missing benchmark %q", name)
		}
	}
	if report.Environment["go_version"] == "" || report.Environment["goos"] == "" {
		t.Errorf("environment metadata incomplete: %+v", report.Environment)
	}
	path := filepath.Join(t.TempDir(), "ts-results.json")
	if err := report.WriteJSON(path); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var decoded SuiteReport
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("decode results JSON: %v", err)
	}
	if len(decoded.Results) != len(report.Results) {
		t.Fatalf("round-trip results = %d want %d", len(decoded.Results), len(report.Results))
	}
	sum := report.Summary()
	if !strings.Contains(sum, "PASS") || !strings.Contains(sum, "ts_ingest") {
		t.Fatalf("summary = %q", sum)
	}
	t.Log(sum)
}

func TestGenerateTSBaselineResults(t *testing.T) {
	if os.Getenv("MKDOCUMENT_BENCH_WRITE") != "1" {
		t.Skip("set MKDOCUMENT_BENCH_WRITE=1 to regenerate bench/results/ts-baseline.json")
	}
	opts := FullOptions()
	report, err := RunSuite(opts)
	if err != nil {
		t.Fatal(err)
	}
	out := filepath.Join("..", "results", "ts-baseline.json")
	if envOut := os.Getenv("MKDOCUMENT_BENCH_OUT"); envOut != "" {
		out = envOut
	}
	if err := report.WriteJSON(out); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote %s\n%s", out, report.Summary())
}

// --- benchmarks ---

func BenchmarkTSIngest(b *testing.B) {
	opts := DefaultOptions()
	opts.Points = 1000
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		report, err := RunSuite(Options{Seed: opts.Seed, Points: opts.Points, RangeRuns: 1, WarmDocs: 1, ColdBlocks: 1, ColdBytes: 1024, WarmBytes: 1024, Runs: 1})
		if err != nil {
			b.Fatal(err)
		}
		_ = report
	}
}

func BenchmarkWarmBlock(b *testing.B) {
	opts := DefaultOptions()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		report, err := RunSuite(Options{Seed: opts.Seed, Points: 10, RangeRuns: 1, WarmDocs: opts.WarmDocs, WarmBytes: opts.WarmBytes, ColdBlocks: 1, ColdBytes: 1024, Runs: 1})
		if err != nil {
			b.Fatal(err)
		}
		_ = report
	}
}

func BenchmarkColdTier(b *testing.B) {
	opts := DefaultOptions()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		report, err := RunSuite(Options{Seed: opts.Seed, Points: 10, RangeRuns: 1, WarmDocs: 1, WarmBytes: 1024, ColdBlocks: opts.ColdBlocks, ColdBytes: opts.ColdBytes, Runs: 1})
		if err != nil {
			b.Fatal(err)
		}
		_ = report
	}
}
