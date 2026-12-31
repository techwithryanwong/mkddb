package sync

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func suiteOptions() Options {
	opts := DefaultOptions()
	if os.Getenv("MKDOCUMENT_SYNC_FULL") == "1" {
		opts = FullOptions()
	}
	if os.Getenv("MKDOCUMENT_SYNC_GATE") == "1" {
		opts.GateTargets = true
	}
	if testing.Short() {
		opts.PullN = 256
		opts.PushN = 64
		opts.BootstrapN = 400
		opts.OutboxN = 256
		opts.MergeN = 600
		opts.StreamN = 8
		opts.Runs = 3
	}
	return opts
}

func TestSyncAcceptanceSuite(t *testing.T) {
	report, err := RunSuite(suiteOptions())
	if err != nil {
		t.Fatalf("RunSuite: %v", err)
	}
	if len(report.Results) == 0 {
		t.Fatal("empty benchmark report")
	}
	want := map[string]bool{
		"pull_batch": false, "push_batch": false, "push_conflict_rebase": false,
		"bootstrap": false, "idempotency_replay": false, "outbox_flush_cache": false,
		"sharded_scope_merge": false, "live_stream": false,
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
	if report.Sync.OutboxDepth <= 0 {
		t.Errorf("outbox depth not reported: %+v", report.Sync)
	}
	if report.Sync.ConflictsByPolicy["reject"] <= 0 {
		t.Errorf("conflict count not reported: %+v", report.Sync)
	}
	if report.Sync.IdempotencyHitRate < 1 {
		t.Errorf("idempotency hit rate = %v", report.Sync.IdempotencyHitRate)
	}
	if report.Environment["go_version"] == "" || report.Environment["goos"] == "" {
		t.Errorf("environment metadata incomplete: %+v", report.Environment)
	}
	path := filepath.Join(t.TempDir(), "results.json")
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
	if !strings.Contains(sum, "PASS") || !strings.Contains(sum, "pull_batch") {
		t.Fatalf("summary = %q", sum)
	}
	t.Log(sum)
}

func TestGenerateSyncBaselineResults(t *testing.T) {
	if os.Getenv("MKDOCUMENT_BENCH_WRITE") != "1" {
		t.Skip("set MKDOCUMENT_BENCH_WRITE=1 to regenerate bench/results/sync-baseline.json")
	}
	opts := suiteOptions()
	report, err := RunSuite(opts)
	if err != nil {
		t.Fatalf("RunSuite: %v", err)
	}
	out := os.Getenv("MKDOCUMENT_BENCH_OUT")
	if out == "" {
		out = filepath.Join("..", "results", "sync-baseline.json")
	}
	if err := report.WriteJSON(out); err != nil {
		t.Fatalf("write baseline: %v", err)
	}
	t.Log(report.Summary())
}

func BenchmarkSyncPullBatch(b *testing.B) {
	opts := DefaultOptions()
	opts.Runs = 1
	srv, err := newBenchServer()
	if err != nil {
		b.Fatal(err)
	}
	scope := benchScope()
	if err := insertDocs(srv, scope, opts.PullN, opts.DocBytes, "p"); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := measurePull(Options{PullN: opts.PullN, DocBytes: opts.DocBytes, Runs: 1}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSyncPushBatch(b *testing.B) {
	opts := DefaultOptions()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := measurePush(Options{PushN: opts.PushN, DocBytes: opts.DocBytes, Runs: 1}, 0, "push_batch", "", targetPushP95MS); err != nil {
			b.Fatal(err)
		}
	}
}
