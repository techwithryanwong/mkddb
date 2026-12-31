package doc

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	docpkg "github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
)

func TestDocWorkloadsAcceptance(t *testing.T) {
	opts := DefaultOptions()
	opts.N = 300
	opts.Updates = 300
	opts.Rounds = 2
	report, err := RunDocWorkloads(opts)
	if err != nil {
		t.Fatalf("RunDocWorkloads: %v", err)
	}
	if len(report.Results) != 4 {
		t.Fatalf("results = %d want 4", len(report.Results))
	}
	names := map[string]bool{}
	for _, res := range report.Results {
		names[res.Name] = true
		if !res.Passed {
			t.Errorf("workload %s failed: %+v", res.Name, res)
		}
		if len(res.Metrics) == 0 {
			t.Errorf("workload %s has no metrics", res.Name)
		}
		for k, v := range res.Metrics {
			if strings.HasSuffix(k, "_per_sec") && v <= 0 {
				t.Errorf("workload %s metric %s = %v", res.Name, k, v)
			}
		}
	}
	for _, want := range []string{"nested_update_inc_push", "filter_project_topk", "cursor_bson_stream", "ttl_sweep"} {
		if !names[want] {
			t.Errorf("missing workload %s", want)
		}
	}
	if report.Environment["go_version"] == "" || report.Environment["goos"] == "" {
		t.Errorf("missing environment metadata")
	}
	path := filepath.Join(t.TempDir(), "doc-results.json")
	if err := report.WriteJSON(path); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var decoded SuiteReport
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("decode doc JSON: %v", err)
	}
	if len(decoded.Results) != len(report.Results) {
		t.Fatalf("roundtrip results mismatch")
	}
	sum := report.Summary()
	if !strings.Contains(sum, "PASS") || !strings.Contains(sum, "nested_update") {
		t.Fatalf("summary = %q", sum)
	}
	t.Log(sum)
}

func TestGenerateDocBaselineResults(t *testing.T) {
	if os.Getenv("MKDOCUMENT_BENCH_WRITE") != "1" {
		t.Skip("set MKDOCUMENT_BENCH_WRITE=1 to regenerate bench/results/doc-baseline.json")
	}
	opts := DefaultOptions()
	opts.N = 5000
	opts.Updates = 20000
	opts.Rounds = 5
	report, err := RunDocWorkloads(opts)
	if err != nil {
		t.Fatal(err)
	}
	out := filepath.Join("..", "results", "doc-baseline.json")
	if envOut := os.Getenv("MKDOCUMENT_BENCH_OUT"); envOut != "" {
		out = envOut
	}
	if err := report.WriteJSON(out); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote %s\n%s", out, report.Summary())
}

// --- benchmarks ---

func BenchmarkNestedUpdate(b *testing.B) {
	upd, err := docpkg.ParseUpdate(`{"$inc":{"metrics.views":1},"$push":{"tags":"bench"}}`, core.SystemClock{})
	if err != nil {
		b.Fatal(err)
	}
	orig := makeDoc(newTestRand(1), 1)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d := orig.Clone()
		if _, _, err := upd.Apply(&d, docpkg.UpdateOptions{Now: core.SystemClock{}}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFilterProjectTopK(b *testing.B) {
	filter, err := docpkg.ParseFilter(`{"status":"active","metrics.views":{"$gte":10}}`)
	if err != nil {
		b.Fatal(err)
	}
	proj, err := docpkg.ParseProjection(`{"name":1,"status":1,"metrics.views":1}`)
	if err != nil {
		b.Fatal(err)
	}
	sortSpec, err := docpkg.ParseSort(`{"metrics.views":-1,"_id":1}`)
	if err != nil {
		b.Fatal(err)
	}
	rng := newTestRand(2)
	docs := make([]core.Document, 1000)
	for i := range docs {
		docs[i] = makeDoc(rng, i)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		matched := make([]core.Document, 0, len(docs)/2)
		for _, d := range docs {
			ok, err := filter.Match(d)
			if err != nil {
				b.Fatal(err)
			}
			if !ok {
				continue
			}
			pd, err := proj.Apply(d)
			if err != nil {
				b.Fatal(err)
			}
			matched = append(matched, pd)
		}
		if _, err := docpkg.SortTopK(matched, sortSpec, 10); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBSONStreaming(b *testing.B) {
	rng := newTestRand(3)
	docs := make([]core.Document, 500)
	raws := make([][]byte, len(docs))
	for i := range docs {
		docs[i] = makeDoc(rng, i)
		raw, err := codec.EncodeBSON(docs[i])
		if err != nil {
			b.Fatal(err)
		}
		raws[i] = raw
	}
	filter, err := docpkg.ParseFilter(`{"status":"active"}`)
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, raw := range raws {
			d, err := codec.DecodeBSON(raw)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := filter.Match(d); err != nil {
				b.Fatal(err)
			}
		}
	}
}
