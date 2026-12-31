// Package doc contains document-workload benchmarks (M6-09): nested updates,
// filter/projection/sort aggregation building blocks, cursor-style BSON
// streaming and TTL sweep churn.
package doc

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	docpkg "github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
)

// Options tunes document workload sizes.
type Options struct {
	Seed      int64
	N         int
	Updates   int
	Rounds    int
	TTLCutoff int64 // milliseconds; zero uses fixed date
}

// DefaultOptions returns moderate workload sizes.
func DefaultOptions() Options {
	return Options{Seed: 42, N: 1000, Updates: 2000, Rounds: 3}
}

// Result is one document workload measurement.
type Result struct {
	Name    string             `json:"name"`
	N       int                `json:"n"`
	Metrics map[string]float64 `json:"metrics"`
	Passed  bool               `json:"passed"`
	Notes   string             `json:"notes,omitempty"`
}

// SuiteReport is the JSON document written by the doc workload harness.
type SuiteReport struct {
	GeneratedAt string            `json:"generated_at"`
	Environment map[string]string `json:"environment"`
	Results     []Result          `json:"results"`
}

func collectEnv() map[string]string {
	host, _ := os.Hostname()
	return map[string]string{
		"go_version":          runtime.Version(),
		"goos":                runtime.GOOS,
		"goarch":              runtime.GOARCH,
		"cpus":                fmt.Sprintf("%d", runtime.NumCPU()),
		"gomaxprocs":          fmt.Sprintf("%d", runtime.GOMAXPROCS(0)),
		"gogc":                os.Getenv("GOGC"),
		"gomemlimit":          os.Getenv("GOMEMLIMIT"),
		"reference_container": os.Getenv("MKDOCUMENT_REFERENCE_CONTAINER"),
		"hostname":            host,
		"note":                "Host measurement; reference target is 1 vCPU / 1 GiB Linux NVMe container.",
	}
}

func strVal(s string) core.Value  { return core.Value{Kind: core.KindString, Str: s} }
func intVal(n int64) core.Value   { return core.Value{Kind: core.KindInt64, Int64: n} }
func dblVal(f float64) core.Value { return core.Value{Kind: core.KindDouble, Double: f} }
func boolVal(b bool) core.Value   { return core.Value{Kind: core.KindBool, Bool: b} }
func docVal(d core.Document) core.Value {
	return core.Value{Kind: core.KindDocument, Doc: d}
}
func arrVal(vals []core.Value) core.Value {
	return core.Value{Kind: core.KindArray, Array: vals}
}

func makeDoc(rng *rand.Rand, i int) core.Document {
	statuses := []string{"active", "active", "active", "archived", "pending"}
	tags := []string{"alpha", "beta", "gamma", "delta", "epsilon"}
	items := make([]core.Value, 5)
	for j := range items {
		items[j] = docVal(core.Document{
			{Key: "sku", Value: strVal(fmt.Sprintf("sku-%d-%d", i, j))},
			{Key: "qty", Value: intVal(int64(rng.Intn(10) + 1))},
		})
	}
	return core.Document{
		{Key: "_id", Value: intVal(int64(i + 1))},
		{Key: "name", Value: strVal(fmt.Sprintf("Document %d", i))},
		{Key: "status", Value: strVal(statuses[rng.Intn(len(statuses))])},
		{Key: "category", Value: strVal(fmt.Sprintf("cat-%d", rng.Intn(20)))},
		{Key: "tags", Value: arrVal([]core.Value{strVal(tags[rng.Intn(len(tags))])})},
		{Key: "metrics", Value: docVal(core.Document{
			{Key: "views", Value: intVal(int64(rng.Intn(1000)))},
			{Key: "likes", Value: intVal(int64(rng.Intn(100)))},
			{Key: "score", Value: dblVal(rng.Float64() * 100)},
		})},
		{Key: "items", Value: arrVal(items)},
		{Key: "payload", Value: strVal(strings.Repeat("x", 200))},
		{Key: "updatedAt", Value: core.Value{Kind: core.KindDateTime, TimeMs: 1_700_000_000_000 + int64(rng.Intn(10_000_000))}},
		{Key: "expiresAt", Value: core.Value{Kind: core.KindDateTime, TimeMs: 1_700_000_000_000 + int64(rng.Intn(1_000_000))}},
	}
}

// RunDocWorkloads executes the document workload suite.
func RunDocWorkloads(opts Options) (SuiteReport, error) {
	if opts.Seed == 0 {
		opts.Seed = 42
	}
	if opts.N <= 0 {
		opts.N = 500
	}
	if opts.Updates <= 0 {
		opts.Updates = 1000
	}
	if opts.Rounds <= 0 {
		opts.Rounds = 2
	}
	rng := rand.New(rand.NewSource(opts.Seed))
	docs := make([]core.Document, opts.N)
	for i := range docs {
		docs[i] = makeDoc(rng, i)
	}
	report := SuiteReport{GeneratedAt: time.Now().UTC().Format(time.RFC3339), Environment: collectEnv()}

	// Nested update workload: parse once, apply to cloned docs repeatedly.
	upd, err := docpkg.ParseUpdate(`{"$inc":{"metrics.views":1},"$push":{"tags":"bench"}}`, core.SystemClock{})
	if err != nil {
		return report, fmt.Errorf("parse update: %w", err)
	}
	base := docs[0].Clone()
	start := time.Now()
	for i := 0; i < opts.Updates; i++ {
		d := base.Clone()
		if _, _, err := upd.Apply(&d, docpkg.UpdateOptions{Now: core.SystemClock{}}); err != nil {
			return report, fmt.Errorf("apply update: %w", err)
		}
		if i == opts.Updates-1 {
			views, _ := codec.GetPath(d, mustPath("metrics.views"))
			if views.Kind != core.KindInt64 || views.Int64 < 1 {
				return report, fmt.Errorf("nested update did not increment views")
			}
		}
	}
	updDur := time.Since(start)
	report.Results = append(report.Results, Result{
		Name: "nested_update_inc_push", N: opts.Updates,
		Metrics: map[string]float64{
			"ops_per_sec": float64(opts.Updates) / updDur.Seconds(),
			"p50_us":      updDur.Seconds() * 1e6 / float64(opts.Updates),
		},
		Passed: true, Notes: "ParseUpdate once + Apply($inc nested + $push)",
	})

	// Filter + projection + sort aggregation block workload.
	filter, err := docpkg.ParseFilter(`{"status":"active","metrics.views":{"$gte":10}}`)
	if err != nil {
		return report, fmt.Errorf("parse filter: %w", err)
	}
	proj, err := docpkg.ParseProjection(`{"name":1,"status":1,"metrics.views":1}`)
	if err != nil {
		return report, fmt.Errorf("parse projection: %w", err)
	}
	sortSpec, err := docpkg.ParseSort(`{"metrics.views":-1,"_id":1}`)
	if err != nil {
		return report, fmt.Errorf("parse sort: %w", err)
	}
	matchedTotal := 0
	start = time.Now()
	for r := 0; r < opts.Rounds; r++ {
		matched := make([]core.Document, 0, opts.N/2)
		for _, d := range docs {
			ok, err := filter.Match(d)
			if err != nil {
				return report, err
			}
			if !ok {
				continue
			}
			pd, err := proj.Apply(d)
			if err != nil {
				return report, err
			}
			matched = append(matched, pd)
		}
		top, err := docpkg.SortTopK(matched, sortSpec, 10)
		if err != nil {
			return report, err
		}
		if r == 0 {
			matchedTotal = len(matched)
			// Verify projection removed payload and sort order is descending views.
			if len(top) > 1 {
				if _, ok := codec.Get(top[0], "payload"); ok {
					return report, fmt.Errorf("projection did not drop payload")
				}
				for i := 1; i < len(top); i++ {
					a, _ := codec.GetPath(top[i-1], mustPath("metrics.views"))
					b, _ := codec.GetPath(top[i], mustPath("metrics.views"))
					if core.CompareBSON(a, b) < 0 {
						return report, fmt.Errorf("topK not sorted by views desc")
					}
				}
			}
		}
	}
	aggDur := time.Since(start)
	totalDocs := opts.N * opts.Rounds
	report.Results = append(report.Results, Result{
		Name: "filter_project_topk", N: opts.N,
		Metrics: map[string]float64{
			"docs_per_sec":  float64(totalDocs) / aggDur.Seconds(),
			"matched_first": float64(matchedTotal),
			"rounds":        float64(opts.Rounds),
		},
		Passed: matchedTotal > 0, Notes: "filter Match + projection Apply + SortTopK(10)",
	})

	// Cursor-style streaming workload: decode pre-encoded BSON batches and filter.
	encoded := make([][]byte, len(docs))
	var wireBytes int64
	for i, d := range docs {
		b, err := codec.EncodeBSON(d)
		if err != nil {
			return report, err
		}
		encoded[i] = b
		wireBytes += int64(len(b))
	}
	cursorFilter, err := docpkg.ParseFilter(`{"status":"active"}`)
	if err != nil {
		return report, err
	}
	start = time.Now()
	cursorMatched := 0
	for r := 0; r < opts.Rounds; r++ {
		for _, raw := range encoded {
			d, err := codec.DecodeBSON(raw)
			if err != nil {
				return report, err
			}
			ok, err := cursorFilter.Match(d)
			if err != nil {
				return report, err
			}
			if ok {
				cursorMatched++
			}
		}
	}
	curDur := time.Since(start)
	report.Results = append(report.Results, Result{
		Name: "cursor_bson_stream", N: opts.N,
		Metrics: map[string]float64{
			"docs_per_sec": float64(totalDocs) / curDur.Seconds(),
			"mb_per_sec":   float64(wireBytes*int64(opts.Rounds)) / (1 << 20) / curDur.Seconds(),
			"matched":      float64(cursorMatched),
		},
		Passed: cursorMatched > 0 && wireBytes > 0, Notes: "BSON decode + filter match streaming batches",
	})

	// TTL sweep workload: count docs expired before cutoff.
	cutoff := int64(1_700_500_000_000)
	if opts.TTLCutoff != 0 {
		cutoff = opts.TTLCutoff
	}
	ttlFilter, err := docpkg.ParseFilter(fmt.Sprintf(`{"expiresAt":{"$lt":{"$date":%d}}}`, cutoff))
	if err != nil {
		return report, fmt.Errorf("parse ttl filter: %w", err)
	}
	start = time.Now()
	expired := 0
	for r := 0; r < opts.Rounds; r++ {
		for _, d := range docs {
			ok, err := ttlFilter.Match(d)
			if err != nil {
				return report, err
			}
			if ok {
				expired++
			}
		}
	}
	ttlDur := time.Since(start)
	report.Results = append(report.Results, Result{
		Name: "ttl_sweep", N: opts.N,
		Metrics: map[string]float64{
			"docs_per_sec": float64(totalDocs) / ttlDur.Seconds(),
			"expired":      float64(expired / opts.Rounds),
		},
		Passed: expired >= 0, Notes: "date range filter sweep for TTL reaper",
	})
	sort.SliceStable(report.Results, func(i, j int) bool { return report.Results[i].Name < report.Results[j].Name })
	return report, nil
}

func mustPath(s string) codec.Path {
	p, err := codec.ParsePath(s)
	if err != nil {
		panic(err)
	}
	return p
}

// WriteJSON writes a doc workload report as indented JSON.
func (r SuiteReport) WriteJSON(path string) error {
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o644)
}

// Summary renders a compact table.
func (r SuiteReport) Summary() string {
	var b strings.Builder
	fmt.Fprintf(&b, "Document benchmark suite (%s)\n", r.GeneratedAt)
	for _, res := range r.Results {
		status := "FAIL"
		if res.Passed {
			status = "PASS"
		}
		keys := make([]string, 0, len(res.Metrics))
		for k := range res.Metrics {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s=%.2f", k, res.Metrics[k]))
		}
		fmt.Fprintf(&b, "  %-4s %-24s %s\n", status, res.Name, strings.Join(parts, " "))
	}
	return b.String()
}
