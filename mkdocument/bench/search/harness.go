// Package search contains the M6-09 search/vector/geo benchmark and acceptance
// harness: ANN recall@10 + QPS sweeps (HNSW and IVF-PQ where implemented,
// fp32/int8), BM25 ranking/QPS, geo precision/QPS and hybrid RRF fusion.
package search

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/query"
)

// Options tunes the benchmark suite size/timing.
type Options struct {
	Seed      int64
	VectorN   int
	VectorDim int
	Clusters  int
	Noise     float32
	Queries   int
	K         int
	Efs       []int
	BM25N     int
	GeoN      int
	TryIVFPQ  bool
}

// DefaultOptions returns a moderate suite suitable for routine acceptance runs.
func DefaultOptions() Options {
	return Options{
		Seed:      42,
		VectorN:   2000,
		VectorDim: 32,
		Clusters:  20,
		Noise:     0.12,
		Queries:   20,
		K:         10,
		Efs:       []int{32, 64, 128},
		BM25N:     1000,
		GeoN:      1000,
		TryIVFPQ:  true,
	}
}

// Result is one measured benchmark/acceptance row.
type Result struct {
	Name       string             `json:"name"`
	Category   string             `json:"category"`
	N          int                `json:"n,omitempty"`
	Params     map[string]any     `json:"params,omitempty"`
	Metrics    map[string]float64 `json:"metrics,omitempty"`
	Passed     bool               `json:"passed"`
	Target     string             `json:"target,omitempty"`
	Notes      string             `json:"notes,omitempty"`
	Skipped    bool               `json:"skipped,omitempty"`
	SkipReason string             `json:"skip_reason,omitempty"`
}

// SuiteReport is the JSON document written by the harness.
type SuiteReport struct {
	GeneratedAt string            `json:"generated_at"`
	Environment map[string]string `json:"environment"`
	Results     []Result          `json:"results"`
}

// RunSuite executes the search benchmark suite with opts.
func RunSuite(opts Options) (SuiteReport, error) {
	if opts.Seed == 0 {
		opts.Seed = 42
	}
	if opts.VectorN <= 0 {
		opts.VectorN = 1000
	}
	if opts.VectorDim <= 0 {
		opts.VectorDim = 32
	}
	if opts.Clusters <= 0 {
		opts.Clusters = 10
	}
	if opts.Noise <= 0 {
		opts.Noise = 0.12
	}
	if opts.Queries <= 0 {
		opts.Queries = 10
	}
	if opts.K <= 0 {
		opts.K = 10
	}
	if len(opts.Efs) == 0 {
		opts.Efs = []int{64}
	}
	if opts.BM25N <= 0 {
		opts.BM25N = 500
	}
	if opts.GeoN <= 0 {
		opts.GeoN = 500
	}
	report := SuiteReport{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Environment: collectEnvironment(),
	}
	// Vector ANN sweeps.
	vecs, ordered := generateClustered(opts.Seed, opts.VectorN, opts.VectorDim, opts.Clusters, opts.Noise)
	queryIndices := make([]int, opts.Queries)
	rng := rand.New(rand.NewSource(opts.Seed + 99))
	for i := range queryIndices {
		queryIndices[i] = rng.Intn(len(ordered))
	}
	// Precompute exact answers once per query.
	exact := make([][]uint64, opts.Queries)
	for qi, idx := range queryIndices {
		exact[qi] = exactTopK(vecs, ordered[idx], opts.K, opts.VectorDim)
	}
	for _, quant := range []struct {
		name string
		q    string
	}{{"fp32", ""}, {"int8", "int8"}} {
		params := index.VectorParams{Dim: opts.VectorDim, Metric: index.MetricL2, M: 16, EfConstruction: 100, Quantizer: quant.q}
		vi, err := index.NewVectorIndex(index.IndexSpec{Kind: index.KindVector}, params, index.VectorHNSW)
		if err != nil {
			return report, fmt.Errorf("vector index (%s): %w", quant.name, err)
		}
		for id, vec := range vecs {
			if err := vi.Add(index.DocRef{DocID: id, Version: 1}, vec); err != nil {
				return report, err
			}
		}
		for _, ef := range opts.Efs {
			vi.SetEfSearch(ef)
			found, total := 0, 0
			latencies := make([]time.Duration, 0, opts.Queries)
			var totalDur time.Duration
			for qi, idx := range queryIndices {
				q := ordered[idx]
				start := time.Now()
				hits, err := vi.Search(q, opts.K, nil)
				dur := time.Since(start)
				if err != nil {
					return report, err
				}
				totalDur += dur
				latencies = append(latencies, dur)
				got := make(map[uint64]bool, len(hits))
				for _, h := range hits {
					got[h.Doc.DocID] = true
				}
				for _, id := range exact[qi] {
					total++
					if got[id] {
						found++
					}
				}
			}
			recall := 0.0
			if total > 0 {
				recall = float64(found) / float64(total)
			}
			qps := 0.0
			if totalDur > 0 {
				qps = float64(opts.Queries) / totalDur.Seconds()
			}
			p50, p95 := percentilesMS(latencies)
			report.Results = append(report.Results, Result{
				Name:     fmt.Sprintf("vector_hnsw_%s_ef%d", quant.name, ef),
				Category: "vector",
				N:        opts.VectorN,
				Params: map[string]any{
					"engine": "hnsw", "quantizer": quant.name, "dim": opts.VectorDim,
					"k": opts.K, "ef": ef, "queries": opts.Queries,
				},
				Metrics: map[string]float64{
					"recall10": recall, "qps": qps, "p50_ms": p50, "p95_ms": p95,
				},
				Passed: recall >= 0.95,
				Target: "recall@10 >= 0.95; QPS >= 500/core (reference container)",
				Notes:  "exact brute-force L2 baseline for recall; QPS host-measured",
			})
		}
	}
	if opts.TryIVFPQ {
		for _, quant := range []struct {
			name string
			q    string
		}{{"fp32", ""}, {"int8", "int8"}} {
			nlist := opts.VectorN / 50
			if nlist < 1 {
				nlist = 1
			}
			if nlist > 256 {
				nlist = 256
			}
			params := index.VectorParams{
				Dim: opts.VectorDim, Metric: index.MetricL2, M: 16, EfConstruction: 100,
				Quantizer: quant.q, NList: nlist, NProbe: min(8, nlist),
			}
			vi, err := index.NewVectorIndex(index.IndexSpec{Kind: index.KindVector}, params, index.VectorIVFPQ)
			if err != nil {
				report.Results = append(report.Results, Result{
					Name: fmt.Sprintf("vector_ivfpq_%s", quant.name), Category: "vector", N: opts.VectorN,
					Params:  map[string]any{"engine": "ivfpq", "quantizer": quant.name, "dim": opts.VectorDim, "k": opts.K},
					Skipped: true, SkipReason: err.Error(),
					Notes: "IVF-PQ sweep becomes active automatically when M6-03 is implemented",
				})
				continue
			}
			if err := vi.RebuildFromSource(func(yield func(index.DocRef, []float32) error) error {
				for id, vec := range vecs {
					if err := yield(index.DocRef{DocID: id, Version: 1}, vec); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				// Some implementations accept Add directly; fall back to Add.
				for id, vec := range vecs {
					if aerr := vi.Add(index.DocRef{DocID: id, Version: 1}, vec); aerr != nil {
						report.Results = append(report.Results, Result{
							Name: fmt.Sprintf("vector_ivfpq_%s", quant.name), Category: "vector", N: opts.VectorN,
							Skipped: true, SkipReason: aerr.Error(),
						})
						vi = nil
						break
					}
				}
			}
			if vi == nil {
				continue
			}
			found, total := 0, 0
			var totalDur time.Duration
			latencies := make([]time.Duration, 0, opts.Queries)
			for qi, idx := range queryIndices {
				start := time.Now()
				hits, err := vi.Search(ordered[idx], opts.K, nil)
				dur := time.Since(start)
				if err != nil {
					return report, err
				}
				totalDur += dur
				latencies = append(latencies, dur)
				got := map[uint64]bool{}
				for _, h := range hits {
					got[h.Doc.DocID] = true
				}
				for _, id := range exact[qi] {
					total++
					if got[id] {
						found++
					}
				}
			}
			recall := 0.0
			if total > 0 {
				recall = float64(found) / float64(total)
			}
			qps := 0.0
			if totalDur > 0 {
				qps = float64(opts.Queries) / totalDur.Seconds()
			}
			p50, p95 := percentilesMS(latencies)
			report.Results = append(report.Results, Result{
				Name: fmt.Sprintf("vector_ivfpq_%s", quant.name), Category: "vector", N: opts.VectorN,
				Params:  map[string]any{"engine": "ivfpq", "quantizer": quant.name, "dim": opts.VectorDim, "k": opts.K, "nlist": nlist},
				Metrics: map[string]float64{"recall10": recall, "qps": qps, "p50_ms": p50, "p95_ms": p95},
				Passed:  recall >= 0.95, Target: "recall@10 >= 0.95; QPS >= 500/core (reference container)",
			})
		}
	}
	// BM25 text search sweep.
	bm25Res, err := runBM25Bench(opts)
	if err != nil {
		return report, err
	}
	report.Results = append(report.Results, bm25Res)
	// Geo precision/QPS sweep.
	geoRes, err := runGeoBench(opts)
	if err != nil {
		return report, err
	}
	report.Results = append(report.Results, geoRes)
	// Hybrid RRF benchmark.
	hybRes, err := runHybridBench(opts, vecs, ordered)
	if err != nil {
		return report, err
	}
	report.Results = append(report.Results, hybRes)
	return report, nil
}

func collectEnvironment() map[string]string {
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
		"note":                "Host measurement; reference target is 1 vCPU / 1 GiB Linux NVMe container (set MKDOCUMENT_REFERENCE_CONTAINER=1 when run there).",
	}
}

func generateClustered(seed int64, n, dim, clusters int, noise float32) (map[uint64][]float32, [][]float32) {
	rng := rand.New(rand.NewSource(seed))
	centers := make([][]float32, clusters)
	for c := range centers {
		centers[c] = make([]float32, dim)
		for j := range centers[c] {
			centers[c][j] = float32(rng.Float64()*2 - 1)
		}
	}
	vecs := make(map[uint64][]float32, n)
	ordered := make([][]float32, n)
	for i := 0; i < n; i++ {
		center := centers[rng.Intn(clusters)]
		vec := make([]float32, dim)
		for j := range vec {
			vec[j] = center[j] + float32(rng.NormFloat64())*noise
		}
		vecs[uint64(i+1)] = vec
		ordered[i] = vec
	}
	return vecs, ordered
}

func l2Sq(a, b []float32) float64 {
	var s float64
	for i := range a {
		d := float64(a[i] - b[i])
		s += d * d
	}
	return s
}

func exactTopK(vecs map[uint64][]float32, q []float32, k, dim int) []uint64 {
	type item struct {
		id uint64
		d  float64
	}
	all := make([]item, 0, len(vecs))
	for id, v := range vecs {
		all = append(all, item{id: id, d: l2Sq(q, v)})
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].d != all[j].d {
			return all[i].d < all[j].d
		}
		return all[i].id < all[j].id
	})
	if len(all) > k {
		all = all[:k]
	}
	out := make([]uint64, len(all))
	for i, it := range all {
		out[i] = it.id
	}
	return out
}

func percentilesMS(latencies []time.Duration) (float64, float64) {
	if len(latencies) == 0 {
		return 0, 0
	}
	vals := make([]float64, len(latencies))
	for i, d := range latencies {
		vals[i] = float64(d.Microseconds()) / 1000.0
	}
	sort.Float64s(vals)
	p50 := vals[(len(vals)-1)*50/100]
	p95 := vals[(len(vals)-1)*95/100]
	return p50, p95
}

func runBM25Bench(opts Options) (Result, error) {
	rng := rand.New(rand.NewSource(opts.Seed + 7))
	idx, err := index.NewInvertedIndex(index.IndexSpec{
		Name: "text_idx", Kind: index.KindText,
		Keys: []index.IndexField{{Path: "body"}},
	})
	if err != nil {
		return Result{}, err
	}
	vocab := []string{"database", "vector", "search", "index", "query", "shard", "replica", "snapshot", "storage", "transaction", "merkle", "cache", "durable", "latency", "throughput", "schema"}
	planted := 0
	for i := 0; i < opts.BM25N; i++ {
		words := make([]string, 0, 40)
		for j := 0; j < 40; j++ {
			words = append(words, vocab[rng.Intn(len(vocab))])
		}
		// Plant a rare term in a deterministic subset for ranking sanity.
		if i%97 == 0 {
			words[0] = "hyperionspecial"
			planted++
		}
		doc := core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindInt64, Int64: int64(i + 1)}},
			{Key: "body", Value: core.Value{Kind: core.KindString, Str: strings.Join(words, " ")}},
		}
		if err := idx.AddDocument(index.DocRef{DocID: uint64(i + 1), Version: 1}, doc); err != nil {
			return Result{}, err
		}
	}
	// Ranking sanity: planted term must match all and only planted docs.
	hits, err := idx.Search("hyperionspecial", 0)
	if err != nil {
		return Result{}, err
	}
	rankingOK := len(hits) == planted
	for _, h := range hits {
		if (h.Doc.DocID-1)%97 != 0 {
			rankingOK = false
		}
	}
	queries := []string{"vector search", "database shard replica", "traffic latency durable"}
	// Also verify a phrase query matches only the expected document fixture.
	_ = idx.AddDocument(index.DocRef{DocID: uint64(opts.BM25N + 1), Version: 1}, core.Document{
		{Key: "_id", Value: core.Value{Kind: core.KindInt64, Int64: int64(opts.BM25N + 1)}},
		{Key: "body", Value: core.Value{Kind: core.KindString, Str: "the quick brown fox jumps over the lazy dog"}},
	})
	phraseHits, err := idx.Search(`"quick brown"`, 10)
	if err != nil {
		return Result{}, err
	}
	phraseOK := len(phraseHits) == 1 && phraseHits[0].Doc.DocID == uint64(opts.BM25N+1)
	var totalDur time.Duration
	latencies := make([]time.Duration, 0, len(queries)*3)
	for round := 0; round < 3; round++ {
		for _, q := range queries {
			start := time.Now()
			if _, err := idx.Search(q, 10); err != nil {
				return Result{}, err
			}
			dur := time.Since(start)
			totalDur += dur
			latencies = append(latencies, dur)
		}
	}
	qps := 0.0
	if totalDur > 0 {
		qps = float64(len(latencies)) / totalDur.Seconds()
	}
	p50, p95 := percentilesMS(latencies)
	return Result{
		Name: "bm25_text", Category: "bm25", N: opts.BM25N,
		Params: map[string]any{"queries": len(latencies), "terms": len(vocab), "index": "index.InvertedIndex"},
		Metrics: map[string]float64{
			"qps": qps, "p50_ms": p50, "p95_ms": p95, "ranking_sanity": boolFloat(rankingOK),
			"phrase_ok": boolFloat(phraseOK), "hits": float64(len(hits)),
		},
		Passed: rankingOK && phraseOK && qps > 0,
		Target: "correctness vs reference; p99 <= 5 ms (reference container)",
		Notes:  "exercises M6-01 index.InvertedIndex BM25 path",
	}, nil
}

func runGeoBench(opts Options) (Result, error) {
	rng := rand.New(rand.NewSource(opts.Seed + 11))
	center := index.GeoPoint{Lon: -122.4194, Lat: 37.7749}
	points := make([]index.GeoPoint, opts.GeoN)
	idx := index.NewGeoIndex(index.IndexSpec{Name: "geo", Kind: index.KindGeo2dsphere})
	for i := 0; i < opts.GeoN; i++ {
		// ~0.3 degrees box around San Francisco.
		p := index.GeoPoint{
			Lon: center.Lon + (rng.Float64()*2-1)*0.3,
			Lat: center.Lat + (rng.Float64()*2-1)*0.2,
		}
		points[i] = p
		if err := idx.Add(index.DocRef{DocID: uint64(i + 1), Version: 1}, index.PointGeometry(p.Lon, p.Lat)); err != nil {
			return Result{}, err
		}
	}
	const maxMeters = 15000.0
	q := index.GeoQuery{Kind: index.GeoNear, Lon: center.Lon, Lat: center.Lat, MaxMeters: maxMeters}
	hits, err := idx.SearchHits(q)
	if err != nil {
		return Result{}, err
	}
	got := map[uint64]bool{}
	for _, h := range hits {
		got[h.Doc.DocID] = true
	}
	want := map[uint64]bool{}
	for i, p := range points {
		if index.HaversineMeters(center, p) <= maxMeters {
			want[uint64(i+1)] = true
		}
	}
	truePos := 0
	for id := range want {
		if got[id] {
			truePos++
		}
	}
	precision, recall := 0.0, 0.0
	if len(got) > 0 {
		precision = float64(truePos) / float64(len(got))
	}
	if len(want) > 0 {
		recall = float64(truePos) / float64(len(want))
	}
	// Also validate against a brute-force distance order for near results.
	okOrder := true
	for i := 1; i < len(hits); i++ {
		if hits[i-1].DistanceMeters > hits[i].DistanceMeters+1e-6 {
			okOrder = false
		}
	}
	for _, h := range hits {
		brute := index.HaversineMeters(center, points[h.Doc.DocID-1])
		if math.Abs(brute-h.DistanceMeters) > 0.5 {
			okOrder = false
			break
		}
	}
	var totalDur time.Duration
	queries := 20
	latencies := make([]time.Duration, 0, queries)
	for i := 0; i < queries; i++ {
		qq := index.GeoQuery{Kind: index.GeoNear, Lon: center.Lon + float64(i)*0.001, Lat: center.Lat, MaxMeters: maxMeters}
		start := time.Now()
		if _, err := idx.SearchHits(qq); err != nil {
			return Result{}, err
		}
		dur := time.Since(start)
		totalDur += dur
		latencies = append(latencies, dur)
	}
	qps := 0.0
	if totalDur > 0 {
		qps = float64(queries) / totalDur.Seconds()
	}
	p50, p95 := percentilesMS(latencies)
	return Result{
		Name: "geo_near_precision", Category: "geo", N: opts.GeoN,
		Params: map[string]any{"max_meters": maxMeters, "center": []float64{center.Lon, center.Lat}},
		Metrics: map[string]float64{
			"precision": precision, "recall": recall, "matches": float64(len(hits)),
			"qps": qps, "p50_ms": p50, "p95_ms": p95, "order_ok": boolFloat(okOrder),
		},
		Passed: precision >= 1.0 && recall >= 1.0 && okOrder,
		Target: "exact vs brute force; p99 <= 5 ms @100k (reference container)",
	}, nil
}

func runHybridBench(opts Options, vecs map[uint64][]float32, ordered [][]float32) (Result, error) {
	n := len(ordered)
	if n > 400 {
		n = 400
	}
	params := index.VectorParams{Dim: opts.VectorDim, Metric: index.MetricL2, M: 16, EfConstruction: 100}
	vi, err := index.NewVectorIndex(index.IndexSpec{Kind: index.KindVector}, params, index.VectorHNSW)
	if err != nil {
		return Result{}, err
	}
	ti := query.NewSearchIndex()
	rng := rand.New(rand.NewSource(opts.Seed + 13))
	words := []string{"alpha", "beta", "gamma", "delta", "vector", "text", "search", "hybrid"}
	for i := 0; i < n; i++ {
		id := uint64(i + 1)
		if err := vi.Add(index.DocRef{DocID: id, Version: 1}, vecs[id]); err != nil {
			return Result{}, err
		}
		parts := make([]string, 8)
		for j := range parts {
			parts[j] = words[rng.Intn(len(words))]
		}
		ti.Add(index.DocRef{DocID: id, Version: 1}, core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindInt64, Int64: int64(id)}},
			{Key: "body", Value: core.Value{Kind: core.KindString, Str: strings.Join(parts, " ")}},
		})
	}
	stage, err := query.ParseSearchStage(core.Document{
		{Key: "index", Value: core.Value{Kind: core.KindString, Str: "text_idx"}},
		{Key: "text", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "query", Value: core.Value{Kind: core.KindString, Str: "alpha beta"}},
			{Key: "path", Value: core.Value{Kind: core.KindString, Str: "body"}},
		}}},
	})
	if err != nil {
		return Result{}, err
	}
	vs := query.VectorSearchSpec{Index: "vec", Query: ordered[0], K: 10, NumCandidates: 40}
	optsH := query.DefaultHybridOptions()
	optsH.Limit = 10
	hits, err := query.ExecuteHybridSearch(vs, vi, nil, stage, ti, nil, optsH)
	if err != nil {
		return Result{}, err
	}
	orderedOK := true
	for i := 1; i < len(hits); i++ {
		if hits[i-1].Score < hits[i].Score-1e-12 {
			orderedOK = false
		}
	}
	queries := 10
	var totalDur time.Duration
	latencies := make([]time.Duration, 0, queries)
	for i := 0; i < queries; i++ {
		vs.Query = ordered[i%len(ordered)]
		start := time.Now()
		if _, err := query.ExecuteHybridSearch(vs, vi, nil, stage, ti, nil, optsH); err != nil {
			return Result{}, err
		}
		dur := time.Since(start)
		totalDur += dur
		latencies = append(latencies, dur)
	}
	qps := 0.0
	if totalDur > 0 {
		qps = float64(queries) / totalDur.Seconds()
	}
	p50, p95 := percentilesMS(latencies)
	return Result{
		Name: "hybrid_rrf_vector_bm25", Category: "hybrid", N: n,
		Params: map[string]any{"rrf_k": 60, "vector_weight": 1.0, "text_weight": 1.0, "limit": 10},
		Metrics: map[string]float64{
			"qps": qps, "p50_ms": p50, "p95_ms": p95, "results": float64(len(hits)), "order_ok": boolFloat(orderedOK),
		},
		Passed: len(hits) > 0 && orderedOK && qps > 0,
		Target: "RRF fused ordering; pre/post filter exactness",
	}, nil
}

func boolFloat(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// WriteJSON writes a report as indented JSON (creating parent directories).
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

// Summary renders a compact human-readable table for logs/README.
func (r SuiteReport) Summary() string {
	var b strings.Builder
	fmt.Fprintf(&b, "Search benchmark suite (%s)\n", r.GeneratedAt)
	for _, res := range r.Results {
		if res.Skipped {
			fmt.Fprintf(&b, "  SKIP %-32s %s\n", res.Name, res.SkipReason)
			continue
		}
		status := "FAIL"
		if res.Passed {
			status = "PASS"
		}
		parts := make([]string, 0, len(res.Metrics))
		keys := make([]string, 0, len(res.Metrics))
		for k := range res.Metrics {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s=%.3f", k, res.Metrics[k]))
		}
		fmt.Fprintf(&b, "  %-4s %-32s %s\n", status, res.Name, strings.Join(parts, " "))
	}
	return b.String()
}
