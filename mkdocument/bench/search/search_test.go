package search

import (
	"encoding/json"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/query"
)

func TestSearchAcceptanceSuite(t *testing.T) {
	if testing.Short() {
		t.Log("running reduced search acceptance suite in -short mode")
	}
	opts := Options{
		Seed:      7,
		VectorN:   800,
		VectorDim: 32,
		Clusters:  16,
		Noise:     0.12,
		Queries:   20,
		K:         10,
		Efs:       []int{32, 64, 128},
		BM25N:     400,
		GeoN:      300,
		TryIVFPQ:  true,
	}
	report, err := RunSuite(opts)
	if err != nil {
		t.Fatalf("RunSuite: %v", err)
	}
	if len(report.Results) == 0 {
		t.Fatal("empty benchmark report")
	}
	cats := map[string]bool{}
	var vectorChecked int
	for _, res := range report.Results {
		cats[res.Category] = true
		if res.Skipped {
			continue
		}
		if !res.Passed {
			t.Errorf("result %s failed: %+v", res.Name, res)
		}
		if res.Category == "vector" && strings.HasPrefix(res.Name, "vector_hnsw_") {
			vectorChecked++
			recall := res.Metrics["recall10"]
			if recall < 0.95 {
				t.Errorf("%s recall@10 = %.4f < 0.95", res.Name, recall)
			}
			if res.Metrics["qps"] <= 0 || res.Metrics["p50_ms"] <= 0 {
				t.Errorf("%s missing QPS/latency metrics: %+v", res.Name, res.Metrics)
			}
		}
		if res.Category == "geo" {
			if res.Metrics["precision"] != 1 || res.Metrics["recall"] != 1 || res.Metrics["order_ok"] != 1 {
				t.Errorf("geo precision failed: %+v", res.Metrics)
			}
		}
		if res.Category == "bm25" || res.Category == "hybrid" {
			if res.Metrics["qps"] <= 0 {
				t.Errorf("%s missing qps: %+v", res.Name, res.Metrics)
			}
		}
	}
	if vectorChecked < 2 {
		t.Fatalf("expected fp32/int8 HNSW results, got %d", vectorChecked)
	}
	for _, cat := range []string{"vector", "bm25", "geo", "hybrid"} {
		if !cats[cat] {
			t.Errorf("missing benchmark category %q", cat)
		}
	}
	if report.Environment["go_version"] == "" || report.Environment["goos"] == "" {
		t.Errorf("environment metadata incomplete: %+v", report.Environment)
	}
	// JSON round-trip and summary.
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
	if !strings.Contains(sum, "PASS") || !strings.Contains(sum, "vector_hnsw") {
		t.Fatalf("summary = %q", sum)
	}
	t.Log(sum)
}

func TestSearchRRFFusionPinned(t *testing.T) {
	d := func(id uint64, score float64) query.SearchHit {
		return query.SearchHit{Doc: index.DocRef{DocID: id, Version: 1}, Score: score}
	}
	lists := []query.RankedList{
		{Source: "vector", Hits: []query.SearchHit{d(1, 0.1), d(2, 0.2), d(3, 0.3)}},
		{Source: "text", Hits: []query.SearchHit{d(2, 5.0), d(1, 4.0), d(4, 3.0)}},
	}
	fused := query.FuseRRF(lists, 60, map[string]float64{"vector": 2, "text": 1})
	if len(fused) != 4 {
		t.Fatalf("fused len = %d", len(fused))
	}
	wantScores := map[uint64]float64{
		1: 2.0/61.0 + 1.0/62.0,
		2: 2.0/62.0 + 1.0/61.0,
		3: 2.0 / 63.0,
		4: 1.0 / 63.0,
	}
	// doc1 and doc2 tie exactly; tie-break ascending DocID -> doc1 first.
	wantOrder := []uint64{1, 2, 3, 4}
	for i, h := range fused {
		if h.Doc.DocID != wantOrder[i] {
			t.Fatalf("fused order = %v", []uint64{fused[0].Doc.DocID, fused[1].Doc.DocID, fused[2].Doc.DocID, fused[3].Doc.DocID})
		}
		if math.Abs(h.Score-wantScores[h.Doc.DocID]) > 1e-12 {
			t.Fatalf("doc %d score = %.12f want %.12f", h.Doc.DocID, h.Score, wantScores[h.Doc.DocID])
		}
		if h.Source != "hybrid" || h.Details == nil {
			t.Fatalf("fused hit metadata = %+v", h)
		}
	}
	// Weight 0 excludes a source; default k=60 when k<=0.
	fusedNoText := query.FuseRRF(lists, 0, map[string]float64{"vector": 1, "text": 0})
	if len(fusedNoText) != 3 || fusedNoText[0].Doc.DocID != 1 {
		t.Fatalf("weighted fusion = %+v", fusedNoText)
	}
	if math.Abs(fusedNoText[0].Score-1.0/61.0) > 1e-12 {
		t.Fatalf("k default score = %v", fusedNoText[0].Score)
	}
	// Weighted fusion with vector 3x text.
	w3 := query.FuseRRF(lists, 60, map[string]float64{"vector": 3, "text": 1})
	if w3[0].Doc.DocID != 1 {
		t.Fatalf("weighted order doc1 = %+v", w3[0])
	}
}

func TestBM25RankingPhrasePrefixAndWeights(t *testing.T) {
	idx, err := index.NewInvertedIndex(index.IndexSpec{
		Name: "idx", Kind: index.KindText,
		Keys:    []index.IndexField{{Path: "title"}, {Path: "body"}},
		Weights: []index.FieldWeight{{Path: "title", Weight: 3}, {Path: "body", Weight: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	add := func(id uint64, title, body string) {
		t.Helper()
		d := core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindInt64, Int64: int64(id)}},
			{Key: "title", Value: core.Value{Kind: core.KindString, Str: title}},
			{Key: "body", Value: core.Value{Kind: core.KindString, Str: body}},
		}
		if err := idx.AddDocument(index.DocRef{DocID: id, Version: 1}, d); err != nil {
			t.Fatalf("AddDocument: %v", err)
		}
	}
	add(1, "Database internals", "storage engine wal snapshot transaction shard replica")
	add(2, "Vector search guide", "vector index hnsw recall latency throughput storage")
	add(3, "Hybrid retrieval", "hybrid vector text search reciprocal rank fusion")
	add(4, "Unrelated document", "cooking recipes pasta tomato basil")
	add(5, "Phrase target", "the quick brown fox jumps over the lazy dog")

	// Text query: rare "hnsw" ranks doc 2 first.
	hits, err := idx.Search("hnsw", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Doc.DocID != 2 || hits[0].Score <= 0 {
		t.Fatalf("text hits = %+v", hits)
	}
	// Phrase query matches only doc 5 and rejects order-swapped phrase.
	phrase, err := idx.Search(`"quick brown"`, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(phrase) != 1 || phrase[0].Doc.DocID != 5 {
		t.Fatalf("phrase hits = %+v", phrase)
	}
	badPhrase, err := idx.Search(`"brown quick"`, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(badPhrase) != 0 {
		t.Fatalf("reordered phrase hits = %+v", badPhrase)
	}
	// Prefix query matches hybrid doc 3.
	prefix, err := idx.Search("hyb*", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(prefix) != 1 || prefix[0].Doc.DocID != 3 {
		t.Fatalf("prefix hits = %+v", prefix)
	}
	// Negation excludes matching docs; fuzzy tolerates one edit.
	notHits, err := idx.Search("vector -hybrid", 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range notHits {
		if h.Doc.DocID == 3 {
			t.Fatalf("negation did not exclude doc 3: %+v", notHits)
		}
	}
	if len(notHits) == 0 || notHits[0].Doc.DocID != 2 {
		t.Fatalf("negation hits = %+v", notHits)
	}
	fuzzy, err := idx.Search("hnsx~1", 10)
	if err != nil || len(fuzzy) != 1 || fuzzy[0].Doc.DocID != 2 {
		t.Fatalf("fuzzy hits = %+v err=%v", fuzzy, err)
	}
	// Score details/highlights populated.
	det, err := idx.SearchOptions("vector search", index.TextSearchOptions{Limit: 10, Highlight: true})
	if err != nil || len(det) == 0 || det[0].Doc.DocID != 2 {
		t.Fatalf("detailed hits = %+v err=%v", det, err)
	}
	if len(det[0].MatchedTerms) == 0 {
		t.Fatalf("matched terms missing: %+v", det[0])
	}
	// Weighted title should rank title matches higher than body-only matches.
	wHits, err := idx.Search("database", 10)
	if err != nil || len(wHits) != 1 || wHits[0].Doc.DocID != 1 {
		t.Fatalf("weighted hits = %+v err=%v", wHits, err)
	}
}

func TestGeoPrecisionNearWithinAndAntimeridian(t *testing.T) {
	rng := rand.New(rand.NewSource(17))
	center := index.GeoPoint{Lon: -122.4194, Lat: 37.7749}
	points := make([]index.GeoPoint, 0, 400)
	idx := index.NewGeoIndex(index.IndexSpec{Name: "geo", Kind: index.KindGeo2dsphere})
	for i := 0; i < 300; i++ {
		p := index.GeoPoint{Lon: center.Lon + (rng.Float64()*2-1)*0.4, Lat: center.Lat + (rng.Float64()*2-1)*0.3}
		points = append(points, p)
		if err := idx.Add(index.DocRef{DocID: uint64(i + 1), Version: 1}, index.PointGeometry(p.Lon, p.Lat)); err != nil {
			t.Fatal(err)
		}
	}
	// Near query set equals brute-force haversine set.
	q := index.GeoQuery{Kind: index.GeoNear, Lon: center.Lon, Lat: center.Lat, MaxMeters: 12000}
	hits, err := idx.SearchHits(q)
	if err != nil {
		t.Fatal(err)
	}
	got := map[uint64]bool{}
	for _, h := range hits {
		got[h.Doc.DocID] = true
	}
	want := map[uint64]bool{}
	for i, p := range points {
		if index.HaversineMeters(center, p) <= 12000 {
			want[uint64(i+1)] = true
		}
	}
	if len(got) != len(want) {
		t.Fatalf("near got %d want %d", len(got), len(want))
	}
	for id := range want {
		if !got[id] {
			t.Fatalf("near missing doc %d", id)
		}
	}
	// Box query equals brute force lat/lon box.
	box := index.GeoQuery{Kind: index.GeoWithinBox, MinLon: center.Lon - 0.1, MaxLon: center.Lon + 0.1, MinLat: center.Lat - 0.08, MaxLat: center.Lat + 0.08}
	bh, err := idx.SearchHits(box)
	if err != nil {
		t.Fatal(err)
	}
	boxGot := map[uint64]bool{}
	for _, h := range bh {
		boxGot[h.Doc.DocID] = true
	}
	boxWant := 0
	for i, p := range points {
		if p.Lon >= box.MinLon && p.Lon <= box.MaxLon && p.Lat >= box.MinLat && p.Lat <= box.MaxLat {
			boxWant++
			if !boxGot[uint64(i+1)] {
				t.Fatalf("box missing doc %d", i+1)
			}
		}
	}
	if len(boxGot) != boxWant {
		t.Fatalf("box got %d want %d", len(boxGot), boxWant)
	}
	// Antimeridian: points at 179.9 and -179.9 are ~22km apart across the date line.
	ai := index.NewGeoIndex(index.IndexSpec{Name: "geo", Kind: index.KindGeo2dsphere})
	_ = ai.Add(index.DocRef{DocID: 1, Version: 1}, index.PointGeometry(179.9, 0))
	_ = ai.Add(index.DocRef{DocID: 2, Version: 1}, index.PointGeometry(-179.9, 0))
	_ = ai.Add(index.DocRef{DocID: 3, Version: 1}, index.PointGeometry(0, 0))
	ah, err := ai.SearchHits(index.GeoQuery{Kind: index.GeoNear, Lon: 179.95, Lat: 0, MaxMeters: 50000})
	if err != nil {
		t.Fatal(err)
	}
	aiSet := map[uint64]bool{}
	for _, h := range ah {
		aiSet[h.Doc.DocID] = true
	}
	if !aiSet[1] || !aiSet[2] || aiSet[3] {
		t.Fatalf("antimeridian near hits = %+v", ah)
	}
	// Poly intersect query with a square around point 1 vs brute force set (simple point-in-box verification).
	poly := `{"type":"Polygon","coordinates":[[[-122.5,37.7],[-122.3,37.7],[-122.3,37.85],[-122.5,37.85],[-122.5,37.7]]]}`
	ih, err := idx.SearchHits(index.GeoQuery{Kind: index.GeoIntersects, Geometry: poly})
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range ih {
		p := points[h.Doc.DocID-1]
		if !(p.Lon >= -122.5 && p.Lon <= -122.3 && p.Lat >= 37.7 && p.Lat <= 37.85) {
			t.Fatalf("intersects returned outside point %d: %+v", h.Doc.DocID, p)
		}
	}
}

func TestHybridExecutionMatchesManualRRF(t *testing.T) {
	params := index.VectorParams{Dim: 8, Metric: index.MetricL2, M: 8, EfConstruction: 50}
	vi, err := index.NewVectorIndex(index.IndexSpec{Kind: index.KindVector}, params, index.VectorHNSW)
	if err != nil {
		t.Fatal(err)
	}
	ti := query.NewSearchIndex()
	rng := rand.New(rand.NewSource(23))
	words := []string{"alpha", "beta", "gamma", "delta", "vector", "search", "storage", "replica"}
	for i := 1; i <= 60; i++ {
		vec := make([]float32, 8)
		for j := range vec {
			vec[j] = rng.Float32()*2 - 1
		}
		if err := vi.Add(index.DocRef{DocID: uint64(i), Version: 1}, vec); err != nil {
			t.Fatal(err)
		}
		parts := make([]string, 6)
		for j := range parts {
			parts[j] = words[rng.Intn(len(words))]
		}
		ti.Add(index.DocRef{DocID: uint64(i), Version: 1}, core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindInt64, Int64: int64(i)}},
			{Key: "body", Value: core.Value{Kind: core.KindString, Str: strings.Join(parts, " ")}},
		})
	}
	vs := query.VectorSearchSpec{Index: "vec", Query: []float32{0.5, -0.2, 0.1, 0.9, -0.4, 0.3, 0.2, -0.1}, K: 10, NumCandidates: 40}
	stage, err := query.ParseSearchStage(core.Document{
		{Key: "index", Value: core.Value{Kind: core.KindString, Str: "search_idx"}},
		{Key: "text", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "query", Value: core.Value{Kind: core.KindString, Str: "alpha beta"}},
			{Key: "path", Value: core.Value{Kind: core.KindString, Str: "body"}},
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	hybOpts := query.DefaultHybridOptions()
	hybOpts.Limit = 10
	hybOpts.VectorWeight = 1.5
	hybOpts.TextWeight = 1.0
	hyb, err := query.ExecuteHybridSearch(vs, vi, nil, stage, ti, nil, hybOpts)
	if err != nil {
		t.Fatalf("ExecuteHybridSearch: %v", err)
	}
	if len(hyb) == 0 {
		t.Fatal("empty hybrid result")
	}
	// Manual fusion of the component rankings must match exactly.
	vh, err := query.ExecuteVectorSearch(vs, vi, nil)
	if err != nil {
		t.Fatal(err)
	}
	th, err := ti.SearchText(stage, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range th {
		th[i].Source = "text"
	}
	manual := query.FuseRRF([]query.RankedList{
		{Source: "vector", Hits: query.VectorHitsToSearchHits(vh)},
		{Source: "text", Hits: th},
	}, hybOpts.RRFK, map[string]float64{"vector": hybOpts.VectorWeight, "text": hybOpts.TextWeight})
	if len(manual) > hybOpts.Limit {
		manual = manual[:hybOpts.Limit]
	}
	if len(manual) != len(hyb) {
		t.Fatalf("hybrid len=%d manual=%d", len(hyb), len(manual))
	}
	for i := range manual {
		if manual[i].Doc.DocID != hyb[i].Doc.DocID || math.Abs(manual[i].Score-hyb[i].Score) > 1e-12 {
			t.Fatalf("hybrid[%d]=%+v manual=%+v", i, hyb[i], manual[i])
		}
		if hyb[i].Source != "hybrid" {
			t.Fatalf("hybrid source = %q", hyb[i].Source)
		}
	}
	// Fused ordering must be descending by score, ties by DocID.
	sorted := append([]query.SearchHit(nil), hyb...)
	sort.SliceStable(sorted, func(i, j int) bool {
		if sorted[i].Score != sorted[j].Score {
			return sorted[i].Score > sorted[j].Score
		}
		return sorted[i].Doc.DocID < sorted[j].Doc.DocID
	})
	for i := range sorted {
		if sorted[i].Doc.DocID != hyb[i].Doc.DocID {
			t.Fatalf("hybrid order not sorted at %d", i)
		}
	}
}

func TestGenerateBaselineResults(t *testing.T) {
	if os.Getenv("MKDOCUMENT_BENCH_WRITE") != "1" {
		t.Skip("set MKDOCUMENT_BENCH_WRITE=1 to regenerate bench/results/search-baseline.json")
	}
	opts := DefaultOptions()
	opts.VectorN = 5000
	opts.VectorDim = 64
	opts.Clusters = 40
	opts.Queries = 30
	opts.Efs = []int{32, 64, 128}
	opts.BM25N = 2000
	opts.GeoN = 2000
	report, err := RunSuite(opts)
	if err != nil {
		t.Fatal(err)
	}
	out := filepath.Join("..", "results", "search-baseline.json")
	if envOut := os.Getenv("MKDOCUMENT_BENCH_OUT"); envOut != "" {
		out = envOut
	}
	if err := report.WriteJSON(out); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote %s\n%s", out, report.Summary())
}

// --- benchmarks ---

func BenchmarkVectorANN(b *testing.B) {
	n := 2000
	dim := 32
	if testing.Short() {
		n = 500
		dim = 16
	}
	opts := DefaultOptions()
	opts.VectorN, opts.VectorDim = n, dim
	vecs, ordered := generateClustered(opts.Seed, n, dim, 20, 0.12)
	rng := rand.New(rand.NewSource(99))
	queries := make([][]float32, 32)
	for i := range queries {
		queries[i] = ordered[rng.Intn(len(ordered))]
	}
	for _, quant := range []struct{ name, q string }{{"fp32", ""}, {"int8", "int8"}} {
		params := index.VectorParams{Dim: dim, Metric: index.MetricL2, M: 16, EfConstruction: 100, Quantizer: quant.q}
		for _, ef := range []int{32, 64, 128} {
			b.Run(quant.name+"/ef"+itoa(ef), func(b *testing.B) {
				vi, err := index.NewVectorIndex(index.IndexSpec{Kind: index.KindVector}, params, index.VectorHNSW)
				if err != nil {
					b.Fatal(err)
				}
				for id, vec := range vecs {
					if err := vi.Add(index.DocRef{DocID: id, Version: 1}, vec); err != nil {
						b.Fatal(err)
					}
				}
				vi.SetEfSearch(ef)
				// Recall@10 on a sample of queries.
				found, total := 0, 0
				for _, q := range queries[:8] {
					hits, err := vi.Search(q, 10, nil)
					if err != nil {
						b.Fatal(err)
					}
					want := exactTopK(vecs, q, 10, dim)
					got := map[uint64]bool{}
					for _, h := range hits {
						got[h.Doc.DocID] = true
					}
					for _, id := range want {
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
				b.ReportMetric(recall*100, "recall%")
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := vi.Search(queries[i%len(queries)], 10, nil); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkBM25Search(b *testing.B) {
	n := 2000
	if testing.Short() {
		n = 300
	}
	idx, err := index.NewInvertedIndex(index.IndexSpec{
		Name: "idx", Kind: index.KindText,
		Keys: []index.IndexField{{Path: "body"}},
	})
	if err != nil {
		b.Fatal(err)
	}
	rng := rand.New(rand.NewSource(3))
	vocab := []string{"database", "vector", "search", "index", "query", "shard", "replica", "snapshot"}
	for i := 0; i < n; i++ {
		parts := make([]string, 30)
		for j := range parts {
			parts[j] = vocab[rng.Intn(len(vocab))]
		}
		doc := core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindInt64, Int64: int64(i + 1)}},
			{Key: "body", Value: core.Value{Kind: core.KindString, Str: strings.Join(parts, " ")}},
		}
		if err := idx.AddDocument(index.DocRef{DocID: uint64(i + 1), Version: 1}, doc); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := idx.Search("vector search", 10); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGeoNear(b *testing.B) {
	n := 2000
	if testing.Short() {
		n = 300
	}
	rng := rand.New(rand.NewSource(5))
	center := index.GeoPoint{Lon: -122.4194, Lat: 37.7749}
	idx := index.NewGeoIndex(index.IndexSpec{Name: "geo", Kind: index.KindGeo2dsphere})
	for i := 0; i < n; i++ {
		p := index.GeoPoint{Lon: center.Lon + (rng.Float64()*2-1)*0.3, Lat: center.Lat + (rng.Float64()*2-1)*0.2}
		if err := idx.Add(index.DocRef{DocID: uint64(i + 1), Version: 1}, index.PointGeometry(p.Lon, p.Lat)); err != nil {
			b.Fatal(err)
		}
	}
	q := index.GeoQuery{Kind: index.GeoNear, Lon: center.Lon, Lat: center.Lat, MaxMeters: 15000}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := idx.SearchHits(q); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkHybridRRF(b *testing.B) {
	hits1 := make([]query.SearchHit, 20)
	hits2 := make([]query.SearchHit, 20)
	for i := range hits1 {
		hits1[i] = query.SearchHit{Doc: index.DocRef{DocID: uint64(i + 1)}, Score: float64(20 - i)}
		hits2[i] = query.SearchHit{Doc: index.DocRef{DocID: uint64(20 - i)}, Score: float64(20 - i)}
	}
	lists := []query.RankedList{{Source: "vector", Hits: hits1}, {Source: "text", Hits: hits2}}
	weights := map[string]float64{"vector": 1, "text": 1}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = query.FuseRRF(lists, 60, weights)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [16]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

var _ = time.Now
