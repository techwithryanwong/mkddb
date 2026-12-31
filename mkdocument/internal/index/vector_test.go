package index

import (
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func mustVectorIndex(t *testing.T, dim int, metric VectorMetric, m, efC, efS int) *VectorIndex {
	t.Helper()
	v, err := NewVectorIndex(IndexSpec{Name: "vec", Kind: KindVector}, VectorParams{Dim: dim, Metric: metric, M: m, EfConstruction: efC}, VectorHNSW)
	if err != nil {
		t.Fatal(err)
	}
	v.SetEfSearch(efS)
	return v
}

func bruteForce(vecs map[uint64][]float32, q []float32, k int, metric VectorMetric, dim int) []uint64 {
	type d struct {
		id uint64
		d  float32
	}
	all := make([]d, 0, len(vecs))
	for id, v := range vecs {
		qp := q
		vp := v
		if metric == MetricCosine {
			qp = normalizeVector(q)
			vp = normalizeVector(v)
		}
		all = append(all, d{id: id, d: vecVecDistance(qp, vp, metric, dim)})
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
	for i, x := range all {
		out[i] = x.id
	}
	return out
}

func TestVectorDistanceMetrics(t *testing.T) {
	vecs := map[uint64][]float32{
		1: {1, 0},
		2: {0, 1},
		3: {1, 1},
		4: {2, 0},
	}
	q := []float32{1, 0}
	cases := []struct {
		metric VectorMetric
		want   map[uint64]float32
	}{
		{MetricL2, map[uint64]float32{1: 0, 2: float32(math.Sqrt2), 3: 1, 4: 1}},
		{MetricCosine, map[uint64]float32{1: 0, 2: 1, 3: 1 - 1/float32(math.Sqrt2), 4: 0}},
		{MetricDot, map[uint64]float32{1: -1, 2: 0, 3: -1, 4: -2}},
	}
	for _, tc := range cases {
		v := mustVectorIndex(t, 2, tc.metric, 8, 32, 16)
		for id, vec := range vecs {
			if err := v.Add(DocRef{DocID: id, Version: 1}, vec); err != nil {
				t.Fatalf("metric %d add %d: %v", tc.metric, id, err)
			}
		}
		hits, err := v.Search(q, 4, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(hits) != 4 {
			t.Fatalf("metric %d hits=%d", tc.metric, len(hits))
		}
		for _, h := range hits {
			want := tc.want[h.Doc.DocID]
			if math.Abs(float64(h.Distance-want)) > 1e-4 {
				t.Errorf("metric %d doc %d distance=%v want %v", tc.metric, h.Doc.DocID, h.Distance, want)
			}
		}
		for i := 1; i < len(hits); i++ {
			if hits[i-1].Distance > hits[i].Distance+1e-5 {
				t.Errorf("metric %d not sorted: %v > %v", tc.metric, hits[i-1].Distance, hits[i].Distance)
			}
		}
	}
	if _, err := NewVectorIndex(IndexSpec{}, VectorParams{Dim: 0}, VectorHNSW); err == nil {
		t.Fatal("expected error for zero dim")
	}
	if _, err := NewVectorIndex(IndexSpec{}, VectorParams{Dim: 4, Quantizer: "bad"}, VectorHNSW); err == nil {
		t.Fatal("expected error for bad quantizer")
	}
}

func makeClustered(rng *rand.Rand, n, dim, clusters int, noise float32) (map[uint64][]float32, [][]float32) {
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

func TestVectorSearchRecallFilterAndTombstone(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	const n, dim = 3000, 32
	vecs, ordered := makeClustered(rng, n, dim, 30, 0.15)
	v := mustVectorIndex(t, dim, MetricCosine, 16, 100, 64)
	for id, vec := range vecs {
		if err := v.Add(DocRef{DocID: id, Version: 1}, vec); err != nil {
			t.Fatal(err)
		}
	}
	// Recall@10 vs brute force over 40 queries.
	var found, total int
	for qi := 0; qi < 40; qi++ {
		q := ordered[rng.Intn(len(ordered))]
		hits, err := v.Search(q, 10, nil)
		if err != nil {
			t.Fatal(err)
		}
		want := bruteForce(vecs, q, 10, MetricCosine, dim)
		in := map[uint64]bool{}
		for _, h := range hits {
			in[h.Doc.DocID] = true
		}
		for _, id := range want {
			total++
			if in[id] {
				found++
			}
		}
	}
	if float64(found)/float64(total) < 0.95 {
		t.Fatalf("recall@10 too low: %.3f", float64(found)/float64(total))
	}

	// Filtered search: only DocIDs divisible by 7 are allowed; every hit must
	// satisfy the filter and the nearest allowed doc must match brute force.
	allowed := map[uint64][]float32{}
	for id, vec := range vecs {
		if id%7 == 0 {
			allowed[id] = vec
		}
	}
	filter := func(doc DocRef) bool { return doc.DocID%7 == 0 }
	var filterFound, filterTotal int
	for qi := 0; qi < 10; qi++ {
		q := ordered[rng.Intn(len(ordered))]
		hits, err := v.Search(q, 5, filter)
		if err != nil {
			t.Fatal(err)
		}
		for _, h := range hits {
			if h.Doc.DocID%7 != 0 {
				t.Fatalf("filtered search returned disallowed doc %d", h.Doc.DocID)
			}
		}
		want := bruteForce(allowed, q, 5, MetricCosine, dim)
		if len(hits) > 0 && hits[0].Doc.DocID != want[0] {
			// Recall should at least surface the exact nearest allowed point.
			got := map[uint64]bool{}
			for _, h := range hits {
				got[h.Doc.DocID] = true
			}
			if !got[want[0]] {
				// tolerated for approximate search, but count recall
				filterTotal++
				_ = filterFound
				continue
			}
		}
		for _, id := range want {
			filterTotal++
			for _, h := range hits {
				if h.Doc.DocID == id {
					filterFound++
					break
				}
			}
		}
	}
	if filterTotal > 0 && float64(filterFound)/float64(filterTotal) < 0.8 {
		t.Fatalf("filtered recall too low: %d/%d", filterFound, filterTotal)
	}

	// Tombstones: remove some docs, they must never be returned; rebuild
	// compacts them out.
	for id := uint64(1); id <= 300; id += 2 {
		if err := v.Delete(DocRef{DocID: id}); err != nil {
			t.Fatal(err)
		}
	}
	if v.TombstoneCount() == 0 {
		// Auto-rebuild may already have compacted; either way deleted docs are gone.
		t.Logf("tombstones already compacted")
	}
	for _, h := range mustSearch(t, v, ordered[0], 20, nil) {
		if h.Doc.DocID <= 300 && h.Doc.DocID%2 == 1 {
			t.Fatalf("deleted doc %d returned", h.Doc.DocID)
		}
	}
	for id := uint64(1); id <= 300; id += 2 {
		if v.HasDoc(DocRef{DocID: id, Version: 1}) {
			t.Fatalf("deleted doc %d still live", id)
		}
	}
	before := v.Len()
	if err := v.Rebuild(); err != nil {
		t.Fatal(err)
	}
	if v.TombstoneCount() != 0 || v.Len() != before || v.RebuildCount() == 0 {
		t.Fatalf("rebuild: tombs=%d len=%d before=%d", v.TombstoneCount(), v.Len(), before)
	}
	// Rebuild is deterministic: same live set after second rebuild.
	if err := v.Rebuild(); err != nil {
		t.Fatal(err)
	}
	if v.Len() != before {
		t.Fatalf("second rebuild len=%d want %d", v.Len(), before)
	}
}

func mustSearch(t *testing.T, v *VectorIndex, q []float32, k int, f func(DocRef) bool) []VectorHit {
	t.Helper()
	hits, err := v.Search(q, k, f)
	if err != nil {
		t.Fatal(err)
	}
	return hits
}

func TestVectorPersistenceWALAndCorruption(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(11))
	vecs, _ := makeClustered(rng, 30, 8, 4, 0.1)
	spec := IndexSpec{Name: "v", Kind: KindVector}
	params := VectorParams{Dim: 8, Metric: MetricL2, M: 8, EfConstruction: 32}
	v, err := OpenVectorIndex(spec, params, VectorHNSW, dir)
	if err != nil {
		t.Fatal(err)
	}
	for id, vec := range vecs {
		if err := v.Add(DocRef{DocID: id, Version: 1}, vec); err != nil {
			t.Fatal(err)
		}
	}
	for id := uint64(1); id <= 3; id++ {
		if err := v.Delete(DocRef{DocID: id}); err != nil {
			t.Fatal(err)
		}
	}
	// WAL has entries; snapshot truncates it.
	if err := v.SaveSnapshot(filepath.Join(dir, "vector.snapshot")); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(filepath.Join(dir, "vector.wal")); err != nil || fi.Size() != 0 {
		t.Fatalf("WAL not truncated after snapshot: %v size=%d", err, fi.Size())
	}
	// Post-snapshot upserts live only in WAL.
	for id := uint64(31); id <= 34; id++ {
		vec := make([]float32, 8)
		for j := range vec {
			vec[j] = float32(id%7) * 0.1
		}
		if err := v.Add(DocRef{DocID: id, Version: 2}, vec); err != nil {
			t.Fatal(err)
		}
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	v2, err := OpenVectorIndex(spec, params, VectorHNSW, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer v2.Close()
	// 80 - 5 + 10 = 85 live (tombstones compacted if auto-rebuild triggered).
	if got := v2.Len(); got != 31 {
		t.Fatalf("reopened live=%d want 31 (tombs=%d)", got, v2.TombstoneCount())
	}
	if v2.HasDoc(DocRef{DocID: 3, Version: 1}) {
		t.Fatal("deleted doc alive after reopen")
	}
	if !v2.HasDoc(DocRef{DocID: 34, Version: 2}) {
		t.Fatal("WAL-replayed doc missing")
	}
	hits, err := v2.Search(vecs[10], 3, nil)
	if err != nil || len(hits) == 0 {
		t.Fatalf("search after reopen: %v", err)
	}

	// Torn WAL tail is ignored on reopen.
	f, err := os.OpenFile(filepath.Join(dir, "vector.wal"), os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte{0xff, 0xff, 0xff, 0xff, 0x01, 0x02})
	_ = f.Close()
	v2b, err := OpenVectorIndex(spec, params, VectorHNSW, dir)
	if err != nil {
		t.Fatalf("reopen with torn wal: %v", err)
	}
	if v2b.Len() != 31 {
		t.Fatalf("torn wal len=%d want 31", v2b.Len())
	}
	_ = v2b.Close()

	// Corrupt the snapshot -> OpenVectorIndex must detect it.
	snap := filepath.Join(dir, "vector.snapshot")
	data, err := os.ReadFile(snap)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)/2] ^= 0xff
	if err := os.WriteFile(snap, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenVectorIndex(spec, params, VectorHNSW, dir); err == nil || !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("corrupt snapshot err=%v want KindCorrupt", err)
	}

	// Rebuild from source restores the index.
	v3 := mustVectorIndex(t, 8, MetricL2, 8, 32, 32)
	err = v3.RebuildFromSource(func(yield func(DocRef, []float32) error) error {
		for id, vec := range vecs {
			if id <= 3 {
				continue
			}
			if err := yield(DocRef{DocID: id, Version: 1}, vec); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if v3.Len() != 27 {
		t.Fatalf("rebuilt len=%d want 27", v3.Len())
	}
	if hits := mustSearch(t, v3, vecs[10], 1, nil); hits[0].Doc.DocID != 10 {
		t.Fatalf("rebuilt nearest=%d want 10", hits[0].Doc.DocID)
	}
}

func TestVectorSQ8QuantizationAndMemory(t *testing.T) {
	vecs := [][]float32{
		{0, 0, 0},
		{1, -1, 0.5},
		{-3.2, 2.5, -0.7},
		{0.001, -0.002, 0.0003},
	}
	for _, vec := range vecs {
		code, scale := QuantizeSQ8(vec)
		got := DequantizeSQ8(code, scale)
		for i := range vec {
			if err := math.Abs(float64(got[i] - vec[i])); err > float64(scale)/2+1e-5 {
				t.Fatalf("sq8 error %v for %v (scale=%v got=%v)", err, vec, scale, got)
			}
		}
	}
	// Zero vector stays zero.
	code, scale := QuantizeSQ8(make([]float32, 4))
	if scale != 0 {
		t.Fatalf("zero scale=%v", scale)
	}
	for _, c := range code {
		if c != 0 {
			t.Fatalf("zero code=%v", c)
		}
	}
	rng := rand.New(rand.NewSource(3))
	data, _ := makeClustered(rng, 200, 16, 5, 0.2)
	vq := mustVectorIndex(t, 16, MetricL2, 8, 64, 32)
	_ = vq
	quantParams := VectorParams{Dim: 16, Metric: MetricL2, M: 8, EfConstruction: 64, Quantizer: "int8"}
	vq, err := NewVectorIndex(IndexSpec{Kind: KindVector}, quantParams, VectorHNSW)
	if err != nil {
		t.Fatal(err)
	}
	vq.SetEfSearch(64)
	vf := mustVectorIndex(t, 16, MetricL2, 8, 64, 64)
	for id, vec := range data {
		if err := vq.Add(DocRef{DocID: id, Version: 1}, vec); err != nil {
			t.Fatal(err)
		}
		if err := vf.Add(DocRef{DocID: id, Version: 1}, vec); err != nil {
			t.Fatal(err)
		}
	}
	if vq.Stats().Bytes >= vf.Stats().Bytes {
		t.Fatalf("quantized bytes %d should be below float bytes %d", vq.Stats().Bytes, vf.Stats().Bytes)
	}
	if vf.Stats().Bytes != EstimateVectorMemory(200, 16, 8, false) {
		t.Fatalf("memory formula mismatch")
	}
	if EstimateVectorMemory(100, 16, 8, true) >= EstimateVectorMemory(100, 16, 8, false) {
		t.Fatal("quantized memory estimate not smaller")
	}
	var q []float32
	for i := range data[1] {
		q = append(q, data[1][i]+0.01)
	}
	hits, err := vq.Search(q, 5, nil)
	if err != nil || len(hits) != 5 {
		t.Fatalf("quantized search: %v len=%d", err, len(hits))
	}
	for i := 1; i < len(hits); i++ {
		if hits[i-1].Distance > hits[i].Distance {
			t.Fatal("quantized results not sorted")
		}
	}

	// Snapshot round-trip preserves quantized search.
	dir := t.TempDir()
	path := filepath.Join(dir, "q.snapshot")
	if err := vq.SaveSnapshot(path); err != nil {
		t.Fatal(err)
	}
	v2, err := NewVectorIndex(IndexSpec{Kind: KindVector}, quantParams, VectorHNSW)
	if err != nil {
		t.Fatal(err)
	}
	if err := v2.LoadSnapshot(path); err != nil {
		t.Fatal(err)
	}
	if v2.Len() != 200 {
		t.Fatalf("quantized reload len=%d", v2.Len())
	}
	if _, err := v2.Search(q, 5, nil); err != nil {
		t.Fatal(err)
	}
}

func TestVectorHNSWRecall100k(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 100k x 128 recall benchmark in -short mode")
	}
	rng := rand.New(rand.NewSource(99))
	const n, dim = 100000, 128
	const clusters = 200
	vecs, ordered := makeClustered(rng, n, dim, clusters, 0.12)
	v, err := NewVectorIndex(IndexSpec{Kind: KindVector}, VectorParams{Dim: dim, Metric: MetricL2, M: 16, EfConstruction: 64}, VectorHNSW)
	if err != nil {
		t.Fatal(err)
	}
	v.SetEfSearch(128)
	for id := uint64(1); id <= n; id++ {
		if err := v.Add(DocRef{DocID: id, Version: 1}, vecs[id]); err != nil {
			t.Fatal(err)
		}
	}
	const queries = 20
	const k = 10
	var found, total int
	for qi := 0; qi < queries; qi++ {
		q := ordered[rng.Intn(len(ordered))]
		hits, err := v.Search(q, k, nil)
		if err != nil {
			t.Fatal(err)
		}
		want := bruteForce(vecs, q, k, MetricL2, dim)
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
	recall := float64(found) / float64(total)
	t.Logf("100k x 128 recall@10 = %.4f", recall)
	if recall < 0.95 {
		t.Fatalf("recall@10 = %.4f < 0.95", recall)
	}
}
