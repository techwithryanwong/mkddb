package index

import (
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestQuantizersRoundTripAndBounds(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	vec := make([]float32, 64)
	for i := range vec {
		vec[i] = float32(rng.NormFloat64() * 3)
	}
	code, scale := QuantizeSQ8(vec)
	deq := DequantizeSQ8(code, scale)
	bound := SQ8ErrorBound(scale)
	for i := range vec {
		if err := math.Abs(float64(vec[i] - deq[i])); err > float64(bound)+1e-5 {
			t.Fatalf("SQ8 dim %d error %.6f exceeds bound %.6f", i, err, bound)
		}
	}
	zeroCode, zeroScale := QuantizeSQ8(make([]float32, 8))
	if zeroScale != 0 || len(zeroCode) != 8 {
		t.Fatalf("zero SQ8 = %v %v", zeroCode, zeroScale)
	}
	if len(DequantizeSQ8(nil, 0)) != 0 {
		t.Fatal("empty SQ8 decode")
	}

	bits, bscale := QuantizeBinary(vec)
	brec := DequantizeBinary(bits, len(vec), bscale)
	bbound := BinaryErrorBound(vec, bscale)
	var sq8Err, binErr float64
	for i := range vec {
		e := math.Abs(float64(vec[i] - brec[i]))
		if e > float64(bbound)+1e-5 {
			t.Fatalf("binary dim %d error %.6f exceeds bound %.6f", i, e, bbound)
		}
		sq8Err += math.Abs(float64(vec[i] - deq[i]))
		binErr += e
	}
	if sq8Err >= binErr {
		t.Fatalf("SQ8 total error %v should beat binary error %v", sq8Err, binErr)
	}
	// Sign-bit packing and Hamming distance.
	packed, _ := QuantizeBinary([]float32{1, -2, 3, -4})
	if len(packed) != 1 || packed[0] != 0x05 {
		t.Fatalf("packed signs = %v, want 0x05", packed)
	}
	if d := HammingDistance([]byte{0x05}, []byte{0x02}); d != 3 {
		t.Fatalf("hamming distance = %d, want 3", d)
	}
	if d := HammingDistance([]byte{0x05}, []byte{0x05}); d != 0 {
		t.Fatalf("self hamming distance = %d", d)
	}
	if sim := BinaryCosineSimilarity(packed, packed, 4); math.Abs(float64(sim-1)) > 1e-6 {
		t.Fatalf("self binary similarity = %v", sim)
	}
	if sim := BinaryCosineSimilarity([]byte{0x05}, []byte{0x0a}, 4); math.Abs(float64(sim+1)) > 1e-6 {
		t.Fatalf("opposite binary similarity = %v", sim)
	}
	if got, sc := QuantizeBinary(nil); got != nil || sc != 0 {
		t.Fatalf("QuantizeBinary(nil) = %v %v", got, sc)
	}
}

func buildIVFPQ(t *testing.T, vecs map[uint64][]float32, params VectorParams, opts IVFPQOptions) *IVFPQIndex {
	t.Helper()
	idx, err := NewIVFPQIndex(IndexSpec{Name: "ivf", Kind: KindVector}, params, opts)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]uint64, 0, len(vecs))
	for id := range vecs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		if err := idx.Add(DocRef{DocID: id, Version: 1}, vecs[id]); err != nil {
			t.Fatal(err)
		}
	}
	if err := idx.Train(nil); err != nil {
		t.Fatal(err)
	}
	return idx
}

func ivfpqRecall(t *testing.T, idx *IVFPQIndex, vecs map[uint64][]float32, ordered [][]float32, rng *rand.Rand, metric VectorMetric, dim, k, queries int) float64 {
	t.Helper()
	var found, total int
	for qi := 0; qi < queries; qi++ {
		q := ordered[rng.Intn(len(ordered))]
		hits, err := idx.Search(q, k, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(hits) != k {
			t.Fatalf("query %d returned %d hits, want %d", qi, len(hits), k)
		}
		for i := 1; i < len(hits); i++ {
			if hits[i-1].Distance > hits[i].Distance+1e-5 {
				t.Fatalf("hits not sorted: %v > %v", hits[i-1].Distance, hits[i].Distance)
			}
		}
		want := bruteForce(vecs, q, k, metric, dim)
		got := make(map[uint64]bool, len(hits))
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
	return float64(found) / float64(total)
}

func TestIVFPQTrainSearchRecallFilterAndRebuild(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	const n, dim = 3000, 16
	vecs, ordered := makeClustered(rng, n, dim, 24, 0.18)
	params := VectorParams{Dim: dim, Metric: MetricL2, NList: 16, NProbe: 4}
	opts := IVFPQOptions{M: 4, NBits: 6, Seed: 7, Rerank: true}
	idx := buildIVFPQ(t, vecs, params, opts)
	if !idx.Trained() || idx.Len() != n {
		t.Fatalf("trained=%v len=%d", idx.Trained(), idx.Len())
	}
	recall := ivfpqRecall(t, idx, vecs, ordered, rng, MetricL2, dim, 10, 20)
	t.Logf("IVF-PQ L2 recall@10 = %.4f", recall)
	if recall < 0.85 {
		t.Fatalf("IVF-PQ recall@10 = %.4f < 0.85", recall)
	}
	// Filtered search only returns matching documents.
	hits, err := idx.Search(ordered[0], 10, func(d DocRef) bool { return d.DocID%2 == 0 })
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 10 {
		t.Fatalf("filtered hits = %d, want 10", len(hits))
	}
	for _, h := range hits {
		if h.Doc.DocID%2 != 0 {
			t.Fatalf("filter leaked doc %d", h.Doc.DocID)
		}
	}
	// Adding after training encodes immediately.
	if err := idx.Add(DocRef{DocID: n + 1, Version: 1}, ordered[0]); err != nil {
		t.Fatal(err)
	}
	if idx.Len() != n+1 {
		t.Fatalf("len after add = %d", idx.Len())
	}
	top, err := idx.Search(ordered[0], 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	foundNew := false
	for _, h := range top {
		if h.Doc.DocID == n+1 {
			foundNew = true
		}
	}
	if !foundNew {
		t.Fatalf("newly added exact vector not in top hits: %+v", top)
	}
	// Delete soft-deletes and is skipped by search; rebuild compacts.
	if err := idx.Delete(DocRef{DocID: n + 1, Version: 1}); err != nil {
		t.Fatal(err)
	}
	if idx.TombstoneCount() != 1 || idx.Len() != n {
		t.Fatalf("tombstones=%d len=%d", idx.TombstoneCount(), idx.Len())
	}
	afterDel, err := idx.Search(ordered[0], 50, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range afterDel {
		if h.Doc.DocID == n+1 {
			t.Fatal("deleted doc returned by search")
		}
	}
	if err := idx.Rebuild(); err != nil {
		t.Fatal(err)
	}
	if idx.TombstoneCount() != 0 || idx.RebuildCount() != 1 || idx.Len() != n {
		t.Fatalf("after rebuild: tombs=%d rebuilds=%d len=%d", idx.TombstoneCount(), idx.RebuildCount(), idx.Len())
	}
	// Lookup as common Index interface: Insert/Remove/LookupEq/Range/Stats.
	vec := ordered[3]
	key := EncodeVectorKey(vec)
	if err := idx.Insert(key, DocRef{DocID: n + 5, Version: 2}); err != nil {
		t.Fatal(err)
	}
	if idx.Len() != n+1 {
		t.Fatalf("insert via Index interface len=%d", idx.Len())
	}
	if err := idx.Remove(key, DocRef{DocID: n + 5, Version: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.LookupEq(IndexKey{}); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("LookupEq err=%v", err)
	}
	if _, err := idx.LookupRange(nil, nil); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("LookupRange err=%v", err)
	}
	if st := idx.Stats(); st.Entries != uint64(n) || st.Bytes == 0 || st.Lookups == 0 {
		t.Fatalf("stats = %+v", st)
	}
	if err := idx.RebuildFromSource(func(yield func(DocRef, []float32) error) error {
		for id, v := range vecs {
			if err := yield(DocRef{DocID: id, Version: 1}, v); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if idx.Len() != n || idx.RebuildCount() != 2 || !idx.Trained() {
		t.Fatalf("after rebuild-from-source: len=%d rebuilds=%d trained=%v", idx.Len(), idx.RebuildCount(), idx.Trained())
	}
	if h, err := idx.Search(ordered[5], 3, nil); err != nil || len(h) != 3 {
		t.Fatalf("search after rebuild-from-source: %v %v", h, err)
	}
}

func TestIVFPQCosineAndDotMetrics(t *testing.T) {
	rng := rand.New(rand.NewSource(21))
	const n, dim = 1200, 16
	vecs, ordered := makeClustered(rng, n, dim, 12, 0.2)
	for _, metric := range []VectorMetric{MetricCosine, MetricDot} {
		params := VectorParams{Dim: dim, Metric: VectorMetric(metric), NList: 8, NProbe: 3}
		opts := IVFPQOptions{M: 4, NBits: 6, Seed: 3, Rerank: true}
		idx := buildIVFPQ(t, vecs, params, opts)
		recall := ivfpqRecall(t, idx, vecs, ordered, rng, VectorMetric(metric), dim, 10, 15)
		t.Logf("IVF-PQ metric %d recall@10 = %.4f", metric, recall)
		if recall < 0.6 {
			t.Fatalf("metric %d recall@10 = %.4f < 0.6", metric, recall)
		}
	}
}

func TestIVFPQPersistenceTrainSaveLoad(t *testing.T) {
	rng := rand.New(rand.NewSource(123))
	const n, dim = 800, 16
	vecs, ordered := makeClustered(rng, n, dim, 16, 0.18)
	for _, quantizer := range []string{"", "int8", "binary"} {
		params := VectorParams{Dim: dim, Metric: MetricL2, NList: 12, NProbe: 3, Quantizer: quantizer}
		opts := IVFPQOptions{M: 4, NBits: 5, Seed: 5, Rerank: true}
		idx := buildIVFPQ(t, vecs, params, opts)
		path := filepath.Join(t.TempDir(), "ivf-"+quantizer+".snap")
		if err := idx.Save(path); err != nil {
			t.Fatalf("save %q: %v", quantizer, err)
		}
		loaded, err := NewIVFPQIndex(IndexSpec{Name: "ivf", Kind: KindVector}, VectorParams{Dim: dim, Metric: MetricL2, NList: 12, NProbe: 3, Quantizer: quantizer}, opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := loaded.Load(path); err != nil {
			t.Fatalf("load %q: %v", quantizer, err)
		}
		if loaded.Len() != idx.Len() || !loaded.Trained() {
			t.Fatalf("loaded len=%d trained=%v", loaded.Len(), loaded.Trained())
		}
		q := ordered[7]
		want, err := idx.Search(q, 5, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := loaded.Search(q, 5, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(want) != len(got) {
			t.Fatalf("loaded hits %d != %d", len(got), len(want))
		}
		for i := range want {
			if want[i].Doc.DocID != got[i].Doc.DocID {
				t.Fatalf("quantizer %q hit %d doc %d != %d", quantizer, i, got[i].Doc.DocID, want[i].Doc.DocID)
			}
			if math.Abs(float64(want[i].Distance-got[i].Distance)) > 1e-4 {
				t.Fatalf("quantizer %q hit %d distance %v != %v", quantizer, i, got[i].Distance, want[i].Distance)
			}
		}
		// Verify CRC corruption and truncation are rejected.
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		bad := append([]byte(nil), data...)
		bad[len(bad)-6] ^= 0xff
		badPath := path + ".bad"
		if err := os.WriteFile(badPath, bad, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := loaded.Load(badPath); !core.IsKind(err, core.KindCorrupt) {
			t.Fatalf("corrupt load err = %v, want corrupt", err)
		}
		truncPath := path + ".trunc"
		if err := os.WriteFile(truncPath, data[:len(data)/2], 0o600); err != nil {
			t.Fatal(err)
		}
		if err := loaded.Load(truncPath); !core.IsKind(err, core.KindCorrupt) {
			t.Fatalf("truncated load err = %v, want corrupt", err)
		}
	}
	// SaveSnapshot/LoadSnapshot aliases and untrained save rejection.
	params := VectorParams{Dim: dim, Metric: MetricL2, NList: 8, NProbe: 2}
	idx, err := NewIVFPQIndex(IndexSpec{Kind: KindVector}, params, IVFPQOptions{M: 4, NBits: 4})
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.SaveSnapshot(filepath.Join(t.TempDir(), "x.snap")); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("untrained save err = %v", err)
	}
	if _, err := idx.Search(ordered[0], 5, nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("untrained search err = %v", err)
	}
	// Explicit training sample ([][]float32) on a small set.
	sample := make([][]float32, 0, 40)
	for i := 0; i < 40; i++ {
		sample = append(sample, ordered[i])
	}
	if err := idx.Train(sample); err != nil {
		t.Fatal(err)
	}
	if err := idx.SaveSnapshot(filepath.Join(t.TempDir(), "x.snap")); err != nil {
		t.Fatal(err)
	}
}

func TestIVFPQValidationAndSelection(t *testing.T) {
	if _, err := NewIVFPQIndex(IndexSpec{}, VectorParams{Dim: 0}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("dim 0 err = %v", err)
	}
	if _, err := NewIVFPQIndex(IndexSpec{}, VectorParams{Dim: 4, Quantizer: "bogus"}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("quantizer err = %v", err)
	}
	if _, err := NewIVFPQIndex(IndexSpec{}, VectorParams{Dim: 4}, IVFPQOptions{M: 5}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("M>dim err = %v", err)
	}
	if _, err := NewIVFPQIndex(IndexSpec{}, VectorParams{Dim: 4}, IVFPQOptions{NBits: 9}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("nbits err = %v", err)
	}
	idx, err := NewIVFPQIndex(IndexSpec{}, VectorParams{Dim: 4, NList: 2, NProbe: 9})
	if err != nil {
		t.Fatal(err)
	}
	if idx.Params().NProbe != 2 {
		t.Fatalf("nprobe not clamped: %d", idx.Params().NProbe)
	}
	if err := idx.Add(DocRef{DocID: 1, Version: 1}, []float32{1, 2}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("wrong dim err = %v", err)
	}
	if err := idx.Add(DocRef{DocID: 1, Version: 1}, []float32{1, float32(math.NaN()), 0, 0}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("NaN err = %v", err)
	}
	if err := idx.Add(DocRef{}, []float32{1, 0, 0, 0}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("zero docID err = %v", err)
	}
	if err := idx.Insert(IndexKey{Bytes: []byte{1}}, DocRef{DocID: 1}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad key err = %v", err)
	}

	// Memory selection.
	opts := IVFPQOptions{M: 8, NBits: 8}
	rawParams := VectorParams{Dim: 128, NList: 64, NProbe: 8}
	est := EstimateIVFPQMemory(10000, 128, rawParams, IVFPQOptions{M: 8, NBits: 8})
	if e2 := EstimateIVFPQMemory(20000, 128, rawParams, IVFPQOptions{M: 8, NBits: 8}); e2 <= est {
		t.Fatalf("memory estimate not monotonic: %d -> %d", est, e2)
	}
	if est <= 0 {
		t.Fatalf("zero estimate")
	}
	noRerank := EstimateIVFPQMemory(10000, 128, rawParams, IVFPQOptions{M: 8, NBits: 8})
	rerank := EstimateIVFPQMemory(10000, 128, rawParams, IVFPQOptions{M: 8, NBits: 8, Rerank: true})
	if rerank <= noRerank {
		t.Fatalf("rerank estimate %d should exceed plain %d", rerank, noRerank)
	}
	sq8 := EstimateIVFPQMemory(10000, 128, VectorParams{Dim: 128, NList: 64, Quantizer: "int8"}, IVFPQOptions{M: 8, NBits: 8, Rerank: true})
	if sq8 >= rerank {
		t.Fatalf("SQ8 rerank estimate %d should be below raw %d", sq8, rerank)
	}
	hnswMem := EstimateVectorMemory(100000, 128, 16, false)
	if hnswMem == 0 {
		t.Fatal("hnsw estimate zero")
	}
	if got := SelectVectorIndexKind(1000, 128, rawParams, opts, int64(hnswMem*10)); got != VectorHNSW {
		t.Fatalf("large budget selects %v, want HNSW", got)
	}
	if got := SelectVectorIndexKind(100000, 128, rawParams, opts, 1024); got != VectorIVFPQ {
		t.Fatalf("small budget selects %v, want IVF-PQ", got)
	}
	if got := SelectVectorIndexKind(100000, 128, rawParams, opts, 0); got != VectorIVFPQ {
		t.Fatalf("large corpus default selects %v, want IVF-PQ", got)
	}
	if got := SelectVectorIndexKind(1000, 128, rawParams, opts, 0); got != VectorHNSW {
		t.Fatalf("small corpus default selects %v, want HNSW", got)
	}
	if got := SelectVectorIndexKind(0, 128, rawParams, opts, 0); got != VectorHNSW {
		t.Fatalf("zero corpus selects %v", got)
	}
}

func TestIVFPQConcurrentAccess(t *testing.T) {
	rng := rand.New(rand.NewSource(77))
	const n, dim = 600, 16
	vecs, ordered := makeClustered(rng, n, dim, 12, 0.2)
	params := VectorParams{Dim: dim, Metric: MetricL2, NList: 8, NProbe: 3}
	opts := IVFPQOptions{M: 4, NBits: 4, Seed: 2, Rerank: true}
	idx := buildIVFPQ(t, vecs, params, opts)
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				if _, err := idx.Search(ordered[i%len(ordered)], 5, nil); err != nil {
					errCh <- err
					return
				}
				_ = idx.Stats()
				_ = idx.Len()
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 30; i++ {
			id := uint64(n + 10 + i)
			if err := idx.Add(DocRef{DocID: id, Version: 1}, ordered[i]); err != nil {
				errCh <- err
				return
			}
			if i%3 == 0 {
				_ = idx.Delete(DocRef{DocID: id, Version: 1})
			}
			if i%5 == 0 {
				_ = idx.Rebuild()
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		path := filepath.Join(t.TempDir(), "concurrent.snap")
		for i := 0; i < 10; i++ {
			if err := idx.Save(path); err != nil {
				errCh <- err
				return
			}
			fresh, _ := NewIVFPQIndex(IndexSpec{Kind: KindVector}, params, opts)
			if err := fresh.Load(path); err != nil {
				errCh <- err
				return
			}
			if _, err := fresh.Search(ordered[0], 3, nil); err != nil {
				errCh <- err
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestIVFPQDeterministicTraining(t *testing.T) {
	rng := rand.New(rand.NewSource(5))
	const n, dim = 500, 12
	vecs, _ := makeClustered(rng, n, dim, 8, 0.2)
	params := VectorParams{Dim: dim, Metric: MetricL2, NList: 6, NProbe: 2}
	opts := IVFPQOptions{M: 3, NBits: 4, Seed: 99}
	a := buildIVFPQ(t, vecs, params, opts)
	b := buildIVFPQ(t, vecs, params, opts)
	if !reflect.DeepEqual(a.centroids, b.centroids) {
		t.Fatal("training centroids are not deterministic for the same seed")
	}
	if !reflect.DeepEqual(a.codebooks, b.codebooks) {
		t.Fatal("PQ codebooks are not deterministic for the same seed")
	}
}
