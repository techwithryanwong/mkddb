package index

import (
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// IVFPQOptions tunes IVF-PQ training and search (task M6-03).
type IVFPQOptions struct {
	// M is the number of product-quantization subquantizers (default min(8,dim)).
	M int
	// NBits is the bits per subquantizer code, 1..8 (default 8 -> 256 centroids).
	NBits int
	// Seed makes k-means deterministic (default 1).
	Seed uint64
	// TrainSample caps k-means training vectors (default max(256, NList*20)).
	TrainSample int
	// MaxIter caps k-means iterations (default 10).
	MaxIter int
	// Rerank re-scores a candidate shortlist with stored vectors (quantized by
	// VectorParams.Quantizer when set: "", "int8"/"sq8", or "binary").
	Rerank bool
}

type ivfpqStorage uint8

const (
	ivfpqStoreNone ivfpqStorage = iota
	ivfpqStoreRaw
	ivfpqStoreSQ8
	ivfpqStoreBinary
)

type ivfpqRaw struct {
	doc DocRef
	vec []float32
}

type ivfpqEntry struct {
	doc     DocRef
	list    int
	code    []byte
	raw     []float32
	sq      []int8
	bits    []byte
	scale   float32
	deleted bool
}

// IVFPQIndex is a standalone IVF-PQ vector index: coarse k-means lists, residual
// product quantization, nprobe list search, optional quantized reranking,
// persistence with CRC32C and deterministic rebuild.
type IVFPQIndex struct {
	spec       IndexSpec
	params     VectorParams
	opts       IVFPQOptions
	storage    ivfpqStorage
	mu         sync.RWMutex
	dim        int
	metric     VectorMetric
	nlist      int
	nprobe     int
	m, nbits   int
	subDims    []int
	subOffset  []int
	trained    bool
	centroids  [][]float32
	codebooks  [][][]float32
	entries    []*ivfpqEntry
	lists      [][]int
	pos        map[uint64]int
	pending    []ivfpqRaw
	tombstones int
	rebuilds   uint64
	queries    atomic.Uint64
}

// NewIVFPQIndex creates an untrained IVF-PQ index. Params fields Dim, Metric,
// NList, NProbe and Quantizer configure it; options[0] (if present) tunes PQ.
func NewIVFPQIndex(spec IndexSpec, params VectorParams, options ...IVFPQOptions) (*IVFPQIndex, error) {
	if params.Dim == 0 && spec.Vector != nil {
		params.Dim = spec.Vector.Dim
		if params.Metric == 0 && spec.Vector.Metric != 0 {
			params.Metric = spec.Vector.Metric
		}
		if params.NList == 0 {
			params.NList = spec.Vector.NList
		}
		if params.NProbe == 0 {
			params.NProbe = spec.Vector.NProbe
		}
		if params.Quantizer == "" {
			params.Quantizer = spec.Vector.Quantizer
		}
	}
	if params.Dim <= 0 {
		return nil, core.Newf(core.KindValidation, "IVF-PQ index requires Dim > 0")
	}
	if params.Metric > MetricL2 {
		return nil, core.Newf(core.KindValidation, "invalid vector metric %d", params.Metric)
	}
	var opts IVFPQOptions
	if len(options) > 0 {
		opts = options[0]
	}
	if opts.M <= 0 {
		opts.M = min(8, params.Dim)
	}
	if opts.M > params.Dim {
		return nil, core.Newf(core.KindValidation, "IVF-PQ subquantizers %d exceed dimension %d", opts.M, params.Dim)
	}
	if opts.NBits == 0 {
		opts.NBits = 8
	}
	if opts.NBits < 1 || opts.NBits > 8 {
		return nil, core.Newf(core.KindValidation, "IVF-PQ bits per subquantizer must be 1..8")
	}
	if opts.Seed == 0 {
		opts.Seed = 1
	}
	if opts.MaxIter <= 0 {
		opts.MaxIter = 10
	}
	nlist := params.NList
	if nlist <= 0 {
		nlist = 16
	}
	nprobe := params.NProbe
	if nprobe <= 0 {
		nprobe = max(1, nlist/10)
	}
	if nprobe > nlist {
		nprobe = nlist
	}
	storage := ivfpqStoreNone
	switch params.Quantizer {
	case "", "none":
	case "int8", "sq8":
		storage = ivfpqStoreSQ8
	case "binary":
		storage = ivfpqStoreBinary
	default:
		return nil, core.Newf(core.KindValidation, "unsupported vector quantizer %q", params.Quantizer)
	}
	if opts.Rerank {
		if storage == ivfpqStoreNone {
			storage = ivfpqStoreRaw
		}
	} else {
		storage = ivfpqStoreNone
	}
	params.NList = nlist
	params.NProbe = nprobe
	x := &IVFPQIndex{
		spec:    spec,
		params:  params,
		opts:    opts,
		storage: storage,
		dim:     params.Dim,
		metric:  params.Metric,
		nlist:   nlist,
		nprobe:  nprobe,
		m:       opts.M,
		nbits:   opts.NBits,
		pos:     make(map[uint64]int),
	}
	x.subDims, x.subOffset = splitSubDims(params.Dim, opts.M)
	return x, nil
}

func splitSubDims(dim, m int) ([]int, []int) {
	dims := make([]int, m)
	offs := make([]int, m)
	base, rem := dim/m, dim%m
	off := 0
	for i := 0; i < m; i++ {
		d := base
		if i < rem {
			d++
		}
		dims[i] = d
		offs[i] = off
		off += d
	}
	return dims, offs
}

func (x *IVFPQIndex) Spec() *IndexSpec { return &x.spec }

func (x *IVFPQIndex) Options() IVFPQOptions { return x.opts }

func (x *IVFPQIndex) Params() VectorParams { return x.params }

func (x *IVFPQIndex) validateVector(vec []float32) error {
	if len(vec) != x.dim {
		return core.Newf(core.KindValidation, "vector dimension %d does not match index dimension %d", len(vec), x.dim)
	}
	for _, f := range vec {
		if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
			return core.Newf(core.KindValidation, "vector contains non-finite value")
		}
	}
	return nil
}

func (x *IVFPQIndex) prepareVector(vec []float32) ([]float32, error) {
	if err := x.validateVector(vec); err != nil {
		return nil, err
	}
	if x.metric == MetricCosine {
		return normalizeVector(vec), nil
	}
	return append([]float32(nil), vec...), nil
}

// Train runs k-means coarse clustering and residual product-quantization
// training. When vectors is empty the vectors queued via Add are used, and all
// queued vectors are then encoded into the index.
func (x *IVFPQIndex) Train(vectors [][]float32) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	prepared := make([][]float32, 0, len(vectors))
	for _, v := range vectors {
		p, err := x.prepareVector(v)
		if err != nil {
			return err
		}
		prepared = append(prepared, p)
	}
	pending := x.pending
	if len(prepared) == 0 {
		for _, p := range pending {
			prepared = append(prepared, p.vec)
		}
	} else if len(pending) > 0 {
		// Explicit training sample: keep queued vectors to encode after training.
	}
	if len(prepared) == 0 {
		return core.Newf(core.KindValidation, "IVF-PQ training requires vectors")
	}
	maxSample := x.opts.TrainSample
	if maxSample <= 0 {
		maxSample = max(256, x.nlist*20)
	}
	samples := prepared
	if len(samples) > maxSample {
		step := float64(len(samples)) / float64(maxSample)
		picked := make([][]float32, maxSample)
		for i := 0; i < maxSample; i++ {
			picked[i] = samples[int(float64(i)*step)]
		}
		samples = picked
	}
	nlist := x.nlist
	if nlist > len(samples) {
		nlist = len(samples)
	}
	if nlist < 1 {
		nlist = 1
	}
	centroids, assign, err := kmeansL2(samples, nlist, x.opts.MaxIter, x.opts.Seed)
	if err != nil {
		return err
	}
	nlist = len(centroids)
	residuals := make([][]float32, len(samples))
	for i, v := range samples {
		res := make([]float32, x.dim)
		c := centroids[assign[i]]
		for d := range v {
			res[d] = v[d] - c[d]
		}
		residuals[i] = res
	}
	codebooks := make([][][]float32, x.m)
	for sub := 0; sub < x.m; sub++ {
		off, sd := x.subOffset[sub], x.subDims[sub]
		subData := make([][]float32, len(residuals))
		for i, r := range residuals {
			subData[i] = r[off : off+sd]
		}
		k := 1 << x.nbits
		if k > len(subData) {
			k = len(subData)
		}
		cb, _, err := kmeansL2(subData, k, x.opts.MaxIter, x.opts.Seed+uint64(sub+1)*7919)
		if err != nil {
			return err
		}
		codebooks[sub] = cb
	}
	x.nlist = nlist
	if x.nprobe > nlist {
		x.nprobe = nlist
	}
	x.centroids = centroids
	x.codebooks = codebooks
	x.trained = true
	x.entries = nil
	x.lists = make([][]int, nlist)
	x.pos = make(map[uint64]int)
	x.tombstones = 0
	x.pending = nil
	for _, q := range pending {
		x.insertTrainedLocked(q.doc, q.vec)
	}
	return nil
}

// Trained reports whether training has completed.
func (x *IVFPQIndex) Trained() bool {
	x.mu.RLock()
	defer x.mu.RUnlock()
	return x.trained
}

// Add inserts or replaces the vector for doc. Before training, vectors are
// queued and encoded by Train.
func (x *IVFPQIndex) Add(doc DocRef, vec []float32) error {
	if doc.DocID == 0 {
		return core.Newf(core.KindValidation, "vector index document id must be non-zero")
	}
	prepared, err := x.prepareVector(vec)
	if err != nil {
		return err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.trained {
		for i := range x.pending {
			if x.pending[i].doc.DocID == doc.DocID {
				x.pending[i] = ivfpqRaw{doc: doc, vec: prepared}
				return nil
			}
		}
		x.pending = append(x.pending, ivfpqRaw{doc: doc, vec: prepared})
		return nil
	}
	x.insertTrainedLocked(doc, prepared)
	return nil
}

// Insert implements the common Index interface; the key encodes the vector.
func (x *IVFPQIndex) Insert(key IndexKey, doc DocRef) error {
	vec, err := DecodeVectorKey(key)
	if err != nil {
		return err
	}
	return x.Add(doc, vec)
}

func (x *IVFPQIndex) insertTrainedLocked(doc DocRef, prepared []float32) {
	if idx, ok := x.pos[doc.DocID]; ok {
		if x.entries[idx] != nil && !x.entries[idx].deleted {
			x.entries[idx].deleted = true
			x.tombstones++
		}
		delete(x.pos, doc.DocID)
	}
	list := x.nearestCentroidLocked(prepared)
	code := x.encodeLocked(prepared, list)
	entry := &ivfpqEntry{doc: doc, list: list, code: code}
	switch x.storage {
	case ivfpqStoreRaw:
		entry.raw = append([]float32(nil), prepared...)
	case ivfpqStoreSQ8:
		entry.sq, entry.scale = QuantizeSQ8(prepared)
	case ivfpqStoreBinary:
		entry.bits, entry.scale = QuantizeBinary(prepared)
	}
	idx := len(x.entries)
	x.entries = append(x.entries, entry)
	x.lists[list] = append(x.lists[list], idx)
	x.pos[doc.DocID] = idx
}

func (x *IVFPQIndex) centroidDistLocked(vec, c []float32) float32 {
	return vecVecDistance(vec, c, x.metric, x.dim)
}

func (x *IVFPQIndex) nearestCentroidLocked(vec []float32) int {
	best := 0
	bestD := float32(math.Inf(1))
	for c := range x.centroids {
		if d := x.centroidDistLocked(vec, x.centroids[c]); d < bestD {
			best, bestD = c, d
		}
	}
	return best
}

func (x *IVFPQIndex) encodeLocked(vec []float32, list int) []byte {
	c := x.centroids[list]
	res := make([]float32, x.dim)
	for d := range vec {
		res[d] = vec[d] - c[d]
	}
	code := make([]byte, x.m)
	for sub := 0; sub < x.m; sub++ {
		off, sd := x.subOffset[sub], x.subDims[sub]
		cb := x.codebooks[sub]
		best, bestD := 0, float64(math.Inf(1))
		for ci, center := range cb {
			var dist float64
			for j := 0; j < sd; j++ {
				d := float64(res[off+j] - center[j])
				dist += d * d
			}
			if dist < bestD {
				best, bestD = ci, dist
			}
		}
		if best > 255 {
			best = 255
		}
		code[sub] = byte(best)
	}
	return code
}

// Search returns the k nearest neighbors among live vectors, optionally
// restricted by filter.
func (x *IVFPQIndex) Search(query []float32, k int, filter func(DocRef) bool) ([]VectorHit, error) {
	prepared, err := x.prepareVector(query)
	if err != nil {
		return nil, err
	}
	if k <= 0 {
		return nil, nil
	}
	x.mu.RLock()
	defer x.mu.RUnlock()
	if !x.trained || x.centroids == nil {
		return nil, core.Newf(core.KindValidation, "IVF-PQ index is not trained")
	}
	if len(x.pos) == 0 {
		return nil, nil
	}
	x.queries.Add(1)
	type probe struct {
		list int
		dist float32
	}
	probes := make([]probe, x.nlist)
	for c := range x.centroids {
		probes[c] = probe{list: c, dist: x.centroidDistLocked(prepared, x.centroids[c])}
	}
	sort.Slice(probes, func(i, j int) bool {
		if probes[i].dist != probes[j].dist {
			return probes[i].dist < probes[j].dist
		}
		return probes[i].list < probes[j].list
	})
	nprobe := min(x.nprobe, x.nlist)
	type candidate struct {
		entry *ivfpqEntry
		dist  float32
	}
	var cands []candidate
	for pi := 0; pi < nprobe; pi++ {
		list := probes[pi].list
		if len(x.lists[list]) == 0 {
			continue
		}
		c := x.centroids[list]
		// ADC lookup table for this list.
		var base float32
		switch x.metric {
		case MetricL2:
			base = 0
		case MetricCosine:
			base = 1 - dot8(prepared, c, x.dim)
		case MetricDot:
			base = -dot8(prepared, c, x.dim)
		}
		tables := make([][]float32, x.m)
		for sub := 0; sub < x.m; sub++ {
			off, sd := x.subOffset[sub], x.subDims[sub]
			cb := x.codebooks[sub]
			tab := make([]float32, len(cb))
			for ci := range cb {
				var v float32
				switch x.metric {
				case MetricL2:
					for j := 0; j < sd; j++ {
						d := (prepared[off+j] - c[off+j]) - cb[ci][j]
						v += d * d
					}
				case MetricCosine, MetricDot:
					var dotv float32
					for j := 0; j < sd; j++ {
						dotv += prepared[off+j] * cb[ci][j]
					}
					v = -dotv
				}
				tab[ci] = v
			}
			tables[sub] = tab
		}
		for _, ei := range x.lists[list] {
			e := x.entries[ei]
			if e == nil || x.pos[e.doc.DocID] != ei {
				continue
			}
			if filter != nil && !filter(e.doc) {
				continue
			}
			approx := base
			valid := true
			for sub := 0; sub < x.m; sub++ {
				ci := int(e.code[sub])
				if ci >= len(tables[sub]) {
					valid = false
					break
				}
				approx += tables[sub][ci]
			}
			if valid {
				cands = append(cands, candidate{entry: e, dist: approx})
			}
		}
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].dist != cands[j].dist {
			return cands[i].dist < cands[j].dist
		}
		return cands[i].entry.doc.DocID < cands[j].entry.doc.DocID
	})
	if x.storage != ivfpqStoreNone && len(cands) > 0 {
		shortlist := min(len(cands), max(k*10, 100))
		for i := range cands[:shortlist] {
			cands[i].dist = x.exactDistanceLocked(cands[i].entry, prepared)
		}
		sort.Slice(cands[:shortlist], func(i, j int) bool {
			if cands[i].dist != cands[j].dist {
				return cands[i].dist < cands[j].dist
			}
			return cands[i].entry.doc.DocID < cands[j].entry.doc.DocID
		})
	}
	if len(cands) > k {
		cands = cands[:k]
	}
	hits := make([]VectorHit, len(cands))
	for i, cand := range cands {
		d := cand.dist
		if x.metric == MetricL2 {
			d = float32(math.Sqrt(max(float64(d), 0)))
		}
		hits[i] = VectorHit{Doc: cand.entry.doc, Distance: d}
	}
	return hits, nil
}

func (x *IVFPQIndex) exactDistanceLocked(e *ivfpqEntry, q []float32) float32 {
	var vec []float32
	switch x.storage {
	case ivfpqStoreRaw:
		vec = e.raw
	case ivfpqStoreSQ8:
		vec = DequantizeSQ8(e.sq, e.scale)
	case ivfpqStoreBinary:
		vec = DequantizeBinary(e.bits, x.dim, e.scale)
	default:
		vec = q
	}
	return vecVecDistance(vec, q, x.metric, x.dim)
}

// Delete soft-deletes the vector for doc.
func (x *IVFPQIndex) Delete(doc DocRef) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.trained {
		out := x.pending[:0]
		for _, p := range x.pending {
			if p.doc.DocID != doc.DocID {
				out = append(out, p)
			}
		}
		x.pending = out
		return nil
	}
	if idx, ok := x.pos[doc.DocID]; ok {
		if x.entries[idx] != nil && !x.entries[idx].deleted {
			x.entries[idx].deleted = true
			x.tombstones++
		}
		delete(x.pos, doc.DocID)
	}
	return nil
}

// Remove implements the common Index interface.
func (x *IVFPQIndex) Remove(_ IndexKey, doc DocRef) error { return x.Delete(doc) }

// LookupEq is unsupported on vector indexes.
func (x *IVFPQIndex) LookupEq(IndexKey) ([]DocRef, error) {
	return nil, core.Newf(core.KindUnsupported, "equality lookup on vector index")
}

// LookupRange is unsupported on vector indexes.
func (x *IVFPQIndex) LookupRange(lo, hi *IndexKey) ([]DocRef, error) {
	return nil, core.Newf(core.KindUnsupported, "range lookup on vector index")
}

// Len returns the number of live vectors.
func (x *IVFPQIndex) Len() int {
	x.mu.RLock()
	defer x.mu.RUnlock()
	if !x.trained {
		return len(x.pending)
	}
	return len(x.pos)
}

// TombstoneCount returns soft-deleted entries awaiting compaction.
func (x *IVFPQIndex) TombstoneCount() int {
	x.mu.RLock()
	defer x.mu.RUnlock()
	return x.tombstones
}

// RebuildCount returns how many rebuilds ran.
func (x *IVFPQIndex) RebuildCount() uint64 {
	x.mu.RLock()
	defer x.mu.RUnlock()
	return x.rebuilds
}

// Stats reports live entries and estimated index memory bytes.
func (x *IVFPQIndex) Stats() IndexStats {
	x.mu.RLock()
	defer x.mu.RUnlock()
	live := uint64(len(x.pos))
	if !x.trained {
		live = uint64(len(x.pending))
	}
	return IndexStats{Entries: live, Bytes: EstimateIVFPQMemory(int(live), x.dim, x.params, x.opts), Lookups: x.queries.Load()}
}

// Rebuild compacts tombstones and re-links lists using the existing codebooks.
func (x *IVFPQIndex) Rebuild() error {
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.trained {
		return nil
	}
	live := make([]*ivfpqEntry, 0, len(x.pos))
	for _, idx := range x.pos {
		if e := x.entries[idx]; e != nil && !e.deleted {
			live = append(live, e)
		}
	}
	sort.Slice(live, func(i, j int) bool { return live[i].doc.DocID < live[j].doc.DocID })
	x.entries = live
	x.pos = make(map[uint64]int, len(live))
	x.lists = make([][]int, x.nlist)
	for idx, e := range live {
		x.pos[e.doc.DocID] = idx
		if e.list >= 0 && e.list < len(x.lists) {
			x.lists[e.list] = append(x.lists[e.list], idx)
		}
	}
	x.tombstones = 0
	x.rebuilds++
	return nil
}

// RebuildFromSource clears the index, retrains on the source vectors and
// re-inserts them.
func (x *IVFPQIndex) RebuildFromSource(iter func(yield func(DocRef, []float32) error) error) error {
	if iter == nil {
		return core.Newf(core.KindValidation, "nil rebuild source")
	}
	seen := make(map[uint64]ivfpqRaw)
	err := iter(func(doc DocRef, vec []float32) error {
		prepared, err := x.prepareVector(vec)
		if err != nil {
			return err
		}
		seen[doc.DocID] = ivfpqRaw{doc: doc, vec: prepared}
		return nil
	})
	if err != nil {
		return err
	}
	if len(seen) == 0 {
		return core.Newf(core.KindValidation, "rebuild source returned no vectors")
	}
	ids := make([]uint64, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	pending := make([]ivfpqRaw, 0, len(seen))
	for _, id := range ids {
		pending = append(pending, seen[id])
	}
	x.mu.Lock()
	x.entries = nil
	x.lists = nil
	x.pos = make(map[uint64]int)
	x.tombstones = 0
	x.trained = false
	x.centroids = nil
	x.codebooks = nil
	x.pending = pending
	x.mu.Unlock()
	if err := x.Train(nil); err != nil {
		return err
	}
	x.mu.Lock()
	x.rebuilds++
	x.mu.Unlock()
	return nil
}

// EstimateIVFPQMemory estimates memory in bytes for n vectors: coarse
// centroids + PQ codebooks + per-entry codes + optional rerank storage.
func EstimateIVFPQMemory(n, dim int, params VectorParams, opts IVFPQOptions) uint64 {
	if n <= 0 || dim <= 0 {
		return 0
	}
	m := opts.M
	if m <= 0 {
		m = min(8, dim)
	}
	if m > dim {
		m = dim
	}
	nbits := opts.NBits
	if nbits == 0 {
		nbits = 8
	}
	if nbits < 1 || nbits > 8 {
		nbits = 8
	}
	nlist := params.NList
	if nlist <= 0 {
		nlist = 16
	}
	k := 1 << nbits
	codebookBytes := uint64(k) * uint64(dim) * 4
	centroidBytes := uint64(nlist) * uint64(dim) * 4
	perEntry := uint64(32 + m)
	if opts.Rerank {
		switch params.Quantizer {
		case "int8", "sq8":
			perEntry += uint64(dim + 4)
		case "binary":
			perEntry += uint64((dim+7)/8 + 4)
		default:
			perEntry += uint64(dim * 4)
		}
	}
	return codebookBytes + centroidBytes + uint64(n)*perEntry
}

// SelectVectorIndexKind chooses HNSW vs IVF-PQ from corpus size and memory
// budget. With a positive budget, HNSW is preferred when it fits; otherwise
// IVF-PQ is chosen when it fits or is the smaller index. With no budget, large
// corpora (>=100k vectors) default to IVF-PQ.
func SelectVectorIndexKind(n, dim int, params VectorParams, opts IVFPQOptions, budgetBytes int64) VectorIndexKind {
	if n <= 0 || dim <= 0 {
		return VectorHNSW
	}
	m := params.M
	if m <= 0 {
		m = 16
	}
	hnsw := EstimateVectorMemory(n, dim, m, false)
	ivf := EstimateIVFPQMemory(n, dim, params, opts)
	if budgetBytes <= 0 {
		if n >= 100000 {
			return VectorIVFPQ
		}
		return VectorHNSW
	}
	budget := uint64(budgetBytes)
	if hnsw <= budget {
		return VectorHNSW
	}
	if ivf <= budget || ivf < hnsw {
		return VectorIVFPQ
	}
	return VectorHNSW
}

// --- k-means (deterministic k-means++ init) ---

func euclidSq(a, b []float32) float64 {
	var sum float64
	for i := range a {
		d := float64(a[i] - b[i])
		sum += d * d
	}
	return sum
}

func kmeansL2(data [][]float32, k, maxIter int, seed uint64) ([][]float32, []int, error) {
	n := len(data)
	if n == 0 || len(data[0]) == 0 {
		return nil, nil, core.Newf(core.KindValidation, "k-means requires non-empty data")
	}
	if k <= 0 {
		return nil, nil, core.Newf(core.KindValidation, "k-means k must be positive")
	}
	if k > n {
		k = n
	}
	dim := len(data[0])
	for _, v := range data {
		if len(v) != dim {
			return nil, nil, core.Newf(core.KindValidation, "k-means vectors have inconsistent dimensions")
		}
	}
	rng := rand.New(rand.NewSource(int64(seed)))
	centroids := make([][]float32, 0, k)
	first := rng.Intn(n)
	centroids = append(centroids, append([]float32(nil), data[first]...))
	dist2 := make([]float64, n)
	for i := range data {
		dist2[i] = euclidSq(data[i], centroids[0])
	}
	for len(centroids) < k {
		var total float64
		for _, d := range dist2 {
			total += d
		}
		if total <= 0 {
			break
		}
		r := rng.Float64() * total
		acc := 0.0
		chosen := n - 1
		for i, d := range dist2 {
			acc += d
			if acc >= r {
				chosen = i
				break
			}
		}
		c := append([]float32(nil), data[chosen]...)
		centroids = append(centroids, c)
		for i := range data {
			if d := euclidSq(data[i], c); d < dist2[i] {
				dist2[i] = d
			}
		}
	}
	k = len(centroids)
	assign := make([]int, n)
	sums := make([][]float64, k)
	for c := range sums {
		sums[c] = make([]float64, dim)
	}
	counts := make([]int, k)
	for iter := 0; iter < maxIter; iter++ {
		for c := range sums {
			clear(sums[c])
			counts[c] = 0
		}
		changed := false
		for i, v := range data {
			best := 0
			bestD := math.Inf(1)
			for c := range centroids {
				if d := euclidSq(v, centroids[c]); d < bestD {
					best, bestD = c, d
				}
			}
			if assign[i] != best {
				assign[i] = best
				changed = true
			}
			counts[best]++
			for j := 0; j < dim; j++ {
				sums[best][j] += float64(v[j])
			}
		}
		for c := range centroids {
			if counts[c] == 0 {
				idx := rng.Intn(n)
				centroids[c] = append([]float32(nil), data[idx]...)
				continue
			}
			for j := 0; j < dim; j++ {
				centroids[c][j] = float32(sums[c][j] / float64(counts[c]))
			}
		}
		if !changed && iter > 0 {
			break
		}
	}
	// Final assignment against converged centroids.
	for i, v := range data {
		best := 0
		bestD := math.Inf(1)
		for c := range centroids {
			if d := euclidSq(v, centroids[c]); d < bestD {
				best, bestD = c, d
			}
		}
		assign[i] = best
	}
	return centroids, assign, nil
}

// --- persistence ---

var ivfpqMagic = [8]byte{'M', 'K', 'I', 'V', 'F', 'P', 'Q', '1'}

const ivfpqFormatVersion uint32 = 1

// Save persists a trained index to path atomically with a trailing CRC32C.
func (x *IVFPQIndex) Save(path string) error {
	x.mu.RLock()
	raw, err := x.encodeSnapshotLocked()
	x.mu.RUnlock()
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return core.Wrap(core.KindIO, err, "create IVF-PQ snapshot directory")
	}
	f, err := os.CreateTemp(dir, ".ivfpq-*.tmp")
	if err != nil {
		return core.Wrap(core.KindIO, err, "create IVF-PQ snapshot temp file")
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if _, err = f.Write(raw); err == nil {
		err = f.Sync()
	}
	if err = errorsJoin(err, f.Close()); err != nil {
		return core.Wrap(core.KindIO, err, "write IVF-PQ snapshot")
	}
	if err = os.Rename(tmp, path); err != nil {
		return core.Wrap(core.KindIO, err, "rename IVF-PQ snapshot")
	}
	return nil
}

// SaveSnapshot is an alias for Save.
func (x *IVFPQIndex) SaveSnapshot(path string) error { return x.Save(path) }

func errorsJoin(err error, others ...error) error {
	for _, e := range others {
		if e == nil {
			continue
		}
		if err == nil {
			err = e
		}
	}
	return err
}

func (x *IVFPQIndex) encodeSnapshotLocked() ([]byte, error) {
	if !x.trained {
		return nil, core.Newf(core.KindValidation, "cannot save an untrained IVF-PQ index")
	}
	var buf []byte
	buf = append(buf, ivfpqMagic[:]...)
	put32 := func(v uint32) {
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], v)
		buf = append(buf, b[:]...)
	}
	put64 := func(v uint64) {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], v)
		buf = append(buf, b[:]...)
	}
	putF32 := func(v float32) { put32(math.Float32bits(v)) }
	put32(ivfpqFormatVersion)
	put32(uint32(x.dim))
	put32(uint32(x.metric))
	put32(uint32(x.nlist))
	put32(uint32(x.nprobe))
	put32(uint32(x.m))
	put32(uint32(x.nbits))
	put64(x.opts.Seed)
	put32(uint32(x.opts.TrainSample))
	put32(uint32(x.opts.MaxIter))
	var flags uint32
	if x.opts.Rerank {
		flags |= 1
	}
	flags |= uint32(x.storage) << 8
	put32(flags)
	specJSON, err := json.Marshal(x.spec)
	if err != nil {
		return nil, err
	}
	put32(uint32(len(specJSON)))
	buf = append(buf, specJSON...)
	for _, c := range x.centroids {
		for _, f := range c {
			putF32(f)
		}
	}
	for sub := 0; sub < x.m; sub++ {
		put32(uint32(x.subDims[sub]))
		put32(uint32(len(x.codebooks[sub])))
		for _, center := range x.codebooks[sub] {
			for _, f := range center {
				putF32(f)
			}
		}
	}
	live := make([]*ivfpqEntry, 0, len(x.pos))
	for _, idx := range x.pos {
		if e := x.entries[idx]; e != nil {
			live = append(live, e)
		}
	}
	sort.Slice(live, func(i, j int) bool { return live[i].doc.DocID < live[j].doc.DocID })
	put32(uint32(len(live)))
	for _, e := range live {
		put64(e.doc.DocID)
		put64(e.doc.Version)
		put32(uint32(e.list))
		buf = append(buf, e.code...)
		switch x.storage {
		case ivfpqStoreRaw:
			for _, f := range e.raw {
				putF32(f)
			}
		case ivfpqStoreSQ8:
			for _, v := range e.sq {
				buf = append(buf, byte(v))
			}
			putF32(e.scale)
		case ivfpqStoreBinary:
			buf = append(buf, e.bits...)
			putF32(e.scale)
		}
	}
	sum := crc32.Checksum(buf, crc32.MakeTable(crc32.Castagnoli))
	put32(sum)
	return buf, nil
}

// Load replaces the index state from a snapshot written by Save.
func (x *IVFPQIndex) Load(path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return core.Wrap(core.KindIO, err, "read IVF-PQ snapshot")
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.decodeSnapshotLocked(raw)
}

// LoadSnapshot is an alias for Load.
func (x *IVFPQIndex) LoadSnapshot(path string) error { return x.Load(path) }

func (x *IVFPQIndex) decodeSnapshotLocked(raw []byte) error {
	if len(raw) < len(ivfpqMagic)+4 {
		return core.Newf(core.KindCorrupt, "IVF-PQ snapshot too short")
	}
	for i := range ivfpqMagic {
		if raw[i] != ivfpqMagic[i] {
			return core.Newf(core.KindCorrupt, "invalid IVF-PQ snapshot magic")
		}
	}
	wantCRC := binary.LittleEndian.Uint32(raw[len(raw)-4:])
	body := raw[:len(raw)-4]
	if got := crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli)); got != wantCRC {
		return core.Newf(core.KindCorrupt, "IVF-PQ snapshot checksum mismatch")
	}
	pos := len(ivfpqMagic)
	corrupt := func(msg string) error { return core.Newf(core.KindCorrupt, "IVF-PQ snapshot: %s", msg) }
	read32 := func() (uint32, error) {
		if pos+4 > len(body) {
			return 0, corrupt("truncated")
		}
		v := binary.LittleEndian.Uint32(body[pos:])
		pos += 4
		return v, nil
	}
	read64 := func() (uint64, error) {
		if pos+8 > len(body) {
			return 0, corrupt("truncated")
		}
		v := binary.LittleEndian.Uint64(body[pos:])
		pos += 8
		return v, nil
	}
	readF32 := func() (float32, error) {
		v, err := read32()
		if err != nil {
			return 0, err
		}
		return math.Float32frombits(v), nil
	}
	ver, err := read32()
	if err != nil {
		return err
	}
	if ver != ivfpqFormatVersion {
		return core.Newf(core.KindUnsupported, "unsupported IVF-PQ snapshot version %d", ver)
	}
	dimU, err := read32()
	if err != nil {
		return err
	}
	metricU, err := read32()
	if err != nil {
		return err
	}
	nlistU, err := read32()
	if err != nil {
		return err
	}
	nprobeU, err := read32()
	if err != nil {
		return err
	}
	mU, err := read32()
	if err != nil {
		return err
	}
	nbitsU, err := read32()
	if err != nil {
		return err
	}
	seed, err := read64()
	if err != nil {
		return err
	}
	trainSample, err := read32()
	if err != nil {
		return err
	}
	maxIter, err := read32()
	if err != nil {
		return err
	}
	flags, err := read32()
	if err != nil {
		return err
	}
	dim, nlist, nprobe, m, nbits := int(dimU), int(nlistU), int(nprobeU), int(mU), int(nbitsU)
	if dim <= 0 || dim > 1<<20 || nlist <= 0 || nlist > 1<<20 || nprobe <= 0 || nprobe > nlist || m <= 0 || m > dim || nbits < 1 || nbits > 8 {
		return corrupt("invalid header parameters")
	}
	if VectorMetric(metricU) > MetricL2 {
		return corrupt("invalid vector metric")
	}
	specLen, err := read32()
	if err != nil {
		return err
	}
	if uint64(specLen) > uint64(len(body)-pos) {
		return corrupt("spec length out of range")
	}
	var spec IndexSpec
	if err := json.Unmarshal(body[pos:pos+int(specLen)], &spec); err != nil {
		return core.Newf(core.KindCorrupt, "IVF-PQ snapshot spec: %v", err)
	}
	pos += int(specLen)
	centroids := make([][]float32, nlist)
	for i := range centroids {
		c := make([]float32, dim)
		for d := range c {
			f, err := readF32()
			if err != nil {
				return err
			}
			c[d] = f
		}
		centroids[i] = c
	}
	subDims := make([]int, m)
	subOffset := make([]int, m)
	codebooks := make([][][]float32, m)
	off := 0
	for sub := 0; sub < m; sub++ {
		sd, err := read32()
		if err != nil {
			return err
		}
		k, err := read32()
		if err != nil {
			return err
		}
		if sd == 0 || int(sd) > dim || k == 0 || int(k) > 1<<nbits {
			return corrupt("invalid subquantizer dimensions")
		}
		subDims[sub] = int(sd)
		subOffset[sub] = off
		off += int(sd)
		cb := make([][]float32, int(k))
		for ci := range cb {
			center := make([]float32, int(sd))
			for j := range center {
				f, err := readF32()
				if err != nil {
					return err
				}
				center[j] = f
			}
			cb[ci] = center
		}
		codebooks[sub] = cb
	}
	if off != dim {
		return corrupt("subquantizer dimensions do not sum to dim")
	}
	count, err := read32()
	if err != nil {
		return err
	}
	if count > uint32(len(body)) {
		return corrupt("entry count out of range")
	}
	storage := ivfpqStorage((flags >> 8) & 0xff)
	if storage > ivfpqStoreBinary {
		return corrupt("invalid storage mode")
	}
	rerank := flags&1 != 0
	if !rerank {
		storage = ivfpqStoreNone
	}
	entries := make([]*ivfpqEntry, 0, count)
	lists := make([][]int, nlist)
	posMap := make(map[uint64]int, count)
	for i := uint32(0); i < count; i++ {
		docID, err := read64()
		if err != nil {
			return err
		}
		version, err := read64()
		if err != nil {
			return err
		}
		list, err := read32()
		if err != nil {
			return err
		}
		if int(list) >= nlist {
			return corrupt("entry list out of range")
		}
		if pos+m > len(body) {
			return corrupt("truncated entry code")
		}
		code := append([]byte(nil), body[pos:pos+m]...)
		pos += m
		for sub, codeVal := range code {
			if int(codeVal) >= len(codebooks[sub]) {
				return corrupt("entry code out of range")
			}
		}
		e := &ivfpqEntry{doc: DocRef{DocID: docID, Version: version}, list: int(list), code: code}
		switch storage {
		case ivfpqStoreRaw:
			e.raw = make([]float32, dim)
			for d := range e.raw {
				f, err := readF32()
				if err != nil {
					return err
				}
				e.raw[d] = f
			}
		case ivfpqStoreSQ8:
			if pos+dim+4 > len(body) {
				return corrupt("truncated SQ8 entry")
			}
			e.sq = make([]int8, dim)
			for d := range e.sq {
				e.sq[d] = int8(body[pos])
				pos++
			}
			f, err := readF32()
			if err != nil {
				return err
			}
			e.scale = f
		case ivfpqStoreBinary:
			nbytes := (dim + 7) / 8
			if pos+nbytes+4 > len(body) {
				return corrupt("truncated binary entry")
			}
			e.bits = append([]byte(nil), body[pos:pos+nbytes]...)
			pos += nbytes
			f, err := readF32()
			if err != nil {
				return err
			}
			e.scale = f
		}
		idx := len(entries)
		entries = append(entries, e)
		lists[e.list] = append(lists[e.list], idx)
		posMap[docID] = idx
	}
	if pos != len(body) {
		return corrupt("trailing bytes")
	}
	x.spec = spec
	x.dim = dim
	x.metric = VectorMetric(metricU)
	x.nlist = nlist
	x.nprobe = nprobe
	x.m = m
	x.nbits = nbits
	x.opts = IVFPQOptions{
		M:           m,
		NBits:       nbits,
		Seed:        seed,
		TrainSample: int(trainSample),
		MaxIter:     int(maxIter),
		Rerank:      rerank,
	}
	x.subDims = subDims
	x.subOffset = subOffset
	x.centroids = centroids
	x.codebooks = codebooks
	x.entries = entries
	x.lists = lists
	x.pos = posMap
	x.pending = nil
	x.tombstones = 0
	x.trained = true
	x.storage = storage
	x.params = VectorParams{Dim: dim, Metric: x.metric, NList: nlist, NProbe: nprobe}
	switch storage {
	case ivfpqStoreSQ8:
		x.params.Quantizer = "int8"
	case ivfpqStoreBinary:
		x.params.Quantizer = "binary"
	}
	return nil
}

var _ Index = (*IVFPQIndex)(nil)
