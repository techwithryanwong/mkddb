package index

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// VectorIndex implements HNSW (default) + IVF-PQ + scalar quantization, with
// metadata pre/post filtering and hybrid (vector + BM25 RRF) support.
//
// M6-02 implements the HNSW graph (M, efConstruction, efSearch), cosine/dot/L2
// metrics, a filtering hook evaluated during layer-0 traversal, SQ8 int8
// quantization, soft-delete tombstones with compaction/rebuild, CRC-protected
// persistence snapshots and a WAL of upserts, and corruption detection (the
// caller can rebuild from source when OpenVectorIndex returns KindCorrupt).
//
// Distance conventions (VectorHit.Distance):
//   - MetricL2: Euclidean distance (>= 0)
//   - MetricCosine: 1 - cosine similarity (vectors normalized at insert)
//   - MetricDot: negative dot product (smaller is closer)
type VectorIndexKind uint8

const (
	VectorHNSW VectorIndexKind = iota
	VectorIVFPQ
)

// VectorHit is one ANN result.
type VectorHit struct {
	Doc      DocRef
	Distance float32
}

// VectorIndex is the vector index.
type VectorIndex struct {
	spec   IndexSpec
	params VectorParams
	kind   VectorIndexKind

	mu       sync.RWMutex
	dim      int
	metric   VectorMetric
	m        int
	efC      int
	efS      int
	quant    bool
	nodes    []hnswNode
	pos      map[uint64]int32
	entry    int32
	maxLevel int
	tombs    int
	rebuilds uint64
	walPath  string
	walFile  *os.File
	visPool  sync.Pool
	buildVis visitedSet
}

// NewVectorIndex creates an in-memory vector index.
func NewVectorIndex(spec IndexSpec, params VectorParams, kind VectorIndexKind) (*VectorIndex, error) {
	if kind == VectorIVFPQ {
		return nil, core.Newf(core.KindUnsupported, "IVF-PQ vector index is not implemented in M6-02")
	}
	if kind != VectorHNSW {
		return nil, core.Newf(core.KindValidation, "unknown vector index kind %d", kind)
	}
	if params.Dim == 0 && spec.Vector != nil {
		params.Dim = spec.Vector.Dim
		if params.Metric == 0 && spec.Vector.Metric != 0 {
			params.Metric = spec.Vector.Metric
		}
		if params.M == 0 {
			params.M = spec.Vector.M
		}
		if params.EfConstruction == 0 {
			params.EfConstruction = spec.Vector.EfConstruction
		}
		if params.Quantizer == "" {
			params.Quantizer = spec.Vector.Quantizer
		}
	}
	if params.Dim <= 0 {
		return nil, core.Newf(core.KindValidation, "vector index requires Dim > 0")
	}
	if params.Metric > MetricL2 {
		return nil, core.Newf(core.KindValidation, "invalid vector metric %d", params.Metric)
	}
	if params.M == 0 {
		params.M = 16
	}
	if params.M < 2 {
		return nil, core.Newf(core.KindValidation, "vector M must be >= 2")
	}
	if params.EfConstruction == 0 {
		params.EfConstruction = 100
	}
	if params.EfConstruction < params.M {
		params.EfConstruction = params.M
	}
	quant := false
	switch params.Quantizer {
	case "", "none":
	case "int8", "sq8":
		quant = true
	default:
		return nil, core.Newf(core.KindValidation, "unsupported vector quantizer %q", params.Quantizer)
	}
	spec.Vector = &VectorParams{
		Dim:            params.Dim,
		Metric:         params.Metric,
		M:              params.M,
		EfConstruction: params.EfConstruction,
		Quantizer:      params.Quantizer,
	}
	v := &VectorIndex{
		spec:     spec,
		params:   params,
		kind:     kind,
		dim:      params.Dim,
		metric:   params.Metric,
		m:        params.M,
		efC:      params.EfConstruction,
		efS:      64,
		quant:    quant,
		pos:      make(map[uint64]int32),
		entry:    -1,
		maxLevel: -1,
	}
	v.visPool = sync.Pool{New: func() any { return &visitedSet{} }}
	return v, nil
}

// Spec returns the index spec.
func (v *VectorIndex) Spec() *IndexSpec { return &v.spec }

// Params returns the effective vector parameters.
func (v *VectorIndex) Params() VectorParams {
	return VectorParams{Dim: v.dim, Metric: v.metric, M: v.m, EfConstruction: v.efC, Quantizer: v.params.Quantizer}
}

// SetEfSearch overrides the search candidate list size (query-time recall knob).
func (v *VectorIndex) SetEfSearch(ef int) {
	if ef < 1 {
		ef = 1
	}
	v.mu.Lock()
	v.efS = ef
	v.mu.Unlock()
}

// EfSearch returns the current search ef.
func (v *VectorIndex) EfSearch() int {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.efS
}

// EncodeVectorKey encodes a vector into an IndexKey for the common Index API.
func EncodeVectorKey(vec []float32) IndexKey {
	b := make([]byte, 4*len(vec))
	for i, f := range vec {
		binary.LittleEndian.PutUint32(b[4*i:], math.Float32bits(f))
	}
	return IndexKey{Bytes: b}
}

// DecodeVectorKey decodes an IndexKey produced by EncodeVectorKey.
func DecodeVectorKey(k IndexKey) ([]float32, error) {
	if len(k.Bytes) == 0 || len(k.Bytes)%4 != 0 {
		return nil, core.Newf(core.KindValidation, "invalid vector key length %d", len(k.Bytes))
	}
	n := len(k.Bytes) / 4
	out := make([]float32, n)
	for i := 0; i < n; i++ {
		out[i] = math.Float32frombits(binary.LittleEndian.Uint32(k.Bytes[4*i:]))
	}
	return out, nil
}

func (v *VectorIndex) validateVector(vec []float32) error {
	if len(vec) != v.dim {
		return core.Newf(core.KindValidation, "vector dimension %d does not match index dimension %d", len(vec), v.dim)
	}
	for _, f := range vec {
		if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
			return core.Newf(core.KindValidation, "vector contains non-finite value")
		}
	}
	return nil
}

// Add inserts or replaces the vector for doc.
func (v *VectorIndex) Add(doc DocRef, vec []float32) error {
	key := EncodeVectorKey(vec)
	return v.Insert(key, doc)
}

// Insert inserts a vector encoded as an IndexKey for doc.
func (v *VectorIndex) Insert(key IndexKey, doc DocRef) error {
	vec, err := DecodeVectorKey(key)
	if err != nil {
		return err
	}
	if err := v.validateVector(vec); err != nil {
		return err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.insertLocked(doc, vec, true)
}

func (v *VectorIndex) insertLocked(doc DocRef, vec []float32, writeWAL bool) error {
	if v.quant {
		code, scale := QuantizeSQ8(vec)
		v.insertNodeLocked(doc, vec, code, scale)
	} else {
		v.insertNodeLocked(doc, vec, nil, 0)
	}
	if writeWAL {
		v.walAppendLocked(1, doc, vec)
	}
	live := v.liveLocked()
	if v.tombs > 16 && v.tombs > len(v.nodes)/4 && live > 0 {
		v.rebuildLocked()
	}
	return nil
}

func (v *VectorIndex) insertNodeLocked(doc DocRef, vec []float32, code []int8, scale float32) {
	// Replace an existing live entry: tombstone the old node first.
	if old, ok := v.pos[doc.DocID]; ok && int(old) < len(v.nodes) {
		if !v.nodes[old].deleted {
			v.nodes[old].deleted = true
			v.tombs++
		}
	}
	prepared := vec
	if v.metric == MetricCosine {
		prepared = normalizeVector(vec)
	} else {
		prepared = append([]float32(nil), vec...)
	}
	mL := 1 / math.Log(float64(v.m))
	if mL <= 0 {
		mL = 0.5
	}
	level := deterministicLevel(doc.DocID, doc.Version, mL)
	if level < 0 {
		level = 0
	}
	node := hnswNode{doc: doc, level: level, links: make([][]int32, level+1)}
	if v.quant {
		node.code = code
		node.scale = scale
	} else {
		node.vec = prepared
	}
	idx := int32(len(v.nodes))
	v.nodes = append(v.nodes, node)
	v.pos[doc.DocID] = idx
	v.insertGraphLocked(idx)
}

func (v *VectorIndex) liveLocked() int {
	n := len(v.nodes) - v.tombs
	if n < 0 {
		n = 0
	}
	return n
}

// Remove soft-deletes the vector for doc (key is ignored for identity).
func (v *VectorIndex) Remove(key IndexKey, doc DocRef) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if idx, ok := v.pos[doc.DocID]; ok && int(idx) < len(v.nodes) {
		if !v.nodes[idx].deleted {
			v.nodes[idx].deleted = true
			v.tombs++
		}
	}
	v.walAppendLocked(2, doc, nil)
	return nil
}

// Delete removes a document's vector by DocRef.
func (v *VectorIndex) Delete(doc DocRef) error { return v.Remove(IndexKey{}, doc) }

// Search returns the k nearest neighbors, optionally restricted by filter
// (filter is evaluated for candidates encountered during layer-0 traversal).
func (v *VectorIndex) Search(query []float32, k int, filter func(DocRef) bool) ([]VectorHit, error) {
	if err := v.validateVector(query); err != nil {
		return nil, err
	}
	if k <= 0 {
		return nil, nil
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.entry < 0 || len(v.nodes) == 0 {
		return nil, nil
	}
	q := query
	if v.metric == MetricCosine {
		q = normalizeVector(query)
	}
	ep := v.entry
	for l := v.maxLevel; l > 0; l-- {
		ep = v.greedyDescendQuery(ep, q, l)
	}
	ef := v.efS
	if ef < k {
		ef = k
	}
	vis := v.visPool.Get().(*visitedSet)
	defer v.visPool.Put(vis)
	distTo := func(i int32) float32 { return v.queryDistNode(&v.nodes[i], q) }
	allow := func(i int32) bool {
		n := &v.nodes[i]
		if n.deleted {
			return false
		}
		if filter != nil && !filter(n.doc) {
			return false
		}
		return true
	}
	res := v.searchLayer(ep, distTo, ef, 0, allow, vis)
	if len(res) > k {
		res = res[:k]
	}
	hits := make([]VectorHit, len(res))
	for i, r := range res {
		d := r.dist
		if v.metric == MetricL2 {
			d = float32(math.Sqrt(float64(d)))
		}
		hits[i] = VectorHit{Doc: v.nodes[r.idx].doc, Distance: d}
	}
	return hits, nil
}

// LookupEq and LookupRange are unsupported on vector indexes.
func (v *VectorIndex) LookupEq(k IndexKey) ([]DocRef, error) {
	return nil, core.Newf(core.KindUnsupported, "equality lookup on vector index")
}

func (v *VectorIndex) LookupRange(lo, hi *IndexKey) ([]DocRef, error) {
	return nil, core.Newf(core.KindUnsupported, "range lookup on vector index")
}

// Stats reports live entries and estimated memory bytes.
func (v *VectorIndex) Stats() IndexStats {
	v.mu.RLock()
	defer v.mu.RUnlock()
	live := uint64(v.liveLocked())
	return IndexStats{Entries: live, Bytes: EstimateVectorMemory(int(live), v.dim, v.m, v.quant)}
}

// Len returns the number of live vectors.
func (v *VectorIndex) Len() int {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.liveLocked()
}

// TombstoneCount returns the number of soft-deleted entries awaiting rebuild.
func (v *VectorIndex) TombstoneCount() int {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.tombs
}

// RebuildCount returns how many times the graph was rebuilt.
func (v *VectorIndex) RebuildCount() uint64 {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.rebuilds
}

// HasDoc reports whether a live entry exists for doc.
func (v *VectorIndex) HasDoc(doc DocRef) bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	idx, ok := v.pos[doc.DocID]
	return ok && int(idx) < len(v.nodes) && !v.nodes[idx].deleted && v.nodes[idx].doc.Version == doc.Version
}

// Rebuild removes tombstones and deterministically reconstructs the HNSW graph
// from the remaining live vectors.
func (v *VectorIndex) Rebuild() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.rebuildLocked()
	return nil
}

// RebuildFromSource clears the index and re-inserts every vector yielded by
// iter. It is used to recover from a corrupt snapshot or to bootstrap an index
// from collection data.
func (v *VectorIndex) RebuildFromSource(iter func(yield func(DocRef, []float32) error) error) error {
	if iter == nil {
		return core.Newf(core.KindValidation, "nil rebuild source")
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.nodes = nil
	v.pos = make(map[uint64]int32)
	v.entry = -1
	v.maxLevel = -1
	v.tombs = 0
	err := iter(func(doc DocRef, vec []float32) error {
		if err := v.validateVector(vec); err != nil {
			return err
		}
		if v.quant {
			code, scale := QuantizeSQ8(vec)
			v.insertNodeLocked(doc, vec, code, scale)
		} else {
			v.insertNodeLocked(doc, vec, nil, 0)
		}
		return nil
	})
	if err != nil {
		return err
	}
	v.rebuilds++
	return nil
}

// QuantizeSQ8 quantizes a vector to per-vector symmetric int8 codes with a
// single float scale. Dequantized error is bounded by scale/2 per dimension.
func QuantizeSQ8(vec []float32) ([]int8, float32) {
	if len(vec) == 0 {
		return nil, 0
	}
	var maxAbs float32
	for _, f := range vec {
		a := f
		if a < 0 {
			a = -a
		}
		if a > maxAbs {
			maxAbs = a
		}
	}
	code := make([]int8, len(vec))
	if maxAbs == 0 {
		return code, 0
	}
	scale := maxAbs / 127
	inv := 1 / scale
	for i, f := range vec {
		q := math.Round(float64(f * inv))
		if q > 127 {
			q = 127
		}
		if q < -127 {
			q = -127
		}
		code[i] = int8(q)
	}
	return code, scale
}

// DequantizeSQ8 expands int8 codes using scale.
func DequantizeSQ8(code []int8, scale float32) []float32 {
	out := make([]float32, len(code))
	for i, c := range code {
		out[i] = float32(c) * scale
	}
	return out
}

// EstimateVectorMemory is the memory accounting formula for an HNSW index:
// per-vector storage (quantized int8+scale or float32) plus fixed node/edge
// overhead (average level links).
func EstimateVectorMemory(n, dim, m int, quantized bool) uint64 {
	if n <= 0 {
		return 0
	}
	if m <= 0 {
		m = 16
	}
	vecBytes := dim * 4
	if quantized {
		vecBytes = dim + 4
	}
	// Node struct ~ 96 bytes (doc ref, slice headers, links header) plus
	// average links: level 0 has 2M links, upper layers average ~ M/(M-1) nodes.
	links := uint64((2*m + m/max(1, m-1)) * 4)
	per := uint64(vecBytes) + links + 96
	return uint64(n) * per
}

// MemoryBytes returns estimated memory usage in bytes.
func (v *VectorIndex) MemoryBytes() uint64 {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return EstimateVectorMemory(v.liveLocked(), v.dim, v.m, v.quant)
}

// --- persistence (snapshot + WAL upserts) ---

var vectorSnapshotMagic = [8]byte{'M', 'K', 'V', 'E', 'C', '0', '0', '1'}

const vectorSnapshotVersion = 1

func (v *VectorIndex) encodeSnapshotLocked() []byte {
	buf := make([]byte, 0, 256)
	buf = append(buf, vectorSnapshotMagic[:]...)
	var tmp [8]byte
	put32 := func(x uint32) {
		binary.LittleEndian.PutUint32(tmp[:4], x)
		buf = append(buf, tmp[:4]...)
	}
	put64 := func(x uint64) {
		binary.LittleEndian.PutUint64(tmp[:8], x)
		buf = append(buf, tmp[:8]...)
	}
	put32(vectorSnapshotVersion)
	flags := uint32(0)
	if v.quant {
		flags |= 1
	}
	put32(flags)
	put32(uint32(v.dim))
	put32(uint32(v.metric))
	put32(uint32(v.m))
	put32(uint32(v.efC))
	put32(uint32(v.efS))
	put32(uint32(len(v.nodes)))
	put32(uint32(v.entry))
	put32(uint32(v.maxLevel))
	put32(uint32(v.tombs))
	for i := range v.nodes {
		n := &v.nodes[i]
		put64(n.doc.DocID)
		put64(n.doc.Version)
		f := byte(0)
		if n.deleted {
			f |= 1
		}
		buf = append(buf, f, byte(n.level))
		if v.quant {
			put32(math.Float32bits(n.scale))
			for _, c := range n.code {
				buf = append(buf, byte(c))
			}
		} else {
			for _, f := range n.vec {
				put32(math.Float32bits(f))
			}
		}
		for l := 0; l <= n.level; l++ {
			links := n.links[l]
			if len(links) > 0xffff {
				links = links[:0xffff]
			}
			x := uint32(len(links))
			binary.LittleEndian.PutUint32(tmp[:4], x)
			buf = append(buf, tmp[:4]...)
			for _, nb := range links {
				binary.LittleEndian.PutUint32(tmp[:4], uint32(nb))
				buf = append(buf, tmp[:4]...)
			}
		}
	}
	crc := crc32.ChecksumIEEE(buf)
	binary.LittleEndian.PutUint32(tmp[:4], crc)
	buf = append(buf, tmp[:4]...)
	return buf
}

func (v *VectorIndex) decodeSnapshotLocked(data []byte) error {
	if len(data) < len(vectorSnapshotMagic)+4 {
		return core.Newf(core.KindCorrupt, "vector snapshot too short")
	}
	body := data[:len(data)-4]
	want := binary.LittleEndian.Uint32(data[len(data)-4:])
	if crc32.ChecksumIEEE(body) != want {
		return core.Newf(core.KindCorrupt, "vector snapshot checksum mismatch")
	}
	if string(body[:8]) != string(vectorSnapshotMagic[:]) {
		return core.Newf(core.KindCorrupt, "vector snapshot magic mismatch")
	}
	r := snapReader{b: body[8:]}
	ver, err := r.u32()
	if err != nil || ver != vectorSnapshotVersion {
		return core.Newf(core.KindCorrupt, "vector snapshot version unsupported: %v", err)
	}
	flags, err := r.u32()
	if err != nil {
		return core.Newf(core.KindCorrupt, "truncated vector snapshot")
	}
	quantFlag := flags&1 != 0
	dim, err1 := r.u32()
	metric, err2 := r.u32()
	m, err3 := r.u32()
	efC, err4 := r.u32()
	efS, err5 := r.u32()
	count, err6 := r.u32()
	entry, err7 := r.u32()
	maxLevel, err8 := r.u32()
	tombs, err9 := r.u32()
	if errs := []error{err1, err2, err3, err4, err5, err6, err7, err8, err9}; anyErr(errs) != nil {
		return core.Newf(core.KindCorrupt, "truncated vector snapshot header")
	}
	if dim != uint32(v.dim) || metric != uint32(v.metric) {
		return core.Newf(core.KindCorrupt, "vector snapshot parameters do not match index")
	}
	if count > 1<<28 {
		return core.Newf(core.KindCorrupt, "vector snapshot node count out of range")
	}
	nodes := make([]hnswNode, 0, count)
	pos := make(map[uint64]int32, count)
	for i := uint32(0); i < count; i++ {
		docID, e1 := r.u64()
		version, e2 := r.u64()
		fl, e3 := r.u8()
		levelB, e4 := r.u8()
		if anyErr([]error{e1, e2, e3, e4}) != nil {
			return core.Newf(core.KindCorrupt, "truncated vector snapshot node")
		}
		level := int(levelB)
		if level > 32 {
			return core.Newf(core.KindCorrupt, "vector snapshot level out of range")
		}
		n := hnswNode{doc: DocRef{DocID: docID, Version: version}, level: level, deleted: fl&1 != 0, links: make([][]int32, level+1)}
		if quantFlag {
			sbits, e := r.u32()
			if e != nil {
				return core.Newf(core.KindCorrupt, "truncated vector snapshot scale")
			}
			n.scale = math.Float32frombits(sbits)
			code := make([]int8, dim)
			for j := range code {
				b, e := r.u8()
				if e != nil {
					return core.Newf(core.KindCorrupt, "truncated vector snapshot code")
				}
				code[j] = int8(b)
			}
			n.code = code
		} else {
			vec := make([]float32, dim)
			for j := range vec {
				bits, e := r.u32()
				if e != nil {
					return core.Newf(core.KindCorrupt, "truncated vector snapshot vector")
				}
				vec[j] = math.Float32frombits(bits)
			}
			n.vec = vec
		}
		for l := 0; l <= level; l++ {
			ln, e := r.u32()
			if e != nil {
				return core.Newf(core.KindCorrupt, "truncated vector snapshot links")
			}
			if ln > count {
				return core.Newf(core.KindCorrupt, "vector snapshot link count out of range")
			}
			links := make([]int32, ln)
			for j := range links {
				x, e := r.u32()
				if e != nil {
					return core.Newf(core.KindCorrupt, "truncated vector snapshot link")
				}
				if x >= count {
					return core.Newf(core.KindCorrupt, "vector snapshot link index out of range")
				}
				links[j] = int32(x)
			}
			n.links[l] = links
		}
		nodes = append(nodes, n)
		pos[docID] = int32(i)
	}
	if r.remaining() != 0 {
		return core.Newf(core.KindCorrupt, "vector snapshot has trailing bytes")
	}
	if count > 0 && int32(entry) >= int32(count) && entry != 0xffffffff {
		return core.Newf(core.KindCorrupt, "vector snapshot entry point out of range")
	}
	if count > 0 && int(maxLevel) > 32 {
		return core.Newf(core.KindCorrupt, "vector snapshot max level out of range")
	}
	v.nodes = nodes
	v.pos = pos
	if count == 0 {
		v.entry = -1
		v.maxLevel = -1
	} else {
		v.entry = int32(entry)
		v.maxLevel = int(maxLevel)
	}
	v.tombs = int(tombs)
	if v.tombs < 0 || v.tombs > len(nodes) {
		v.tombs = 0
		for i := range nodes {
			if nodes[i].deleted {
				v.tombs++
			}
		}
	}
	v.quant = quantFlag
	v.efC = int(efC)
	v.efS = int(efS)
	v.m = int(m)
	return nil
}

type snapReader struct{ b []byte }

func (r *snapReader) u8() (byte, error) {
	if len(r.b) < 1 {
		return 0, errors.New("eof")
	}
	x := r.b[0]
	r.b = r.b[1:]
	return x, nil
}

func (r *snapReader) u32() (uint32, error) {
	if len(r.b) < 4 {
		return 0, errors.New("eof")
	}
	x := binary.LittleEndian.Uint32(r.b[:4])
	r.b = r.b[4:]
	return x, nil
}

func (r *snapReader) u64() (uint64, error) {
	if len(r.b) < 8 {
		return 0, errors.New("eof")
	}
	x := binary.LittleEndian.Uint64(r.b[:8])
	r.b = r.b[8:]
	return x, nil
}

func (r *snapReader) remaining() int { return len(r.b) }

func anyErr(errs []error) error {
	for _, e := range errs {
		if e != nil {
			return e
		}
	}
	return nil
}

// SaveSnapshot writes a CRC-protected snapshot atomically. If a WAL is
// attached, it is truncated only after the snapshot is durably renamed.
func (v *VectorIndex) SaveSnapshot(path string) error {
	v.mu.Lock()
	data := v.encodeSnapshotLocked()
	v.mu.Unlock()
	if err := writeFileAtomic(path, data, 0o600); err != nil {
		return err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.walFile != nil {
		_ = v.walFile.Close()
		v.walFile = nil
		if err := os.Truncate(v.walPath, 0); err != nil {
			return err
		}
		f, err := os.OpenFile(v.walPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return err
		}
		v.walFile = f
	}
	return nil
}

func writeFileAtomic(path string, data []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return nil
}

// LoadSnapshot loads a snapshot file into the index, returning KindCorrupt on
// checksum, magic, or structural errors.
func (v *VectorIndex) LoadSnapshot(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return core.Newf(core.KindNotFound, "vector snapshot %q not found", path)
		}
		return core.Wrap(core.KindIO, err, "read vector snapshot")
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.decodeSnapshotLocked(data)
}

const (
	walOpUpsert byte = 1
	walOpDelete byte = 2
)

func (v *VectorIndex) walAppendLocked(op byte, doc DocRef, vec []float32) {
	if v.walFile == nil {
		return
	}
	body := make([]byte, 0, 21+4*len(vec))
	body = append(body, op)
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], doc.DocID)
	body = append(body, tmp[:]...)
	binary.LittleEndian.PutUint64(tmp[:], doc.Version)
	body = append(body, tmp[:]...)
	if op == walOpUpsert {
		binary.LittleEndian.PutUint32(tmp[:4], uint32(len(vec)))
		body = append(body, tmp[:4]...)
		for _, f := range vec {
			binary.LittleEndian.PutUint32(tmp[:4], math.Float32bits(f))
			body = append(body, tmp[:4]...)
		}
	}
	frame := make([]byte, 0, 4+len(body)+4)
	binary.LittleEndian.PutUint32(tmp[:4], uint32(len(body)))
	frame = append(frame, tmp[:4]...)
	frame = append(frame, body...)
	binary.LittleEndian.PutUint32(tmp[:4], crc32.ChecksumIEEE(body))
	frame = append(frame, tmp[:4]...)
	_, _ = v.walFile.Write(frame)
	_ = v.walFile.Sync()
}

// ReplayWAL applies WAL upsert/delete records to the index. A torn or corrupt
// tail record is ignored (crash safety); records before it are applied.
func (v *VectorIndex) ReplayWAL(path string) (int, error) {
	if path == "" {
		return 0, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, core.Wrap(core.KindIO, err, "read vector WAL")
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	count := 0
	off := 0
	for off+8 <= len(data) {
		n := int(binary.LittleEndian.Uint32(data[off : off+4]))
		if n < 17 || n > 4+(4<<20) || off+4+n+4 > len(data) {
			break
		}
		body := data[off+4 : off+4+n]
		want := binary.LittleEndian.Uint32(data[off+4+n : off+8+n])
		if crc32.ChecksumIEEE(body) != want {
			break
		}
		op := body[0]
		doc := DocRef{
			DocID:   binary.LittleEndian.Uint64(body[1:9]),
			Version: binary.LittleEndian.Uint64(body[9:17]),
		}
		switch op {
		case walOpUpsert:
			if len(body) < 21 {
				return count, core.Newf(core.KindCorrupt, "short vector WAL upsert")
			}
			dim := int(binary.LittleEndian.Uint32(body[17:21]))
			if dim != v.dim || len(body) != 21+4*dim {
				return count, core.Newf(core.KindCorrupt, "vector WAL dimension mismatch")
			}
			vec := make([]float32, dim)
			for i := range vec {
				vec[i] = math.Float32frombits(binary.LittleEndian.Uint32(body[21+4*i:]))
			}
			if err := v.validateVector(vec); err != nil {
				return count, err
			}
			if v.quant {
				code, scale := QuantizeSQ8(vec)
				v.insertNodeLocked(doc, vec, code, scale)
			} else {
				v.insertNodeLocked(doc, vec, nil, 0)
			}
			count++
		case walOpDelete:
			if idx, ok := v.pos[doc.DocID]; ok && int(idx) < len(v.nodes) && !v.nodes[idx].deleted {
				v.nodes[idx].deleted = true
				v.tombs++
			}
			count++
		default:
			return count, core.Newf(core.KindCorrupt, "unknown vector WAL op %d", op)
		}
		off += 4 + n + 4
	}
	return count, nil
}

// OpenVectorIndex opens (or creates) a persistent vector index in dir. It
// loads dir/vector.snapshot when present, replays dir/vector.wal, and attaches
// the WAL for subsequent upserts. Corrupt snapshots return KindCorrupt so the
// caller can rebuild from collection data via RebuildFromSource.
func OpenVectorIndex(spec IndexSpec, params VectorParams, kind VectorIndexKind, dir string) (*VectorIndex, error) {
	v, err := NewVectorIndex(spec, params, kind)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, core.Wrap(core.KindIO, err, "create vector index dir")
	}
	v.walPath = filepath.Join(dir, "vector.wal")
	snapPath := filepath.Join(dir, "vector.snapshot")
	if _, err := os.Stat(snapPath); err == nil {
		if err := v.LoadSnapshot(snapPath); err != nil {
			return nil, err
		}
	}
	if _, err := v.ReplayWAL(v.walPath); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(v.walPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "open vector WAL")
	}
	v.walFile = f
	return v, nil
}

// Close releases the WAL handle.
func (v *VectorIndex) Close() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.walFile != nil {
		err := v.walFile.Close()
		v.walFile = nil
		return err
	}
	return nil
}

// SortedLiveDocs returns live DocRefs in DocID order (useful for tests and
// verification).
func (v *VectorIndex) SortedLiveDocs() []DocRef {
	v.mu.RLock()
	defer v.mu.RUnlock()
	out := make([]DocRef, 0, v.liveLocked())
	for _, n := range v.nodes {
		if !n.deleted {
			out = append(out, n.doc)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].DocID < out[j].DocID })
	return out
}

var _ Index = (*VectorIndex)(nil)
