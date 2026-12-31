package index

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// VectorIndex implements HNSW (default) + IVF-PQ + scalar quantization, with
// metadata pre/post filtering and hybrid (vector + BM25 RRF) support.
//
// TODO(M6) design details to decide by benchmark:
//   - HNSW: in-memory graph (M, efConstruction, efSearch) persisted as
//     pread-friendly flat arrays (read via the shared PageCache, no mmap); soft-delete tombstones + periodic rebuild; per-node
//     int8 quantization (SQ8) option for memory reduction at small recall cost
//   - IVF-PQ: k-means coarse centroids (NList), PQ subquantizers, train on a
//     sample, NProbe search; suitable for > 5M vectors / memory-constrained nodes
//   - metric: cosine (normalize at insert), dot, L2; SIMD-friendly kernels
//     (Go: simple loops, consider assembly/SIMD later; batch dot products)
//   - filtering: pre-filter (allowed-slot set from B-tree/bitmap indexes,
//     restricting graph traversal / IVF probe) vs post-filter for low selectivity;
//     the planner estimates selectivity to choose
//   - hybrid: run vector + BM25, fuse with reciprocal rank fusion (k=60)
//   - persistence: snapshot + WAL of vector upserts; rebuild on corruption
//   - benchmarks: recall@10 vs exact on 1M x 768, QPS, memory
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
}

// NewVectorIndex creates/loads a vector index. TODO(M6): implement.
func NewVectorIndex(spec IndexSpec, params VectorParams, kind VectorIndexKind) (*VectorIndex, error) {
	panic("TODO(M6): open vector index")
}

// Search returns the k nearest neighbors, optionally restricted by filter
// (filter returns true when a DocRef is allowed). TODO(M6): implement.
func (v *VectorIndex) Search(query []float32, k int, filter func(DocRef) bool) ([]VectorHit, error) {
	panic("TODO(M6): ANN search")
}

func (v *VectorIndex) Spec() *IndexSpec                  { return &v.spec }
func (v *VectorIndex) Insert(k IndexKey, d DocRef) error { panic("TODO(M6): vector insert") }
func (v *VectorIndex) Remove(k IndexKey, d DocRef) error {
	panic("TODO(M6): vector remove (soft delete)")
}
func (v *VectorIndex) LookupEq(k IndexKey) ([]DocRef, error) {
	return nil, core.Newf(core.KindUnsupported, "equality lookup on vector index")
}
func (v *VectorIndex) LookupRange(lo, hi *IndexKey) ([]DocRef, error) {
	return nil, core.Newf(core.KindUnsupported, "range lookup on vector index")
}
func (v *VectorIndex) Stats() IndexStats { return IndexStats{} }

var _ Index = (*VectorIndex)(nil)
