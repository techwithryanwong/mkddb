package query

import "github.com/techwithryanwong/mkddb/mkdoc/internal/index"

// VectorSearchSpec describes a $vectorSearch stage.
//
// M6 responsibilities:
//   - parse stage: queryVector, path (auto-indexed field), limit (k),
//     numCandidates (HNSW ef override), filter (metadata predicate)
//   - index selection: find the vector index on path (and optional filter fields);
//     the planner estimates filter selectivity from stats -> choose pre-filter vs
//     post-filter; pre-filter builds an allowed-slot set (bitmap from
//     bitmap/btree index)
//   - hybrid: run vector search + BM25 text search, fuse with RRF (k=60 default,
//     configurable weights) when $search is also present / scoreDetails
//   - rerank hook (optional cross-encoder UDF later)
//   - returns a score metadata field; $meta/projection access like Mongo
type VectorSearchSpec struct {
	Index         string
	Query         []float32
	K             int
	NumCandidates int
	Filter        string // encoded MQL filter predicate (pre/post filtered by plan)
}

// ExecuteVectorSearch executes a vector search stage against a snapshot.
// TODO(M6): implement against index.VectorIndex with filter pushdown.
func ExecuteVectorSearch(spec VectorSearchSpec, idx *index.VectorIndex, filter func(index.SlotRef) bool) ([]index.VectorHit, error) {
	panic("TODO(M6): vector search execution with filter pushdown")
}
