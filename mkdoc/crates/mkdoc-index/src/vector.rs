//! Vector index: HNSW (default) + IVF-PQ + scalar quantization, with metadata
//! pre/post filtering and hybrid (vector + BM25 RRF) support.
//!
//! TODO(M6) design details to decide by benchmark:
//! - HNSW: graph in memory (M, ef_construction, ef_search); persisted adjacency
//!   (mmap-friendly arrays); soft-delete with tombstone bitset + periodic rebuild;
//!   insert/update path maintains layers; per-node quantization (int8 SQ8) option
//!   for memory reduction at small recall cost
//! - IVF-PQ: k-means coarse centroids (nlist), PQ subquantizers (m subvectors,
//!   nbits=8), train on sample, nprobe search; suitable for > 5M vectors and
//!   memory-constrained nodes; stores codebooks + inverted lists
//! - metric: cosine (normalize at insert), dot, L2; SIMD-friendly distance kernels
//! - filtering: pre-filter (compute candidate set from B-tree/bitmap and restrict
//!   graph traversal / IVF probe), post-filter fallback for low selectivity;
//!   planner estimates selectivity to choose
//! - hybrid: run vector + BM25, fuse scores with reciprocal rank fusion (k=60)
//! - persistence: snapshot + WAL of vector upserts; rebuild on corruption
//! - benchmarks: recall@10 vs exact on 1M x 768, QPS, memory

use mkdoc_core::Result;

use crate::spec::{IndexSpec, VectorParams};
use crate::{Index, IndexKey, IndexStats, SlotRef};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorIndexKind {
    Hnsw,
    IvfPq,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VectorHit {
    pub doc: SlotRef,
    pub distance: f32,
}

pub struct VectorIndex {
    pub spec: IndexSpec,
    pub params: VectorParams,
    pub kind: VectorIndexKind,
}

impl VectorIndex {
    /// TODO(M6): k-nearest neighbor search (optionally restricted to allowed filter set).
    pub fn search(
        &self,
        _query: &[f32],
        _k: usize,
        _filter: Option<&dyn Fn(SlotRef) -> bool>,
    ) -> Result<Vec<VectorHit>> {
        todo!("M6: ANN search")
    }
}

impl Index for VectorIndex {
    fn spec(&self) -> &IndexSpec {
        &self.spec
    }
    fn insert(&mut self, _key: &IndexKey, _doc: SlotRef) -> Result<()> {
        todo!("M6: vector insert")
    }
    fn remove(&mut self, _key: &IndexKey, _doc: SlotRef) -> Result<()> {
        todo!("M6: vector remove (soft delete)")
    }
    fn lookup_eq(&self, _key: &IndexKey) -> Result<Vec<SlotRef>> {
        Err(mkdoc_core::Error::Unsupported(
            "equality lookup on vector index".into(),
        ))
    }
    fn lookup_range(
        &self,
        _lo: std::ops::Bound<&IndexKey>,
        _hi: std::ops::Bound<&IndexKey>,
    ) -> Result<Vec<SlotRef>> {
        Err(mkdoc_core::Error::Unsupported(
            "range lookup on vector index".into(),
        ))
    }
    fn stats(&self) -> IndexStats {
        IndexStats::default()
    }
}
