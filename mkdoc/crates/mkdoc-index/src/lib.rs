//! # mkdoc-index
//!
//! Every index type behind one `Index` trait + spec:
//! - B+tree (ordered, compound, prefix/range, covering, reverse scans)
//! - hash (O(1) equality, unique enforcement)
//! - multikey (arrays fan out, dedup per doc)
//! - inverted full-text (BM25, tokenization, phrase, highlighting) — `inverted`
//! - vector (HNSW + IVF-PQ + scalar quantization, metadata filtering) — `vector`
//! - geo (2dsphere S2 cells / R-tree, near/within/intersects) — `geo`
//! - bitmap (low cardinality), bloom + zone maps per block — `bitmap`, `filters`
//! - partial / sparse / hidden / wildcard / functional / TTL — `spec`, `ttl`
//! - online resumable index builds — `build`
//! - planner-facing index selection helpers — `planner`
//!
//! Planned deps: `roaring`, `unicode-segmentation`, `rust-stemmers`,
//! `hnsw_rs`/`instant-distance` (or hand-rolled HNSW), `rand`.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod bitmap;
pub mod btree;
pub mod build;
pub mod filters;
pub mod geo;
pub mod hash;
pub mod inverted;
pub mod key;
pub mod multikey;
pub mod planner;
pub mod spec;
pub mod ttl;
pub mod vector;

pub use key::IndexKey;
pub use spec::{IndexKind, IndexSpec};

/// Physical document reference: (collection_id, slot, doc version).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SlotRef {
    pub slot: u64,
    pub version: u64,
}

#[derive(Debug, Default, Clone)]
pub struct IndexStats {
    pub entries: u64,
    pub bytes: u64,
    pub lookups: u64,
    pub range_scans: u64,
}

/// The common index interface. Implementations are owned by the collection's
/// index manager (one per index); all operations take an explicit snapshot/version
/// context in the real implementation (kept out of the skeleton for brevity).
pub trait Index: Send + Sync {
    fn spec(&self) -> &IndexSpec;

    /// Insert key -> doc. Unique violation returns `Error::DuplicateKey`.
    fn insert(&mut self, key: &IndexKey, doc: SlotRef) -> mkdoc_core::Result<()>;

    /// Remove key -> doc.
    fn remove(&mut self, key: &IndexKey, doc: SlotRef) -> mkdoc_core::Result<()>;

    /// Exact equality lookup.
    fn lookup_eq(&self, key: &IndexKey) -> mkdoc_core::Result<Vec<SlotRef>>;

    /// Range lookup on ordered indexes.
    fn lookup_range(
        &self,
        lo: std::ops::Bound<&IndexKey>,
        hi: std::ops::Bound<&IndexKey>,
    ) -> mkdoc_core::Result<Vec<SlotRef>>;

    fn stats(&self) -> IndexStats;
}
