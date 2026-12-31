//! CRDT types for conflict-free merges across offline clients / regions.
//!
//! TODO(M11) implement with deterministic merge (associative, commutative,
//! idempotent) and tests (convergence under random reordering/duplication):
//! - LwwRegister<T>: (timestamp HLC + node id tiebreak, value)
//! - GCounter / PnCounter: per-node counts -> merge = max per node; value = sum
//! - OrSet: add/remove with unique tags (observed-remove set)
//! - LwwMap<K,V>: per-key LWW register
//! - RgaText: sequence CRDT for collaborative text (append/insert at position)
//! - merge(doc_a, doc_b, schema) -> resolved doc; schema maps field paths to CRDT
//!   types; custom resolvers (WASM UDF) for arbitrary merge rules
//!
//! Integration: server-side per-field conflict resolution in cross-region
//! replication (M8) reuses these types; sync protocol carries version vectors.

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct VersionVector {
    /// node_id -> logical counter
    pub clocks: Vec<(u64, u64)>,
}

impl VersionVector {
    /// TODO(M11): merge (pointwise max), dominates(), concurrent().
    pub fn merge(&mut self, _other: &VersionVector) {
        todo!("M11: version vector merge")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LwwRegister {
    /// Hybrid logical clock timestamp.
    pub ts: (u64, u32),
    pub node: u64,
    pub value: Vec<u8>,
}

impl LwwRegister {
    /// TODO(M11): deterministic tie-break by (ts, node).
    pub fn merge(&self, _other: &LwwRegister) -> LwwRegister {
        todo!("M11: LWW merge")
    }
}
