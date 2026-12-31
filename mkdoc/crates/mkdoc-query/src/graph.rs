//! Graph traversal over documents: `$graphLookup` and a dedicated `TRAVERSE`
//! operator. Edges are documents in an edge collection (or self-referencing
//! parent/children fields), traversed with index-backed expansion, with cycle
//! detection, depth limits, and breadth/depth-first modes.
//!
//! TODO(M6/M4): `$graphLookup` (from, startWith, connectFromField,
//! connectToField, as, maxDepth, depthField, restrictSearchWithMatch);
//! multi-hop shortest path later; ensure visited-set memory bounds.

use mkdoc_core::Result;

#[derive(Debug, Clone)]
pub struct TraversalSpec {
    pub collection: String,
    pub start_field: String,
    pub connect_field: String,
    pub max_depth: u32,
}

pub fn traverse(_spec: &TraversalSpec) -> Result<Vec<mkdoc_codec::Document>> {
    todo!("M6: graph traversal")
}
