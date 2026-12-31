//! Inverted full-text index (BM25).
//!
//! TODO(M6):
//! - tokenization: Unicode word segmentation, lowercase, optional normalization
//!   (NFKC), CJK handling; stemming per language (`rust-stemmers`); stopwords
//! - postings: (term -> doc ids + term freqs + positions for phrase queries),
//!   delta-varint encoded blocks, skip list; per-field length norms
//! - BM25 scoring with field weights; phrase/negation/prefix queries; highlight
//! - incremental insert/delete with tombstones + background merge; segment merges
//!   (Lucene-like) to bound query cost
//! - supports queries: $search stage with text/compound/phrase/prefix/fuzzy
//! - language override field, default language, case-sensitive option

use mkdoc_core::Result;

use crate::spec::IndexSpec;
use crate::{Index, IndexKey, IndexStats, SlotRef};

pub struct InvertedIndex {
    pub spec: IndexSpec,
}

/// A scored text-search hit.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TextHit {
    pub doc: SlotRef,
    pub score: f32,
}

impl InvertedIndex {
    /// TODO(M6): search with query string + field weights + optional filters.
    pub fn search(&self, _query: &str, _limit: usize) -> Result<Vec<TextHit>> {
        todo!("M6: BM25 text search")
    }
}

impl Index for InvertedIndex {
    fn spec(&self) -> &IndexSpec {
        &self.spec
    }
    fn insert(&mut self, _key: &IndexKey, _doc: SlotRef) -> Result<()> {
        todo!("M6: inverted insert (tokenize + postings)")
    }
    fn remove(&mut self, _key: &IndexKey, _doc: SlotRef) -> Result<()> {
        todo!("M6: inverted remove")
    }
    fn lookup_eq(&self, _key: &IndexKey) -> Result<Vec<SlotRef>> {
        todo!("M6: inverted lookup (term lookup)")
    }
    fn lookup_range(
        &self,
        _lo: std::ops::Bound<&IndexKey>,
        _hi: std::ops::Bound<&IndexKey>,
    ) -> Result<Vec<SlotRef>> {
        Err(mkdoc_core::Error::Unsupported(
            "range scan on text index".into(),
        ))
    }
    fn stats(&self) -> IndexStats {
        IndexStats::default()
    }
}
