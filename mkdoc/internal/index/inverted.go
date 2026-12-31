package index

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// InvertedIndex is the full-text (BM25) index.
//
// TODO(M6):
//   - tokenization: Unicode word segmentation, lowercase, optional NFKC; CJK
//     handling; stemming per language (golang.org/x/text or a Go stemmer);
//     stopwords
//   - postings: term -> doc ids + term freqs + positions (phrase queries),
//     delta-varint encoded blocks, skip list; per-field length norms
//   - BM25 scoring with field weights; phrase/negation/prefix/fuzzy queries;
//     highlighting
//   - incremental insert/delete with tombstones + background segment merges
//     (Lucene-like) to bound query cost
//   - supports the $search stage: text/compound/phrase/prefix/fuzzy
//   - language override field, default language, case-sensitive option
type InvertedIndex struct {
	spec IndexSpec
}

// TextHit is a scored text-search hit.
type TextHit struct {
	Doc   SlotRef
	Score float32
}

// Search runs a BM25 query with limit results. TODO(M6): implement.
func (i *InvertedIndex) Search(query string, limit int) ([]TextHit, error) {
	panic("TODO(M6): BM25 text search")
}

func (i *InvertedIndex) Spec() *IndexSpec                   { return &i.spec }
func (i *InvertedIndex) Insert(k IndexKey, d SlotRef) error { panic("TODO(M6): inverted insert") }
func (i *InvertedIndex) Remove(k IndexKey, d SlotRef) error { panic("TODO(M6): inverted remove") }
func (i *InvertedIndex) LookupEq(k IndexKey) ([]SlotRef, error) {
	panic("TODO(M6): inverted lookup (term lookup)")
}
func (i *InvertedIndex) LookupRange(lo, hi *IndexKey) ([]SlotRef, error) {
	return nil, core.Newf(core.KindUnsupported, "range scan on text index")
}
func (i *InvertedIndex) Stats() IndexStats { return IndexStats{} }

var _ Index = (*InvertedIndex)(nil)
