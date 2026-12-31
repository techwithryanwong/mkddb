package index

// MultiKeyIndex indexes each element of an array field (Mongo-style).
//
// Semantics:
//   - {tags: ["a","b","a"]} indexes "a" and "b" only (dedup per doc)
//   - scalar field values index as a single entry
//   - nested arrays/objects (`items.sku`) fan out over items
//   - bounds: {tags: {$in: [...]}} / $elemMatch become index unions; sorted queries
//     mixing array fields need care (Mongo limits compound multikey)
//
// TODO(M3): key extraction doc -> []IndexKey; bounds classification for
// $elemMatch/$in (planner in internal/query); dedup via a small set per doc.
type MultiKeyIndex struct {
	spec  IndexSpec
	inner BTreeIndex
}

// NewMultiKeyIndex opens a multikey index backed by a B+tree.
func NewMultiKeyIndex(spec IndexSpec, path string) (*MultiKeyIndex, error) {
	panic("TODO(M3): open multikey index")
}

func (m *MultiKeyIndex) Spec() *IndexSpec                   { return &m.spec }
func (m *MultiKeyIndex) Insert(k IndexKey, d SlotRef) error { panic("TODO(M3): multikey insert") }
func (m *MultiKeyIndex) Remove(k IndexKey, d SlotRef) error { panic("TODO(M3): multikey remove") }
func (m *MultiKeyIndex) LookupEq(k IndexKey) ([]SlotRef, error) {
	panic("TODO(M3): multikey equality lookup")
}
func (m *MultiKeyIndex) LookupRange(lo, hi *IndexKey) ([]SlotRef, error) {
	panic("TODO(M3): multikey range lookup")
}
func (m *MultiKeyIndex) Stats() IndexStats { return IndexStats{} }

var _ Index = (*MultiKeyIndex)(nil)
