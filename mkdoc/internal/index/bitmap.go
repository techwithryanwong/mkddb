package index

// BitmapIndex indexes low-cardinality fields (status, type, tenant, bool).
//
// TODO(M6): roaring bitmap per distinct value; bitmap AND/OR for multi-predicate
// filters; fast cardinality; range-of-values merging; memory accounting;
// compaction after deletes; planner integration for equality + $in.
type BitmapIndex struct {
	spec IndexSpec
}

func (b *BitmapIndex) Spec() *IndexSpec                   { return &b.spec }
func (b *BitmapIndex) Insert(k IndexKey, d SlotRef) error { panic("TODO(M6): bitmap insert") }
func (b *BitmapIndex) Remove(k IndexKey, d SlotRef) error { panic("TODO(M6): bitmap remove") }
func (b *BitmapIndex) LookupEq(k IndexKey) ([]SlotRef, error) {
	panic("TODO(M6): bitmap lookup")
}
func (b *BitmapIndex) LookupRange(lo, hi *IndexKey) ([]SlotRef, error) {
	panic("TODO(M6): bitmap range")
}
func (b *BitmapIndex) Stats() IndexStats { return IndexStats{} }

var _ Index = (*BitmapIndex)(nil)
