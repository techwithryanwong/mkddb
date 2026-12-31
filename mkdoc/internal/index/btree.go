package index

// BTreeIndex is the persistent ordered index (single/compound/covering).
//
// TODO(M3): implement on-disk B+tree:
//   - 4 KiB pages, fanout tuned for key size, page checksums
//   - keys = encoded tuple (key.go); values = slot ref list (inline when small)
//   - split/merge/rebalance; bulk-load for index builds (sorted input)
//   - optional prefix compression; prefix scans for compound indexes
//   - covering scans: return key fields directly without fetching the document
//   - reverse scan for DESC order
//   - page cache integration; latch-free reads via copy-on-write pages
//   - persisted header with root page, height, key schema version
//   - online updates via the bounded delta overlay in internal/doc (background merge)
//
// Planned tests: B+tree invariant checker on random insert/delete sequences,
// differential scan order vs sorted slice, crash-recovery after page rewrites.
type BTreeIndex struct {
	spec IndexSpec
}

// OpenBTreeIndex opens or creates a B+tree index file.
func OpenBTreeIndex(spec IndexSpec, path string) (*BTreeIndex, error) {
	panic("TODO(M3): BTreeIndex.Open")
}

func (b *BTreeIndex) Spec() *IndexSpec                       { return &b.spec }
func (b *BTreeIndex) Insert(k IndexKey, d SlotRef) error     { panic("TODO(M3): btree insert") }
func (b *BTreeIndex) Remove(k IndexKey, d SlotRef) error     { panic("TODO(M3): btree remove") }
func (b *BTreeIndex) LookupEq(k IndexKey) ([]SlotRef, error) { panic("TODO(M3): btree point lookup") }
func (b *BTreeIndex) LookupRange(lo, hi *IndexKey) ([]SlotRef, error) {
	panic("TODO(M3): btree range scan")
}
func (b *BTreeIndex) Stats() IndexStats { return IndexStats{} }

var _ Index = (*BTreeIndex)(nil)
