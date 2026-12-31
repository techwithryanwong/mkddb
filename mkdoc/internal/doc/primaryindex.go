package doc

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// PrimaryIndex maps the user-facing `_id` value to the stable logical DocID.
//
// Flow: `_id` (any BSON scalar: ObjectID, string, UUID, integer, ...) is encoded
// in BSON order-preserving form and stored in a persisted B-tree (ordered range
// scans, time-ordered ObjectIDs cluster naturally) plus an optional hash index
// for O(1) point lookups. The resulting DocID is what secondary indexes, MVCC
// versions, and change streams reference; DocID -> physical Locator lives in
// internal/storage (LocatorTable). This keeps PK lookups cheap and independent
// of physical slot moves (size-class growth, warm-tier promotion, compaction).
//
// TODO(M2): implement BTreePrimaryIndex (persisted via internal/index's B-tree
// codec) + unique enforcement; `_id` immutability on update; integer fast-path
// (DocID = _id for dense auto-increment keys) as an optional optimization.
type PrimaryIndex interface {
	// LookupID returns the DocID for `_id` (ok=false when absent).
	LookupID(id core.Value) (docID core.DocID, ok bool, err error)
	// Insert maps `_id` -> docID; duplicate returns core.KindDuplicateKey.
	Insert(id core.Value, docID core.DocID) error
	// Delete removes the `_id` mapping.
	Delete(id core.Value) error
}

// BTreePrimaryIndex is the default persistent primary index.
type BTreePrimaryIndex struct{}

func (b *BTreePrimaryIndex) LookupID(id core.Value) (core.DocID, bool, error) {
	panic("TODO(M2): primary index lookup")
}
func (b *BTreePrimaryIndex) Insert(id core.Value, docID core.DocID) error {
	panic("TODO(M2): primary index insert")
}
func (b *BTreePrimaryIndex) Delete(id core.Value) error { panic("TODO(M2): primary index delete") }

var _ PrimaryIndex = (*BTreePrimaryIndex)(nil)
