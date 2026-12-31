package storage

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// Stable identity vs physical location (design decision D14):
//
//	_id (user key) --primary index--> DocID --LocatorTable--> Locator{tier,class,slot}
//
// Secondary indexes, MVCC version records, change streams, and the `_doc` header
// all reference DocID. Only LocatorTable changes when a document moves between
// hot size classes, the warm block store, or the cold tier (growth, overflow,
// tiering, compaction). This keeps relocations O(1) instead of rewriting every
// index, and makes primary-index lookups independent of physical placement.

// Tier identifies a storage tier.
type Tier uint8

const (
	TierHot Tier = iota
	TierWarm
	TierCold
)

// Locator is the current physical location of a document.
type Locator struct {
	Tier       Tier
	ClassBytes int    // hot slot width (e.g. 1024) when Tier == TierHot
	Slot       uint64 // hot slot number, warm block id, or cold block id
}

// LocatorTable maps DocID -> Locator. It is persisted in a compact fixed-width
// array per collection (`locators.dat`: 8-byte DocID -> tier/class/slot) and
// rebuilt from manifest+data on corruption.
//
// TODO(M1): implement the persisted table + in-memory sharded cache; every
// relocation (growth to another class, warm-tier promotion, compaction move)
// updates it atomically with the WAL record.
type LocatorTable struct{}

// Lookup returns the current locator for docID.
func (t *LocatorTable) Lookup(docID core.DocID) (Locator, bool, error) {
	panic("TODO(M1): locator lookup")
}

// Put inserts or updates the locator for docID.
func (t *LocatorTable) Put(docID core.DocID, loc Locator) error {
	panic("TODO(M1): locator put")
}

// Remove deletes the locator for docID.
func (t *LocatorTable) Remove(docID core.DocID) error { panic("TODO(M1): locator remove") }
