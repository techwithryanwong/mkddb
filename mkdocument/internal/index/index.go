// Package index implements mkdocument's index suite behind one Index interface:
//
//   - B+tree (ordered, compound, prefix/range, covering, reverse scans)
//   - hash (O(1) equality, unique enforcement)
//   - multikey (arrays fan out, dedup per doc)
//   - inverted full-text (BM25, tokenization, phrase, highlighting) — inverted.go
//   - vector (HNSW + IVF-PQ + scalar quantization, metadata filtering) — vector.go
//   - geo (2dsphere S2 cells / R-tree, near/within/intersects) — geo.go
//   - bitmap (low cardinality), bloom + zone maps per block — bitmap.go, filters.go
//   - partial / sparse / hidden / wildcard / functional / TTL — spec.go, ttl.go
//   - online resumable index builds — build.go
//   - planner-facing index selection helpers — planner.go
//
// Planned deps: github.com/RoaringBitmap/roaring (or hand-rolled), golang.org/x/text,
// hand-rolled or Go HNSW implementation, github.com/klauspost/compress for cold
// vector snapshots.
package index

// DocRef is a stable document reference: logical DocID + doc version.
// DocID is independent of physical location (see internal/storage/locator.go);
// index entries never store raw slots, so moving a document between hot size
// classes, the warm block store, or the cold tier does not rewrite indexes.
type DocRef struct {
	DocID   uint64
	Version uint64
}

// IndexStats reports index counters for the advisor/explain.
type IndexStats struct {
	Entries    uint64
	Bytes      uint64
	Lookups    uint64
	RangeScans uint64
}

// Index is the common interface implemented by every index type.
// Implementations are owned by the collection's index manager (one per index)
// and keyed by stable DocID (never raw slot). All operations are expected to
// take a snapshot/version context in the real implementation (omitted from the
// skeleton).
//
// MVCC contract (task M3-09, audit G2): entries carry DocRef.Version; snapshot
// scans must filter by snapshot visibility and resolve old versions; index GC
// respects SnapshotRegistry.SafeGCTs(); unique indexes use UniqueReserver to
// reserve keys for uncommitted transactions (see visibility.go). Crash
// consistency/rebuild rules live in recovery.go (task M3-10, audit G3).
type Index interface {
	Spec() *IndexSpec
	// Insert inserts key -> doc. Unique violations return core.KindDuplicateKey.
	Insert(key IndexKey, doc DocRef) error
	// Remove removes key -> doc.
	Remove(key IndexKey, doc DocRef) error
	// LookupEq performs an exact equality lookup.
	LookupEq(key IndexKey) ([]DocRef, error)
	// LookupRange performs a range lookup on ordered indexes; nil bound means
	// unbounded on that side.
	LookupRange(lo, hi *IndexKey) ([]DocRef, error)
	Stats() IndexStats
}
