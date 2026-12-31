// Package index implements mkdoc's index suite behind one Index interface:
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

// SlotRef is a physical document reference: slot + doc version.
type SlotRef struct {
	Slot    uint64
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
// Implementations are owned by the collection's index manager (one per index).
// All operations are expected to take a snapshot/version context in the real
// implementation (omitted from the skeleton).
type Index interface {
	Spec() *IndexSpec
	// Insert inserts key -> doc. Unique violations return core.KindDuplicateKey.
	Insert(key IndexKey, doc SlotRef) error
	// Remove removes key -> doc.
	Remove(key IndexKey, doc SlotRef) error
	// LookupEq performs an exact equality lookup.
	LookupEq(key IndexKey) ([]SlotRef, error)
	// LookupRange performs a range lookup on ordered indexes; nil bound means
	// unbounded on that side.
	LookupRange(lo, hi *IndexKey) ([]SlotRef, error)
	Stats() IndexStats
}
