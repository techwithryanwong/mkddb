package codec

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// Document helpers built on core.Document (an ordered []core.Field).
//
// Design notes:
//   - Order matters for BSON round-trip.
//   - Small documents (<= 8 fields) use linear scans (faster, no alloc); larger
//     ones may build a lazy field->index map.
//   - Cache the encoded BSON size so hot-tier size-class selection does not
//     re-encode. Invalidate on mutation.
// TODO(M2): implement field get/set/remove helpers, encoded size cache, deep
// clone (copy-on-write via shared immutable buffers for MVCC pre-images),
// and canonical field ordering option for deterministic hashing.

// Get returns a top-level field value.
func Get(doc core.Document, key string) (core.Value, bool) {
	for _, f := range doc {
		if f.Key == key {
			return f.Value, true
		}
	}
	return core.Value{}, false
}

// Set inserts or replaces a top-level field, preserving position on replace.
func Set(doc *core.Document, key string, value core.Value) {
	for i := range *doc {
		if (*doc)[i].Key == key {
			(*doc)[i].Value = value
			return
		}
	}
	*doc = append(*doc, core.Field{Key: key, Value: value})
}

// Remove deletes a top-level field, returning whether it existed.
func Remove(doc *core.Document, key string) bool {
	for i := range *doc {
		if (*doc)[i].Key == key {
			*doc = append((*doc)[:i], (*doc)[i+1:]...)
			return true
		}
	}
	return false
}

// EncodedSize returns the cached BSON size. TODO(M2): cache in a Document
// wrapper struct; this is a placeholder O(n) estimate.
func EncodedSize(doc core.Document) int {
	panic("TODO(M2): cached BSON size")
}
