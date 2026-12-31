package index

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// HashIndex is a hash index for O(1) equality + unique enforcement.
//
// TODO(M3): open-addressing or chained hash table persisted as fixed-size pages;
// key hash = stable 64-bit hash (xxhash/blake3 truncated — pick in M3); store the
// full key for collision resolution; unique check on insert with pre-image-aware
// MVCC semantics; lock-free concurrent readers; growth by incremental rehash or
// split-ordered buckets; collision-handling tests.
type HashIndex struct {
	spec IndexSpec
}

func (h *HashIndex) Spec() *IndexSpec { return &h.spec }
func (h *HashIndex) Insert(k IndexKey, d DocRef) error {
	panic("TODO(M3): hash insert (unique check)")
}
func (h *HashIndex) Remove(k IndexKey, d DocRef) error { panic("TODO(M3): hash remove") }
func (h *HashIndex) LookupEq(k IndexKey) ([]DocRef, error) {
	panic("TODO(M3): hash lookup")
}
func (h *HashIndex) LookupRange(lo, hi *IndexKey) ([]DocRef, error) {
	return nil, core.Newf(core.KindUnsupported, "range scan on hash index")
}
func (h *HashIndex) Stats() IndexStats { return IndexStats{} }

var _ Index = (*HashIndex)(nil)
