package index

import (
	"math/bits"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// BitmapIndex indexes low-cardinality fields (status, type, tenant, bool) with
// (task M6-05) per-distinct-value paged/sparse bitsets and DocRef metadata:
//
//   - each distinct IndexKey maps to a sparse BitmapSet of DocIDs plus the
//     DocRef version for each DocID
//   - Insert/Remove maintain the bitset; repeated inserts of the same key/doc
//     update the version in place
//   - LookupEq returns DocRefs sorted by DocID; LookupRange unions values whose
//     encoded keys lie in the inclusive [lo, hi] range (nil bound = unbounded)
//   - LookupAnd/LookupOr expose bitmap intersection/union for multi-predicate
//     planner use; BitmapSet.And/.Or/.AndNot provide raw bitset algebra
//   - Compact drops empty values/zero words after deletes
//   - all methods are guarded by an internal RWMutex; lookups return copies

// BitmapSet is a sparse paged bitset keyed by DocID (uint64). Word index is
// docID/64, bit is docID%64; zero words are dropped upon removal so low-
// cardinality sets stay compact.
type BitmapSet struct {
	words map[uint64]uint64
	count int
}

// NewBitmapSet creates an empty bitmap set.
func NewBitmapSet() *BitmapSet {
	return &BitmapSet{words: make(map[uint64]uint64)}
}

func (s *BitmapSet) ensureLocked() {
	if s.words == nil {
		s.words = make(map[uint64]uint64)
	}
}

// Add sets the bit for docID and reports whether it was newly added.
func (s *BitmapSet) Add(docID uint64) bool {
	if s == nil {
		return false
	}
	s.ensureLocked()
	w := docID >> 6
	bit := uint64(1) << (docID & 63)
	if s.words[w]&bit != 0 {
		return false
	}
	s.words[w] |= bit
	s.count++
	return true
}

// Remove clears the bit for docID and reports whether it was present.
func (s *BitmapSet) Remove(docID uint64) bool {
	if s == nil {
		return false
	}
	w := docID >> 6
	bit := uint64(1) << (docID & 63)
	cur := s.words[w]
	if cur&bit == 0 {
		return false
	}
	cur &^= bit
	if cur == 0 {
		delete(s.words, w)
	} else {
		s.words[w] = cur
	}
	s.count--
	return true
}

// Contains reports whether docID is in the set.
func (s *BitmapSet) Contains(docID uint64) bool {
	if s == nil {
		return false
	}
	return s.words[docID>>6]&(uint64(1)<<(docID&63)) != 0
}

// Cardinality returns the number of set bits.
func (s *BitmapSet) Cardinality() int {
	if s == nil {
		return 0
	}
	return s.count
}

// Len is an alias for Cardinality.
func (s *BitmapSet) Len() int { return s.Cardinality() }

// DocIDs returns the set's DocIDs in ascending order.
func (s *BitmapSet) DocIDs() []uint64 {
	if s == nil || s.count == 0 {
		return nil
	}
	out := make([]uint64, 0, s.count)
	wordKeys := make([]uint64, 0, len(s.words))
	for w := range s.words {
		wordKeys = append(wordKeys, w)
	}
	sort.Slice(wordKeys, func(i, j int) bool { return wordKeys[i] < wordKeys[j] })
	for _, w := range wordKeys {
		word := s.words[w]
		base := w << 6
		for word != 0 {
			b := bits.TrailingZeros64(word)
			out = append(out, base+uint64(b))
			word &= word - 1
		}
	}
	return out
}

func (s *BitmapSet) clone() *BitmapSet {
	if s == nil {
		return NewBitmapSet()
	}
	cp := &BitmapSet{words: make(map[uint64]uint64, len(s.words)), count: s.count}
	for w, v := range s.words {
		cp.words[w] = v
	}
	return cp
}

// Clone returns an independent copy of the set.
func (s *BitmapSet) Clone() *BitmapSet { return s.clone() }

// And returns a new set containing IDs present in both s and other.
func (s *BitmapSet) And(other *BitmapSet) *BitmapSet {
	out := NewBitmapSet()
	if s == nil || other == nil {
		return out
	}
	// Iterate the smaller map.
	a, b := s.words, other.words
	if len(b) < len(a) {
		a, b = b, a
	}
	for w, wa := range a {
		if wb, ok := b[w]; ok {
			if v := wa & wb; v != 0 {
				out.words[w] = v
				out.count += popcount64(v)
			}
		}
	}
	return out
}

// Or returns a new set containing IDs present in either set.
func (s *BitmapSet) Or(other *BitmapSet) *BitmapSet {
	out := NewBitmapSet()
	if s == nil {
		return other.clone()
	}
	if other == nil {
		return s.clone()
	}
	for w, v := range s.words {
		if v != 0 {
			out.words[w] = v
		}
	}
	for w, v := range other.words {
		out.words[w] |= v
	}
	for _, v := range out.words {
		out.count += popcount64(v)
	}
	return out
}

// AndNot returns a new set containing IDs in s that are not in other.
func (s *BitmapSet) AndNot(other *BitmapSet) *BitmapSet {
	if s == nil {
		return NewBitmapSet()
	}
	out := s.clone()
	if other == nil {
		return out
	}
	for w, wb := range other.words {
		if wa, ok := out.words[w]; ok {
			v := wa &^ wb
			if v == 0 {
				delete(out.words, w)
			} else {
				out.words[w] = v
			}
		}
	}
	out.count = 0
	for _, v := range out.words {
		out.count += popcount64(v)
	}
	return out
}

// Compact removes zero words and returns the number of words removed.
func (s *BitmapSet) Compact() int {
	if s == nil {
		return 0
	}
	removed := 0
	for w, v := range s.words {
		if v == 0 {
			delete(s.words, w)
			removed++
		}
	}
	return removed
}

func popcount64(v uint64) int { return bits.OnesCount64(v) }

// IsEmpty reports whether the set has no members.
func (s *BitmapSet) IsEmpty() bool { return s.Cardinality() == 0 }

type bitmapEntry struct {
	set  *BitmapSet
	refs map[uint64]map[uint64]DocRef // DocID -> Version -> DocRef
}

// BitmapIndex indexes low-cardinality fields by distinct encoded value.
type BitmapIndex struct {
	spec IndexSpec

	mu         sync.RWMutex
	entries    map[string]*bitmapEntry
	totalPairs int

	lookups    atomic.Uint64
	rangeScans atomic.Uint64
}

// NewBitmapIndex creates an empty bitmap index for spec.
func NewBitmapIndex(spec IndexSpec) *BitmapIndex {
	if spec.Kind == 0 && len(spec.Keys) == 0 {
		// Caller did not set the kind; default to bitmap.
	}
	spec.Kind = KindBitmap
	return &BitmapIndex{spec: spec, entries: make(map[string]*bitmapEntry)}
}

// Spec returns the index specification.
func (b *BitmapIndex) Spec() *IndexSpec {
	if b == nil {
		return nil
	}
	return &b.spec
}

func (b *BitmapIndex) ensureLocked() {
	if b.entries == nil {
		b.entries = make(map[string]*bitmapEntry)
	}
}

// Insert indexes key -> doc. Inserting the same key/docID again updates the
// stored version in place.
func (b *BitmapIndex) Insert(k IndexKey, d DocRef) error {
	if b == nil {
		return core.Newf(core.KindInternal, "nil bitmap index")
	}
	ks := string(k.Bytes)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ensureLocked()
	e := b.entries[ks]
	if e == nil {
		e = &bitmapEntry{set: NewBitmapSet(), refs: make(map[uint64]map[uint64]DocRef)}
		b.entries[ks] = e
	}
	versions := e.refs[d.DocID]
	if versions == nil {
		versions = make(map[uint64]DocRef)
		e.refs[d.DocID] = versions
	}
	if _, exists := versions[d.Version]; exists {
		return nil // idempotent exact DocRef
	}
	versions[d.Version] = d
	e.set.Add(d.DocID)
	b.totalPairs++
	return nil
}

// Remove removes the exact key -> doc DocRef. Missing entries are a no-op.
func (b *BitmapIndex) Remove(k IndexKey, d DocRef) error {
	if b == nil {
		return core.Newf(core.KindInternal, "nil bitmap index")
	}
	ks := string(k.Bytes)
	b.mu.Lock()
	defer b.mu.Unlock()
	e := b.entries[ks]
	if e == nil {
		return nil
	}
	versions, ok := e.refs[d.DocID]
	if !ok {
		return nil
	}
	if _, exists := versions[d.Version]; !exists {
		return nil
	}
	delete(versions, d.Version)
	b.totalPairs--
	if len(versions) == 0 {
		delete(e.refs, d.DocID)
		e.set.Remove(d.DocID)
	}
	if e.set.Cardinality() == 0 {
		delete(b.entries, ks)
	}
	return nil
}

func (b *BitmapIndex) entryDocRefs(e *bitmapEntry, docIDs []uint64) []DocRef {
	out := make([]DocRef, 0, len(docIDs))
	for _, id := range docIDs {
		for _, ref := range e.refs[id] {
			out = append(out, ref)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].DocID != out[j].DocID {
			return out[i].DocID < out[j].DocID
		}
		return out[i].Version < out[j].Version
	})
	return out
}

// LookupEq returns all DocRefs indexed under key, sorted by DocID.
func (b *BitmapIndex) LookupEq(k IndexKey) ([]DocRef, error) {
	if b == nil {
		return nil, core.Newf(core.KindInternal, "nil bitmap index")
	}
	b.lookups.Add(1)
	b.mu.RLock()
	defer b.mu.RUnlock()
	e := b.entries[string(k.Bytes)]
	if e == nil {
		return nil, nil
	}
	ids := e.set.DocIDs()
	return b.entryDocRefs(e, ids), nil
}

func bitmapKeyInRange(key []byte, lo, hi *IndexKey) bool {
	if lo != nil && string(key) < string(lo.Bytes) {
		return false
	}
	if hi != nil && string(key) > string(hi.Bytes) {
		return false
	}
	return true
}

// LookupRange unions the DocRefs of all values whose encoded keys fall in the
// inclusive [lo, hi] range (nil bounds are unbounded).
func (b *BitmapIndex) LookupRange(lo, hi *IndexKey) ([]DocRef, error) {
	if b == nil {
		return nil, core.Newf(core.KindInternal, "nil bitmap index")
	}
	b.rangeScans.Add(1)
	b.mu.RLock()
	defer b.mu.RUnlock()
	seen := make(map[DocRef]struct{})
	for ks, e := range b.entries {
		if !bitmapKeyInRange([]byte(ks), lo, hi) {
			continue
		}
		for _, versions := range e.refs {
			for _, ref := range versions {
				seen[ref] = struct{}{}
			}
		}
	}
	out := make([]DocRef, 0, len(seen))
	for ref := range seen {
		out = append(out, ref)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].DocID != out[j].DocID {
			return out[i].DocID < out[j].DocID
		}
		return out[i].Version < out[j].Version
	})
	return out, nil
}

// LookupAnd returns DocRefs that match every key (bitmap intersection).
func (b *BitmapIndex) LookupAnd(keys ...IndexKey) ([]DocRef, error) {
	if b == nil {
		return nil, core.Newf(core.KindInternal, "nil bitmap index")
	}
	if len(keys) == 0 {
		return nil, nil
	}
	b.lookups.Add(1)
	b.mu.RLock()
	defer b.mu.RUnlock()
	var acc *BitmapSet
	var firstEntry *bitmapEntry
	for i, k := range keys {
		e := b.entries[string(k.Bytes)]
		if e == nil {
			return nil, nil
		}
		if i == 0 {
			acc = e.set
			firstEntry = e
		} else {
			acc = acc.And(e.set)
			if acc.Cardinality() == 0 {
				return nil, nil
			}
		}
	}
	ids := acc.DocIDs()
	if firstEntry == nil {
		return nil, nil
	}
	return b.entryDocRefs(firstEntry, ids), nil
}

// LookupOr returns the union of DocRefs matching any key.
func (b *BitmapIndex) LookupOr(keys ...IndexKey) ([]DocRef, error) {
	if b == nil {
		return nil, core.Newf(core.KindInternal, "nil bitmap index")
	}
	if len(keys) == 0 {
		return nil, nil
	}
	b.lookups.Add(1)
	b.mu.RLock()
	defer b.mu.RUnlock()
	seen := make(map[DocRef]struct{})
	for _, k := range keys {
		e := b.entries[string(k.Bytes)]
		if e == nil {
			continue
		}
		for _, versions := range e.refs {
			for _, ref := range versions {
				seen[ref] = struct{}{}
			}
		}
	}
	out := make([]DocRef, 0, len(seen))
	for ref := range seen {
		out = append(out, ref)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].DocID != out[j].DocID {
			return out[i].DocID < out[j].DocID
		}
		return out[i].Version < out[j].Version
	})
	return out, nil
}

// And returns a new bitmap index whose per-key sets are the intersections of
// this index's and other's docs (keys absent from either are omitted).
func (b *BitmapIndex) And(other *BitmapIndex) *BitmapIndex {
	if b == nil {
		return NewBitmapIndex(IndexSpec{})
	}
	out := NewBitmapIndex(b.spec)
	if other == nil {
		return out
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if other == b {
		for ks, e := range b.entries {
			for _, versions := range e.refs {
				for _, ref := range versions {
					_ = out.Insert(IndexKey{Bytes: []byte(ks)}, ref)
				}
			}
		}
		return out
	}
	other.mu.RLock()
	defer other.mu.RUnlock()
	for ks, ea := range b.entries {
		eb := other.entries[ks]
		if eb == nil {
			continue
		}
		for id, va := range ea.refs {
			vb := eb.refs[id]
			if len(vb) == 0 {
				continue
			}
			var best DocRef
			have := false
			for _, ref := range va {
				if !have || ref.Version > best.Version {
					best = ref
					have = true
				}
			}
			for _, ref := range vb {
				if !have || ref.Version > best.Version {
					best = ref
					have = true
				}
			}
			_ = out.Insert(IndexKey{Bytes: []byte(ks)}, best)
		}
	}
	return out
}

// Or returns a new bitmap index with per-key unions of this index and other.
func (b *BitmapIndex) Or(other *BitmapIndex) *BitmapIndex {
	if b == nil {
		return NewBitmapIndex(IndexSpec{})
	}
	out := NewBitmapIndex(b.spec)
	b.mu.RLock()
	defer b.mu.RUnlock()
	for ks, e := range b.entries {
		for _, versions := range e.refs {
			for _, ref := range versions {
				_ = out.Insert(IndexKey{Bytes: []byte(ks)}, ref)
			}
		}
	}
	if other == nil || other == b {
		return out
	}
	other.mu.RLock()
	defer other.mu.RUnlock()
	for ks, e := range other.entries {
		for _, versions := range e.refs {
			for _, ref := range versions {
				_ = out.Insert(IndexKey{Bytes: []byte(ks)}, ref)
			}
		}
	}
	return out
}

// Cardinality returns the number of indexed DocRefs for key.
func (b *BitmapIndex) Cardinality(k IndexKey) int {
	if b == nil {
		return 0
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	e := b.entries[string(k.Bytes)]
	if e == nil {
		return 0
	}
	return e.set.Cardinality()
}

// DistinctValues returns the number of distinct keys currently indexed.
func (b *BitmapIndex) DistinctValues() int {
	if b == nil {
		return 0
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.entries)
}

// DistinctKeys is an alias for DistinctValues.
func (b *BitmapIndex) DistinctKeys() int { return b.DistinctValues() }

// Compact drops empty value entries and zero bitset words, returning the number
// of removed empty value entries.
func (b *BitmapIndex) Compact() int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	removed := 0
	for ks, e := range b.entries {
		if e.set == nil || e.set.Cardinality() == 0 || len(e.refs) == 0 {
			delete(b.entries, ks)
			removed++
			continue
		}
		e.set.Compact()
	}
	// Recompute the pair count in case entries were repaired.
	total := 0
	for _, e := range b.entries {
		for _, versions := range e.refs {
			total += len(versions)
		}
	}
	b.totalPairs = total
	return removed
}

// Stats returns index counters for explain/advisor reporting.
func (b *BitmapIndex) Stats() IndexStats {
	if b == nil {
		return IndexStats{}
	}
	b.mu.RLock()
	entries := uint64(b.totalPairs)
	bytes := uint64(len(b.entries) * 48)
	for _, e := range b.entries {
		bytes += uint64(len(e.set.words) * 8)
		for _, versions := range e.refs {
			bytes += uint64(len(versions) * 24)
		}
	}
	b.mu.RUnlock()
	return IndexStats{
		Entries:    entries,
		Bytes:      bytes,
		Lookups:    b.lookups.Load(),
		RangeScans: b.rangeScans.Load(),
	}
}

var _ Index = (*BitmapIndex)(nil)
