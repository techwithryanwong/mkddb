package index

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func htSpec() IndexSpec {
	return IndexSpec{Name: "hash_idx", Keys: []IndexField{{Path: "k", Dir: Asc}}, Kind: KindHash}
}

func htKey(s string) IndexKey { return IndexKey{Bytes: []byte(s)} }

func htMustOpen(t *testing.T, spec IndexSpec, path string) *HashIndex {
	t.Helper()
	h, err := OpenHashIndex(spec, path)
	if err != nil {
		t.Fatalf("OpenHashIndex: %v", err)
	}
	return h
}

func htRefsByName(refs []DocRef) []string {
	out := make([]string, len(refs))
	for i, r := range refs {
		out[i] = fmt.Sprintf("%d@%d", r.DocID, r.Version)
	}
	return out
}

func TestHashIndexCRUDReopenAndStats(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sub", "idx.hash")
	spec := htSpec()
	h := htMustOpen(t, spec, path)
	if h.Path() != path || h.Spec().Name != "hash_idx" || h.Unique() {
		t.Fatalf("header accessors wrong: %q %+v", h.Path(), h.Spec())
	}
	// Insert multiple DocRefs under one key (non-unique).
	refs := []DocRef{{DocID: 1, Version: 1}, {DocID: 2, Version: 1}, {DocID: 3, Version: 2}}
	for _, r := range refs {
		if err := h.Insert(htKey("alpha"), r); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}
	// Idempotent insert of an identical DocRef.
	if err := h.Insert(htKey("alpha"), refs[0]); err != nil {
		t.Fatal(err)
	}
	// Inserting the same DocID with a new version adds a second DocRef
	// (MVCC versions coexist in non-unique indexes).
	if err := h.Insert(htKey("alpha"), DocRef{DocID: 2, Version: 9}); err != nil {
		t.Fatal(err)
	}
	got, err := h.LookupEq(htKey("alpha"))
	if err != nil {
		t.Fatal(err)
	}
	want := []DocRef{{DocID: 1, Version: 1}, {DocID: 2, Version: 1}, {DocID: 2, Version: 9}, {DocID: 3, Version: 2}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("LookupEq(alpha)=%v want %v", got, want)
	}
	if h.EntryCount() != 4 {
		t.Fatalf("EntryCount=%d want 4", h.EntryCount())
	}
	if missing, err := h.LookupEq(htKey("not-there")); err != nil || missing != nil {
		t.Fatalf("LookupEq missing = %v,%v", missing, err)
	}
	// Remove exact version, wildcard version, and mismatched/no-op.
	if err := h.Remove(htKey("alpha"), DocRef{DocID: 1, Version: 999}); err != nil {
		t.Fatalf("mismatched remove err=%v", err)
	}
	if got, _ := h.LookupEq(htKey("alpha")); len(got) != 4 {
		t.Fatalf("mismatched remove changed data: %v", got)
	}
	if err := h.Remove(htKey("alpha"), DocRef{DocID: 1, Version: 1}); err != nil {
		t.Fatal(err)
	}
	if err := h.Remove(htKey("alpha"), DocRef{DocID: 2, Version: 0}); err != nil { // mismatched version is a no-op
		t.Fatal(err)
	}
	if got, _ := h.LookupEq(htKey("alpha")); len(got) != 3 {
		t.Fatalf("mismatched version remove changed data: %v", got)
	}
	if err := h.Remove(htKey("alpha"), DocRef{DocID: 2, Version: 9}); err != nil {
		t.Fatal(err)
	}
	if err := h.Remove(htKey("missing"), DocRef{DocID: 9}); err != nil {
		t.Fatalf("remove missing key err=%v", err)
	}
	got, _ = h.LookupEq(htKey("alpha"))
	if !reflect.DeepEqual(got, []DocRef{{DocID: 2, Version: 1}, {DocID: 3, Version: 2}}) {
		t.Fatalf("after removes LookupEq=%v", got)
	}
	if h.EntryCount() != 2 {
		t.Fatalf("EntryCount after removes=%d want 2", h.EntryCount())
	}
	// Empty key is allowed.
	if err := h.Insert(htKey(""), DocRef{DocID: 7, Version: 1}); err != nil {
		t.Fatalf("empty key insert: %v", err)
	}
	if got, err := h.LookupEq(htKey("")); err != nil || len(got) != 1 || got[0].DocID != 7 {
		t.Fatalf("empty key lookup = %v,%v", got, err)
	}
	// Stats.
	st := h.Stats()
	if st.Entries != 3 || st.Bytes == 0 || st.Lookups == 0 {
		t.Fatalf("Stats=%+v", st)
	}
	if h.BucketCount() != hashInitialBuckets {
		t.Fatalf("BucketCount=%d want %d", h.BucketCount(), hashInitialBuckets)
	}
	if err := h.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	// Closed handle rejects operations; Close is idempotent.
	if _, err := h.LookupEq(htKey("alpha")); err == nil {
		t.Fatal("LookupEq on closed index succeeded")
	}
	if err := h.Insert(htKey("x"), DocRef{DocID: 1}); err == nil {
		t.Fatal("Insert on closed index succeeded")
	}
	if err := h.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	// Reopen persists data, and the spec is rebuilt fresh in memory.
	spec2 := htSpec()
	h2 := htMustOpen(t, spec2, path)
	defer h2.Close()
	if h2.EntryCount() != 3 {
		t.Fatalf("reopen EntryCount=%d want 3", h2.EntryCount())
	}
	got, err = h2.LookupEq(htKey("alpha"))
	if err != nil || !reflect.DeepEqual(got, []DocRef{{DocID: 2, Version: 1}, {DocID: 3, Version: 2}}) {
		t.Fatalf("reopen alpha=%v,%v", got, err)
	}
	got, err = h2.LookupEq(htKey(""))
	if err != nil || len(got) != 1 || got[0].DocID != 7 {
		t.Fatalf("reopen empty key=%v,%v", got, err)
	}
	// Range lookup unsupported.
	if _, err := h2.LookupRange(nil, nil); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("LookupRange err=%v want KindUnsupported", err)
	}
	// Remove remaining and reopen empty.
	_ = h2.Remove(htKey("alpha"), DocRef{DocID: 3, Version: 2})
	_ = h2.Remove(htKey("alpha"), DocRef{DocID: 2, Version: 1})
	_ = h2.Remove(htKey(""), DocRef{DocID: 7, Version: 1})
	if h2.EntryCount() != 0 {
		t.Fatalf("EntryCount after clearing=%d", h2.EntryCount())
	}
	if err := h2.Close(); err != nil {
		t.Fatal(err)
	}
	h3 := htMustOpen(t, spec2, path)
	if h3.EntryCount() != 0 {
		t.Fatalf("reopen empty EntryCount=%d", h3.EntryCount())
	}
	if got, _ := h3.LookupEq(htKey("alpha")); len(got) != 0 {
		t.Fatalf("reopen empty still has %v", got)
	}
	_ = h3.Close()

	// NewHashIndex overwrites an existing file.
	h4, err := NewHashIndex(spec, path)
	if err != nil {
		t.Fatal(err)
	}
	if h4.EntryCount() != 0 {
		t.Fatalf("NewHashIndex did not reset file: entries=%d", h4.EntryCount())
	}
	_ = h4.Close()
}

func TestHashIndexUniqueEnforcement(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "unique.hash")
	spec := htSpec()
	spec.Unique = true
	h := htMustOpen(t, spec, path)
	if !h.Unique() {
		t.Fatal("Unique() false")
	}
	ref1 := DocRef{DocID: 1, Version: 1}
	if err := h.Insert(htKey("k1"), ref1); err != nil {
		t.Fatal(err)
	}
	// Exact duplicate insert is idempotent.
	if err := h.Insert(htKey("k1"), ref1); err != nil {
		t.Fatal(err)
	}
	// Same docID with newer version is an update of the unique key.
	if err := h.Insert(htKey("k1"), DocRef{DocID: 1, Version: 2}); err != nil {
		t.Fatal(err)
	}
	if got, _ := h.LookupEq(htKey("k1")); !reflect.DeepEqual(got, []DocRef{{DocID: 1, Version: 2}}) {
		t.Fatalf("unique update got %v", got)
	}
	// Different docID on the same key conflicts.
	err := h.Insert(htKey("k1"), DocRef{DocID: 2, Version: 1})
	if !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("unique conflict err=%v want duplicate_key", err)
	}
	if ce, ok := core.AsError(err); !ok || ce.Details["index"] != "hash_idx" || ce.Key == "" {
		t.Fatalf("duplicate error missing details: %+v", ce)
	}
	// No partial write occurred: lookup still returns doc 1, entry count is 1.
	if got, _ := h.LookupEq(htKey("k1")); len(got) != 1 || got[0].DocID != 1 {
		t.Fatalf("unique conflict corrupted state: %v", got)
	}
	if h.EntryCount() != 1 {
		t.Fatalf("EntryCount=%d want 1", h.EntryCount())
	}
	// Another key is independent.
	if err := h.Insert(htKey("k2"), DocRef{DocID: 2, Version: 1}); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen still enforces uniqueness and persists the unique flag.
	h2 := htMustOpen(t, spec, path)
	defer h2.Close()
	if !h2.Unique() || h2.EntryCount() != 2 {
		t.Fatalf("reopened unique metadata wrong: unique=%v entries=%d", h2.Unique(), h2.EntryCount())
	}
	if err := h2.Insert(htKey("k1"), DocRef{DocID: 3, Version: 1}); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("reopened unique conflict err=%v", err)
	}
	// Removing the existing owner frees the key.
	if err := h2.Remove(htKey("k1"), DocRef{DocID: 1, Version: 2}); err != nil {
		t.Fatal(err)
	}
	if err := h2.Insert(htKey("k1"), DocRef{DocID: 3, Version: 1}); err != nil {
		t.Fatalf("insert after freeing unique key: %v", err)
	}
	if got, _ := h2.LookupEq(htKey("k1")); len(got) != 1 || got[0].DocID != 3 {
		t.Fatalf("unique key after replacement=%v", got)
	}
	// A unique insert that updates version must not create a duplicate entry.
	_ = h2.Insert(htKey("k1"), DocRef{DocID: 3, Version: 5})
	if h2.EntryCount() != 2 {
		t.Fatalf("unique version update changed EntryCount to %d", h2.EntryCount())
	}
}

func TestHashIndexForcedCollisionsAndPageChaining(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "collide.hash")
	spec := htSpec()
	h := htMustOpen(t, spec, path)
	mask := h.BucketCount() - 1
	// Find two keys that collide into the same initial bucket; full key bytes
	// must still distinguish them during lookup.
	var bucket0 []string
	for i := 0; len(bucket0) < 2; i++ {
		k := fmt.Sprintf("collide-key-%06d", i)
		if uint32(XXHash64([]byte(k), 0))&mask == 0 {
			bucket0 = append(bucket0, k)
		}
	}
	first, second := bucket0[0], bucket0[1]
	if err := h.Insert(htKey(first), DocRef{DocID: 1, Version: 1}); err != nil {
		t.Fatal(err)
	}
	if err := h.Insert(htKey(second), DocRef{DocID: 2, Version: 1}); err != nil {
		t.Fatal(err)
	}
	if got, _ := h.LookupEq(htKey(first)); len(got) != 1 || got[0].DocID != 1 {
		t.Fatalf("colliding key first lookup=%v", got)
	}
	if got, _ := h.LookupEq(htKey(second)); len(got) != 1 || got[0].DocID != 2 {
		t.Fatalf("colliding key second lookup=%v", got)
	}
	// Insert 300 DocRefs under one key: all hash to the same bucket and force
	// multiple chained bucket pages even as the table grows.
	const sharedN = 300
	for i := 1; i <= sharedN; i++ {
		if err := h.Insert(htKey("shared-key"), DocRef{DocID: uint64(i), Version: uint64(i)}); err != nil {
			t.Fatalf("shared insert %d: %v", i, err)
		}
	}
	got, err := h.LookupEq(htKey("shared-key"))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != sharedN {
		t.Fatalf("shared lookup len=%d want %d", len(got), sharedN)
	}
	for i, ref := range got {
		if ref.DocID != uint64(i+1) || ref.Version != uint64(i+1) {
			t.Fatalf("shared lookup[%d]=%v", i, ref)
		}
	}
	if h.EntryCount() != sharedN+2 {
		t.Fatalf("EntryCount=%d want %d", h.EntryCount(), sharedN+2)
	}
	// Remove 280 of the shared entries; emptied bucket pages are unlinked and
	// freed, and the remaining 20 entries stay reachable.
	for i := 1; i <= 280; i++ {
		if err := h.Remove(htKey("shared-key"), DocRef{DocID: uint64(i), Version: uint64(i)}); err != nil {
			t.Fatalf("shared remove %d: %v", i, err)
		}
	}
	if h.EntryCount() != 22 {
		t.Fatalf("EntryCount after removes=%d want 22", h.EntryCount())
	}
	got, err = h.LookupEq(htKey("shared-key"))
	if err != nil || len(got) != 20 {
		t.Fatalf("remaining shared lookup len=%d err=%v", len(got), err)
	}
	for i, ref := range got {
		if ref.DocID != uint64(281+i) {
			t.Fatalf("remaining shared[%d]=%v", i, ref)
		}
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	h2 := htMustOpen(t, spec, path)
	defer h2.Close()
	if h2.EntryCount() != 22 {
		t.Fatalf("reopen EntryCount=%d want 22", h2.EntryCount())
	}
	if got, err := h2.LookupEq(htKey(first)); err != nil || len(got) != 1 || got[0].DocID != 1 {
		t.Fatalf("reopen colliding first=%v,%v", got, err)
	}
	if got, err := h2.LookupEq(htKey(second)); err != nil || len(got) != 1 || got[0].DocID != 2 {
		t.Fatalf("reopen colliding second=%v,%v", got, err)
	}
	// Free pages are reusable: re-growing the shared chain should reuse freed
	// pages rather than allocating a fresh page per insertion.
	statsBefore := h2.Stats().Bytes
	const reuseN = 180
	for i := 0; i < reuseN; i++ {
		if err := h2.Insert(htKey("shared-key"), DocRef{DocID: uint64(1000 + i), Version: 1}); err != nil {
			t.Fatalf("reuse insert %d: %v", i, err)
		}
	}
	statsAfter := h2.Stats().Bytes
	if statsAfter > statsBefore+2*hashPageSize {
		t.Fatalf("free page reuse failed: bytes before=%d after=%d", statsBefore, statsAfter)
	}
	if got, err := h2.LookupEq(htKey("shared-key")); err != nil || len(got) != 20+reuseN {
		t.Fatalf("reuse lookup len=%d err=%v want %d", len(got), err, 20+reuseN)
	}
}

func TestHashIndexGrowthRehashAndReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "grow.hash")
	spec := htSpec()
	h := htMustOpen(t, spec, path)
	initialBuckets := h.BucketCount()
	const n = 400
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("growth-key-%05d", i)
		// Some keys carry multiple refs to exercise multi-entry pages.
		if err := h.Insert(htKey(key), DocRef{DocID: uint64(i + 1), Version: 1}); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
		if i%7 == 0 {
			if err := h.Insert(htKey(key), DocRef{DocID: uint64(100000 + i), Version: 2}); err != nil {
				t.Fatalf("insert second ref %d: %v", i, err)
			}
		}
	}
	wantEntries := uint64(n + (n+6)/7)
	if h.EntryCount() != wantEntries {
		t.Fatalf("EntryCount=%d want %d", h.EntryCount(), wantEntries)
	}
	finalBuckets := h.BucketCount()
	if finalBuckets <= initialBuckets {
		t.Fatalf("hash index did not grow: buckets=%d", finalBuckets)
	}
	if finalBuckets&(finalBuckets-1) != 0 {
		t.Fatalf("bucket count %d is not a power of two", finalBuckets)
	}
	for i := 0; i < n; i++ {
		key := htKey(fmt.Sprintf("growth-key-%05d", i))
		got, err := h.LookupEq(key)
		if err != nil {
			t.Fatalf("lookup %d: %v", i, err)
		}
		wantLen := 1
		if i%7 == 0 {
			wantLen = 2
		}
		if len(got) != wantLen || got[0].DocID != uint64(i+1) {
			t.Fatalf("lookup %d = %v want len %d", i, got, wantLen)
		}
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen validates the rewritten file and preserves all entries.
	h2 := htMustOpen(t, spec, path)
	defer h2.Close()
	if h2.BucketCount() != finalBuckets || h2.EntryCount() != wantEntries {
		t.Fatalf("reopen buckets=%d entries=%d want %d/%d", h2.BucketCount(), h2.EntryCount(), finalBuckets, wantEntries)
	}
	for i := 0; i < n; i += 13 {
		key := htKey(fmt.Sprintf("growth-key-%05d", i))
		got, err := h2.LookupEq(key)
		wantLen := 1
		if i%7 == 0 {
			wantLen = 2
		}
		if err != nil || len(got) != wantLen || got[0].DocID != uint64(i+1) {
			t.Fatalf("reopen lookup %d = %v,%v", i, got, err)
		}
	}
	// Insert after reopen still grows correctly.
	for i := n; i < n+100; i++ {
		if err := h2.Insert(htKey(fmt.Sprintf("growth-key-%05d", i)), DocRef{DocID: uint64(i + 1), Version: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if h2.EntryCount() != wantEntries+100 {
		t.Fatalf("post-reopen EntryCount=%d", h2.EntryCount())
	}
	// Long keys near the 1 KiB limit work and are validated.
	long := bytes.Repeat([]byte("L"), hashMaxKeyLen)
	if err := h2.Insert(IndexKey{Bytes: long}, DocRef{DocID: 9000, Version: 1}); err != nil {
		t.Fatalf("max-length key insert: %v", err)
	}
	if got, err := h2.LookupEq(IndexKey{Bytes: long}); err != nil || len(got) != 1 || got[0].DocID != 9000 {
		t.Fatalf("max-length key lookup=%v,%v", got, err)
	}
	tooLong := make([]byte, hashMaxKeyLen+1)
	if err := h2.Insert(IndexKey{Bytes: tooLong}, DocRef{DocID: 1}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("overlong key insert err=%v", err)
	}
	if _, err := h2.LookupEq(IndexKey{Bytes: tooLong}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("overlong key lookup err=%v", err)
	}
}

func TestHashIndexDifferentialOracleAndReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "diff.hash")
	spec := htSpec()
	h := htMustOpen(t, spec, path)
	model := make(map[string]map[DocRef]bool)
	rng := rand.New(rand.NewSource(2026))
	keys := []string{"k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7"}
	for i := 0; i < 2500; i++ {
		ks := keys[rng.Intn(len(keys))]
		id := uint64(rng.Intn(80) + 1)
		ver := uint64(rng.Intn(5))
		ref := DocRef{DocID: id, Version: ver}
		switch rng.Intn(10) {
		case 0, 1, 2, 3:
			if err := h.Insert(htKey(ks), ref); err != nil {
				t.Fatalf("insert: %v", err)
			}
			if model[ks] == nil {
				model[ks] = make(map[DocRef]bool)
			}
			model[ks][ref] = true
		case 4, 5:
			rem := ref
			if err := h.Remove(htKey(ks), rem); err != nil {
				t.Fatalf("remove: %v", err)
			}
			if m := model[ks]; m != nil {
				if m[rem] {
					delete(m, rem)
				}
				if len(m) == 0 {
					delete(model, ks)
				}
			}
		default:
			got, err := h.LookupEq(htKey(ks))
			if err != nil {
				t.Fatalf("lookup: %v", err)
			}
			want := hashRefSetSorted(model[ks])
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("LookupEq(%s)=%v want %v", ks, got, want)
			}
			_ = sort.StringsAreSorted
		}
	}
	var wantEntries uint64
	for _, m := range model {
		wantEntries += uint64(len(m))
	}
	if h.EntryCount() != wantEntries {
		t.Fatalf("EntryCount=%d want %d", h.EntryCount(), wantEntries)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	h2 := htMustOpen(t, spec, path)
	defer h2.Close()
	if h2.EntryCount() != wantEntries {
		t.Fatalf("reopen EntryCount=%d want %d", h2.EntryCount(), wantEntries)
	}
	for _, ks := range keys {
		got, err := h2.LookupEq(htKey(ks))
		if err != nil {
			t.Fatal(err)
		}
		want := hashRefSetSorted(model[ks])
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("reopen LookupEq(%s)=%v want %v", ks, got, want)
		}
	}
}

func hashRefSetSorted(m map[DocRef]bool) []DocRef {
	if len(m) == 0 {
		return nil
	}
	out := make([]DocRef, 0, len(m))
	for ref := range m {
		out = append(out, ref)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].DocID != out[j].DocID {
			return out[i].DocID < out[j].DocID
		}
		return out[i].Version < out[j].Version
	})
	return out
}

func TestHashIndexCorruptionAndSpecMismatch(t *testing.T) {
	dir := t.TempDir()
	spec := htSpec()

	// Helper to create a fresh populated index and return its page count.
	makeIndex := func(name string, entries int) string {
		p := filepath.Join(dir, name)
		h, err := OpenHashIndex(spec, p)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < entries; i++ {
			if err := h.Insert(htKey(fmt.Sprintf("key-%03d", i)), DocRef{DocID: uint64(i + 1), Version: 1}); err != nil {
				t.Fatal(err)
			}
		}
		if err := h.Close(); err != nil {
			t.Fatal(err)
		}
		return p
	}

	// Spec mismatch on an existing file -> validation error.
	basePath := makeIndex("base.hash", 5)
	wrong := htSpec()
	wrong.Keys = []IndexField{{Path: "other", Dir: Asc}}
	if h, err := OpenHashIndex(wrong, basePath); !core.IsKind(err, core.KindValidation) {
		if h != nil {
			_ = h.Close()
		}
		t.Fatalf("spec mismatch err=%v want validation", err)
	}
	wrongUnique := htSpec()
	wrongUnique.Unique = true
	if h, err := OpenHashIndex(wrongUnique, basePath); !core.IsKind(err, core.KindValidation) {
		if h != nil {
			_ = h.Close()
		}
		t.Fatalf("unique mismatch err=%v want validation", err)
	}

	// Flip one byte in each region (meta, dir, bucket page) -> KindCorrupt.
	for _, tc := range []struct {
		name   string
		offset int64
	}{
		{"meta header", 16},
		{"meta body", hashMetaBucketsOff},
		{"dir page", int64(hashPageSize) + 40},
		{"bucket page", 2*int64(hashPageSize) + 100},
	} {
		p := makeIndex("corrupt-"+tc.name+".hash", 40)
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if tc.offset >= int64(len(raw)) {
			t.Fatalf("test offset %d beyond file size %d for %s", tc.offset, len(raw), tc.name)
		}
		raw[tc.offset] ^= 0x01
		if err := os.WriteFile(p, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		h, err := OpenHashIndex(spec, p)
		if err == nil {
			_ = h.Close()
			t.Errorf("%s corruption accepted", tc.name)
			continue
		}
		if !core.IsKind(err, core.KindCorrupt) {
			t.Errorf("%s corruption err=%v kind=%v want corrupt", tc.name, err, core.KindOf(err))
		}
	}

	// Truncated file / partial trailing page / appended garbage -> corrupt.
	p := makeIndex("trunc.hash", 10)
	raw, _ := os.ReadFile(p)
	if h, err := OpenHashIndex(spec, p); err != nil {
		t.Fatalf("sanity reopen failed: %v", err)
	} else {
		_ = h.Close()
	}
	if err := os.WriteFile(p, raw[:len(raw)-100], 0o644); err != nil {
		t.Fatal(err)
	}
	if h, err := OpenHashIndex(spec, p); !core.IsKind(err, core.KindCorrupt) {
		if h != nil {
			_ = h.Close()
		}
		t.Fatalf("truncated file err=%v want corrupt", err)
	}
	raw2, _ := os.ReadFile(basePath)
	if err := os.WriteFile(p, append(append([]byte(nil), raw2...), make([]byte, hashPageSize)...), 0o644); err != nil {
		t.Fatal(err)
	}
	if h, err := OpenHashIndex(spec, p); !core.IsKind(err, core.KindCorrupt) {
		if h != nil {
			_ = h.Close()
		}
		t.Fatalf("extra trailing page err=%v want corrupt", err)
	}

	// Corruption while the index is open is detected on lookup.
	openPath := makeIndex("open-corrupt.hash", 20)
	h, err := OpenHashIndex(spec, openPath)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	// Find the bucket page of key-000 and flip a byte in it.
	bucketTarget := byte(0)
	for i := 0; i < 20; i++ {
		key := []byte(fmt.Sprintf("key-%03d", i))
		bucketTarget = byte(uint32(XXHash64(key, 0)) & (h.BucketCount() - 1))
		if h.heads[bucketTarget] != 0 {
			break
		}
	}
	pageID := h.heads[bucketTarget]
	if pageID == 0 {
		t.Fatal("no bucket page found for corruption test")
	}
	off := int64(pageID)*hashPageSize + 100
	f, err := os.OpenFile(openPath, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := f.ReadAt(b[:], off); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0x55
	if _, err := f.WriteAt(b[:], off); err != nil {
		t.Fatal(err)
	}
	_ = f.Sync()
	_ = f.Close()
	if _, err := h.LookupEq(htKey("key-000")); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("in-place page corruption err=%v want corrupt", err)
	}
	// A fresh Open also detects it.
	if h2, err := OpenHashIndex(spec, openPath); !core.IsKind(err, core.KindCorrupt) {
		if h2 != nil {
			_ = h2.Close()
		}
		t.Fatalf("reopen corrupt err=%v want corrupt", err)
	}
}

func TestHashIndexValidationAndNilReceiver(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "val.hash")
	if _, err := OpenHashIndex(htSpec(), ""); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty path err=%v", err)
	}
	bad := htSpec()
	bad.Keys = nil
	if _, err := OpenHashIndex(bad, path); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty keys spec err=%v", err)
	}
	bad = htSpec()
	bad.Keys = []IndexField{{Path: "a", Dir: SortDir(9)}}
	if _, err := OpenHashIndex(bad, path); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid direction spec err=%v", err)
	}
	// Empty file is treated as fresh index.
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	h := htMustOpen(t, htSpec(), path)
	if h.EntryCount() != 0 {
		t.Fatalf("empty file not treated as fresh: entries=%d", h.EntryCount())
	}
	_ = h.Close()
	// Nil receiver guards.
	var nilH *HashIndex
	if err := nilH.Insert(htKey("a"), DocRef{}); err == nil {
		t.Fatal("nil Insert did not error")
	}
	if err := nilH.Remove(htKey("a"), DocRef{}); err == nil {
		t.Fatal("nil Remove did not error")
	}
	if _, err := nilH.LookupEq(htKey("a")); err == nil {
		t.Fatal("nil LookupEq did not error")
	}
	if _, err := nilH.LookupRange(nil, nil); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("nil LookupRange err=%v", err)
	}
	if nilH.Stats() != (IndexStats{}) || nilH.Path() != "" || nilH.BucketCount() != 0 || nilH.EntryCount() != 0 || nilH.Unique() {
		t.Fatal("nil accessors returned non-zero")
	}
	if err := nilH.Sync(); err == nil {
		t.Fatal("nil Sync did not error")
	}
	if err := nilH.Close(); err != nil {
		t.Fatalf("nil Close err=%v", err)
	}
}

func TestHashIndexConcurrentRace(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "race.hash")
	h := htMustOpen(t, htSpec(), path)
	defer h.Close()
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(200 + g)))
			for i := 0; i < 300; i++ {
				key := htKey(fmt.Sprintf("k%d", r.Intn(60)))
				id := uint64(r.Intn(100) + 1)
				switch r.Intn(5) {
				case 0, 1:
					if err := h.Insert(key, DocRef{DocID: id, Version: uint64(i)}); err != nil {
						errs <- err
						return
					}
				case 2:
					if err := h.Remove(key, DocRef{DocID: id}); err != nil {
						errs <- err
						return
					}
				case 3:
					if _, err := h.LookupEq(key); err != nil {
						errs <- err
						return
					}
				default:
					_ = h.Stats()
					_ = h.EntryCount()
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent error: %v", err)
	}
	// Concurrent readers must remain safe while writes continue.
	wg = sync.WaitGroup{}
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				_, _ = h.LookupEq(htKey(fmt.Sprintf("k%d", i%60)))
			}
		}(g)
	}
	for i := 0; i < 100; i++ {
		_ = h.Insert(htKey(fmt.Sprintf("k%d", i%60)), DocRef{DocID: uint64(i + 1), Version: 1})
	}
	wg.Wait()
}
