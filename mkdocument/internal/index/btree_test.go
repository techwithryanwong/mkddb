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

func btSpec(unique bool) IndexSpec {
	s := SimpleIndexSpec("btree_idx", "k")
	s.Unique = unique
	return s
}

func btKey(s string) IndexKey { return IndexKey{Bytes: []byte(s)} }

func btOpen(t *testing.T, spec IndexSpec, path string) *BTreeIndex {
	t.Helper()
	b, err := OpenBTreeIndex(spec, path)
	if err != nil {
		t.Fatalf("OpenBTreeIndex: %v", err)
	}
	return b
}

func btCheckInvariants(t *testing.T, b *BTreeIndex) {
	t.Helper()
	if err := b.CheckInvariants(); err != nil {
		t.Fatalf("CheckInvariants: %v", err)
	}
}

func btScanAll(t *testing.T, b *BTreeIndex) []KeyEntry {
	t.Helper()
	var out []KeyEntry
	err := b.ScanRange(nil, nil, false, func(k IndexKey, ref DocRef) error {
		out = append(out, KeyEntry{Key: IndexKey{Bytes: append([]byte(nil), k.Bytes...)}, Doc: ref})
		return nil
	})
	if err != nil {
		t.Fatalf("ScanRange all: %v", err)
	}
	return out
}

func TestBTreeBasicsRangesPrefixesAndReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sub", "basic.btree")
	spec := btSpec(false)
	b := btOpen(t, spec, path)
	if b.RootPage() != 0 || b.Height() != 0 || b.EntryCount() != 0 || b.Path() != path {
		t.Fatalf("fresh tree metadata wrong: root=%d height=%d entries=%d path=%q", b.RootPage(), b.Height(), b.EntryCount(), b.Path())
	}
	btCheckInvariants(t, b)
	if refs, err := b.LookupEq(btKey("missing")); err != nil || refs != nil {
		t.Fatalf("LookupEq empty = %v,%v", refs, err)
	}
	if err := b.ScanRange(nil, nil, false, func(IndexKey, DocRef) error { return fmt.Errorf("unexpected callback") }); err != nil {
		t.Fatalf("empty ScanRange err=%v", err)
	}
	if refs, err := b.LookupRange(nil, nil); err != nil || len(refs) != 0 {
		t.Fatalf("empty LookupRange = %v,%v", refs, err)
	}

	// Empty key, normal keys, duplicate DocRefs and same-key ordering.
	inserts := []KeyEntry{
		{btKey(""), DocRef{DocID: 9, Version: 1}},
		{btKey("a"), DocRef{DocID: 2, Version: 1}},
		{btKey("a"), DocRef{DocID: 1, Version: 2}},
		{btKey("a"), DocRef{DocID: 1, Version: 1}},
		{btKey("b"), DocRef{DocID: 3, Version: 1}},
		{btKey("ab"), DocRef{DocID: 4, Version: 1}},
		{btKey("aa"), DocRef{DocID: 5, Version: 1}},
		{btKey("c"), DocRef{DocID: 6, Version: 1}},
	}
	for _, e := range inserts {
		if err := b.Insert(e.Key, e.Doc); err != nil {
			t.Fatalf("Insert(%q,%+v): %v", e.Key.Bytes, e.Doc, err)
		}
	}
	// Exact duplicate insert is idempotent.
	if err := b.Insert(btKey("a"), DocRef{DocID: 1, Version: 1}); err != nil {
		t.Fatal(err)
	}
	if b.EntryCount() != uint64(len(inserts)) {
		t.Fatalf("EntryCount=%d want %d", b.EntryCount(), len(inserts))
	}
	btCheckInvariants(t, b)

	// LookupEq returns DocRefs sorted by DocID then Version.
	got, err := b.LookupEq(btKey("a"))
	if err != nil {
		t.Fatal(err)
	}
	want := []DocRef{{DocID: 1, Version: 1}, {DocID: 1, Version: 2}, {DocID: 2, Version: 1}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("LookupEq(a)=%v want %v", got, want)
	}
	if got, err := b.LookupEq(btKey("")); err != nil || len(got) != 1 || got[0].DocID != 9 {
		t.Fatalf("LookupEq(empty)=%v,%v", got, err)
	}
	if got, err := b.LookupEq(btKey("az")); err != nil || got != nil {
		t.Fatalf("LookupEq(missing)=%v,%v", got, err)
	}

	// Full scan order is (key, DocID, Version).
	all := btScanAll(t, b)
	if len(all) != len(inserts) {
		t.Fatalf("scan len=%d want %d", len(all), len(inserts))
	}
	for i := 1; i < len(all); i++ {
		if compareBTreeItem(btreeItem{key: all[i-1].Key.Bytes, ref: all[i-1].Doc}, btreeItem{key: all[i].Key.Bytes, ref: all[i].Doc}) >= 0 {
			t.Fatalf("scan order violated at %d: %+v then %+v", i, all[i-1], all[i])
		}
	}
	if string(all[0].Key.Bytes) != "" {
		t.Fatalf("empty key not sorted first: %q", all[0].Key.Bytes)
	}
	// Range [a, b] inclusive.
	var rangeKeys []string
	err = b.ScanRange(&IndexKey{Bytes: []byte("a")}, &IndexKey{Bytes: []byte("b")}, false, func(k IndexKey, ref DocRef) error {
		rangeKeys = append(rangeKeys, string(k.Bytes))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(rangeKeys) != "[a a a aa ab b]" {
		t.Fatalf("range keys=%v want [a a a aa ab b]", rangeKeys)
	}
	// Reverse range.
	rangeKeys = nil
	err = b.ScanRange(&IndexKey{Bytes: []byte("a")}, &IndexKey{Bytes: []byte("b")}, true, func(k IndexKey, ref DocRef) error {
		rangeKeys = append(rangeKeys, string(k.Bytes))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(rangeKeys) != "[b ab aa a a a]" {
		t.Fatalf("reverse range keys=%v want [b ab aa a a a]", rangeKeys)
	}
	// Unbounded sides.
	var hiOnly []string
	_ = b.ScanRange(nil, &IndexKey{Bytes: []byte("aa")}, false, func(k IndexKey, ref DocRef) error {
		hiOnly = append(hiOnly, string(k.Bytes))
		return nil
	})
	if fmt.Sprint(hiOnly) != "[ a a a aa]" {
		t.Fatalf("hi-only range=%v", hiOnly)
	}
	var loOnly []string
	_ = b.ScanRange(&IndexKey{Bytes: []byte("b")}, nil, false, func(k IndexKey, ref DocRef) error {
		loOnly = append(loOnly, string(k.Bytes))
		return nil
	})
	if fmt.Sprint(loOnly) != "[b c]" {
		t.Fatalf("lo-only range=%v", loOnly)
	}
	// lo > hi yields empty.
	called := false
	_ = b.ScanRange(&IndexKey{Bytes: []byte("z")}, &IndexKey{Bytes: []byte("a")}, false, func(IndexKey, DocRef) error {
		called = true
		return nil
	})
	if called {
		t.Fatal("lo>hi range called callback")
	}
	// LookupRange returns DocRef order for the range.
	refs, err := b.LookupRange(&IndexKey{Bytes: []byte("a")}, &IndexKey{Bytes: []byte("b")})
	if err != nil {
		t.Fatal(err)
	}
	var wantRefs []DocRef
	for _, e := range all {
		if string(e.Key.Bytes) >= "a" && string(e.Key.Bytes) <= "b" {
			wantRefs = append(wantRefs, e.Doc)
		}
	}
	if !reflect.DeepEqual(refs, wantRefs) {
		t.Fatalf("LookupRange=%v want %v", refs, wantRefs)
	}

	// Prefix scans: forward, reverse, empty prefix, missing prefix.
	var pref []string
	err = b.ScanPrefix(btKey("a"), false, func(k IndexKey, ref DocRef) error {
		pref = append(pref, string(k.Bytes))
		return nil
	})
	if err != nil || fmt.Sprint(pref) != "[a a a aa ab]" {
		t.Fatalf("prefix a=%v err=%v", pref, err)
	}
	pref = nil
	err = b.ScanPrefix(btKey("a"), true, func(k IndexKey, ref DocRef) error {
		pref = append(pref, string(k.Bytes))
		return nil
	})
	if err != nil || fmt.Sprint(pref) != "[ab aa a a a]" {
		t.Fatalf("reverse prefix a=%v err=%v", pref, err)
	}
	pref = nil
	_ = b.ScanPrefix(btKey("zz"), false, func(k IndexKey, ref DocRef) error { pref = append(pref, string(k.Bytes)); return nil })
	if len(pref) != 0 {
		t.Fatalf("missing prefix produced %v", pref)
	}
	var allPref []string
	_ = b.ScanPrefix(btKey(""), false, func(k IndexKey, ref DocRef) error { allPref = append(allPref, string(k.Bytes)); return nil })
	if len(allPref) != len(all) {
		t.Fatalf("empty prefix scan len=%d want %d", len(allPref), len(all))
	}
	pr, err := b.LookupPrefix(btKey("a"))
	if err != nil || len(pr) != 5 {
		t.Fatalf("LookupPrefix(a)=%v,%v", pr, err)
	}
	// Reverse prefix where prefix is all 0xFF (no successor) should still work.
	if err := b.Insert(IndexKey{Bytes: []byte{0xff, 0xff, 0x01}}, DocRef{DocID: 50, Version: 1}); err != nil {
		t.Fatal(err)
	}
	if err := b.Insert(IndexKey{Bytes: []byte{0xff, 0xff}}, DocRef{DocID: 51, Version: 1}); err != nil {
		t.Fatal(err)
	}
	pref = nil
	err = b.ScanPrefix(IndexKey{Bytes: []byte{0xff, 0xff}}, true, func(k IndexKey, ref DocRef) error {
		pref = append(pref, fmt.Sprintf("%x/%d", k.Bytes, ref.DocID))
		return nil
	})
	if err != nil || fmt.Sprint(pref) != "[ffff01/50 ffff/51]" {
		t.Fatalf("0xff prefix reverse=%v err=%v", pref, err)
	}

	// Callback error stops scan and propagates.
	stopErr := core.Newf(core.KindTimeout, "stop")
	calls := 0
	err = b.ScanRange(nil, nil, false, func(IndexKey, DocRef) error {
		calls++
		if calls == 2 {
			return stopErr
		}
		return nil
	})
	if err != stopErr || calls != 2 {
		t.Fatalf("scan stop: err=%v calls=%d", err, calls)
	}
	calls = 0
	err = b.ScanRange(nil, nil, true, func(IndexKey, DocRef) error {
		calls++
		if calls == 2 {
			return stopErr
		}
		return nil
	})
	if err != stopErr || calls != 2 {
		t.Fatalf("reverse scan stop: err=%v calls=%d", err, calls)
	}

	// Stats and Sync.
	st := b.Stats()
	if st.Entries != uint64(len(inserts)+2) || st.Bytes == 0 || st.Lookups == 0 || st.RangeScans == 0 {
		t.Fatalf("Stats=%+v", st)
	}
	if err := b.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	// Closed handle errors.
	if _, err := b.LookupEq(btKey("a")); err == nil {
		t.Fatal("LookupEq on closed index succeeded")
	}
	if err := b.Insert(btKey("x"), DocRef{DocID: 1}); err == nil {
		t.Fatal("Insert on closed index succeeded")
	}
	if err := b.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	// Reopen via a freshly-built equivalent spec.
	b2 := btOpen(t, btSpec(false), path)
	defer b2.Close()
	if b2.EntryCount() != uint64(len(inserts)+2) || b2.Height() != 1 || b2.RootPage() == 0 {
		t.Fatalf("reopen metadata: entries=%d height=%d root=%d", b2.EntryCount(), b2.Height(), b2.RootPage())
	}
	btCheckInvariants(t, b2)
	all2 := btScanAll(t, b2)
	if len(all2) != len(inserts)+2 {
		t.Fatalf("reopen scan len=%d", len(all2))
	}
	for _, k := range []string{"a", "aa", "ab", "b", "c", ""} {
		g1, _ := b2.LookupEq(btKey(k))
		var wantN int
		for _, e := range inserts {
			if string(e.Key.Bytes) == k {
				wantN++
			}
		}
		if len(g1) != wantN {
			t.Fatalf("reopen LookupEq(%q) len=%d want %d", k, len(g1), wantN)
		}
	}
	// Spec mismatch is rejected with validation.
	wrong := btSpec(false)
	wrong.Keys = []IndexField{{Path: "other", Dir: Asc}}
	if b3, err := OpenBTreeIndex(wrong, path); !core.IsKind(err, core.KindValidation) {
		if b3 != nil {
			_ = b3.Close()
		}
		t.Fatalf("spec mismatch err=%v want validation", err)
	}
	wrongUnique := btSpec(true)
	if b3, err := OpenBTreeIndex(wrongUnique, path); !core.IsKind(err, core.KindValidation) {
		if b3 != nil {
			_ = b3.Close()
		}
		t.Fatalf("unique mismatch err=%v want validation", err)
	}
}

func TestBTreeLargeSplitsInternalLevelsAndBulkLoad(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "splits.btree")
	spec := btSpec(false)
	b := btOpen(t, spec, path)
	// 512-byte keys make leaves hold ~7 entries and internal pages ~8 children,
	// forcing multiple leaf splits and internal-level splits (height >= 3).
	const n = 700
	entries := make([]KeyEntry, n)
	prefix := bytes.Repeat([]byte("K"), 512)
	for i := 0; i < n; i++ {
		key := make([]byte, 512)
		copy(key, prefix)
		// Vary the tail bytes so keys are unique and sorted by their suffix.
		binaryPutUint32(key[504:508], uint32(i))
		key[508] = byte(i)
		key[509] = byte(i >> 8)
		entries[i] = KeyEntry{Key: IndexKey{Bytes: key}, Doc: DocRef{DocID: uint64(i + 1), Version: 1}}
	}
	for i, e := range entries {
		if err := b.Insert(e.Key, e.Doc); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
		if i == 100 || i == 400 {
			btCheckInvariants(t, b)
		}
	}
	btCheckInvariants(t, b)
	if b.Height() < 3 {
		t.Fatalf("expected height >= 3 after large splits, got %d", b.Height())
	}
	if b.EntryCount() != n {
		t.Fatalf("EntryCount=%d want %d", b.EntryCount(), n)
	}
	// Point lookups for every entry (in random order).
	rng := rand.New(rand.NewSource(7))
	for _, idx := range rng.Perm(n)[:100] {
		got, err := b.LookupEq(entries[idx].Key)
		if err != nil || len(got) != 1 || got[0] != entries[idx].Doc {
			t.Fatalf("lookup %d = %v,%v", idx, got, err)
		}
	}
	// Full scan matches sorted entries and forward/reverse reverse each other.
	all := btScanAll(t, b)
	if len(all) != n {
		t.Fatalf("scan len=%d want %d", len(all), n)
	}
	sortedEntries := append([]KeyEntry(nil), entries...)
	sort.Slice(sortedEntries, func(i, j int) bool {
		return compareBTreeItem(btreeItem{key: sortedEntries[i].Key.Bytes, ref: sortedEntries[i].Doc},
			btreeItem{key: sortedEntries[j].Key.Bytes, ref: sortedEntries[j].Doc}) < 0
	})
	for i := range sortedEntries {
		if compareBytes(all[i].Key.Bytes, sortedEntries[i].Key.Bytes) != 0 || all[i].Doc != sortedEntries[i].Doc {
			t.Fatalf("scan[%d] mismatch", i)
		}
	}
	var rev []KeyEntry
	err := b.ScanRange(nil, nil, true, func(k IndexKey, ref DocRef) error {
		rev = append(rev, KeyEntry{Key: IndexKey{Bytes: append([]byte(nil), k.Bytes...)}, Doc: ref})
		return nil
	})
	if err != nil || len(rev) != n {
		t.Fatalf("reverse scan len=%d err=%v", len(rev), err)
	}
	for i := range rev {
		if compareBytes(rev[i].Key.Bytes, all[n-1-i].Key.Bytes) != 0 {
			t.Fatalf("reverse order mismatch at %d", i)
		}
	}
	// Range/prefix across leaves.
	lo := sortedEntries[100].Key
	hi := sortedEntries[199].Key
	var rangeCount int
	_ = b.ScanRange(&lo, &hi, false, func(IndexKey, DocRef) error { rangeCount++; return nil })
	if rangeCount != 100 {
		t.Fatalf("range count=%d want 100", rangeCount)
	}
	var prefCount int
	_ = b.ScanPrefix(IndexKey{Bytes: bytes.Repeat([]byte("K"), 500)}, false, func(IndexKey, DocRef) error { prefCount++; return nil })
	if prefCount != n {
		t.Fatalf("prefix count=%d want %d", prefCount, n)
	}
	// Close and reopen the large tree; invariants must validate every level.
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b2 := btOpen(t, spec, path)
	if b2.Height() < 3 || b2.EntryCount() != n {
		t.Fatalf("reopen large tree: height=%d entries=%d", b2.Height(), b2.EntryCount())
	}
	btCheckInvariants(t, b2)
	_ = b2.Close()

	// BulkLoad the same entries in shuffled order into a fresh file; result must
	// satisfy invariants and expose identical scan/lookup results.
	bulkPath := filepath.Join(dir, "bulk.btree")
	shuffled := append([]KeyEntry(nil), entries...)
	rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	// Include duplicate exact entries to verify dedup.
	shuffled = append(shuffled, shuffled[0], shuffled[1])
	bb, err := BulkLoadBTreeIndex(spec, bulkPath, shuffled)
	if err != nil {
		t.Fatalf("BulkLoadBTreeIndex: %v", err)
	}
	btCheckInvariants(t, bb)
	if bb.EntryCount() != n {
		t.Fatalf("bulk EntryCount=%d want %d", bb.EntryCount(), n)
	}
	bulkAll := btScanAll(t, bb)
	if len(bulkAll) != n {
		t.Fatalf("bulk scan len=%d", len(bulkAll))
	}
	for i := range sortedEntries {
		if compareBytes(bulkAll[i].Key.Bytes, sortedEntries[i].Key.Bytes) != 0 || bulkAll[i].Doc != sortedEntries[i].Doc {
			t.Fatalf("bulk scan order mismatch at %d", i)
		}
	}
	if got, err := bb.LookupEq(entries[350].Key); err != nil || len(got) != 1 || got[0] != entries[350].Doc {
		t.Fatalf("bulk lookup=%v,%v", got, err)
	}
	// Reload existing index via BulkLoad replaces contents.
	if err := bb.BulkLoad([]KeyEntry{{btKey("only"), DocRef{DocID: 1, Version: 1}}}); err != nil {
		t.Fatalf("BulkLoad replace: %v", err)
	}
	btCheckInvariants(t, bb)
	allRepl := btScanAll(t, bb)
	if len(allRepl) != 1 || string(allRepl[0].Key.Bytes) != "only" {
		t.Fatalf("after replace scan=%v", allRepl)
	}
	// BulkLoad empty resets to empty tree.
	if err := bb.BulkLoad(nil); err != nil {
		t.Fatal(err)
	}
	btCheckInvariants(t, bb)
	if bb.EntryCount() != 0 || bb.RootPage() != 0 || bb.Height() != 0 {
		t.Fatalf("empty bulk load state: entries=%d root=%d height=%d", bb.EntryCount(), bb.RootPage(), bb.Height())
	}
	_ = bb.Close()
	// Reopen the replaced/empty file cleanly and refill.
	bb2 := btOpen(t, spec, bulkPath)
	defer bb2.Close()
	btCheckInvariants(t, bb2)
	if err := bb2.BulkLoad(entries); err != nil {
		t.Fatal(err)
	}
	btCheckInvariants(t, bb2)
	if bb2.EntryCount() != n {
		t.Fatalf("re-bulk entryCount=%d", bb2.EntryCount())
	}
}

func binaryPutUint32(b []byte, v uint32) {
	b[0] = byte(v)
	b[1] = byte(v >> 8)
	b[2] = byte(v >> 16)
	b[3] = byte(v >> 24)
}

func TestBTreeUniqueEnforcement(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "unique.btree")
	spec := btSpec(true)
	b := btOpen(t, spec, path)
	// Same key with two DocIDs conflicts.
	if err := b.Insert(btKey("u1"), DocRef{DocID: 1, Version: 1}); err != nil {
		t.Fatal(err)
	}
	if err := b.Insert(btKey("u1"), DocRef{DocID: 1, Version: 1}); err != nil {
		t.Fatalf("idempotent unique insert: %v", err)
	}
	err := b.Insert(btKey("u1"), DocRef{DocID: 2, Version: 1})
	if !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("unique conflict err=%v want duplicate_key", err)
	}
	if ce, ok := core.AsError(err); !ok || ce.Details["index"] != "btree_idx" || ce.Key == "" {
		t.Fatalf("duplicate error details missing: %+v", ce)
	}
	if b.EntryCount() != 1 {
		t.Fatalf("EntryCount after conflict=%d want 1", b.EntryCount())
	}
	// Same DocID with newer version replaces the entry.
	if err := b.Insert(btKey("u1"), DocRef{DocID: 1, Version: 2}); err != nil {
		t.Fatalf("unique version update: %v", err)
	}
	got, err := b.LookupEq(btKey("u1"))
	if err != nil || !reflect.DeepEqual(got, []DocRef{{DocID: 1, Version: 2}}) || b.EntryCount() != 1 {
		t.Fatalf("unique version update got=%v entries=%d err=%v", got, b.EntryCount(), err)
	}
	btCheckInvariants(t, b)
	// Removing the owner frees the key.
	if err := b.Remove(btKey("u1"), DocRef{DocID: 1, Version: 2}); err != nil {
		t.Fatal(err)
	}
	if err := b.Insert(btKey("u1"), DocRef{DocID: 3, Version: 1}); err != nil {
		t.Fatal(err)
	}
	got, _ = b.LookupEq(btKey("u1"))
	if len(got) != 1 || got[0].DocID != 3 {
		t.Fatalf("after replacement=%v", got)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen enforces uniqueness again.
	b2 := btOpen(t, spec, path)
	defer b2.Close()
	if err := b2.Insert(btKey("u1"), DocRef{DocID: 4, Version: 1}); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("reopen unique conflict err=%v", err)
	}
	btCheckInvariants(t, b2)
	// BulkLoad unique conflict across different DocIDs.
	if err := b2.BulkLoad([]KeyEntry{
		{btKey("same"), DocRef{DocID: 1, Version: 1}},
		{btKey("same"), DocRef{DocID: 2, Version: 1}},
	}); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("bulk unique conflict err=%v", err)
	}
	// Failed bulk load leaves previous contents intact.
	if b2.EntryCount() != 1 {
		t.Fatalf("failed bulk load changed entries to %d", b2.EntryCount())
	}
	// Same docID multiple versions keeps the highest version.
	if err := b2.BulkLoad([]KeyEntry{
		{btKey("v"), DocRef{DocID: 7, Version: 1}},
		{btKey("v"), DocRef{DocID: 7, Version: 5}},
		{btKey("v"), DocRef{DocID: 7, Version: 3}},
	}); err != nil {
		t.Fatalf("bulk unique version dedup: %v", err)
	}
	got, _ = b2.LookupEq(btKey("v"))
	if len(got) != 1 || got[0] != (DocRef{DocID: 7, Version: 5}) {
		t.Fatalf("bulk unique highest version=%v", got)
	}
	btCheckInvariants(t, b2)
}

func TestBTreeDeleteEmptyRootCollapseAndReuse(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "delete.btree")
	spec := btSpec(false)
	b := btOpen(t, spec, path)
	// Build a multi-level tree with repeated keys and docs.
	const n = 900
	keys := []string{"a", "b", "c", "d", "aa", "ab", "ba", "bb", "z"}
	var entries []KeyEntry
	rng := rand.New(rand.NewSource(5))
	for i := 0; i < n; i++ {
		k := keys[rng.Intn(len(keys))] + fmt.Sprintf("-%03d", i%150)
		e := KeyEntry{Key: btKey(k), Doc: DocRef{DocID: uint64(i%17 + 1), Version: uint64(i%3 + 1)}}
		entries = append(entries, e)
	}
	// Insert unique tuple set (skip duplicates according to Insert semantics).
	inserted := map[string]bool{}
	var live []KeyEntry
	for _, e := range entries {
		id := string(e.Key.Bytes) + fmt.Sprintf("/%d/%d", e.Doc.DocID, e.Doc.Version)
		if inserted[id] {
			continue
		}
		inserted[id] = true
		if err := b.Insert(e.Key, e.Doc); err != nil {
			t.Fatalf("insert: %v", err)
		}
		live = append(live, e)
	}
	btCheckInvariants(t, b)
	initialEntries := b.EntryCount()
	if initialEntries != uint64(len(live)) {
		t.Fatalf("EntryCount=%d want %d", initialEntries, len(live))
	}
	if b.Height() < 2 {
		t.Fatalf("expected multi-level tree, height=%d", b.Height())
	}
	// Remove missing entries is a no-op.
	if err := b.Remove(btKey("nope"), DocRef{DocID: 99}); err != nil {
		t.Fatal(err)
	}
	if err := b.Remove(btKey(string(live[0].Key.Bytes)), DocRef{DocID: live[0].Doc.DocID, Version: live[0].Doc.Version + 100}); err != nil {
		t.Fatal(err)
	}
	if b.EntryCount() != initialEntries {
		t.Fatalf("no-op removes changed entries")
	}
	// Remove first half in shuffled order, checking invariants mid-way.
	order := rng.Perm(len(live))
	for idx, pos := range order {
		e := live[pos]
		if err := b.Remove(e.Key, e.Doc); err != nil {
			t.Fatalf("remove %d: %v", idx, err)
		}
		if idx == len(live)/2 {
			btCheckInvariants(t, b)
		}
	}
	if b.EntryCount() != 0 || b.RootPage() != 0 || b.Height() != 0 {
		t.Fatalf("empty after delete: entries=%d root=%d height=%d", b.EntryCount(), b.RootPage(), b.Height())
	}
	btCheckInvariants(t, b)
	// Reopen empty tree.
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b2 := btOpen(t, spec, path)
	defer b2.Close()
	btCheckInvariants(t, b2)
	if b2.EntryCount() != 0 || b2.RootPage() != 0 || b2.Height() != 0 {
		t.Fatalf("reopen empty wrong")
	}
	// Reuse freed pages: reinsert a full set and check page reuse/bounds.
	for _, e := range live {
		if err := b2.Insert(e.Key, e.Doc); err != nil {
			t.Fatal(err)
		}
	}
	btCheckInvariants(t, b2)
	if b2.EntryCount() != uint64(len(live)) {
		t.Fatalf("reinsert EntryCount=%d", b2.EntryCount())
	}
	// Reopen populated after churn.
	if err := b2.Close(); err != nil {
		t.Fatal(err)
	}
	b3 := btOpen(t, spec, path)
	defer b3.Close()
	btCheckInvariants(t, b3)
	if b3.EntryCount() != uint64(len(live)) {
		t.Fatalf("reopen churned EntryCount=%d", b3.EntryCount())
	}
}

func TestBTreeRandomDifferentialInvariants(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "diff.btree")
	spec := btSpec(false)
	b := btOpen(t, spec, path)
	// Oracle: key string -> set of DocRefs.
	oracle := make(map[string]map[DocRef]bool)
	rng := rand.New(rand.NewSource(20261231))
	keySet := make([]string, 0, 120)
	for i := 0; i < 120; i++ {
		keySet = append(keySet, fmt.Sprintf("key-%03d", i%40))
	}
	docs := []DocRef{}
	for id := 1; id <= 25; id++ {
		for ver := 1; ver <= 2; ver++ {
			docs = append(docs, DocRef{DocID: uint64(id), Version: uint64(ver)})
		}
	}
	for i := 0; i < 10000; i++ {
		k := keySet[rng.Intn(len(keySet))]
		d := docs[rng.Intn(len(docs))]
		switch op := rng.Intn(10); {
		case op < 5:
			if err := b.Insert(btKey(k), d); err != nil {
				t.Fatalf("insert %d: %v", i, err)
			}
			if oracle[k] == nil {
				oracle[k] = make(map[DocRef]bool)
			}
			oracle[k][d] = true
		case op < 8:
			if err := b.Remove(btKey(k), d); err != nil {
				t.Fatalf("remove %d: %v", i, err)
			}
			if m := oracle[k]; m != nil {
				delete(m, d)
				if len(m) == 0 {
					delete(oracle, k)
				}
			}
		default:
			got, err := b.LookupEq(btKey(k))
			if err != nil {
				t.Fatalf("lookup %d: %v", i, err)
			}
			want := oracleRefsSorted(oracle[k])
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("LookupEq(%s)=%v want %v at op %d", k, got, want, i)
			}
		}
		if i%1500 == 1499 {
			btCheckInvariants(t, b)
		}
	}
	var wantTotal uint64
	for _, m := range oracle {
		wantTotal += uint64(len(m))
	}
	if b.EntryCount() != wantTotal {
		t.Fatalf("EntryCount=%d want %d", b.EntryCount(), wantTotal)
	}
	btCheckInvariants(t, b)
	// Differential full scan against sorted oracle entries.
	type tuple struct {
		key string
		ref DocRef
	}
	var wantTuples []tuple
	for k, m := range oracle {
		for ref := range m {
			wantTuples = append(wantTuples, tuple{key: k, ref: ref})
		}
	}
	sort.Slice(wantTuples, func(i, j int) bool {
		if wantTuples[i].key != wantTuples[j].key {
			return wantTuples[i].key < wantTuples[j].key
		}
		if wantTuples[i].ref.DocID != wantTuples[j].ref.DocID {
			return wantTuples[i].ref.DocID < wantTuples[j].ref.DocID
		}
		return wantTuples[i].ref.Version < wantTuples[j].ref.Version
	})
	all := btScanAll(t, b)
	if len(all) != len(wantTuples) {
		t.Fatalf("scan len=%d want %d", len(all), len(wantTuples))
	}
	for i, wt := range wantTuples {
		if string(all[i].Key.Bytes) != wt.key || all[i].Doc != wt.ref {
			t.Fatalf("scan[%d]=%q/%+v want %q/%+v", i, all[i].Key.Bytes, all[i].Doc, wt.key, wt.ref)
		}
	}
	// Range lookups across random bounds match oracle.
	for trial := 0; trial < 50; trial++ {
		lo := btKey(keySet[rng.Intn(len(keySet))])
		hi := btKey(keySet[rng.Intn(len(keySet))])
		got, err := b.LookupRange(&lo, &hi)
		if err != nil {
			t.Fatal(err)
		}
		var want []DocRef
		for _, wt := range wantTuples {
			if wt.key >= string(lo.Bytes) && wt.key <= string(hi.Bytes) {
				want = append(want, wt.ref)
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("range %q..%q mismatch got=%v want=%v", lo.Bytes, hi.Bytes, got, want)
		}
		// Reverse scan yields reversed entries.
		var rev []string
		_ = b.ScanRange(&lo, &hi, true, func(k IndexKey, ref DocRef) error {
			rev = append(rev, fmt.Sprintf("%s/%d/%d", k.Bytes, ref.DocID, ref.Version))
			return nil
		})
		var fwd []string
		_ = b.ScanRange(&lo, &hi, false, func(k IndexKey, ref DocRef) error {
			fwd = append(fwd, fmt.Sprintf("%s/%d/%d", k.Bytes, ref.DocID, ref.Version))
			return nil
		})
		if len(rev) != len(fwd) {
			t.Fatalf("reverse range len=%d want %d", len(rev), len(fwd))
		}
		for i := range rev {
			if rev[i] != fwd[len(fwd)-1-i] {
				t.Fatalf("reverse mismatch at %d", i)
			}
		}
	}
	// Reopen and re-verify.
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b2 := btOpen(t, spec, path)
	defer b2.Close()
	btCheckInvariants(t, b2)
	if b2.EntryCount() != wantTotal {
		t.Fatalf("reopen EntryCount=%d want %d", b2.EntryCount(), wantTotal)
	}
	all2 := btScanAll(t, b2)
	if len(all2) != len(wantTuples) {
		t.Fatalf("reopen scan len=%d want %d", len(all2), len(wantTuples))
	}
	for i, wt := range wantTuples {
		if string(all2[i].Key.Bytes) != wt.key || all2[i].Doc != wt.ref {
			t.Fatalf("reopen scan[%d] mismatch", i)
		}
	}
}

func oracleRefsSorted(m map[DocRef]bool) []DocRef {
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

func TestBTreeCorruptionDetectionAndValidation(t *testing.T) {
	dir := t.TempDir()
	spec := btSpec(false)
	makeTree := func(name string, n int) string {
		p := filepath.Join(dir, name)
		b, err := OpenBTreeIndex(spec, p)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < n; i++ {
			if err := b.Insert(btKey(fmt.Sprintf("ckey-%04d", i)), DocRef{DocID: uint64(i + 1), Version: 1}); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		return p
	}
	// Flip bytes in meta, leaf and internal pages -> Open returns KindCorrupt.
	base := makeTree("corrupt-base.btree", 300)
	raw, err := os.ReadFile(base)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) < 2*btreePageSize {
		t.Fatalf("tree too small for test: %d bytes", len(raw))
	}
	// Page offsets: meta 0, then pages 1..; flip header, body and CRC areas.
	offsets := []int64{0, 0, 0, 0, int64(btreePageSize), int64(btreePageSize), int64(2 * btreePageSize)}
	positions := []int64{0, 8, 20, 39, 0, 100, 100}
	for i, off := range offsets {
		bad := append([]byte(nil), raw...)
		pos := off + positions[i]
		if pos >= int64(len(bad)) {
			continue
		}
		bad[pos] ^= 0x01
		p := filepath.Join(dir, fmt.Sprintf("corrupt-%d.btree", i))
		if err := os.WriteFile(p, bad, 0o644); err != nil {
			t.Fatal(err)
		}
		b, oerr := OpenBTreeIndex(spec, p)
		if oerr == nil {
			_ = b.Close()
			t.Errorf("corruption case %d at offset %d accepted", i, pos)
			continue
		}
		if !core.IsKind(oerr, core.KindCorrupt) {
			t.Errorf("corruption case %d err=%v kind=%v want corrupt", i, oerr, core.KindOf(oerr))
		}
	}
	// Truncated file and extra trailing page -> corrupt.
	p := filepath.Join(dir, "corrupt-trunc.btree")
	if err := os.WriteFile(p, raw[:len(raw)-10], 0o644); err != nil {
		t.Fatal(err)
	}
	if b, err := OpenBTreeIndex(spec, p); !core.IsKind(err, core.KindCorrupt) {
		if b != nil {
			_ = b.Close()
		}
		t.Fatalf("truncated tree err=%v want corrupt", err)
	}
	p2 := filepath.Join(dir, "corrupt-extra.btree")
	if err := os.WriteFile(p2, append(append([]byte(nil), raw...), make([]byte, btreePageSize)...), 0o644); err != nil {
		t.Fatal(err)
	}
	if b, err := OpenBTreeIndex(spec, p2); !core.IsKind(err, core.KindCorrupt) {
		if b != nil {
			_ = b.Close()
		}
		t.Fatalf("extra page tree err=%v want corrupt", err)
	}
	// Spec mismatch.
	wrong := btSpec(false)
	wrong.Keys = []IndexField{{Path: "other", Dir: Asc}}
	if b, err := OpenBTreeIndex(wrong, base); !core.IsKind(err, core.KindValidation) {
		if b != nil {
			_ = b.Close()
		}
		t.Fatalf("spec mismatch err=%v want validation", err)
	}

	// Corrupt a live tree while open: LookupEq/Scan/CheckInvariants detect it.
	livePath := makeTree("corrupt-live.btree", 250)
	live, err := OpenBTreeIndex(spec, livePath)
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	// Pick a reachable page and corrupt a byte in its body.
	rootID := live.RootPage()
	if rootID == 0 {
		t.Fatal("live tree has no root")
	}
	f, err := os.OpenFile(livePath, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	off := int64(rootID)*btreePageSize + btreeHeaderSize + 2
	var one [1]byte
	if _, err := f.ReadAt(one[:], off); err != nil {
		t.Fatal(err)
	}
	one[0] ^= 0x42
	if _, err := f.WriteAt(one[:], off); err != nil {
		t.Fatal(err)
	}
	_ = f.Sync()
	_ = f.Close()
	if _, err := live.LookupEq(btKey("ckey-0001")); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("live corrupted lookup err=%v want corrupt", err)
	}
	if err := live.ScanRange(nil, nil, false, func(IndexKey, DocRef) error { return nil }); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("live corrupted scan err=%v want corrupt", err)
	}
	if err := live.CheckInvariants(); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("live corrupted CheckInvariants err=%v want corrupt", err)
	}

	// Validation/nil guards.
	if _, err := OpenBTreeIndex(spec, ""); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty path err=%v", err)
	}
	var nilB *BTreeIndex
	if err := nilB.Insert(btKey("a"), DocRef{}); err == nil {
		t.Fatal("nil Insert did not error")
	}
	if err := nilB.Remove(btKey("a"), DocRef{}); err == nil {
		t.Fatal("nil Remove did not error")
	}
	if _, err := nilB.LookupEq(btKey("a")); err == nil {
		t.Fatal("nil LookupEq did not error")
	}
	if _, err := nilB.LookupRange(nil, nil); err == nil {
		t.Fatal("nil LookupRange did not error")
	}
	if err := nilB.ScanRange(nil, nil, false, func(IndexKey, DocRef) error { return nil }); err == nil {
		t.Fatal("nil ScanRange did not error")
	}
	if err := nilB.BulkLoad(nil); err == nil {
		t.Fatal("nil BulkLoad did not error")
	}
	if nilB.Stats() != (IndexStats{}) || nilB.Path() != "" || nilB.Height() != 0 || nilB.RootPage() != 0 || nilB.PageCount() != 0 || nilB.EntryCount() != 0 {
		t.Fatal("nil btree accessors non-zero")
	}
	if err := nilB.Close(); err != nil {
		t.Fatalf("nil Close: %v", err)
	}
	validTree := btOpen(t, spec, filepath.Join(dir, "valid.btree"))
	defer validTree.Close()
	tooLong := make([]byte, btreeMaxKeyLen+1)
	if err := validTree.Insert(IndexKey{Bytes: tooLong}, DocRef{DocID: 1}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("overlong Insert err=%v", err)
	}
	if _, err := validTree.LookupEq(IndexKey{Bytes: tooLong}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("overlong LookupEq err=%v", err)
	}
	if err := validTree.ScanRange(nil, nil, false, nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("nil callback err=%v", err)
	}
	if err := validTree.BulkLoad([]KeyEntry{{Key: IndexKey{Bytes: tooLong}, Doc: DocRef{DocID: 1}}}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bulk overlong key err=%v", err)
	}
	// Max-length key accepted.
	maxKey := make([]byte, btreeMaxKeyLen)
	for i := range maxKey {
		maxKey[i] = byte(i)
	}
	if err := validTree.Insert(IndexKey{Bytes: maxKey}, DocRef{DocID: 77, Version: 1}); err != nil {
		t.Fatalf("max key insert: %v", err)
	}
	if got, err := validTree.LookupEq(IndexKey{Bytes: maxKey}); err != nil || len(got) != 1 || got[0].DocID != 77 {
		t.Fatalf("max key lookup=%v,%v", got, err)
	}
	btCheckInvariants(t, validTree)
}

func TestBTreePageEncodingRoundTrip(t *testing.T) {
	// Leaf page round trip.
	items := []btreeItem{
		{key: []byte("a"), ref: DocRef{DocID: 1, Version: 2}},
		{key: []byte("ab"), ref: DocRef{DocID: 3, Version: 4}},
		{key: []byte{0, 1}, ref: DocRef{DocID: 5, Version: 6}},
	}
	raw, err := encodeBTreeLeafPage(7, 8, 9, items)
	if err != nil {
		t.Fatal(err)
	}
	pg, err := decodeBTreePage(raw)
	if err != nil {
		t.Fatal(err)
	}
	if pg.typ != btreePageLeaf || pg.pageID != 7 || pg.next != 8 || pg.prev != 9 || len(pg.items) != len(items) {
		t.Fatalf("decoded leaf page wrong: %+v", pg)
	}
	for i := range items {
		if !bytes.Equal(pg.items[i].key, items[i].key) || pg.items[i].ref != items[i].ref {
			t.Fatalf("leaf item %d mismatch", i)
		}
	}
	// Internal page round trip.
	seps := []btreeItem{
		{key: []byte("m"), ref: DocRef{DocID: 10, Version: 1}},
		{key: []byte("z"), ref: DocRef{DocID: 20, Version: 2}},
	}
	children := []uint32{3, 4, 5}
	raw, err = encodeBTreeInternalPage(11, children, seps)
	if err != nil {
		t.Fatal(err)
	}
	pg, err = decodeBTreePage(raw)
	if err != nil {
		t.Fatal(err)
	}
	if pg.typ != btreePageInternal || pg.pageID != 11 || len(pg.items) != 2 || !reflect.DeepEqual(pg.children, children) {
		t.Fatalf("decoded internal page wrong: %+v", pg)
	}
	for i := range seps {
		if !bytes.Equal(pg.items[i].key, seps[i].key) || pg.items[i].ref != seps[i].ref {
			t.Fatalf("internal sep %d mismatch", i)
		}
	}
	// Free page decodes; meta page decodes as meta.
	freeRaw := encodeBTreeFreePage(12, 13)
	fp, err := decodeBTreePage(freeRaw)
	if err != nil || fp.typ != btreePageFree || fp.pageID != 12 || fp.next != 13 {
		t.Fatalf("free page decode: %+v err=%v", fp, err)
	}
	metaRaw := encodeBTreeMetaPage(99, btreeKeySchemaVersion, 4, 3, 10, 11, 123)
	mp, err := decodeBTreePage(metaRaw)
	if err != nil || mp.typ != btreePageMeta || mp.pageID != 0 {
		t.Fatalf("meta page decode: %+v err=%v", mp, err)
	}
	// CRC flip corruption.
	bad := append([]byte(nil), raw...)
	bad[len(bad)-1] ^= 0x01
	if _, err := decodeBTreePage(bad); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("leaf CRC flip err=%v want corrupt", err)
	}
	bad = append([]byte(nil), raw...)
	bad[0] = 'X'
	if _, err := decodeBTreePage(bad); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("magic flip err=%v want corrupt", err)
	}
	// Overflow checks.
	bigKey := make([]byte, btreeMaxKeyLen+1)
	if _, err := encodeBTreeLeafPage(1, 0, 0, []btreeItem{{key: bigKey}}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("overlong leaf key err=%v", err)
	}
	var tooMany []btreeItem
	for i := 0; i < 30; i++ {
		tooMany = append(tooMany, btreeItem{key: bytes.Repeat([]byte("x"), 200), ref: DocRef{DocID: uint64(i + 1)}})
	}
	if _, err := encodeBTreeLeafPage(1, 0, 0, tooMany); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("leaf overflow err=%v", err)
	}
	// Internal/leaf binary search helpers.
	sorted := []btreeItem{
		{key: []byte("a"), ref: DocRef{DocID: 1, Version: 1}},
		{key: []byte("a"), ref: DocRef{DocID: 2, Version: 1}},
		{key: []byte("b"), ref: DocRef{DocID: 1, Version: 1}},
	}
	if btreeUpperBound(sorted, sorted[1]) != 2 {
		t.Fatalf("upperBound = %d want 2", btreeUpperBound(sorted, sorted[1]))
	}
	if btreeLowerBound(sorted, sorted[1]) != 1 {
		t.Fatalf("lowerBound = %d want 1", btreeLowerBound(sorted, sorted[1]))
	}
}

func TestBTreeConcurrentReadersAndWriterRace(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "race.btree")
	spec := btSpec(false)
	b := btOpen(t, spec, path)
	defer b.Close()
	const n = 200
	for i := 0; i < n; i++ {
		if err := b.Insert(btKey(fmt.Sprintf("k-%03d", i)), DocRef{DocID: uint64(i + 1), Version: 1}); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(300 + g)))
			for i := 0; i < 150; i++ {
				switch r.Intn(5) {
				case 0:
					if err := b.Insert(btKey(fmt.Sprintf("k-%03d", r.Intn(300))), DocRef{DocID: uint64(r.Intn(300) + 1), Version: uint64(i)}); err != nil {
						select {
						case errCh <- err:
						default:
						}
						return
					}
				case 1:
					if err := b.Remove(btKey(fmt.Sprintf("k-%03d", r.Intn(300))), DocRef{DocID: uint64(r.Intn(300) + 1), Version: uint64(r.Intn(4))}); err != nil {
						select {
						case errCh <- err:
						default:
						}
						return
					}
				case 2:
					if _, err := b.LookupEq(btKey(fmt.Sprintf("k-%03d", r.Intn(300)))); err != nil {
						select {
						case errCh <- err:
						default:
						}
						return
					}
				case 3:
					_ = b.ScanRange(&IndexKey{Bytes: []byte("k-010")}, &IndexKey{Bytes: []byte("k-090")}, r.Intn(2) == 0, func(IndexKey, DocRef) error { return nil })
				default:
					_ = b.Stats()
					_ = b.EntryCount()
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent error: %v", err)
	}
	btCheckInvariants(t, b)
}
