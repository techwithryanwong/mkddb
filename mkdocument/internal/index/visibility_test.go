package index

import (
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/txn"
)

func TestVisibleAtSnapshotBoundaries(t *testing.T) {
	cases := []struct {
		version, snapshot uint64
		want              bool
	}{
		{0, 0, true},
		{0, 1, true},
		{5, 10, true},
		{10, 10, true},
		{11, 10, false},
		{1, 0, false},
		{^uint64(0), ^uint64(0), true},
		{^uint64(0), ^uint64(0) - 1, false},
	}
	for _, tc := range cases {
		if got := VisibleAt(tc.version, tc.snapshot); got != tc.want {
			t.Errorf("VisibleAt(%d, %d) = %v want %v", tc.version, tc.snapshot, got, tc.want)
		}
	}
}

func TestVisibleEntriesNewestVisiblePerDoc(t *testing.T) {
	key := func(s string) IndexKey { return IndexKey{Bytes: []byte(s)} }
	entries := []IndexEntry{
		{Key: key("a-v1"), DocID: 1, Version: 1},
		{Key: key("a-v5"), DocID: 1, Version: 5},
		{Key: key("a-v9"), DocID: 1, Version: 9},
		{Key: key("b-v3"), DocID: 2, Version: 3},
		{Key: key("c-v2"), DocID: 3, Version: 2},
		{Key: key("c-v4"), DocID: 3, Version: 4},
	}
	// Snapshot 0 sees nothing.
	if got := VisibleEntries(entries, 0); len(got) != 0 {
		t.Fatalf("snapshot 0 entries = %+v, want none", got)
	}
	// Snapshot 4: doc1 v1, doc2 v3, doc3 v4. One entry per doc, sorted by DocID.
	got := VisibleEntries(entries, 4)
	want := []IndexEntry{
		{Key: key("a-v1"), DocID: 1, Version: 1},
		{Key: key("b-v3"), DocID: 2, Version: 3},
		{Key: key("c-v4"), DocID: 3, Version: 4},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("snapshot 4 entries = %+v, want %+v", got, want)
	}
	// Snapshot 5 picks the in-place update for doc1 and still dedupes.
	got = VisibleEntries(entries, 5)
	want = []IndexEntry{
		{Key: key("a-v5"), DocID: 1, Version: 5},
		{Key: key("b-v3"), DocID: 2, Version: 3},
		{Key: key("c-v4"), DocID: 3, Version: 4},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("snapshot 5 entries = %+v, want %+v", got, want)
	}
	// Snapshot 9 includes every doc's final version, still one entry per doc.
	got = VisibleEntries(entries, 9)
	if len(got) != 3 {
		t.Fatalf("snapshot 9 dedupe failed: %+v", got)
	}
	for i := 1; i < len(got); i++ {
		if got[i-1].DocID > got[i].DocID {
			t.Fatalf("Snapshot entries not ordered: %+v", got)
		}
	}
	// Same entries in reverse order must yield identical output.
	reversed := make([]IndexEntry, len(entries))
	for i := range entries {
		reversed[i] = entries[len(entries)-1-i]
	}
	if !reflect.DeepEqual(VisibleEntries(reversed, 5), VisibleEntries(entries, 5)) {
		t.Fatal("VisibleEntries output depends on input order")
	}
}

func TestVisibleEntriesAndGCTieBreakDeterministic(t *testing.T) {
	key := func(s string) IndexKey { return IndexKey{Bytes: []byte(s)} }
	entries := []IndexEntry{
		{Key: key("b"), DocID: 1, Version: 3},
		{Key: key("a"), DocID: 1, Version: 3},
	}
	reversed := []IndexEntry{entries[1], entries[0]}
	want := []IndexEntry{{Key: key("a"), DocID: 1, Version: 3}}
	if got := VisibleEntries(entries, 3); !reflect.DeepEqual(got, want) {
		t.Fatalf("VisibleEntries tie = %+v, want %+v", got, want)
	}
	if got := VisibleEntries(reversed, 3); !reflect.DeepEqual(got, want) {
		t.Fatal("VisibleEntries tie depends on input order")
	}
	gc := GCEntries(entries, 5)
	gcReversed := GCEntries(reversed, 5)
	if !reflect.DeepEqual(gc, want) || !reflect.DeepEqual(gcReversed, want) {
		t.Fatalf("GCEntries tie = %+v / %+v, want %+v", gc, gcReversed, want)
	}
}

func TestGCEntriesPreservesSnapshotVisibility(t *testing.T) {
	entry := func(docID, version uint64) IndexEntry {
		return IndexEntry{Key: IndexKey{Bytes: []byte{byte(version)}}, DocID: docID, Version: version}
	}
	cases := []struct {
		name    string
		entries []IndexEntry
		safe    uint64
	}{
		{
			name: "gap below and above watermark",
			entries: []IndexEntry{
				entry(1, 1), entry(1, 3),
			},
			safe: 2,
		},
		{
			name: "exact watermark entry drops older",
			entries: []IndexEntry{
				entry(1, 1), entry(1, 2), entry(1, 3),
			},
			safe: 2,
		},
		{
			name: "all entries below watermark keep newest",
			entries: []IndexEntry{
				entry(1, 1), entry(1, 2),
			},
			safe: 5,
		},
		{
			name: "all entries above watermark keep all",
			entries: []IndexEntry{
				entry(1, 5), entry(1, 7),
			},
			safe: 2,
		},
		{
			name: "watermark entry retained with newer",
			entries: []IndexEntry{
				entry(1, 1), entry(1, 4), entry(1, 7),
			},
			safe: 4,
		},
		{
			name: "watermark zero keeps all",
			entries: []IndexEntry{
				entry(1, 1), entry(1, 3),
			},
			safe: 0,
		},
		{
			name: "multiple docs interleaved",
			entries: []IndexEntry{
				entry(1, 1), entry(2, 2), entry(3, 2), entry(1, 5),
				entry(2, 6), entry(3, 4), entry(4, 1),
			},
			safe: 3,
		},
		{
			name:    "empty input",
			entries: nil,
			safe:    7,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gc := GCEntries(tc.entries, tc.safe)
			maxVersion := tc.safe
			for _, e := range tc.entries {
				if e.Version > maxVersion {
					maxVersion = e.Version
				}
			}
			// GC must never change what any snapshot at or above the safe
			// watermark can see.
			for snapshot := tc.safe; snapshot <= maxVersion+2; snapshot++ {
				got := VisibleEntries(gc, snapshot)
				want := VisibleEntries(tc.entries, snapshot)
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("safe=%d snapshot=%d: GC changed visibility: got %+v want %+v (gc=%+v)",
						tc.safe, snapshot, got, want, gc)
				}
			}
		})
	}
}

func TestGCEntriesDropsObsoleteVersions(t *testing.T) {
	key := func(s string) IndexKey { return IndexKey{Bytes: []byte(s)} }
	entries := []IndexEntry{
		{Key: key("a1"), DocID: 1, Version: 1},
		{Key: key("a2"), DocID: 1, Version: 2},
		{Key: key("a3"), DocID: 1, Version: 3},
		{Key: key("b1"), DocID: 2, Version: 1},
		{Key: key("b3"), DocID: 2, Version: 3},
	}
	gc := GCEntries(entries, 2)
	want := []IndexEntry{
		// Doc 1 has an exact watermark entry so v1 is obsolete; v2 and v3 stay.
		{Key: key("a2"), DocID: 1, Version: 2},
		{Key: key("a3"), DocID: 1, Version: 3},
		// Doc 2 has a gap: v1 is still the newest entry visible at snapshot 2.
		{Key: key("b1"), DocID: 2, Version: 1},
		{Key: key("b3"), DocID: 2, Version: 3},
	}
	if !reflect.DeepEqual(gc, want) {
		t.Fatalf("GCEntries(_, 2) = %+v, want %+v", gc, want)
	}
	// Above every version only the newest entry per doc remains.
	allOld := GCEntries(entries, 10)
	wantAllOld := []IndexEntry{
		{Key: key("a3"), DocID: 1, Version: 3},
		{Key: key("b3"), DocID: 2, Version: 3},
	}
	if !reflect.DeepEqual(allOld, wantAllOld) {
		t.Fatalf("GCEntries(_, 10) = %+v, want %+v", allOld, wantAllOld)
	}
	// Same input shuffled yields the same ordered output.
	shuffled := []IndexEntry{entries[4], entries[2], entries[0], entries[3], entries[1]}
	if !reflect.DeepEqual(GCEntries(shuffled, 2), want) {
		t.Fatal("GCEntries output depends on input order")
	}
}

func TestGCEntriesWithSnapshotRegistryWatermark(t *testing.T) {
	key := func(s string) IndexKey { return IndexKey{Bytes: []byte(s)} }
	reg := txn.NewSnapshotRegistry()
	_, release := reg.Register(txn.CommitTS(2), time.Minute)
	defer release()
	reg.AdvanceCommit(10)
	safe := uint64(reg.SafeGCTs())
	if safe != 2 {
		t.Fatalf("SafeGCTs with active snapshot at 2 = %d want 2", safe)
	}
	entries := []IndexEntry{
		{Key: key("a1"), DocID: 1, Version: 1},
		{Key: key("a3"), DocID: 1, Version: 3},
		{Key: key("b10"), DocID: 2, Version: 10},
	}
	gc := GCEntries(entries, safe)
	for _, snapshot := range []uint64{2, 3, 10} {
		if got, want := VisibleEntries(gc, snapshot), VisibleEntries(entries, snapshot); !reflect.DeepEqual(got, want) {
			t.Fatalf("active snapshot %d changed after GC: got %+v want %+v", snapshot, got, want)
		}
	}
	// Releasing the oldest snapshot advances the watermark past doc 1's gap.
	release()
	safe = uint64(reg.SafeGCTs())
	if safe != 10 {
		t.Fatalf("SafeGCTs after release = %d want 10", safe)
	}
	gc = GCEntries(entries, safe)
	want := []IndexEntry{
		{Key: key("a3"), DocID: 1, Version: 3},
		{Key: key("b10"), DocID: 2, Version: 10},
	}
	if !reflect.DeepEqual(gc, want) {
		t.Fatalf("GCEntries at advanced watermark 10 = %+v, want %+v", gc, want)
	}
}

func TestUniqueReservationLifecycleAndOwnership(t *testing.T) {
	var reserver UniqueReserver = NewUniqueReservationManager()
	m := reserver.(*UniqueReservationManager)
	res := UniqueReservation{Collection: "app.users", Key: IndexKey{Bytes: []byte("email:alice")}, DocID: 10, TxnID: 1}
	if err := m.Reserve(res); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if !m.IsReserved(reservationKey(res), 1) || m.IsReserved(reservationKey(res), 2) {
		t.Fatal("reservation ownership wrong after Reserve")
	}
	// Same transaction re-reserving the same key is idempotent.
	if err := m.Reserve(res); err != nil {
		t.Fatalf("same txn re-Reserve: %v", err)
	}
	other := res
	other.DocID = 11
	other.TxnID = 2
	if err := m.Reserve(other); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("Reserve by other txn = %v want KindDuplicateKey", err)
	}
	// Another transaction cannot release or promote the claim.
	if err := m.Release(other); err != nil {
		t.Fatalf("Release by non-owner: %v", err)
	}
	if !m.IsReserved(reservationKey(res), 1) {
		t.Fatal("non-owner Release dropped reservation")
	}
	if err := m.Promote(other); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("Promote by non-owner = %v want KindDuplicateKey", err)
	}
	if !m.IsReserved(reservationKey(res), 1) {
		t.Fatal("non-owner Promote mutated reservation")
	}
	// Owner promotes; promote is idempotent and reservation ends.
	if err := m.Promote(res); err != nil {
		t.Fatalf("owner Promote: %v", err)
	}
	if m.IsReserved(reservationKey(res), 1) {
		t.Fatal("reservation still active after Promote")
	}
	if err := m.Promote(res); err != nil {
		t.Fatalf("repeat Promote: %v", err)
	}
	// Committed key blocks new reservations and foreign promotes.
	third := res
	third.DocID = 12
	third.TxnID = 3
	if err := m.Promote(third); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("foreign Promote of committed key = %v want KindDuplicateKey", err)
	}
	if err := m.Reserve(third); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("Reserve of committed key = %v want KindDuplicateKey", err)
	}
	// Release after promote is a harmless no-op and does not uncommit.
	if err := m.Release(res); err != nil {
		t.Fatalf("Release after Promote: %v", err)
	}
	if err := m.Reserve(third); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("Reserve after post-commit Release = %v want KindDuplicateKey", err)
	}

	// Abort path: owner releases, another transaction can then take the key.
	m2 := NewUniqueReservationManager()
	first := UniqueReservation{Collection: "app.users", Key: IndexKey{Bytes: []byte("email:bob")}, DocID: 20, TxnID: 21}
	second := UniqueReservation{Collection: "app.users", Key: IndexKey{Bytes: []byte("email:bob")}, DocID: 22, TxnID: 23}
	if err := m2.Reserve(first); err != nil {
		t.Fatal(err)
	}
	if err := m2.Release(first); err != nil {
		t.Fatal(err)
	}
	if m2.IsReserved(reservationKey(first), first.TxnID) {
		t.Fatal("reservation still active after Release")
	}
	if err := m2.Reserve(second); err != nil {
		t.Fatalf("Reserve after abort = %v", err)
	}
	if err := m2.Promote(second); err != nil {
		t.Fatalf("Promote after abort = %v", err)
	}
}

func TestUniqueReservationKeysAndCollectionsIsolated(t *testing.T) {
	key := IndexKey{Bytes: []byte("same-key")}
	m := NewUniqueReservationManager()
	a := UniqueReservation{Collection: "app.a", Key: key, DocID: 1, TxnID: 1}
	b := UniqueReservation{Collection: "app.b", Key: key, DocID: 2, TxnID: 2}
	c := UniqueReservation{Collection: "app.a", Key: IndexKey{Bytes: []byte("other-key")}, DocID: 3, TxnID: 3}
	for _, r := range []UniqueReservation{a, b, c} {
		if err := m.Reserve(r); err != nil {
			t.Fatalf("Reserve %+v: %v", r, err)
		}
	}
	if !m.IsReserved(reservationKey(a), a.TxnID) || !m.IsReserved(reservationKey(b), b.TxnID) || !m.IsReserved(reservationKey(c), c.TxnID) {
		t.Fatal("reservations not tracked independently")
	}
	if err := m.Promote(b); err != nil {
		t.Fatal(err)
	}
	// Promoting one collection's key does not commit the same key in another.
	if err := m.Reserve(a); err != nil {
		t.Fatalf("app.a key affected by app.b commit: %v", err)
	}
	if err := m.Reserve(b); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("committed app.b key accepted: %v", err)
	}
}

func TestUniqueReservationPromoteUnreserved(t *testing.T) {
	m := NewUniqueReservationManager()
	res := UniqueReservation{Collection: "app.c", Key: IndexKey{Bytes: []byte("k")}, DocID: 1, TxnID: 7}
	if err := m.Promote(res); err != nil {
		t.Fatalf("Promote without explicit Reserve: %v", err)
	}
	if err := m.Reserve(UniqueReservation{Collection: "app.c", Key: res.Key, DocID: 2, TxnID: 8}); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("Reserve after direct Promote = %v want KindDuplicateKey", err)
	}
	if err := m.Promote(res); err != nil {
		t.Fatalf("idempotent Promote: %v", err)
	}
	if err := m.Promote(UniqueReservation{Collection: "app.c", Key: res.Key, DocID: 2, TxnID: 8}); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("foreign Promote after direct Promote = %v want KindDuplicateKey", err)
	}
}

func TestUniqueReservationConcurrentRaceExactlyOneWinner(t *testing.T) {
	const workers = 32
	const rounds = 12
	for round := 0; round < rounds; round++ {
		m := NewUniqueReservationManager()
		hot := UniqueReservation{Collection: "app.users", Key: IndexKey{Bytes: []byte("hot@example.com")}}
		start := make(chan struct{})
		errs := make(chan error, workers)
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				<-start
				res := hot
				res.DocID = uint64(w + 1)
				res.TxnID = uint64(w + 1)
				errs <- m.Reserve(res)
			}(w)
		}
		close(start)
		wg.Wait()
		close(errs)
		successes := 0
		for err := range errs {
			switch {
			case err == nil:
				successes++
			case core.IsKind(err, core.KindDuplicateKey):
			default:
				t.Fatalf("round %d unexpected Reserve error: %v", round, err)
			}
		}
		if successes != 1 {
			t.Fatalf("round %d concurrent Reserve successes = %d want 1", round, successes)
		}
		var winner uint64
		for txnID := uint64(1); txnID <= workers; txnID++ {
			if m.IsReserved(reservationKey(hot), txnID) {
				if winner != 0 {
					t.Fatalf("round %d multiple reservation owners", round)
				}
				winner = txnID
			}
		}
		if winner == 0 {
			t.Fatalf("round %d no reservation owner found", round)
		}
		win := hot
		win.DocID = winner
		win.TxnID = winner
		if err := m.Promote(win); err != nil {
			t.Fatalf("round %d winner Promote: %v", round, err)
		}
		later := UniqueReservation{Collection: "app.users", Key: hot.Key, DocID: 999, TxnID: 999}
		if err := m.Reserve(later); !core.IsKind(err, core.KindDuplicateKey) {
			t.Fatalf("round %d Reserve after winner commit = %v want KindDuplicateKey", round, err)
		}
	}
}

func TestUniqueReservationConcurrentDistinctKeys(t *testing.T) {
	const n = 64
	m := NewUniqueReservationManager()
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			res := UniqueReservation{
				Collection: "app.users",
				Key:        IndexKey{Bytes: []byte{byte(i)}},
				DocID:      uint64(i + 1),
				TxnID:      uint64(i + 1),
			}
			if err := m.Reserve(res); err != nil {
				t.Errorf("distinct Reserve %d: %v", i, err)
				return
			}
			if !m.IsReserved(reservationKey(res), res.TxnID) {
				t.Errorf("distinct reservation %d not owned", i)
			}
			if err := m.Promote(res); err != nil {
				t.Errorf("distinct Promote %d: %v", i, err)
			}
			if m.IsReserved(reservationKey(res), res.TxnID) {
				t.Errorf("distinct reservation %d still reserved after Promote", i)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	for i := 0; i < n; i++ {
		res := UniqueReservation{
			Collection: "app.users",
			Key:        IndexKey{Bytes: []byte{byte(i)}},
			DocID:      uint64(1000 + i),
			TxnID:      uint64(1000 + i),
		}
		if err := m.Reserve(res); !core.IsKind(err, core.KindDuplicateKey) {
			t.Fatalf("committed distinct key %d re-reserved: %v", i, err)
		}
	}
}

func TestManagerSnapshotReadAfterInPlaceUpdate(t *testing.T) {
	mgr, err := OpenManager("app.docs", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	spec := SimpleIndexSpec("email", "email")
	spec.Unique = true
	if err := mgr.CreateIndex(spec); err != nil {
		t.Fatal(err)
	}
	apply := func(change doc.DocumentChange) {
		t.Helper()
		if err := mgr.ApplyChange(change, func() error { return nil }); err != nil {
			t.Fatalf("ApplyChange v%d: %v", change.Version, err)
		}
	}
	oldDoc := core.Document{{Key: "email", Value: strVal("old@example.com")}}
	newDoc := core.Document{{Key: "email", Value: strVal("new@example.com")}}
	otherDoc := core.Document{{Key: "email", Value: strVal("other@example.com")}}
	apply(doc.DocumentChange{Collection: "app.docs", DocID: 1, Version: 1, After: oldDoc})
	apply(doc.DocumentChange{Collection: "app.docs", DocID: 2, Version: 3, After: otherDoc})
	apply(doc.DocumentChange{Collection: "app.docs", DocID: 1, Version: 5, Before: oldDoc, After: newDoc})

	idx, ok := mgr.GetIndex("email")
	if !ok {
		t.Fatal("missing email index")
	}
	mi := idx.(*managedIndex)
	eqKey := func(v string) IndexKey {
		t.Helper()
		key, err := EncodeKey([]core.Value{strVal(v)})
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	scanAt := func(v string, snapshot uint64) []DocRef {
		t.Helper()
		key := eqKey(v)
		var refs []DocRef
		if err := mi.ScanRangeAt(&key, &key, false, snapshot, func(_ IndexKey, r DocRef) error {
			refs = append(refs, r)
			return nil
		}); err != nil {
			t.Fatalf("scan %q at snapshot %d: %v", v, snapshot, err)
		}
		return refs
	}

	// Snapshot 4 must still see the old indexed value for doc 1.
	if refs := scanAt("old@example.com", 4); !reflect.DeepEqual(refs, []DocRef{{DocID: 1, Version: 1}}) {
		t.Fatalf("snapshot 4 old refs = %+v, want doc1 v1", refs)
	}
	if refs := scanAt("new@example.com", 4); len(refs) != 0 {
		t.Fatalf("snapshot 4 new refs = %+v, want none", refs)
	}
	// Snapshot 5 sees the update; the superseded old entry is gone for it.
	if refs := scanAt("old@example.com", 5); len(refs) != 0 {
		t.Fatalf("snapshot 5 old refs = %+v, want none", refs)
	}
	if refs := scanAt("new@example.com", 5); !reflect.DeepEqual(refs, []DocRef{{DocID: 1, Version: 5}}) {
		t.Fatalf("snapshot 5 new refs = %+v, want doc1 v5", refs)
	}
	// Current lookups only see the live value.
	if refs, err := idx.LookupEq(eqKey("old@example.com")); err != nil || len(refs) != 0 {
		t.Fatalf("current old lookup = %+v err=%v", refs, err)
	}
	if refs, err := idx.LookupEq(eqKey("new@example.com")); err != nil || !reflect.DeepEqual(refs, []DocRef{{DocID: 1, Version: 5}}) {
		t.Fatalf("current new lookup = %+v err=%v", refs, err)
	}
	// Other docs respect their own commit versions.
	if refs := scanAt("other@example.com", 2); len(refs) != 0 {
		t.Fatalf("snapshot 2 other refs = %+v, want none", refs)
	}
	if refs := scanAt("other@example.com", 3); !reflect.DeepEqual(refs, []DocRef{{DocID: 2, Version: 3}}) {
		t.Fatalf("snapshot 3 other refs = %+v, want doc2 v3", refs)
	}

	// Deleting doc 1 at v7 hides it from snapshot 7 but not snapshot 6.
	apply(doc.DocumentChange{Collection: "app.docs", DocID: 1, Version: 7, Before: newDoc})
	if refs := scanAt("new@example.com", 6); !reflect.DeepEqual(refs, []DocRef{{DocID: 1, Version: 5}}) {
		t.Fatalf("snapshot 6 deleted-doc refs = %+v, want doc1 v5", refs)
	}
	if refs := scanAt("new@example.com", 7); len(refs) != 0 {
		t.Fatalf("snapshot 7 deleted-doc refs = %+v, want none", refs)
	}
	if refs, err := idx.LookupEq(eqKey("new@example.com")); err != nil || len(refs) != 0 {
		t.Fatalf("current deleted-doc lookup = %+v err=%v", refs, err)
	}
	if refs := scanAt("other@example.com", 7); !reflect.DeepEqual(refs, []DocRef{{DocID: 2, Version: 3}}) {
		t.Fatalf("other doc affected by delete: %+v", refs)
	}
}

func TestManagerCompactRespectsActiveSnapshot(t *testing.T) {
	mgr, err := OpenManager("app.docs", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.CreateIndex(SimpleIndexSpec("email", "email")); err != nil {
		t.Fatal(err)
	}
	apply := func(change doc.DocumentChange) {
		t.Helper()
		if err := mgr.ApplyChange(change, func() error { return nil }); err != nil {
			t.Fatalf("ApplyChange v%d: %v", change.Version, err)
		}
	}
	oldDoc := core.Document{{Key: "email", Value: strVal("old@example.com")}}
	newDoc := core.Document{{Key: "email", Value: strVal("new@example.com")}}
	otherDoc := core.Document{{Key: "email", Value: strVal("other@example.com")}}
	apply(doc.DocumentChange{Collection: "app.docs", DocID: 1, Version: 1, After: oldDoc})
	apply(doc.DocumentChange{Collection: "app.docs", DocID: 2, Version: 3, After: otherDoc})
	apply(doc.DocumentChange{Collection: "app.docs", DocID: 1, Version: 5, Before: oldDoc, After: newDoc})

	idx, _ := mgr.GetIndex("email")
	mi := idx.(*managedIndex)
	eqKey := func(v string) IndexKey {
		t.Helper()
		key, err := EncodeKey([]core.Value{strVal(v)})
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	scanAt := func(v string, snapshot uint64) ([]DocRef, error) {
		key := eqKey(v)
		var refs []DocRef
		err := mi.ScanRangeAt(&key, &key, false, snapshot, func(_ IndexKey, r DocRef) error {
			refs = append(refs, r)
			return nil
		})
		return refs, err
	}

	// Oldest active snapshot is 2: v1 is visible at 2 and must survive GC.
	mgr.Compact(2)
	if refs, err := scanAt("old@example.com", 2); err != nil || !reflect.DeepEqual(refs, []DocRef{{DocID: 1, Version: 1}}) {
		t.Fatalf("snapshot 2 after Compact(2) = %+v err=%v", refs, err)
	}
	if refs, err := scanAt("new@example.com", 3); err != nil || len(refs) != 0 {
		t.Fatalf("snapshot 3 after Compact(2) = %+v err=%v", refs, err)
	}
	if refs, err := scanAt("new@example.com", 5); err != nil || !reflect.DeepEqual(refs, []DocRef{{DocID: 1, Version: 5}}) {
		t.Fatalf("snapshot 5 after Compact(2) = %+v err=%v", refs, err)
	}

	// Once the watermark advances to 5 the superseded v1 entry is dropped.
	mgr.Compact(5)
	if refs, err := scanAt("new@example.com", 5); err != nil || !reflect.DeepEqual(refs, []DocRef{{DocID: 1, Version: 5}}) {
		t.Fatalf("snapshot 5 after Compact(5) = %+v err=%v", refs, err)
	}
	if refs, err := scanAt("other@example.com", 5); err != nil || !reflect.DeepEqual(refs, []DocRef{{DocID: 2, Version: 3}}) {
		t.Fatalf("other snapshot 5 after Compact(5) = %+v err=%v", refs, err)
	}
	if _, err := scanAt("old@example.com", 4); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("snapshot below compact floor error = %v, want KindUnsupported", err)
	}
	if refs, err := idx.LookupEq(eqKey("old@example.com")); err != nil || len(refs) != 0 {
		t.Fatalf("old lookup after Compact(5) = %+v err=%v", refs, err)
	}
}
