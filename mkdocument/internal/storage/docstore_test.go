package storage

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestDocStoreSnapshotReadsAcrossUpdatesAndDeletes(t *testing.T) {
	engine := openMemDiskEngine(t, nil, DiskEngineOptions{})
	defer engine.Close()
	if err := engine.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}

	id1, err := engine.PutDoc("docs", nil, []byte("A"), 10)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := engine.PutDoc("docs", nil, []byte("B"), 20)
	if err != nil {
		t.Fatal(err)
	}
	if id1 != 1 || id2 != 2 {
		t.Fatalf("ids = %d,%d", id1, id2)
	}

	// In-place update at version 30; locator must not move.
	locBefore, ok, err := engine.DocLocator("docs", id1)
	if err != nil || !ok {
		t.Fatalf("locator before update: %v %v", ok, err)
	}
	if _, err := engine.PutDoc("docs", &id1, []byte("A2"), 30); err != nil {
		t.Fatal(err)
	}
	locAfter, ok, err := engine.DocLocator("docs", id1)
	if err != nil || !ok {
		t.Fatalf("locator after update: %v %v", ok, err)
	}
	if locBefore != locAfter {
		t.Fatalf("in-place update moved locator: %+v -> %+v", locBefore, locAfter)
	}

	check := func(id core.DocID, snap SnapshotTS, wantOK, wantDeleted bool, wantVersion uint64, wantBytes string) {
		t.Helper()
		rec, ok, err := engine.GetDoc("docs", id, snap)
		if err != nil {
			t.Fatalf("GetDoc(%d,%d): %v", id, snap, err)
		}
		if ok != wantOK || rec.Deleted != wantDeleted || (wantOK && rec.Version != wantVersion) || string(rec.Bytes) != wantBytes {
			t.Fatalf("GetDoc(%d,%d) = %+v ok=%v, want ok=%v deleted=%v v=%d bytes=%q", id, snap, rec, ok, wantOK, wantDeleted, wantVersion, wantBytes)
		}
	}
	check(id1, 5, false, false, 0, "")
	check(id1, 10, true, false, 10, "A")
	check(id1, 15, true, false, 10, "A")
	check(id1, 29, true, false, 10, "A")
	check(id1, 30, true, false, 30, "A2")
	check(id1, 100, true, false, 30, "A2")
	check(id2, 19, false, false, 0, "")
	check(id2, 20, true, false, 20, "B")
	check(id2, 100, true, false, 20, "B")

	// Delete at version 40.
	deleted, err := engine.DeleteDoc("docs", id1, 40)
	if err != nil || !deleted {
		t.Fatalf("DeleteDoc: %v %v", deleted, err)
	}
	if deleted, err := engine.DeleteDoc("docs", id1, 41); err != nil || deleted {
		t.Fatalf("second DeleteDoc: %v %v", deleted, err)
	}
	check(id1, 35, true, false, 30, "A2")
	check(id1, 39, true, false, 30, "A2")
	check(id1, 40, true, true, 40, "")
	check(id1, 100, true, true, 40, "")

	scan := func(snap SnapshotTS) []string {
		t.Helper()
		var out []string
		if err := engine.ScanDocs("docs", snap, func(rec DocRecord) error {
			if rec.Deleted {
				t.Errorf("ScanDocs returned deleted record %+v", rec)
			}
			out = append(out, fmt.Sprintf("%d:%d:%s", rec.DocID, rec.Version, rec.Bytes))
			return nil
		}); err != nil {
			t.Fatalf("ScanDocs(%d): %v", snap, err)
		}
		return out
	}
	if got := scan(5); len(got) != 0 {
		t.Fatalf("scan 5 = %v", got)
	}
	if got := scan(10); len(got) != 1 || got[0] != "1:10:A" {
		t.Fatalf("scan 10 = %v", got)
	}
	if got := scan(20); len(got) != 2 || got[0] != "1:10:A" || got[1] != "2:20:B" {
		t.Fatalf("scan 20 = %v", got)
	}
	if got := scan(35); len(got) != 2 || got[0] != "1:30:A2" || got[1] != "2:20:B" {
		t.Fatalf("scan 35 = %v", got)
	}
	if got := scan(40); len(got) != 1 || got[0] != "2:20:B" {
		t.Fatalf("scan 40 = %v", got)
	}

	// Re-insert the same DocID after delete at version 50.
	if _, err := engine.PutDoc("docs", &id1, []byte("C"), 50); err != nil {
		t.Fatal(err)
	}
	check(id1, 45, true, true, 40, "")
	check(id1, 50, true, false, 50, "C")
	check(id1, 10, true, false, 10, "A")
	check(id1, 35, true, false, 30, "A2")
	if got := scan(45); len(got) != 1 || got[0] != "2:20:B" {
		t.Fatalf("scan 45 = %v", got)
	}
	if got := scan(50); len(got) != 2 || got[0] != "1:50:C" || got[1] != "2:20:B" {
		t.Fatalf("scan 50 = %v", got)
	}

	// Stale version on replace/delete is rejected.
	if _, err := engine.PutDoc("docs", &id1, []byte("old"), 49); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("stale PutDoc err = %v", err)
	}
	if _, err := engine.DeleteDoc("docs", id1, 49); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("stale DeleteDoc err = %v", err)
	}
	// Idempotent replay of the exact current version is a no-op.
	if got, err := engine.PutDoc("docs", &id1, []byte("C"), 50); err != nil || got != id1 {
		t.Fatalf("idempotent PutDoc: %d %v", got, err)
	}
	if loc, ok, err := engine.DocLocator("docs", id1); err != nil || !ok || loc != locAfter {
		// Note: delete+reinsert reuses the same slot class, so slot is stable.
		t.Fatalf("locator after reinsert: %+v ok=%v err=%v", loc, ok, err)
	}

	// Invalid DocIDs.
	if rec, ok, err := engine.GetDoc("docs", 0, 10); err != nil || ok {
		t.Fatalf("GetDoc(0): %+v %v %v", rec, ok, err)
	}
	if _, err := engine.DeleteDoc("docs", 0, 60); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("DeleteDoc(0) err = %v", err)
	}
}

func TestDocStoreRelocationGrowthPreservesDocIDAndSnapshots(t *testing.T) {
	engine := openMemDiskEngine(t, nil, DiskEngineOptions{})
	defer engine.Close()
	opts := DefaultCollectionOptions("big")
	opts.HotMaxBytes = 32768
	opts.DocMaxBytes = 1 << 20
	if err := engine.CreateCollection(opts); err != nil {
		t.Fatal(err)
	}

	small := []byte("tiny-doc")
	id, err := engine.PutDoc("big", nil, small, 1)
	if err != nil {
		t.Fatal(err)
	}
	loc1, ok, err := engine.DocLocator("big", id)
	if err != nil || !ok || loc1.ClassBytes != 64 {
		t.Fatalf("initial locator: %+v ok=%v err=%v", loc1, ok, err)
	}
	if err := engine.Flush(); err != nil {
		t.Fatal(err)
	}

	mid := []byte(strings.Repeat("m", 5000))
	if _, err := engine.PutDoc("big", &id, mid, 2); err != nil {
		t.Fatal(err)
	}
	loc2, ok, err := engine.DocLocator("big", id)
	if err != nil || !ok || loc2.ClassBytes != 16384 || loc2.Slot == loc1.Slot && loc2.ClassBytes == loc1.ClassBytes {
		t.Fatalf("relocated locator: %+v (was %+v) ok=%v err=%v", loc2, loc1, ok, err)
	}
	if loc2 == loc1 {
		t.Fatalf("locator did not change on relocation: %+v", loc2)
	}
	rec, ok, err := engine.GetDoc("big", id, 1)
	if err != nil || !ok || string(rec.Bytes) != string(small) || rec.Version != 1 {
		t.Fatalf("snapshot 1 after relocation: %+v ok=%v err=%v", rec, ok, err)
	}
	rec, ok, err = engine.GetDoc("big", id, 2)
	if err != nil || !ok || string(rec.Bytes) != string(mid) || rec.Version != 2 {
		t.Fatalf("snapshot 2 after relocation: version=%d len=%d ok=%v err=%v", rec.Version, len(rec.Bytes), ok, err)
	}
	var scanned []DocRecord
	if err := engine.ScanDocs("big", 1, func(r DocRecord) error { scanned = append(scanned, r); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(scanned) != 1 || scanned[0].DocID != id || string(scanned[0].Bytes) != string(small) {
		t.Fatalf("scan snapshot 1: %+v", scanned)
	}

	// Same-class in-place update keeps the relocated locator.
	mid2 := []byte(strings.Repeat("n", 6000))
	if _, err := engine.PutDoc("big", &id, mid2, 3); err != nil {
		t.Fatal(err)
	}
	loc3, _, _ := engine.DocLocator("big", id)
	if loc3 != loc2 {
		t.Fatalf("in-place update moved locator: %+v -> %+v", loc2, loc3)
	}
	rec, ok, err = engine.GetDoc("big", id, 2)
	if err != nil || !ok || string(rec.Bytes) != string(mid) {
		t.Fatalf("snapshot 2 after update: ok=%v len=%d err=%v", ok, len(rec.Bytes), err)
	}
	rec, ok, err = engine.GetDoc("big", id, 3)
	if err != nil || !ok || string(rec.Bytes) != string(mid2) || rec.Version != 3 {
		t.Fatalf("snapshot 3: %+v ok=%v err=%v", rec, ok, err)
	}

	// Growth into the largest class relocates again with the same DocID.
	huge := []byte(strings.Repeat("h", 20000))
	if _, err := engine.PutDoc("big", &id, huge, 4); err != nil {
		t.Fatal(err)
	}
	loc4, ok, err := engine.DocLocator("big", id)
	if err != nil || !ok || loc4.ClassBytes != 32768 || loc4 == loc3 {
		t.Fatalf("huge locator: %+v ok=%v err=%v", loc4, ok, err)
	}
	rec, ok, err = engine.GetDoc("big", id, 3)
	if err != nil || !ok || string(rec.Bytes) != string(mid2) {
		t.Fatalf("snapshot 3 after second relocation: ok=%v len=%d err=%v", ok, len(rec.Bytes), err)
	}
	rec, ok, err = engine.GetDoc("big", id, 4)
	if err != nil || !ok || string(rec.Bytes) != string(huge) || rec.Version != 4 {
		t.Fatalf("snapshot 4: ok=%v len=%d err=%v", ok, len(rec.Bytes), err)
	}
	if id != 1 {
		t.Fatalf("DocID changed across relocations: %d", id)
	}
	if stats := engine.Stats(); stats.Docs != 1 {
		t.Fatalf("stats docs after relocation = %d", stats.Docs)
	}

	// Deleting the relocated doc preserves older snapshots from history.
	deleted, err := engine.DeleteDoc("big", id, 5)
	if err != nil || !deleted {
		t.Fatalf("delete relocated doc: %v %v", deleted, err)
	}
	rec, ok, err = engine.GetDoc("big", id, 4)
	if err != nil || !ok || string(rec.Bytes) != string(huge) {
		t.Fatalf("snapshot 4 after delete: ok=%v len=%d err=%v", ok, len(rec.Bytes), err)
	}
	rec, ok, err = engine.GetDoc("big", id, 5)
	if err != nil || !ok || !rec.Deleted {
		t.Fatalf("snapshot 5 tombstone: %+v ok=%v err=%v", rec, ok, err)
	}
}

func TestDocStoreReopenPersistence(t *testing.T) {
	vfs := NewMemVFS()
	engine := openMemDiskEngine(t, vfs, DiskEngineOptions{})
	if err := engine.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}
	id1, err := engine.PutDoc("docs", nil, []byte("v1"), 1)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := engine.PutDoc("docs", nil, []byte("keep"), 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDoc("docs", &id1, []byte("v2-updated"), 3); err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}

	engine2 := openMemDiskEngine(t, vfs, DiskEngineOptions{})
	defer engine2.Close()
	rec, ok, err := engine2.GetDoc("docs", id1, 1)
	if err != nil || !ok || string(rec.Bytes) != "v1" {
		t.Fatalf("reopen snapshot 1: %+v ok=%v err=%v", rec, ok, err)
	}
	rec, ok, err = engine2.GetDoc("docs", id1, 3)
	if err != nil || !ok || string(rec.Bytes) != "v2-updated" {
		t.Fatalf("reopen latest: %+v ok=%v err=%v", rec, ok, err)
	}
	rec, ok, err = engine2.GetDoc("docs", id2, 2)
	if err != nil || !ok || string(rec.Bytes) != "keep" {
		t.Fatalf("reopen id2: %+v ok=%v err=%v", rec, ok, err)
	}
	var got []core.DocID
	if err := engine2.ScanDocs("docs", 100, func(r DocRecord) error {
		got = append(got, r.DocID)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != id1 || got[1] != id2 {
		t.Fatalf("reopen scan ids = %v", got)
	}
}

func TestDocStoreMoveDocAndValidation(t *testing.T) {
	engine := openMemDiskEngine(t, nil, DiskEngineOptions{})
	defer engine.Close()
	opts := DefaultCollectionOptions("db.coll")
	opts.AllowWarmTier = false
	if err := engine.CreateCollection(opts); err != nil {
		t.Fatal(err)
	}
	// Namespaced collection names work and map to db/coll directory.
	dir, err := engine.CollectionDir("db.coll")
	if err != nil || dir != "/data/db/coll" {
		t.Fatalf("CollectionDir(db.coll) = %q err=%v", dir, err)
	}
	oversize := []byte(strings.Repeat("x", opts.HotMaxBytes+1))
	if _, err := engine.PutDoc("db.coll", nil, oversize, 1); !core.IsKind(err, core.KindValidation) ||
		!strings.Contains(err.Error(), "exceeds hot tier") {
		t.Fatalf("oversized PutDoc err = %v", err)
	}
	if _, err := engine.PutDoc("db.coll", nil, make([]byte, core.MaxDocumentBytes+1), 1); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("doc max PutDoc err = %v", err)
	}
	zero := core.DocID(0)
	if _, err := engine.PutDoc("db.coll", &zero, []byte("x"), 1); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("PutDoc id 0 err = %v", err)
	}

	id, err := engine.PutDoc("db.coll", nil, []byte("doc"), 1)
	if err != nil {
		t.Fatal(err)
	}
	loc, ok, err := engine.DocLocator("db.coll", id)
	if err != nil || !ok {
		t.Fatalf("DocLocator: %+v %v %v", loc, ok, err)
	}
	// MoveDoc rejects invalid locators, missing docs, and id 0.
	if err := engine.MoveDoc("db.coll", id, Locator{Tier: TierHot, ClassBytes: 123, Slot: 0}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid class MoveDoc err = %v", err)
	}
	if err := engine.MoveDoc("db.coll", id, Locator{Tier: Tier(9), Slot: 0}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid tier MoveDoc err = %v", err)
	}
	if err := engine.MoveDoc("db.coll", 999, loc); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("missing MoveDoc err = %v", err)
	}
	if err := engine.MoveDoc("db.coll", 0, loc); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("id 0 MoveDoc err = %v", err)
	}
	if err := engine.MoveDoc("missing", id, loc); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("missing coll MoveDoc err = %v", err)
	}
	// MoveDoc updates the locator table entry (used by compaction/tiering).
	moved := Locator{Tier: TierHot, ClassBytes: loc.ClassBytes, Slot: loc.Slot + 7}
	if err := engine.MoveDoc("db.coll", id, moved); err != nil {
		t.Fatal(err)
	}
	got, ok, err := engine.DocLocator("db.coll", id)
	if err != nil || !ok || got != moved {
		t.Fatalf("locator after MoveDoc: %+v ok=%v err=%v", got, ok, err)
	}
	if _, _, err := engine.DocLocator("db.coll", 0); err != nil {
		t.Fatalf("DocLocator(0) err = %v", err)
	}
	if _, ok, err := engine.DocLocator("db.coll", 12345); err != nil || ok {
		t.Fatalf("DocLocator(unknown): ok=%v err=%v", ok, err)
	}
}

func TestDocStoreConcurrentReadWriteRace(t *testing.T) {
	engine := openMemDiskEngine(t, nil, DiskEngineOptions{})
	defer engine.Close()
	if err := engine.CreateCollection(DefaultCollectionOptions("c")); err != nil {
		t.Fatal(err)
	}
	id, err := engine.PutDoc("c", nil, []byte("v1"), 1)
	if err != nil {
		t.Fatal(err)
	}
	const finalVersion = 60
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for v := uint64(2); v <= finalVersion; v++ {
			data := []byte(fmt.Sprintf("v%d", v))
			if _, err := engine.PutDoc("c", &id, data, v); err != nil {
				t.Errorf("writer PutDoc v%d: %v", v, err)
				return
			}
		}
	}()
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				snap := uint64((i+seed)%finalVersion + 1)
				rec, ok, err := engine.GetDoc("c", id, SnapshotTS(snap))
				if err != nil {
					t.Errorf("GetDoc snap %d: %v", snap, err)
					return
				}
				if ok {
					if rec.Version > snap {
						t.Errorf("snapshot %d returned version %d", snap, rec.Version)
						return
					}
					want := fmt.Sprintf("v%d", rec.Version)
					if string(rec.Bytes) != want {
						t.Errorf("version %d bytes %q want %q", rec.Version, rec.Bytes, want)
						return
					}
				}
				if err := engine.ScanDocs("c", SnapshotTS(snap), func(r DocRecord) error {
					if r.Version > snap || string(r.Bytes) != fmt.Sprintf("v%d", r.Version) {
						t.Errorf("scan snap %d bad record %+v", snap, r)
					}
					return nil
				}); err != nil {
					t.Errorf("ScanDocs: %v", err)
					return
				}
				_, _, _ = engine.DocLocator("c", id)
			}
		}(r)
	}
	wg.Wait()
	rec, ok, err := engine.GetDoc("c", id, finalVersion)
	if err != nil || !ok || rec.Version != finalVersion || string(rec.Bytes) != fmt.Sprintf("v%d", finalVersion) {
		t.Fatalf("final read: %+v ok=%v err=%v", rec, ok, err)
	}
	// Every historical version is still readable from history.
	for v := uint64(1); v <= finalVersion; v++ {
		rec, ok, err := engine.GetDoc("c", id, SnapshotTS(v))
		if err != nil || !ok || rec.Version != v || string(rec.Bytes) != fmt.Sprintf("v%d", v) {
			t.Fatalf("historical snapshot %d: %+v ok=%v err=%v", v, rec, ok, err)
		}
	}
}
