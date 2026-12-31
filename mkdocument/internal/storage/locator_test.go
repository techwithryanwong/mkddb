package storage

import (
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestLocatorTableModelRandomOpsAndReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "locators.dat")
	tbl, err := OpenLocatorTable(path)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(7))
	model := make(map[core.DocID]Locator)
	var maxID core.DocID
	for i := 0; i < 10000; i++ {
		switch rng.Intn(10) {
		case 0:
			if id, err := tbl.NextDocID(); err != nil {
				t.Fatal(err)
			} else if id <= maxID {
				t.Fatalf("NextDocID %d not monotonic (max %d)", id, maxID)
			} else {
				maxID = id
			}
		case 1, 2, 3, 4:
			var id core.DocID
			if len(model) > 0 && rng.Intn(2) == 0 {
				for k := range model {
					id = k
					break
				}
			} else {
				id = core.DocID(rng.Intn(int(maxID)+5) + 1)
			}
			loc := Locator{
				Tier:       Tier(rng.Intn(3)),
				ClassBytes: []int{0, 256, 1024, 4096}[rng.Intn(4)],
				Slot:       uint64(rng.Intn(1_000_000)),
			}
			if err := tbl.Put(id, loc); err != nil {
				t.Fatalf("Put(%d): %v", id, err)
			}
			model[id] = loc
			if id > maxID {
				maxID = id
			}
		case 5, 6:
			if len(model) > 0 {
				var id core.DocID
				for k := range model {
					id = k
					break
				}
				if rng.Intn(2) == 0 {
					// random existing key
					idx := rng.Intn(len(model))
					for k := range model {
						if idx == 0 {
							id = k
							break
						}
						idx--
					}
				}
				if err := tbl.Remove(id); err != nil {
					t.Fatalf("Remove(%d): %v", id, err)
				}
				delete(model, id)
			}
		default:
			id := core.DocID(rng.Intn(int(maxID)+3) + 1)
			loc, ok, err := tbl.Lookup(id)
			if err != nil {
				t.Fatalf("Lookup(%d): %v", id, err)
			}
			wantLoc, wantOK := model[id]
			if ok != wantOK || (ok && loc != wantLoc) {
				t.Fatalf("Lookup(%d)=%+v,%v want %+v,%v", id, loc, ok, wantLoc, wantOK)
			}
		}
	}
	if tbl.Count() != uint64(len(model)) {
		t.Fatalf("Count=%d want %d", tbl.Count(), len(model))
	}
	if err := tbl.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen persists all state and allocator remains monotonic.
	tbl2, err := OpenLocatorTable(path)
	if err != nil {
		t.Fatal(err)
	}
	defer tbl2.Close()
	if tbl2.Count() != uint64(len(model)) {
		t.Fatalf("reopen Count=%d want %d", tbl2.Count(), len(model))
	}
	for id, want := range model {
		got, ok, err := tbl2.Lookup(id)
		if err != nil || !ok || got != want {
			t.Fatalf("reopen Lookup(%d)=%+v,%v,%v want %+v", id, got, ok, err, want)
		}
	}
	next, err := tbl2.NextDocID()
	if err != nil {
		t.Fatal(err)
	}
	if next <= maxID {
		t.Fatalf("next DocID %d reused <= maxID %d after reopen", next, maxID)
	}
	// Removed doc IDs remain absent.
	if err := tbl2.Remove(next); err != nil {
		t.Fatal(err)
	}
	if n2, _ := tbl2.NextDocID(); n2 <= next {
		t.Fatalf("NextDocID reused removed ID: %d <= %d", n2, next)
	}
}

func TestLocatorTableTornTailTruncationAndCorruption(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "locators.dat")
	tbl, err := OpenLocatorTable(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 5; i++ {
		if err := tbl.Put(core.DocID(i), Locator{Tier: TierHot, ClassBytes: 1024, Slot: uint64(i * 10)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	// Append 10 bytes of a torn trailing record.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	tbl2, err := OpenLocatorTable(path)
	if err != nil {
		t.Fatalf("open with torn tail: %v", err)
	}
	if tbl2.Count() != 5 {
		t.Fatalf("count after torn tail = %d want 5", tbl2.Count())
	}
	for i := 1; i <= 5; i++ {
		if _, ok, err := tbl2.Lookup(core.DocID(i)); err != nil || !ok {
			t.Fatalf("record %d lost after torn tail truncation: ok=%v err=%v", i, ok, err)
		}
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(LocatorHeaderSize + 5*LocatorRecordSize); fi.Size() != want {
		t.Fatalf("file size after truncation = %d want %d", fi.Size(), want)
	}
	if err := tbl2.Close(); err != nil {
		t.Fatal(err)
	}

	// Corrupt a record CRC byte -> KindCorrupt on open.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[LocatorHeaderSize+LocatorRecordSize+20] ^= 0xff
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenLocatorTable(path); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("corrupt record err=%v want KindCorrupt", err)
	}

	// Corrupt header magic -> KindCorrupt.
	raw[0] = 'X'
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenLocatorTable(path); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("corrupt header err=%v want KindCorrupt", err)
	}
}

func TestLocatorTableSparseIDsAndTierFields(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "locators.dat")
	tbl, err := NewLocatorTable(path)
	if err != nil {
		t.Fatal(err)
	}
	// Sparse DocIDs leave valid empty records.
	locs := map[core.DocID]Locator{
		5:   {Tier: TierWarm, ClassBytes: 0, Slot: 77},
		100: {Tier: TierCold, ClassBytes: 0, Slot: 999999},
		1:   {Tier: TierHot, ClassBytes: 512, Slot: 3},
	}
	for id, loc := range locs {
		if err := tbl.Put(id, loc); err != nil {
			t.Fatal(err)
		}
	}
	if tbl.Count() != 3 {
		t.Fatalf("Count=%d want 3", tbl.Count())
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	tbl2, err := OpenLocatorTable(path)
	if err != nil {
		t.Fatal(err)
	}
	defer tbl2.Close()
	if tbl2.Count() != 3 {
		t.Fatalf("reopen sparse Count=%d want 3", tbl2.Count())
	}
	for id, want := range locs {
		got, ok, err := tbl2.Lookup(id)
		if err != nil || !ok || got != want {
			t.Fatalf("Lookup(%d)=%+v,%v,%v want %+v", id, got, ok, err, want)
		}
	}
	if _, ok, _ := tbl2.Lookup(50); ok {
		t.Fatal("gap DocID 50 unexpectedly present")
	}
	if err := tbl2.Put(0, Locator{}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("Put(0) err=%v", err)
	}
}
