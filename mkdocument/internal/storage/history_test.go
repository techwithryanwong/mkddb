package storage

import (
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestHistoryLogModelRandomVersionsAndReopen(t *testing.T) {
	dir := t.TempDir()
	h, err := OpenHistoryLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(11))
	// model[docID] -> version -> record (version 0 reserved as "no record").
	model := make(map[core.DocID]map[uint64]HistoryRecord)
	for i := 0; i < 300; i++ {
		docID := core.DocID(rng.Intn(25) + 1)
		version := uint64(rng.Intn(100) + 1)
		size := rng.Intn(64)
		payload := make([]byte, size)
		rng.Read(payload)
		rec := HistoryRecord{
			DocID:    docID,
			Version:  version,
			Deleted:  rng.Intn(5) == 0,
			Delta:    rng.Intn(7) == 0,
			PreImage: payload,
		}
		if _, err := h.Append(rec); err != nil {
			t.Fatal(err)
		}
		if model[docID] == nil {
			model[docID] = make(map[uint64]HistoryRecord)
		}
		model[docID][version] = rec
	}
	check := func(log *HistoryLog) {
		t.Helper()
		for docID := core.DocID(1); docID <= 30; docID++ {
			for at := uint64(0); at <= 105; at += 3 {
				got, err := log.ReadVersion(docID, at)
				if err != nil {
					t.Fatalf("ReadVersion(%d,%d): %v", docID, at, err)
				}
				// Find newest model version <= at.
				var want *HistoryRecord
				for v, rec := range model[docID] {
					if v <= at && (want == nil || v > want.Version) {
						cp := rec
						want = &cp
					}
				}
				if want == nil {
					if got != nil {
						t.Fatalf("ReadVersion(%d,%d) got %+v want nil", docID, at, got)
					}
					continue
				}
				if got == nil || got.DocID != want.DocID || got.Version != want.Version || got.Deleted != want.Deleted || got.Delta != want.Delta || string(got.PreImage) != string(want.PreImage) {
					t.Fatalf("ReadVersion(%d,%d)=%+v want %+v", docID, at, got, want)
				}
			}
		}
	}
	check(h)
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	h2, err := OpenHistoryLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer h2.Close()
	check(h2)
	if h2.HistoryStartVersion() == 0 {
		t.Fatal("start version should be non-zero")
	}
}

func TestHistoryLogTornTailAndCRC(t *testing.T) {
	dir := t.TempDir()
	h, err := OpenHistoryLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	for v := uint64(1); v <= 3; v++ {
		if _, err := h.Append(HistoryRecord{DocID: 1, Version: v, PreImage: []byte{byte(v), 1, 2, 3}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	segPath := filepath.Join(dir, historySegmentName(1))
	raw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}
	// Truncate in the middle of the last record (torn tail).
	torn := raw[:len(raw)-3]
	if err := os.WriteFile(segPath, torn, 0o644); err != nil {
		t.Fatal(err)
	}
	h2, err := OpenHistoryLog(dir)
	if err != nil {
		t.Fatalf("open with torn tail: %v", err)
	}
	// The torn version-3 record is gone; newest <= 3 is now version 2.
	if rec, err := h2.ReadVersion(1, 3); err != nil || rec == nil || rec.Version != 2 {
		t.Fatalf("torn record should be gone, newest<=3 should be v2: rec=%+v err=%v", rec, err)
	}
	if rec, err := h2.ReadVersion(1, 2); err != nil || rec == nil || rec.Version != 2 || rec.PreImage[0] != 2 {
		t.Fatalf("record 2 lost: rec=%+v err=%v", rec, err)
	}
	if rec, err := h2.ReadVersion(1, 4); err != nil || rec == nil || rec.Version != 2 {
		t.Fatalf("record 3 should be gone: rec=%+v err=%v", rec, err)
	}
	if err := h2.Close(); err != nil {
		t.Fatal(err)
	}
	// File should have been truncated to the last full record.
	fi, err := os.Stat(segPath)
	if err != nil {
		t.Fatal(err)
	}
	// Records 1 and 2 are 29 bytes each (25-byte header + 4-byte payload).
	if want := int64(2 * (HistoryHeaderSize + 4)); fi.Size() != want {
		t.Fatalf("size after torn-tail truncation = %d want %d (orig %d)", fi.Size(), want, len(raw))
	}
	// Now corrupt the CRC of a complete record.
	raw, err = os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}
	raw[4] ^= 0xff
	if err := os.WriteFile(segPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenHistoryLog(dir); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("crc corruption err=%v want KindCorrupt", err)
	}
}

func TestHistoryLogCompactBeforePreservesNeededVersions(t *testing.T) {
	dir := t.TempDir()
	h, err := OpenHistoryLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Several docs with sparse versions.
	type rkey struct {
		doc core.DocID
		ver uint64
	}
	all := make(map[rkey]HistoryRecord)
	for doc := core.DocID(1); doc <= 5; doc++ {
		for _, v := range []uint64{1, 2, 5, 8, 10, 15} {
			if doc%2 == 0 && v == 5 {
				continue
			}
			rec := HistoryRecord{DocID: doc, Version: v, Deleted: v == 2, PreImage: []byte{byte(doc), byte(v)}}
			if _, err := h.Append(rec); err != nil {
				t.Fatal(err)
			}
			all[rkey{doc, v}] = rec
		}
	}
	oldTotal := h.TotalBytes()
	const keepFrom = uint64(8)
	reclaimed, err := h.CompactBefore(keepFrom)
	if err != nil {
		t.Fatal(err)
	}
	if reclaimed == 0 || h.TotalBytes() >= oldTotal {
		t.Fatalf("reclaimed=%d old=%d new=%d", reclaimed, oldTotal, h.TotalBytes())
	}
	verifyAllFrom := func(log *HistoryLog, from uint64) {
		t.Helper()
		for doc := core.DocID(1); doc <= 5; doc++ {
			for at := from; at <= 20; at++ {
				got, err := log.ReadVersion(doc, at)
				if err != nil {
					t.Fatalf("ReadVersion(%d,%d): %v", doc, at, err)
				}
				var want *HistoryRecord
				var wantVer uint64
				for v, rec := range all {
					if v.doc == doc && v.ver <= at && v.ver > wantVer {
						wantVer = v.ver
						cp := rec
						want = &cp
					}
				}
				if want == nil {
					if got != nil {
						t.Fatalf("doc %d at %d got %+v want nil", doc, at, got)
					}
					continue
				}
				if got == nil || got.Version != want.Version || string(got.PreImage) != string(want.PreImage) || got.Deleted != want.Deleted {
					t.Fatalf("doc %d at %d got %+v want %+v", doc, at, got, want)
				}
			}
		}
	}
	verifyAllFrom(h, keepFrom)
	// Reopen after compaction.
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	h2, err := OpenHistoryLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	verifyAllFrom(h2, keepFrom)
	// Append after compaction still works.
	if _, err := h2.Append(HistoryRecord{DocID: 99, Version: 50, PreImage: []byte("after")}); err != nil {
		t.Fatal(err)
	}
	if rec, err := h2.ReadVersion(99, 50); err != nil || rec == nil || string(rec.PreImage) != "after" {
		t.Fatalf("append after compact: %+v err=%v", rec, err)
	}
	// Concurrent readers during compaction must not observe inconsistent data.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					if _, err := h2.ReadVersion(1, 10); err != nil {
						t.Errorf("concurrent read: %v", err)
						return
					}
				}
			}
		}()
	}
	if _, err := h2.CompactBefore(12); err != nil {
		t.Fatal(err)
	}
	close(stop)
	wg.Wait()
	verifyAllFrom(h2, 12)
	if err := h2.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestHistoryLogSegmentationAndConcurrentWrite(t *testing.T) {
	dir := t.TempDir()
	h, err := OpenHistoryLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	h.MaxSegmentBytes = 100 // force rotation
	for v := uint64(1); v <= 20; v++ {
		if _, err := h.Append(HistoryRecord{DocID: 1, Version: v, PreImage: make([]byte, 20)}); err != nil {
			t.Fatal(err)
		}
	}
	if h.SegmentCount() == 0 {
		t.Fatal("expected segments")
	}
	if h.SegmentCount() < 2 {
		t.Fatalf("expected rotation across segments, got %d", h.SegmentCount())
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	h2, err := OpenHistoryLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer h2.Close()
	for v := uint64(1); v <= 20; v++ {
		rec, err := h2.ReadVersion(1, v)
		if err != nil || rec == nil || rec.Version != v {
			t.Fatalf("version %d: rec=%+v err=%v", v, rec, err)
		}
	}
	// Compaction collapses segments.
	if _, err := h2.CompactBefore(15); err != nil {
		t.Fatal(err)
	}
	if h2.SegmentCount() != 1 {
		t.Fatalf("segments after compact = %d want 1", h2.SegmentCount())
	}
}
