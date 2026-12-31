package txn

import (
	"errors"
	"os"
	"reflect"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestUndoLogInMemoryAndSpillRollbackEquivalent(t *testing.T) {
	entries := []UndoEntry{
		{DocID: 1, PreImage: nil},
		{DocID: 2, PreImage: []byte{}},
		{DocID: 3, PreImage: []byte("old-3")},
		{DocID: 4, PreImage: []byte("old-4-long-data")},
		{DocID: 5, PreImage: nil},
	}
	run := func(budget int64) ([]UndoEntry, *UndoLog, error) {
		u := NewUndoLog(budget)
		for _, e := range entries {
			if err := u.RecordErr(e); err != nil {
				return nil, u, err
			}
		}
		var reverted []UndoEntry
		err := u.RollbackAll(func(e UndoEntry) error {
			reverted = append(reverted, e)
			return nil
		})
		return reverted, u, err
	}
	mem, memLog, err := run(0)
	if err != nil {
		t.Fatal(err)
	}
	defer memLog.Close()
	spilled, spillLog, err := run(16) // tiny budget forces spill
	if err != nil {
		t.Fatal(err)
	}
	if !spillLog.Spilled() {
		t.Fatal("expected spill with tiny budget")
	}
	spillPath := spillLog.SpillPath()
	if spillPath == "" {
		t.Fatal("spill path empty")
	}
	if err := spillLog.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(spillPath); !os.IsNotExist(err) {
		t.Fatalf("spill file not removed on Close: %v", err)
	}
	if len(mem) != len(entries) || len(spilled) != len(entries) {
		t.Fatalf("reverted counts mem=%d spill=%d want %d", len(mem), len(spilled), len(entries))
	}
	for i := range entries {
		wantIdx := len(entries) - 1 - i
		if mem[i].DocID != entries[wantIdx].DocID || spilled[i].DocID != entries[wantIdx].DocID {
			t.Fatalf("reverse order mismatch at %d", i)
		}
		if (mem[i].PreImage == nil) != (entries[wantIdx].PreImage == nil) ||
			(spilled[i].PreImage == nil) != (entries[wantIdx].PreImage == nil) {
			t.Fatalf("nil pre-image fidelity lost at %d: mem=%#v spill=%#v", i, mem[i].PreImage, spilled[i].PreImage)
		}
		if !reflect.DeepEqual(mem[i].PreImage, entries[wantIdx].PreImage) ||
			!reflect.DeepEqual(spilled[i].PreImage, entries[wantIdx].PreImage) {
			t.Fatalf("preimage mismatch at %d", i)
		}
	}
	if memLog.Len() != 0 || spillLog.Len() != 0 {
		t.Fatalf("entries remain after rollback: mem=%d spill=%d", memLog.Len(), spillLog.Len())
	}
}

func TestUndoLogSavepointsNestedAndRelease(t *testing.T) {
	u := NewUndoLog(0)
	defer u.Close()
	for i := 1; i <= 5; i++ {
		u.Record(UndoEntry{DocID: uint64(i), PreImage: []byte{byte(i)}})
	}
	mark1 := u.Savepoint() // at 5
	u.Record(UndoEntry{DocID: 6, PreImage: []byte("6")})
	mark2 := u.Savepoint() // at 6
	u.Record(UndoEntry{DocID: 7, PreImage: []byte("7")})
	if mark1 != 5 || mark2 != 6 || u.Len() != 7 {
		t.Fatalf("marks=%d,%d len=%d", mark1, mark2, u.Len())
	}
	var ids []uint64
	if err := u.RollbackTo(mark2, func(e UndoEntry) error { ids = append(ids, e.DocID); return nil }); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ids, []uint64{7}) || u.Len() != 6 {
		t.Fatalf("rollback to mark2 ids=%v len=%d", ids, u.Len())
	}
	if err := u.ReleaseSavepoint(mark2); err != nil {
		t.Fatalf("release mark2: %v", err)
	}
	if err := u.ReleaseSavepoint(mark2); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("releasing missing savepoint err=%v", err)
	}
	ids = nil
	if err := u.RollbackTo(mark1, func(e UndoEntry) error { ids = append(ids, e.DocID); return nil }); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ids, []uint64{6}) || u.Len() != 5 {
		t.Fatalf("rollback to mark1 ids=%v len=%d", ids, u.Len())
	}
	if err := u.RollbackTo(99, nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid mark err=%v", err)
	}
}

func TestUndoLogRollbackErrorStopsAndSurfaces(t *testing.T) {
	u := NewUndoLog(8) // force spill path too
	defer u.Close()
	for i := 1; i <= 5; i++ {
		u.Record(UndoEntry{DocID: uint64(i), PreImage: []byte("pre")})
	}
	boom := errors.New("revert failed")
	var seen []uint64
	err := u.RollbackAll(func(e UndoEntry) error {
		seen = append(seen, e.DocID)
		if e.DocID == 4 {
			return boom
		}
		return nil
	})
	if !errors.Is(err, boom) {
		t.Fatalf("rollback err=%v want boom", err)
	}
	// 5 reverted, 4 failed and remains with 1..3.
	if !reflect.DeepEqual(seen, []uint64{5, 4}) {
		t.Fatalf("seen=%v want [5 4]", seen)
	}
	if u.Len() != 4 {
		t.Fatalf("Len after partial rollback = %d want 4", u.Len())
	}
	// Retry succeeds now.
	var retry []uint64
	if err := u.RollbackAll(func(e UndoEntry) error { retry = append(retry, e.DocID); return nil }); err != nil {
		t.Fatalf("retry rollback: %v", err)
	}
	if !reflect.DeepEqual(retry, []uint64{4, 3, 2, 1}) {
		t.Fatalf("retry seen=%v", retry)
	}
}

func TestUndoLogConcurrentRecordAndClose(t *testing.T) {
	u := NewUndoLogWithDir(64, t.TempDir())
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				_ = u.RecordErr(UndoEntry{DocID: uint64(g*1000 + i), PreImage: []byte("payload-data")})
				_ = u.Savepoint()
				_ = u.Len()
			}
		}(g)
	}
	wg.Wait()
	if u.Len() != 800 {
		t.Fatalf("Len=%d want 800", u.Len())
	}
	if err := u.Close(); err != nil {
		t.Fatal(err)
	}
	if err := u.RecordErr(UndoEntry{DocID: 1}); err == nil {
		t.Fatal("record after close should error")
	}
	if err := u.Close(); err != nil {
		t.Fatalf("second close should be idempotent: %v", err)
	}
}
