package txn

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// TestTxnManagerBasic is the owned M1-21 smoke test for TxnManager.
func TestTxnManagerBasic(t *testing.T) {
	store := NewMemStore()
	mgr := NewTxnManager(store)
	ctx := context.Background()

	tx, err := mgr.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	id, err := tx.Put("docs", nil, []byte("v1"))
	if err != nil {
		t.Fatal(err)
	}
	if id == 0 {
		t.Fatal("insert did not allocate a DocID")
	}
	// Own-write overlay is visible before commit.
	rec, ok, err := tx.Get("docs", id)
	if err != nil || !ok || string(rec.Bytes) != "v1" {
		t.Fatalf("own write read: ok=%v rec=%+v err=%v", ok, rec, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if mgr.LatestCommit() != 1 {
		t.Fatalf("latest commit = %d want 1", mgr.LatestCommit())
	}
	// New snapshot sees committed data.
	reader, err := mgr.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rec, ok, err = reader.Get("docs", id)
	if err != nil || !ok || string(rec.Bytes) != "v1" || rec.Version != 1 {
		t.Fatalf("committed read: ok=%v rec=%+v err=%v", ok, rec, err)
	}
	if err := reader.Abort(); err != nil {
		t.Fatal(err)
	}

	// Abort discards buffered writes.
	aborted, err := mgr.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := aborted.Put("docs", &id, []byte("never")); err != nil {
		t.Fatal(err)
	}
	if err := aborted.Abort(); err != nil {
		t.Fatal(err)
	}
	check, _ := mgr.Begin(ctx)
	defer check.Abort()
	rec, ok, err = check.Get("docs", id)
	if err != nil || !ok || string(rec.Bytes) != "v1" {
		t.Fatalf("abort leaked write: ok=%v rec=%+v err=%v", ok, rec, err)
	}
}

func TestTxnManagerAutocommitUpdateDeleteAndScan(t *testing.T) {
	store := NewMemStore()
	mgr := NewTxnManager(store)
	ctx := context.Background()
	var ids []core.DocID
	for i := 1; i <= 3; i++ {
		if err := mgr.Autocommit(ctx, func(tx *Transaction) error {
			id, err := tx.Put("c", nil, []byte{byte('a' + i)})
			if err != nil {
				return err
			}
			ids = append(ids, id)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Update one, delete another, insert a fourth, scan all in one txn.
	if err := mgr.Autocommit(ctx, func(tx *Transaction) error {
		if _, err := tx.Put("c", &ids[0], []byte("A")); err != nil {
			return err
		}
		if ok, err := tx.Delete("c", ids[1]); err != nil || !ok {
			t.Fatalf("delete ok=%v err=%v", ok, err)
		}
		if _, err := tx.Put("c", nil, []byte("D")); err != nil {
			return err
		}
		seen := map[string]bool{}
		if err := tx.Scan("c", func(rec storage.DocRecord) error {
			seen[string(rec.Bytes)] = true
			return nil
		}); err != nil {
			return err
		}
		if !seen["A"] || seen["c"] || !seen["d"] || !seen["D"] {
			t.Fatalf("scan of own writes = %v", seen)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Final state.
	ro, _ := mgr.Begin(ctx)
	defer ro.Abort()
	seen := map[string]bool{}
	if err := ro.Scan("c", func(rec storage.DocRecord) error {
		seen[string(rec.Bytes)] = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !seen["A"] || !seen["d"] || !seen["D"] || len(seen) != 3 {
		t.Fatalf("final scan = %v", seen)
	}
}

func TestTxnManagerSnapshotIsolationAndConflict(t *testing.T) {
	store := NewMemStore()
	mgr := NewTxnManagerFromConfig(TxnManagerConfig{Store: store, Locks: NewLockManager()})
	ctx := context.Background()
	var id core.DocID
	if err := mgr.Autocommit(ctx, func(tx *Transaction) error {
		var err error
		id, err = tx.Put("c", nil, []byte("base"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	tx1, _ := mgr.Begin(ctx)
	tx2, _ := mgr.Begin(ctx)
	if _, _, err := tx1.Get("c", id); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx2.Get("c", id); err != nil {
		t.Fatal(err)
	}
	if _, err := tx1.Put("c", &id, []byte("one")); err != nil {
		t.Fatal(err)
	}
	// tx2 is blocked trying to acquire the same exclusive lock while tx1 holds it.
	var wg sync.WaitGroup
	wg.Add(1)
	var tx2Err error
	go func() {
		defer wg.Done()
		_, tx2Err = tx2.Put("c", &id, []byte("two"))
	}()
	time.Sleep(10 * time.Millisecond)
	if err := tx1.Commit(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if tx2Err != nil {
		t.Fatalf("tx2 Put after tx1 commit: %v", tx2Err)
	}
	if err := tx2.Commit(); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("lost update err = %v, want conflict", err)
	}
	// Lock-free conflict path also detects write-write conflicts.
	mgrNoLock := NewTxnManager(store)
	a, _ := mgrNoLock.Begin(ctx)
	b, _ := mgrNoLock.Begin(ctx)
	_, _, _ = a.Get("c", id)
	_, _, _ = b.Get("c", id)
	if _, err := a.Put("c", &id, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Put("c", &id, []byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := b.Commit(); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("second commit err=%v want conflict", err)
	}
}

func TestTxnManagerDeadlineCancelAndSnapshotLease(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(1000)
	snaps := NewSnapshotRegistryWithClock(clock)
	mgr := NewTxnManagerFromConfig(TxnManagerConfig{Store: NewMemStore(), Snapshot: snaps, Clock: clock})
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	tx, err := mgr.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, _, err := tx.Get("c", 1); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("cancelled txn err = %v want timeout", err)
	}
	_ = tx.Abort()
	// Snapshot lease expiry aborts a forgotten transaction with KindTimeout.
	tx2, err := mgr.Begin()
	if err != nil {
		t.Fatal(err)
	}
	clock.Add(24 * time.Hour)
	if _, _, err := tx2.Get("c", 1); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("expired snapshot err = %v want timeout", err)
	}
	_ = tx2.Abort()
}

func TestTxnManagerSavepointsAndRetry(t *testing.T) {
	store := NewMemStore()
	mgr := NewTxnManager(store)
	ctx := context.Background()
	tx, err := mgr.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Put("c", nil, []byte("one")); err != nil {
		t.Fatal(err)
	}
	mark := tx.Savepoint()
	if _, err := tx.Put("c", nil, []byte("two")); err != nil {
		t.Fatal(err)
	}
	if len(tx.Writes) != 2 {
		t.Fatalf("writes before rollback = %d", len(tx.Writes))
	}
	if err := tx.RollbackTo(mark); err != nil {
		t.Fatal(err)
	}
	if len(tx.Writes) != 1 {
		t.Fatalf("writes after rollback = %d want 1", len(tx.Writes))
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	ro, _ := mgr.Begin(ctx)
	defer ro.Abort()
	count := 0
	if err := ro.Scan("c", func(storage.DocRecord) error { count++; return nil }); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("committed docs = %d want 1", count)
	}

	// RetryTx retries conflict errors and respects context cancellation.
	conflicts := 0
	if err := RetryTx(ctx, mgr, func(tx *Transaction) error {
		conflicts++
		if conflicts < 3 {
			return nil // commit succeeds; force a conflict below instead
		}
		return nil
	}, 2); err != nil {
		t.Fatal(err)
	}
	if conflicts != 1 {
		t.Fatalf("retry helper calls = %d", conflicts)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := RetryTx(cctx, mgr, func(tx *Transaction) error { return nil }, 3); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("cancelled retry err = %v want timeout", err)
	}
}

func TestTxnManagerRetryTxConflictRecovery(t *testing.T) {
	store := NewMemStore()
	mgr := NewTxnManager(store)
	ctx := context.Background()
	var id core.DocID
	if err := mgr.Autocommit(ctx, func(tx *Transaction) error {
		var err error
		id, err = tx.Put("c", nil, []byte("0"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	attempts := atomic.Int32{}
	if err := RetryTx(ctx, mgr, func(tx *Transaction) error {
		n := attempts.Add(1)
		rec, _, err := tx.Get("c", id)
		if err != nil {
			return err
		}
		if n == 1 {
			// A concurrent writer commits after this attempt's snapshot read,
			// forcing first-committer-wins on commit.
			if err := mgr.Autocommit(ctx, func(other *Transaction) error {
				concurrentID := id
				_, err := other.Put("c", &concurrentID, []byte("concurrent"))
				return err
			}); err != nil {
				return err
			}
		}
		_, err = tx.Put("c", &id, append(rec.Bytes, byte('0'+n)))
		return err
	}, 5); err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected one retry after conflict, attempts=%d", attempts.Load())
	}
	ro, _ := mgr.Begin(ctx)
	defer ro.Abort()
	rec, ok, err := ro.Get("c", id)
	if err != nil || !ok || string(rec.Bytes) != "concurrent2" {
		t.Fatalf("final doc: ok=%v bytes=%q err=%v", ok, rec.Bytes, err)
	}
}

func TestTxnManagerWALFailureHookAndErrors(t *testing.T) {
	store := &failedCommitStore{MemStore: NewMemStore()}
	var hookCalls atomic.Int32
	mgr := NewTxnManager(store, func() CommitHook {
		return commitHookFunc(func(tx *Transaction) error { hookCalls.Add(1); return nil })
	}())
	if _, err := mgr.Begin(context.Background(), "bad"); err != nil {
		// non-option values are ignored; this call still succeeds
		t.Fatal(err)
	}
	tx, _ := mgr.Begin(context.Background())
	if _, err := tx.Put("c", nil, []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if hookCalls.Load() != 1 {
		t.Fatalf("hook calls = %d want 1", hookCalls.Load())
	}
	// Committing twice fails, and nil transaction operations fail cleanly.
	if err := tx.Commit(); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("double commit err = %v", err)
	}
	if _, err := tx.Put("c", nil, nil); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("put on committed txn err = %v", err)
	}
	if err := mgr.Abort(nil); err != nil {
		t.Fatalf("abort nil: %v", err)
	}
	// WAL failure aborts and leaves data unchanged.
	store.fail = true
	tx2, _ := mgr.Begin(context.Background())
	id := core.DocID(1)
	if _, err := tx2.Put("c", &id, []byte("y")); err != nil {
		t.Fatal(err)
	}
	if err := tx2.Commit(); !core.IsKind(err, core.KindIO) {
		t.Fatalf("wal failure err = %v", err)
	}
	if err := tx2.Commit(); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("aborted txn state err = %v", err)
	}
}

type commitHookFunc func(tx *Transaction) error

func (f commitHookFunc) OnCommit(tx *Transaction) error { return f(tx) }

func TestTxnManagerNilAndInvalidOperations(t *testing.T) {
	var nilMgr *TxnManager
	if _, err := nilMgr.Begin(); err == nil {
		t.Fatal("nil manager Begin should fail")
	}
	mgr := NewTxnManager(NewMemStore())
	tx, _ := mgr.Begin()
	defer tx.Abort()
	if _, _, err := mgr.Get(nil, "c", 1); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("get nil txn err = %v", err)
	}
	if _, err := mgr.Put(nil, "c", nil, nil); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("put nil txn err = %v", err)
	}
	if _, err := mgr.Delete(nil, "c", 1); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("delete nil txn err = %v", err)
	}
	if err := mgr.Scan(nil, "c", func(storage.DocRecord) error { return nil }); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("scan nil txn err = %v", err)
	}
	var errHook error = errors.New("hook failure")
	mgr2 := NewTxnManager(NewMemStore(), commitHookFunc(func(tx *Transaction) error { return errHook }))
	tx2, _ := mgr2.Begin()
	if _, err := tx2.Put("c", nil, []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := tx2.Commit(); !errors.Is(err, errHook) {
		t.Fatalf("hook error = %v", err)
	}
}
