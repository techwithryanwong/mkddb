package mkddb

import (
	"errors"
	"testing"
	"time"
)

func waitLockCond(t *testing.T, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if fn() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", desc)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestFIFOWaitOrder(t *testing.T) {
	lm := newLockManager()
	key := makeRowLockKey("t", 7)
	if blocker, _, ok := lm.tryAcquire(1, []rowLockKey{key}); !ok {
		t.Fatalf("owner 1 failed to acquire lock (blocker=%d)", blocker)
	}
	defer lm.releaseAll(1)

	err2 := make(chan error, 1)
	go func() { err2 <- lm.wait(2, key, false, 0, 3*time.Second) }()
	waitLockCond(t, "waiter 2 queued", func() bool {
		lm.mu.Lock()
		defer lm.mu.Unlock()
		return len(lm.waiters[key]) == 1 && lm.waiters[key][0].owner == 2
	})
	err3 := make(chan error, 1)
	go func() { err3 <- lm.wait(3, key, false, 0, 3*time.Second) }()
	waitLockCond(t, "waiter 3 queued", func() bool {
		lm.mu.Lock()
		defer lm.mu.Unlock()
		return len(lm.waiters[key]) == 2 && lm.waiters[key][1].owner == 3
	})

	// Releasing owner 1 hands ownership directly to the FIFO head (owner 2);
	// owner 3 must remain queued behind it.
	lm.release(1, []rowLockKey{key})
	waitLockCond(t, "owner 2 granted", func() bool {
		lm.mu.Lock()
		defer lm.mu.Unlock()
		return lm.held[key] == 2
	})
	lm.mu.Lock()
	if len(lm.waiters[key]) != 1 || lm.waiters[key][0].owner != 3 {
		lm.mu.Unlock()
		t.Fatalf("waiter 3 should still be queued behind owner 2: %+v", lm.waiters[key])
	}
	if _, waiting := lm.waits[3]; !waiting {
		lm.mu.Unlock()
		t.Fatal("waiter 3 lost its wait-for edge")
	}
	lm.mu.Unlock()
	select {
	case err := <-err2:
		if err != nil {
			t.Fatalf("waiter 2 wait: %v", err)
		}
	case err := <-err3:
		t.Fatalf("waiter 3 returned before owner 2 released: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	// Once owner 2 releases, owner 3 receives the lock directly.
	lm.release(2, []rowLockKey{key})
	waitLockCond(t, "owner 3 granted", func() bool {
		lm.mu.Lock()
		defer lm.mu.Unlock()
		return lm.held[key] == 3
	})
	if err := <-err3; err != nil {
		t.Fatalf("waiter 3 wait: %v", err)
	}
	lm.releaseAll(3)
	if lm.HeldCount() != 0 {
		t.Fatalf("held locks after releaseAll=%d", lm.HeldCount())
	}
}

func TestDeadlockStillDetected(t *testing.T) {
	lm := newLockManager()
	keyA := makeRowLockKey("t", 1)
	keyB := makeRowLockKey("t", 2)
	if _, _, ok := lm.tryAcquire(1, []rowLockKey{keyA}); !ok {
		t.Fatal("owner 1 lock A")
	}
	if _, _, ok := lm.tryAcquire(2, []rowLockKey{keyB}); !ok {
		t.Fatal("owner 2 lock B")
	}
	done := make(chan error, 1)
	go func() { done <- lm.wait(1, keyB, false, 0, 3*time.Second) }()
	waitLockCond(t, "owner 1 wait-for edge", func() bool {
		lm.mu.Lock()
		defer lm.mu.Unlock()
		return lm.waits[1] == 2
	})
	err := lm.wait(2, keyA, false, 0, 3*time.Second)
	if !errors.Is(err, ErrDeadlock) {
		t.Fatalf("expected ErrDeadlock, got %v", err)
	}
	// Releasing the deadlock victim's lock unblocks the queued waiter.
	lm.releaseAll(2)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("owner 1 waiter after releaseAll: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("owner 1 waiter was not granted after releaseAll")
	}
	lm.releaseAll(1)
}

func TestGapLockDoesNotBlockDisjointRangeInsert(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE gap_range (id BIGINT PRIMARY KEY, v INT)`)
	s1 := db.NewSession()
	s2 := db.NewSession()
	s3 := db.NewSession()
	testExec(t, s1, `START TRANSACTION`)
	// Range X gap lock on primary-key ids 10..20 (slots 9..19).
	testExec(t, s1, `UPDATE gap_range SET v = 1 WHERE id BETWEEN 10 AND 20`)

	// A disjoint insert (id 100) must not conflict with the 10..20 range lock.
	testExec(t, s2, `START TRANSACTION`)
	testExec(t, s2, `INSERT INTO gap_range VALUES (100, 1)`)
	testExec(t, s2, `COMMIT`)

	// An insert inside the locked range blocks until the range holder releases.
	testExec(t, s3, `START TRANSACTION`)
	insertDone := make(chan error, 1)
	go func() {
		_, err := s3.Exec(`INSERT INTO gap_range VALUES (15, 1)`)
		insertDone <- err
	}()
	waitLockCond(t, "insert waiter registered", func() bool {
		db.locks.mu.Lock()
		defer db.locks.mu.Unlock()
		_, waiting := db.locks.waits[s3.ownerID]
		return waiting
	})
	select {
	case err := <-insertDone:
		t.Fatalf("overlapping insert completed while range lock held: %v", err)
	default:
	}
	testExec(t, s1, `ROLLBACK`)
	select {
	case err := <-insertDone:
		if err != nil {
			t.Fatalf("overlapping insert after range release: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("overlapping insert did not complete after range lock release")
	}
	testExec(t, s3, `COMMIT`)

	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM gap_range`)); got != 2 {
		t.Fatalf("gap_range count=%d want 2", got)
	}
	rs := testQuery(t, db, `SELECT id FROM gap_range ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 15 || asI64(t, cell(t, rs, 1, 0)) != 100 {
		t.Fatalf("gap_range ids=%v want [15 100]", rs.Rows)
	}
}

func TestSnapshotLockRowsStillPopulated(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE lock_snap (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO lock_snap VALUES (1, 10)`)
	s1 := db.NewSession()
	s2 := db.NewSession()
	testExec(t, s1, `START TRANSACTION`)
	testQuery(t, s1, `SELECT * FROM lock_snap WHERE id = 1 FOR UPDATE`)
	// Add a range gap lock in the same transaction.
	testExec(t, s1, `UPDATE lock_snap SET v = 2 WHERE id BETWEEN 5 AND 10`)

	locks, _ := db.locks.snapshotLockRows()
	sawRow := false
	sawGap := false
	for _, l := range locks {
		if l.Table != "lock_snap" {
			continue
		}
		if !l.Gap && l.Mode == "X,REC_NOT_GAP" && l.Owner == s1.ownerID && l.Slot == 0 {
			sawRow = true
		}
		if l.Gap && l.Mode == "X,GAP" && l.Owner == s1.ownerID && l.Lo == 4 && l.Hi == 9 {
			sawGap = true
		}
	}
	if !sawRow || !sawGap {
		t.Fatalf("snapshotLockRows missing locks: sawRow=%v sawGap=%v rows=%+v", sawRow, sawGap, locks)
	}

	// Second transaction blocked on the row lock shows up in wait edges.
	testExec(t, s2, `START TRANSACTION`)
	waitDone := make(chan error, 1)
	go func() {
		_, err := s2.Exec(`UPDATE lock_snap SET v = 3 WHERE id = 1`)
		waitDone <- err
	}()
	waitLockCond(t, "s2 blocked on row lock", func() bool {
		_, waits := db.locks.snapshotLockRows()
		for _, w := range waits {
			if w[0] == s2.ownerID && w[1] == s1.ownerID {
				return true
			}
		}
		return false
	})
	testExec(t, s1, `ROLLBACK`)
	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("s2 update after rollback: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("s2 update did not complete after rollback")
	}
	testExec(t, s2, `COMMIT`)
}

func TestRowLockKeysAcquireInSortedOrder(t *testing.T) {
	lm := newLockManager()
	keys := []rowLockKey{
		makeRowLockKey("t", 5),
		makeRowLockKey("t", 1),
		makeRowLockKey("t", 3),
		makeRowLockKey("t", 1),
	}
	sorted := sortLockKeys(keys)
	if len(sorted) != 3 || sorted[0].lo != 1 || sorted[1].lo != 3 || sorted[2].lo != 5 {
		t.Fatalf("sortLockKeys=%+v, want slots [1 3 5]", sorted)
	}
	if _, _, ok := lm.tryAcquire(1, []rowLockKey{makeRowLockKey("t", 3)}); !ok {
		t.Fatal("owner 1 lock slot 3")
	}
	defer lm.releaseAll(1)
	blocker, key, ok := lm.tryAcquire(2, []rowLockKey{makeRowLockKey("t", 5), makeRowLockKey("t", 3)})
	if ok || blocker != 1 || key.lo != 3 {
		t.Fatalf("conflict=(blocker=%d key=%+v ok=%v), want blocker 1 on slot 3", blocker, key, ok)
	}
	if lm.HeldCount() != 1 {
		t.Fatalf("failed multi-key acquire retained locks: held=%d", lm.HeldCount())
	}
}
