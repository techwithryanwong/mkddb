package mkddb

import (
	"testing"
	"time"
)

func TestRepeatableReadStableSnapshot(t *testing.T) {
	db := testDB(t)
	mustExec(t, db, `CREATE TABLE wp1_rr (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	mustExec(t, db, `INSERT INTO wp1_rr VALUES (1, 10)`)
	s1 := db.NewSession()
	mustExec(t, s1, `SET SESSION transaction_isolation = 'REPEATABLE-READ'`)
	if got := s1.effectiveIsolation(); got != "REPEATABLE READ" {
		t.Fatalf("effectiveIsolation=%q, want REPEATABLE READ", got)
	}
	mustExec(t, s1, `BEGIN`)
	rs := mustQuery(t, s1, `SELECT v FROM wp1_rr WHERE id = 1`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 10 {
		t.Fatalf("initial select rows=%v", rs.Rows)
	}
	s2 := db.NewSession()
	mustExec(t, s2, `UPDATE wp1_rr SET v = 20 WHERE id = 1`)
	rs = mustQuery(t, s1, `SELECT v FROM wp1_rr WHERE id = 1`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 10 {
		t.Fatalf("repeatable-read snapshot changed: %v", rs.Rows)
	}
	mustExec(t, s1, `COMMIT`)
	rs = mustQuery(t, s1, `SELECT v FROM wp1_rr WHERE id = 1`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 20 {
		t.Fatalf("latest after commit rows=%v", rs.Rows)
	}
}

func TestFirstCommitterWinsAbortsStaleWriter(t *testing.T) {
	db := testDB(t)
	mustExec(t, db, `CREATE TABLE wp1_fcw (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	mustExec(t, db, `INSERT INTO wp1_fcw VALUES (1, 10)`)
	s1 := db.NewSession()
	mustExec(t, s1, `SET SESSION transaction_isolation = 'REPEATABLE-READ'`)
	mustExec(t, s1, `BEGIN`)
	rs := mustQuery(t, s1, `SELECT v FROM wp1_fcw WHERE id = 1`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 10 {
		t.Fatalf("s1 initial select rows=%v", rs.Rows)
	}
	s2 := db.NewSession()
	mustExec(t, s2, `UPDATE wp1_fcw SET v = 20 WHERE id = 1`)
	mustExec(t, s1, `UPDATE wp1_fcw SET v = 30 WHERE id = 1`)
	_, err := s1.Exec(`COMMIT`)
	if err == nil {
		t.Fatal("stale repeatable-read writer committed; expected 1213/40001")
	}
	code, state := ErrorCode(err)
	if code != 1213 || state != "40001" {
		t.Fatalf("commit error code=%d state=%q err=%v, want 1213/40001", code, state, err)
	}
	if s1.txActive {
		t.Fatal("s1 transaction still active after first-committer-wins abort")
	}
	if got := mustQueryOne(t, db, `SELECT v FROM wp1_fcw WHERE id = 1`); got != int64(20) {
		t.Fatalf("after stale abort v=%v, want 20 (s2 commit preserved)", got)
	}
}

func TestSerializableRangeConflict(t *testing.T) {
	db := testDB(t)
	mustExec(t, db, `CREATE TABLE ser_range (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	s1 := db.NewSession()
	mustExec(t, s1, `SET SESSION transaction_isolation = 'SERIALIZABLE'`)
	if got := s1.effectiveIsolation(); got != "SERIALIZABLE" {
		t.Fatalf("effectiveIsolation=%q, want SERIALIZABLE", got)
	}
	mustExec(t, s1, `START TRANSACTION`)
	// The scan over ids 10..20 acquires a shared gap lock on the range.
	rs := mustQuery(t, s1, `SELECT id, v FROM ser_range WHERE id BETWEEN 10 AND 20`)
	if len(rs.Rows) != 0 {
		t.Fatalf("empty table select rows=%v", rs.Rows)
	}
	locks, _ := db.locks.snapshotLockRows()
	sawGap := false
	for _, l := range locks {
		if l.Table == "ser_range" && l.Gap && l.Owner == s1.ownerID && l.Lo == 9 && l.Hi == 19 {
			sawGap = true
		}
	}
	if !sawGap {
		t.Fatalf("SERIALIZABLE scan did not acquire range gap lock: %+v", locks)
	}

	// A concurrent insert into the scanned range blocks on the shared gap lock.
	s2 := db.NewSession()
	mustExec(t, s2, `SET SESSION transaction_isolation = 'SERIALIZABLE'`)
	mustExec(t, s2, `START TRANSACTION`)
	insertDone := make(chan error, 1)
	go func() {
		_, err := s2.Exec(`INSERT INTO ser_range VALUES (15, 1)`)
		insertDone <- err
	}()
	waitLockCond(t, "serializable insert waiter", func() bool {
		db.locks.mu.Lock()
		defer db.locks.mu.Unlock()
		_, waiting := db.locks.waits[s2.ownerID]
		return waiting
	})
	select {
	case err := <-insertDone:
		t.Fatalf("insert into serializable scanned range completed before commit: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	mustExec(t, s1, `COMMIT`)
	select {
	case err := <-insertDone:
		if err != nil {
			t.Fatalf("insert after serializable commit: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("insert did not complete after serializable reader committed")
	}
	mustExec(t, s2, `COMMIT`)
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM ser_range`); got != int64(1) {
		t.Fatalf("ser_range count=%v, want 1", got)
	}
	// SET TRANSACTION sets the next transaction's level.
	s3 := db.NewSession()
	mustExec(t, s3, `SET TRANSACTION ISOLATION LEVEL READ COMMITTED`)
	if got := s3.effectiveIsolation(); got != "READ COMMITTED" {
		t.Fatalf("effectiveIsolation after SET TRANSACTION=%q, want READ COMMITTED", got)
	}
	mustExec(t, s3, `START TRANSACTION`)
	mustExec(t, s3, `COMMIT`)
	if got := s3.effectiveIsolation(); got != "" {
		t.Fatalf("transaction-local isolation not cleared after commit: %q", got)
	}
}
