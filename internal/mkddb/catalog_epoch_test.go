package mkddb

import (
	"testing"
	"time"
)

func waitEpochCond(t *testing.T, desc string, fn func() bool) {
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

func TestLongScanOverlapsWriteOnSameTable(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE epoch_long (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO epoch_long VALUES (1, 0), (2, 0)`)
	tbl := db.tables["epoch_long"]
	if tbl == nil {
		t.Fatal("missing table handle")
	}

	// Simulate a long scan holding the table read lock across the scan while
	// no global db.mu is held.
	tbl.mu.RLock()
	walBefore := tbl.CurrentWALSize()
	muHoldBefore := db.WritePathCounters().DBMuHoldNS

	s := db.NewSession()
	updateDone := make(chan error, 1)
	go func() {
		_, err := s.Exec(`UPDATE epoch_long SET v = 5 WHERE id = 1`)
		updateDone <- err
	}()

	// The writer must reach WAL append while the scan still holds tbl.mu.RLock:
	// apply waits for the scan only at t.mu.Lock, not on a global catalog lock.
	waitEpochCond(t, "writer WAL append during long scan", func() bool {
		return tbl.CurrentWALSize() > walBefore
	})
	select {
	case err := <-updateDone:
		tbl.mu.RUnlock()
		t.Fatalf("write completed while table scan lock was still held (err=%v)", err)
	default:
	}
	if delta := db.WritePathCounters().DBMuHoldNS - muHoldBefore; delta > int64(time.Millisecond) {
		tbl.mu.RUnlock()
		t.Fatalf("dbMuHoldNS delta while scan active = %dns, want bounded to microseconds", delta)
	}
	tbl.mu.RUnlock()

	select {
	case err := <-updateDone:
		if err != nil {
			t.Fatalf("update after scan finished: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("update did not complete after scan lock released")
	}
	if got := mustQueryOne(t, db, `SELECT v FROM epoch_long WHERE id = 1`); got != int64(5) {
		t.Fatalf("updated v=%v, want 5", got)
	}
}

func TestReadDoesNotBlockUnrelatedTableWrite(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ep_src (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `CREATE TABLE ep_other (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO ep_src VALUES (1, 1), (2, 2)`)
	testExec(t, db, `INSERT INTO ep_other VALUES (1, 1)`)
	otherSess := db.NewSession()
	ddlSess := db.NewSession()

	// Hold the catalog epoch read latch and a table scan read lock, simulating
	// an in-flight read statement.
	db.catMu.RLock()
	srcTbl := db.tables["ep_src"]
	srcTbl.mu.RLock()

	writeDone := make(chan error, 1)
	go func() {
		writeDone <- func() error {
			if _, err := otherSess.Exec(`START TRANSACTION`); err != nil {
				return err
			}
			if _, err := otherSess.Exec(`UPDATE ep_other SET v = 2 WHERE id = 1`); err != nil {
				return err
			}
			_, err := otherSess.Exec(`COMMIT`)
			return err
		}()
	}()
	select {
	case err := <-writeDone:
		if err != nil {
			srcTbl.mu.RUnlock()
			db.catMu.RUnlock()
			t.Fatalf("unrelated explicit-tx write blocked by read: %v", err)
		}
	case <-time.After(2 * time.Second):
		srcTbl.mu.RUnlock()
		db.catMu.RUnlock()
		t.Fatal("unrelated table write was blocked behind an active read")
	}

	// DDL publishes a catalog epoch and must wait for the active read latch.
	ddlDone := make(chan error, 1)
	go func() {
		_, err := ddlSess.Exec(`CREATE TABLE ep_ddl (id BIGINT PRIMARY KEY)`)
		ddlDone <- err
	}()
	select {
	case err := <-ddlDone:
		srcTbl.mu.RUnlock()
		db.catMu.RUnlock()
		t.Fatalf("DDL completed while catalog read latch held (err=%v)", err)
	case <-time.After(30 * time.Millisecond):
	}
	srcTbl.mu.RUnlock()
	db.catMu.RUnlock()
	select {
	case err := <-ddlDone:
		if err != nil {
			t.Fatalf("DDL after readers drained: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("DDL did not complete after read latch released")
	}

	if got := mustQueryOne(t, db, `SELECT v FROM ep_other WHERE id = 1`); got != int64(2) {
		t.Fatalf("ep_other v=%v, want 2", got)
	}

	// A real read statement does not hold db.mu: dbMuHoldNS stays tiny.
	before := db.WritePathCounters().DBMuHoldNS
	for i := 0; i < 20; i++ {
		_ = mustQuery(t, db, `SELECT id, v FROM ep_src WHERE v >= 0 ORDER BY id`)
	}
	if delta := db.WritePathCounters().DBMuHoldNS - before; delta > int64(time.Millisecond) {
		t.Fatalf("dbMuHoldNS delta across reads = %dns, want microseconds", delta)
	}
}

func TestExplicitTxTwoSessionsDisjointTablesOverlap(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ep_a (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `CREATE TABLE ep_b (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO ep_a VALUES (1, 0)`)
	testExec(t, db, `INSERT INTO ep_b VALUES (1, 0)`)
	s1 := db.NewSession()
	s2 := db.NewSession()
	testExec(t, s1, `START TRANSACTION`)
	testExec(t, s2, `START TRANSACTION`)

	// Simulate s1's explicit-tx statement being inside table A's apply critical
	// section; s2's explicit-tx statement on table B must still make progress.
	tblA := db.tables["ep_a"]
	tblA.applyMu.Lock()
	doneA := make(chan error, 1)
	go func() {
		_, err := s1.Exec(`UPDATE ep_a SET v = 7 WHERE id = 1`)
		doneA <- err
	}()
	waitEpochCond(t, "s1 waiting on ep_a applyMu", func() bool {
		select {
		case <-doneA:
			return false
		default:
			return true
		}
	})
	time.Sleep(20 * time.Millisecond)
	select {
	case err := <-doneA:
		tblA.applyMu.Unlock()
		t.Fatalf("update on ep_a completed while applyMu held (err=%v)", err)
	default:
	}

	doneB := make(chan error, 1)
	go func() {
		_, err := s2.Exec(`INSERT INTO ep_b VALUES (2, 2)`)
		doneB <- err
	}()
	select {
	case err := <-doneB:
		if err != nil {
			tblA.applyMu.Unlock()
			t.Fatalf("disjoint explicit-tx write on ep_b failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		tblA.applyMu.Unlock()
		t.Fatal("disjoint explicit-tx write on ep_b blocked behind ep_a")
	}

	tblA.applyMu.Unlock()
	select {
	case err := <-doneA:
		if err != nil {
			t.Fatalf("ep_a update after unlock: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ep_a update did not complete after applyMu unlock")
	}
	testExec(t, s1, `COMMIT`)
	testExec(t, s2, `COMMIT`)
	if got := mustQueryOne(t, db, `SELECT v FROM ep_a WHERE id = 1`); got != int64(7) {
		t.Fatalf("ep_a v=%v, want 7", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM ep_b`); got != int64(2) {
		t.Fatalf("ep_b count=%v, want 2", got)
	}
}

func TestMultiTableDMLNoGlobalLock(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE mt_a (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `CREATE TABLE mt_b (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `CREATE TABLE mt_c (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO mt_a VALUES (1, 10), (2, 20)`)
	testExec(t, db, `INSERT INTO mt_b VALUES (1, 1), (2, 2)`)
	testExec(t, db, `INSERT INTO mt_c VALUES (1, 0)`)

	// Block the multi-table DELETE on one of its per-table apply locks; an
	// unrelated table's write must not be blocked by a global lock.
	tblB := db.tables["mt_b"]
	tblB.applyMu.Lock()
	delDone := make(chan error, 1)
	go func() {
		_, err := db.Exec(`DELETE a FROM mt_a a JOIN mt_b b ON a.id = b.id WHERE b.v = 1`)
		delDone <- err
	}()
	time.Sleep(20 * time.Millisecond)
	select {
	case err := <-delDone:
		tblB.applyMu.Unlock()
		t.Fatalf("multi-table DELETE completed while mt_b applyMu held (err=%v)", err)
	default:
	}

	otherSess := db.NewSession()
	writeDone := make(chan error, 1)
	go func() {
		_, err := otherSess.Exec(`UPDATE mt_c SET v = 9 WHERE id = 1`)
		writeDone <- err
	}()
	select {
	case err := <-writeDone:
		if err != nil {
			tblB.applyMu.Unlock()
			t.Fatalf("unrelated write failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		tblB.applyMu.Unlock()
		t.Fatal("unrelated table write blocked behind multi-table DML")
	}

	tblB.applyMu.Unlock()
	select {
	case err := <-delDone:
		if err != nil {
			t.Fatalf("multi-table DELETE after unlock: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("multi-table DELETE did not complete after applyMu unlock")
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM mt_a`); got != int64(1) {
		t.Fatalf("mt_a count=%v, want 1", got)
	}
	if got := mustQueryOne(t, db, `SELECT v FROM mt_c WHERE id = 1`); got != int64(9) {
		t.Fatalf("mt_c v=%v, want 9", got)
	}
}
