package mkddb

import (
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

func decodeAllWALFrames(t *testing.T, walPath string) []walFrame {
	t.Helper()
	data, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("read WAL %s: %v", walPath, err)
	}
	var frames []walFrame
	off := 0
	for off < len(data) {
		fr, next, derr := decodeWalFrame(data, off)
		if derr != nil {
			if allZeroBytes(data[off:]) {
				break
			}
			t.Fatalf("decode WAL frame at offset %d: %v", off, derr)
		}
		frames = append(frames, fr)
		off = next
	}
	return frames
}

func allZeroBytes(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func TestConcurrentAutocommitDisjointSlots(t *testing.T) {
	db := testDB(t)
	db.SetAutoAnalyzeThreshold(0)
	testExec(t, db, `CREATE TABLE wal_conc (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	for id := 1; id <= 8; id++ {
		testExec(t, db, `INSERT INTO wal_conc VALUES (?, 0)`, id)
	}
	tbl := db.tables["wal_conc"]
	if tbl == nil {
		t.Fatal("missing wal_conc table")
	}
	before := db.WritePathCounters()
	const workers = 8
	const perWorker = 200
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			s := db.NewSession()
			for i := 1; i <= perWorker; i++ {
				if _, err := s.Exec(`UPDATE wal_conc SET v = ? WHERE id = ?`, i, w+1); err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent update: %v", err)
	}
	after := db.WritePathCounters()
	commits := after.CommitCount - before.CommitCount
	syncs := after.WALSyncCalls - before.WALSyncCalls
	if commits < workers*perWorker {
		t.Fatalf("commit count delta=%d, want >= %d", commits, workers*perWorker)
	}
	if syncs >= commits {
		t.Fatalf("wal_sync_calls/commit_count = %d/%d not < 1 at c=%d", syncs, commits, workers)
	}
	// Every WAL frame must decode with a valid CRC and cover the file tail.
	frames := decodeAllWALFrames(t, tbl.walPath)
	if len(frames) == 0 {
		t.Fatal("expected non-empty WAL frames")
	}
	// Every WAL frame must decode with a valid CRC and cover the logical tail;
	// an optional preallocated tail beyond walSize must be all zeros.
	data, err := os.ReadFile(tbl.walPath)
	if err != nil {
		t.Fatalf("read WAL %s: %v", tbl.walPath, err)
	}
	logical := tbl.CurrentWALSize()
	if logical > int64(len(data)) {
		t.Fatalf("walSize=%d exceeds file size=%d", logical, len(data))
	}
	if !allZeroBytes(data[logical:]) {
		t.Fatalf("non-zero bytes after logical WAL end %d (file size %d)", logical, len(data))
	}
	for id := 1; id <= 8; id++ {
		if got := mustQueryOne(t, db, fmt.Sprintf(`SELECT v FROM wal_conc WHERE id = %d`, id)); got != int64(perWorker) {
			t.Fatalf("id=%d v=%v, want %d", id, got, perWorker)
		}
	}
	if st, err := os.Stat(tbl.dataPath); err != nil || validateFileSize(st.Size(), tbl.Schema.RowWidth) != nil {
		t.Fatalf("data file size invalid after concurrent writes: stat=%v err=%v", st, err)
	}
}

func walFileSize(t *testing.T, path string) int64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return st.Size()
}

func TestConcurrentRollbackWritesWalAbort(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE wal_abort (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	testExec(t, db, `INSERT INTO wal_abort VALUES (1, 10)`)
	tbl := db.tables["wal_abort"]
	newRow, err := EncodeRow(tbl.Schema, map[string]any{"id": int64(1), "v": int64(99)}, StatusLive)
	if err != nil {
		t.Fatal(err)
	}

	tx, err := tbl.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if err := tx.Put(0, newRow); err != nil {
		_ = tx.Rollback()
		t.Fatalf("put: %v", err)
	}
	// Simulate another transaction's frames appended beyond tx.start: the
	// rollback must emit a walAbort marker instead of truncating them.
	tbl.walMu.Lock()
	tbl.lsn++
	extraRow := make([]byte, tbl.Schema.RowWidth)
	extraRow[0] = StatusLive
	extra := encodeWalFrame(walRow, tbl.lsn, 1, extraRow)
	if _, werr := tbl.walFile.WriteAt(extra, tbl.walSize); werr != nil {
		tbl.walMu.Unlock()
		_ = tx.Rollback()
		t.Fatalf("append extra frame: %v", werr)
	}
	tbl.walSize += int64(len(extra))
	afterExtra := tbl.walSize
	tbl.walMu.Unlock()

	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	abortSize := tbl.CurrentWALSize()
	if abortSize <= afterExtra {
		t.Fatalf("rollback truncated concurrent tail: size=%d want > %d", abortSize, afterExtra)
	}
	frames := decodeAllWALFrames(t, tbl.walPath)
	if len(frames) == 0 || frames[len(frames)-1].Type != walAbort {
		t.Fatalf("rollback tail is not a walAbort frame: frames=%+v", frames)
	}
	// Pending rows from the rolled-back txn were never applied.
	if got := mustQueryOne(t, db, `SELECT v FROM wal_abort WHERE id = 1`); got != int64(10) {
		t.Fatalf("rolled-back value applied: v=%v want 10", got)
	}

	// A sole tail transaction still truncates its own frames.
	tx2, err := tbl.Begin()
	if err != nil {
		t.Fatalf("second begin: %v", err)
	}
	start2 := tx2.start
	if err := tx2.Put(0, newRow); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("second put: %v", err)
	}
	if tbl.CurrentWALSize() <= start2 {
		t.Fatalf("second txn did not write WAL frames")
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatalf("second rollback: %v", err)
	}
	if got := tbl.CurrentWALSize(); got != start2 {
		t.Fatalf("sole-tail rollback size=%d want %d", got, start2)
	}

	// Concurrent SQL rollbacks on disjoint rows remain WAL-safe and reversible.
	testExec(t, db, `CREATE TABLE wal_abort_sql (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	testExec(t, db, `INSERT INTO wal_abort_sql VALUES (1, 0), (2, 0), (3, 0), (4, 0)`)
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for w := 1; w <= 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			s := db.NewSession()
			if _, err := s.Exec(`START TRANSACTION`); err != nil {
				errs <- err
				return
			}
			if _, err := s.Exec(`UPDATE wal_abort_sql SET v = 77 WHERE id = ?`, id); err != nil {
				_, _ = s.Exec(`ROLLBACK`)
				errs <- err
				return
			}
			_, err := s.Exec(`ROLLBACK`)
			errs <- err
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent SQL rollback: %v", err)
		}
	}
	sqlTbl := db.tables["wal_abort_sql"]
	decodeAllWALFrames(t, sqlTbl.walPath)
	for id := 1; id <= 4; id++ {
		if got := mustQueryOne(t, db, fmt.Sprintf(`SELECT v FROM wal_abort_sql WHERE id = %d`, id)); got != int64(0) {
			t.Fatalf("id=%d v=%v after rollback, want 0", id, got)
		}
	}
}

func TestPublishOrderAtomicMultiRow(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE pub_multi (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	const rowCount = 20
	vals := ""
	for i := 1; i <= rowCount; i++ {
		if i > 1 {
			vals += ","
		}
		vals += "(" + fmt.Sprintf("%d", i) + ", 0)"
	}
	testExec(t, db, `INSERT INTO pub_multi VALUES `+vals)

	// Concurrent readers must never observe a partially applied multi-row
	// transaction: sum(v) stays a multiple of rowCount.
	stop := make(chan struct{})
	readerErrs := make(chan error, 2)
	var rwg sync.WaitGroup
	for r := 0; r < 2; r++ {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			s := db.NewSession()
			for {
				select {
				case <-stop:
					return
				default:
				}
				rs, err := s.Query(`SELECT SUM(v), COUNT(*) FROM pub_multi`)
				if err != nil {
					readerErrs <- err
					return
				}
				if len(rs.Rows) != 1 {
					readerErrs <- errStopScan
					return
				}
				sum := asInt64Any(rs.Rows[0][0])
				cnt := asInt64Any(rs.Rows[0][1])
				if cnt != rowCount || sum < 0 || sum%rowCount != 0 {
					readerErrs <- errStopScan
					return
				}
			}
		}()
	}
	writer := db.NewSession()
	for iter := 1; iter <= 30; iter++ {
		testExec(t, writer, `UPDATE pub_multi SET v = ? WHERE id >= 1`, iter)
	}
	close(stop)
	rwg.Wait()
	close(readerErrs)
	for err := range readerErrs {
		if err != nil {
			t.Fatalf("reader observed partial multi-row transaction: %v", err)
		}
	}
	if got := mustQueryOne(t, db, `SELECT SUM(v) FROM pub_multi`); got != int64(rowCount*30) {
		t.Fatalf("sum after writes=%v, want %d", got, rowCount*30)
	}

	// A second direct transaction must wait for the first transaction's
	// applyMu, so commitSeq order equals apply/publish order.
	tbl := db.tables["pub_multi"]
	txA, err := tbl.Begin()
	if err != nil {
		t.Fatalf("begin A: %v", err)
	}
	if txA.seq == 0 {
		_ = txA.Rollback()
		t.Fatal("tx A seq=0")
	}
	type beginResult struct {
		tx  *Txn
		err error
	}
	txBCh := make(chan beginResult, 1)
	go func() {
		tx, berr := tbl.Begin()
		txBCh <- beginResult{tx: tx, err: berr}
	}()
	select {
	case res := <-txBCh:
		_ = txA.Rollback()
		if res.tx != nil {
			_ = res.tx.Rollback()
		}
		t.Fatal("second Begin did not wait for the first transaction's applyMu")
	case <-time.After(20 * time.Millisecond):
	}
	for slot := uint64(0); slot < rowCount; slot++ {
		row, rerr := EncodeRow(tbl.Schema, map[string]any{"id": int64(slot + 1), "v": int64(7)}, StatusLive)
		if rerr != nil {
			_ = txA.Rollback()
			t.Fatal(rerr)
		}
		if perr := txA.Put(slot, row); perr != nil {
			_ = txA.Rollback()
			t.Fatalf("put slot %d: %v", slot, perr)
		}
	}
	if err := txA.Commit(); err != nil {
		t.Fatalf("commit A: %v", err)
	}
	if got := tbl.publishSeq.Load(); got != txA.seq {
		t.Fatalf("table publishSeq=%d want %d", got, txA.seq)
	}
	res := <-txBCh
	if res.err != nil {
		t.Fatalf("begin B: %v", res.err)
	}
	if res.tx.seq <= txA.seq {
		_ = res.tx.Rollback()
		t.Fatalf("tx B seq=%d not greater than tx A seq=%d", res.tx.seq, txA.seq)
	}
	if err := res.tx.Rollback(); err != nil {
		t.Fatalf("rollback B: %v", err)
	}
	if got := tbl.publishSeq.Load(); got != txA.seq {
		t.Fatalf("publishSeq moved backwards on rollback: %d != %d", got, txA.seq)
	}
	if got := mustQueryOne(t, db.NewSession(), `SELECT SUM(v) FROM pub_multi`); got != int64(rowCount*7) {
		t.Fatalf("sum after direct commit=%v, want %d", got, rowCount*7)
	}
}

func asInt64Any(v any) int64 {
	n, _ := intSQL(v)
	return n
}

func TestConcurrentAutocommitIncrementNoLostUpdates(t *testing.T) {
	db := testDB(t)
	db.SetAutoAnalyzeThreshold(0)
	testExec(t, db, `CREATE TABLE wal_inc (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)`)
	const rowCount = 4
	for id := 1; id <= rowCount; id++ {
		testExec(t, db, `INSERT INTO wal_inc VALUES (?, 0)`, id)
	}
	const workers = 8
	const perWorker = 50
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			s := db.NewSession()
			for i := 0; i < perWorker; i++ {
				id := (w+i)%rowCount + 1
				if _, err := s.Exec(`UPDATE wal_inc SET v = v + 1 WHERE id = ?`, id); err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent increment: %v", err)
	}
	if got := mustQueryOne(t, db, `SELECT SUM(v) FROM wal_inc`); got != int64(workers*perWorker) {
		t.Fatalf("SUM(v)=%v, want %d (lost update)", got, workers*perWorker)
	}
	if got := db.locks.HeldCount(); got != 0 {
		t.Fatalf("autocommit row locks leaked: held=%d", got)
	}
}

func TestAutocommitRowLockConflictAndRelease(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE wal_lock (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	testExec(t, db, `INSERT INTO wal_lock VALUES (1, 1), (2, 2)`)
	s1 := db.NewSession()
	testExec(t, s1, `BEGIN`)
	if rs := testQuery(t, s1, `SELECT * FROM wal_lock WHERE id = 1 FOR UPDATE`); len(rs.Rows) != 1 {
		t.Fatalf("SELECT FOR UPDATE rows=%v", rs.Rows)
	}
	// A disjoint autocommit update must proceed while s1 holds only row 1.
	s2 := db.NewSession()
	if _, err := s2.Exec(`UPDATE wal_lock SET v = 20 WHERE id = 2`); err != nil {
		t.Fatalf("disjoint autocommit update: %v", err)
	}
	// An autocommit update of the locked row waits on s1's row lock and retries
	// after COMMIT releases it.
	s3 := db.NewSession()
	done := make(chan error, 1)
	go func() {
		_, err := s3.Exec(`UPDATE wal_lock SET v = 10 WHERE id = 1`)
		done <- err
	}()
	waitLockCond(t, "autocommit update waiter", func() bool {
		db.locks.mu.Lock()
		defer db.locks.mu.Unlock()
		_, waiting := db.locks.waits[s3.ownerID]
		return waiting
	})
	select {
	case err := <-done:
		t.Fatalf("locked-row update completed while s1 held row lock: %v", err)
	default:
	}
	testExec(t, s1, `COMMIT`)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("locked-row update after commit: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("locked-row update did not complete after s1 commit")
	}
	if got := db.locks.HeldCount(); got != 0 {
		t.Fatalf("row locks leaked after autocommit statements: held=%d", got)
	}
	if got := mustQueryOne(t, db, `SELECT v FROM wal_lock WHERE id = 1`); got != int64(10) {
		t.Fatalf("id=1 v=%v, want 10", got)
	}
	if got := mustQueryOne(t, db, `SELECT v FROM wal_lock WHERE id = 2`); got != int64(20) {
		t.Fatalf("id=2 v=%v, want 20", got)
	}
}

func TestAutocommitLocksBeforeOldImageReads(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE wal_obs_upd (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	testExec(t, db, `INSERT INTO wal_obs_upd VALUES (1, 1), (2, 2), (3, 3)`)
	s := db.NewSession()
	tbl := db.tables["wal_obs_upd"]
	checked := 0
	bad := ""
	tbl.Inst.Hook = func(off int64, length int) {
		slot := uint64((off - HeaderSize) / int64(tbl.Schema.RowWidth))
		db.locks.mu.Lock()
		owner := db.locks.held[makeRowLockKey("wal_obs_upd", slot)]
		db.locks.mu.Unlock()
		checked++
		if owner != s.ownerID {
			bad = fmt.Sprintf("slot %d owner=%d want=%d", slot, owner, s.ownerID)
		}
	}
	if _, err := s.Exec(`UPDATE wal_obs_upd SET v = v + 1 WHERE v >= 0`); err != nil {
		tbl.Inst.Hook = nil
		t.Fatalf("update: %v", err)
	}
	tbl.Inst.Hook = nil
	if checked == 0 {
		t.Fatal("expected old-image reads through row hook")
	}
	if bad != "" {
		t.Fatalf("old image read without autocommit slot lock: %s", bad)
	}
	if got := db.locks.HeldCount(); got != 0 {
		t.Fatalf("row locks leaked after update: held=%d", got)
	}

	testExec(t, db, `CREATE TABLE wal_obs_del (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	testExec(t, db, `INSERT INTO wal_obs_del VALUES (1, 1), (2, 2), (3, 3)`)
	dtbl := db.tables["wal_obs_del"]
	checked = 0
	bad = ""
	dtbl.Inst.Hook = func(off int64, length int) {
		slot := uint64((off - HeaderSize) / int64(dtbl.Schema.RowWidth))
		db.locks.mu.Lock()
		owner := db.locks.held[makeRowLockKey("wal_obs_del", slot)]
		db.locks.mu.Unlock()
		checked++
		if owner != s.ownerID {
			bad = fmt.Sprintf("slot %d owner=%d want=%d", slot, owner, s.ownerID)
		}
	}
	if _, err := s.Exec(`DELETE FROM wal_obs_del WHERE v >= 0`); err != nil {
		dtbl.Inst.Hook = nil
		t.Fatalf("delete: %v", err)
	}
	dtbl.Inst.Hook = nil
	if checked == 0 {
		t.Fatal("expected delete old-image reads through row hook")
	}
	if bad != "" {
		t.Fatalf("delete old image read without autocommit slot lock: %s", bad)
	}
	if got := db.locks.HeldCount(); got != 0 {
		t.Fatalf("row locks leaked after delete: held=%d", got)
	}
}
