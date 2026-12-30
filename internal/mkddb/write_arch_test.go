package mkddb

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func mustQueryOne(t *testing.T, db *DB, sql string) any {
	t.Helper()
	rs, err := db.Query(sql)
	if err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	if len(rs.Rows) == 0 || len(rs.Rows[0]) == 0 {
		t.Fatalf("query %q returned no rows", sql)
	}
	return rs.Rows[0][0]
}

func TestConcurrentMultiWriterTransactions(t *testing.T) {
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, `CREATE TABLE acct (id BIGINT PRIMARY KEY, bal INT)`)
	mustExec(t, db, `INSERT INTO acct VALUES (1, 100), (2, 100)`)

	s1 := db.NewSession()
	s2 := db.NewSession()
	if _, err := s1.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec(`UPDATE acct SET bal = bal - 30 WHERE id = 1`); err != nil {
		t.Fatalf("s1 update: %v", err)
	}
	if _, err := s2.Exec(`UPDATE acct SET bal = bal + 30 WHERE id = 2`); err != nil {
		t.Fatalf("s2 update: %v", err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, s := range []*DB{s1, s2} {
		wg.Add(1)
		go func(s *DB) {
			defer wg.Done()
			_, err := s.Exec(`COMMIT`)
			errs <- err
		}(s)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("commit: %v", err)
		}
	}
	if got := mustQueryOne(t, db, `SELECT bal FROM acct WHERE id = 1`); got != int64(70) {
		t.Fatalf("acct 1 bal=%v want 70", got)
	}
	if got := mustQueryOne(t, db, `SELECT bal FROM acct WHERE id = 2`); got != int64(130) {
		t.Fatalf("acct 2 bal=%v want 130", got)
	}
}

func TestRowLockBlocksConflictingWriterAndDeadlockDetected(t *testing.T) {
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, `CREATE TABLE lockt (id BIGINT PRIMARY KEY, v INT)`)
	mustExec(t, db, `INSERT INTO lockt VALUES (1, 10), (2, 20)`)

	s1 := db.NewSession()
	s2 := db.NewSession()
	if _, err := s1.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec(`UPDATE lockt SET v = v + 1 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.Exec(`UPDATE lockt SET v = v + 1 WHERE id = 2`); err != nil {
		t.Fatal(err)
	}

	// s1 waits on s2's row-2 lock.
	s1Done := make(chan error, 1)
	go func() {
		_, err := s1.Exec(`UPDATE lockt SET v = v + 10 WHERE id = 2`)
		s1Done <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		db.locks.mu.Lock()
		_, waiting := db.locks.waits[s1.ownerID]
		db.locks.mu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("s1 never registered a row-lock wait")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// s2 now requests s1's row-1 lock: wait-for graph cycle -> deadlock victim.
	_, err = s2.Exec(`UPDATE lockt SET v = v + 100 WHERE id = 1`)
	if !errors.Is(err, ErrDeadlock) {
		t.Fatalf("expected deadlock, got %v", err)
	}
	// Deadlock victim (s2) is rolled back, releasing row 2 so s1 proceeds.
	select {
	case err := <-s1Done:
		if err != nil {
			t.Fatalf("s1 retry after deadlock victim rollback: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("s1 did not proceed after deadlock rollback")
	}
	if _, err := s1.Exec(`COMMIT`); err != nil {
		t.Fatalf("s1 commit: %v", err)
	}
	if got := mustQueryOne(t, db, `SELECT v FROM lockt WHERE id = 1`); got != int64(11) {
		t.Fatalf("row 1 v=%v want 11 (s2 rolled back)", got)
	}
	if got := mustQueryOne(t, db, `SELECT v FROM lockt WHERE id = 2`); got != int64(30) {
		t.Fatalf("row 2 v=%v want 30 (s1 saw s2 rollback)", got)
	}
}

func TestConcurrentWriterWaitsThenAppliesFreshValue(t *testing.T) {
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, `CREATE TABLE w (id BIGINT PRIMARY KEY, v INT)`)
	mustExec(t, db, `INSERT INTO w VALUES (1, 5)`)

	s1 := db.NewSession()
	s2 := db.NewSession()
	if _, err := s1.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec(`UPDATE w SET v = v + 1 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		if _, err := s2.Exec(`BEGIN`); err != nil {
			done <- err
			return
		}
		if _, err := s2.Exec(`UPDATE w SET v = v + 1 WHERE id = 1`); err != nil {
			done <- err
			return
		}
		_, err := s2.Exec(`COMMIT`)
		done <- err
	}()
	time.Sleep(80 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("second writer finished before lock holder committed (err=%v)", err)
	default:
	}
	if _, err := s1.Exec(`COMMIT`); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("second writer: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("second writer did not wake up")
	}
	if got := mustQueryOne(t, db, `SELECT v FROM w WHERE id = 1`); got != int64(7) {
		t.Fatalf("v=%v want 7", got)
	}
}

func TestPersistedMVCCHistoryAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE histt (id BIGINT PRIMARY KEY, v INT)`)
	mustExec(t, db, `INSERT INTO histt VALUES (1, 10)`)
	v1 := db.SnapshotVersion()
	mustExec(t, db, `UPDATE histt SET v = 20 WHERE id = 1`)
	v2 := db.SnapshotVersion()
	if v1 >= v2 {
		t.Fatalf("versions did not advance: v1=%d v2=%d", v1, v2)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if db2.SnapshotVersion() < v2 {
		t.Fatalf("persisted version=%d want >= %d", db2.SnapshotVersion(), v2)
	}
	rs, err := db2.SnapshotAtVersion(v1, `SELECT v FROM histt WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.Rows) != 1 || rs.Rows[0][0] != int64(10) {
		t.Fatalf("persisted snapshot at v1=%d got %v want 10", v1, rs.Rows)
	}
	rs, err = db2.SnapshotAtVersion(v2, `SELECT v FROM histt WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.Rows) != 1 || rs.Rows[0][0] != int64(20) {
		t.Fatalf("persisted snapshot at v2=%d got %v want 20", v2, rs.Rows)
	}
}

func copyDBDirForCrash(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		in, err := os.Open(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		out, err := os.Create(filepath.Join(dst, e.Name()))
		if err != nil {
			in.Close()
			t.Fatal(err)
		}
		if _, err := io.Copy(out, in); err != nil {
			t.Fatal(err)
		}
		_ = out.Sync()
		out.Close()
		in.Close()
	}
	return dst
}

func TestCrashAtomicMultiStatementTransaction(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE crash (id BIGINT PRIMARY KEY, v INT)`)
	mustExec(t, db, `INSERT INTO crash VALUES (1, 1), (2, 2)`)

	// An uncommitted multi-statement transaction is applied to .fdb by the
	// running statements; a crash snapshot must revert it via WAL undo frames.
	s := db.NewSession()
	if _, err := s.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(`UPDATE crash SET v = 111 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(`INSERT INTO crash VALUES (3, 3)`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(`UPDATE crash SET v = 222 WHERE id = 2`); err != nil {
		t.Fatal(err)
	}
	crashDir := copyDBDirForCrash(t, dir)
	db2, err := Open(crashDir)
	if err != nil {
		t.Fatal(err)
	}
	if got := mustQueryOne(t, db2, `SELECT v FROM crash WHERE id = 1`); got != int64(1) {
		t.Fatalf("uncommitted update survived crash: v=%v want 1", got)
	}
	if got := mustQueryOne(t, db2, `SELECT v FROM crash WHERE id = 2`); got != int64(2) {
		t.Fatalf("uncommitted update survived crash: v=%v want 2", got)
	}
	if got := mustQueryOne(t, db2, `SELECT COUNT(*) FROM crash`); got != int64(2) {
		t.Fatalf("uncommitted insert survived crash: count=%v want 2", got)
	}
	db2.Close()

	// Committed multi-statement transaction must survive a crash snapshot.
	if _, err := s.Exec(`COMMIT`); err != nil {
		t.Fatal(err)
	}
	crashDir2 := copyDBDirForCrash(t, dir)
	db3, err := Open(crashDir2)
	if err != nil {
		t.Fatal(err)
	}
	defer db3.Close()
	if got := mustQueryOne(t, db3, `SELECT v FROM crash WHERE id = 1`); got != int64(111) {
		t.Fatalf("committed update lost: v=%v want 111", got)
	}
	if got := mustQueryOne(t, db3, `SELECT v FROM crash WHERE id = 2`); got != int64(222) {
		t.Fatalf("committed update lost: v=%v want 222", got)
	}
	if got := mustQueryOne(t, db3, `SELECT v FROM crash WHERE id = 3`); got != int64(3) {
		t.Fatalf("committed insert lost: v=%v want 3", got)
	}
	db.Close()
}

func TestGroupCommitIgnoresWritersToOtherWALs(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE first_wal (id BIGINT PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE second_wal (id BIGINT PRIMARY KEY)`)
	other := db.tables["second_wal"]
	other.applyMu.Lock()
	done := make(chan error, 1)
	go func() {
		_, err := db.NewSession().Exec(`INSERT INTO second_wal VALUES (1)`)
		done <- err
	}()
	deadline := time.Now().Add(3 * time.Second)
	for other.walWriters.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	started := other.walWriters.Load() != 0
	before := db.WritePathCounters()
	_, err := db.Exec(`INSERT INTO first_wal VALUES (1)`)
	after := db.WritePathCounters()
	other.applyMu.Unlock()
	if otherErr := <-done; otherErr != nil {
		t.Fatal(otherErr)
	}
	if !started || err != nil {
		t.Fatalf("expected concurrent writers on independent tables, started=%t err=%v", started, err)
	}
	if after.WALGraceWaits != before.WALGraceWaits || after.WALSyncCalls-before.WALSyncCalls != 1 {
		t.Fatalf("independent WAL should sync once without a grace wait, got syncs=%d waits=%d",
			after.WALSyncCalls-before.WALSyncCalls, after.WALGraceWaits-before.WALGraceWaits)
	}
}

func TestGroupCommitCoalescesConcurrentSyncWaiters(t *testing.T) {
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, `CREATE TABLE gc (id BIGINT PRIMARY KEY, v INT)`)
	tbl := db.tables["gc"]
	if tbl == nil {
		t.Fatal("missing table")
	}
	// Concurrent autocommit writes exercise the deferred group-sync path.
	const writers = 8
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			s := db.NewSession()
			_, err := s.Exec(`INSERT INTO gc VALUES (?, ?)`, w+1, w)
			errs <- err
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent insert: %v", err)
		}
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM gc`); got != int64(writers) {
		t.Fatalf("count=%v want %d", got, writers)
	}

	// Direct barrier test: append an unsynced WAL record, then have many
	// waiters block on the same offset; the leader fsyncs once for the group.
	row, err := tbl.ReadRow(0)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := tbl.Begin()
	if err != nil {
		t.Fatal(err)
	}
	tx.deferSync = true
	if err := tx.Put(0, row); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	end := tx.end
	before := tbl.syncCalls.Load()
	// Hold the sync coordinator briefly so all waiters queue behind one leader.
	tbl.syncMu.Lock()
	var wg2 sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg2.Add(1)
		go func() {
			defer wg2.Done()
			if err := tbl.WaitSyncedBytes(end); err != nil {
				t.Errorf("wait synced: %v", err)
			}
		}()
	}
	time.Sleep(30 * time.Millisecond)
	tbl.syncMu.Unlock()
	wg2.Wait()
	if calls := tbl.syncCalls.Load() - before; calls != 1 {
		t.Fatalf("group commit fsync calls=%d want 1", calls)
	}
}

func TestWALCompressionRoundTripAndRecovery(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	db.SetWALCompression(true)
	mustExec(t, db, `CREATE TABLE cz (id BIGINT PRIMARY KEY, pad CHAR(128))`)
	pad := strings.Repeat("abcd", 32)
	mustExec(t, db, `INSERT INTO cz VALUES (1, ?)`, pad)
	mustExec(t, db, `INSERT INTO cz VALUES (2, ?)`, pad)

	// WAL should contain at least one compressed row frame.
	walBytes, err := os.ReadFile(db.tables["cz"].walPath)
	if err != nil {
		t.Fatal(err)
	}
	off := 0
	foundCompressed := false
	for off < len(walBytes) {
		fr, next, derr := decodeWalFrame(walBytes, off)
		if derr != nil {
			break
		}
		if fr.Type == walRowCompressed {
			foundCompressed = true
			break
		}
		off = next
	}
	if !foundCompressed {
		t.Fatal("expected compressed WAL row frame")
	}
	crashDir := copyDBDirForCrash(t, dir)
	db2, err := Open(crashDir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if got := mustQueryOne(t, db2, `SELECT pad FROM cz WHERE id = 2`); got != pad {
		t.Fatalf("compressed WAL row mismatch: got %q", got)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db3, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db3.Close()
	if got := mustQueryOne(t, db3, `SELECT COUNT(*) FROM cz`); got != int64(2) {
		t.Fatalf("count after compressed reopen=%v", got)
	}
}
