package mkddb

import (
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func soakDurationEnv(name string, def time.Duration) time.Duration {
	if v := os.Getenv(name); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err == nil {
			if f <= 0 {
				return 0
			}
			return time.Duration(f * float64(time.Second))
		}
	}
	return def
}

func soakIntEnv(name string, def int) int {
	if v := os.Getenv(name); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

// TestSoakConcurrentTxnReopenCertification runs concurrent committed and
// rolled-back transactions, then reopens the database and verifies that only
// committed rows persisted. Increase MKDB_SOAK_SECONDS for longer runs.
func TestSoakConcurrentTxnReopenCertification(t *testing.T) {
	dur := soakDurationEnv("MKDB_SOAK_SECONDS", 300*time.Millisecond)
	if dur == 0 {
		t.Skip("MKDB_SOAK_SECONDS=0")
	}
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE soak_rows (id BIGINT PRIMARY KEY, worker INT, committed INT)`)
	const workers = 4
	var nextID atomic.Int64
	var committed atomic.Int64
	deadline := time.Now().Add(dur)
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			sess := db.NewSession()
			iter := 0
			for time.Now().Before(deadline) {
				id := nextID.Add(1)
				iter++
				if iter%4 == 0 {
					if _, err := sess.Exec(`BEGIN`); err != nil {
						errCh <- err
						return
					}
					if _, err := sess.Exec(`INSERT INTO soak_rows VALUES (?, ?, 0)`, id, w); err != nil {
						_, _ = sess.Exec(`ROLLBACK`)
						errCh <- err
						return
					}
					if _, err := sess.Exec(`ROLLBACK`); err != nil {
						errCh <- err
						return
					}
					continue
				}
				if _, err := sess.Exec(`BEGIN`); err != nil {
					errCh <- err
					return
				}
				if _, err := sess.Exec(`INSERT INTO soak_rows VALUES (?, ?, 1)`, id, w); err != nil {
					_, _ = sess.Exec(`ROLLBACK`)
					errCh <- err
					return
				}
				if _, err := sess.Exec(`COMMIT`); err != nil {
					errCh <- err
					return
				}
				committed.Add(1)
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("soak worker error: %v", err)
	}
	wantCommitted := committed.Load()
	if wantCommitted == 0 {
		t.Fatal("soak produced no committed transactions")
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	if got := mustQueryOne(t, db2, `SELECT COUNT(*) FROM soak_rows`); got != wantCommitted {
		t.Fatalf("persisted rows=%v want committed=%d", got, wantCommitted)
	}
	if got := mustQueryOne(t, db2, `SELECT COUNT(*) FROM soak_rows WHERE committed = 0`); got != int64(0) {
		t.Fatalf("rolled-back rows persisted: %v", got)
	}
	if got := mustQueryOne(t, db2, `SELECT COUNT(*) FROM soak_rows WHERE committed = 1`); got != wantCommitted {
		t.Fatalf("committed rows=%v want %d", got, wantCommitted)
	}
}

// TestCrashSnapshotSoak snapshots the data directory mid-transaction over
// several cycles and verifies every reopened snapshot reflects only the last
// committed state. Increase MKDB_CRASH_SOAK_ITERS for longer runs.
func TestCrashSnapshotSoak(t *testing.T) {
	iters := soakIntEnv("MKDB_CRASH_SOAK_ITERS", 6)
	if iters <= 0 {
		t.Skip("MKDB_CRASH_SOAK_ITERS=0")
	}
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE crash_soak (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	expected := map[int64]int64{}
	for i := int64(1); i <= 10; i++ {
		mustExec(t, db, `INSERT INTO crash_soak VALUES (?, ?)`, i, i*10)
		expected[i] = i * 10
	}
	for cycle := 0; cycle < iters; cycle++ {
		sess := db.NewSession()
		if _, err := sess.Exec(`BEGIN`); err != nil {
			t.Fatalf("cycle %d begin: %v", cycle, err)
		}
		// Apply multiple mutations inside the transaction, then snapshot the
		// data directory before commit to simulate a crash.
		id := int64(100 + cycle)
		if _, err := sess.Exec(`INSERT INTO crash_soak VALUES (?, ?)`, id, cycle); err != nil {
			t.Fatalf("cycle %d insert: %v", cycle, err)
		}
		if _, err := sess.Exec(`UPDATE crash_soak SET v = ? WHERE id = 1`, 1000+cycle); err != nil {
			t.Fatalf("cycle %d update: %v", cycle, err)
		}
		crashDir := copyDBDirForCrash(t, dir)
		snap, err := Open(crashDir)
		if err != nil {
			t.Fatalf("cycle %d open crash snapshot: %v", cycle, err)
		}
		if got := mustQueryOne(t, snap, `SELECT COUNT(*) FROM crash_soak`); got != int64(len(expected)) {
			snap.Close()
			t.Fatalf("cycle %d crash snapshot count=%v want %d", cycle, got, len(expected))
		}
		if got := mustQueryOne(t, snap, `SELECT v FROM crash_soak WHERE id = 1`); got != expected[1] {
			snap.Close()
			t.Fatalf("cycle %d crash snapshot updated uncommitted v=%v want %d", cycle, got, expected[1])
		}
		if rs := testQuery(t, snap, `SELECT COUNT(*) FROM crash_soak WHERE id = ?`, id); asI64(t, rs.Rows[0][0]) != int64(0) {
			snap.Close()
			t.Fatalf("cycle %d crash snapshot contains uncommitted insert", cycle)
		}
		if err := snap.Close(); err != nil {
			t.Fatalf("cycle %d close snapshot: %v", cycle, err)
		}
		if cycle%2 == 0 {
			if _, err := sess.Exec(`COMMIT`); err != nil {
				t.Fatalf("cycle %d commit: %v", cycle, err)
			}
			expected[id] = int64(cycle)
			expected[1] = int64(1000 + cycle)
		} else {
			if _, err := sess.Exec(`ROLLBACK`); err != nil {
				t.Fatalf("cycle %d rollback: %v", cycle, err)
			}
		}
		if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM crash_soak`); got != int64(len(expected)) {
			t.Fatalf("cycle %d live count=%v want %d", cycle, got, len(expected))
		}
		for id, wantV := range expected {
			rs := testQuery(t, db, `SELECT v FROM crash_soak WHERE id = ?`, id)
			if got := asI64(t, rs.Rows[0][0]); got != wantV {
				t.Fatalf("cycle %d row %d v=%v want %d", cycle, id, got, wantV)
			}
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("final close: %v", err)
	}
	final, err := Open(dir)
	if err != nil {
		t.Fatalf("final reopen: %v", err)
	}
	defer final.Close()
	if got := mustQueryOne(t, final, `SELECT COUNT(*) FROM crash_soak`); got != int64(len(expected)) {
		t.Fatalf("final reopen count=%v want %d", got, len(expected))
	}
}
