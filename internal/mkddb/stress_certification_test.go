package mkddb

import (
	"sync"
	"testing"
)

func TestConcurrentWritersStress(t *testing.T) {
	db := testDB(t)
	mustExec(t, db, `CREATE TABLE stress_rows (id BIGINT PRIMARY KEY, worker INT NOT NULL, v INT NOT NULL)`)
	const workers = 4
	const perWorker = 40
	var wg sync.WaitGroup
	errc := make(chan error, workers+2)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			sess := db.NewSession()
			if _, err := sess.Exec(`START TRANSACTION`); err != nil {
				errc <- err
				return
			}
			for i := 0; i < perWorker; i++ {
				id := w*1000 + i + 1
				if _, err := sess.Exec(`INSERT INTO stress_rows VALUES (?, ?, ?)`, id, w, i); err != nil {
					_, _ = sess.Exec(`ROLLBACK`)
					errc <- err
					return
				}
			}
			if _, err := sess.Exec(`COMMIT`); err != nil {
				errc <- err
			}
		}(w)
	}
	// Concurrent readers while writers commit.
	stop := make(chan struct{})
	var rwg sync.WaitGroup
	rwg.Add(1)
	go func() {
		defer rwg.Done()
		sess := db.NewSession()
		for {
			select {
			case <-stop:
				return
			default:
				rs, err := sess.Query(`SELECT COUNT(*) FROM stress_rows WHERE v >= 0`)
				if err != nil {
					errc <- err
					return
				}
				if len(rs.Rows) != 1 {
					errc <- errRoutineNotFound
					return
				}
			}
		}
	}()
	wg.Wait()
	close(stop)
	rwg.Wait()
	close(errc)
	for err := range errc {
		t.Fatalf("concurrent stress error: %v", err)
	}
	rs := testQuery(t, db, `SELECT COUNT(*), SUM(v) FROM stress_rows`)
	if asI64(t, rs.Rows[0][0]) != int64(workers*perWorker) {
		t.Fatalf("count=%v", rs.Rows)
	}
	wantSum := int64(0)
	for w := 0; w < workers; w++ {
		for i := 0; i < perWorker; i++ {
			wantSum += int64(i)
		}
	}
	if asI64(t, rs.Rows[0][1]) != wantSum {
		t.Fatalf("sum=%v want=%d", rs.Rows, wantSum)
	}
	// Reopen from disk and verify all rows survived cleanly.
	dir := db.Dir()
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	rs = testQuery(t, db2, `SELECT COUNT(*), SUM(v) FROM stress_rows`)
	if asI64(t, rs.Rows[0][0]) != int64(workers*perWorker) || asI64(t, rs.Rows[0][1]) != wantSum {
		t.Fatalf("after reopen=%v", rs.Rows)
	}
}

func TestCrashRecoveryReopenLoop(t *testing.T) {
	dir := t.TempDir()
	for cycle := 0; cycle < 6; cycle++ {
		db, err := Open(dir)
		if err != nil {
			t.Fatalf("open cycle %d: %v", cycle, err)
		}
		if cycle == 0 {
			mustExec(t, db, `CREATE TABLE loop_t (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
		}
		for i := 1; i <= 20; i++ {
			id := int64(cycle*20 + i)
			mustExec(t, db, `INSERT INTO loop_t VALUES (?, ?)`, id, cycle)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("close cycle %d: %v", cycle, err)
		}
		db2, err := Open(dir)
		if err != nil {
			t.Fatalf("verify open cycle %d: %v", cycle, err)
		}
		rs := testQuery(t, db2, `SELECT COUNT(*) FROM loop_t`)
		if asI64(t, rs.Rows[0][0]) != int64((cycle+1)*20) {
			db2.Close()
			t.Fatalf("cycle %d count=%v", cycle, rs.Rows)
		}
		if err := db2.Close(); err != nil {
			t.Fatalf("verify close cycle %d: %v", cycle, err)
		}
	}
}
