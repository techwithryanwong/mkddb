package mkddb

import (
	"fmt"
	"sync"
	"testing"
)

func TestMVCCSnapshotIsolation(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE snap_t (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO snap_t VALUES (1, 10), (2, 20)`)
	v0 := db.SnapshotVersion()
	snap := db.SnapshotView(v0)
	if _, err := snap.Exec(`UPDATE snap_t SET v = 999 WHERE id = 1`); err == nil {
		t.Fatal("snapshot view must reject writes")
	}

	testExec(t, db, `UPDATE snap_t SET v = 11 WHERE id = 1`)
	testExec(t, db, `DELETE FROM snap_t WHERE id = 2`)
	testExec(t, db, `INSERT INTO snap_t VALUES (3, 30)`)

	rs, err := snap.Query(`SELECT id, v FROM snap_t ORDER BY id`)
	if err != nil {
		t.Fatalf("snapshot query: %v", err)
	}
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 1 || asI64(t, cell(t, rs, 0, 1)) != 10 ||
		asI64(t, cell(t, rs, 1, 0)) != 2 || asI64(t, cell(t, rs, 1, 1)) != 20 {
		t.Fatalf("snapshot rows=%v want [(1,10),(2,20)]", rs.Rows)
	}
	// A snapshot at the version right after the UPDATE sees the updated row and
	// the still-live deleted row, but not the later inserted row.
	vAfterUpdate := v0 + 1
	rs2, err := db.SnapshotAtVersion(vAfterUpdate, `SELECT id, v FROM snap_t ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs2.Rows) != 2 || asI64(t, cell(t, rs2, 0, 1)) != 11 || asI64(t, cell(t, rs2, 1, 0)) != 2 {
		t.Fatalf("mid snapshot rows=%v", rs2.Rows)
	}
	latest, err := db.Query(`SELECT id, v FROM snap_t ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	if len(latest.Rows) != 2 || asI64(t, cell(t, latest, 0, 0)) != 1 || asI64(t, cell(t, latest, 0, 1)) != 11 ||
		asI64(t, cell(t, latest, 1, 0)) != 3 || asI64(t, cell(t, latest, 1, 1)) != 30 {
		t.Fatalf("latest rows=%v", latest.Rows)
	}
	ver, err := db.SnapshotRowVersion("snap_t", 0)
	if err != nil || ver == 0 {
		t.Fatalf("row version=%d err=%v", ver, err)
	}
}

func TestMVCCConcurrentSnapshotReadDuringWrites(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE conc (id BIGINT PRIMARY KEY, val INT)`)
	testExec(t, db, `INSERT INTO conc VALUES (1, 0)`)
	v0 := db.SnapshotVersion()
	snap := db.SnapshotView(v0)
	const n = 200
	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 1; i <= n; i++ {
			if _, err := db.Exec(fmt.Sprintf(`UPDATE conc SET val = %d WHERE id = 1`, i)); err != nil {
				errCh <- fmt.Errorf("writer %d: %w", i, err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < n; i++ {
			rs, err := snap.Query(`SELECT val FROM conc WHERE id = 1`)
			if err != nil {
				errCh <- fmt.Errorf("snapshot reader: %w", err)
				return
			}
			if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 0 {
				errCh <- fmt.Errorf("snapshot observed non-initial value: %v", rs.Rows)
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	latest, err := db.Query(`SELECT val FROM conc WHERE id = 1`)
	if err != nil || len(latest.Rows) != 1 || asI64(t, latest.Rows[0][0]) != n {
		t.Fatalf("latest=%v err=%v", latest, err)
	}
	again, err := snap.Query(`SELECT val FROM conc WHERE id = 1`)
	if err != nil || asI64(t, again.Rows[0][0]) != 0 {
		t.Fatalf("old snapshot changed after writes: %v err=%v", again, err)
	}
}

func TestMVCCSnapshotHistoryPruning(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE mvcc_gc (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO mvcc_gc VALUES (1, 0)`)
	v1 := db.SnapshotVersion()
	snap1 := db.SnapshotView(v1)
	testExec(t, db, `UPDATE mvcc_gc SET v = 1 WHERE id = 1`)
	v2 := db.SnapshotVersion()
	snap2 := db.SnapshotView(v2)
	testExec(t, db, `UPDATE mvcc_gc SET v = 2 WHERE id = 1`)
	if ver, err := db.SnapshotRowVersion("mvcc_gc", 0); err != nil || ver == 0 {
		t.Fatalf("expected history before prune: ver=%d err=%v", ver, err)
	}
	// Releasing snap1 with snap2 still active prunes entries <= v2 but must keep
	// the pre-image recorded at the later version (needed by snap2).
	snap1.ReleaseSnapshot()
	rs, err := snap2.Query(`SELECT v FROM mvcc_gc WHERE id = 1`)
	if err != nil || len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 1 {
		t.Fatalf("snap2 after snap1 release rows=%v err=%v", rs, err)
	}
	if ver, _ := db.SnapshotRowVersion("mvcc_gc", 0); ver == 0 {
		t.Fatal("prune removed history still needed by active snapshot")
	}
	// Releasing the last snapshot prunes all history <= current committed version.
	snap2.ReleaseSnapshot()
	if ver, _ := db.SnapshotRowVersion("mvcc_gc", 0); ver != 0 {
		t.Fatalf("expected history GC after releasing last snapshot, ver=%d", ver)
	}
	latest, err := db.Query(`SELECT v FROM mvcc_gc WHERE id = 1`)
	if err != nil || asI64(t, latest.Rows[0][0]) != 2 {
		t.Fatalf("latest after prune=%v err=%v", latest, err)
	}
	// New writes still record history and snapshots remain functional.
	testExec(t, db, `UPDATE mvcc_gc SET v = 3 WHERE id = 1`)
	vAfter := db.SnapshotVersion()
	rs, err = db.SnapshotAtVersion(vAfter-1, `SELECT v FROM mvcc_gc WHERE id = 1`)
	if err != nil || asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("snapshot after new history rows=%v err=%v", rs, err)
	}
}
