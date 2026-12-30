package mkddb

import (
	"context"
	"sync"
	"testing"
)

func TestPlanCacheHitsAndInvalidation(t *testing.T) {
	db := testDB(t)
	db.SetQueryResultCacheLimit(0)
	testExec(t, db, `CREATE TABLE pcache (id BIGINT PRIMARY KEY, v INT NOT NULL, w INT NOT NULL)`)
	for i := 1; i <= 20; i++ {
		testExec(t, db, `INSERT INTO pcache VALUES (?, ?, ?)`, i, i%2, i)
	}
	testExec(t, db, `CREATE INDEX idx_pcache_v ON pcache(v)`)

	before := db.ExecutionCounters()
	rs := testQuery(t, db, `SELECT id FROM pcache WHERE v = 1 ORDER BY id`)
	if len(rs.Rows) != 10 {
		t.Fatalf("first query rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM pcache WHERE v = 1 ORDER BY id`)
	if len(rs.Rows) != 10 {
		t.Fatalf("second query rows=%v", rs.Rows)
	}
	after := db.ExecutionCounters()
	if after.PlanCacheHits-before.PlanCacheHits < 1 || after.PlanCacheMisses-before.PlanCacheMisses < 1 {
		t.Fatalf("plan cache should miss then hit: before=%+v after=%+v", before, after)
	}
	// ANALYZE refreshes stats -> stats generation invalidates cached plan.
	testExec(t, db, `ANALYZE TABLE pcache`)
	before = db.ExecutionCounters()
	_ = testQuery(t, db, `SELECT id FROM pcache WHERE v = 1 ORDER BY id`)
	after = db.ExecutionCounters()
	if after.PlanCacheMisses <= before.PlanCacheMisses {
		t.Fatalf("ANALYZE did not invalidate plan cache: before=%+v after=%+v", before, after)
	}
	// DDL schema generation invalidates cached plan.
	before = db.ExecutionCounters()
	_ = testQuery(t, db, `SELECT id FROM pcache WHERE v = 1 ORDER BY id`)
	after = db.ExecutionCounters()
	if after.PlanCacheHits <= before.PlanCacheHits {
		t.Fatalf("expected plan cache hit after ANALYZE miss: before=%+v after=%+v", before, after)
	}
	testExec(t, db, `ALTER TABLE pcache ADD COLUMN z INT NOT NULL DEFAULT 0`)
	before = db.ExecutionCounters()
	rs = testQuery(t, db, `SELECT id FROM pcache WHERE v = 1 ORDER BY id`)
	after = db.ExecutionCounters()
	if len(rs.Rows) != 10 || after.PlanCacheMisses <= before.PlanCacheMisses {
		t.Fatalf("DDL did not invalidate plan cache: rows=%v before=%+v after=%+v", rs.Rows, before, after)
	}

	// Parameter-dependent selectivity with stats must re-evaluate the plan and
	// never reuse baked parameter constants.
	before = db.ExecutionCounters()
	rs1, err := db.Query(`SELECT id FROM pcache WHERE w >= ? ORDER BY id`, 1)
	if err != nil {
		t.Fatal(err)
	}
	rs2, err := db.Query(`SELECT id FROM pcache WHERE w >= ? ORDER BY id`, 19)
	if err != nil {
		t.Fatal(err)
	}
	after = db.ExecutionCounters()
	if len(rs1.Rows) != 20 || len(rs2.Rows) != 2 {
		t.Fatalf("parameterized results=%d,%d", len(rs1.Rows), len(rs2.Rows))
	}
	if after.PlanCacheHits != before.PlanCacheHits || after.PlanCacheMisses-before.PlanCacheMisses < 2 {
		t.Fatalf("parameterized stats query should not reuse cached estimate: before=%+v after=%+v", before, after)
	}
}

func TestPinnedSnapshotViewIsLightweightAndConsistent(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE psa (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	testExec(t, db, `CREATE TABLE psb (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	for i := 1; i <= 20; i++ {
		testExec(t, db, `INSERT INTO psa VALUES (?, ?)`, i, i)
		testExec(t, db, `INSERT INTO psb VALUES (?, ?)`, i, i)
	}
	// Pin the current version and query only one of the two tables.
	db.mu.RLock()
	snap := db.pinnedSnapshotViewLocked(db.versionSnapshot())
	st, err := db.ParseCached(`SELECT COUNT(*) FROM psa WHERE v > 0`)
	if err != nil {
		db.mu.RUnlock()
		t.Fatal(err)
	}
	rs, err := snap.QueryStatementContext(context.Background(), st, `SELECT COUNT(*) FROM psa WHERE v > 0`)
	db.mu.RUnlock()
	if err != nil {
		t.Fatal(err)
	}
	if asI64(t, rs.Rows[0][0]) != 20 {
		t.Fatalf("pinned snapshot count=%v", rs.Rows)
	}
	if _, touched := snap.pinTables["psb"]; touched {
		t.Fatalf("pinned snapshot should lazily wrap only scanned tables, got %v", len(snap.pinTables))
	}
	if _, touched := snap.pinTables["psa"]; !touched {
		t.Fatalf("expected psa snapshot wrapper")
	}
	// The catalog/table maps are shared, not cloned.
	if len(snap.tables) != len(db.tables) {
		t.Fatalf("tables map not shared")
	}
	snap.ReleaseSnapshot()

	// Concurrent writes/DDL while pinned snapshot reads run (exercises MVCC and
	// DDL locking; run under -race as well).
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 21; i <= 70; i++ {
			if _, err := db.Exec(`INSERT INTO psa VALUES (?, ?)`, i, i); err != nil {
				t.Errorf("concurrent insert: %v", err)
				return
			}
		}
		close(stop)
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		st, _ := db.ParseCached(`SELECT COUNT(*) FROM psa WHERE v > 0`)
		sql := `SELECT COUNT(*) FROM psa WHERE v > 0`
		for {
			select {
			case <-stop:
				return
			default:
			}
			rs, err := db.SnapshotQueryCurrent(context.Background(), st, sql)
			if err != nil {
				t.Errorf("snapshot query: %v", err)
				return
			}
			n := asI64(t, rs.Rows[0][0])
			if n < 20 || n > 70 {
				t.Errorf("snapshot count out of range: %d", n)
				return
			}
		}
	}()
	// DDL on an unrelated table concurrently with snapshot reads/writes.
	if _, err := db.Exec(`ALTER TABLE psb ADD COLUMN z INT NOT NULL DEFAULT 0`); err != nil {
		t.Fatalf("concurrent DDL: %v", err)
	}
	wg.Wait()

	// Wire-style SnapshotQueryCurrent returns the committed state at capture.
	testExec(t, db, `INSERT INTO psb (id, v) VALUES (71, 71)`)
	rs, err = db.QuerySnapshot(`SELECT COUNT(*) FROM psb`)
	if err != nil || asI64(t, rs.Rows[0][0]) != 21 {
		t.Fatalf("QuerySnapshot count=%v err=%v", rs, err)
	}
}

func TestPinnedSnapshotSharesSecondaryIndexCacheByVersion(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE psc (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	for i := 1; i <= 100; i++ {
		testExec(t, db, `INSERT INTO psc VALUES (?, ?)`, i, i%10)
	}
	testExec(t, db, `CREATE INDEX idx_psc_v ON psc(v)`)
	st, err := db.ParseCached(`SELECT id FROM psc WHERE v = 3 ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	sql := `SELECT id FROM psc WHERE v = 3 ORDER BY id`
	before := db.ExecutionCounters()
	rs, err := db.SnapshotQueryCurrent(context.Background(), st, sql)
	if err != nil || len(rs.Rows) != 10 {
		t.Fatalf("first pinned read rows=%v err=%v", rs, err)
	}
	mid := db.ExecutionCounters()
	rs, err = db.SnapshotQueryCurrent(context.Background(), st, sql)
	if err != nil || len(rs.Rows) != 10 {
		t.Fatalf("second pinned read rows=%v err=%v", rs, err)
	}
	after := db.ExecutionCounters()
	if mid.IndexBaseBuilds-before.IndexBaseBuilds > 1 {
		t.Fatalf("unexpected first pinned index build count: %+v", mid)
	}
	if after.IndexBaseBuilds != mid.IndexBaseBuilds {
		t.Fatalf("pinned snapshot rebuilt secondary index across reads: before=%d mid=%d after=%d",
			before.IndexBaseBuilds, mid.IndexBaseBuilds, after.IndexBaseBuilds)
	}
	if after.PlanCacheHits <= mid.PlanCacheHits {
		t.Fatalf("expected plan cache hit on repeated pinned query: mid=%+v after=%+v", mid, after)
	}
	// A committed write invalidates by version/sequence and the next snapshot
	// still sees only the new committed state.
	testExec(t, db, `UPDATE psc SET v = 3 WHERE id = 1`)
	testExec(t, db, `UPDATE psc SET v = 4 WHERE id = 2`)
	rs, err = db.SnapshotQueryCurrent(context.Background(), st, sql)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.Rows) != 11 {
		t.Fatalf("post-write pinned rows=%v", rs.Rows)
	}
}
