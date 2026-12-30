package mkddb

import (
	"bytes"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"
)

func ihashQ(table, k string) string {
	return "SELECT id, k, tag FROM " + table + " WHERE k = " + k + " ORDER BY id, k, tag"
}

func ihashRangeQ(table, lo, hi string) string {
	return "SELECT id, k, tag FROM " + table + " WHERE k BETWEEN " + lo + " AND " + hi + " ORDER BY k, id"
}

func ihashCoveringQ(table, k string) string {
	return "SELECT k FROM " + table + " WHERE k = " + k + " ORDER BY k"
}

func ihashOracleEq(t *testing.T, db *DB, k int64) [][]any {
	t.Helper()
	// (k * 1) deliberately prevents secondary-index planning so this is a
	// full-scan oracle.
	rs := testQuery(t, db, fmt.Sprintf(`SELECT id, k, tag FROM inc2 WHERE (k * 1) = %d ORDER BY id`, k))
	return rs.Rows
}

func itoa64(n int64) string {
	return fmt.Sprintf("%d", n)
}

func assertIndexParity(t *testing.T, db *DB, k int64) {
	t.Helper()
	got := testQuery(t, db, ihashQ("inc", itoa64(k))).Rows
	want := ihashOracleEq(t, db, k)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("indexed lookup k=%d mismatch: got %v want %v", k, got, want)
	}
	// Covering scan parity (numeric index-only projection).
	gotCov := testQuery(t, db, ihashCoveringQ("inc", itoa64(k))).Rows
	wantCov := testQuery(t, db, fmt.Sprintf(`SELECT k FROM inc2 WHERE (k * 1) = %d ORDER BY k`, k)).Rows
	if !reflect.DeepEqual(gotCov, wantCov) {
		t.Fatalf("covering lookup k=%d mismatch: got %v want %v", k, gotCov, wantCov)
	}
}

func TestIncrementalSecondaryIndexReadAfterWriteParity(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE inc (id BIGINT PRIMARY KEY, k INT NOT NULL, tag VARCHAR(12) NOT NULL, KEY idx_inc_k (k), KEY idx_inc_kt (k, tag))`)
	testExec(t, db, `CREATE TABLE inc2 (id BIGINT PRIMARY KEY, k INT NOT NULL, tag VARCHAR(12) NOT NULL)`)
	for i := 1; i <= 60; i++ {
		k := i % 6
		tag := "t0"
		if i%2 == 0 {
			tag = "t1"
		}
		testExec(t, db, `INSERT INTO inc VALUES (?, ?, ?)`, i, k, tag)
		testExec(t, db, `INSERT INTO inc2 VALUES (?, ?, ?)`, i, k, tag)
	}
	// Build the cached base indexes before writes begin.
	_ = testQuery(t, db, `SELECT id FROM inc WHERE k = 1 ORDER BY id`)
	_ = testQuery(t, db, `SELECT id FROM inc WHERE k = 1 AND tag = 't0' ORDER BY id`)
	before := db.ExecutionCounters()

	both := func(sql string, args ...any) Result {
		t.Helper()
		r1 := testExec(t, db, fmt.Sprintf(sql, "inc"), args...)
		r2 := testExec(t, db, fmt.Sprintf(sql, "inc2"), args...)
		if r1.RowsAffected != r2.RowsAffected {
			t.Fatalf("affected mismatch for %q: inc=%d inc2=%d", sql, r1.RowsAffected, r2.RowsAffected)
		}
		return r1
	}
	// INSERT
	both(`INSERT INTO %s VALUES (61, 2, 't2')`)
	assertIndexParity(t, db, 2)
	// UPDATE changing indexed key (moves row between keys)
	both(`UPDATE %s SET k = 4, tag = 't3' WHERE id = 2`)
	assertIndexParity(t, db, 2)
	assertIndexParity(t, db, 4)
	// UPDATE non-indexed column (delta should see same key)
	both(`UPDATE %s SET tag = 't4' WHERE id = 3`)
	assertIndexParity(t, db, 3)
	// DELETE
	both(`DELETE FROM %s WHERE id = 5`)
	assertIndexParity(t, db, 5)
	// INSERT IGNORE duplicate (no change)
	r := both(`INSERT IGNORE INTO %s VALUES (1, 1, 'dup')`)
	if r.RowsAffected != 0 {
		t.Fatalf("ignore duplicate affected=%d", r.RowsAffected)
	}
	assertIndexParity(t, db, 1)
	// ON DUPLICATE KEY UPDATE
	both(`INSERT INTO %s VALUES (6, 5, 'upserted') ON DUPLICATE KEY UPDATE k = 5, tag = 'upserted'`)
	assertIndexParity(t, db, 5)
	// REPLACE existing primary key with new indexed key
	both(`REPLACE INTO %s VALUES (7, 5, 'replaced')`)
	assertIndexParity(t, db, 5)
	// UPDATE moving a row into previously empty key, then DELETE and INSERT reuse.
	both(`UPDATE %s SET k = 9 WHERE id = 8`)
	assertIndexParity(t, db, 9)
	both(`DELETE FROM %s WHERE id = 8`)
	assertIndexParity(t, db, 9)

	// Range + index-order query parity against the full-scan oracle.
	gotRange := testQuery(t, db, ihashRangeQ("inc", "1", "4")).Rows
	wantRange := testQuery(t, db, `SELECT id, k, tag FROM inc2 WHERE (k * 1) BETWEEN 1 AND 4 ORDER BY k, id`).Rows
	if !reflect.DeepEqual(gotRange, wantRange) {
		t.Fatalf("range parity mismatch: got %v want %v", gotRange, wantRange)
	}
	gotOrder := testQuery(t, db, `SELECT k FROM inc ORDER BY k, id LIMIT 10`).Rows
	wantOrder := testQuery(t, db, `SELECT k FROM inc2 ORDER BY k, id LIMIT 10`).Rows
	if !reflect.DeepEqual(gotOrder, wantOrder) {
		t.Fatalf("index order parity mismatch: got %v want %v", gotOrder, wantOrder)
	}
	// Composite index equality parity.
	gotKT := testQuery(t, db, `SELECT id FROM inc WHERE k = 4 AND tag = 't3' ORDER BY id`).Rows
	wantKT := testQuery(t, db, `SELECT id FROM inc2 WHERE (k * 1) = 4 AND tag = 't3' ORDER BY id`).Rows
	if !reflect.DeepEqual(gotKT, wantKT) {
		t.Fatalf("composite equality mismatch: got %v want %v", gotKT, wantKT)
	}

	after := db.ExecutionCounters()
	if after.IndexBaseBuilds != before.IndexBaseBuilds {
		t.Fatalf("DML caused full index base rebuilds: before=%d after=%d", before.IndexBaseBuilds, after.IndexBaseBuilds)
	}
	if after.IndexCompactions != before.IndexCompactions {
		t.Fatalf("unexpected delta compaction during short DML sequence")
	}
	if after.IndexDeltaEntries <= before.IndexDeltaEntries {
		t.Fatalf("expected incremental delta entries to increase (before=%d after=%d)", before.IndexDeltaEntries, after.IndexDeltaEntries)
	}
}

func TestIncrementalSecondaryIndexTransactionRollbackAndSavepoint(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE inc (id BIGINT PRIMARY KEY, k INT NOT NULL, tag VARCHAR(12) NOT NULL, KEY idx_inc_k (k))`)
	testExec(t, db, `CREATE TABLE inc2 (id BIGINT PRIMARY KEY, k INT NOT NULL, tag VARCHAR(12) NOT NULL)`)
	for i := 1; i <= 30; i++ {
		testExec(t, db, `INSERT INTO inc VALUES (?, ?, 't')`, i, i%5)
		testExec(t, db, `INSERT INTO inc2 VALUES (?, ?, 't')`, i, i%5)
	}
	_ = testQuery(t, db, `SELECT id FROM inc WHERE k = 1 ORDER BY id`)

	execBoth := func(sql string, args ...any) {
		t.Helper()
		testExec(t, db, fmt.Sprintf(sql, "inc"), args...)
		testExec(t, db, fmt.Sprintf(sql, "inc2"), args...)
	}
	if err := db.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	execBoth(`INSERT INTO %s VALUES (?, 2, 'tx')`, 31)
	execBoth(`UPDATE %s SET k = 3 WHERE id = 1`)
	execBoth(`DELETE FROM %s WHERE id = 2`)
	if err := db.RollbackTransaction(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	for k := int64(0); k <= 4; k++ {
		assertIndexParity(t, db, k)
	}

	if err := db.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	execBoth(`INSERT INTO %s VALUES (?, 0, 'before-sp')`, 32)
	if _, err := db.Exec(`SAVEPOINT sp1`); err != nil {
		t.Fatal(err)
	}
	execBoth(`UPDATE %s SET k = 4 WHERE id = 3`)
	execBoth(`DELETE FROM %s WHERE id = 4`)
	execBoth(`INSERT INTO %s VALUES (?, 3, 'after-sp')`, 33)
	if _, err := db.Exec(`ROLLBACK TO SAVEPOINT sp1`); err != nil {
		t.Fatal(err)
	}
	execBoth(`UPDATE %s SET k = 0 WHERE id = 5`)
	if err := db.CommitTransaction(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	for k := int64(0); k <= 4; k++ {
		assertIndexParity(t, db, k)
	}
}

func TestIncrementalSecondaryIndexAlternatingWritesNoRebuild(t *testing.T) {
	db := testDB(t)
	db.SetAsyncWAL(time.Hour)
	defer db.SetAsyncWAL(0)
	testExec(t, db, `CREATE TABLE alt (id BIGINT PRIMARY KEY, k INT NOT NULL, tag VARCHAR(8) NOT NULL, KEY idx_alt_k (k))`)
	vals := make([]string, 0, 5000)
	for i := 1; i <= 5000; i++ {
		vals = append(vals, fmt.Sprintf("(%d, %d, 'seed')", i, i%100))
	}
	testExec(t, db, "INSERT INTO alt VALUES "+joinComma(vals))
	_ = testQuery(t, db, `SELECT id FROM alt WHERE k = 7 ORDER BY id LIMIT 5`)
	before := db.ExecutionCounters()
	for i := 1; i <= 1000; i++ {
		id := 5000 + i
		k := i % 100
		testExec(t, db, `INSERT INTO alt VALUES (?, ?, 'pair')`, id, k)
		rs := testQuery(t, db, `SELECT id, k FROM alt WHERE k = ? ORDER BY id DESC LIMIT 1`, k)
		if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != int64(id) {
			t.Fatalf("read-after-write pair %d: got %v want id=%d", i, rs.Rows, id)
		}
	}
	after := db.ExecutionCounters()
	if after.IndexBaseBuilds != before.IndexBaseBuilds {
		t.Fatalf("alternating writes triggered full index rebuilds: %d -> %d", before.IndexBaseBuilds, after.IndexBaseBuilds)
	}
	if after.IndexCompactions != before.IndexCompactions {
		t.Fatalf("alternating writes triggered unexpected compaction: %d -> %d", before.IndexCompactions, after.IndexCompactions)
	}
	if after.IndexDeltaEntries-before.IndexDeltaEntries < 1000 {
		t.Fatalf("delta entries grew by %d; expected >=1000", after.IndexDeltaEntries-before.IndexDeltaEntries)
	}
	if after.IndexDeltaEntries > 8192 {
		t.Fatalf("delta overlay unbounded: %d entries", after.IndexDeltaEntries)
	}
	rs := testQuery(t, db, `SELECT COUNT(*) FROM alt WHERE k = 7`)
	if got := asI64(t, cell(t, rs, 0, 0)); got < 50 {
		t.Fatalf("count k=7 after pairs=%d want >=50", got)
	}
}

func TestIncrementalSecondaryIndexDeltaCompactionAndReopen(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	testExec(t, db, `CREATE TABLE comp (id BIGINT PRIMARY KEY, k INT NOT NULL, tag VARCHAR(8) NOT NULL, KEY idx_comp_k (k))`)
	for i := 1; i <= 50; i++ {
		testExec(t, db, `INSERT INTO comp VALUES (?, ?, 'seed')`, i, i%5)
	}
	_ = testQuery(t, db, `SELECT id FROM comp WHERE k = 1 ORDER BY id`)
	before := db.ExecutionCounters()
	vals := make([]string, 0, 4200)
	for i := 51; i <= 4250; i++ {
		vals = append(vals, fmt.Sprintf("(%d, %d, 'bulk')", i, i%5))
	}
	testExec(t, db, "INSERT INTO comp VALUES "+joinComma(vals))
	afterInsert := db.ExecutionCounters()
	if afterInsert.IndexCompactions <= before.IndexCompactions {
		t.Fatalf("expected delta threshold compaction, compactions=%d before=%d", afterInsert.IndexCompactions, before.IndexCompactions)
	}
	rs := testQuery(t, db, `SELECT COUNT(*) FROM comp WHERE k = 1`)
	if got := asI64(t, cell(t, rs, 0, 0)); got != 850 {
		t.Fatalf("count k=1 after compaction=%d want 850", got)
	}
	afterRead := db.ExecutionCounters()
	if afterRead.IndexBaseBuilds <= afterInsert.IndexBaseBuilds {
		t.Fatalf("expected rebuild after threshold drop")
	}
	if afterRead.IndexDeltaEntries != 0 {
		t.Fatalf("delta entries after compaction=%d want 0", afterRead.IndexDeltaEntries)
	}
	testExec(t, db, `UPDATE comp SET k = 4 WHERE id = 1`)
	testExec(t, db, `DELETE FROM comp WHERE id = 2`)
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	db2, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	rs = testQuery(t, db2, `SELECT COUNT(*) FROM comp WHERE k = 4`)
	if got := asI64(t, cell(t, rs, 0, 0)); got != 851 {
		t.Fatalf("reopen k=4 count=%d want 851", got)
	}
	rs = testQuery(t, db2, `SELECT id, k FROM comp WHERE id = 1`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][1]) != 4 {
		t.Fatalf("reopen updated row=%v", rs.Rows)
	}
	rs = testQuery(t, db2, `SELECT COUNT(*) FROM comp WHERE k BETWEEN 1 AND 2`)
	if got := asI64(t, cell(t, rs, 0, 0)); got != 1698 {
		t.Fatalf("reopen range count=%d want 1698", got)
	}
}

func seedSecondaryCompaction(t *testing.T, db *DB, n int, online bool) *secondaryIndexCache {
	t.Helper()
	if online {
		testExec(t, db, `CREATE TABLE compact (id BIGINT PRIMARY KEY, k INT)`)
	} else {
		testExec(t, db, `CREATE TABLE compact (id BIGINT PRIMARY KEY, k INT, KEY idx_compact_k (k))`)
	}
	values := make([]string, n)
	for i := range values {
		values[i] = fmt.Sprintf("(%d, %d)", i+1, i)
	}
	testExec(t, db, "INSERT INTO compact VALUES "+joinComma(values))
	if online {
		testExec(t, db, `CREATE INDEX idx_compact_k ON compact (k)`)
	}
	_ = testQuery(t, db, `SELECT id FROM compact WHERE k = 7`)
	db.secIdxMu.Lock()
	c := db.secIdx["compact"]["k"]
	db.secIdxMu.Unlock()
	if c == nil || c.tree == nil {
		t.Fatal("expected a secondary B-tree")
	}
	return c
}

func awaitSecondaryCompaction(t *testing.T, c *secondaryIndexCache) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.RLock()
		closed, running, pending := c.closed, c.compacting, len(c.delta)
		c.mu.RUnlock()
		if closed {
			t.Fatal("secondary cache was dropped during background compaction")
		}
		if !running && pending == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	t.Fatalf("background secondary compaction left %d deltas (running=%t, cacheSeq=%d, tableSeq=%d, baseVersion=%d, stateVersion=%d)",
		len(c.delta), c.compacting, c.writeSeq, c.liveTable.WriteSeq(), c.baseVersion, c.stateVersion)
}

func TestSecondaryDeltaBackgroundCompactionNoSpike(t *testing.T) {
	db := testDB(t)
	db.SetAsyncWAL(time.Hour)
	defer db.SetAsyncWAL(0)
	c := seedSecondaryCompaction(t, db, 5000, false)
	before := db.ExecutionCounters()
	for cycle := 0; cycle < 3; cycle++ {
		// Each statement creates 512 delta entries. Probe after each write
		// while the worker drains the overlay in separate lock acquisitions.
		for batch := 0; batch < 5; batch++ {
			id := batch*256 + 1
			res := testExec(t, db, `UPDATE compact SET k = k + 5000 WHERE id BETWEEN ? AND ?`, id, id+255)
			if res.RowsAffected != 256 {
				t.Fatalf("update at id=%d affected %d rows, want 256", id, res.RowsAffected)
			}
			key := id - 1 + (cycle+1)*5000
			rs := testQuery(t, db, `SELECT id FROM compact WHERE k = ?`, key)
			if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != int64(id) {
				t.Fatalf("probe k=%d got %v, want id=%d", key, rs.Rows, id)
			}
		}
		awaitSecondaryCompaction(t, c)
		db.ClearQueryCache()
		if rows := testQuery(t, db, `SELECT id FROM compact WHERE k BETWEEN 0 AND 1279`).Rows; len(rows) != 0 {
			t.Fatalf("compaction retained %d old index entries", len(rows))
		}
	}
	after := db.ExecutionCounters()
	if after.IndexBaseBuilds != before.IndexBaseBuilds || after.IndexCompactions != before.IndexCompactions || after.IndexDeltaEntries != 0 {
		t.Fatalf("expected in-place compaction, before=%+v after=%+v", before, after)
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.tree.file == nil || !c.tree.dirty || c.tree.entryCount != 5000 || c.baseVersion != c.stateVersion {
		t.Fatalf("compacted tree count=%d dirty=%t baseVersion=%d stateVersion=%d",
			c.tree.entryCount, c.tree.dirty, c.baseVersion, c.stateVersion)
	}
}

func TestSecondaryIndexSnapshotDuringCompaction(t *testing.T) {
	db := testDB(t)
	c := seedSecondaryCompaction(t, db, 5000, true)
	// The pinned view initially has an overlay entry of its own version.
	testExec(t, db, `UPDATE compact SET k = 8000 WHERE id = 8`)
	db.mu.RLock()
	pin := db.pinnedSnapshotViewLocked(db.versionSnapshot())
	db.mu.RUnlock()
	defer pin.ReleaseSnapshot()
	view := pin.tableOrNil("compact")
	cols := []*Column{view.Schema.ColumnByName("k")}
	// A writer preparing its next statement can hold applyMu while the
	// completed cache generation is still valid for the pinned reader.
	view.snapshotBase.applyMu.Lock()
	shared, err := pin.secondaryIndexForLocked("compact", cols)
	view.snapshotBase.applyMu.Unlock()
	if err != nil || shared != c {
		t.Fatalf("expected pinned view to acquire shared cache: %v", err)
	}

	written := make(chan error, 1)
	go func() {
		_, err := db.Exec(`UPDATE compact SET k = k + 10000 WHERE id BETWEEN 1 AND 1100`)
		written <- err
	}()
	conds, _ := secondaryIndexEqualityConds([]any{int64(8000)})
	probe := func() {
		t.Helper()
		entries, err := pin.secondaryIndexQueryEntries(shared, cols, conds, nil, false)
		if err != nil || len(entries) != 1 || entries[0].slot != 7 {
			t.Errorf("pinned probe with previously acquired cache = %v, %v", entries, err)
		}
	}
	for i := 0; i < 8; i++ {
		probe()
	}
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	awaitSecondaryCompaction(t, c)
	probe()
	tree, cleanup, err := loadPersistedBTreeMmap(c.path, cols)
	if err != nil {
		t.Fatalf("background compaction did not publish the updated sidecar: %v", err)
	}
	defer cleanup()
	key := encodeIndexTuple(cols, []any{int64(18000)})
	if slots := tree.rangeSlots(key, key); !reflect.DeepEqual(slots, []uint64{7}) {
		t.Fatalf("persisted compacted lookup = %v", slots)
	}
	if rows := testQuery(t, pin, `SELECT id FROM compact WHERE k = 8000`).Rows; len(rows) != 1 || asI64(t, rows[0][0]) != 8 {
		t.Fatalf("pinned SQL lookup = %v", rows)
	}
	if rows := testQuery(t, db, `SELECT id FROM compact WHERE k = 8000`).Rows; len(rows) != 0 {
		t.Fatalf("live lookup returned old key: %v", rows)
	}
	if rows := testQuery(t, db, `SELECT id FROM compact WHERE k = 18000`).Rows; len(rows) != 1 || asI64(t, rows[0][0]) != 8 {
		t.Fatalf("live lookup lost updated key: %v", rows)
	}
}

func TestSecondaryTreeCleanupShrinksSidecar(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if db != nil {
			_ = db.Close()
		}
	})
	c := seedSecondaryCompaction(t, db, 6200, false)
	before, err := os.Stat(c.path)
	if err != nil {
		t.Fatal(err)
	}
	// Drain between statements to exercise the page cleanup path rather
	// than the oversized-overlay fallback.
	testExec(t, db, `DELETE FROM compact WHERE id <= 2400`)
	awaitSecondaryCompaction(t, c)
	testExec(t, db, `DELETE FROM compact WHERE id > 2400 AND id <= 4800`)
	awaitSecondaryCompaction(t, c)
	fdb := db.tableOrNil("compact").dataPath
	rowsBefore, err := os.ReadFile(fdb)
	if err != nil {
		t.Fatal(err)
	}
	testExec(t, db, `ANALYZE TABLE compact`)
	rowsAfter, err := os.ReadFile(fdb)
	if err != nil || !bytes.Equal(rowsBefore, rowsAfter) {
		t.Fatalf("index cleanup changed the fixed-row file: %v", err)
	}
	after, err := os.Stat(c.path)
	if err != nil || after.Size() >= before.Size() {
		t.Fatalf("expected smaller B-tree, before=%v after=%v err=%v", before, after, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = nil
	reopened, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if rows := testQuery(t, reopened, `SELECT id FROM compact WHERE k BETWEEN 4799 AND 4801 ORDER BY id`).Rows; fmt.Sprint(rows) != "[[4801] [4802]]" {
		t.Fatalf("reopened range = %v", rows)
	}
	if builds := reopened.ExecutionCounters().IndexBaseBuilds; builds != 0 {
		t.Fatalf("reopen rebuilt the cleaned B-tree %d times", builds)
	}
}
