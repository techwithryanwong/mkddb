package mkddb

import (
	"fmt"
	"strings"
	"testing"
)

func seedStreamTable(t *testing.T, db *DB, name string, n int) {
	t.Helper()
	testExec(t, db, `CREATE TABLE `+name+` (id BIGINT PRIMARY KEY, v INT NOT NULL, note VARCHAR(16) NOT NULL)`)
	var vals []string
	for i := 1; i <= n; i++ {
		vals = append(vals, fmt.Sprintf("(%d, %d, 'row')", i, i))
	}
	testExec(t, db, "INSERT INTO `"+name+"` VALUES "+strings.Join(vals, ","))
}

func TestStreamingDMLFullScanBoundedUpdateAndDelete(t *testing.T) {
	db := testDB(t)
	seedStreamTable(t, db, "stream_t", 5000)

	// Full-scan UPDATE with ORDER BY ... LIMIT must not materialize the whole
	// 5000-row relation; only matching top-K rows are retained.
	before := db.ExecutionCounters()
	res := testExec(t, db, `UPDATE stream_t SET note = 'top' WHERE v < 5 ORDER BY id DESC LIMIT 3`)
	after := db.ExecutionCounters()
	if res.RowsAffected != 3 {
		t.Fatalf("bounded update affected=%d want 3", res.RowsAffected)
	}
	if after.StreamedDMLScans-before.StreamedDMLScans != 1 {
		t.Fatalf("streamed DML scans delta=%d want 1", after.StreamedDMLScans-before.StreamedDMLScans)
	}
	if delta := after.RelationRowsMaterialized - before.RelationRowsMaterialized; delta > 10 {
		t.Fatalf("bounded update materialized %d relation rows; expected only top-K matches", delta)
	}
	rs := testQuery(t, db, `SELECT id FROM stream_t WHERE note = 'top' ORDER BY id`)
	if len(rs.Rows) != 3 || asI64(t, rs.Rows[0][0]) != 2 || asI64(t, rs.Rows[1][0]) != 3 || asI64(t, rs.Rows[2][0]) != 4 {
		t.Fatalf("bounded update rows=%v want ids 2,3,4", rs.Rows)
	}

	// Full-scan DELETE with LIMIT also stops early after LIMIT matches.
	before = db.ExecutionCounters()
	res = testExec(t, db, `DELETE FROM stream_t WHERE v > 4990 ORDER BY id LIMIT 4`)
	after = db.ExecutionCounters()
	if res.RowsAffected != 4 {
		t.Fatalf("bounded delete affected=%d want 4", res.RowsAffected)
	}
	if after.StreamedDMLScans-before.StreamedDMLScans != 1 {
		t.Fatalf("bounded delete streamed scans delta=%d want 1", after.StreamedDMLScans-before.StreamedDMLScans)
	}
	if delta := after.RelationRowsMaterialized - before.RelationRowsMaterialized; delta > 10 {
		t.Fatalf("bounded delete materialized %d relation rows; expected low match set", delta)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM stream_t`)); got != 4996 {
		t.Fatalf("count after bounded delete=%d want 4996", got)
	}

	// Qualified alias references with OR predicate still stream correctly.
	before = db.ExecutionCounters()
	res = testExec(t, db, `UPDATE stream_t s SET s.note = 'or-hit' WHERE s.v = 250 OR s.v = 2500`)
	after = db.ExecutionCounters()
	if res.RowsAffected != 2 {
		t.Fatalf("streamed OR update affected=%d want 2", res.RowsAffected)
	}
	if after.StreamedDMLScans-before.StreamedDMLScans != 1 {
		t.Fatalf("OR update did not use streaming path")
	}
	rs = testQuery(t, db, `SELECT id FROM stream_t WHERE note = 'or-hit' ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 250 || asI64(t, rs.Rows[1][0]) != 2500 {
		t.Fatalf("OR update rows=%v", rs.Rows)
	}

	// Point and IN-list access paths remain direct and do not count as streaming.
	before = db.ExecutionCounters()
	beforeIO := db.perfSnapshotTableIO()["stream_t"].RowsRead
	res = testExec(t, db, `UPDATE stream_t SET note = 'point' WHERE id = 100`)
	after = db.ExecutionCounters()
	afterIO := db.perfSnapshotTableIO()["stream_t"].RowsRead
	if res.RowsAffected != 1 {
		t.Fatalf("point update affected=%d want 1", res.RowsAffected)
	}
	if after.StreamedDMLScans != before.StreamedDMLScans {
		t.Fatalf("point update unexpectedly used streaming fallback")
	}
	if afterIO-beforeIO > 4 {
		t.Fatalf("point update read %d rows; expected direct slot lookup", afterIO-beforeIO)
	}

	before = db.ExecutionCounters()
	res = testExec(t, db, `DELETE FROM stream_t WHERE id IN (10, 11)`)
	after = db.ExecutionCounters()
	if res.RowsAffected != 2 {
		t.Fatalf("IN delete affected=%d want 2", res.RowsAffected)
	}
	if after.StreamedDMLScans != before.StreamedDMLScans {
		t.Fatalf("IN delete unexpectedly used streaming fallback")
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM stream_t`)); got != 4994 {
		t.Fatalf("final count=%d want 4994", got)
	}
}

func TestStreamingDMLNoMatchAndNoWhereLimit(t *testing.T) {
	db := testDB(t)
	seedStreamTable(t, db, "stream_u", 200)
	before := db.ExecutionCounters()
	res := testExec(t, db, `UPDATE stream_u SET note = 'none' WHERE v = 9999`)
	after := db.ExecutionCounters()
	if res.RowsAffected != 0 {
		t.Fatalf("no-match update affected=%d", res.RowsAffected)
	}
	// Simple no-order UPDATE uses the legacy plan scan (already streaming, no
	// materialized relation). Force the general path to verify its stream.
	if delta := after.RelationRowsMaterialized - before.RelationRowsMaterialized; delta > 5 {
		t.Fatalf("no-match legacy update materialized %d relation rows", delta)
	}
	before = db.ExecutionCounters()
	res = testExec(t, db, `UPDATE stream_u SET note = 'none' WHERE v = 9999 ORDER BY id LIMIT 5`)
	after = db.ExecutionCounters()
	if res.RowsAffected != 0 {
		t.Fatalf("no-match general update affected=%d", res.RowsAffected)
	}
	if after.StreamedDMLScans-before.StreamedDMLScans != 1 {
		t.Fatalf("expected streaming scan for full-scan general update")
	}
	if after.StreamedDMLRowsMatched-before.StreamedDMLRowsMatched != 0 {
		t.Fatalf("no-match update reported matched rows")
	}
	// No WHERE + LIMIT stops after the requested rows on a full scan when
	// ORDER BY is absent.
	before = db.ExecutionCounters()
	res = testExec(t, db, `DELETE FROM stream_u LIMIT 2`)
	after = db.ExecutionCounters()
	if res.RowsAffected != 2 {
		t.Fatalf("no-where limited delete affected=%d want 2", res.RowsAffected)
	}
	if delta := after.RelationRowsMaterialized - before.RelationRowsMaterialized; delta > 5 {
		t.Fatalf("no-where limited delete materialized %d rows", delta)
	}
}
