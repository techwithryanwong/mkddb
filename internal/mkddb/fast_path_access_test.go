package mkddb

import (
	"fmt"
	"strings"
	"testing"
)

func TestTransactionRowidRangeReadsVisibleVersions(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE range_tx (id BIGINT PRIMARY KEY, k INT)`)
	var values []string
	for id := 1; id <= 1000; id++ {
		values = append(values, fmt.Sprintf("(%d,%d)", id, id))
	}
	testExec(t, db, "INSERT INTO range_tx VALUES "+strings.Join(values, ","))
	reader, writer := db.NewSession(), db.NewSession()
	testExec(t, reader, `SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ`)
	testExec(t, reader, `BEGIN`)
	testExec(t, writer, `DELETE FROM range_tx WHERE id = 100`)
	testExec(t, reader, `UPDATE range_tx SET k = 50 WHERE id = 101`)
	testExec(t, writer, `BEGIN`)
	testExec(t, writer, `UPDATE range_tx SET k = 0 WHERE id = 102`)

	before := db.ExecutionCounters().RowsScanned
	result := testQuery(t, reader, `SELECT SUM(k) FROM range_tx WHERE id >= 100 AND id < 103`)
	if got := asI64(t, cell(t, result, 0, 0)); got != 252 {
		t.Fatalf("snapshot row sum = %d, want 252", got)
	}
	if scanned := db.ExecutionCounters().RowsScanned - before; scanned != 3 {
		t.Fatalf("rowid range scanned %d slots, want 3", scanned)
	}
	result = testQuery(t, reader, `SELECT SUM(k) FROM range_tx WHERE id < 2.5`)
	if got := asI64(t, cell(t, result, 0, 0)); got != 3 {
		t.Fatalf("fractional bound row sum = %d, want 3", got)
	}
	testExec(t, writer, `ROLLBACK`)
	testExec(t, reader, `ROLLBACK`)
}

func TestSnapshotRowidRangeReusesScanBuffer(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE range_snapshot (id BIGINT PRIMARY KEY, label VARCHAR(100))`)
	testExec(t, db, `INSERT INTO range_snapshot VALUES (1,'one'),(2,'two'),(3,'three')`)
	snap := db.SnapshotView(db.SnapshotVersion())
	defer snap.ReleaseSnapshot()
	testExec(t, db, `DELETE FROM range_snapshot WHERE id = 3`)
	testExec(t, db, `INSERT INTO range_snapshot VALUES (4,'four')`)
	stmt, err := snap.ParseCached(`SELECT label FROM range_snapshot WHERE id >= 2 AND id < 5 ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := snap.planSelectParams(stmt.Select, nil)
	if err != nil || plan == nil || plan.Kind != planRangeRowid {
		t.Fatalf("expected bounded rowid scan, plan=%v err=%v", plan, err)
	}
	var start *byte
	var labels []string
	err = snap.scanPlanRows(plan, nil, func(_ uint64, raw []byte) error {
		if start == nil {
			start = &raw[0]
		} else if start != &raw[0] {
			t.Fatal("range scan allocated a new row buffer")
		}
		v, err := snap.decodeColumn(plan.Schema, 1, raw)
		if err == nil {
			labels = append(labels, asStr(v))
		}
		return err
	})
	if err != nil || strings.Join(labels, ",") != "two,three" {
		t.Fatalf("snapshot labels=%v err=%v, want two,three", labels, err)
	}
}

func seedFastAccessTable(t *testing.T, db *DB) {
	t.Helper()
	testExec(t, db, `CREATE TABLE fast_t (
		id BIGINT PRIMARY KEY,
		grp INT NOT NULL,
		score INT NOT NULL,
		label VARCHAR(16) NOT NULL,
		KEY idx_fast_grp (grp),
		KEY idx_fast_score (score)
	)`)
	var vals []string
	for i := 1; i <= 4000; i++ {
		vals = append(vals, fmt.Sprintf("(%d, %d, %d, 'row%d')", i, i%100, i, i))
	}
	testExec(t, db, "INSERT INTO fast_t VALUES "+strings.Join(vals, ","))
	// Warm the secondary index caches so measured slot reads exclude the
	// one-time base B-tree build scan.
	_ = testQuery(t, db, `SELECT COUNT(*) FROM fast_t WHERE grp = 7`)
	_ = testQuery(t, db, `SELECT COUNT(*) FROM fast_t WHERE score = 3999`)
}

func TestFastAggregateAndVectorUseIndexAccessPath(t *testing.T) {
	db := testDB(t)
	seedFastAccessTable(t, db)

	// Vector aggregate (no GROUP BY) with a selective WHERE must iterate only
	// the secondary-index candidate slots.
	before := db.perfSnapshotTableIO()["fast_t"].RowsRead
	beforeSlots := db.ExecutionCounters().IndexCandidateSlots
	rs := testQuery(t, db, `SELECT COUNT(*), SUM(score), MIN(score), MAX(score)
		FROM fast_t f WHERE f.grp = 7`)
	read := db.perfSnapshotTableIO()["fast_t"].RowsRead - before
	slotsDelta := db.ExecutionCounters().IndexCandidateSlots - beforeSlots
	if read > 100 {
		t.Fatalf("vector aggregate read %d rows; expected ~40 index candidates", read)
	}
	if slotsDelta < 40 {
		t.Fatalf("index candidate slots delta=%d want >=40", slotsDelta)
	}
	// grp=7 rows are ids 7,107,...,3907; scores match ids.
	wantSum := int64(0)
	for i := 7; i <= 4000; i += 100 {
		wantSum += int64(i)
	}
	if asI64(t, rs.Rows[0][0]) != 40 || asI64(t, rs.Rows[0][1]) != wantSum ||
		asI64(t, rs.Rows[0][2]) != 7 || asI64(t, rs.Rows[0][3]) != 3907 {
		t.Fatalf("vector aggregate rows=%v want count=40 sum=%d min=7 max=3907", rs.Rows, wantSum)
	}

	// Fast grouped aggregate with selective WHERE must also use the access path.
	before = db.perfSnapshotTableIO()["fast_t"].RowsRead
	rs = testQuery(t, db, `SELECT f.grp, COUNT(*), SUM(score)
		FROM fast_t f WHERE f.grp = 7 GROUP BY f.grp`)
	read = db.perfSnapshotTableIO()["fast_t"].RowsRead - before
	if read > 100 {
		t.Fatalf("fast grouped aggregate read %d rows; expected ~40 index candidates", read)
	}
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][1]) != 40 || asI64(t, rs.Rows[0][2]) != wantSum {
		t.Fatalf("fast grouped aggregate rows=%v", rs.Rows)
	}

	// Non-selective full aggregate still works (and may use the parallel
	// full-scan kernel over used slots).
	rs = testQuery(t, db, `SELECT COUNT(*), SUM(score) FROM fast_t f`)
	if asI64(t, rs.Rows[0][0]) != 4000 || asI64(t, rs.Rows[0][1]) != int64(4000*4001/2) {
		t.Fatalf("dense vector aggregate rows=%v", rs.Rows)
	}
}

func TestFastTopKIndexOrderAndCandidateScan(t *testing.T) {
	db := testDB(t)
	seedFastAccessTable(t, db)

	// Index-ordered top-K: score >= 3900 ORDER BY score DESC LIMIT 5 should
	// stream in index order and stop after 5 rows (no full scan, no sort heap).
	before := db.perfSnapshotTableIO()["fast_t"].RowsRead
	rs := testQuery(t, db, `SELECT t.id, t.score FROM fast_t t
		WHERE t.score >= 3900 ORDER BY t.score DESC LIMIT 5`)
	read := db.perfSnapshotTableIO()["fast_t"].RowsRead - before
	if read > 10 {
		t.Fatalf("index-ordered top-K read %d rows; expected 5 direct candidates", read)
	}
	wantScores := []int64{4000, 3999, 3998, 3997, 3996}
	if len(rs.Rows) != 5 {
		t.Fatalf("top-K rows=%v want 5", rs.Rows)
	}
	for i, row := range rs.Rows {
		if asI64(t, row[1]) != wantScores[i] {
			t.Fatalf("top-K[%d] score=%v want %d (rows=%v)", i, row[1], wantScores[i], rs.Rows)
		}
	}

	// Non-index-ordered top-K with selective WHERE must only scan candidate
	// index slots for grp=7 (40 rows), then pick top 3 by id.
	before = db.perfSnapshotTableIO()["fast_t"].RowsRead
	rs = testQuery(t, db, `SELECT t.id, t.score FROM fast_t t
		WHERE t.grp = 7 ORDER BY t.id DESC LIMIT 3`)
	read = db.perfSnapshotTableIO()["fast_t"].RowsRead - before
	if read > 100 {
		t.Fatalf("candidate top-K read %d rows; expected ~40 index candidates", read)
	}
	if len(rs.Rows) != 3 || asI64(t, rs.Rows[0][0]) != 3907 || asI64(t, rs.Rows[1][0]) != 3807 || asI64(t, rs.Rows[2][0]) != 3707 {
		t.Fatalf("candidate top-K rows=%v want ids 3907,3807,3707", rs.Rows)
	}
}

func TestFastWindowUsesIndexAccessPath(t *testing.T) {
	db := testDB(t)
	seedFastAccessTable(t, db)

	before := db.perfSnapshotTableIO()["fast_t"].RowsRead
	rs := testQuery(t, db, `SELECT t.id, ROW_NUMBER() OVER (PARTITION BY t.grp ORDER BY t.id) AS rn
		FROM fast_t t WHERE t.grp = 7 LIMIT 50`)
	read := db.perfSnapshotTableIO()["fast_t"].RowsRead - before
	if read > 100 {
		t.Fatalf("window query read %d rows; expected ~40 index candidates", read)
	}
	if len(rs.Rows) != 40 {
		t.Fatalf("window rows=%d want 40", len(rs.Rows))
	}
	wantIDs := []int64{7, 107, 207}
	for i, id := range wantIDs {
		if asI64(t, rs.Rows[i][0]) != id || asI64(t, rs.Rows[i][1]) != int64(i+1) {
			t.Fatalf("window[%d]=%v want id=%d rn=%d", i, rs.Rows[i], id, i+1)
		}
	}
	if asI64(t, rs.Rows[39][0]) != 3907 || asI64(t, rs.Rows[39][1]) != 40 {
		t.Fatalf("window last row=%v want id=3907 rn=40", rs.Rows[39])
	}
}
