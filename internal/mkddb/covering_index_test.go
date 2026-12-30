package mkddb

import (
	"fmt"
	"strings"
	"testing"
)

func seedCoveringTables(t *testing.T, db *DB) {
	t.Helper()
	testExec(t, db, `CREATE TABLE cov (
		id BIGINT PRIMARY KEY,
		status VARCHAR(12) NOT NULL,
		created_at DATETIME NOT NULL,
		amount INT NOT NULL,
		tag VARCHAR(12) NOT NULL,
		KEY idx_cov_status_created_amount (status, created_at, amount, id)
	)`)
	testExec(t, db, `CREATE TABLE cov2 (
		id BIGINT PRIMARY KEY,
		status VARCHAR(12) NOT NULL,
		created_at DATETIME NOT NULL,
		amount INT NOT NULL,
		tag VARCHAR(12) NOT NULL
	)`)
	vals := make([]string, 0, 2000)
	for i := 1; i <= 2000; i++ {
		status := "active"
		if i%3 == 0 {
			status = "inactive"
		}
		day := (i % 28) + 1
		month := 1 + (i % 3)
		vals = append(vals, fmt.Sprintf("(%d, '%s', '2026-%02d-%02d 12:00:00', %d, 'tag%d')", i, status, month, day, i%17, i%7))
	}
	testExec(t, db, "INSERT INTO cov VALUES "+joinComma(vals))
	testExec(t, db, "INSERT INTO cov2 VALUES "+joinComma(vals))
}

func TestCoveringCountZeroRowReadsAndParity(t *testing.T) {
	db := testDB(t)
	seedCoveringTables(t, db)

	q := `SELECT COUNT(*) FROM cov WHERE status = 'Active' AND created_at >= '2026-02-01 00:00:00'`
	expl := testQuery(t, db, `EXPLAIN `+q)
	plan := asStr(expl.Rows[0][0])
	if !strings.Contains(plan, "IndexRangeScan") || !strings.Contains(plan, "covering=true") {
		t.Fatalf("covering count EXPLAIN=%q", plan)
	}
	// Warm the index cache, then prove the covered count reads zero row slots.
	_ = testQuery(t, db, q)
	db.ClearQueryCache()
	before := db.perfSnapshotTableIO()["cov"].RowsRead
	beforeSlots := db.ExecutionCounters().IndexCandidateSlots
	rs := testQuery(t, db, q)
	after := db.perfSnapshotTableIO()["cov"].RowsRead
	if after != before {
		t.Fatalf("covering COUNT read %d row slots; want 0", after-before)
	}
	if db.ExecutionCounters().IndexCandidateSlots <= beforeSlots {
		t.Fatalf("covering COUNT did not iterate index candidates")
	}
	// Parity against the full-scan copy (cov2 has no secondary indexes).
	oracle := testQuery(t, db, `SELECT COUNT(*) FROM cov2 WHERE status = 'Active' AND created_at >= '2026-02-01 00:00:00'`)
	if asI64(t, cell(t, rs, 0, 0)) != asI64(t, cell(t, oracle, 0, 0)) {
		t.Fatalf("covering COUNT=%v want %v", rs.Rows, oracle.Rows)
	}
	if asI64(t, cell(t, rs, 0, 0)) == 0 {
		t.Fatalf("expected non-empty covering count")
	}
}

func TestCoveringVectorAggregateTopKZeroRowReads(t *testing.T) {
	db := testDB(t)
	seedCoveringTables(t, db)

	// Vector aggregate covering all referenced columns (WHERE status/temporal,
	// SUM/MIN/MAX amount) must read zero fixed-width row slots.
	q := `SELECT COUNT(*), SUM(amount), MIN(amount), MAX(amount)
		FROM cov WHERE status = 'active' AND created_at >= '2026-02-01 00:00:00' AND created_at < '2026-03-01 00:00:00'`
	_ = testQuery(t, db, q) // warm cache
	db.ClearQueryCache()
	before := db.perfSnapshotTableIO()["cov"].RowsRead
	beforeSlots := db.ExecutionCounters().IndexCandidateSlots
	rs := testQuery(t, db, q)
	if after := db.perfSnapshotTableIO()["cov"].RowsRead; after != before {
		t.Fatalf("covering vector aggregate read %d row slots; want 0", after-before)
	}
	if db.ExecutionCounters().IndexCandidateSlots <= beforeSlots {
		t.Fatalf("covering vector aggregate did not iterate index candidates")
	}
	oracle := testQuery(t, db, `SELECT COUNT(*), SUM(amount), MIN(amount), MAX(amount)
		FROM cov2 WHERE status = 'active' AND created_at >= '2026-02-01 00:00:00' AND created_at < '2026-03-01 00:00:00'`)
	if fmt.Sprint(rs.Rows) != fmt.Sprint(oracle.Rows) {
		t.Fatalf("covering vector aggregate=%v want %v", rs.Rows, oracle.Rows)
	}

	// Fast grouped aggregate covered by the same index (numeric group key).
	qg := `SELECT amount, COUNT(*), SUM(id) FROM cov
		WHERE status = 'active' AND created_at >= '2026-02-01 00:00:00' AND amount < 5
		GROUP BY amount ORDER BY amount`
	_ = testQuery(t, db, qg)
	db.ClearQueryCache()
	before = db.perfSnapshotTableIO()["cov"].RowsRead
	beforeSlots = db.ExecutionCounters().IndexCandidateSlots
	rs = testQuery(t, db, qg)
	if after := db.perfSnapshotTableIO()["cov"].RowsRead; after != before {
		t.Fatalf("covering grouped aggregate read %d row slots; want 0", after-before)
	}
	if db.ExecutionCounters().IndexCandidateSlots <= beforeSlots {
		t.Fatalf("covering grouped aggregate did not iterate index candidates")
	}
	oracle = testQuery(t, db, `SELECT amount, COUNT(*), SUM(id) FROM cov2
		WHERE status = 'active' AND created_at >= '2026-02-01 00:00:00' AND amount < 5
		GROUP BY amount ORDER BY amount`)
	if fmt.Sprint(rs.Rows) != fmt.Sprint(oracle.Rows) {
		t.Fatalf("covering grouped aggregate=%v want %v", rs.Rows, oracle.Rows)
	}

	// Covered top-K: projection/order columns are numeric-encoded and every
	// referenced column is in the index; WHERE uses a string key.
	qt := `SELECT amount, created_at FROM cov
		WHERE status = 'active' AND created_at >= '2026-02-01 00:00:00'
		ORDER BY amount DESC, id ASC LIMIT 5`
	_ = testQuery(t, db, qt)
	db.ClearQueryCache()
	before = db.perfSnapshotTableIO()["cov"].RowsRead
	beforeSlots = db.ExecutionCounters().IndexCandidateSlots
	rs = testQuery(t, db, qt)
	if after := db.perfSnapshotTableIO()["cov"].RowsRead; after != before {
		t.Fatalf("covering top-K read %d row slots; want 0", after-before)
	}
	if db.ExecutionCounters().IndexCandidateSlots <= beforeSlots {
		t.Fatalf("covering top-K did not iterate index candidates")
	}
	oracle = testQuery(t, db, `SELECT amount, created_at FROM cov2
		WHERE status = 'active' AND created_at >= '2026-02-01 00:00:00'
		ORDER BY amount DESC, id ASC LIMIT 5`)
	if fmt.Sprint(rs.Rows) != fmt.Sprint(oracle.Rows) {
		t.Fatalf("covering top-K=%v want %v", rs.Rows, oracle.Rows)
	}

	// Covered index-ordered top-K with WHERE on leading equality key.
	qo := `SELECT amount FROM cov
		WHERE status = 'active'
		ORDER BY status DESC, created_at DESC, amount DESC LIMIT 4`
	_ = testQuery(t, db, qo)
	db.ClearQueryCache()
	before = db.perfSnapshotTableIO()["cov"].RowsRead
	beforeSlots = db.ExecutionCounters().IndexCandidateSlots
	rs = testQuery(t, db, qo)
	if after := db.perfSnapshotTableIO()["cov"].RowsRead; after != before {
		t.Fatalf("covering index-order top-K read %d row slots; want 0", after-before)
	}
	if db.ExecutionCounters().IndexCandidateSlots <= beforeSlots {
		t.Fatalf("covering index-order top-K did not iterate index candidates")
	}
	oracle = testQuery(t, db, `SELECT amount FROM cov2
		WHERE status = 'active'
		ORDER BY status DESC, created_at DESC, amount DESC LIMIT 4`)
	if fmt.Sprint(rs.Rows) != fmt.Sprint(oracle.Rows) {
		t.Fatalf("covering index-order top-K=%v want %v", rs.Rows, oracle.Rows)
	}
}
