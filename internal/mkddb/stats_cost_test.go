package mkddb

import (
	"strings"
	"testing"
)

func TestCompositeSecondaryIndexAndInvalidation(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE comp (id BIGINT PRIMARY KEY, a INT, b INT, c CHAR(8))`)
	for i := 1; i <= 100; i++ {
		testExec(t, db, `INSERT INTO comp VALUES (?, ?, ?, ?)`, i, (i-1)/10, (i-1)%10, "x")
	}
	testExec(t, db, `CREATE INDEX idx_ab ON comp (a, b)`)
	st, err := db.ParseCached(`SELECT id FROM comp WHERE a = 2 AND b = 3 ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := db.planSelect(st.Select)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Kind != planSecondaryIndex || len(plan.IndexCols) != 2 || plan.IndexCols[0].Name != "a" || plan.IndexCols[1].Name != "b" {
		t.Fatalf("expected composite index plan, got kind=%v cols=%d explain=%s", plan.Kind, len(plan.IndexCols), plan.Explain(nil))
	}
	rs := testQuery(t, db, `SELECT id, a, b FROM comp WHERE a = 2 AND b = 3 ORDER BY id`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 24 {
		t.Fatalf("composite equality rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM comp WHERE a = 2 AND b BETWEEN 3 AND 4 ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 24 || asI64(t, cell(t, rs, 1, 0)) != 25 {
		t.Fatalf("composite equality+range rows=%v", rs.Rows)
	}
	// A condition on the second column alone cannot use the composite prefix.
	expl := testQuery(t, db, `EXPLAIN SELECT id FROM comp WHERE b = 3`)
	if len(expl.Rows) != 1 || !strings.Contains(asStr(expl.Rows[0][0]), "FullScan") {
		t.Fatalf("non-leading composite predicate explain=%v", expl.Rows)
	}
	expl = testQuery(t, db, `EXPLAIN SELECT id FROM comp WHERE a = 2 AND b = 3`)
	if len(expl.Rows) != 1 || !strings.Contains(asStr(expl.Rows[0][0]), "composite") || !strings.Contains(asStr(expl.Rows[0][0]), "index_columns=a,b") {
		t.Fatalf("composite explain=%v", expl.Rows)
	}
	testExec(t, db, `UPDATE comp SET a = 9, b = 9 WHERE id = 1`)
	testExec(t, db, `UPDATE comp SET a = 2, b = 3 WHERE id = 1`)
	rs = testQuery(t, db, `SELECT id FROM comp WHERE a = 2 AND b = 3 ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 1 || asI64(t, cell(t, rs, 1, 0)) != 24 {
		t.Fatalf("composite index after DML=%v", rs.Rows)
	}
}

func TestAnalyzeCostBasedIndexChoice(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE costs (id BIGINT PRIMARY KEY, bucket INT, score INT)`)
	for i := 1; i <= 100; i++ {
		testExec(t, db, `INSERT INTO costs VALUES (?, ?, ?)`, i, i%2, (i-1)%10)
	}
	testExec(t, db, `CREATE INDEX idx_bucket ON costs (bucket)`)
	testExec(t, db, `CREATE INDEX idx_score ON costs (score)`)
	testExec(t, db, `ANALYZE TABLE costs`)
	st, ok := db.TableStats("costs")
	if !ok || st.RowCount != 100 {
		t.Fatalf("stats=%+v ok=%v", st, ok)
	}
	if cs := st.Columns["bucket"]; cs.Distinct != 2 || cs.Nulls != 0 {
		t.Fatalf("bucket stats=%+v", cs)
	}
	if cs := st.Columns["score"]; cs.Distinct != 10 {
		t.Fatalf("score stats=%+v", cs)
	}
	// Equality on a low-cardinality column is estimated at 50 rows of 100,
	// above the 40% cost threshold -> full scan.
	expl := testQuery(t, db, `EXPLAIN SELECT id FROM costs WHERE bucket = 1`)
	if !strings.Contains(asStr(expl.Rows[0][0]), "FullScan") || !strings.Contains(asStr(expl.Rows[0][0]), "stats=true") {
		t.Fatalf("low-cardinality explain=%v", expl.Rows)
	}
	rs := testQuery(t, db, `SELECT COUNT(*) FROM costs WHERE bucket = 1`)
	if asI64(t, cell(t, rs, 0, 0)) != 50 {
		t.Fatalf("bucket query=%v", rs.Rows)
	}
	// Equality on a higher-cardinality column estimates 10 rows -> index.
	expl = testQuery(t, db, `EXPLAIN SELECT id FROM costs WHERE score = 5`)
	if !strings.Contains(asStr(expl.Rows[0][0]), "IndexRangeScan") || !strings.Contains(asStr(expl.Rows[0][0]), "estimated_rows=10") {
		t.Fatalf("selective index explain=%v", expl.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM costs WHERE score = 5 ORDER BY id`)
	if len(rs.Rows) != 10 || asI64(t, cell(t, rs, 0, 0)) != 6 || asI64(t, cell(t, rs, 9, 0)) != 96 {
		t.Fatalf("score query=%v", rs.Rows)
	}
	// A broad range estimates 50 rows -> full scan; results still exact.
	expl = testQuery(t, db, `EXPLAIN SELECT id FROM costs WHERE score >= 0`)
	if !strings.Contains(asStr(expl.Rows[0][0]), "FullScan") {
		t.Fatalf("broad range explain=%v", expl.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM costs WHERE score >= 0`)
	if asI64(t, cell(t, rs, 0, 0)) != 100 {
		t.Fatalf("broad range count=%v", rs.Rows)
	}
	// Add rows then re-ANALYZE; stats reflect the new row count.
	for i := 101; i <= 120; i++ {
		testExec(t, db, `INSERT INTO costs VALUES (?, ?, ?)`, i, i%2, (i-1)%10)
	}
	testExec(t, db, `ANALYZE TABLE costs`)
	st, _ = db.TableStats("costs")
	if st.RowCount != 120 {
		t.Fatalf("updated stats rows=%d", st.RowCount)
	}
}
