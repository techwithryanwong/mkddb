package mkddb

import "testing"

func TestFastAggregateJoinTopKPaths(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE users (id BIGINT PRIMARY KEY, name CHAR(12), dept INT, age INT, score DOUBLE)`)
	testExec(t, db, `INSERT INTO users VALUES (1,'alice',1,30,0.9),(2,'bob',1,40,0.4),(3,'cara',2,25,0.7),(4,'dan',2,35,0.2)`)
	testExec(t, db, `CREATE TABLE depts (id INT PRIMARY KEY, name CHAR(12))`)
	testExec(t, db, `INSERT INTO depts VALUES (1,'eng'),(2,'ops')`)

	// Streaming ungrouped aggregate.
	rs := testQuery(t, db, `SELECT COUNT(*), SUM(score), AVG(score), MIN(score), MAX(score) FROM users`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 4 {
		t.Fatalf("ungrouped aggregate: %+v", rs)
	}
	if sum, _ := floatSQL(cell(t, rs, 0, 1)); sum < 2.1999 || sum > 2.2001 {
		t.Fatalf("sum: %v", cell(t, rs, 0, 1))
	}

	// Empty input still yields one aggregate row.
	rs = testQuery(t, db, `SELECT COUNT(*), SUM(score) FROM users WHERE id = 999`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 0 || cell(t, rs, 0, 1) != nil {
		t.Fatalf("empty aggregate: %+v", rs)
	}

	// Streaming grouped aggregate with HAVING + ORDER BY + LIMIT.
	rs = testQuery(t, db, `SELECT dept, COUNT(*), AVG(score) FROM users GROUP BY dept HAVING COUNT(*) > 1 ORDER BY dept DESC LIMIT 1`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 2 || asI64(t, cell(t, rs, 0, 1)) != 2 {
		t.Fatalf("grouped aggregate: %+v", rs)
	}

	// PK predicate pushdown through the general engine.
	rs = testQuery(t, db, `SELECT id, age + 1 AS next_age FROM users WHERE id = 2`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 2 || asI64(t, cell(t, rs, 0, 1)) != 41 {
		t.Fatalf("pk expression: %+v", rs)
	}

	// Legacy ORDER BY LIMIT top-K.
	rs = testQuery(t, db, `SELECT id, name, score FROM users ORDER BY score DESC LIMIT 2`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 1 || asI64(t, cell(t, rs, 1, 0)) != 3 {
		t.Fatalf("top-k: %+v", rs)
	}

	// General top-K with an expression/alias order key.
	rs = testQuery(t, db, `SELECT id, age * 2 AS doubled FROM users ORDER BY doubled DESC LIMIT 2`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 2 || asI64(t, cell(t, rs, 1, 0)) != 4 {
		t.Fatalf("general top-k: %+v", rs)
	}

	// Streaming hash-join aggregate.
	rs = testQuery(t, db, `SELECT d.name, COUNT(*), AVG(u.score) FROM users u JOIN depts d ON u.dept = d.id GROUP BY d.name ORDER BY d.name`)
	if len(rs.Rows) != 2 || cell(t, rs, 0, 0) != "eng" || asI64(t, cell(t, rs, 0, 1)) != 2 || cell(t, rs, 1, 0) != "ops" {
		t.Fatalf("join aggregate: %+v", rs)
	}

	// Window + LIMIT keeps correct window results.
	rs = testQuery(t, db, `SELECT id, dept, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY score DESC) AS rn FROM users LIMIT 3`)
	if len(rs.Rows) != 3 {
		t.Fatalf("window limit rows: %+v", rs)
	}
	if asI64(t, cell(t, rs, 0, 2)) != 1 || asI64(t, cell(t, rs, 1, 2)) != 2 || asI64(t, cell(t, rs, 2, 2)) != 1 {
		t.Fatalf("window ranks: %+v", rs.Rows)
	}

	// COUNT(DISTINCT) and DISTINCT aggregates.
	rs = testQuery(t, db, `SELECT COUNT(DISTINCT dept), SUM(DISTINCT dept) FROM users`)
	if asI64(t, cell(t, rs, 0, 0)) != 2 || asI64(t, cell(t, rs, 0, 1)) != 3 {
		t.Fatalf("distinct aggregates: %+v", rs)
	}

	// Parse cache returns the same immutable AST for repeated SQL.
	st1, err := db.ParseCached(`SELECT id FROM users WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	st2, err := db.ParseCached(`SELECT id FROM users WHERE id = 1`)
	if err != nil || st1 != st2 {
		t.Fatalf("parse cache miss: %v %v", st1, st2)
	}
}

func TestFastWindowRankTiesWhereAndOffset(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE scores (id BIGINT PRIMARY KEY, dept INT, score DOUBLE)`)
	testExec(t, db, `INSERT INTO scores VALUES (1,1,10),(2,1,10),(3,1,8),(4,2,5),(5,2,9),(6,2,5),(7,3,7)`)
	// Fast path: ROW_NUMBER + RANK share the same partition/order, with WHERE.
	rs := testQuery(t, db, `SELECT id, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY score DESC) AS rn, RANK() OVER (PARTITION BY dept ORDER BY score DESC) AS rk FROM scores WHERE score >= 5 LIMIT 5`)
	want := [][]int64{{1, 1, 1}, {2, 2, 1}, {3, 3, 3}, {4, 2, 2}, {5, 1, 1}}
	if len(rs.Rows) != len(want) {
		t.Fatalf("rows=%d want %d: %+v", len(rs.Rows), len(want), rs.Rows)
	}
	for i, w := range want {
		for j := 0; j < 3; j++ {
			if got := asI64(t, cell(t, rs, i, j)); got != w[j] {
				t.Fatalf("row %d col %d: got %d want %d (%+v)", i, j, got, w[j], rs.Rows)
			}
		}
	}
	// OFFSET is applied to the retained target set.
	rs = testQuery(t, db, `SELECT id, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY score DESC) AS rn FROM scores LIMIT 2 OFFSET 1`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 2 || asI64(t, cell(t, rs, 0, 1)) != 2 || asI64(t, cell(t, rs, 0, 0)) != 2 {
		t.Fatalf("offset rows: %+v", rs.Rows)
	}
	// Outer ORDER BY falls back to the general engine but yields same ranks.
	rs = testQuery(t, db, `SELECT id, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY score DESC) AS rn FROM scores ORDER BY id LIMIT 4`)
	if len(rs.Rows) != 4 || asI64(t, cell(t, rs, 0, 1)) != 1 || asI64(t, cell(t, rs, 1, 1)) != 2 || asI64(t, cell(t, rs, 2, 1)) != 3 || asI64(t, cell(t, rs, 3, 1)) != 2 {
		t.Fatalf("outer order fallback: %+v", rs.Rows)
	}
}

func TestFastWindowExtendedLagRankTiesAndEmpty(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE win_ext (id BIGINT PRIMARY KEY, cat VARCHAR(8), score INT NULL)`)
	testExec(t, db, `INSERT INTO win_ext VALUES
		(1,'a',10),(2,'a',10),(3,'a',NULL),(4,'a',4),
		(5,'b',7),(6,'b',7),(7,'b',2)`)

	// DENSE_RANK ties, NULL ordering and outer ORDER BY top-K with offset.
	q := `SELECT id, cat, score,
	             DENSE_RANK() OVER (PARTITION BY cat ORDER BY score DESC) AS dr,
	             LAG(score, 1, -1) OVER (PARTITION BY cat ORDER BY score DESC, id) AS prev_score
	      FROM win_ext
	      ORDER BY cat, dr, id LIMIT 4 OFFSET 1`
	db.ClearQueryCache()
	before := db.ExecutionCounters()
	rs := testQuery(t, db, q)
	after := db.ExecutionCounters()
	if after.TopKStreamed-before.TopKStreamed == 0 {
		t.Fatalf("expected extended window fast path; before=%+v after=%+v", before, after)
	}
	if len(rs.Rows) != 4 {
		t.Fatalf("rows=%v", rs.Rows)
	}
	// DESC on score places NULL last. cat=a: ids 1,2 (dr1), 4 (dr2), 3 (dr3).
	// Full order -> [1,2,4,3,5,6,7]; offset 1 limit 4 -> ids 2,4,3,5.
	wantIDs := []int64{2, 4, 3, 5}
	wantDR := []int64{1, 2, 3, 1}
	wantPrev := []any{int64(10), int64(10), int64(4), int64(-1)}
	for i := range wantIDs {
		if asI64(t, cell(t, rs, i, 0)) != wantIDs[i] || asI64(t, cell(t, rs, i, 3)) != wantDR[i] || cell(t, rs, i, 4) != wantPrev[i] {
			t.Fatalf("row %d=%v want id=%d dr=%d prev=%v", i, rs.Rows[i], wantIDs[i], wantDR[i], wantPrev[i])
		}
	}

	// Empty input still yields no rows through the extended path.
	empty := testQuery(t, db, `SELECT id, LAG(score) OVER (ORDER BY id) AS prev FROM win_ext WHERE id < 0 ORDER BY id LIMIT 5`)
	if len(empty.Rows) != 0 {
		t.Fatalf("empty rows=%v", empty.Rows)
	}
}
