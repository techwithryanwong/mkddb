package mkddb

import (
	"fmt"
	"testing"
)

// Three-way and four-way inner joins with GROUP BY stream through the
// multi-join fast path without materializing a combined relation.
func TestFastMultiJoinAggregate(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE users (id INT PRIMARY KEY, country VARCHAR(16))`)
	testExec(t, db, `CREATE TABLE posts (id INT PRIMARY KEY, user_id INT)`)
	testExec(t, db, `CREATE TABLE post_hashtags (post_id INT, tag_id INT)`)
	testExec(t, db, `CREATE TABLE hashtags (id INT PRIMARY KEY, tag VARCHAR(16))`)
	testExec(t, db, `INSERT INTO users VALUES (1,'US'),(2,'UK'),(3,'US')`)
	testExec(t, db, `INSERT INTO posts VALUES (10,1),(11,2),(12,3)`)
	testExec(t, db, `INSERT INTO post_hashtags VALUES (10,100),(11,100),(12,200)`)
	testExec(t, db, `INSERT INTO hashtags VALUES (100,'go'),(200,'sql')`)
	testExec(t, db, `ANALYZE TABLE users,posts,post_hashtags,hashtags`)

	before := db.ReadPathCounters()
	rs := testQuery(t, db, `SELECT u.country, ph.tag_id, h.tag, COUNT(*) AS uses
		FROM post_hashtags ph
		JOIN posts p ON p.id = ph.post_id
		JOIN users u ON u.id = p.user_id
		JOIN hashtags h ON h.id = ph.tag_id
		GROUP BY u.country, ph.tag_id, h.tag
		ORDER BY u.country, ph.tag_id`)
	want := [][]any{
		{"UK", int64(100), "go", int64(1)},
		{"US", int64(100), "go", int64(1)},
		{"US", int64(200), "sql", int64(1)},
	}
	if len(rs.Rows) != len(want) {
		t.Fatalf("rows=%v want %v", rs.Rows, want)
	}
	for i := range want {
		for j := range want[i] {
			if fmt.Sprint(rs.Rows[i][j]) != fmt.Sprint(want[i][j]) {
				t.Fatalf("row %d col %d = %v (%T), want %v", i, j, rs.Rows[i][j], rs.Rows[i][j], want[i][j])
			}
		}
	}
	if after := db.ReadPathCounters(); after.JoinHashJoin <= before.JoinHashJoin {
		t.Fatalf("multi-join aggregate did not use the streaming hash path")
	}
}

// Functional equi-joins hash the expression key once per row instead of
// comparing every left/right pair in the generic interpreter.
func TestExpressionEquiJoinHashPlan(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE d (day VARCHAR(16) PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE o (id INT PRIMARY KEY, placed_at DATETIME, amt INT)`)
	testExec(t, db, `INSERT INTO d VALUES ('2026-12-01'),('2026-12-02'),('2026-12-03')`)
	testExec(t, db, `INSERT INTO o VALUES (1,'2026-12-01 10:00:00',5),(2,'2026-12-01 18:00:00',7),(3,'2026-12-03 09:00:00',11)`)
	testExec(t, db, `ANALYZE TABLE d,o`)

	rs := testQuery(t, db, `SELECT d.day, COUNT(o.id) AS orders, COALESCE(SUM(o.amt),0) AS total
		FROM d LEFT JOIN o ON DATE(o.placed_at) = d.day
		GROUP BY d.day ORDER BY d.day`)
	want := [][]any{
		{"2026-12-01", int64(2), int64(12)},
		{"2026-12-02", int64(0), int64(0)},
		{"2026-12-03", int64(1), int64(11)},
	}
	if len(rs.Rows) != len(want) {
		t.Fatalf("rows=%v want %v", rs.Rows, want)
	}
	for i := range want {
		for j := range want[i] {
			if fmt.Sprint(rs.Rows[i][j]) != fmt.Sprint(want[i][j]) {
				t.Fatalf("row %d col %d = %v, want %v", i, j, rs.Rows[i][j], want[i][j])
			}
		}
	}
}

// ANALYZE TABLE warms every declared secondary B+tree so the first query
// touching an index does not pay a cold full-table build inside query time.
func TestAnalyzeWarmsSecondaryIndexes(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE w (id INT PRIMARY KEY, tenant_id INT, email VARCHAR(64), status VARCHAR(16), KEY idx_email (email), KEY idx_tenant_status (tenant_id, status))`)
	testExec(t, db, `INSERT INTO w VALUES (1,10,'a@x.test','active'),(2,10,'b@x.test','disabled')`)
	testExec(t, db, `ANALYZE TABLE w`)

	db.secIdxMu.Lock()
	defer db.secIdxMu.Unlock()
	for _, key := range []string{"email", "tenant_id,status"} {
		c := db.secIdx["w"][key]
		if c == nil || c.spec != nil {
			t.Fatalf("secondary index %q not warmed by ANALYZE TABLE", key)
		}
	}
}
