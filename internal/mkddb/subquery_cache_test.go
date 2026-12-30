package mkddb

import (
	"fmt"
	"strings"
	"testing"
)

func TestCorrelatedNotExistsSuggestion(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE u (id BIGINT PRIMARY KEY, name VARCHAR(32), status VARCHAR(16), follower_count INT)`)
	testExec(t, db, `CREATE TABLE follows (follower_id BIGINT, followee_id BIGINT, status VARCHAR(12), PRIMARY KEY (follower_id, followee_id))`)
	testExec(t, db, `INSERT INTO u VALUES (1,'a','active',10),(2,'b','active',20),(3,'c','active',30),(4,'d','inactive',40),(5,'e','active',50)`)
	testExec(t, db, `INSERT INTO follows VALUES (42,1,'active'),(42,3,'active')`)
	// user 42 is not in u; simulate by follower id 1 instead.
	testExec(t, db, `INSERT INTO follows VALUES (1,2,'active'),(1,3,'active')`)
	rs := testQuery(t, db, `SELECT u.id FROM u WHERE u.id <> 1 AND u.status = 'active'
		AND NOT EXISTS (SELECT 1 FROM follows f WHERE f.follower_id = 1 AND f.followee_id = u.id)
		ORDER BY u.follower_count DESC, u.id LIMIT 20`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 5 {
		t.Fatalf("not exists rows=%v want [5]", rs.Rows)
	}

	rs = testQuery(t, db, `SELECT u.id FROM u WHERE EXISTS (SELECT 1 FROM follows f WHERE f.follower_id = 1 AND f.followee_id = u.id) ORDER BY u.id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 2 || asI64(t, cell(t, rs, 1, 0)) != 3 {
		t.Fatalf("exists rows=%v want [2 3]", rs.Rows)
	}
}

func TestCorrelatedExistsTextCollation(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE accounts (id BIGINT PRIMARY KEY, name VARCHAR(32) NOT NULL)`)
	testExec(t, db, `CREATE TABLE flags (name VARCHAR(32) NOT NULL)`)
	testExec(t, db, `INSERT INTO accounts VALUES (1,'Alice'),(2,'Bob')`)
	testExec(t, db, `INSERT INTO flags VALUES ('alice')`)
	rs := testQuery(t, db, `SELECT a.id FROM accounts a WHERE NOT EXISTS (SELECT 1 FROM flags f WHERE f.name = a.name) ORDER BY a.id`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 2 {
		t.Fatalf("collation not exists rows=%v want [2]", rs.Rows)
	}
}

func TestCorrelatedCountMismatchAndUpdate(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE posts (id BIGINT PRIMARY KEY, comment_count INT NOT NULL DEFAULT 0)`)
	testExec(t, db, `CREATE TABLE comments (id BIGINT PRIMARY KEY, post_id BIGINT NOT NULL, status VARCHAR(12) NOT NULL)`)
	testExec(t, db, `INSERT INTO posts VALUES (1,2),(2,1),(3,0),(4,5)`)
	testExec(t, db, `INSERT INTO comments VALUES (1,1,'visible'),(2,1,'visible'),(3,2,'hidden'),(4,2,'visible')`)

	rs := testQuery(t, db, `SELECT p.id FROM posts p
		WHERE p.comment_count <> (SELECT COUNT(*) FROM comments c WHERE c.post_id = p.id AND c.status = 'visible')
		ORDER BY p.id`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 4 {
		t.Fatalf("count mismatch rows=%v want [4]", rs.Rows)
	}

	testExec(t, db, `UPDATE posts SET comment_count = (SELECT COUNT(*) FROM comments c WHERE c.post_id = posts.id AND c.status = 'visible') WHERE id IN (1,2,3,4)`)
	rs = testQuery(t, db, `SELECT id, comment_count FROM posts ORDER BY id`)
	if len(rs.Rows) != 4 || asI64(t, cell(t, rs, 0, 1)) != 2 || asI64(t, cell(t, rs, 1, 1)) != 1 ||
		asI64(t, cell(t, rs, 2, 1)) != 0 || asI64(t, cell(t, rs, 3, 1)) != 0 {
		t.Fatalf("updated counts rows=%v", rs.Rows)
	}
}

func TestCorrelatedScalarOrderLimitOne(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE conversations (id BIGINT PRIMARY KEY, title VARCHAR(32) NOT NULL)`)
	testExec(t, db, `CREATE TABLE messages (id BIGINT PRIMARY KEY, conversation_id BIGINT NOT NULL, body VARCHAR(64), created_at DATETIME NOT NULL, KEY idx_messages_conv_created (conversation_id, created_at))`)
	var rows []string
	for i := 1; i <= 4; i++ {
		rows = append(rows, fmt.Sprintf("(%d,'Conversation %d')", i, i))
	}
	testExec(t, db, "INSERT INTO conversations VALUES "+joinComma(rows))
	testExec(t, db, `INSERT INTO messages VALUES
		(1,1,'first','2026-12-19 10:00:00'),
		(2,1,'latest','2026-12-19 12:00:00'),
		(3,1,'middle','2026-12-19 11:00:00'),
		(4,2,'only','2026-12-19 09:00:00'),
		(5,3,'a','2026-12-19 08:00:00'),
		(6,3,'b','2026-12-19 08:00:00')`)

	rs := testQuery(t, db, `SELECT c.id,
		(SELECT m.body FROM messages m WHERE m.conversation_id = c.id ORDER BY m.created_at DESC, m.id DESC LIMIT 1) AS last_body
		FROM conversations c WHERE c.id = 1`)
	if len(rs.Rows) != 1 || asStr(cell(t, rs, 0, 1)) != "latest" {
		t.Fatalf("pushdown top1 rows=%v", rs.Rows)
	}

	// Wide outer source > 64 rows exercises the batch top-1 cache path.
	testExec(t, db, `CREATE TABLE convs_big (id BIGINT PRIMARY KEY)`)
	var bigVals, bigMsgs []string
	for i := 2; i <= 70; i++ {
		bigVals = append(bigVals, fmt.Sprintf("(%d)", i))
		bigMsgs = append(bigMsgs, fmt.Sprintf("(%d,%d,%d,'2026-12-19 10:00:00')", 100+i, i, 1000+i))
	}
	testExec(t, db, "INSERT INTO convs_big VALUES "+joinComma(bigVals))
	testExec(t, db, "INSERT INTO messages (id, conversation_id, body, created_at) VALUES "+joinComma(bigMsgs))
	rs = testQuery(t, db, `SELECT b.id,
		(SELECT m.body FROM messages m WHERE m.conversation_id = b.id ORDER BY m.created_at DESC, m.id DESC LIMIT 1) AS last_body
		FROM convs_big b ORDER BY b.id LIMIT 3`)
	if len(rs.Rows) != 3 || asStr(cell(t, rs, 0, 1)) != "1002" || asStr(cell(t, rs, 2, 1)) != "1004" {
		t.Fatalf("batch top1 rows=%v", rs.Rows)
	}
}

func TestUncorrelatedScalarSubqueryHoistAndCSE(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE uq_src (k INT NOT NULL, v INT NULL)`)
	testExec(t, db, `CREATE TABLE uq_outer (id BIGINT PRIMARY KEY, v INT NULL)`)
	testExec(t, db, `INSERT INTO uq_src VALUES (1,10),(1,20),(2,5)`)
	testExec(t, db, `INSERT INTO uq_outer VALUES (1,0),(2,0),(3,0)`)

	// Structurally identical scalar subqueries share one statement-level cache
	// across all projected rows; distinct filters remain independent.
	before := db.ExecutionCounters()
	rs := testQuery(t, db, `SELECT id,
		(SELECT SUM(v) FROM uq_src WHERE k = 1) AS a,
		(SELECT SUM(v) FROM uq_src WHERE k = 1) AS b,
		(SELECT SUM(v) FROM uq_src WHERE k = 2) AS c,
		(SELECT SUM(v) FROM uq_src WHERE k = 99) AS d
		FROM uq_outer ORDER BY id`)
	after := db.ExecutionCounters()
	if len(rs.Rows) != 3 {
		t.Fatalf("rows=%v", rs.Rows)
	}
	for i := 0; i < 3; i++ {
		if asI64(t, cell(t, rs, i, 1)) != 30 || asI64(t, cell(t, rs, i, 2)) != 30 ||
			asI64(t, cell(t, rs, i, 3)) != 5 || cell(t, rs, i, 4) != nil {
			t.Fatalf("row %d values=%v", i, rs.Rows[i])
		}
	}
	if got := after.SubqueryCacheBuilds - before.SubqueryCacheBuilds; got != 3 {
		t.Fatalf("SELECT CSE builds=%d want 3 (SUM k=1 shared, k=2, empty k=99)", got)
	}

	// UPDATE: duplicate scalar subqueries in WHERE plus a second subquery in SET.
	before = db.ExecutionCounters()
	res := testExec(t, db, `UPDATE uq_outer
		SET v = v + (SELECT SUM(x.v) FROM uq_src x WHERE x.k = 1)
		WHERE id > (SELECT COUNT(*) FROM uq_src x WHERE x.k = 1)
		  AND id <= (SELECT COUNT(*) FROM uq_src x WHERE x.k = 1) + 10`)
	after = db.ExecutionCounters()
	if res.RowsAffected != 1 {
		t.Fatalf("update affected=%d want 1", res.RowsAffected)
	}
	if got := after.SubqueryCacheBuilds - before.SubqueryCacheBuilds; got != 2 {
		t.Fatalf("UPDATE CSE builds=%d want 2", got)
	}
	rs = testQuery(t, db, `SELECT id, v FROM uq_outer ORDER BY id`)
	if asI64(t, cell(t, rs, 0, 1)) != 0 || asI64(t, cell(t, rs, 1, 1)) != 0 || asI64(t, cell(t, rs, 2, 1)) != 30 {
		t.Fatalf("updated rows=%v", rs.Rows)
	}

	// DELETE: duplicate constant subqueries in WHERE evaluate once.
	before = db.ExecutionCounters()
	res = testExec(t, db, `DELETE FROM uq_outer
		WHERE v > (SELECT MAX(x.v) FROM uq_src x)
		  AND v > (SELECT MAX(x.v) FROM uq_src x)
		  AND id > (SELECT COUNT(*) FROM uq_src x WHERE x.k = 1)`)
	after = db.ExecutionCounters()
	if res.RowsAffected != 1 {
		t.Fatalf("delete affected=%d want 1", res.RowsAffected)
	}
	if got := after.SubqueryCacheBuilds - before.SubqueryCacheBuilds; got != 2 {
		t.Fatalf("DELETE CSE builds=%d want 2", got)
	}
	rs = testQuery(t, db, `SELECT id FROM uq_outer ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 1 || asI64(t, cell(t, rs, 1, 0)) != 2 {
		t.Fatalf("remaining rows=%v", rs.Rows)
	}

	// Scalar subquery cardinality errors are preserved for hoisted queries.
	if _, err := db.Query(`SELECT (SELECT v FROM uq_src)`); err == nil || !strings.Contains(err.Error(), "more than 1 row") {
		t.Fatalf("expected cardinality error, got %v", err)
	}
}

func joinComma(parts []string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += ","
		}
		out += p
	}
	return out
}
