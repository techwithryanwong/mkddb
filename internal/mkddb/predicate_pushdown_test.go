package mkddb

import (
	"fmt"
	"strings"
	"testing"
)

func seedPushdownTables(t *testing.T, db *DB) {
	t.Helper()
	testExec(t, db, `CREATE TABLE pd_posts (
		id BIGINT PRIMARY KEY,
		user_id BIGINT NOT NULL,
		status VARCHAR(12) NOT NULL,
		created_at DATETIME NOT NULL,
		title VARCHAR(24) NOT NULL,
		KEY idx_pd_posts_status_created (status, created_at),
		KEY idx_pd_posts_user_created (user_id, created_at)
	)`)
	testExec(t, db, `CREATE TABLE pd_comments (
		id BIGINT PRIMARY KEY,
		post_id BIGINT NOT NULL,
		user_id BIGINT NOT NULL,
		status VARCHAR(12) NOT NULL,
		created_at DATETIME NOT NULL,
		body VARCHAR(24) NOT NULL,
		KEY idx_pd_comments_status_created (status, created_at),
		KEY idx_pd_comments_post_created (post_id, created_at),
		KEY idx_pd_comments_user_created (user_id, created_at)
	)`)
	var pvals []string
	for i := 1; i <= 600; i++ {
		status := "hidden"
		if i <= 20 {
			status = "published"
		}
		pvals = append(pvals, fmt.Sprintf("(%d, %d, '%s', '2026-12-%02d 10:00:00', 'post %d')", i, i, status, (i%20)+1, i))
	}
	testExec(t, db, "INSERT INTO pd_posts VALUES "+strings.Join(pvals, ","))
	var cvals []string
	for i := 1; i <= 3000; i++ {
		status := "visible"
		if i <= 12 {
			status = "spam"
		}
		cvals = append(cvals, fmt.Sprintf("(%d, %d, %d, '%s', '2026-12-%02d 11:00:00', 'comment %d')", i, (i%600)+1, (i%50)+1, status, (i%20)+1, i))
	}
	testExec(t, db, "INSERT INTO pd_comments VALUES "+strings.Join(cvals, ","))
}

func TestJoinWherePushdownUsesIndexesAndPreservesResults(t *testing.T) {
	db := testDB(t)
	seedPushdownTables(t, db)

	where := `c.status = 'spam' AND c.created_at >= '2026-12-10 00:00:00' AND p.status = 'published'`
	q := `SELECT c.id, p.id FROM pd_comments c JOIN pd_posts p ON p.id = c.post_id WHERE ` + where + ` ORDER BY c.id`
	// Warm the secondary-index caches first (base index build is a full scan);
	// the measured query must only visit narrow candidate ranges.
	_ = testQuery(t, db, q)
	db.ClearQueryCache()
	beforeComments := db.perfSnapshotTableIO()["pd_comments"].RowsRead
	beforePosts := db.perfSnapshotTableIO()["pd_posts"].RowsRead
	rs := testQuery(t, db, q)
	commentsRead := db.perfSnapshotTableIO()["pd_comments"].RowsRead - beforeComments
	postsRead := db.perfSnapshotTableIO()["pd_posts"].RowsRead - beforePosts

	// Expected result computed via an equivalent non-reordered query shape.
	expected := testQuery(t, db, `SELECT c.id, p.id FROM pd_posts p JOIN pd_comments c ON c.post_id = p.id WHERE `+where+` ORDER BY c.id`)
	if len(rs.Rows) != len(expected.Rows) || len(rs.Rows) == 0 {
		t.Fatalf("join rows=%v want %d rows", rs.Rows, len(expected.Rows))
	}
	if commentsRead >= 1000 {
		t.Fatalf("comments scan read %d rows; pushdown should use idx_pd_comments_status_created", commentsRead)
	}
	if postsRead >= 600 {
		t.Fatalf("posts scan read %d rows; pushdown should use idx_pd_posts_status_created", postsRead)
	}
	// Sanity: only spam comments in the date range can join published posts (spam ids 1..12,
	// created_at days 2..13; published post ids 1..20).
	want := 0
	for i := 1; i <= 12; i++ {
		if (i%20)+1 >= 10 {
			post := (i % 600) + 1
			if post <= 20 {
				want++
			}
		}
	}
	if len(rs.Rows) != want {
		t.Fatalf("join rows=%d want %d (rows=%v)", len(rs.Rows), want, rs.Rows)
	}
}

func TestJoinOnPushdownAndOuterJoinSafety(t *testing.T) {
	db := testDB(t)
	seedPushdownTables(t, db)

	// INNER JOIN ON-only predicate on right side is pushed into right table.
	q := `SELECT c.id, p.id FROM pd_posts p JOIN pd_comments c
		ON c.post_id = p.id AND c.status = 'spam'
		WHERE p.status = 'published' ORDER BY c.id`
	_ = testQuery(t, db, q) // warm index caches
	db.ClearQueryCache()
	before := db.perfSnapshotTableIO()["pd_comments"].RowsRead
	rs := testQuery(t, db, q)
	read := db.perfSnapshotTableIO()["pd_comments"].RowsRead - before
	if read >= 1000 {
		t.Fatalf("ON pushdown scanned %d comments rows; expected index candidate scan", read)
	}
	if len(rs.Rows) == 0 {
		t.Fatalf("ON pushdown returned no rows")
	}
	for _, row := range rs.Rows {
		pid := asI64(t, row[1])
		if pid < 1 || pid > 20 {
			t.Fatalf("ON pushdown returned non-published post id %d", pid)
		}
	}

	// LEFT JOIN ON predicate must NOT push into the nullable side: every left
	// row must still appear (null-extended when no matching spam comment).
	rs = testQuery(t, db, `SELECT COUNT(*) FROM pd_posts p LEFT JOIN pd_comments c
		ON c.post_id = p.id AND c.status = 'spam'`)
	if got := asI64(t, cell(t, rs, 0, 0)); got != 600 {
		t.Fatalf("LEFT JOIN ON rows=%d want 600 (null-extended rows preserved)", got)
	}

	// WHERE on nullable side of LEFT JOIN must NOT drop null-extended rows
	// incorrectly: c.id IS NULL should return unmatched posts.
	rs = testQuery(t, db, `SELECT p.id FROM pd_posts p LEFT JOIN pd_comments c ON c.post_id = p.id
		WHERE c.id IS NULL AND p.id <= 3 ORDER BY p.id`)
	// All posts 1..3 have at least one comment (ids 1..3000 mod 600), so expect 0.
	if len(rs.Rows) != 0 {
		t.Fatalf("LEFT JOIN null filter rows=%v want none", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT p.id FROM pd_posts p LEFT JOIN pd_comments c ON c.post_id = p.id AND c.status = 'spam'
		WHERE c.id IS NULL AND p.id <= 25 ORDER BY p.id`)
	// Posted ids 1..20 have comments; post 21..25 have only non-spam comments,
	// so none match spam -> they appear as c.id NULL. For p.id<=20 some also
	// have spam rows only if comment id<=12 maps to post_id (i%600)+1 <= 13.
	rsSpam := testQuery(t, db, `SELECT p.id FROM pd_posts p LEFT JOIN pd_comments c ON c.post_id = p.id AND c.status = 'spam'
		WHERE c.id IS NULL AND p.id >= 21 AND p.id <= 25 ORDER BY p.id`)
	if len(rsSpam.Rows) != 5 {
		t.Fatalf("LEFT JOIN ON non-spam null rows=%v want posts 21..25", rsSpam.Rows)
	}
}

func TestDerivedTablePushdownRespectsBarriers(t *testing.T) {
	db := testDB(t)
	seedPushdownTables(t, db)

	// Outer predicate on derived output columns is rewritten into the inner
	// query and picks up the base-table index.
	dq := `SELECT p.id, p.status FROM (SELECT id, status, user_id FROM pd_posts) p
		WHERE p.status = 'published' AND p.user_id <= 20 ORDER BY p.id`
	_ = testQuery(t, db, dq) // warm index cache
	db.ClearQueryCache()
	before := db.perfSnapshotTableIO()["pd_posts"].RowsRead
	rs := testQuery(t, db, dq)
	read := db.perfSnapshotTableIO()["pd_posts"].RowsRead - before
	if len(rs.Rows) != 20 {
		t.Fatalf("derived pushdown rows=%d want 20", len(rs.Rows))
	}
	if read >= 600 {
		t.Fatalf("derived pushdown scanned %d posts rows; expected index candidate scan", read)
	}

	// Aggregate derived table is a pushdown barrier: HAVING/WHERE after the
	// aggregation must not move below GROUP BY.
	rs = testQuery(t, db, `SELECT d.status, d.cnt FROM (
		SELECT status, COUNT(*) AS cnt FROM pd_posts GROUP BY status
	) d WHERE d.status = 'published'`)
	if len(rs.Rows) != 1 || asStr(rs.Rows[0][0]) != "published" || asI64(t, rs.Rows[0][1]) != 20 {
		t.Fatalf("aggregate derived rows=%v want published/20", rs.Rows)
	}
	// DISTINCT and LIMIT derived tables are also pushdown barriers.
	rs = testQuery(t, db, `SELECT d.id FROM (SELECT id FROM pd_posts ORDER BY id LIMIT 5) d WHERE d.id = 3`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 3 {
		t.Fatalf("limit derived rows=%v want [3]", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT d.user_id FROM (SELECT DISTINCT user_id FROM pd_posts) d WHERE d.user_id <= 3 ORDER BY d.user_id`)
	if len(rs.Rows) != 3 {
		t.Fatalf("distinct derived rows=%v want 3 users", rs.Rows)
	}

	// Derived table joined to a base table: outer WHERE splits across aliases.
	rs = testQuery(t, db, `SELECT d.id, c.id FROM (
		SELECT id, status FROM pd_posts WHERE status = 'published'
	) d JOIN pd_comments c ON c.post_id = d.id
	WHERE c.status = 'spam' AND d.id <= 20 ORDER BY c.id`)
	if len(rs.Rows) == 0 {
		t.Fatalf("derived join returned no rows")
	}
	for _, row := range rs.Rows {
		if asI64(t, row[0]) < 1 || asI64(t, row[0]) > 20 {
			t.Fatalf("derived join unexpected post id %v", row[0])
		}
	}
}

func TestUncorrelatedSubqueryWithJoinIsCachedOnce(t *testing.T) {
	db := testDB(t)
	seedPushdownTables(t, db)

	before := db.ExecutionCounters()
	rs := testQuery(t, db, `SELECT p.id FROM pd_posts p WHERE p.status = 'published'
		AND p.id IN (
			SELECT c.post_id FROM pd_comments c JOIN pd_posts p2 ON p2.id = c.post_id
			WHERE c.status = 'spam' AND p2.status = 'published'
		)
		ORDER BY p.id`)
	after := db.ExecutionCounters()
	if len(rs.Rows) == 0 {
		t.Fatalf("uncorrelated join subquery returned no rows")
	}
	if after.SubqueryCacheBuilds-before.SubqueryCacheBuilds != 1 {
		t.Fatalf("subquery cache builds delta=%d want 1 (cached once for whole statement)", after.SubqueryCacheBuilds-before.SubqueryCacheBuilds)
	}
	// The same query with EXISTS (uncorrelated join inside) also caches once.
	before = after
	rs2 := testQuery(t, db, `SELECT p.id FROM pd_posts p WHERE p.status = 'published'
		AND EXISTS (
			SELECT 1 FROM pd_comments c JOIN pd_posts p2 ON p2.id = c.post_id
			WHERE c.status = 'spam' AND p2.status = 'published'
		)
		ORDER BY p.id`)
	after = db.ExecutionCounters()
	if len(rs2.Rows) == 0 {
		t.Fatalf("uncorrelated exists join subquery returned no rows")
	}
	if after.SubqueryCacheBuilds-before.SubqueryCacheBuilds != 1 {
		t.Fatalf("exists cache builds delta=%d want 1", after.SubqueryCacheBuilds-before.SubqueryCacheBuilds)
	}

	// Truly correlated subquery (qualified outer reference inside join) still
	// evaluates per outer row correctly.
	rs3 := testQuery(t, db, `SELECT p.id FROM pd_posts p WHERE p.status = 'published'
		AND EXISTS (
			SELECT 1 FROM pd_comments c JOIN pd_posts p2 ON p2.id = c.post_id
			WHERE c.post_id = p.id AND c.status = 'spam'
		)
		ORDER BY p.id`)
	if len(rs3.Rows) == 0 {
		t.Fatalf("correlated join subquery returned no rows")
	}
	for _, row := range rs3.Rows {
		id := asI64(t, row[0])
		if id > 20 {
			t.Fatalf("correlated exists returned non-published post %d", id)
		}
	}
}

func TestDerivedSubqueryUpdatePushdown(t *testing.T) {
	db := testDB(t)
	seedPushdownTables(t, db)
	testExec(t, db, `CREATE TABLE pd_updates (
		post_id BIGINT PRIMARY KEY,
		hidden_comments INT NOT NULL DEFAULT 0
	)`)
	var vals []string
	for i := 1; i <= 600; i++ {
		vals = append(vals, fmt.Sprintf("(%d, 0)", i))
	}
	testExec(t, db, "INSERT INTO pd_updates VALUES "+strings.Join(vals, ","))

	// Warm the comments status index so measured reads exclude the base build.
	_ = testQuery(t, db, `SELECT COUNT(*) FROM pd_comments WHERE status = 'spam' AND created_at >= '2026-12-01 00:00:00'`)
	// Q0348 shape: UPDATE target join (derived aggregated subquery) with
	// WHERE predicates on both the base target and derived tables.
	beforePosts := db.perfSnapshotTableIO()["pd_posts"].RowsRead
	beforeComments := db.perfSnapshotTableIO()["pd_comments"].RowsRead
	res := testExec(t, db, `UPDATE pd_updates u
		LEFT JOIN (
			SELECT c.post_id AS pid, COUNT(*) AS cnt
			FROM pd_comments c
			WHERE c.status = 'spam' AND c.created_at >= '2026-12-01 00:00:00'
			GROUP BY c.post_id
		) r ON r.pid = u.post_id
		SET u.hidden_comments = COALESCE(r.cnt, 0)
		WHERE u.post_id IN (1, 2, 3, 4, 5)`)
	if res.RowsAffected != 4 {
		t.Fatalf("derived update affected=%d want 4 (post 1 unchanged)", res.RowsAffected)
	}
	postsRead := db.perfSnapshotTableIO()["pd_posts"].RowsRead - beforePosts
	commentsRead := db.perfSnapshotTableIO()["pd_comments"].RowsRead - beforeComments
	if postsRead >= 600 {
		t.Fatalf("derived update posts read %d; expected target pk pushdown", postsRead)
	}
	if commentsRead >= 1500 {
		t.Fatalf("derived update comments read %d; expected inner spam predicate pushdown/index", commentsRead)
	}
	rs := testQuery(t, db, `SELECT post_id, hidden_comments FROM pd_updates WHERE post_id IN (1,2,3,4,5) ORDER BY post_id`)
	// Spam comments ids 1..12 -> post_id = (i%600)+1 -> 2..13.
	if len(rs.Rows) != 5 {
		t.Fatalf("derived update select rows=%v", rs.Rows)
	}
	for _, row := range rs.Rows {
		pid := asI64(t, row[0])
		cnt := asI64(t, row[1])
		wantCnt := int64(0)
		for i := 1; i <= 12; i++ {
			if int64((i%600)+1) == pid {
				wantCnt++
			}
		}
		if cnt != wantCnt {
			t.Fatalf("post %d hidden_comments=%d want %d", pid, cnt, wantCnt)
		}
	}
}
