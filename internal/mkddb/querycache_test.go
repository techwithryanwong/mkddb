package mkddb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestQueryResultCacheHitCopyAndInvalidation(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE t (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `CREATE TABLE other (id BIGINT PRIMARY KEY, w INT)`)
	testExec(t, db, `INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)`)
	q := `SELECT COUNT(*), SUM(v) FROM t`

	rs1 := testQuery(t, db, q)
	if asI64(t, cell(t, rs1, 0, 0)) != 3 || asI64(t, cell(t, rs1, 0, 1)) != 60 {
		t.Fatalf("first query: %+v", rs1.Rows)
	}
	rs2 := testQuery(t, db, q)
	if asI64(t, cell(t, rs2, 0, 0)) != 3 || asI64(t, cell(t, rs2, 0, 1)) != 60 {
		t.Fatalf("second query: %+v", rs2.Rows)
	}
	// Mutating a returned result must not corrupt the cached copy.
	rs2.Rows[0][1] = int64(-999)
	rs3 := testQuery(t, db, q)
	if asI64(t, cell(t, rs3, 0, 1)) != 60 {
		t.Fatalf("cached copy mutated: %+v", rs3.Rows)
	}
	hits, misses := db.QueryCacheStats()
	if hits == 0 {
		t.Fatalf("expected cache hits, got hits=%d misses=%d", hits, misses)
	}
	// A write to an unrelated table must NOT invalidate cached results that
	// depend only on table t.
	testExec(t, db, `INSERT INTO other VALUES (1, 100)`)
	hitsBefore, missesBefore := db.QueryCacheStats()
	rsOther := testQuery(t, db, q)
	hitsAfter, missesAfter := db.QueryCacheStats()
	if hitsAfter <= hitsBefore || missesAfter != missesBefore {
		t.Fatalf("unrelated write invalidated cache: hits %d->%d misses %d->%d", hitsBefore, hitsAfter, missesBefore, missesAfter)
	}
	if asI64(t, cell(t, rsOther, 0, 0)) != 3 {
		t.Fatalf("unrelated write changed cached result: %+v", rsOther.Rows)
	}
	// A write to table t invalidates cached results that depend on t.
	testExec(t, db, `INSERT INTO t VALUES (4, 40)`)
	rs4 := testQuery(t, db, q)
	if asI64(t, cell(t, rs4, 0, 0)) != 4 || asI64(t, cell(t, rs4, 0, 1)) != 100 {
		t.Fatalf("stale cache after insert: %+v", rs4.Rows)
	}
	testExec(t, db, `UPDATE t SET v = 0 WHERE id = 4`)
	rs5 := testQuery(t, db, q)
	if asI64(t, cell(t, rs5, 0, 1)) != 60 {
		t.Fatalf("stale cache after update: %+v", rs5.Rows)
	}
	testExec(t, db, `DELETE FROM t WHERE id = 4`)
	rs6 := testQuery(t, db, q)
	if asI64(t, cell(t, rs6, 0, 0)) != 3 {
		t.Fatalf("stale cache after delete: %+v", rs6.Rows)
	}

	// Parameterized queries (prepared input) and volatile/no-FROM queries are not cached.
	pq := testQuery(t, db, `SELECT COUNT(*) FROM t WHERE v > ?`, 5)
	if asI64(t, cell(t, pq, 0, 0)) != 3 {
		t.Fatalf("param query: %+v", pq.Rows)
	}
	beforeHits, _ := db.QueryCacheStats()
	_ = testQuery(t, db, `SELECT NOW(), COUNT(*) FROM t`)
	afterHits, _ := db.QueryCacheStats()
	if afterHits != beforeHits {
		t.Fatalf("volatile query should not hit cache")
	}
	// Disabling the cache stops further hits.
	db.SetQueryResultCacheLimit(0)
	expectHits, _ := db.QueryCacheStats()
	rs7 := testQuery(t, db, q)
	rs8 := testQuery(t, db, q)
	if asI64(t, cell(t, rs7, 0, 0)) != 3 || asI64(t, cell(t, rs8, 0, 0)) != 3 {
		t.Fatalf("disabled cache results: %+v %+v", rs7.Rows, rs8.Rows)
	}
	finalHits, _ := db.QueryCacheStats()
	if finalHits != expectHits {
		t.Fatalf("cache hit while disabled: %d -> %d", expectHits, finalHits)
	}
}

func TestQueryStatementContextCancellation(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE t (id BIGINT PRIMARY KEY, v INT)`)
	vals := make([][2]any, 0, 2000)
	rows := make([][]any, 0, 2000)
	for i := 1; i <= 2000; i++ {
		vals = append(vals, [2]any{int64(i), int64(i)})
		rows = append(rows, []any{int64(i), int64(i)})
	}
	// Build one multi-row statement through ExecStatement using a parsed INSERT.
	testExec(t, db, `INSERT INTO t VALUES `+buildInsertValues(rows))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	st, err := db.ParseCached(`SELECT id, v FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.QueryStatementContext(ctx, st, `SELECT id, v FROM t`); err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	// Background/no-deadline query still succeeds.
	if _, err := db.QueryStatementContext(context.Background(), st, `SELECT id, v FROM t`); err != nil {
		t.Fatalf("background query: %v", err)
	}
}

func buildInsertValues(rows [][]any) string {
	var b strings.Builder
	for i, r := range rows {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%v,%v)", r[0], r[1])
	}
	return b.String()
}

func TestStreamSelectContext(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE s (id BIGINT PRIMARY KEY, v INT)`)
	rows := make([][]any, 0, 1200)
	for i := 1; i <= 1200; i++ {
		rows = append(rows, []any{int64(i), int64(i * 2)})
	}
	testExec(t, db, `INSERT INTO s VALUES `+buildInsertValues(rows))
	st, err := db.ParseCached(`SELECT id, v FROM s`)
	if err != nil {
		t.Fatal(err)
	}
	var cols []string
	var got int64
	handled, err := db.StreamSelectContext(context.Background(), st, `SELECT id, v FROM s`, nil,
		func(names []string) error { cols = append([]string(nil), names...); return nil },
		func(row []any) error {
			got++
			if len(row) != 2 || asI64(t, row[0]) != got || asI64(t, row[1]) != got*2 {
				t.Fatalf("stream row %d: %+v", got, row)
			}
			return nil
		})
	if err != nil || !handled || got != 1200 || len(cols) != 2 || cols[0] != "id" {
		t.Fatalf("stream handled=%v got=%d cols=%v err=%v", handled, got, cols, err)
	}
	// Point lookups and small LIMITs stay on the materialized fast path.
	stPoint, _ := db.ParseCached(`SELECT id, v FROM s WHERE id = 5`)
	handled, _ = db.StreamSelectContext(context.Background(), stPoint, `SELECT id, v FROM s WHERE id = 5`, nil, nil, nil)
	if handled {
		t.Fatal("point lookup should not stream")
	}
	stLim, _ := db.ParseCached(`SELECT id, v FROM s LIMIT 100`)
	handled, _ = db.StreamSelectContext(context.Background(), stLim, `SELECT id, v FROM s LIMIT 100`, nil, nil, nil)
	if handled {
		t.Fatal("small LIMIT should not stream")
	}
}

func TestAsyncWALWritesAndReopen(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	db.SetAsyncWAL(5 * time.Millisecond)
	testExec(t, db, `CREATE TABLE a (id BIGINT PRIMARY KEY, v INT)`)
	for i := 0; i < 50; i++ {
		testExec(t, db, `INSERT INTO a VALUES (?, ?)`, i+1, i)
	}
	tx, err := db.Query(`SELECT COUNT(*) FROM a`)
	if err != nil || asI64(t, cell(t, tx, 0, 0)) != 50 {
		t.Fatalf("count: %+v err=%v", tx, err)
	}
	time.Sleep(20 * time.Millisecond)
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	rs, err := db2.Query(`SELECT COUNT(*) FROM a`)
	if err != nil || asI64(t, cell(t, rs, 0, 0)) != 50 {
		t.Fatalf("reopened count: %+v err=%v", rs, err)
	}
}
