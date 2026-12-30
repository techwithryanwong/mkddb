package mkddb

import (
	"testing"
)

func TestDateTimeLiteralComparisonsOnSecondaryIndexes(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE events (
		id BIGINT PRIMARY KEY,
		status VARCHAR(16) NOT NULL,
		created_at DATETIME NOT NULL,
		due_date DATE,
		KEY idx_events_created (created_at),
		KEY idx_events_status_created (status, created_at)
	)`)
	testExec(t, db, `INSERT INTO events VALUES
		(1, 'done',  '2024-06-15 08:30:00', '2024-06-20'),
		(2, 'done',  '2025-01-10 12:00:00', '2025-01-15'),
		(3, 'open',  '2025-02-01 00:00:00', '2025-02-01'),
		(4, 'open',  '2026-12-20 12:30:00', '2026-12-20')`)

	cases := []struct {
		sql  string
		want int64
	}{
		{`SELECT COUNT(*) FROM events WHERE created_at >= '2025-01-01 00:00:00'`, 3},
		{`SELECT COUNT(*) FROM events WHERE created_at >= '2024-01-01 00:00:00'`, 4},
		{`SELECT COUNT(*) FROM events WHERE created_at < '2025-01-01 00:00:00'`, 1},
		{`SELECT COUNT(*) FROM events WHERE created_at = '2026-12-20 12:30:00'`, 1},
		{`SELECT COUNT(*) FROM events WHERE created_at BETWEEN '2025-01-01 00:00:00' AND '2025-12-31 23:59:59'`, 2},
		{`SELECT COUNT(*) FROM events WHERE created_at >= '2025-01-01' AND created_at < '2026-01-01'`, 2},
		{`SELECT COUNT(*) FROM events WHERE status = 'done' AND created_at >= '2025-01-01 00:00:00'`, 1},
		{`SELECT COUNT(*) FROM events WHERE created_at >= '2025-01-01 00:00:00' AND created_at <= '2025-02-01 00:00:00'`, 2},
		{`SELECT COUNT(*) FROM events WHERE '2025-01-01 00:00:00' <= created_at`, 3},
		{`SELECT COUNT(*) FROM events WHERE due_date >= '2025-01-01'`, 3},
	}
	for _, tc := range cases {
		rs := testQuery(t, db, tc.sql)
		if got := asI64(t, cell(t, rs, 0, 0)); got != tc.want {
			t.Fatalf("query %q count=%d want %d", tc.sql, got, tc.want)
		}
	}

	rs := testQuery(t, db, `SELECT id FROM events WHERE created_at >= '2025-01-01 00:00:00' ORDER BY id`)
	if len(rs.Rows) != 3 || asI64(t, cell(t, rs, 0, 0)) != 2 || asI64(t, cell(t, rs, 1, 0)) != 3 || asI64(t, cell(t, rs, 2, 0)) != 4 {
		t.Fatalf("ordered index scan rows=%v", rs.Rows)
	}

	rs = testQuery(t, db, `SELECT COUNT(*) FROM events WHERE created_at >= ?`, "2025-01-01 00:00:00")
	if got := asI64(t, cell(t, rs, 0, 0)); got != 3 {
		t.Fatalf("prepared index count=%d want 3", got)
	}

	// Covering index scan path evaluates the same typed predicate.
	rs = testQuery(t, db, `SELECT created_at FROM events WHERE created_at >= '2025-01-01 00:00:00' ORDER BY created_at LIMIT 2`)
	if len(rs.Rows) != 2 {
		t.Fatalf("covering index rows=%d want 2", len(rs.Rows))
	}
}

func TestTemporalAggregateResultMetadata(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE events (id BIGINT PRIMARY KEY, created_at DATETIME NOT NULL, due_date DATE NOT NULL)`)
	testExec(t, db, `INSERT INTO events VALUES
		(1, '2024-06-15 08:30:00', '2024-06-20'),
		(2, '2026-12-20 12:30:00', '2026-12-20')`)

	rs := testQuery(t, db, `SELECT MIN(created_at), MAX(created_at), MIN(due_date), MAX(due_date) FROM events`)
	if !rs.ColMeta[0].HasType || rs.ColMeta[0].Type.Kind != TypeDateTime {
		t.Fatalf("MIN(datetime) meta=%+v want DateTime", rs.ColMeta[0])
	}
	if !rs.ColMeta[1].HasType || rs.ColMeta[1].Type.Kind != TypeDateTime {
		t.Fatalf("MAX(datetime) meta=%+v want DateTime", rs.ColMeta[1])
	}
	if !rs.ColMeta[2].HasType || rs.ColMeta[2].Type.Kind != TypeDate {
		t.Fatalf("MIN(date) meta=%+v want Date", rs.ColMeta[2])
	}
	if !rs.ColMeta[3].HasType || rs.ColMeta[3].Type.Kind != TypeDate {
		t.Fatalf("MAX(date) meta=%+v want Date", rs.ColMeta[3])
	}
	minDT := asI64(t, cell(t, rs, 0, 0))
	maxDT := asI64(t, cell(t, rs, 0, 1))
	if minDT >= maxDT {
		t.Fatalf("MIN/MAX datetime order unexpected: %v", rs.Rows)
	}
}
