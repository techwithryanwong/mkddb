package mkddb

import (
	"testing"
)

func TestDateTimeLiteralComparisonsOnFullScan(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE event_log (
		id BIGINT PRIMARY KEY,
		label CHAR(16) NOT NULL,
		created_at DATETIME NOT NULL,
		due_date DATE
	)`)
	testExec(t, db, `INSERT INTO event_log VALUES
		(1, 'old',  '2024-06-15 08:30:00', '2024-06-20'),
		(2, 'mid',  '2025-01-10 12:00:00', '2025-01-15'),
		(3, 'edge', '2025-02-01 00:00:00', '2025-02-01'),
		(4, 'new',  '2026-12-20 12:30:00', '2026-12-20')`)

	for _, tc := range []struct {
		sql  string
		want int64
	}{
		{`SELECT COUNT(*) FROM event_log WHERE created_at >= '2025-01-01 00:00:00'`, 3},
		{`SELECT COUNT(*) FROM event_log WHERE created_at < '2025-01-01 00:00:00'`, 1},
		{`SELECT COUNT(*) FROM event_log WHERE created_at = '2026-12-20 12:30:00'`, 1},
		{`SELECT COUNT(*) FROM event_log WHERE created_at <= '2025-02-01 00:00:00'`, 3},
		{`SELECT COUNT(*) FROM event_log WHERE created_at > '2024-06-15 08:30:00'`, 3},
		{`SELECT COUNT(*) FROM event_log WHERE created_at != '2024-06-15 08:30:00'`, 3},
		{`SELECT COUNT(*) FROM event_log WHERE '2025-01-01 00:00:00' <= created_at`, 3},
		{`SELECT COUNT(*) FROM event_log WHERE due_date < '2025-01-01'`, 1},
		{`SELECT COUNT(*) FROM event_log WHERE due_date BETWEEN '2025-01-01' AND '2025-12-31'`, 2},
		{`SELECT COUNT(*) FROM event_log WHERE due_date IN ('2025-01-15', '2026-12-20')`, 2},
		{`SELECT COUNT(*) FROM event_log WHERE due_date NOT IN ('2025-01-15', '2026-12-20')`, 2},
		{`SELECT COUNT(*) FROM event_log WHERE '2025-01-01' <= due_date AND due_date <= '2025-12-31'`, 2},
	} {
		rs := testQuery(t, db, tc.sql)
		if got := asI64(t, cell(t, rs, 0, 0)); got != tc.want {
			t.Fatalf("query %q count=%d want %d", tc.sql, got, tc.want)
		}
	}

	rs := testQuery(t, db, `SELECT id FROM event_log WHERE created_at >= '2025-01-01 00:00:00' ORDER BY id`)
	if len(rs.Rows) != 3 || asI64(t, cell(t, rs, 0, 0)) != 2 || asI64(t, cell(t, rs, 1, 0)) != 3 || asI64(t, cell(t, rs, 2, 0)) != 4 {
		t.Fatalf("ordered date scan rows=%v", rs.Rows)
	}

	rs = testQuery(t, db, `SELECT COUNT(*) FROM event_log WHERE created_at >= ?`, "2025-01-01 00:00:00")
	if got := asI64(t, cell(t, rs, 0, 0)); got != 3 {
		t.Fatalf("prepared date literal count=%d want 3", got)
	}
}

func TestGroupBySelectAliasResolution(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE signups (
		id BIGINT PRIMARY KEY,
		created_at DATETIME NOT NULL,
		amount INT NOT NULL
	)`)
	testExec(t, db, `INSERT INTO signups VALUES
		(1, '2026-01-10 00:00:00', 100),
		(2, '2026-02-05 00:00:00', 200),
		(3, '2026-02-20 00:00:00', 50),
		(4, '2026-04-02 00:00:00', 300),
		(5, '2025-11-11 00:00:00', 75)`)

	rs := testQuery(t, db, `SELECT DATE_FORMAT(created_at, '%Y-%m') AS ym, COUNT(*) AS c
		FROM signups GROUP BY ym ORDER BY ym`)
	if len(rs.Rows) != 4 || asStr(cell(t, rs, 0, 0)) != "2025-11" || asI64(t, cell(t, rs, 0, 1)) != 1 ||
		asStr(cell(t, rs, 1, 0)) != "2026-01" || asI64(t, cell(t, rs, 1, 1)) != 1 ||
		asStr(cell(t, rs, 2, 0)) != "2026-02" || asI64(t, cell(t, rs, 2, 1)) != 2 ||
		asStr(cell(t, rs, 3, 0)) != "2026-04" || asI64(t, cell(t, rs, 3, 1)) != 1 {
		t.Fatalf("group alias rows=%v", rs.Rows)
	}

	rs = testQuery(t, db, `SELECT DATE_FORMAT(created_at, '%Y-%m') AS ym, COUNT(*) AS c
		FROM signups GROUP BY ym HAVING c >= 2 ORDER BY ym`)
	if len(rs.Rows) != 1 || asStr(cell(t, rs, 0, 0)) != "2026-02" || asI64(t, cell(t, rs, 0, 1)) != 2 {
		t.Fatalf("group alias having rows=%v", rs.Rows)
	}

	rs = testQuery(t, db, `SELECT EXTRACT(YEAR FROM created_at) AS yr, COUNT(*) AS c
		FROM signups GROUP BY yr ORDER BY yr`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 2025 || asI64(t, cell(t, rs, 0, 1)) != 1 ||
		asI64(t, cell(t, rs, 1, 0)) != 2026 || asI64(t, cell(t, rs, 1, 1)) != 4 {
		t.Fatalf("group column alias rows=%v", rs.Rows)
	}

	// Matches REALTEST Q0937's shape (CTE + expression alias in GROUP BY).
	db.SetSQLMode("ONLY_FULL_GROUP_BY")
	rs = testQuery(t, db, `WITH cohorts AS (
			SELECT id, DATE_FORMAT(created_at, '%Y-%m') AS signup_month,
			       CASE WHEN amount > 150 THEN 1 ELSE 0 END AS churned
			FROM signups WHERE created_at >= '2025-01-01 00:00:00'
		)
		SELECT CONCAT(YEAR(STR_TO_DATE(CONCAT(signup_month, '-01'), '%Y-%m-%d')), '-Q',
		              QUARTER(STR_TO_DATE(CONCAT(signup_month, '-01'), '%Y-%m-%d'))) AS signup_quarter,
		       COUNT(*) AS cohort_size, SUM(churned) AS churned,
		       ROUND(100.0 * SUM(churned) / COUNT(*), 2) AS churn_pct
		FROM cohorts GROUP BY signup_quarter ORDER BY signup_quarter`)
	if len(rs.Rows) != 3 ||
		asStr(cell(t, rs, 0, 0)) != "2025-Q4" || asI64(t, cell(t, rs, 0, 1)) != 1 || asI64(t, cell(t, rs, 0, 2)) != 0 ||
		asStr(cell(t, rs, 1, 0)) != "2026-Q1" || asI64(t, cell(t, rs, 1, 1)) != 3 || asI64(t, cell(t, rs, 1, 2)) != 1 ||
		asStr(cell(t, rs, 2, 0)) != "2026-Q2" || asI64(t, cell(t, rs, 2, 1)) != 1 || asI64(t, cell(t, rs, 2, 2)) != 1 {
		t.Fatalf("quarter alias rows=%v", rs.Rows)
	}
}

func TestInsertIgnoreSkipsDuplicateKeys(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE members (
		id BIGINT PRIMARY KEY AUTO_INCREMENT,
		tenant_id BIGINT NOT NULL,
		email VARCHAR(64) NOT NULL,
		label VARCHAR(16) NOT NULL,
		UNIQUE KEY uq_member_email (tenant_id, email)
	)`)
	testExec(t, db, `INSERT INTO members (tenant_id, email, label) VALUES
		(11, 'a@x', 'seed1'), (12, 'a@x', 'seed2')`)

	res := testExec(t, db, `INSERT IGNORE INTO members (tenant_id, email, label) VALUES
		(11, 'a@x', 'dup'), (11, 'b@x', 'keep'), (12, 'b@x', 'keep2')`)
	if res.RowsAffected != 2 {
		t.Fatalf("ignore unique affected=%d want 2", res.RowsAffected)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM members`)); got != 4 {
		t.Fatalf("ignore unique count=%d want 4", got)
	}
	if labels := mustQueryOne(t, db, `SELECT GROUP_CONCAT(label ORDER BY label) FROM members`); asStr(labels) != "keep,keep2,seed1,seed2" {
		t.Fatalf("ignore unique labels=%v", labels)
	}

	// Duplicate primary key is ignored, the following row is still inserted.
	res = testExec(t, db, `INSERT IGNORE INTO members (id, tenant_id, email, label) VALUES
		(1, 11, 'c@x', 'dup-pk'), (NULL, 11, 'd@x', 'keep3')`)
	if res.RowsAffected != 1 {
		t.Fatalf("ignore pk affected=%d want 1", res.RowsAffected)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM members WHERE email IN ('c@x', 'd@x')`)); got != 1 {
		t.Fatalf("ignore pk rows=%d want 1", got)
	}

	// Duplicate unique key within the same batch is ignored.
	res = testExec(t, db, `INSERT IGNORE INTO members (tenant_id, email, label) VALUES
		(11, 'e@x', 'first'), (11, 'e@x', 'second')`)
	if res.RowsAffected != 1 {
		t.Fatalf("ignore batch unique affected=%d want 1", res.RowsAffected)
	}
	if got := asStr(mustQueryOne(t, db, `SELECT label FROM members WHERE tenant_id = 11 AND email = 'e@x'`)); got != "first" {
		t.Fatalf("ignore batch unique label=%q want first", got)
	}

	// Same-batch duplicate on a single-column UNIQUE index.
	testExec(t, db, `CREATE TABLE tags (id BIGINT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(32) UNIQUE)`)
	res = testExec(t, db, `INSERT IGNORE INTO tags (name) VALUES ('a'), ('a'), ('b')`)
	if res.RowsAffected != 2 {
		t.Fatalf("ignore single unique affected=%d want 2", res.RowsAffected)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM tags`)); got != 2 {
		t.Fatalf("ignore single unique count=%d want 2", got)
	}

	// Composite primary key table (usage_daily shape), including a duplicate
	// against existing data and a duplicate within the pending batch.
	testExec(t, db, `CREATE TABLE metrics (
		tenant_id BIGINT NOT NULL,
		metric_date DATE NOT NULL,
		event_type VARCHAR(16) NOT NULL,
		qty BIGINT NOT NULL,
		PRIMARY KEY (tenant_id, metric_date, event_type)
	)`)
	testExec(t, db, `INSERT INTO metrics VALUES (1, '2026-12-01', 'api', 5)`)
	res = testExec(t, db, `INSERT IGNORE INTO metrics VALUES
		(1, '2026-12-01', 'api', 99),
		(1, '2026-12-02', 'api', 7),
		(1, '2026-12-02', 'api', 8),
		(1, '2026-12-01', 'export', 3)`)
	if res.RowsAffected != 2 {
		t.Fatalf("ignore composite pk affected=%d want 2", res.RowsAffected)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM metrics`)); got != 3 {
		t.Fatalf("ignore composite pk count=%d want 3", got)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT qty FROM metrics WHERE tenant_id = 1 AND metric_date = '2026-12-01' AND event_type = 'api'`)); got != 5 {
		t.Fatalf("ignore composite pk kept qty=%d want 5", got)
	}

	// Plain INSERT still fails with duplicate key 1062.
	if _, err := db.Exec(`INSERT INTO members (tenant_id, email, label) VALUES (11, 'a@x', 'err')`); !isDuplicateKeyError(err) {
		t.Fatalf("plain duplicate insert err=%v want duplicate-key error", err)
	}
	if _, err := db.Exec(`INSERT INTO members (tenant_id, email, label) VALUES (11, 'a@x', 'updated') ON DUPLICATE KEY UPDATE label = VALUES(label)`); err != nil {
		t.Fatalf("on duplicate should still succeed: %v", err)
	}
	if got := asStr(mustQueryOne(t, db, `SELECT label FROM members WHERE tenant_id = 11 AND email = 'a@x'`)); got != "updated" {
		t.Fatalf("on duplicate label=%q want updated", got)
	}
}
