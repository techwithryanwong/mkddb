package mkddb

import "testing"

// Q0616: correlated scalar subquery returning a DATETIME column must keep its
// temporal column metadata so the wire encoder formats microseconds as text.
func TestCorrelatedScalarDateTimeResultMetadata(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE conversations (id BIGINT PRIMARY KEY, kind VARCHAR(16), title VARCHAR(64), message_count INT)`)
	testExec(t, db, `CREATE TABLE messages (id BIGINT PRIMARY KEY, conversation_id BIGINT, created_at DATETIME NOT NULL, body VARCHAR(100), KEY idx_messages_conv (conversation_id))`)
	testExec(t, db, `INSERT INTO conversations VALUES (1, 'direct', 'hi', 2)`)
	testExec(t, db, `INSERT INTO messages VALUES (1, 1, '2026-12-19 10:00:00', 'old'), (2, 1, '2026-12-20 11:22:33', 'new')`)
	rs := testQuery(t, db, `SELECT c.id,
		(SELECT m.body FROM messages m WHERE m.conversation_id = c.id ORDER BY m.created_at DESC, m.id DESC LIMIT 1) AS last_body,
		(SELECT m.created_at FROM messages m WHERE m.conversation_id = c.id ORDER BY m.created_at DESC, m.id DESC LIMIT 1) AS last_created
		FROM conversations c WHERE c.id = 1`)
	if len(rs.Rows) != 1 || cell(t, rs, 0, 1) != "new" {
		t.Fatalf("unexpected rows: %v", rs.Rows)
	}
	if len(rs.ColMeta) != 3 || !rs.ColMeta[2].HasType || rs.ColMeta[2].Type.Kind != TypeDateTime {
		t.Fatalf("last_created metadata lost DATETIME type: %+v", rs.ColMeta)
	}
	if asI64(t, cell(t, rs, 0, 2)) == 0 {
		t.Fatalf("last_created value missing: %v", rs.Rows)
	}
}

// Q0899: recursive DATE series joined against a DATE column must use the same
// encoded key representation on both sides.
func TestRecursiveDateSeriesJoin(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE usage_daily (id BIGINT PRIMARY KEY AUTO_INCREMENT, metric_date DATE NOT NULL, quantity INT NOT NULL, KEY idx_usage_daily_date (metric_date))`)
	testExec(t, db, `INSERT INTO usage_daily (metric_date, quantity) VALUES ('2026-11-20', 3), ('2026-11-21', 5), ('2026-12-19', 7)`)
	rs := testQuery(t, db, `WITH RECURSIVE days AS (
		SELECT DATE('2026-11-20') AS day
		UNION ALL
		SELECT DATE_ADD(day, INTERVAL 1 DAY) FROM days WHERE day < '2026-11-23'
	)
	SELECT days.day, COALESCE(SUM(ud.quantity), 0) AS total_qty
	FROM days LEFT JOIN usage_daily ud ON ud.metric_date = days.day
	GROUP BY days.day ORDER BY days.day`)
	if len(rs.Rows) != 4 {
		t.Fatalf("want 4 rows, got %v", rs.Rows)
	}
	if asI64(t, cell(t, rs, 0, 1)) != 3 || asI64(t, cell(t, rs, 1, 1)) != 5 || asI64(t, cell(t, rs, 2, 1)) != 0 {
		t.Fatalf("usage rows did not join: %v", rs.Rows)
	}
}

// Q0681: an UPDATE assigning the existing value reports zero affected rows.
func TestNoopSingleTableUpdate(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE conversation_participants (conversation_id BIGINT NOT NULL, user_id BIGINT NOT NULL, is_muted TINYINT NOT NULL DEFAULT 0, PRIMARY KEY (conversation_id, user_id))`)
	testExec(t, db, `INSERT INTO conversation_participants VALUES (4, 101, 0)`)
	res := testExec(t, db, `UPDATE conversation_participants SET is_muted = 0 WHERE conversation_id = 4 AND user_id = 101`)
	if res.RowsAffected != 0 {
		t.Fatalf("no-op UPDATE affected %d rows, want 0", res.RowsAffected)
	}
}

// Q0990: joined UPDATE with CASE ELSE preserving the existing value reports
// zero affected rows when no column changes.
func TestNoopJoinedCaseUpdate(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE tenants (id BIGINT PRIMARY KEY, country CHAR(2), status VARCHAR(16))`)
	testExec(t, db, `CREATE TABLE invoices (id BIGINT PRIMARY KEY AUTO_INCREMENT, tenant_id BIGINT, status VARCHAR(16) NOT NULL DEFAULT 'draft', currency CHAR(3) NOT NULL DEFAULT 'USD', updated_at DATETIME NOT NULL, KEY idx_inv_tenant (tenant_id))`)
	testExec(t, db, `INSERT INTO tenants VALUES (101, 'US', 'active'), (202, 'US', 'active'), (303, 'US', 'active')`)
	testExec(t, db, `INSERT INTO invoices (tenant_id, status, currency, updated_at) VALUES
		(101, 'draft', 'USD', '2026-12-20 00:00:00'),
		(202, 'draft', 'USD', '2026-12-20 00:00:00'),
		(303, 'draft', 'USD', '2026-12-20 00:00:00'),
		(202, 'draft', 'EUR', '2026-12-20 00:00:00')`)
	res := testExec(t, db, `UPDATE invoices i JOIN tenants t ON t.id = i.tenant_id
		SET i.currency = CASE t.country WHEN 'GB' THEN 'GBP' WHEN 'DE' THEN 'EUR' ELSE i.currency END
		WHERE t.id IN (101, 202, 303) AND i.status = 'draft'`)
	if res.RowsAffected != 0 {
		t.Fatalf("no-op joined UPDATE affected %d rows, want 0", res.RowsAffected)
	}
	rs := testQuery(t, db, `SELECT currency FROM invoices WHERE id = 4`)
	if cell(t, rs, 0, 0) != "EUR" {
		t.Fatalf("CASE ELSE changed currency: %v", rs.Rows)
	}
}
