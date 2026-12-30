package mkddb

import (
	"math"
	"strings"
	"testing"
	"time"
)

func TestCollationVariantsAndOperators(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE coll_t (
		id BIGINT PRIMARY KEY,
		ci CHAR(24) COLLATE utf8mb4_general_ci,
		bin_c CHAR(24) COLLATE utf8mb4_bin,
		uni CHAR(24) COLLATE utf8mb4_unicode_ci
	)`)
	testExec(t, db, `INSERT INTO coll_t VALUES
		(1, 'Alice', 'Alice', 'Cafe'),
		(2, 'alice', 'alice', 'Café'),
		(3, 'Bob', 'ALICE', 'cafe')`)
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM coll_t WHERE ci = 'ALICE'`); got != int64(2) {
		t.Fatalf("general_ci count=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM coll_t WHERE bin_c = 'ALICE'`); got != int64(1) {
		t.Fatalf("collate utf8mb4_bin count=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM coll_t WHERE ci = 'alice' COLLATE utf8mb4_bin`); got != int64(1) {
		t.Fatalf("explicit COLLATE bin count=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM coll_t WHERE BINARY ci = 'alice'`); got != int64(1) {
		t.Fatalf("BINARY operator count=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM coll_t WHERE uni = 'cafe'`); got != int64(3) {
		t.Fatalf("unicode_ci accent-insensitive count=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM coll_t WHERE ci LIKE 'al%'`); got != int64(2) {
		t.Fatalf("LIKE default CI count=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM coll_t WHERE bin_c LIKE 'al%'`); got != int64(1) {
		t.Fatalf("LIKE binary column count=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(DISTINCT bin_c) FROM coll_t`); got != int64(3) {
		t.Fatalf("distinct binary count=%v", got)
	}
	rs := testQuery(t, db, `SELECT bin_c FROM coll_t ORDER BY bin_c`)
	if len(rs.Rows) != 3 || asStr(rs.Rows[0][0]) != "ALICE" || asStr(rs.Rows[1][0]) != "Alice" || asStr(rs.Rows[2][0]) != "alice" {
		t.Fatalf("binary order rows=%v", rs.Rows)
	}
	db.SetCollation("utf8mb4_bin")
	if got := mustQueryOne(t, db, `SELECT 'Alice' = 'alice'`); got != false {
		t.Fatalf("session collation binary literal compare=%v", got)
	}
	db.SetCollation("utf8mb4_0900_ai_ci")
	if got := mustQueryOne(t, db, `SELECT 'Alice' = 'alice'`); got != true {
		t.Fatalf("session collation 0900 ai_ci literal compare=%v", got)
	}
	db.SetCollation("utf8mb4_general_ci")
	sh := testQuery(t, db, `SHOW FULL COLUMNS FROM coll_t`)
	if len(sh.Rows) < 2 || asStr(sh.Rows[1][2]) != "utf8mb4_general_ci" {
		t.Fatalf("SHOW FULL COLUMNS collation rows=%v", sh.Rows)
	}
}

func TestANSIQuotesAndStrictWarnings(t *testing.T) {
	db := testDB(t)
	testExec(t, db, "CREATE TABLE ansi_t (id BIGINT PRIMARY KEY, v INT)")
	testExec(t, db, `SET sql_mode='ANSI_QUOTES'`)
	testExec(t, db, `INSERT INTO "ansi_t" ("id", "v") VALUES (1, 10)`)
	if got := mustQueryOne(t, db, `SELECT "v" FROM "ansi_t" WHERE "id" = 1`); got != int64(10) {
		t.Fatalf("ANSI_QUOTES select=%v", got)
	}
	db.SetSQLMode("")

	testExec(t, db, `CREATE TABLE warn_t (id BIGINT PRIMARY KEY, tiny TINYINT, dt DATE)`)
	db.SetSQLMode("STRICT_TRANS_TABLES,NO_ZERO_DATE")
	if _, err := db.Exec(`INSERT INTO warn_t VALUES (1, 999, '2024-01-01')`); err == nil || !strings.Contains(err.Error(), "Out of range") {
		t.Fatalf("strict tiny overflow err=%v", err)
	}
	if _, err := db.Exec(`INSERT INTO warn_t VALUES (1, 1, '0000-00-00')`); err == nil || !strings.Contains(err.Error(), "Incorrect date") {
		t.Fatalf("strict NO_ZERO_DATE err=%v", err)
	}
	db.SetSQLMode("STRICT_TRANS_TABLES")
	if _, err := db.Exec(`INSERT INTO warn_t VALUES (1, 5, '2024-02-30')`); err == nil {
		t.Fatalf("strict invalid date should fail")
	}
	db.SetSQLMode("")
	if _, err := db.Exec(`INSERT INTO warn_t VALUES (1, 999, '2024-02-30')`); err != nil {
		t.Fatalf("non-strict insert err=%v", err)
	}
	w := testQuery(t, db, `SHOW WARNINGS`)
	if len(w.Rows) < 2 {
		t.Fatalf("show warnings rows=%v", w.Rows)
	}
	if got := mustQueryOne(t, db, `SELECT @@warning_count`); got != int64(len(w.Rows)) {
		t.Fatalf("warning_count=%v want %d", got, len(w.Rows))
	}
	if got := mustQueryOne(t, db, `SELECT tiny FROM warn_t WHERE id = 1`); got != int64(127) {
		t.Fatalf("non-strict clamp=%v", got)
	}
	db.SetSQLMode("STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO")
	if _, err := db.Query(`SELECT 1/0`); err == nil || !strings.Contains(err.Error(), "Division by 0") {
		t.Fatalf("strict division by zero err=%v", err)
	}
	db.SetSQLMode("")
	if rs := testQuery(t, db, `SELECT 1/0`); rs.Rows[0][0] != nil {
		t.Fatalf("non-strict division result=%v", rs.Rows)
	}
	if linen := testQuery(t, db, `SHOW WARNINGS`); len(linen.Rows) == 0 {
		t.Fatalf("expected division warning")
	}
}

func TestUnsignedAndDecimalAndDateTime(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ut (id BIGINT PRIMARY KEY, u TINYINT UNSIGNED, bi BIGINT UNSIGNED, d DECIMAL(18,2), dt DATETIME(6))`)
	testExec(t, db, `INSERT INTO ut VALUES (1, 255, 18446744073709551615, '1234567890123456.78', '2024-01-02 03:04:05.123456+02:00')`)
	rs := testQuery(t, db, `SELECT u, bi, d, dt FROM ut WHERE id = 1`)
	if asI64(t, rs.Rows[0][0]) != 255 {
		t.Fatalf("unsigned tiny=%v", rs.Rows[0][0])
	}
	if u, ok := rs.Rows[0][1].(uint64); !ok || u != math.MaxUint64 {
		t.Fatalf("unsigned bigint=%v (%T)", rs.Rows[0][1], rs.Rows[0][1])
	}
	if got := rs.Rows[0][2].(Decimal).String(); got != "1234567890123456.78" {
		t.Fatalf("exact high-precision decimal=%v (%T)", got, rs.Rows[0][2])
	}
	rsSum := testQuery(t, db, `SELECT d + d FROM ut WHERE id = 1`)
	if sum, ok := rsSum.Rows[0][0].(Decimal); !ok || sum.String() != "2469135780246913.56" {
		t.Fatalf("exact decimal arithmetic=%v (%T)", rsSum.Rows[0][0], rsSum.Rows[0][0])
	}
	wantMicros := time.Date(2024, 1, 2, 1, 4, 5, 123456000, time.UTC).UnixMicro()
	if asI64(t, rs.Rows[0][3]) != wantMicros {
		t.Fatalf("datetime tz micros=%v want %d", rs.Rows[0][3], wantMicros)
	}
	testExec(t, db, `INSERT INTO ut VALUES (2, 42, 100, 1.25, '2024-01-02 00:00:00.5')`)
	if got := mustQueryOne(t, db, `SELECT u FROM ut WHERE id = 2`); got != int64(42) {
		t.Fatalf("unsigned tiny=%v", got)
	}
	db.SetSQLMode("STRICT_TRANS_TABLES")
	if _, err := db.Exec(`INSERT INTO ut VALUES (3, 256, 1, 1, '2024-01-01')`); err == nil {
		t.Fatalf("unsigned overflow should fail in strict mode")
	}
	db.SetSQLMode("")
	if _, err := db.Exec(`INSERT INTO ut VALUES (6, 256, 1, 1, '2024-01-01')`); err != nil {
		t.Fatalf("non-strict unsigned overflow should clamp: %v", err)
	}
	if got := mustQueryOne(t, db, `SELECT u FROM ut WHERE id = 6`); got != int64(255) {
		t.Fatalf("unsigned clamp=%v", got)
	}
	db.SetSQLMode("STRICT_TRANS_TABLES")
	if _, err := db.Exec(`INSERT INTO ut VALUES (4, 1, 1, 1, NULL), (5, 1, 1, 1, 'x')`); err == nil {
		t.Fatalf("invalid datetime should fail")
	}
	db.SetSQLMode("")
}

func TestWindowFrameGroupsExcludeAndRangeInterval(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE wf (id BIGINT PRIMARY KEY, g CHAR(4), v INT, d DATE)`)
	testExec(t, db, `INSERT INTO wf VALUES
		(1, 'a', 10, '2024-01-01'), (2, 'a', 20, '2024-01-02'), (3, 'a', 30, '2024-01-05'),
		(4, 'b', 40, '2024-01-10')`)
	rs := testQuery(t, db, `SELECT id, SUM(v) OVER (ORDER BY v GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM wf ORDER BY id`)
	if asI64(t, rs.Rows[0][1]) != 10 || asI64(t, rs.Rows[1][1]) != 30 {
		t.Fatalf("GROUPS frame rows=%v", rs.Rows)
	}
	// With unique order values GROUPS 1 PRECEDING = previous row, inclusive.
	rs = testQuery(t, db, `SELECT id, SUM(v) OVER (ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) FROM wf`)
	if asI64(t, rs.Rows[0][1]) != 90 || asI64(t, rs.Rows[3][1]) != 60 {
		t.Fatalf("EXCLUDE CURRENT ROW rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id, SUM(v) OVER (ORDER BY g, v RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) FROM wf ORDER BY id`)
	if rs.Rows[0][1] != nil || asI64(t, rs.Rows[2][1]) != 30 || asI64(t, rs.Rows[3][1]) != 60 {
		t.Fatalf("EXCLUDE GROUP rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id, SUM(v) OVER (ORDER BY d RANGE BETWEEN INTERVAL 2 DAY PRECEDING AND CURRENT ROW) FROM wf ORDER BY id`)
	if asI64(t, rs.Rows[0][1]) != 10 || asI64(t, rs.Rows[1][1]) != 30 || asI64(t, rs.Rows[2][1]) != 30 {
		t.Fatalf("RANGE INTERVAL rows=%v", rs.Rows)
	}
}

func TestNullOrderingAndWithRollup(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE nr (id BIGINT PRIMARY KEY, x INT)`)
	testExec(t, db, `INSERT INTO nr VALUES (1, NULL), (2, 2), (3, 1)`)
	rs := testQuery(t, db, `SELECT x FROM nr ORDER BY x ASC`)
	if rs.Rows[0][0] != nil || asI64(t, rs.Rows[1][0]) != 1 {
		t.Fatalf("ASC null ordering=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT x FROM nr ORDER BY x DESC`)
	if asI64(t, rs.Rows[0][0]) != 2 || rs.Rows[2][0] != nil {
		t.Fatalf("DESC null ordering=%v", rs.Rows)
	}

	testExec(t, db, `CREATE TABLE rl (id BIGINT PRIMARY KEY, g1 CHAR(4), g2 CHAR(4), v INT)`)
	testExec(t, db, `INSERT INTO rl VALUES (1,'a','x',1),(2,'a','y',2),(3,'b','x',3)`)
	rs = testQuery(t, db, `SELECT g1, g2, SUM(v), COUNT(*) FROM rl GROUP BY g1, g2 WITH ROLLUP`)
	if len(rs.Rows) != 6 {
		t.Fatalf("rollup row count=%d rows=%v", len(rs.Rows), rs.Rows)
	}
	foundGrand := false
	foundG1 := false
	for _, row := range rs.Rows {
		if row[0] == nil && row[1] == nil && asI64(t, row[2]) == 6 && asI64(t, row[3]) == 3 {
			foundGrand = true
		}
		if asStr(row[0]) == "a" && row[1] == nil && asI64(t, row[2]) == 3 {
			foundG1 = true
		}
	}
	if !foundGrand || !foundG1 {
		t.Fatalf("rollup missing expected rows=%v", rs.Rows)
	}
}

func TestSelectForUpdateShareSkipLockedAndNowait(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE lk (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO lk VALUES (1, 10), (2, 20)`)

	s1 := db.NewSession()
	if _, err := s1.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Query(`SELECT v FROM lk WHERE id = 1 FOR UPDATE`); err != nil {
		t.Fatalf("FOR UPDATE: %v", err)
	}
	s2 := db.NewSession()
	if _, err := s2.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	// Second shared/exclusive request on locked row with NOWAIT must error 3572.
	if _, err := s2.Query(`SELECT v FROM lk WHERE id = 1 FOR SHARE NOWAIT`); err == nil {
		t.Fatalf("expected NOWAIT conflict")
	} else if de, ok := err.(*mysqlDiagnosticError); !ok || de.code != 3572 {
		t.Fatalf("NOWAIT err=%v", err)
	}
	// SKIP LOCKED should skip id=1 and return id=2.
	rs, err := s2.Query(`SELECT id FROM lk ORDER BY id FOR UPDATE SKIP LOCKED`)
	if err != nil {
		t.Fatalf("SKIP LOCKED query: %v", err)
	}
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("SKIP LOCKED rows=%v", rs.Rows)
	}
	_, _ = s2.Exec(`ROLLBACK`)
	_, _ = s1.Exec(`ROLLBACK`)

	// Shared locks coexist.
	s3 := db.NewSession()
	if _, err := s3.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	if _, err := s3.Query(`SELECT v FROM lk WHERE id = 1 FOR SHARE`); err != nil {
		t.Fatalf("FOR SHARE: %v", err)
	}
	s4 := db.NewSession()
	if _, err := s4.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	if _, err := s4.Query(`SELECT v FROM lk WHERE id = 1 FOR SHARE`); err != nil {
		t.Fatalf("second FOR SHARE: %v", err)
	}
	// Exclusive lock must conflict with shared lock.
	if _, err := s4.Query(`SELECT v FROM lk WHERE id = 1 FOR UPDATE NOWAIT`); err == nil {
		t.Fatalf("expected exclusive NOWAIT conflict against shared lock")
	}
	_, _ = s3.Exec(`ROLLBACK`)
	_, _ = s4.Exec(`ROLLBACK`)
}
