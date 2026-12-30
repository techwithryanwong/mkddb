package mkddb

import (
	"fmt"
	"testing"
)

func testDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func testExec(t *testing.T, db *DB, sql string, args ...any) Result {
	t.Helper()
	res, err := db.Exec(sql, args...)
	if err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
	return res
}

func testQuery(t *testing.T, db *DB, sql string, args ...any) *ResultSet {
	t.Helper()
	rs, err := db.Query(sql, args...)
	if err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	return rs
}

func cell(t *testing.T, rs *ResultSet, row, col int) any {
	t.Helper()
	if row >= len(rs.Rows) || col >= len(rs.Rows[row]) {
		t.Fatalf("cell [%d,%d] out of range (%d rows, cols %v)", row, col, len(rs.Rows), rs.Columns)
	}
	return rs.Rows[row][col]
}

func asI64(t *testing.T, v any) int64 {
	t.Helper()
	n, ok := intSQL(v)
	if !ok {
		t.Fatalf("%v (%T) is not an integer", v, v)
	}
	return n
}

func TestRelationalSelectJoinsSubqueriesGroupingWindows(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE departments (id INT PRIMARY KEY, name CHAR(16))`)
	testExec(t, db, `CREATE TABLE employees (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(16), dept INT, salary DOUBLE)`)
	testExec(t, db, `INSERT INTO departments (id, name) VALUES (1, 'eng'), (2, 'sales'), (3, 'ops')`)
	testExec(t, db, `INSERT INTO employees (name, dept, salary) VALUES ('alice', 1, 100), ('bob', 1, 80), ('carol', 2, 120), ('dave', 3, 70)`)

	// Inner join + ordering by aggregate/expression.
	rs := testQuery(t, db, `SELECT e.name, d.name AS dept_name, e.salary FROM employees e JOIN departments d ON e.dept = d.id ORDER BY e.salary DESC`)
	if len(rs.Rows) != 4 || cell(t, rs, 0, 0) != "carol" || cell(t, rs, 0, 1) != "sales" {
		t.Fatalf("join rows: %v", rs.Rows)
	}
	// LEFT JOIN with aggregate/HAVING.
	rs = testQuery(t, db, `SELECT d.name, COUNT(*) AS cnt, SUM(e.salary) AS total, AVG(e.salary) AS avg_salary
		FROM departments d LEFT JOIN employees e ON e.dept = d.id
		GROUP BY d.name HAVING COUNT(*) >= 0 ORDER BY total DESC`)
	if len(rs.Rows) != 3 || cell(t, rs, 0, 0) != "eng" || asI64(t, cell(t, rs, 0, 1)) != 2 || asI64(t, cell(t, rs, 0, 2)) != 180 {
		t.Fatalf("left join group rows: %v", rs.Rows)
	}
	// RIGHT JOIN.
	rs = testQuery(t, db, `SELECT e.name, d.name FROM employees e RIGHT JOIN departments d ON e.dept = d.id ORDER BY d.id, e.name`)
	if len(rs.Rows) != 4 {
		t.Fatalf("right join rows: %v", rs.Rows)
	}
	// CROSS JOIN counts.
	rs = testQuery(t, db, `SELECT COUNT(*) FROM employees CROSS JOIN departments`)
	if asI64(t, cell(t, rs, 0, 0)) != 12 {
		t.Fatalf("cross count = %v", rs.Rows)
	}
	// USING join (ids 1, 2, 3 overlap between employees and departments).
	rs = testQuery(t, db, `SELECT COUNT(*) FROM employees JOIN departments USING (id)`)
	if asI64(t, cell(t, rs, 0, 0)) != 3 {
		t.Fatalf("using count = %v", rs.Rows)
	}
}

func TestRelationalCTEUnionsSubqueriesAndWindows(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE t (id BIGINT PRIMARY KEY, a INT, b INT)`)
	testExec(t, db, `INSERT INTO t (id, a, b) VALUES (1, 10, 1), (2, 20, 1), (3, 30, 2), (4, 40, 2), (5, 50, 2)`)

	// Derived tables, aliases, subqueries, CTE, recursive CTE.
	rs := testQuery(t, db, `SELECT x.id, x.a FROM (SELECT id, a FROM t WHERE a >= 20) AS x ORDER BY x.id`)
	if len(rs.Rows) != 4 || asI64(t, cell(t, rs, 0, 0)) != 2 {
		t.Fatalf("derived: %v", rs.Rows)
	}
	rs = testQuery(t, db, `WITH high AS (SELECT id, a FROM t WHERE a > 25) SELECT * FROM high ORDER BY id`)
	if len(rs.Rows) != 3 {
		t.Fatalf("cte: %v", rs.Rows)
	}
	rs = testQuery(t, db, `WITH RECURSIVE nums (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM nums WHERE n < 5) SELECT n FROM nums ORDER BY n`)
	if len(rs.Rows) != 5 || asI64(t, cell(t, rs, 4, 0)) != 5 {
		t.Fatalf("recursive cte: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM t WHERE a > (SELECT AVG(a) FROM t) ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 4 {
		t.Fatalf("scalar subquery: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM t WHERE b = 1 AND EXISTS (SELECT 1 FROM t t2 WHERE t2.id = t.id + 1) ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 1 || asI64(t, cell(t, rs, 1, 0)) != 2 {
		t.Fatalf("exists correlated: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM t WHERE a > ANY (SELECT a FROM t WHERE b = 2) ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 4 || asI64(t, cell(t, rs, 1, 0)) != 5 {
		t.Fatalf("any subquery: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM t WHERE a > ALL (SELECT a FROM t WHERE b = 1) ORDER BY id`)
	if len(rs.Rows) != 3 || asI64(t, cell(t, rs, 0, 0)) != 3 || asI64(t, cell(t, rs, 2, 0)) != 5 {
		t.Fatalf("all subquery: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT 1 UNION SELECT 2 UNION SELECT 1 ORDER BY 1`)
	if len(rs.Rows) != 2 {
		t.Fatalf("union distinct: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT 1 UNION ALL SELECT 1 ORDER BY 1`)
	if len(rs.Rows) != 2 {
		t.Fatalf("union all: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT 1 INTERSECT SELECT 1`)
	if len(rs.Rows) != 1 {
		t.Fatalf("intersect: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT 1 EXCEPT SELECT 2`)
	if len(rs.Rows) != 1 {
		t.Fatalf("except: %v", rs.Rows)
	}

	// DISTINCT + GROUP BY/HAVING + aggregates.
	rs = testQuery(t, db, `SELECT DISTINCT b FROM t ORDER BY b`)
	if len(rs.Rows) != 2 {
		t.Fatalf("distinct: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT b, COUNT(*) c, SUM(a) s, AVG(a) av, MIN(a) mi, MAX(a) ma FROM t GROUP BY b HAVING COUNT(*) >= 1 ORDER BY b`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 1)) != 2 || asI64(t, cell(t, rs, 0, 2)) != 30 || mustDecimalString(t, cell(t, rs, 0, 3)) != "15.0000" {
		t.Fatalf("aggregates: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT b, GROUP_CONCAT(id ORDER BY id DESC SEPARATOR '-') FROM t GROUP BY b ORDER BY b`)
	if cell(t, rs, 0, 1) != "2-1" || cell(t, rs, 1, 1) != "5-4-3" {
		t.Fatalf("group_concat: %v", rs.Rows)
	}

	// Window functions.
	rs = testQuery(t, db, `SELECT id, b, ROW_NUMBER() OVER (PARTITION BY b ORDER BY a DESC) rn,
		RANK() OVER (ORDER BY b) rk, SUM(a) OVER (PARTITION BY b) total
		FROM t ORDER BY b, rn`)
	if len(rs.Rows) != 5 || asI64(t, cell(t, rs, 0, 2)) != 1 || asI64(t, cell(t, rs, 1, 2)) != 2 || asI64(t, cell(t, rs, 0, 4)) != 30 {
		t.Fatalf("window rows: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id, LAG(a) OVER (ORDER BY id) prev, LEAD(a, 1, -1) OVER (ORDER BY id) nxt FROM t ORDER BY id`)
	if cell(t, rs, 0, 1) != nil || asI64(t, cell(t, rs, 1, 1)) != 10 || asI64(t, cell(t, rs, 4, 2)) != -1 {
		t.Fatalf("lag/lead: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id, SUM(a) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) s FROM t ORDER BY id`)
	if asI64(t, cell(t, rs, 0, 1)) != 10 || asI64(t, cell(t, rs, 1, 1)) != 30 {
		t.Fatalf("window frame: %v", rs.Rows)
	}
}

func TestRelationalFunctionsExpressionsAndJSON(t *testing.T) {
	db := testDB(t)
	rs := testQuery(t, db, `SELECT CONCAT(UPPER('ab'), '-', LOWER('CD')) a, UPPER('x') b, SUBSTRING('abcdef', 2, 3) c,
		IF(1 = 1, 'yes', 'no') d, IFNULL(NULL, 9) e, COALESCE(NULL, 'x') f, 1 + 2 * 3 g,
		CASE WHEN 2 > 1 THEN 'ok' ELSE 'no' END h, CAST(12 AS CHAR) i, 'abc' LIKE 'a%' j,
		DATE_FORMAT('2020-01-02 03:04:05', '%Y-%m-%d %H:%i') k, EXTRACT(YEAR FROM '2020-01-02') l`)
	if len(rs.Rows) != 1 {
		t.Fatalf("scalar select rows: %v", rs.Rows)
	}
	want := []any{"AB-cd", "X", "bcd", "yes", int64(9), "x", int64(7), "ok", "12", true, "2020-01-02 03:04", int64(2020)}
	for i, w := range want {
		if fmt.Sprint(cell(t, rs, 0, i)) != fmt.Sprint(w) {
			t.Errorf("col %d = %#v (%T), want %#v", i, cell(t, rs, 0, i), cell(t, rs, 0, i), w)
		}
	}
	// JSON functions.
	rs = testQuery(t, db, `SELECT JSON_VALUE('{"a": {"b": 42}, "n": null}', '$.a.b') v,
		JSON_LENGTH('[1,2,3]') len, JSON_CONTAINS('[1,2,3]', '2') c, JSON_VALID('{"x":1}') valid`)
	if asI64(t, cell(t, rs, 0, 0)) != 42 || asI64(t, cell(t, rs, 0, 1)) != 3 || cell(t, rs, 0, 2) != true || cell(t, rs, 0, 3) != true {
		t.Fatalf("json funcs: %v", rs.Rows)
	}
	// JSON_TABLE.
	rs = testQuery(t, db, `SELECT * FROM JSON_TABLE('[{"a":1,"b":[11,111]},{"a":2,"b":[22]}]', '$[*]'
		COLUMNS(a INT PATH '$.a', NESTED PATH '$.b[*]' COLUMNS (b1 INT PATH '$'))) AS jt ORDER BY a, b1`)
	if len(rs.Rows) != 3 || asI64(t, cell(t, rs, 0, 0)) != 1 || asI64(t, cell(t, rs, 0, 1)) != 11 || asI64(t, cell(t, rs, 2, 0)) != 2 {
		t.Fatalf("json_table rows: %#v cols=%v", rs.Rows, rs.Columns)
	}
	// Geometry scalar WKT helpers (storage of geometry types stays unsupported).
	rs = testQuery(t, db, `SELECT ST_AsText(ST_GeomFromText('POINT(1 2)')), ST_GeometryType(ST_GeomFromText('LineString(0 0,3 4)')), ST_Length(ST_GeomFromText('LineString(0 0,3 4)'))`)
	if cell(t, rs, 0, 0) != "POINT(1 2)" || cell(t, rs, 0, 1) != "ST_LineString" || cell(t, rs, 0, 2) != 5.0 {
		t.Fatalf("geometry funcs: %v", rs.Rows)
	}
}

func TestQuotedIdentifiersAndAdminSQL(t *testing.T) {
	db := testDB(t)
	testExec(t, db, "CREATE TABLE `weird table name` (`a column` INT, `a.b` CHAR(8), `2a` INT)")
	testExec(t, db, "INSERT INTO `weird table name` (`a column`, `a.b`, `2a`) VALUES (1, 'x', 2)")
	rs := testQuery(t, db, "SELECT `a column`, `a.b` FROM `weird table name`")
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 1 || cell(t, rs, 0, 1) != "x" {
		t.Fatalf("quoted ident select: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SHOW TABLES`)
	if len(rs.Rows) != 1 || cell(t, rs, 0, 0) != "weird table name" {
		t.Fatalf("show tables: %v", rs.Rows)
	}
	rs = testQuery(t, db, "SHOW FULL COLUMNS FROM `weird table name`")
	if len(rs.Rows) != 3 || cell(t, rs, 0, 0) != "a column" {
		t.Fatalf("show columns: %v", rs.Rows)
	}
	rs = testQuery(t, db, `DESCRIBE `+"`weird table name`")
	if len(rs.Rows) != 3 {
		t.Fatalf("describe rows: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SHOW VARIABLES LIKE 'version%'`)
	if len(rs.Rows) == 0 {
		t.Fatalf("show variables empty")
	}
	testExec(t, db, `USE demo`)
	testExec(t, db, `SET @x = 123`)
	testExec(t, db, `SET NAMES utf8mb4`)
	rs = testQuery(t, db, `SHOW WARNINGS`)
	if len(rs.Columns) != 3 {
		t.Fatalf("show warnings columns: %v", rs.Columns)
	}
}
