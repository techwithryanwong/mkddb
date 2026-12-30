package mysqlwire

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"world.local/playground/internal/mkddb"
)

func startWireTestServer(t *testing.T) (*sql.DB, *Server, *mkddb.DB) {
	t.Helper()
	dir := t.TempDir()
	db, err := mkddb.Open(dir)
	if err != nil {
		t.Fatalf("open mkddb: %v", err)
	}
	srv := NewServer(db, "127.0.0.1:0")
	if err := srv.Listen(); err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = srv.Serve(ctx)
		close(done)
	}()
	dsn := fmt.Sprintf("root@tcp(%s)/mkddb?timeout=5s&readTimeout=5s&writeTimeout=5s", srv.Addr())
	sqlDB, err := sql.Open("mysql", dsn)
	if err != nil {
		cancel()
		_ = srv.Close()
		<-done
		_ = db.Close()
		t.Fatalf("open sql: %v", err)
	}
	sqlDB.SetMaxOpenConns(2)
	t.Cleanup(func() {
		_ = sqlDB.Close()
		cancel()
		_ = srv.Close()
		<-done
		_ = db.Close()
	})
	return sqlDB, srv, db
}

func TestMySQLDriverWireSmoke(t *testing.T) {
	sqlDB, _, _ := startWireTestServer(t)

	deadlineCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := sqlDB.PingContext(deadlineCtx); err != nil {
		t.Fatalf("ping: %v", err)
	}

	if _, err := sqlDB.Exec(`CREATE TABLE users (
		id BIGINT PRIMARY KEY AUTO_INCREMENT,
		name CHAR(16),
		age INT,
		score DOUBLE
	)`); err != nil {
		t.Fatalf("create table: %v", err)
	}

	res, err := sqlDB.Exec(`INSERT INTO users (name, age, score) VALUES ('alice', 30, 9.5)`)
	if err != nil {
		t.Fatalf("insert text: %v", err)
	}
	if id, _ := res.LastInsertId(); id != 1 {
		t.Fatalf("insert last id = %d, want 1", id)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("insert affected = %d, want 1", n)
	}
	if _, err := sqlDB.Exec(`INSERT INTO users (name, age, score) VALUES ('bob', 22, 7.25)`); err != nil {
		t.Fatalf("insert second: %v", err)
	}

	// Text protocol query.
	rows, err := sqlDB.Query(`SELECT id, name, age, score FROM users ORDER BY id`)
	if err != nil {
		t.Fatalf("select text: %v", err)
	}
	type user struct {
		id    int64
		name  string
		age   int64
		score float64
	}
	var got []user
	for rows.Next() {
		var u user
		if err := rows.Scan(&u.id, &u.name, &u.age, &u.score); err != nil {
			t.Fatalf("scan text: %v", err)
		}
		got = append(got, u)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	_ = rows.Close()
	if len(got) != 2 || got[0].name != "alice" || got[1].name != "bob" || got[0].age != 30 || got[1].score != 7.25 {
		t.Fatalf("unexpected text rows: %+v", got)
	}

	// Prepared point lookup (binary protocol result).
	var name string
	var age int64
	if err := sqlDB.QueryRow(`SELECT name, age FROM users WHERE id = ?`, int64(1)).Scan(&name, &age); err != nil {
		t.Fatalf("prepared point lookup: %v", err)
	}
	if name != "alice" || age != 30 {
		t.Fatalf("got name=%q age=%d", name, age)
	}

	// Prepared aggregate.
	var count int64
	if err := sqlDB.QueryRow(`SELECT COUNT(*) FROM users WHERE score > ?`, 9.0).Scan(&count); err != nil {
		t.Fatalf("prepared count: %v", err)
	}
	if count != 1 {
		t.Fatalf("count = %d, want 1", count)
	}

	// Prepared SELECT * metadata should match schema columns.
	var u user
	if err := sqlDB.QueryRow(`SELECT * FROM users WHERE id = ?`, int64(2)).Scan(&u.id, &u.name, &u.age, &u.score); err != nil {
		t.Fatalf("prepared select *: %v", err)
	}
	if u.id != 2 || u.name != "bob" || u.age != 22 || u.score != 7.25 {
		t.Fatalf("unexpected select * row: %+v", u)
	}

	// Prepared INSERT/UPDATE/DELETE.
	res, err = sqlDB.Exec(`INSERT INTO users (name, age, score) VALUES (?, ?, ?)`, "carol", int64(41), 8.125)
	if err != nil {
		t.Fatalf("prepared insert: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("prepared insert affected = %d, want 1", n)
	}
	if err := sqlDB.QueryRow(`SELECT name FROM users WHERE age = ?`, int64(41)).Scan(&name); err != nil {
		t.Fatalf("select by age: %v", err)
	}
	if name != "carol" {
		t.Fatalf("select by age got %q", name)
	}
	res, err = sqlDB.Exec(`UPDATE users SET age = ? WHERE name = ?`, int64(42), "carol")
	if err != nil {
		t.Fatalf("prepared update: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("prepared update affected = %d, want 1", n)
	}
	res, err = sqlDB.Exec(`DELETE FROM users WHERE name = ?`, "bob")
	if err != nil {
		t.Fatalf("prepared delete: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("prepared delete affected = %d, want 1", n)
	}

	// NULL bind parameter.
	if _, err := sqlDB.Exec(`INSERT INTO users (name, age, score) VALUES (?, ?, ?)`, "dave", int64(19), nil); err != nil {
		t.Fatalf("insert null: %v", err)
	}
	var nullScore sql.NullFloat64
	if err := sqlDB.QueryRow(`SELECT score FROM users WHERE name = ?`, "dave").Scan(&nullScore); err != nil {
		t.Fatalf("select null: %v", err)
	}
	if nullScore.Valid {
		t.Fatalf("expected NULL score, got %v", nullScore.Float64)
	}

	// Trivial SELECTs used by clients/tools.
	var ver string
	if err := sqlDB.QueryRow(`SELECT @@version_comment LIMIT 1`).Scan(&ver); err != nil {
		t.Fatalf("select version_comment: %v", err)
	}
	if !strings.Contains(ver, "mkddb") {
		t.Fatalf("version_comment = %q", ver)
	}
	var dbName string
	if err := sqlDB.QueryRow(`SELECT DATABASE()`).Scan(&dbName); err != nil {
		t.Fatalf("select database: %v", err)
	}
	if dbName != "mkddb" {
		t.Fatalf("database() = %q, want mkddb", dbName)
	}
	var one int64
	if err := sqlDB.QueryRow(`SELECT ?`, int64(42)).Scan(&one); err != nil {
		t.Fatalf("select ?: %v", err)
	}
	if one != 42 {
		t.Fatalf("select ? = %d, want 42", one)
	}
	var aliased int64
	if err := sqlDB.QueryRow(`SELECT ? AS x`, int64(7)).Scan(&aliased); err != nil {
		t.Fatalf("select ? as x: %v", err)
	}
	if aliased != 7 {
		t.Fatalf("select ? as x = %d, want 7", aliased)
	}

	// SESSION/SHOW/transaction compatibility statements.
	for _, stmt := range []string{
		"SET NAMES utf8mb4",
		"SET autocommit = 0",
		"START TRANSACTION",
		"COMMIT",
		"USE demo",
	} {
		if _, err := sqlDB.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	if err := sqlDB.QueryRow(`SELECT DATABASE()`).Scan(&dbName); err != nil {
		t.Fatalf("select database after use: %v", err)
	}
	if dbName != "demo" {
		t.Fatalf("database() after USE = %q", dbName)
	}
	if _, err := sqlDB.Exec(`USE mkddb`); err != nil {
		t.Fatalf("use mkddb: %v", err)
	}
	if _, err := sqlDB.Exec(`SET autocommit = 1`); err != nil {
		t.Fatalf("reset autocommit: %v", err)
	}

	var tableName string
	if err := sqlDB.QueryRow(`SHOW TABLES`).Scan(&tableName); err != nil {
		t.Fatalf("show tables: %v", err)
	}
	if tableName != "users" {
		t.Fatalf("show tables = %q", tableName)
	}
	rows, err = sqlDB.Query(`SHOW FULL COLUMNS FROM users`)
	if err != nil {
		t.Fatalf("show columns: %v", err)
	}
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("show columns columns: %v", err)
	}
	if len(cols) != 9 || cols[0] != "Field" || cols[2] != "Collation" {
		t.Fatalf("unexpected SHOW FULL COLUMNS header: %v", cols)
	}
	ncols := 0
	for rows.Next() {
		ncols++
	}
	_ = rows.Close()
	if ncols != 4 {
		t.Fatalf("show columns rows = %d, want 4", ncols)
	}
	rows, err = sqlDB.Query(`SHOW VARIABLES LIKE 'version%'`)
	if err != nil {
		t.Fatalf("show variables: %v", err)
	}
	vcount := 0
	for rows.Next() {
		vcount++
	}
	_ = rows.Close()
	if vcount < 1 {
		t.Fatalf("show variables version%% returned no rows")
	}
	rows, err = sqlDB.Query(`DESCRIBE users`)
	if err != nil {
		t.Fatalf("describe: %v", err)
	}
	_ = rows.Close()

	// Fixed-width TEXT/BLOB/JSON/ENUM/SET/GEOMETRY types over the wire.
	if _, err := sqlDB.Exec(`CREATE TABLE vartest (id INT PRIMARY KEY, body TEXT(128), raw BLOB(64), doc JSON(128), status ENUM('a','b'), tags SET('x','y'), geo POINT(64))`); err != nil {
		t.Fatalf("create fixed-width text-family table: %v", err)
	}
	if _, err := sqlDB.Exec(`INSERT INTO vartest VALUES (1, 'hello fixed-width text value', X'00ff102030405060708090a0b0c0d0e0f0', '{"k": 1}', 'b', 'y,x', 'POINT(1 2)')`); err != nil {
		t.Fatalf("insert fixed-width text-family row: %v", err)
	}
	var body, doc, status, tags, geo string
	var raw []byte
	if err := sqlDB.QueryRow(`SELECT body, raw, doc, status, tags, geo FROM vartest WHERE id = 1`).Scan(&body, &raw, &doc, &status, &tags, &geo); err != nil {
		t.Fatalf("select fixed-width text-family row: %v", err)
	}
	if body != "hello fixed-width text value" || len(raw) != 17 || doc != `{"k": 1}` ||
		status != "b" || tags != "x,y" || geo != "POINT(1 2)" {
		t.Fatalf("fixed-width round trip body=%q raw=%x doc=%q status=%q tags=%q geo=%q", body, raw, doc, status, tags, geo)
	}
	colTypes, err := sqlDB.Query(`SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'vartest' ORDER BY ORDINAL_POSITION`)
	if err != nil {
		t.Fatalf("information_schema columns: %v", err)
	}
	gotTypes := map[string]string{}
	gotData := map[string]string{}
	for colTypes.Next() {
		var name, dataType, colType string
		if err := colTypes.Scan(&name, &dataType, &colType); err != nil {
			t.Fatalf("scan column metadata: %v", err)
		}
		gotTypes[name] = colType
		gotData[name] = dataType
	}
	_ = colTypes.Close()
	if gotTypes["body"] != "text(128)" || gotTypes["raw"] != "blob(64)" || gotTypes["doc"] != "json(128)" || gotTypes["status"] != "enum('a','b')" || gotTypes["geo"] != "point(64)" {
		t.Fatalf("wire column types=%v", gotTypes)
	}
	if gotData["body"] != "text" || gotData["doc"] != "json" || gotData["geo"] != "point" {
		t.Fatalf("wire data types=%v", gotData)
	}
	if _, err := sqlDB.Exec(`DROP TABLE vartest`); err != nil {
		t.Fatalf("drop variable-length table: %v", err)
	}
	// Parsed-and-now-executable statement works; unsupported executable paths
	// still produce real errors instead of silence.
	if _, err := sqlDB.Exec(`CREATE VIEW v AS SELECT id FROM users`); err != nil {
		t.Fatalf("CREATE VIEW failed: %v", err)
	}
	var viewCount int64
	if err := sqlDB.QueryRow(`SELECT COUNT(*) FROM v`).Scan(&viewCount); err != nil || viewCount != 3 {
		t.Fatalf("view count = %d err=%v, want 3", viewCount, err)
	}
	if _, err := sqlDB.Exec(`DROP VIEW v`); err != nil {
		t.Fatalf("DROP VIEW failed: %v", err)
	}
	if _, err := sqlDB.Exec(`LOAD DATA INFILE 'missing.csv' INTO TABLE users`); err == nil {
		t.Fatalf("expected unsupported LOAD DATA to be rejected")
	}
}

func TestMySQLDriverZeroParamExecute(t *testing.T) {
	sqlDB, _, _ := startWireTestServer(t)
	if _, err := sqlDB.Exec(`CREATE TABLE t (id INT PRIMARY KEY, v CHAR(8))`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := sqlDB.Exec(`INSERT INTO t (id, v) VALUES (1, 'hello')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	var v string
	if err := sqlDB.QueryRow(`SELECT v FROM t WHERE id = 1`).Scan(&v); err != nil {
		t.Fatalf("query zero-param prepared: %v", err)
	}
	if v != "hello" {
		t.Fatalf("v = %q, want hello", v)
	}
}

func TestMySQLDriverPreparedReuseAndCommit(t *testing.T) {
	sqlDB, _, _ := startWireTestServer(t)
	if _, err := sqlDB.Exec(`CREATE TABLE items (id BIGINT PRIMARY KEY AUTO_INCREMENT, label CHAR(8), payload BINARY(4), qty INT, price DOUBLE)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	tx, err := sqlDB.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO items (label, payload, qty, price) VALUES (?, ?, ?, ?)`, "one", []byte{0x01, 0x02}, int64(5), 1.5); err != nil {
		t.Fatalf("tx insert: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if _, err := sqlDB.Exec(`INSERT INTO items (label, payload, qty, price) VALUES (?, ?, ?, ?)`, "two", []byte{0x03}, int64(9), 2.25); err != nil {
		t.Fatalf("insert second: %v", err)
	}

	stmt, err := sqlDB.Prepare(`SELECT label, payload, qty FROM items WHERE id = ?`)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer stmt.Close()
	var label, label2 string
	var payload, payload2 []byte
	var qty, qty2 int64
	if err := stmt.QueryRow(int64(1)).Scan(&label, &payload, &qty); err != nil {
		t.Fatalf("stmt exec 1: %v", err)
	}
	if label != "one" || len(payload) < 2 || payload[0] != 0x01 || payload[1] != 0x02 || qty != 5 {
		t.Fatalf("stmt exec 1 got label=%q payload=%v qty=%d", label, payload, qty)
	}
	if err := stmt.QueryRow(int64(2)).Scan(&label2, &payload2, &qty2); err != nil {
		t.Fatalf("stmt exec 2: %v", err)
	}
	if label2 != "two" || len(payload2) == 0 || payload2[0] != 0x03 || qty2 != 9 {
		t.Fatalf("stmt exec 2 got label=%q payload=%v qty=%d", label2, payload2, qty2)
	}
	var count int64
	if err := sqlDB.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 2 {
		t.Fatalf("count = %d, want 2", count)
	}
}

func TestMySQLDriverAdvancedSQLAndTransactions(t *testing.T) {
	sqlDB, _, _ := startWireTestServer(t)
	if _, err := sqlDB.Exec(`CREATE TABLE depts (id INT PRIMARY KEY, name CHAR(16))`); err != nil {
		t.Fatalf("create depts: %v", err)
	}
	if _, err := sqlDB.Exec(`CREATE TABLE emps (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(16), dept INT, salary DOUBLE)`); err != nil {
		t.Fatalf("create emps: %v", err)
	}
	if _, err := sqlDB.Exec(`INSERT INTO depts (id, name) VALUES (1, 'eng'), (2, 'sales')`); err != nil {
		t.Fatalf("insert depts: %v", err)
	}
	if _, err := sqlDB.Exec(`INSERT INTO emps (name, dept, salary) VALUES ('alice', 1, 100), ('bob', 2, 80)`); err != nil {
		t.Fatalf("insert emps: %v", err)
	}
	var dname string
	var total float64
	if err := sqlDB.QueryRow(`SELECT d.name, SUM(e.salary) FROM depts d JOIN emps e ON e.dept = d.id GROUP BY d.name HAVING SUM(e.salary) > ? ORDER BY d.name LIMIT 1`, 50.0).Scan(&dname, &total); err != nil {
		t.Fatalf("join aggregate query: %v", err)
	}
	if dname != "eng" || total != 100 {
		t.Fatalf("join result name=%q total=%v", dname, total)
	}
	if _, err := sqlDB.Exec(`ALTER TABLE emps ADD COLUMN bonus DOUBLE DEFAULT 5`); err != nil {
		t.Fatalf("alter table: %v", err)
	}
	var bonus float64
	if err := sqlDB.QueryRow(`SELECT bonus FROM emps WHERE name = ?`, "alice").Scan(&bonus); err != nil {
		t.Fatalf("select bonus: %v", err)
	}
	if bonus != 5 {
		t.Fatalf("bonus = %v, want 5", bonus)
	}
	if _, err := sqlDB.Exec(`CREATE VIEW eng_emps AS SELECT name, salary FROM emps WHERE dept = 1`); err != nil {
		t.Fatalf("create view: %v", err)
	}
	if err := sqlDB.QueryRow(`SELECT name FROM eng_emps`).Scan(&dname); err != nil || dname != "alice" {
		t.Fatalf("view query name=%q err=%v", dname, err)
	}
	if _, err := sqlDB.Exec(`DROP VIEW eng_emps`); err != nil {
		t.Fatalf("drop view: %v", err)
	}
	if _, err := sqlDB.Exec(`CREATE PROCEDURE proc1() SELECT 1`); err != nil {
		t.Fatalf("create procedure: %v", err)
	}
	if _, err := sqlDB.Exec(`CALL proc1()`); err != nil {
		t.Fatalf("call procedure: %v", err)
	}
	if _, err := sqlDB.Exec(`DROP PROCEDURE proc1`); err != nil {
		t.Fatalf("drop procedure: %v", err)
	}

	// Transaction rollback over the wire protocol.
	tx, err := sqlDB.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO depts (id, name) VALUES (3, 'ops')`); err != nil {
		t.Fatalf("tx insert: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	var count int64
	if err := sqlDB.QueryRow(`SELECT COUNT(*) FROM depts WHERE id = 3`).Scan(&count); err != nil {
		t.Fatalf("count after rollback: %v", err)
	}
	if count != 0 {
		t.Fatalf("count after rollback = %d, want 0", count)
	}
	tx2, err := sqlDB.Begin()
	if err != nil {
		t.Fatalf("begin2: %v", err)
	}
	if _, err := tx2.Exec(`INSERT INTO depts (id, name) VALUES (4, 'hr')`); err != nil {
		t.Fatalf("tx2 insert: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if err := sqlDB.QueryRow(`SELECT COUNT(*) FROM depts WHERE id = 4`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("count after commit = %d err=%v", count, err)
	}
	var createSQL string
	if err := sqlDB.QueryRow(`SHOW CREATE TABLE emps`).Scan(&dname, &createSQL); err != nil {
		t.Fatalf("show create table: %v", err)
	}
	if !strings.Contains(createSQL, "CREATE TABLE") {
		t.Fatalf("unexpected SHOW CREATE TABLE: %q", createSQL)
	}
}

func TestCorrelatedTemporalWire(t *testing.T) {
	conn, _, _ := startWireTestServer(t)
	for _, sqlText := range []string{
		"CREATE TABLE parents (id INT PRIMARY KEY)",
		"CREATE TABLE children (id INT PRIMARY KEY, parent_id INT, ts DATETIME(6), KEY idx_parent (parent_id))",
		"INSERT INTO parents VALUES (1), (2), (3)",
		"INSERT INTO children VALUES (1, 1, '2026-12-20 11:22:33.123456'), (2, 2, NULL)",
	} {
		if _, err := conn.Exec(sqlText); err != nil {
			t.Fatal(err)
		}
	}
	const query = "SELECT (SELECT c.ts FROM children c WHERE c.parent_id = p.id ORDER BY c.id DESC LIMIT 1) AS ts FROM parents p ORDER BY p.id"
	check := func(rows *sql.Rows, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		types, err := rows.ColumnTypes()
		if err != nil || len(types) != 1 || types[0].DatabaseTypeName() != "DATETIME" {
			t.Fatalf("types=%v error=%v", types, err)
		}
		for i, want := range []sql.NullString{{String: "2026-12-20 11:22:33.123456", Valid: true}, {}, {}} {
			var got sql.NullString
			if !rows.Next() {
				t.Fatalf("missing row %d: %v", i, rows.Err())
			}
			if err := rows.Scan(&got); err != nil || got != want {
				t.Fatalf("row %d: got %v, want %v, error %v", i, got, want, err)
			}
		}
		if rows.Next() || rows.Err() != nil {
			t.Fatalf("unexpected remaining rows: %v", rows.Err())
		}
	}
	check(conn.Query(query))
	stmt, err := conn.Prepare(query)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	check(stmt.Query())
}

func TestUpdateFoundRowsWire(t *testing.T) {
	conn, srv, _ := startWireTestServer(t)
	for _, sqlText := range []string{
		"CREATE TABLE items (id INT PRIMARY KEY, c CHAR(4), note INT NULL, touched DATETIME DEFAULT '2026-12-01 00:00:00' ON UPDATE CURRENT_TIMESTAMP)",
		"INSERT INTO items (id, c, note) VALUES (1, 'a', NULL), (2, 'b', NULL)",
	} {
		if _, err := conn.Exec(sqlText); err != nil {
			t.Fatal(err)
		}
	}
	found, err := sql.Open("mysql", fmt.Sprintf("root@tcp(%s)/mkddb?clientFoundRows=true", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer found.Close()
	check := func(res sql.Result, err error, want int64) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if n, err := res.RowsAffected(); err != nil || n != want {
			t.Fatalf("affected=%d, want %d, error=%v", n, want, err)
		}
	}
	const update = "UPDATE items SET c = 'a  ', note = NULL"
	res, err := conn.Exec(update)
	check(res, err, 1)
	res, err = conn.Exec(update)
	check(res, err, 0)
	stmt, err := found.Prepare(update)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	res, err = stmt.Exec()
	check(res, err, 2)
	res, err = found.Exec(update)
	check(res, err, 2)
	var untouched int
	if err := conn.QueryRow("SELECT COUNT(*) FROM items WHERE touched = '2026-12-01 00:00:00'").Scan(&untouched); err != nil || untouched != 1 {
		t.Fatalf("rows with unchanged automatic timestamp=%d, error=%v", untouched, err)
	}
}

func TestAverageWireMetadata(t *testing.T) {
	conn, _, _ := startWireTestServer(t)
	for _, sqlText := range []string{
		"CREATE TABLE samples (id INT PRIMARY KEY, n INT, d DECIMAL(8,2), f DOUBLE)",
		"INSERT INTO samples VALUES (1, 1, 1.10, 1.10), (2, 2, 2.20, 2.20), (3, 2, 2.20, 2.20)",
	} {
		if _, err := conn.Exec(sqlText); err != nil {
			t.Fatal(err)
		}
	}
	const query = "SELECT AVG(n), AVG(d), AVG(f) FROM samples"
	check := func(rows *sql.Rows, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		columns, err := rows.ColumnTypes()
		if err != nil {
			t.Fatal(err)
		}
		for i, want := range []string{"DECIMAL", "DECIMAL", "DOUBLE"} {
			if got := columns[i].DatabaseTypeName(); got != want {
				t.Errorf("column %d type %s, want %s", i, got, want)
			}
		}
		for i, want := range []int64{4, 6} {
			if _, scale, ok := columns[i].DecimalSize(); !ok || scale != want {
				t.Errorf("column %d scale %d, want %d (present=%t)", i, scale, want, ok)
			}
		}
		if !rows.Next() {
			t.Fatalf("missing AVG row: %v", rows.Err())
		}
		var integer, decimal string
		var approximate float64
		if err := rows.Scan(&integer, &decimal, &approximate); err != nil {
			t.Fatal(err)
		}
		if integer != "1.6667" || decimal != "1.833333" || approximate < 1.8333333 || approximate > 1.8333334 {
			t.Fatalf("AVG values: %s %s %v", integer, decimal, approximate)
		}
	}
	check(conn.Query(query))
	stmt, err := conn.Prepare(query)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	check(stmt.Query())
}
