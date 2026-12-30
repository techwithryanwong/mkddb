package mkddb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func openTestDB(t *testing.T) (*DB, string) {
	t.Helper()
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, dir
}

func mustExec(t *testing.T, db *DB, sql string, args ...any) Result {
	t.Helper()
	res, err := db.Exec(sql, args...)
	if err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
	return res
}

func mustQuery(t *testing.T, db *DB, sql string, args ...any) *ResultSet {
	t.Helper()
	rs, err := db.Query(sql, args...)
	if err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	return rs
}

func TestRowWidthFormula(t *testing.T) {
	cols := []Column{}
	defs := []struct {
		name string
		typ  string
		null bool
		pk   bool
		auto bool
	}{
		{"id", "BIGINT", false, true, true},
		{"name", "CHAR(32)", false, false, false},
		{"email", "VARCHAR(64)", false, false, false},
		{"age", "INT", true, false, false},
		{"score", "DOUBLE", true, false, false},
		{"created", "DATETIME", true, false, false},
	}
	for _, d := range defs {
		ct, err := ParseTypeString(d.typ)
		if err != nil {
			t.Fatal(err)
		}
		cols = append(cols, Column{Name: d.name, Type: ct, Nullable: d.null, Primary: d.pk, AutoIncrement: d.auto})
	}
	s, err := BuildSchema("users", cols, "", false)
	if err != nil {
		t.Fatal(err)
	}
	// 1 status + ceil(6/8)=1 null bitmap + 8+32+64+4+8+8 = 126
	if s.NullBitmapBytes != 1 || s.RowWidth != 126 {
		t.Fatalf("null bitmap=%d row_width=%d, want 1 and 126", s.NullBitmapBytes, s.RowWidth)
	}
	wantOffsets := map[string]int{"id": 2, "name": 10, "email": 42, "age": 106, "score": 110, "created": 118}
	for _, c := range s.Columns {
		if c.Offset != wantOffsets[c.Name] {
			t.Fatalf("column %s offset=%d want %d", c.Name, c.Offset, wantOffsets[c.Name])
		}
	}
	if s.PKMode != "rowid" || s.PrimaryKey != "id" {
		t.Fatalf("pk mode=%s key=%s", s.PKMode, s.PrimaryKey)
	}
}

func TestFileSizeFormula(t *testing.T) {
	db, dir := openTestDB(t)
	mustExec(t, db, `CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(16), age INT)`)
	mustExec(t, db, `INSERT INTO users (name, age) VALUES ('a', 1), ('bb', 2), ('ccc', 3)`)
	tb := db.tables["users"]
	rw := tb.Schema.RowWidth
	if got := tb.SlotOffset(2); got != int64(HeaderSize+2*rw) {
		t.Fatalf("slot offset=%d want %d", got, HeaderSize+2*rw)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(filepath.Join(dir, "users.fdb"))
	if err != nil {
		t.Fatal(err)
	}
	want := int64(HeaderSize + 3*rw)
	if st.Size() != want {
		t.Fatalf("file size=%d want exact formula %d (4096 + 3*%d)", st.Size(), want, rw)
	}
	if walSt, err := os.Stat(filepath.Join(dir, "users.wal")); err == nil && walSt.Size() != 0 {
		t.Fatalf("WAL not truncated after clean close: %d", walSt.Size())
	}
}

func TestTypeRoundTrip(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, `CREATE TABLE everything (
		id BIGINT PRIMARY KEY AUTO_INCREMENT,
		b BOOL,
		ti TINYINT,
		si SMALLINT,
		i INT,
		bi BIGINT,
		f FLOAT,
		d DOUBLE,
		dec DECIMAL(10,2),
		dt DATE,
		dtm DATETIME,
		c CHAR(8),
		v VARCHAR(12),
		bin BINARY(4),
		vbin VARBINARY(6)
	)`)
	mustExec(t, db, `INSERT INTO everything
		(b, ti, si, i, bi, f, d, dec, dt, dtm, c, v, bin, vbin)
		VALUES (1, -5, 300, -100000, 9000000000, 1.5, 2.25, 12.34, '2026-12-26', '2026-12-26T12:34:56Z', 'hello', 'world', 'abcd', '123456')`)
	rs := mustQuery(t, db, `SELECT * FROM everything WHERE id = 1`)
	if len(rs.Rows) != 1 {
		t.Fatalf("rows=%d want 1", len(rs.Rows))
	}
	row := map[string]any{}
	for i, c := range rs.Columns {
		row[c] = rs.Rows[0][i]
	}
	if row["id"] != int64(1) || row["b"] != int64(1) || row["ti"] != int64(-5) || row["si"] != int64(300) || row["i"] != int64(-100000) || row["bi"] != int64(9000000000) {
		t.Fatalf("integer round-trip failed: %+v", row)
	}
	if f, ok := row["f"].(float64); !ok || f != 1.5 {
		t.Fatalf("FLOAT round-trip=%v", row["f"])
	}
	if d, ok := row["d"].(float64); !ok || d != 2.25 {
		t.Fatalf("DOUBLE round-trip=%v", row["d"])
	}
	if dec, ok := row["dec"].(float64); !ok || dec < 12.339999 || dec > 12.340001 {
		t.Fatalf("DECIMAL round-trip=%v", row["dec"])
	}
	wantDate := time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC).Unix() / 86400
	if row["dt"] != wantDate {
		t.Fatalf("DATE=%v want days=%d", row["dt"], wantDate)
	}
	wantDT := time.Date(2026, 12, 26, 12, 34, 56, 0, time.UTC).UnixMicro()
	if row["dtm"] != wantDT {
		t.Fatalf("DATETIME=%v want micros=%d", row["dtm"], wantDT)
	}
	if row["c"] != "hello" || row["v"] != "world" {
		t.Fatalf("CHAR/VARCHAR=%v/%v", row["c"], row["v"])
	}
	if b, ok := row["bin"].([]byte); !ok || !bytes.Equal(b, []byte("abcd")) {
		t.Fatalf("BINARY=%v", row["bin"])
	}
	if b, ok := row["vbin"].([]byte); !ok || !bytes.Equal(b, []byte("123456")) {
		t.Fatalf("VARBINARY=%v", row["vbin"])
	}
}

func insertUsersN(t *testing.T, db *DB, n int) {
	t.Helper()
	var sb strings.Builder
	sb.WriteString("INSERT INTO users (id, name, age) VALUES ")
	for i := 1; i <= n; i++ {
		if i > 1 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "(%d, 'user%03d', %d)", i, i, 20+i%50)
	}
	mustExec(t, db, sb.String())
}

func TestDirectJumpSingleRead(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, `CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(16), age INT)`)
	insertUsersN(t, db, 100)
	tb := db.tables["users"]
	rw := tb.Schema.RowWidth
	var offsets []int64
	tb.Inst.Hook = func(offset int64, length int) {
		offsets = append(offsets, offset)
		if length != rw {
			t.Errorf("read length=%d want row_width=%d", length, rw)
		}
	}
	rs := mustQuery(t, db, `SELECT name, age FROM users WHERE id = 42`)
	if len(offsets) != 1 {
		t.Fatalf("direct lookup performed %d reads, want exactly 1 (offsets=%v)", len(offsets), offsets)
	}
	wantOff := int64(HeaderSize) + int64(41)*int64(rw)
	if offsets[0] != wantOff {
		t.Fatalf("read offset=%d want %d (4096 + 41 * %d)", offsets[0], wantOff, rw)
	}
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "user042" || rs.Rows[0][1] != int64(20+42%50) {
		t.Fatalf("unexpected result: %+v", rs.Rows)
	}
	// Prepared point lookup reuses the plan and still does one direct read.
	tb.Inst.Hook = func(offset int64, length int) { offsets = append(offsets, offset) }
	offsets = nil
	stmt, err := db.Prepare(`SELECT name FROM users WHERE id = ?`)
	if err != nil {
		t.Fatal(err)
	}
	rs2, err := stmt.Query(int64(7))
	if err != nil {
		t.Fatal(err)
	}
	if len(offsets) != 1 || offsets[0] != int64(HeaderSize)+6*int64(rw) {
		t.Fatalf("prepared point lookup reads=%v want one at %d", offsets, int64(HeaderSize)+6*int64(rw))
	}
	if len(rs2.Rows) != 1 || rs2.Rows[0][0] != "user007" {
		t.Fatalf("unexpected prepared result %+v", rs2.Rows)
	}
}

func TestExplainPointLookup(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, `CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(16), age INT)`)
	insertUsersN(t, db, 50)
	tb := db.tables["users"]
	rw := tb.Schema.RowWidth
	rs := mustQuery(t, db, `EXPLAIN SELECT name FROM users WHERE id = 42`)
	if len(rs.Rows) != 1 {
		t.Fatalf("explain rows=%d", len(rs.Rows))
	}
	plan := fmt.Sprint(rs.Rows[0][0])
	wantFormula := fmt.Sprintf("offset = 4096 + 41 * %d = %d", rw, 4096+41*rw)
	if !strings.Contains(plan, "PointLookup") || !strings.Contains(plan, wantFormula) || !strings.Contains(plan, "reads=1") {
		t.Fatalf("EXPLAIN plan %q missing direct offset formula %q", plan, wantFormula)
	}
}

func TestOversizeRejectedNoMutation(t *testing.T) {
	db, dir := openTestDB(t)
	mustExec(t, db, `CREATE TABLE t (id BIGINT PRIMARY KEY AUTO_INCREMENT, s VARCHAR(4) NOT NULL, b VARBINARY(3) NOT NULL)`)
	mustExec(t, db, `INSERT INTO t (s, b) VALUES ('abc', 'xyz')`)
	fdbPath := filepath.Join(dir, "t.fdb")
	before, err := os.ReadFile(fdbPath)
	if err != nil {
		t.Fatal(err)
	}
	beforeStat, _ := os.Stat(fdbPath)
	if _, err := db.Exec(`INSERT INTO t (s, b) VALUES ('abcde', 'xyz')`); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected oversize VARCHAR rejection, got %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t (s, b) VALUES ('abc', 'wxyz')`); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected oversize VARBINARY rejection, got %v", err)
	}
	rs := mustQuery(t, db, `SELECT COUNT(*) FROM t`)
	if rs.Rows[0][0] != int64(1) {
		t.Fatalf("failed oversize insert mutated rows: count=%v", rs.Rows[0][0])
	}
	after, _ := os.ReadFile(fdbPath)
	afterStat, _ := os.Stat(fdbPath)
	if !bytes.Equal(before, after) || beforeStat.Size() != afterStat.Size() {
		t.Fatal("failed oversize insert mutated .fdb bytes")
	}
}

func TestNullHandling(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, `CREATE TABLE n (id BIGINT PRIMARY KEY AUTO_INCREMENT, age INT, note CHAR(8))`)
	mustExec(t, db, `INSERT INTO n (age, note) VALUES (NULL, NULL), (30, 'hi')`)
	rs := mustQuery(t, db, `SELECT id, age, note FROM n ORDER BY id`)
	if len(rs.Rows) != 2 || rs.Rows[0][1] != nil || rs.Rows[0][2] != nil {
		t.Fatalf("NULL row not round-tripped: %+v", rs.Rows)
	}
	if rs.Rows[1][1] != int64(30) || rs.Rows[1][2] != "hi" {
		t.Fatalf("non-NULL row wrong: %+v", rs.Rows[1])
	}
	isNull := mustQuery(t, db, `SELECT id FROM n WHERE age IS NULL`)
	if len(isNull.Rows) != 1 || isNull.Rows[0][0] != int64(1) {
		t.Fatalf("IS NULL result: %+v", isNull.Rows)
	}
	notNull := mustQuery(t, db, `SELECT id FROM n WHERE age IS NOT NULL`)
	if len(notNull.Rows) != 1 || notNull.Rows[0][0] != int64(2) {
		t.Fatalf("IS NOT NULL result: %+v", notNull.Rows)
	}
	// NULL comparisons are not true in WHERE.
	none := mustQuery(t, db, `SELECT id FROM n WHERE age = NULL`)
	if len(none.Rows) != 0 {
		t.Fatalf("age = NULL returned rows: %+v", none.Rows)
	}
}

func TestStatusTransitions(t *testing.T) {
	db, dir := openTestDB(t)
	mustExec(t, db, `CREATE TABLE s (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(8))`)
	mustExec(t, db, `INSERT INTO s (name) VALUES ('a'), ('b'), ('c')`)
	tb := db.tables["s"]
	rw := tb.Schema.RowWidth
	offset1 := tb.SlotOffset(1)
	raw, err := os.ReadFile(filepath.Join(dir, "s.fdb"))
	if err != nil {
		t.Fatal(err)
	}
	if raw[offset1] != StatusLive {
		t.Fatalf("slot 1 status=%d want live", raw[offset1])
	}
	mustExec(t, db, `DELETE FROM s WHERE id = 2`)
	rs := mustQuery(t, db, `SELECT COUNT(*) FROM s`)
	if rs.Rows[0][0] != int64(2) {
		t.Fatalf("after delete count=%v want 2", rs.Rows[0][0])
	}
	rawAfterDelete, _ := os.ReadFile(filepath.Join(dir, "s.fdb"))
	// .fdb is updated asynchronously under WAL; WAL replay is required after a crash,
	// but a committed transaction has already been applied to the data file.
	if rawAfterDelete[offset1] != StatusDeleted {
		t.Fatalf("slot 1 status=%d want deleted", rawAfterDelete[offset1])
	}
	// Re-inserting the deleted id (2) reuses the slot and marks it live.
	mustExec(t, db, `INSERT INTO s (id, name) VALUES (2, 'B2')`)
	rs = mustQuery(t, db, `SELECT name FROM s WHERE id = 2`)
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "B2" {
		t.Fatalf("reinserted row result=%+v", rs.Rows)
	}
	// Explicit id 5 creates empty gap slots 3,4; file size follows max slot formula.
	mustExec(t, db, `INSERT INTO s (id, name) VALUES (5, 'e')`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(filepath.Join(dir, "s.fdb"))
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() != int64(HeaderSize+5*rw) {
		t.Fatalf("sparse file size=%d want %d", st.Size(), HeaderSize+5*rw)
	}
	fileBytes, _ := os.ReadFile(filepath.Join(dir, "s.fdb"))
	off3 := int64(HeaderSize) + 3*int64(rw)
	if fileBytes[off3] != StatusEmpty {
		t.Fatalf("gap slot 3 status=%d want empty", fileBytes[off3])
	}
	if fileBytes[off3+int64(rw)] != StatusLive {
		t.Fatalf("slot 4 (id=5) status=%d want live", fileBytes[off3+int64(rw)])
	}
}

func TestSQLAcceptanceSuite(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, "CREATE TABLE IF NOT EXISTS `users` (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(16) NOT NULL, age INT, score DOUBLE, tag VARCHAR(8))")
	mustExec(t, db, `INSERT INTO users (name, age, score, tag) VALUES
		('alice', 30, 9.5, 'a'), ('bob', 25, 7.0, 'b'), ('carol', 35, 8.25, NULL), ('dave', 28, 6.5, 'a')`)
	rs := mustQuery(t, db, `SELECT name FROM users WHERE age >= 25 AND age < 35 ORDER BY age DESC LIMIT 2 OFFSET 1`)
	if len(rs.Rows) != 2 || rs.Rows[0][0] != "dave" || rs.Rows[1][0] != "bob" {
		t.Fatalf("AND/ORDER/LIMIT/OFFSET result=%+v", rs.Rows)
	}
	rs = mustQuery(t, db, `SELECT name FROM users WHERE age BETWEEN 26 AND 31 ORDER BY name`)
	if len(rs.Rows) != 2 || rs.Rows[0][0] != "alice" || rs.Rows[1][0] != "dave" {
		t.Fatalf("BETWEEN result=%+v", rs.Rows)
	}
	rs = mustQuery(t, db, `SELECT name FROM users WHERE tag IN ('a','b') AND NOT name = 'bob' ORDER BY name`)
	if len(rs.Rows) != 2 || rs.Rows[0][0] != "alice" || rs.Rows[1][0] != "dave" {
		t.Fatalf("IN/NOT result=%+v", rs.Rows)
	}
	rs = mustQuery(t, db, `SELECT name FROM users WHERE score <> 7.0 AND age > 26 OR name = 'bob' ORDER BY name`)
	if len(rs.Rows) != 4 {
		t.Fatalf("OR/<> result=%+v", rs.Rows)
	}
	rs = mustQuery(t, db, `SELECT COUNT(*) FROM users WHERE tag IS NOT NULL`)
	if rs.Rows[0][0] != int64(3) {
		t.Fatalf("COUNT IS NOT NULL=%v want 3", rs.Rows[0][0])
	}
	rs = mustQuery(t, db, `SELECT * FROM users WHERE id = 2`)
	if len(rs.Rows) != 1 || rs.Columns[1] != "name" || rs.Rows[0][1] != "bob" {
		t.Fatalf("SELECT * result=%+v cols=%v", rs.Rows, rs.Columns)
	}
	// UPDATE and DELETE.
	mustExec(t, db, `UPDATE users SET age = age + 1, score = 7.5 WHERE id = 2`)
	rs = mustQuery(t, db, `SELECT age, score FROM users WHERE id = 2`)
	if rs.Rows[0][0] != int64(26) || rs.Rows[0][1] != 7.5 {
		t.Fatalf("UPDATE result=%+v", rs.Rows)
	}
	mustExec(t, db, `DELETE FROM users WHERE id = 3`)
	rs = mustQuery(t, db, `SELECT COUNT(*) FROM users`)
	if rs.Rows[0][0] != int64(3) {
		t.Fatalf("DELETE count=%v want 3", rs.Rows[0][0])
	}
	// Non-rowid PK uses the fixed-width hash index, equality lookup and uniqueness.
	mustExec(t, db, `CREATE TABLE kv (k VARCHAR(8) PRIMARY KEY, v INT UNIQUE, note CHAR(8))`)
	mustExec(t, db, `INSERT INTO kv (k, v, note) VALUES ('alpha', 1, 'one'), ('beta', 2, 'two')`)
	rs = mustQuery(t, db, `SELECT note FROM kv WHERE k = 'beta'`)
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "two" {
		t.Fatalf("hash index lookup result=%+v", rs.Rows)
	}
	if _, err := db.Exec(`INSERT INTO kv (k, v, note) VALUES ('alpha', 3, 'dup')`); err == nil {
		t.Fatal("duplicate PK accepted")
	}
	if _, err := db.Exec(`INSERT INTO kv (k, v, note) VALUES ('gamma', 1, 'dup')`); err == nil {
		t.Fatal("duplicate UNIQUE accepted")
	}
	mustExec(t, db, `UPDATE kv SET k = 'gamma' WHERE k = 'alpha'`)
	rs = mustQuery(t, db, `SELECT note FROM kv WHERE k = 'gamma'`)
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "one" {
		t.Fatalf("PK update index result=%+v", rs.Rows)
	}
	// Updating a primary key is rejected for direct rowid tables.
	if _, err := db.Exec(`UPDATE users SET id = 99 WHERE id = 1`); err == nil {
		t.Fatal("PK update on rowid table accepted")
	}
	mustExec(t, db, `DROP TABLE IF EXISTS kv`)
	mustExec(t, db, `DROP TABLE IF EXISTS nonexistent`)
}

func TestUnsupportedSQLRejected(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, `CREATE TABLE t (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(8))`)
	mustExec(t, db, `INSERT INTO t (name) VALUES ('a')`)
	cases := []string{
		`SELECT DISTINCT name FROM t`,
		`SELECT * FROM t JOIN t2 ON t.id = t2.id`,
		`SELECT * FROM t1, t2`,
		`SELECT name FROM t GROUP BY name`,
		`ALTER TABLE t ADD COLUMN x INT`,
		`CREATE TABLE bad (x FOOBAR)`,
		`CREATE TABLE bad2 (x VARCHAR)`,
		`INSERT INTO t (name) VALUES ('a'); SELECT * FROM t`,
		`SELECT * FROM t WHERE name LIKE 'a%'`,
		`SELECT * FROM t LIMIT -1`,
	}
	for _, sql := range cases {
		if _, err := db.Query(sql); err == nil {
			if _, err2 := db.Exec(sql); err2 == nil {
				t.Fatalf("unsupported SQL accepted: %q", sql)
			}
		}
	}
	rs := mustQuery(t, db, `SELECT COUNT(*) FROM t`)
	if rs.Rows[0][0] != int64(1) {
		t.Fatalf("unsupported SQL mutated table: count=%v", rs.Rows[0][0])
	}
}

// ---- WAL recovery tests ----

func walFixture(t *testing.T, schema *Schema) (dir, dataPath, walPath string, row []byte) {
	t.Helper()
	dir = t.TempDir()
	if err := CreateTableFile(dir, schema); err != nil {
		t.Fatal(err)
	}
	dataPath, walPath, _ = tablePaths(dir, schema)
	vals := map[string]any{}
	for _, c := range schema.Columns {
		if c.Primary && c.AutoIncrement {
			vals[c.Name] = int64(1)
		} else if c.Nullable {
			vals[c.Name] = nil
		} else if c.Type.IsInteger() {
			vals[c.Name] = int64(7)
		} else if c.Type.IsNumeric() {
			vals[c.Name] = 1.5
		} else {
			vals[c.Name] = "x"
		}
	}
	row, err := EncodeRow(schema, vals, StatusLive)
	if err != nil {
		t.Fatal(err)
	}
	return
}

func walSchema(t *testing.T) *Schema {
	t.Helper()
	bi, _ := ParseTypeString("BIGINT")
	c, _ := ParseTypeString("CHAR(8)")
	i, _ := ParseTypeString("INT")
	s, err := BuildSchema("w", []Column{
		{Name: "id", Type: bi, Primary: true, AutoIncrement: true, Nullable: false},
		{Name: "name", Type: c, Nullable: false},
		{Name: "age", Type: i, Nullable: true},
	}, "", false)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestWALRecoveryTruncatedTail(t *testing.T) {
	s := walSchema(t)
	dir, dataPath, walPath, row := walFixture(t, s)
	var wal bytes.Buffer
	wal.Write(encodeWalFrame(walBegin, 1, 0, nil))
	wal.Write(encodeWalFrame(walRow, 2, 0, row))
	wal.Write(encodeWalFrame(walCommit, 3, 0, nil))
	// Truncated trailing frame (partial header).
	wal.Write([]byte("FWAL\x01\x02"))
	if err := os.WriteFile(walPath, wal.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := recoverWAL(dataPath, walPath, s.RowWidth); err != nil {
		t.Fatal(err)
	}
	if st, _ := os.Stat(walPath); st.Size() != 0 {
		t.Fatalf("WAL not truncated after recovery: %d", st.Size())
	}
	tb, err := OpenTable(dir, s)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	if tb.SlotCount() != 1 {
		t.Fatalf("slots=%d want 1", tb.SlotCount())
	}
	got, err := tb.ReadRow(0)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, row) {
		t.Fatal("recovered row differs from committed after-image")
	}
}

func TestWALRecoveryCorruptTail(t *testing.T) {
	s := walSchema(t)
	dir, dataPath, walPath, row := walFixture(t, s)
	var wal bytes.Buffer
	wal.Write(encodeWalFrame(walBegin, 1, 0, nil))
	wal.Write(encodeWalFrame(walRow, 2, 0, row))
	wal.Write(encodeWalFrame(walCommit, 3, 0, nil))
	// Corrupt a second transaction's frame CRC; it has no COMMIT anyway.
	bad := encodeWalFrame(walRow, 5, 1, row)
	bad[len(bad)-1] ^= 0xff
	wal.Write(encodeWalFrame(walBegin, 4, 0, nil))
	wal.Write(bad)
	if err := os.WriteFile(walPath, wal.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := recoverWAL(dataPath, walPath, s.RowWidth); err != nil {
		t.Fatal(err)
	}
	tb, err := OpenTable(dir, s)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	if tb.SlotCount() != 1 {
		t.Fatalf("slots=%d want 1 (corrupt/uncommitted tail must be ignored)", tb.SlotCount())
	}
	if got, _ := tb.ReadRow(0); !bytes.Equal(got, row) {
		t.Fatal("committed row lost after corrupt tail")
	}
}

func TestUncommittedInvisible(t *testing.T) {
	s := walSchema(t)
	dir, dataPath, walPath, rowA := walFixture(t, s)
	// Row B is a distinct live row for slot 1.
	valsA, err := DecodeRow(s, rowA)
	if err != nil {
		t.Fatal(err)
	}
	valsB := map[string]any{}
	for k, v := range valsA {
		valsB[k] = v
	}
	valsB["id"] = int64(2)
	valsB["name"] = "bb"
	rowB, err := EncodeRow(s, valsB, StatusLive)
	if err != nil {
		t.Fatal(err)
	}
	var wal bytes.Buffer
	wal.Write(encodeWalFrame(walBegin, 1, 0, nil))
	wal.Write(encodeWalFrame(walRow, 2, 0, rowA))
	wal.Write(encodeWalFrame(walCommit, 3, 0, nil))
	// Second transaction begins, writes row B, but never commits.
	wal.Write(encodeWalFrame(walBegin, 4, 0, nil))
	wal.Write(encodeWalFrame(walRow, 5, 1, rowB))
	if err := os.WriteFile(walPath, wal.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := recoverWAL(dataPath, walPath, s.RowWidth); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(dataPath)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() != int64(HeaderSize+s.RowWidth) {
		t.Fatalf("data size=%d; uncommitted row must not be applied (want %d)", st.Size(), HeaderSize+s.RowWidth)
	}
	tb, err := OpenTable(dir, s)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	if tb.SlotCount() != 1 {
		t.Fatalf("slots=%d want 1", tb.SlotCount())
	}
}

func TestHeaderCorruptionDetected(t *testing.T) {
	db, dir := openTestDB(t)
	mustExec(t, db, `CREATE TABLE c (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(8))`)
	mustExec(t, db, `INSERT INTO c (name) VALUES ('a')`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, "c.fdb")
	data, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt header magic.
	bad := append([]byte(nil), data...)
	copy(bad[0:8], []byte("BADMAGIC"))
	if err := os.WriteFile(p, bad, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); err == nil {
		t.Fatal("database with corrupted table header opened successfully")
	}
	// Restore header, corrupt file-length invariant.
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, append(data, 0x00), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); err == nil {
		t.Fatal("database with non-multiple .fdb size opened successfully")
	}
}

func TestImportCSVAndRollback(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, `CREATE TABLE imp (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(8) NOT NULL, age INT NOT NULL)`)
	res, err := db.ImportCSV("imp", strings.NewReader("name,age\nann,30\nbob,25\ncarol,40\n"))
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsAffected != 3 {
		t.Fatalf("imported %d rows, want 3", res.RowsAffected)
	}
	rs := mustQuery(t, db, `SELECT id, name, age FROM imp ORDER BY id`)
	if len(rs.Rows) != 3 || rs.Rows[1][1] != "bob" || rs.Rows[2][2] != int64(40) {
		t.Fatalf("imported rows wrong: %+v", rs.Rows)
	}
	// A bad row rolls back the entire import transaction.
	bad := "name,age\ndave,20\nevil,999999999999999999999999\n"
	if _, err := db.ImportCSV("imp", strings.NewReader(bad)); err == nil {
		t.Fatal("bad CSV import succeeded")
	}
	rs = mustQuery(t, db, `SELECT COUNT(*) FROM imp`)
	if rs.Rows[0][0] != int64(3) {
		t.Fatalf("failed import was not atomic: count=%v want 3", rs.Rows[0][0])
	}
	// Quoted CSV fields are parsed via the encoding/csv fallback.
	res, err = db.ImportCSV("imp", strings.NewReader("name,age\n\"zo,e\",33\n"))
	if err != nil || res.RowsAffected != 1 {
		t.Fatalf("quoted import res=%+v err=%v", res, err)
	}
	rs = mustQuery(t, db, `SELECT name FROM imp WHERE age = 33`)
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "zo,e" {
		t.Fatalf("quoted field result=%+v", rs.Rows)
	}
	// Oversized fixed slot in CSV fails without partial rows.
	if _, err := db.ImportCSV("imp", strings.NewReader("name,age\nthis-name-is-too-long,44\n")); err == nil {
		t.Fatal("oversize CSV value accepted")
	}
	rs = mustQuery(t, db, `SELECT COUNT(*) FROM imp`)
	if rs.Rows[0][0] != int64(4) {
		t.Fatalf("failed oversize import mutated rows: count=%v want 4", rs.Rows[0][0])
	}
}

// Keep binary import future-proof for tests constructing frames.
var _ = binary.LittleEndian
var _ = crc32.Checksum
