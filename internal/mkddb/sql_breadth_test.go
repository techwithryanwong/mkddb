package mkddb

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCharsetConversionEncodings(t *testing.T) {
	db, _ := openTestDB(t)
	cases := []struct {
		q    string
		want string
	}{
		{`SELECT HEX(CONVERT('A' USING utf16))`, "0041"},
		{`SELECT HEX(CONVERT('A' USING utf16le))`, "4100"},
		{`SELECT HEX(CONVERT('A' USING utf32))`, "00000041"},
		{`SELECT HEX(CONVERT('A' USING ucs2))`, "0041"},
		{`SELECT HEX(CONVERT('é' USING latin1))`, "E9"},
		{`SELECT HEX(CONVERT('€' USING latin1))`, "80"},
		{`SELECT HEX(CONVERT('Привет' USING cp1251))`, "CFF0E8E2E5F2"},
		{`SELECT HEX(CONVERT('A' USING ascii))`, "41"},
		{`SELECT HEX(CONVERT('😀' USING utf8mb3))`, "3F"},
		{`SELECT HEX(CONVERT('😀' USING utf8mb4))`, "F09F9880"},
		{`SELECT CHARSET(CONVERT('x' USING utf16))`, "utf16"},
	}
	for _, c := range cases {
		got, err := db.Query(c.q)
		if err != nil {
			t.Fatalf("%s: %v", c.q, err)
		}
		if len(got.Rows) != 1 || !strings.EqualFold(strings.TrimSpace(asText(got.Rows[0][0])), c.want) {
			t.Errorf("%s = %v want %s", c.q, got.Rows, c.want)
		}
	}
}

func TestSQLModeEffectsAndPersist(t *testing.T) {
	db, dir := openTestDB(t)
	// IGNORE_SPACE: built-in function names may not be separated from '(' by whitespace by default.
	if _, err := db.Query(`SELECT COUNT (1)`); err == nil {
		t.Fatal("expected syntax error for COUNT (1) without IGNORE_SPACE")
	}
	mustExec(t, db, `SET SESSION sql_mode = 'IGNORE_SPACE'`)
	if got := mustQueryOne(t, db, `SELECT COUNT (1)`); asI64(t, got) != 1 {
		t.Fatalf("COUNT under IGNORE_SPACE=%v", got)
	}
	mustExec(t, db, `SET SESSION sql_mode = ''`)

	// NO_AUTO_VALUE_ON_ZERO preserves explicit 0 instead of generating a value.
	mustExec(t, db, `CREATE TABLE navz (k INT PRIMARY KEY, id INT AUTO_INCREMENT, v INT, UNIQUE KEY (id))`)
	mustExec(t, db, `INSERT INTO navz (k, id, v) VALUES (1, 0, 10)`)
	if got := mustQueryOne(t, db, `SELECT id FROM navz WHERE v = 10`); asI64(t, got) != 1 {
		t.Fatalf("AUTO_INCREMENT explicit 0 default gave %v", got)
	}
	mustExec(t, db, `SET SESSION sql_mode = 'NO_AUTO_VALUE_ON_ZERO'`)
	mustExec(t, db, `INSERT INTO navz (k, id, v) VALUES (2, 0, 20)`)
	if got := mustQueryOne(t, db, `SELECT id FROM navz WHERE v = 20`); asI64(t, got) != 0 {
		t.Fatalf("NO_AUTO_VALUE_ON_ZERO stored %v want 0", got)
	}
	mustExec(t, db, `SET SESSION sql_mode = ''`)
	mustExec(t, db, `INSERT INTO navz (k, id, v) VALUES (3, 0, 30)`)
	if got := mustQueryOne(t, db, `SELECT id FROM navz WHERE v = 30`); asI64(t, got) != 2 {
		t.Fatalf("auto increment resumed at %v want 2", got)
	}

	// ALLOW_INVALID_DATES accepts range-valid calendar-invalid dates.
	mustExec(t, db, `CREATE TABLE invdate (id INT PRIMARY KEY, d DATE, dt DATETIME)`)
	mustExec(t, db, `SET SESSION sql_mode = 'ALLOW_INVALID_DATES'`)
	mustExec(t, db, `INSERT INTO invdate VALUES (1, '2024-02-31', '2024-02-31 10:00:00')`)
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM invdate WHERE id = 1`); asI64(t, got) != 1 {
		t.Fatalf("ALLOW_INVALID_DATES insert count=%v", got)
	}
	mustExec(t, db, `SET SESSION sql_mode = 'STRICT_ALL_TABLES'`)
	if _, err := db.Exec(`INSERT INTO invdate VALUES (2, '2024-02-31', '2024-01-01 00:00:00')`); err == nil {
		t.Fatal("expected invalid date rejection in strict mode")
	}

	// TIME_TRUNCATE_FRACTIONAL vs default rounding for fsp-constrained columns.
	mustExec(t, db, `CREATE TABLE frac (id INT PRIMARY KEY, dt DATETIME(0), tm TIME(0))`)
	mustExec(t, db, `INSERT INTO frac VALUES (1, '2024-01-01 00:00:00.6', '00:00:00.6')`)
	rs := testQuery(t, db, `SELECT dt, tm FROM frac WHERE id = 1`)
	if asI64(t, rs.Rows[0][0]) != time.Date(2024, 1, 1, 0, 0, 1, 0, time.UTC).UnixMicro() {
		t.Fatalf("rounded dt micros=%v", rs.Rows[0][0])
	}
	if asI64(t, rs.Rows[0][1]) != 1_000_000 {
		t.Fatalf("rounded tm micros=%v", rs.Rows[0][1])
	}
	mustExec(t, db, `SET SESSION sql_mode = 'TIME_TRUNCATE_FRACTIONAL'`)
	mustExec(t, db, `INSERT INTO frac VALUES (2, '2024-01-01 00:00:00.6', '00:00:00.6')`)
	rs = testQuery(t, db, `SELECT dt, tm FROM frac WHERE id = 2`)
	if asI64(t, rs.Rows[0][0]) != time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro() {
		t.Fatalf("truncated dt micros=%v", rs.Rows[0][0])
	}
	if asI64(t, rs.Rows[0][1]) != 0 {
		t.Fatalf("truncated tm micros=%v", rs.Rows[0][1])
	}

	// NO_ENGINE_SUBSTITUTION controls whether unknown engines warn or error.
	mustExec(t, db, `SET SESSION sql_mode = ''`)
	mustExec(t, db, `CREATE TABLE engsub (id INT PRIMARY KEY) ENGINE=NoSuchEngine`)
	w := testQuery(t, db, `SHOW WARNINGS`)
	found1286 := false
	for _, r := range w.Rows {
		if asI64(t, r[1]) == 1286 {
			found1286 = true
		}
	}
	if !found1286 {
		t.Fatalf("expected engine substitution warning 1286: %v", w.Rows)
	}
	mustExec(t, db, `SET SESSION sql_mode = 'NO_ENGINE_SUBSTITUTION'`)
	if _, err := db.Exec(`CREATE TABLE engsub2 (id INT PRIMARY KEY) ENGINE=NoSuchEngine`); err == nil {
		t.Fatal("expected unknown engine error under NO_ENGINE_SUBSTITUTION")
	} else if !strings.Contains(err.Error(), "Unknown storage engine") {
		t.Fatalf("unexpected error: %v", err)
	}

	// SET PERSIST survives reopen and RESET PERSIST removes it.
	mustExec(t, db, `SET PERSIST max_binlog_size = 8192`)
	if got := mustQueryOne(t, db, `SELECT @@max_binlog_size`); asI64(t, got) != 8192 {
		t.Fatalf("persisted max_binlog_size=%v", got)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if got := mustQueryOne(t, db2, `SELECT @@max_binlog_size`); asI64(t, got) != 8192 {
		t.Fatalf("reopened max_binlog_size=%v", got)
	}
	mustExec(t, db2, `RESET PERSIST`)
	if got := mustQueryOne(t, db2, `SELECT @@max_binlog_size`); asI64(t, got) != 8192 {
		// RESET PERSIST changes persisted config, not current runtime value.
		t.Fatalf("runtime max_binlog_size after reset=%v", got)
	}
	_ = db2.Close()
	db3, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db3.Close()
	if got := mustQueryOne(t, db3, `SELECT @@max_binlog_size`); asI64(t, got) != defaultBinlogMaxSize {
		t.Fatalf("after reset persist max_binlog_size=%v", got)
	}
}

func TestTablespaceAndEngineDDL(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, `CREATE TABLESPACE ts1 ADD DATAFILE 'ts1.ibd' FILE_BLOCK_SIZE=8192 ENGINE=InnoDB COMMENT='test ts'`)
	if _, err := db.Exec(`CREATE TABLESPACE ts1 ADD DATAFILE 'x.ibd'`); err == nil {
		t.Fatal("expected duplicate tablespace error")
	}
	rs := testQuery(t, db, `SHOW CREATE TABLESPACE ts1`)
	if len(rs.Rows) != 1 || !strings.Contains(asText(rs.Rows[0][1]), "ts1.ibd") {
		t.Fatalf("show create tablespace=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SHOW TABLESPACES`)
	if len(rs.Rows) < 1 {
		t.Fatalf("show tablespaces empty")
	}
	rs = testQuery(t, db, `SELECT TABLESPACE_NAME, FILE_NAME, INITIAL_SIZE FROM information_schema.FILES WHERE TABLESPACE_NAME='ts1'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][2]) != 8192 {
		t.Fatalf("information_schema.FILES rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT NAME FROM information_schema.INNODB_TABLESPACES`)
	if len(rs.Rows) != 1 || !strings.Contains(asText(rs.Rows[0][0]), "ts1") {
		t.Fatalf("innodb_tablespaces rows=%v", rs.Rows)
	}
	mustExec(t, db, `CREATE TABLE tts (id INT PRIMARY KEY, v VARCHAR(8)) TABLESPACE ts1 ENGINE=InnoDB ROW_FORMAT=DYNAMIC COMMENT='hello' COMPRESSION='zlib' ENCRYPTION='N'`)
	ct := asText(testQuery(t, db, `SHOW CREATE TABLE tts`).Rows[0][1])
	for _, want := range []string{"ENGINE=InnoDB", "ROW_FORMAT=DYNAMIC", "TABLESPACE `ts1`", "COMPRESSION='ZLIB'", "ENCRYPTION='N'", "COMMENT='hello'"} {
		if !strings.Contains(ct, want) {
			t.Fatalf("SHOW CREATE TABLE missing %q:\n%s", want, ct)
		}
	}
	ts := testQuery(t, db, `SHOW TABLE STATUS LIKE 'tts'`)
	if len(ts.Rows) != 1 || asText(ts.Rows[0][1]) != "InnoDB" || asText(ts.Rows[0][3]) != "DYNAMIC" {
		t.Fatalf("SHOW TABLE STATUS=%v", ts.Rows)
	}
	if _, err := db.Exec(`ALTER TABLE tts TABLESPACE nonexistent`); err == nil {
		t.Fatal("expected missing tablespace error")
	}
	mustExec(t, db, `ALTER TABLE tts ENGINE=MyISAM ROW_FORMAT=COMPACT COMMENT='changed'`)
	ct = asText(testQuery(t, db, `SHOW CREATE TABLE tts`).Rows[0][1])
	if !strings.Contains(ct, "ENGINE=MyISAM") || !strings.Contains(ct, "ROW_FORMAT=COMPACT") || !strings.Contains(ct, "COMMENT='changed'") {
		t.Fatalf("after ALTER SHOW CREATE:\n%s", ct)
	}
	if _, err := db.Exec(`DROP TABLESPACE ts1`); err == nil {
		t.Fatal("expected non-empty tablespace drop error")
	}
	mustExec(t, db, `DROP TABLE tts`)
	mustExec(t, db, `DROP TABLESPACE ts1`)
	if _, err := db.Exec(`DROP TABLESPACE ts1`); err == nil {
		t.Fatal("expected missing tablespace error")
	}
}

func TestMySQLAndSysSchemaRelations(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, `CREATE USER 'app'@'localhost' IDENTIFIED BY 'pw'`)
	mustExec(t, db, `GRANT SELECT ON *.* TO 'app'@'localhost'`)
	mustExec(t, db, `CREATE TABLE schemat (id BIGINT PRIMARY KEY, v INT)`)
	mustExec(t, db, `CREATE PROCEDURE sp_schema() SELECT 1`)
	mustExec(t, db, `CREATE EVENT ev_schema ON SCHEDULE EVERY 1 DAY DO SELECT 1`)
	rs := testQuery(t, db, `SELECT User, plugin, Select_priv, account_locked FROM mysql.user WHERE User='app'`)
	if len(rs.Rows) != 1 || asText(rs.Rows[0][1]) != "mysql_native_password" || asText(rs.Rows[0][2]) != "Y" || asText(rs.Rows[0][3]) != "N" {
		t.Fatalf("mysql.user app row=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM mysql.db WHERE User='app'`)
	if asI64(t, rs.Rows[0][0]) < 1 {
		t.Fatalf("mysql.db rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM information_schema.USER_PRIVILEGES WHERE GRANTEE LIKE '%app%'`)
	if asI64(t, rs.Rows[0][0]) < 1 {
		t.Fatalf("USER_PRIVILEGES rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT name, type FROM mysql.proc WHERE name='sp_schema'`)
	if len(rs.Rows) != 1 || asText(rs.Rows[0][1]) != "PROCEDURE" {
		t.Fatalf("mysql.proc rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT name, status FROM mysql.event WHERE name='ev_schema'`)
	if len(rs.Rows) != 1 || asText(rs.Rows[0][1]) != "ENABLED" {
		t.Fatalf("mysql.event rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT sys_version, mysql_version FROM sys.version`)
	if len(rs.Rows) != 1 || !strings.Contains(asText(rs.Rows[0][1]), "8.4") {
		t.Fatalf("sys.version=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM sys.processlist`)
	if asI64(t, rs.Rows[0][0]) < 1 {
		t.Fatalf("sys.processlist=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT table_name FROM sys.schema_table_statistics WHERE table_name='schemat'`)
	if len(rs.Rows) != 1 {
		t.Fatalf("sys.schema_table_statistics=%v", rs.Rows)
	}
}

func TestXAFormatIDAndCrossSession(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, `CREATE TABLE xam (id BIGINT PRIMARY KEY, v INT)`)
	s1 := db.NewSession()
	s2 := db.NewSession()
	if _, err := s1.Exec(`XA START 'gtrid1','bqual1',42`); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec(`INSERT INTO xam VALUES (1, 10)`); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec(`XA END 'gtrid1','bqual1',42`); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec(`XA PREPARE 'gtrid1','bqual1',42`); err != nil {
		t.Fatal(err)
	}
	rec := testQuery(t, s2, `XA RECOVER`)
	if len(rec.Rows) != 1 || asI64(t, rec.Rows[0][0]) != 42 || asI64(t, rec.Rows[0][1]) != 6 || asI64(t, rec.Rows[0][2]) != 6 || asText(rec.Rows[0][3]) != "gtrid1bqual1" {
		t.Fatalf("XA RECOVER rows=%v", rec.Rows)
	}
	if _, err := s2.Exec(`XA COMMIT 'gtrid1','bqual1',42`); err != nil {
		t.Fatalf("cross-session XA COMMIT: %v", err)
	}
	if got := mustQueryOne(t, db, `SELECT v FROM xam WHERE id = 1`); asI64(t, got) != 10 {
		t.Fatalf("XA committed row missing: %v", got)
	}
	if len(testQuery(t, db, `XA RECOVER`).Rows) != 0 {
		t.Fatal("XA RECOVER should be empty after commit")
	}
	// Protocol errors.
	if _, err := db.Exec(`XA END 'nope'`); err == nil || !strings.Contains(err.Error(), "XAER_PROTO") {
		t.Fatalf("expected XAER_PROTO, got %v", err)
	}
	mustExec(t, db, `XA START 'tx2'`)
	if _, err := db.Exec(`XA PREPARE 'tx2'`); err == nil || !strings.Contains(err.Error(), "XAER_PROTO") {
		t.Fatalf("expected XAER_PROTO preparing active branch, got %v", err)
	}
	if _, err := db.Exec(`XA COMMIT 'tx2' ONE PHASE`); err != nil {
		t.Fatalf("one-phase commit: %v", err)
	}
	if _, err := db.Exec(`XA COMMIT 'missing'`); err == nil || !strings.Contains(err.Error(), "XAER_NOTA") {
		t.Fatalf("expected XAER_NOTA, got %v", err)
	}
}

func TestLoadDataIgnoreStartingByCharsetAndDefaults(t *testing.T) {
	db, dir := openTestDB(t)
	mustExec(t, db, `CREATE TABLE ld (id INT PRIMARY KEY, name VARCHAR(16), n INT DEFAULT 7)`)
	// Latin-1 encoded "café" (E9); leading prefix lines, duplicate id, omitted n.
	content := []byte("# comment\nROW:1\tcaf\xe9\t5\nROW:2\tbob\nROW:1\tdup\t9\n")
	path := filepath.Join(dir, "load.tsv")
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatal(err)
	}
	sql := `LOAD DATA INFILE '` + strings.ReplaceAll(path, `\`, `\\`) + `' IGNORE INTO TABLE ld (id, name, n) FIELDS TERMINATED BY '\t' LINES STARTING BY 'ROW:' CHARACTER SET latin1`
	res, err := db.Exec(sql)
	if err != nil {
		t.Fatalf("LOAD DATA: %v", err)
	}
	if res.RowsAffected != 2 {
		t.Fatalf("rows affected=%d want 2", res.RowsAffected)
	}
	warnings := db.Warnings()
	rs := testQuery(t, db, `SELECT id, name, n FROM ld ORDER BY id`)
	if len(rs.Rows) != 2 || asText(rs.Rows[0][1]) != "café" || asI64(t, rs.Rows[0][2]) != 5 || asText(rs.Rows[1][1]) != "bob" || asI64(t, rs.Rows[1][2]) != 7 {
		t.Fatalf("LOAD DATA rows=%v", rs.Rows)
	}
	found1062 := false
	for _, w := range warnings {
		if w.Code == 1062 {
			found1062 = true
		}
	}
	if !found1062 {
		t.Fatalf("LOAD DATA IGNORE warnings=%v", warnings)
	}
}
