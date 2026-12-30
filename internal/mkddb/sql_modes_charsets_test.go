package mkddb

import (
	"strings"
	"testing"
)

func TestSQLModesExpansionAndEffects(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `SET sql_mode = 'PIPES_AS_CONCAT'`)
	if got := mustQueryOne(t, db, `SELECT 'a' || 'b'`); got != "ab" {
		t.Fatalf("PIPES_AS_CONCAT result=%v", got)
	}
	testExec(t, db, `SET sql_mode = ''`)
	if got := mustQueryOne(t, db, `SELECT 'a' || 'b'`); got != false {
		t.Fatalf("default || result=%v want false", got)
	}

	// HIGH_NOT_PRECEDENCE: NOT binds tighter than +.
	if got := mustQueryOne(t, db, `SELECT NOT 1 + 1`); got != false {
		t.Fatalf("default NOT precedence=%v want false", got)
	}
	testExec(t, db, `SET sql_mode = 'HIGH_NOT_PRECEDENCE'`)
	if got := mustQueryOne(t, db, `SELECT NOT 1 + 1`); got != int64(1) {
		t.Fatalf("HIGH_NOT_PRECEDENCE NOT 1 + 1 = %v want 1", got)
	}

	// NO_BACKSLASH_ESCAPES preserves backslashes literally.
	testExec(t, db, `SET sql_mode = ''`)
	if got := mustQueryOne(t, db, `SELECT LENGTH('a\nb')`); got != int64(3) {
		t.Fatalf("default escape length=%v want 3", got)
	}
	testExec(t, db, `SET sql_mode = 'NO_BACKSLASH_ESCAPES'`)
	if got := mustQueryOne(t, db, `SELECT LENGTH('a\nb')`); got != int64(4) {
		t.Fatalf("NO_BACKSLASH_ESCAPES length=%v want 4", got)
	}

	// PAD_CHAR_TO_FULL_LENGTH pads CHAR values on retrieval.
	testExec(t, db, `SET sql_mode = ''`)
	testExec(t, db, `CREATE TABLE pad_t (id INT PRIMARY KEY, c CHAR(5))`)
	testExec(t, db, `INSERT INTO pad_t VALUES (1, 'ab')`)
	if got := mustQueryOne(t, db, `SELECT c FROM pad_t WHERE id = 1`); got != "ab" {
		t.Fatalf("default CHAR=%q", got)
	}
	testExec(t, db, `SET sql_mode = 'PAD_CHAR_TO_FULL_LENGTH'`)
	if got := mustQueryOne(t, db, `SELECT c FROM pad_t WHERE id = 1`); got != "ab   " {
		t.Fatalf("padded CHAR=%q want %q", got, "ab   ")
	}
	if got := mustQueryOne(t, db, `SELECT LENGTH(c) FROM pad_t WHERE id = 1`); got != int64(5) {
		t.Fatalf("padded CHAR length=%v want 5", got)
	}

	// NO_UNSIGNED_SUBTRACTION.
	testExec(t, db, `SET sql_mode = ''`)
	if _, err := db.Query(`SELECT CAST(1 AS UNSIGNED) - CAST(2 AS UNSIGNED)`); err == nil {
		t.Fatalf("unsigned subtraction should fail without NO_UNSIGNED_SUBTRACTION")
	}
	testExec(t, db, `SET sql_mode = 'NO_UNSIGNED_SUBTRACTION'`)
	if got := mustQueryOne(t, db, `SELECT CAST(1 AS UNSIGNED) - CAST(2 AS UNSIGNED)`); got != int64(-1) {
		t.Fatalf("NO_UNSIGNED_SUBTRACTION result=%v want -1", got)
	}

	// ANSI expands to its component modes.
	db.SetSQLMode("ANSI")
	mode := db.SQLMode()
	for _, flag := range []string{"ANSI_QUOTES", "PIPES_AS_CONCAT", "REAL_AS_FLOAT", "IGNORE_SPACE", "ONLY_FULL_GROUP_BY"} {
		if !strings.Contains(mode, flag) {
			t.Fatalf("ANSI expansion missing %s: %s", flag, mode)
		}
	}
	if got := mustQueryOne(t, db, `SELECT 'a' || 'b'`); got != "ab" {
		t.Fatalf("ANSI PIPES concat=%v", got)
	}

	// Invalid modes are rejected like MySQL (1231).
	db.SetSQLMode("")
	if _, err := db.Exec(`SET sql_mode = 'NOT_A_REAL_MODE'`); err == nil || diagCodeOf(err) != 1231 {
		t.Fatalf("invalid sql_mode err=%v code=%d", err, diagCodeOf(err))
	}

	// REAL_AS_FLOAT maps REAL columns to FLOAT.
	testExec(t, db, `SET sql_mode = 'REAL_AS_FLOAT'`)
	testExec(t, db, `CREATE TABLE real_t (id INT PRIMARY KEY, r REAL)`)
	testExec(t, db, `INSERT INTO real_t VALUES (1, 1.5)`)
	schema, err := db.TableSchema("real_t")
	if err != nil {
		t.Fatal(err)
	}
	if schema.ColumnByName("r").Type.Kind != TypeFloat {
		t.Fatalf("REAL with REAL_AS_FLOAT kind=%v", schema.ColumnByName("r").Type.Kind)
	}
}

func TestCollationSemanticsAndFunctions(t *testing.T) {
	db := testDB(t)
	// Accent-insensitive utf8mb4 collations vs accent-sensitive 0900_as_ci.
	if got := mustQueryOne(t, db, `SELECT 'Café' = 'Cafe' COLLATE utf8mb4_general_ci`); got != true {
		t.Fatalf("general_ci accent=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT 'Café' = 'Cafe' COLLATE utf8mb4_unicode_ci`); got != true {
		t.Fatalf("unicode_ci accent=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT 'Café' = 'Cafe' COLLATE utf8mb4_0900_ai_ci`); got != true {
		t.Fatalf("0900_ai_ci accent=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT 'Café' COLLATE utf8mb4_0900_as_ci = 'Cafe' COLLATE utf8mb4_0900_as_ci`); got != false {
		t.Fatalf("0900_as_ci accent=%v want false", got)
	}
	// Case sensitivity.
	if got := mustQueryOne(t, db, `SELECT 'A' = 'a' COLLATE utf8mb4_0900_as_cs`); got != false {
		t.Fatalf("0900_as_cs case=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT 'A' = 'a' COLLATE utf8mb4_0900_as_ci`); got != true {
		t.Fatalf("0900_as_ci case=%v", got)
	}
	// PAD SPACE vs NO PAD.
	if got := mustQueryOne(t, db, `SELECT 'a' = 'a ' COLLATE utf8mb4_general_ci`); got != true {
		t.Fatalf("general_ci pad=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT 'a' = 'a ' COLLATE utf8mb4_0900_ai_ci`); got != false {
		t.Fatalf("0900_ai_ci no-pad=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT 'a' = 'a ' COLLATE utf8mb4_bin`); got != true {
		t.Fatalf("utf8mb4_bin pad=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT 'a' = 'a ' COLLATE utf8mb4_0900_bin`); got != false {
		t.Fatalf("0900_bin no-pad=%v", got)
	}
	// LIKE collation behavior.
	if got := mustQueryOne(t, db, `SELECT 'Café' LIKE 'cafe' COLLATE utf8mb4_unicode_ci`); got != true {
		t.Fatalf("LIKE unicode_ci=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT 'Café' LIKE 'Caf%' COLLATE utf8mb4_bin`); got != true {
		t.Fatalf("LIKE bin case-sensitive match=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT 'Café' LIKE 'caf%' COLLATE utf8mb4_bin`); got != false {
		t.Fatalf("LIKE bin case-sensitive mismatch=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT 'Café' LIKE 'cafe' COLLATE utf8mb4_0900_as_ci`); got != false {
		t.Fatalf("LIKE 0900_as_ci=%v want false", got)
	}

	// Column-level collation, CHARSET/COLLATION functions, latin1 tables.
	testExec(t, db, `CREATE TABLE cs_t (
		id INT PRIMARY KEY,
		a VARCHAR(8) CHARSET latin1 COLLATE latin1_bin,
		b CHAR(6) CHARACTER SET ascii,
		c VARCHAR(10)
	) DEFAULT CHARSET=latin1 COLLATE=latin1_general_ci`)
	testExec(t, db, `INSERT INTO cs_t VALUES (1, 'A', 'x', 'Ab')`)
	if got := mustQueryOne(t, db, `SELECT CHARSET(a) FROM cs_t WHERE id = 1`); got != "latin1" {
		t.Fatalf("CHARSET(a)=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COLLATION(a) FROM cs_t WHERE id = 1`); got != "latin1_bin" {
		t.Fatalf("COLLATION(a)=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT CHARSET(b) FROM cs_t WHERE id = 1`); got != "ascii" {
		t.Fatalf("CHARSET(b)=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COLLATION(c) FROM cs_t WHERE id = 1`); got != "latin1_general_ci" {
		t.Fatalf("COLLATION(c)=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM cs_t WHERE a = 'a'`); got != int64(0) {
		t.Fatalf("latin1_bin case-sensitive count=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM cs_t WHERE c = 'ab'`); got != int64(1) {
		t.Fatalf("table default collation case-insensitive count=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COERCIBILITY(a) FROM cs_t WHERE id = 1`); got != int64(2) {
		t.Fatalf("COERCIBILITY(column)=%v", got)
	}

	// information_schema metadata.
	if got := mustQueryOne(t, db, `SELECT TABLE_COLLATION FROM information_schema.TABLES WHERE TABLE_NAME = 'cs_t'`); got != "latin1_general_ci" {
		t.Fatalf("IS.TABLES collation=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT CHARACTER_SET_NAME FROM information_schema.COLUMNS WHERE TABLE_NAME = 'cs_t' AND COLUMN_NAME = 'a'`); got != "latin1" {
		t.Fatalf("IS.COLUMNS charset=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT DEFAULT_COLLATE_NAME FROM information_schema.CHARACTER_SETS WHERE CHARACTER_SET_NAME = 'latin1'`); got != "latin1_swedish_ci" {
		t.Fatalf("IS.CHARACTER_SETS latin1 default=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT ID FROM information_schema.COLLATIONS WHERE COLLATION_NAME = 'utf8mb4_bin'`); got != int64(46) {
		t.Fatalf("IS.COLLATIONS utf8mb4_bin id=%v", got)
	}
	rs := testQuery(t, db, `SHOW CHARACTER SET LIKE 'utf8mb4'`)
	if len(rs.Rows) != 1 || asStr(rs.Rows[0][0]) != "utf8mb4" {
		t.Fatalf("SHOW CHARACTER SET=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SHOW COLLATION LIKE 'utf8mb4_0900_ai_ci'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][2]) != 255 || asStr(rs.Rows[0][3]) != "Yes" {
		t.Fatalf("SHOW COLLATION=%v", rs.Rows)
	}

	// Unknown charset/collation and mismatch errors.
	if _, err := db.Exec(`CREATE TABLE bad_cs (x VARCHAR(4) CHARACTER SET nosuch)`); err == nil || diagCodeOf(err) != 1115 {
		t.Fatalf("unknown charset err=%v code=%d", err, diagCodeOf(err))
	}
	if _, err := db.Exec(`CREATE TABLE bad_coll (x VARCHAR(4) COLLATE nosuch_ci)`); err == nil || diagCodeOf(err) != 1273 {
		t.Fatalf("unknown collation err=%v code=%d", err, diagCodeOf(err))
	}
	if _, err := db.Exec(`CREATE TABLE bad_mix (x VARCHAR(4) CHARACTER SET ascii COLLATE latin1_bin)`); err == nil || diagCodeOf(err) != 1253 {
		t.Fatalf("charset/collation mismatch err=%v code=%d", err, diagCodeOf(err))
	}
}

func TestCharsetConversionAndSessionVariables(t *testing.T) {
	db := testDB(t)
	// CONVERT USING.
	if got := mustQueryOne(t, db, `SELECT CONVERT('abc' USING ascii)`); got != "abc" {
		t.Fatalf("CONVERT ascii=%q", got)
	}
	if got := mustQueryOne(t, db, `SELECT CONVERT('é' USING ascii)`); got != "?" {
		t.Fatalf("CONVERT unrepresentable ascii=%q", got)
	}
	if got := mustQueryOne(t, db, `SELECT HEX(CONVERT('€' USING latin1))`); strings.ToUpper(normStr(got)) != "80" {
		t.Fatalf("CONVERT euro latin1 hex=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT CAST('é' AS CHAR CHARACTER SET ascii)`); got != "?" {
		t.Fatalf("CAST ascii charset=%q", got)
	}
	if _, err := db.Query(`SELECT CONVERT('x' USING nosuch)`); err == nil || diagCodeOf(err) != 1115 {
		t.Fatalf("CONVERT unknown charset err=%v", err)
	}

	// Session variable reporting and SET NAMES.
	testExec(t, db, `SET NAMES latin1 COLLATE latin1_bin`)
	if got := mustQueryOne(t, db, `SELECT @@character_set_connection`); got != "latin1" {
		t.Fatalf("@@character_set_connection=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT @@collation_connection`); got != "latin1_bin" {
		t.Fatalf("@@collation_connection=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT 'A' = 'a'`); got != false {
		t.Fatalf("latin1_bin session compare=%v", got)
	}
	testExec(t, db, `SET character_set_results = 'ascii'`)
	if got := mustQueryOne(t, db, `SELECT @@character_set_results`); got != "ascii" {
		t.Fatalf("@@character_set_results=%v", got)
	}
	if _, err := db.Exec(`SET character_set_client = 'nosuch'`); err == nil || diagCodeOf(err) != 1115 {
		t.Fatalf("SET unknown charset err=%v", err)
	}
	rs := testQuery(t, db, `SHOW VARIABLES LIKE 'character_set_connection'`)
	if len(rs.Rows) != 1 || asStr(rs.Rows[0][1]) != "latin1" {
		t.Fatalf("SHOW VARIABLES charset=%v", rs.Rows)
	}
}

func TestAlterTableCharsetConversion(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE alt_cs (id INT PRIMARY KEY, s VARCHAR(10))`)
	testExec(t, db, `INSERT INTO alt_cs VALUES (1, 'Hello')`)
	testExec(t, db, `ALTER TABLE alt_cs CONVERT TO CHARACTER SET ascii COLLATE ascii_bin`)
	schema, err := db.TableSchema("alt_cs")
	if err != nil {
		t.Fatal(err)
	}
	if schema.Charset != "ascii" || schema.Collation != "ascii_bin" {
		t.Fatalf("converted schema charset=%q collation=%q", schema.Charset, schema.Collation)
	}
	if c := schema.ColumnByName("s"); c.Charset != "ascii" || c.Collation != "ascii_bin" {
		t.Fatalf("converted column charset=%q collation=%q", c.Charset, c.Collation)
	}
	if got := mustQueryOne(t, db, `SELECT s FROM alt_cs WHERE id = 1`); got != "Hello" {
		t.Fatalf("converted data=%v", got)
	}
	testExec(t, db, `ALTER TABLE alt_cs DEFAULT CHARACTER SET latin1 COLLATE latin1_general_ci`)
	schema, err = db.TableSchema("alt_cs")
	if err != nil {
		t.Fatal(err)
	}
	if schema.Charset != "latin1" || schema.Collation != "latin1_general_ci" {
		t.Fatalf("default charset alter: %q %q", schema.Charset, schema.Collation)
	}
}
