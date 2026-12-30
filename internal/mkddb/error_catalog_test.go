package mkddb

import (
	"errors"
	"fmt"
	"testing"
)

func expectDiagError(t *testing.T, err error, wantCode int, wantState, wantMsg string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error %d %q, got nil", wantCode, wantMsg)
	}
	var me *mysqlDiagnosticError
	if !errors.As(err, &me) {
		t.Fatalf("expected *mysqlDiagnosticError, got %T: %v", err, err)
	}
	if me.code != wantCode {
		t.Fatalf("code=%d want %d (msg=%q)", me.code, wantCode, me.message)
	}
	if me.MySQLState() != wantState {
		t.Fatalf("state=%q want %q (msg=%q)", me.MySQLState(), wantState, me.message)
	}
	if me.message != wantMsg {
		t.Fatalf("message=%q\n        want %q", me.message, wantMsg)
	}
}

func TestJSONErrorCatalogParity(t *testing.T) {
	db, _ := openTestDB(t)
	type tc struct {
		sql   string
		code  int
		state string
		msg   string
	}
	cases := []tc{
		{`SELECT JSON_EXTRACT('not json', '$')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_extract: "Invalid value." at position 1.`},
		{`SELECT JSON_EXTRACT('', '$')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_extract: "The document is empty." at position 0.`},
		{`SELECT JSON_EXTRACT('[1,]', '$')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_extract: "Invalid value." at position 3.`},
		{`SELECT JSON_EXTRACT('{"a":}', '$')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_extract: "Invalid value." at position 5.`},
		{`SELECT JSON_EXTRACT('{bad', '$')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_extract: "Missing a name for object member." at position 1.`},
		{`SELECT JSON_EXTRACT('{"a" 1}', '$')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_extract: "Missing a colon after a name of object member." at position 5.`},
		{`SELECT JSON_EXTRACT('{"a":1} extra', '$')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_extract: "The document root must not be followed by other values." at position 8.`},
		{`SELECT JSON_EXTRACT('{"a":1', '$')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_extract: "Missing a comma or '}' after an object member." at position 6.`},
		{`SELECT JSON_EXTRACT('{"a":1 "b":2}', '$')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_extract: "Missing a comma or '}' after an object member." at position 7.`},
		{`SELECT JSON_EXTRACT('[1 2]', '$')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_extract: "Missing a comma or ']' after an array element." at position 3.`},
		{`SELECT JSON_EXTRACT('"abc', '$')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_extract: "Missing a closing quotation mark in string." at position 4.`},
		{`SELECT JSON_EXTRACT('{"a":', '$')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_extract: "Invalid value." at position 5.`},
		{`SELECT JSON_EXTRACT('{"a":1,', '$')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_extract: "Missing a name for object member." at position 7.`},
		{`SELECT JSON_EXTRACT('[1', '$')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_extract: "Missing a comma or ']' after an array element." at position 2.`},
		{`SELECT JSON_EXTRACT('{"a"', '$')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_extract: "Missing a colon after a name of object member." at position 4.`},
		{`SELECT JSON_EXTRACT('{"a":1}', 'bad')`, 3143, "42000",
			`Invalid JSON path expression. The error is around character position 1.`},
		{`SELECT JSON_EXTRACT('{"a":1}', '$..bad')`, 3143, "42000",
			`Invalid JSON path expression. The error is around character position 2.`},
		{`SELECT JSON_EXTRACT('{"a":1}', '$[')`, 3143, "42000",
			`Invalid JSON path expression. The error is around character position 2.`},
		{`SELECT JSON_EXTRACT('{"a":1}', '$[bad]')`, 3143, "42000",
			`Invalid JSON path expression. The error is around character position 2.`},
		{`SELECT JSON_EXTRACT('{"a":1}', '$.[0]')`, 3143, "42000",
			`Invalid JSON path expression. The error is around character position 2.`},
		{`SELECT JSON_EXTRACT('{"a":1}', '$a')`, 3143, "42000",
			`Invalid JSON path expression. The error is around character position 1.`},
		{`SELECT JSON_LENGTH('not json')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_length: "Invalid value." at position 1.`},
		{`SELECT JSON_KEYS('not json')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_keys: "Invalid value." at position 1.`},
		{`SELECT JSON_TYPE('not json')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_type: "Invalid value." at position 1.`},
		{`SELECT JSON_DEPTH('not json')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_depth: "Invalid value." at position 1.`},
		{`SELECT JSON_CONTAINS('not json', '1')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_contains: "Invalid value." at position 1.`},
		{`SELECT JSON_CONTAINS('[1]', 'not json')`, 3141, "22032",
			`Invalid JSON text in argument 2 to function json_contains: "Invalid value." at position 1.`},
		{`SELECT JSON_CONTAINS_PATH('not json', 'one', '$.a')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_contains_path: "Invalid value." at position 1.`},
		{`SELECT JSON_CONTAINS_PATH('{}', 'one', 'bad')`, 3143, "42000",
			`Invalid JSON path expression. The error is around character position 1.`},
		{`SELECT JSON_SET('not json', '$.a', 1)`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_set: "Invalid value." at position 1.`},
		{`SELECT JSON_SET('{}', 'bad', 1)`, 3143, "42000",
			`Invalid JSON path expression. The error is around character position 1.`},
		{`SELECT JSON_MERGE_PATCH('not json', '{}')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_merge_patch: "Invalid value." at position 1.`},
		{`SELECT JSON_OVERLAPS('not json', '{}')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_overlaps: "Invalid value." at position 1.`},
		{`SELECT JSON_STORAGE_SIZE('not json')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_storage_size: "Invalid value." at position 1.`},
		{`SELECT JSON_STORAGE_FREE('not json')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_storage_free: "Invalid value." at position 1.`},
		{`SELECT JSON_SCHEMA_VALID('not json', '{}')`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_schema_valid: "Invalid value." at position 1.`},
		{`SELECT JSON_SCHEMA_VALID('{}', 'not json')`, 3141, "22032",
			`Invalid JSON text in argument 2 to function json_schema_valid: "Invalid value." at position 1.`},
		{`SELECT CAST('not json' AS JSON)`, 3141, "22032",
			`Invalid JSON text in argument 1 to function cast_as_json: "Invalid value." at position 1.`},
		{`SELECT * FROM JSON_TABLE('not json', '$[*]' COLUMNS(x INT PATH '$')) jt`, 3141, "22032",
			`Invalid JSON text in argument 1 to function json_table: "Invalid value." at position 1.`},
		{`SELECT * FROM JSON_TABLE('{}', 'bad' COLUMNS(x INT PATH '$')) jt`, 3143, "42000",
			`Invalid JSON path expression. The error is around character position 1.`},
		{`SELECT * FROM JSON_TABLE('[{"a":1}]', '$[*]' COLUMNS(x INT PATH 'bad')) jt`, 3143, "42000",
			`Invalid JSON path expression. The error is around character position 1.`},
	}
	for _, c := range cases {
		rs, err := db.Query(c.sql)
		if err == nil {
			t.Fatalf("%s: expected error %d, got rows=%v", c.sql, c.code, rs)
		}
		var me *mysqlDiagnosticError
		if !errors.As(err, &me) {
			t.Fatalf("%s: expected *mysqlDiagnosticError, got %T %v", c.sql, err, err)
		}
		if me.code != c.code || me.MySQLState() != c.state || me.message != c.msg {
			t.Fatalf("%s:\n got  code=%d state=%s msg=%q\n want code=%d state=%s msg=%q",
				c.sql, me.code, me.MySQLState(), me.message, c.code, c.state, c.msg)
		}
	}
	// Valid documents and missing paths keep returning values/NULL.
	if v := mustQueryOne(t, db, `SELECT JSON_EXTRACT('{"a":1}', '$.a')`); normStr(v) != "1" {
		t.Fatalf("valid JSON_EXTRACT=%v", v)
	}
	if v := mustQueryOne(t, db, `SELECT JSON_EXTRACT('{"a":1}', '$.missing')`); v != nil {
		t.Fatalf("missing JSON path=%v want nil", v)
	}
	if v := mustQueryOne(t, db, `SELECT JSON_VALID('not json')`); v != false {
		t.Fatalf("JSON_VALID invalid=%v want false", v)
	}
}

func TestInvalidJSONColumnError(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, `CREATE TABLE jcol (id INT PRIMARY KEY, j JSON)`)
	_, err := db.Exec(`INSERT INTO jcol VALUES (1, '{bad')`)
	expectDiagError(t, err, 3140, "22032",
		`Invalid JSON text: "Missing a name for object member." at position 1 in value for column 'jcol.j'.`)
	_, err = db.Exec(`INSERT INTO jcol VALUES (2, 'not json')`)
	expectDiagError(t, err, 3140, "22032",
		`Invalid JSON text: "Invalid value." at position 1 in value for column 'jcol.j'.`)
	_, err = db.Exec(`INSERT INTO jcol VALUES (3, '')`)
	expectDiagError(t, err, 3140, "22032",
		`Invalid JSON text: "The document is empty." at position 0 in value for column 'jcol.j'.`)
}

func TestCastWarningAndDecimalTruncationNote(t *testing.T) {
	db, _ := openTestDB(t)
	if v := mustQueryOne(t, db, `SELECT CAST('abc' AS UNSIGNED)`); fmt.Sprint(v) != "0" {
		t.Fatalf("CAST('abc' AS UNSIGNED)=%v want 0", v)
	}
	ws := db.Warnings()
	if len(ws) != 1 || ws[0].Level != "Warning" || ws[0].Code != 1292 ||
		ws[0].Message != "Truncated incorrect INTEGER value: 'abc'" {
		t.Fatalf("CAST warning=%+v", ws)
	}
	if v := mustQueryOne(t, db, `SELECT CAST(' 42 ' AS SIGNED)`); fmt.Sprint(v) != "42" {
		t.Fatalf("CAST(' 42 ' AS SIGNED)=%v want 42", v)
	}
	if ws := db.Warnings(); len(ws) != 0 {
		t.Fatalf("valid CAST produced warnings: %+v", ws)
	}
	if v := mustQueryOne(t, db, `SELECT CAST('' AS SIGNED)`); fmt.Sprint(v) != "0" {
		t.Fatalf("CAST('' AS SIGNED)=%v want 0", v)
	}
	if ws := db.Warnings(); len(ws) != 1 || ws[0].Message != "Truncated incorrect INTEGER value: ''" {
		t.Fatalf("CAST('') warnings=%+v", ws)
	}

	mustExec(t, db, `CREATE TABLE wd (c DECIMAL(3,1))`)
	mustExec(t, db, `INSERT INTO wd VALUES (12.34)`)
	ws = db.Warnings()
	if len(ws) != 1 || ws[0].Level != "Note" || ws[0].Code != 1265 ||
		ws[0].Message != "Data truncated for column 'c' at row 1" {
		t.Fatalf("DECIMAL truncation warnings=%+v", ws)
	}
	mustExec(t, db, `INSERT INTO wd VALUES (12.30)`)
	if ws := db.Warnings(); len(ws) != 0 {
		t.Fatalf("DECIMAL exact value produced warnings: %+v", ws)
	}
}

func TestInvalidDefaultValueValidation(t *testing.T) {
	db, _ := openTestDB(t)
	invalid := []struct {
		sql string
		col string
	}{
		{`CREATE TABLE bad_def (a INT NOT NULL DEFAULT NULL)`, "a"},
		{`CREATE TABLE bad_def (a VARCHAR(3) DEFAULT 'abcdef')`, "a"},
		{`CREATE TABLE bad_def (a DECIMAL(3,1) DEFAULT '123.45')`, "a"},
		{`CREATE TABLE bad_def (a INT DEFAULT 'abc')`, "a"},
		{`CREATE TABLE bad_def (a DATE DEFAULT '2024-13-40')`, "a"},
		{`CREATE TABLE bad_def (a DATE DEFAULT '2024-02-30')`, "a"},
		{`CREATE TABLE bad_def (a ENUM('x','y') DEFAULT 'z')`, "a"},
	}
	for _, c := range invalid {
		_, err := db.Exec(c.sql)
		expectDiagError(t, err, 1067, "42000", fmt.Sprintf("Invalid default value for '%s'", c.col))
	}
	valid := []string{
		`CREATE TABLE good_def1 (a VARCHAR(3) DEFAULT 'abc')`,
		`CREATE TABLE good_def2 (a DECIMAL(3,1) DEFAULT 12.34)`,
		`CREATE TABLE good_def3 (a INT DEFAULT '12')`,
		`CREATE TABLE good_def4 (a DATETIME DEFAULT CURRENT_TIMESTAMP)`,
		`CREATE TABLE good_def5 (a ENUM('x','y') DEFAULT 'x', b SET('p','q') DEFAULT '')`,
		`CREATE TABLE good_def6 (a INT NOT NULL DEFAULT 0)`,
		`CREATE TABLE good_def7 (a INT DEFAULT NULL)`,
	}
	for _, sql := range valid {
		if _, err := db.Exec(sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	mustExec(t, db, `CREATE TABLE alt_def (a INT DEFAULT 1)`)
	_, err := db.Exec(`ALTER TABLE alt_def ALTER COLUMN a SET DEFAULT 'abc'`)
	expectDiagError(t, err, 1067, "42000", "Invalid default value for 'a'")
	mustExec(t, db, `ALTER TABLE alt_def ALTER COLUMN a SET DEFAULT 5`)
}

func TestIfExistsWarningsCatalog(t *testing.T) {
	db, _ := openTestDB(t)
	dbName := baseDirName(db.Dir())

	// DROP TABLE IF EXISTS on a missing table emits Note 1051.
	if _, err := db.Exec(`DROP TABLE IF EXISTS missing_tbl`); err != nil {
		t.Fatalf("drop if exists: %v", err)
	}
	ws := db.Warnings()
	if len(ws) != 1 || ws[0].Level != "Note" || ws[0].Code != 1051 ||
		ws[0].Message != fmt.Sprintf("Unknown table '%s.missing_tbl'", dbName) {
		t.Fatalf("DROP IF EXISTS warnings=%+v", ws)
	}

	// DROP TEMPORARY TABLE IF EXISTS also emits Note 1051.
	if _, err := db.Exec(`DROP TEMPORARY TABLE IF EXISTS missing_tmp`); err != nil {
		t.Fatalf("drop temp if exists: %v", err)
	}
	ws = db.Warnings()
	if len(ws) != 1 || ws[0].Level != "Note" || ws[0].Code != 1051 ||
		ws[0].Message != fmt.Sprintf("Unknown table '%s.missing_tmp'", dbName) {
		t.Fatalf("DROP TEMPORARY IF EXISTS warnings=%+v", ws)
	}

	// CREATE TABLE IF NOT EXISTS on an existing table emits Note 1050.
	mustExec(t, db, `CREATE TABLE ifw (a INT)`)
	mustExec(t, db, `CREATE TABLE IF NOT EXISTS ifw (a INT)`)
	ws = db.Warnings()
	if len(ws) != 1 || ws[0].Level != "Note" || ws[0].Code != 1050 || ws[0].Message != "Table 'ifw' already exists" {
		t.Fatalf("CREATE IF NOT EXISTS warnings=%+v", ws)
	}
	if got := mustQueryOne(t, db, `SELECT @@warning_count`); got != int64(1) {
		t.Fatalf("warning_count=%v want 1", got)
	}
	// Reading @@warning_count clears warnings like MySQL.
	ws = db.Warnings()
	if len(ws) != 0 {
		t.Fatalf("warnings not cleared after @@warning_count: %+v", ws)
	}
}
