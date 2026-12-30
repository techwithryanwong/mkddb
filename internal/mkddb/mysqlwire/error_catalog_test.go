package mysqlwire

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestWireErrorCanonicalCatalogMappings(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		sql       string
		currentDB string
		wantCode  uint16
		wantState string
		wantMsg   string
	}{
		{
			name:      "unknown qualified column keeps qualifier",
			err:       errors.New(`unknown column "e_parent.nope" in where clause`),
			sql:       `SELECT * FROM e_parent WHERE e_parent.nope = 1`,
			currentDB: "compat",
			wantCode:  1054, wantState: "42S22",
			wantMsg: "Unknown column 'e_parent.nope' in 'where clause'",
		},
		{
			name:      "invalid default value",
			err:       errors.New(`invalid default value for 'a'`),
			sql:       `CREATE TABLE e_def (a DECIMAL(3,1) DEFAULT '123.45')`,
			currentDB: "compat",
			wantCode:  1067, wantState: "42000",
			wantMsg: "Invalid default value for 'a'",
		},
		{
			name:      "target table in from clause",
			err:       errors.New(`You can't specify target table 'e_parent' for update in FROM clause`),
			sql:       `UPDATE e_parent SET id=id WHERE id = (SELECT id FROM e_parent LIMIT 1)`,
			currentDB: "compat",
			wantCode:  1093, wantState: "HY000",
			wantMsg: "You can't specify target table 'e_parent' for update in FROM clause",
		},
		{
			name:      "invalid JSON function argument",
			err:       errors.New(`Invalid JSON text in argument 1 to function json_extract: "Invalid value." at position 1.`),
			sql:       `SELECT JSON_EXTRACT('not json', '$')`,
			currentDB: "compat",
			wantCode:  3141, wantState: "22032",
			wantMsg: `Invalid JSON text in argument 1 to function json_extract: "Invalid value." at position 1.`,
		},
		{
			name:      "invalid JSON path",
			err:       errors.New(`Invalid JSON path expression. The error is around character position 2.`),
			sql:       `SELECT JSON_EXTRACT('{}', '$..bad')`,
			currentDB: "compat",
			wantCode:  3143, wantState: "42000",
			wantMsg: "Invalid JSON path expression. The error is around character position 2.",
		},
		{
			name:      "truncated incorrect integer",
			err:       errors.New(`Truncated incorrect INTEGER value: 'abc'`),
			sql:       `SELECT CAST('abc' AS UNSIGNED)`,
			currentDB: "compat",
			wantCode:  1292, wantState: "22007",
			wantMsg: "Truncated incorrect INTEGER value: 'abc'",
		},
		{
			name:      "number of partitions",
			err:       errors.New(`Number of partitions = 0 is not an allowed value`),
			sql:       `CREATE TABLE p (id INT) PARTITION BY HASH(id) PARTITIONS 0`,
			currentDB: "compat",
			wantCode:  1504, wantState: "HY000",
			wantMsg: "Number of partitions = 0 is not an allowed value",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			code, state, msg := wireErrorDetails(c.err, c.currentDB, c.sql)
			if code != c.wantCode || state != c.wantState || msg != c.wantMsg {
				t.Fatalf("got code=%d state=%s msg=%q\nwant code=%d state=%s msg=%q",
					code, state, msg, c.wantCode, c.wantState, c.wantMsg)
			}
		})
	}
}

func expectMySQLDiag(t *testing.T, err error, wantCode uint16, wantState, wantMsg string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected MySQL error %d, got nil", wantCode)
	}
	var me *mysql.MySQLError
	if !errors.As(err, &me) {
		t.Fatalf("expected *mysql.MySQLError, got %T: %v", err, err)
	}
	if me.Number != wantCode {
		t.Fatalf("code=%d want %d (msg=%q)", me.Number, wantCode, me.Message)
	}
	if gotState := string(me.SQLState[:]); gotState != wantState {
		t.Fatalf("state=%q want %q (msg=%q)", gotState, wantState, me.Message)
	}
	if me.Message != wantMsg {
		t.Fatalf("message=%q\n        want %q", me.Message, wantMsg)
	}
}

func TestWireJSONErrorsAndIfExistsWarnings(t *testing.T) {
	sqlDB, _, _ := startWireTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE jtab (id INT PRIMARY KEY, j JSON)`); err != nil {
		t.Fatalf("create jtab: %v", err)
	}
	_, err := sqlDB.ExecContext(ctx, `INSERT INTO jtab VALUES (1, 'not json')`)
	expectMySQLDiag(t, err, 3140, "22032",
		`Invalid JSON text: "Invalid value." at position 1 in value for column 'jtab.j'.`)

	_, err = sqlDB.QueryContext(ctx, `SELECT JSON_EXTRACT('not json', '$')`)
	expectMySQLDiag(t, err, 3141, "22032",
		`Invalid JSON text in argument 1 to function json_extract: "Invalid value." at position 1.`)
	_, err = sqlDB.QueryContext(ctx, `SELECT JSON_EXTRACT('{"a":1}', '$..bad')`)
	expectMySQLDiag(t, err, 3143, "42000",
		`Invalid JSON path expression. The error is around character position 2.`)
	_, err = sqlDB.QueryContext(ctx, `SELECT CAST('not json' AS JSON)`)
	expectMySQLDiag(t, err, 3141, "22032",
		`Invalid JSON text in argument 1 to function cast_as_json: "Invalid value." at position 1.`)

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE qtab (id INT PRIMARY KEY, v INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO qtab VALUES (1, 10)`); err != nil {
		t.Fatal(err)
	}
	rowsQ, qerr := sqlDB.QueryContext(ctx, `SELECT * FROM qtab WHERE qtab.nope = 1`)
	if qerr == nil {
		for rowsQ.Next() {
		}
		qerr = rowsQ.Err()
		_ = rowsQ.Close()
	}
	expectMySQLDiag(t, qerr, 1054, "42S22", `Unknown column 'qtab.nope' in 'where clause'`)

	// DROP TABLE IF EXISTS missing -> Note 1051 in SHOW WARNINGS.
	dbName := ""
	if rs, err := sqlDB.QueryContext(ctx, `SELECT DATABASE()`); err == nil {
		var d sql.NullString
		if rs.Next() {
			_ = rs.Scan(&d)
		}
		_ = rs.Close()
		dbName = d.String
	}
	if dbName == "" {
		dbName = "mkddb"
	}
	if _, err := sqlDB.ExecContext(ctx, `DROP TABLE IF EXISTS missing_tbl`); err != nil {
		t.Fatalf("drop if exists: %v", err)
	}
	rows, err := sqlDB.QueryContext(ctx, `SHOW WARNINGS`)
	if err != nil {
		t.Fatalf("show warnings: %v", err)
	}
	var level string
	var code int
	var message string
	if !rows.Next() {
		t.Fatal("expected one warning row for DROP TABLE IF EXISTS")
	}
	if err := rows.Scan(&level, &code, &message); err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()
	if level != "Note" || code != 1051 || !strings.HasPrefix(message, "Unknown table '") || !strings.Contains(message, ".missing_tbl'") {
		t.Fatalf("DROP IF EXISTS warning level=%q code=%d message=%q", level, code, message)
	}

	// CREATE TABLE IF NOT EXISTS existing -> Note 1050.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS wtab (a INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS wtab (a INT)`); err != nil {
		t.Fatal(err)
	}
	rows, err = sqlDB.QueryContext(ctx, `SHOW WARNINGS`)
	if err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		t.Fatal("expected one warning row for CREATE TABLE IF NOT EXISTS")
	}
	if err := rows.Scan(&level, &code, &message); err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()
	if level != "Note" || code != 1050 || message != "Table 'wtab' already exists" {
		t.Fatalf("CREATE IF NOT EXISTS warning level=%q code=%d message=%q", level, code, message)
	}
}
