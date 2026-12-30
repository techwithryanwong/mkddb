package mkddb

import (
	"strings"
	"testing"
)

func lookupShowVariable(t *testing.T, db *DB, name string) (string, bool) {
	t.Helper()
	rs := testQuery(t, db, `SHOW VARIABLES LIKE '`+name+`'`)
	for _, row := range rs.Rows {
		if len(row) >= 2 && strings.EqualFold(asText(row[0]), name) {
			return asText(row[1]), true
		}
	}
	return "", false
}

func TestLocalInfileAndPerformanceSchemaVariables(t *testing.T) {
	db := testDB(t)
	if v, ok := lookupShowVariable(t, db, "performance_schema"); !ok || v != "ON" {
		t.Fatalf("SHOW performance_schema = %q ok=%v", v, ok)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT @@performance_schema`)); got != 1 {
		t.Fatalf("@@performance_schema=%d want 1", got)
	}
	if _, err := db.Exec(`SET GLOBAL performance_schema=OFF`); err == nil || diagCode(err) != 1238 {
		t.Fatalf("SET performance_schema err=%v code=%d want 1238", err, diagCode(err))
	}

	if v, ok := lookupShowVariable(t, db, "local_infile"); !ok || v != "OFF" {
		t.Fatalf("default SHOW local_infile=%q ok=%v want OFF", v, ok)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT @@local_infile`)); got != 0 {
		t.Fatalf("default @@local_infile=%d want 0", got)
	}
	db.SetLocalInfileAllowed(true)
	if v, ok := lookupShowVariable(t, db, "local_infile"); !ok || v != "ON" {
		t.Fatalf("enabled SHOW local_infile=%q ok=%v want ON", v, ok)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT @@local_infile`)); got != 1 {
		t.Fatalf("enabled @@local_infile=%d want 1", got)
	}

	testExec(t, db, `CREATE TABLE li_t (id INT PRIMARY KEY)`)
	db.SetLocalInfileAllowed(false)
	if _, err := db.Exec(`LOAD DATA LOCAL INFILE '/nonexistent/li.csv' INTO TABLE li_t`); err == nil || diagCode(err) != 1148 {
		t.Fatalf("disabled LOAD DATA LOCAL err=%v code=%d want 1148", err, diagCode(err))
	}
	db.SetLocalInfileAllowed(true)
	if _, err := db.Exec(`LOAD DATA LOCAL INFILE '/nonexistent/li.csv' INTO TABLE li_t`); err == nil || diagCode(err) == 1148 {
		t.Fatalf("enabled LOAD DATA LOCAL err=%v code=%d want non-1148", err, diagCode(err))
	}

	testExec(t, db, `SET GLOBAL local_infile=OFF`)
	if v, ok := lookupShowVariable(t, db, "local_infile"); !ok || v != "OFF" {
		t.Fatalf("SET GLOBAL OFF SHOW local_infile=%q", v)
	}
	testExec(t, db, `SET GLOBAL local_infile=ON`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT @@local_infile`)); got != 1 {
		t.Fatalf("SET GLOBAL ON @@local_infile=%d want 1", got)
	}

	// Boolean defaults and sql_select_limit textual value.
	if got := asI64(t, mustQueryOne(t, db, `SELECT @@foreign_key_checks`)); got != 1 {
		t.Fatalf("@@foreign_key_checks=%d want 1", got)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT @@unique_checks`)); got != 1 {
		t.Fatalf("@@unique_checks=%d want 1", got)
	}
	if got := asText(mustQueryOne(t, db, `SELECT @@sql_select_limit`)); got != "18446744073709551615" {
		t.Fatalf("@sql_select_limit=%q", got)
	}
	if got := asText(mustQueryOne(t, db, `SELECT VERSION()`)); got != ServerVersion {
		t.Fatalf("VERSION()=%q want %q", got, ServerVersion)
	}
	rs := testQuery(t, db, `SELECT VARIABLE_VALUE FROM performance_schema.global_variables WHERE VARIABLE_NAME='local_infile'`)
	if len(rs.Rows) != 1 || asText(rs.Rows[0][0]) != "ON" {
		t.Fatalf("performance_schema.global_variables local_infile=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT VARIABLE_VALUE FROM performance_schema.global_variables WHERE VARIABLE_NAME='performance_schema'`)
	if len(rs.Rows) != 1 || asText(rs.Rows[0][0]) != "ON" {
		t.Fatalf("performance_schema.global_variables performance_schema=%v", rs.Rows)
	}
}
