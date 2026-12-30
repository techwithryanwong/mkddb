package mkddb

import (
	"strings"
	"testing"
)

func TestTimezoneVariablesAndConvertTZ(t *testing.T) {
	db := testDB(t)

	if got := asText(mustQueryOne(t, db, `SELECT @@time_zone`)); got != "SYSTEM" {
		t.Fatalf("default @@time_zone=%q want SYSTEM", got)
	}
	if got := asText(mustQueryOne(t, db, `SELECT @@system_time_zone`)); got != "UTC" {
		t.Fatalf("@@system_time_zone=%q want UTC", got)
	}
	if v, ok := lookupShowVariable(t, db, "time_zone"); !ok || v != "SYSTEM" {
		t.Fatalf("SHOW time_zone=%q ok=%v", v, ok)
	}
	if _, err := db.Exec(`SET SESSION system_time_zone='UTC'`); err == nil || diagCode(err) != 1238 {
		t.Fatalf("SET system_time_zone err=%v code=%d want 1238", err, diagCode(err))
	}
	if _, err := db.Exec(`SET SESSION time_zone='Nowhere/Nope'`); err == nil || diagCode(err) != 1298 || !strings.Contains(err.Error(), "Unknown or incorrect time zone") {
		t.Fatalf("invalid time_zone err=%v code=%d want 1298", err, diagCode(err))
	}

	// CONVERT_TZ offsets, named zones and DST.
	convCases := []struct {
		sql  string
		want string
	}{
		{`SELECT CONVERT_TZ('2024-06-01 12:00:00','UTC','+02:00')`, "2024-06-01 14:00:00"},
		{`SELECT CONVERT_TZ('2024-06-01 12:00:00','+02:00','UTC')`, "2024-06-01 10:00:00"},
		{`SELECT CONVERT_TZ('2024-01-15 12:00:00','UTC','Europe/Paris')`, "2024-01-15 13:00:00"},
		{`SELECT CONVERT_TZ('2024-07-15 12:00:00','UTC','Europe/Paris')`, "2024-07-15 14:00:00"},
		{`SELECT CONVERT_TZ('2024-07-15 14:00:00','Europe/Paris','UTC')`, "2024-07-15 12:00:00"},
		{`SELECT CONVERT_TZ('2024-07-15 12:00:00','America/New_York','Europe/Paris')`, "2024-07-15 18:00:00"},
	}
	for _, c := range convCases {
		rs, err := db.Query(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if got := asText(rs.Rows[0][0]); got != c.want {
			t.Fatalf("%s = %q want %q", c.sql, got, c.want)
		}
	}
	for _, q := range []string{
		`SELECT CONVERT_TZ('2024-01-01 00:00:00','UTC','Unknown/Zone')`,
		`SELECT CONVERT_TZ(NULL,'UTC','+02:00')`,
		`SELECT CONVERT_TZ('2024-01-01 00:00:00',NULL,'+02:00')`,
	} {
		rs, err := db.Query(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if rs.Rows[0][0] != nil {
			t.Fatalf("%s = %#v want NULL", q, rs.Rows[0][0])
		}
	}

	// Session time zone affects date/time functions and UNIX_TIMESTAMP/FROM_UNIXTIME.
	testExec(t, db, `SET SESSION time_zone='+02:00'`)
	if got := asText(mustQueryOne(t, db, `SELECT @@time_zone`)); got != "+02:00" {
		t.Fatalf("session @@time_zone=%q want +02:00", got)
	}
	if v, ok := lookupShowVariable(t, db, "time_zone"); !ok || v != "+02:00" {
		t.Fatalf("SHOW time_zone session=%q ok=%v want +02:00", v, ok)
	}
	if got := asText(mustQueryOne(t, db, `SELECT FROM_UNIXTIME(0)`)); got != "1970-01-01 02:00:00" {
		t.Fatalf("FROM_UNIXTIME(0) at +02:00 = %q", got)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT UNIX_TIMESTAMP('1970-01-01 02:00:00')`)); got != 0 {
		t.Fatalf("UNIX_TIMESTAMP local wall=%d want 0", got)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT TIMESTAMPDIFF(HOUR, UTC_TIMESTAMP(), NOW())`)); got != 2 {
		t.Fatalf("NOW vs UTC_TIMESTAMP hour diff=%d want 2", got)
	}
	testExec(t, db, `SET SESSION time_zone='Europe/Paris'`)
	if got := asText(mustQueryOne(t, db, `SELECT FROM_UNIXTIME(0)`)); got != "1970-01-01 01:00:00" {
		t.Fatalf("FROM_UNIXTIME(0) Europe/Paris = %q", got)
	}

	// Session override beats global; unset session inherits global.
	testExec(t, db, `SET GLOBAL time_zone='+01:00'`)
	testExec(t, db, `SET SESSION time_zone='+03:00'`)
	if got := asText(mustQueryOne(t, db, `SELECT @@time_zone`)); got != "+03:00" {
		t.Fatalf("session override @@time_zone=%q", got)
	}
	testExec(t, db, `SET SESSION time_zone=DEFAULT`)
}

func TestMySQLTimeZoneCatalogTables(t *testing.T) {
	db := testDB(t)
	if n := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM mysql.time_zone_name`)); n < 100 {
		t.Fatalf("mysql.time_zone_name rows=%d want many", n)
	}
	rs := testQuery(t, db, `SELECT Time_zone_id FROM mysql.time_zone_name WHERE Name='UTC'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 1 {
		t.Fatalf("UTC time zone row=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM mysql.time_zone_transition_type t JOIN mysql.time_zone_name n ON n.Time_zone_id=t.Time_zone_id WHERE n.Name='Europe/Paris' AND t.Offset IN (3600,7200)`)
	if asI64(t, rs.Rows[0][0]) < 2 {
		t.Fatalf("Paris transition types=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM mysql.time_zone_transition t JOIN mysql.time_zone_name n ON n.Time_zone_id=t.Time_zone_id WHERE n.Name='Europe/Paris'`)
	if asI64(t, rs.Rows[0][0]) < 4 {
		t.Fatalf("Paris transitions=%v", rs.Rows)
	}
	if n := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM mysql.time_zone_leap_second`)); n != 0 {
		t.Fatalf("leap second rows=%d want 0", n)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM mysql.time_zone`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) < 100 {
		t.Fatalf("mysql.time_zone rows=%v", rs.Rows)
	}
}
