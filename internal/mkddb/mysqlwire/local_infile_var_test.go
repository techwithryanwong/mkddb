package mysqlwire

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"world.local/playground/internal/mkddb"
)

func TestWireLocalInfileAndPerformanceSchemaVariables(t *testing.T) {
	addr, _, _ := startConfiguredWireServer(t, func(s *Server) {
		s.ConfigureLocalInfile(false)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	sqlDB, err := sql.Open("mysql", fmt.Sprintf("root@tcp(%s)/mkddb?timeout=5s", addr))
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	showVar := func(name string) string {
		t.Helper()
		var vn, val string
		if err := conn.QueryRowContext(ctx, "SHOW VARIABLES LIKE '"+name+"'").Scan(&vn, &val); err != nil {
			t.Fatalf("SHOW VARIABLES %s: %v", name, err)
		}
		return val
	}
	if v := showVar("local_infile"); v != "OFF" {
		t.Fatalf("local_infile=%q want OFF (disabled config)", v)
	}
	var on int64
	if err := conn.QueryRowContext(ctx, `SELECT @@local_infile`).Scan(&on); err != nil || on != 0 {
		t.Fatalf("@@local_infile=%d err=%v want 0", on, err)
	}
	if v := showVar("performance_schema"); v != "ON" {
		t.Fatalf("performance_schema=%q want ON", v)
	}
	if v := showVar("foreign_key_checks"); v != "ON" {
		t.Fatalf("foreign_key_checks=%q want ON", v)
	}
	if v := showVar("unique_checks"); v != "ON" {
		t.Fatalf("unique_checks=%q want ON", v)
	}
	var ver string
	if err := conn.QueryRowContext(ctx, `SELECT VERSION()`).Scan(&ver); err != nil || ver != mkddb.ServerVersion {
		t.Fatalf("VERSION()=%q err=%v want %q", ver, err, mkddb.ServerVersion)
	}
	if _, err := conn.ExecContext(ctx, `SET GLOBAL local_infile=ON`); err != nil {
		t.Fatalf("SET GLOBAL local_infile=ON: %v", err)
	}
	if v := showVar("local_infile"); v != "ON" {
		t.Fatalf("local_infile after SET GLOBAL=%q want ON", v)
	}
	if err := conn.QueryRowContext(ctx, `SELECT @@local_infile`).Scan(&on); err != nil || on != 1 {
		t.Fatalf("@@local_infile=%d err=%v want 1", on, err)
	}
	_, err = conn.ExecContext(ctx, `SET GLOBAL performance_schema=OFF`)
	var me *mysql.MySQLError
	if err == nil || !asMySQLError(err, &me) || me.Number != 1238 {
		t.Fatalf("SET performance_schema err=%v want 1238", err)
	}
}

func asMySQLError(err error, target **mysql.MySQLError) bool {
	if me, ok := err.(*mysql.MySQLError); ok {
		*target = me
		return true
	}
	return false
}
