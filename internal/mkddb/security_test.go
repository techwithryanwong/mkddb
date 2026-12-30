package mkddb

import (
	"strings"
	"testing"
)

func TestSQLSecurityRoutinePrivileges(t *testing.T) {
	db := testDB(t)
	// Setup as root.
	testExec(t, db, `CREATE USER 'secu1'@'%' IDENTIFIED BY 'pw1'`)
	testExec(t, db, `CREATE USER 'secu2'@'%' IDENTIFIED BY 'pw2'`)
	testExec(t, db, `CREATE TABLE sec_t (id INT PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE sec_t2 (id INT PRIMARY KEY)`)
	testExec(t, db, `GRANT SELECT ON sec_t TO 'secu1'@'%'`)
	testExec(t, db, `GRANT CREATE ROUTINE ON *.* TO 'secu2'@'%'`)

	// Default definer is resolved from the current session user.
	testExec(t, db, `CREATE PROCEDURE sec_def() SELECT COUNT(*) FROM sec_t`)
	testExec(t, db, `CREATE PROCEDURE sec_inv() SQL SECURITY INVOKER SELECT COUNT(*) FROM sec_t`)
	testExec(t, db, `CREATE PROCEDURE sec_inv2() SQL SECURITY INVOKER SELECT COUNT(*) FROM sec_t2`)
	testExec(t, db, `CREATE PROCEDURE sec_write_def() SQL SECURITY DEFINER BEGIN INSERT INTO sec_t2 VALUES (100); END`)
	testExec(t, db, `CREATE PROCEDURE sec_write_inv() SQL SECURITY INVOKER BEGIN INSERT INTO sec_t2 VALUES (200); END`)
	testExec(t, db, `CREATE FUNCTION sec_fn(x INT) RETURNS INT RETURN x + 1`)

	// u1 lacks EXECUTE.
	db.SetSessionUser("secu1")
	_, err := db.Exec(`CALL sec_def()`)
	if err == nil || diagCode(err) != 1370 || !strings.Contains(err.Error(), "execute command denied to user 'secu1'@'localhost' for routine") {
		t.Fatalf("CALL without EXECUTE err=%v code=%d", err, diagCode(err))
	}
	if _, err := db.Query(`SELECT sec_fn(1)`); err == nil || diagCode(err) != 1370 {
		t.Fatalf("function call without EXECUTE err=%v code=%d", err, diagCode(err))
	}

	// Grant routine-specific EXECUTE privileges.
	db.SetSessionUser("root")
	testExec(t, db, `GRANT EXECUTE ON PROCEDURE sec_def TO 'secu1'@'%'`)
	testExec(t, db, `GRANT EXECUTE ON PROCEDURE sec_inv TO 'secu1'@'%'`)
	testExec(t, db, `GRANT EXECUTE ON PROCEDURE sec_inv2 TO 'secu1'@'%'`)
	testExec(t, db, `GRANT EXECUTE ON PROCEDURE sec_write_def TO 'secu1'@'%'`)
	testExec(t, db, `GRANT EXECUTE ON PROCEDURE sec_write_inv TO 'secu1'@'%'`)
	testExec(t, db, `GRANT EXECUTE ON FUNCTION sec_fn TO 'secu1'@'%'`)

	// DEFINER procedure body uses definer (root) privileges; INVOKER uses caller.
	db.SetSessionUser("secu1")
	if _, err := db.Exec(`CALL sec_write_def()`); err != nil {
		t.Fatalf("DEFINER body write as u1: %v", err)
	}
	if _, err := db.Exec(`CALL sec_write_inv()`); err == nil || diagCode(err) != 1142 {
		t.Fatalf("INVOKER body write as u1 err=%v code=%d want 1142", err, diagCode(err))
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM sec_t2`)); got != 1 {
		t.Fatalf("sec_t2 count=%d want 1 (only definer insert)", got)
	}
	if _, err := db.Exec(`CALL sec_inv()`); err != nil {
		t.Fatalf("INVOKER SELECT granted table as u1: %v", err)
	}
	if _, err := db.Exec(`CALL sec_inv2()`); err == nil || diagCode(err) != 1142 || !strings.Contains(err.Error(), "SELECT command denied") {
		t.Fatalf("INVOKER SELECT denied table as u1 err=%v code=%d", err, diagCode(err))
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT sec_fn(40)`)); got != 41 {
		t.Fatalf("stored function result=%d want 41", got)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM sec_t`)); got != 0 {
		t.Fatalf("u1 direct select sec_t count=%d", got)
	}

	// u2 can CREATE ROUTINE but cannot set a different definer (1227).
	db.SetSessionUser("secu2")
	if _, err := db.Exec(`CREATE DEFINER='secu1'@'localhost' PROCEDURE bad_def() SELECT 1`); err == nil || diagCode(err) != 1227 {
		t.Fatalf("different definer err=%v code=%d want 1227", err, diagCode(err))
	}

	// Nonexistent definer fails at execution with 1449.
	db.SetSessionUser("root")
	testExec(t, db, `CREATE DEFINER='ghost'@'%' PROCEDURE gproc() SELECT 1`)
	testExec(t, db, `GRANT EXECUTE ON PROCEDURE gproc TO 'secu1'@'%'`)
	db.SetSessionUser("secu1")
	if _, err := db.Exec(`CALL gproc()`); err == nil || diagCode(err) != 1449 {
		t.Fatalf("missing definer execution err=%v code=%d want 1449", err, diagCode(err))
	}

	// Routine grant persistence reloads from authz.json.
	db.SetSessionUser("root")
	dir := db.Dir()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	db2.SetSessionUser("secu1")
	if _, err := db2.Exec(`CALL sec_def()`); err != nil {
		t.Fatalf("persisted EXECUTE grant lost: %v", err)
	}
}

func TestSQLSecurityViews(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE USER 'vuser'@'%' IDENTIFIED BY 'pw'`)
	testExec(t, db, `CREATE TABLE sec_vt (id INT PRIMARY KEY)`)
	testExec(t, db, `INSERT INTO sec_vt VALUES (1),(2)`)
	testExec(t, db, `CREATE SQL SECURITY DEFINER VIEW sec_v_def AS SELECT id FROM sec_vt`)
	testExec(t, db, `CREATE SQL SECURITY INVOKER VIEW sec_v_inv AS SELECT id FROM sec_vt`)
	testExec(t, db, `GRANT SELECT ON sec_v_def TO 'vuser'@'%'`)
	testExec(t, db, `GRANT SELECT ON sec_v_inv TO 'vuser'@'%'`)

	db.SetSessionUser("vuser")
	// DEFINER view body reads sec_vt under root definer privileges.
	rs, err := db.Query(`SELECT id FROM sec_v_def ORDER BY id`)
	if err != nil {
		t.Fatalf("DEFINER view as vuser: %v", err)
	}
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 2 {
		t.Fatalf("DEFINER view rows=%v", rs.Rows)
	}
	// INVOKER view denies underlying table without SELECT grant.
	if _, err := db.Query(`SELECT id FROM sec_v_inv`); err == nil || diagCode(err) != 1142 || !strings.Contains(err.Error(), "SELECT command denied") {
		t.Fatalf("INVOKER view as vuser err=%v code=%d want 1142", err, diagCode(err))
	}
	// Granting underlying SELECT allows INVOKER view.
	db.SetSessionUser("root")
	testExec(t, db, `GRANT SELECT ON sec_vt TO 'vuser'@'%'`)
	db.SetSessionUser("vuser")
	if rs, err := db.Query(`SELECT id FROM sec_v_inv ORDER BY id`); err != nil || len(rs.Rows) != 2 {
		t.Fatalf("INVOKER view after grant err=%v rows=%v", err, rs)
	}
	// Without SELECT on the view itself, access is denied.
	db.SetSessionUser("root")
	testExec(t, db, `REVOKE SELECT ON sec_v_def FROM 'vuser'@'%'`)
	db.SetSessionUser("vuser")
	if _, err := db.Query(`SELECT id FROM sec_v_def`); err == nil || diagCode(err) != 1142 {
		t.Fatalf("view without SELECT grant err=%v code=%d", err, diagCode(err))
	}
}
