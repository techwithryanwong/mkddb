package mkddb

import (
	"strings"
	"testing"
)

func TestStoredProgramSignalResignalAndDiagnostics(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE diag_log (id INT PRIMARY KEY AUTO_INCREMENT, st CHAR(5), errno INT, msg VARCHAR(64))`)
	testExec(t, db, `CREATE PROCEDURE pdiag () BEGIN
		DECLARE CONTINUE HANDLER FOR SQLSTATE '45000' BEGIN
			GET STACKED DIAGNOSTICS CONDITION 1 @st = RETURNED_SQLSTATE, @er = MYSQL_ERRNO, @mt = MESSAGE_TEXT;
			INSERT INTO diag_log (st, errno, msg) VALUES (@st, @er, @mt);
		END;
		SIGNAL SQLSTATE '45000' SET MYSQL_ERRNO = 4999, MESSAGE_TEXT = 'custom boom';
	END`)
	if _, err := db.Exec(`CALL pdiag()`); err != nil {
		t.Fatalf("pdiag call: %v", err)
	}
	rs := testQuery(t, db, `SELECT st, errno, msg FROM diag_log`)
	if len(rs.Rows) != 1 {
		t.Fatalf("diag_log rows=%v", rs.Rows)
	}
	if got := strings.TrimSpace(normStr(rs.Rows[0][0])); got != "45000" {
		t.Fatalf("stored sqlstate=%q", got)
	}
	if n, _ := intSQL(rs.Rows[0][1]); n != 4999 {
		t.Fatalf("stored errno=%v", rs.Rows[0][1])
	}
	if got := strings.TrimSpace(normStr(rs.Rows[0][2])); got != "custom boom" {
		t.Fatalf("stored msg=%q", got)
	}

	// RESIGNAL re-raises and can modify the condition.
	testExec(t, db, `CREATE PROCEDURE presig () BEGIN
		DECLARE CONTINUE HANDLER FOR SQLSTATE '45000' BEGIN
			RESIGNAL SET MESSAGE_TEXT = 'resignaled msg';
		END;
		SIGNAL SQLSTATE '45000' SET MYSQL_ERRNO = 4998, MESSAGE_TEXT = 'original';
	END`)
	_, err := db.Exec(`CALL presig()`)
	if err == nil {
		t.Fatalf("expected RESIGNAL error")
	}
	if diagCodeOf(err) != 4998 {
		t.Fatalf("resignal errno=%d want 4998 (%v)", diagCodeOf(err), err)
	}
	if !strings.Contains(err.Error(), "resignaled msg") {
		t.Fatalf("resignal message=%q", err.Error())
	}

	// DECLARE CONDITION + SIGNAL with condition name + handler for name.
	testExec(t, db, `SET @caught = 0`)
	testExec(t, db, `CREATE PROCEDURE pcond () BEGIN
		DECLARE mycond CONDITION FOR SQLSTATE '45001';
		DECLARE CONTINUE HANDLER FOR mycond SET @caught = 1;
		SIGNAL mycond;
	END`)
	if _, err := db.Exec(`CALL pcond()`); err != nil {
		t.Fatalf("pcond call: %v", err)
	}
	if got := mustQueryOne(t, db, `SELECT @caught`); got != int64(1) {
		t.Fatalf("@caught=%v", got)
	}

	// SIGNAL with default message and default errno.
	testExec(t, db, `CREATE PROCEDURE pdef () BEGIN
		SIGNAL SQLSTATE '45000';
	END`)
	if _, err := db.Exec(`CALL pdef()`); err == nil || diagCodeOf(err) != 1644 {
		t.Fatalf("default signal err=%v code=%d", err, diagCodeOf(err))
	}
}

func TestGetDiagnosticsRowCountAndWarnings(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE diag_t (id INT PRIMARY KEY, n INT, s VARCHAR(8))`)
	testExec(t, db, `INSERT INTO diag_t VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c')`)
	testExec(t, db, `CREATE PROCEDURE pdml () BEGIN
		DECLARE rc INT DEFAULT -5;
		DECLARE num INT DEFAULT -5;
		UPDATE diag_t SET n = n + 10 WHERE id >= 2;
		GET DIAGNOSTICS rc = ROW_COUNT;
		GET CURRENT DIAGNOSTICS @out_num = NUMBER;
		SET @out_rc = rc;
		SET @out_num2 = num;
	END`)
	// Note: separate GET for number into a local variable.
	testExec(t, db, `CREATE PROCEDURE pdml2 () BEGIN
		DECLARE rc INT DEFAULT -5;
		DECLARE num INT DEFAULT -5;
		UPDATE diag_t SET n = n + 10 WHERE id >= 2;
		GET DIAGNOSTICS rc = ROW_COUNT, num = NUMBER;
		SET @out_rc = rc;
		SET @out_num2 = num;
	END`)
	if _, err := db.Exec(`CALL pdml()`); err != nil {
		t.Fatalf("pdml call: %v", err)
	}
	if got := mustQueryOne(t, db, `SELECT @out_rc`); got != int64(2) {
		t.Fatalf("ROW_COUNT=%v want 2", got)
	}
	if _, err := db.Exec(`CALL pdml2()`); err != nil {
		t.Fatalf("pdml2 call: %v", err)
	}
	if got := mustQueryOne(t, db, `SELECT @out_rc`); got != int64(2) {
		t.Fatalf("ROW_COUNT=%v want 2", got)
	}
	if got := mustQueryOne(t, db, `SELECT @out_num2`); got != int64(0) {
		t.Fatalf("NUMBER=%v want 0", got)
	}

	// Non-strict warnings populate CURRENT DIAGNOSTICS conditions.
	testExec(t, db, `SET SESSION sql_mode = ''`)
	testExec(t, db, `CREATE PROCEDURE pwarn () BEGIN
		DECLARE num INT DEFAULT -1;
		DECLARE wcode INT DEFAULT -1;
		DECLARE wmsg VARCHAR(128);
		UPDATE diag_t SET n = 'notanint' WHERE id = 1;
		GET DIAGNOSTICS num = NUMBER;
		GET DIAGNOSTICS CONDITION 1 wcode = MYSQL_ERRNO, wmsg = MESSAGE_TEXT;
		SET @w_num = num;
		SET @w_code = wcode;
		SET @w_msg = wmsg;
	END`)
	if _, err := db.Exec(`CALL pwarn()`); err != nil {
		t.Fatalf("pwarn call: %v", err)
	}
	if got := mustQueryOne(t, db, `SELECT @w_num`); got != int64(1) {
		t.Fatalf("warning NUMBER=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT @w_code`); got != int64(1366) {
		t.Fatalf("warning errno=%v", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT @w_msg`)); !strings.Contains(got, "Incorrect integer value") {
		t.Fatalf("warning msg=%q", got)
	}
}

func normStr(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return ""
}
