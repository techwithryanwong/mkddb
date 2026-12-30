package mkddb

import (
	"strings"
	"testing"
	"time"
)

func TestRoutineCursorsHandlersDynamicSQLAndOutParams(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE rc (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO rc VALUES (1, 10), (2, 20), (3, 30)`)
	testExec(t, db, `CREATE TABLE outlog (id BIGINT PRIMARY KEY AUTO_INCREMENT, total INT, n INT)`)
	testExec(t, db, `CREATE PROCEDURE pcursor (IN lim INT) BEGIN
		DECLARE done INT DEFAULT 0;
		DECLARE cid BIGINT;
		DECLARE cv INT;
		DECLARE total INT DEFAULT 0;
		DECLARE n INT DEFAULT 0;
		DECLARE cur CURSOR FOR SELECT id, v FROM rc ORDER BY id;
		DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = 1;
		OPEN cur;
		loop_c: LOOP
			FETCH cur INTO cid, cv;
			IF done = 1 THEN
				LEAVE loop_c;
			END IF;
			SET total = total + cv;
			SET n = n + 1;
		END LOOP;
		CLOSE cur;
		INSERT INTO outlog (total, n) VALUES (total, n);
	END`)
	if _, err := db.Exec(`CALL pcursor(10)`); err != nil {
		t.Fatalf("call cursor proc: %v", err)
	}
	rs := testQuery(t, db, `SELECT total, n FROM outlog`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 60 || asI64(t, rs.Rows[0][1]) != 3 {
		t.Fatalf("cursor proc result=%v", rs.Rows)
	}

	// Handler for duplicate key continues and logs.
	testExec(t, db, `CREATE TABLE hlog (id BIGINT PRIMARY KEY AUTO_INCREMENT, msg CHAR(16))`)
	testExec(t, db, `CREATE PROCEDURE phandler () BEGIN
		DECLARE CONTINUE HANDLER FOR SQLEXCEPTION
		BEGIN
			INSERT INTO hlog (msg) VALUES ('caught');
		END;
		INSERT INTO rc VALUES (99, 1);
		INSERT INTO rc VALUES (1, 1);
		INSERT INTO rc VALUES (100, 2);
	END`)
	if _, err := db.Exec(`CALL phandler()`); err != nil {
		t.Fatalf("handler proc: %v", err)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM hlog`); got != int64(1) {
		t.Fatalf("handler log count=%v", got)
	}

	// OUT / INOUT parameters.
	testExec(t, db, `CREATE PROCEDURE pout (IN a INT, OUT b INT, INOUT c INT) BEGIN
		SET b = a * 2;
		SET c = c + a;
	END`)
	testExec(t, db, `SET @c = 5`)
	if _, err := db.Exec(`CALL pout(7, @b, @c)`); err != nil {
		t.Fatalf("call out proc: %v", err)
	}
	if got := mustQueryOne(t, db, `SELECT @b`); got != int64(14) {
		t.Fatalf("@b=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT @c`); got != int64(12) {
		t.Fatalf("@c=%v", got)
	}

	// Dynamic SQL inside a routine updates via user variables.
	testExec(t, db, `CREATE PROCEDURE pdyn (IN id BIGINT, IN nv INT) BEGIN
		SET @sql = 'UPDATE rc SET v = ? WHERE id = ?';
		PREPARE st FROM @sql;
		SET @a = nv;
		SET @b = id;
		EXECUTE st USING @a, @b;
		DEALLOCATE PREPARE st;
	END`)
	if _, err := db.Exec(`CALL pdyn(2, 222)`); err != nil {
		t.Fatalf("dynamic sql proc: %v", err)
	}
	if got := mustQueryOne(t, db, `SELECT v FROM rc WHERE id = 2`); got != int64(222) {
		t.Fatalf("dynamic update v=%v", got)
	}
}

func TestBeforeTriggerNewMutationAndSignal(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE bt (id BIGINT PRIMARY KEY, qty INT)`)
	testExec(t, db, `CREATE TRIGGER bt_before BEFORE INSERT ON bt FOR EACH ROW
		SET NEW.qty = NEW.qty * 10`)
	testExec(t, db, `INSERT INTO bt VALUES (1, 4)`)
	if got := mustQueryOne(t, db, `SELECT qty FROM bt WHERE id = 1`); got != int64(40) {
		t.Fatalf("before insert NEW mutation qty=%v", got)
	}
	testExec(t, db, `CREATE TRIGGER bt_upd BEFORE UPDATE ON bt FOR EACH ROW
		SET NEW.qty = OLD.qty + 1`)
	testExec(t, db, `UPDATE bt SET qty = 999 WHERE id = 1`)
	if got := mustQueryOne(t, db, `SELECT qty FROM bt WHERE id = 1`); got != int64(41) {
		t.Fatalf("before update NEW mutation qty=%v", got)
	}
	testExec(t, db, `CREATE TRIGGER bt_reject BEFORE INSERT ON bt FOR EACH ROW
		BEGIN
			IF NEW.qty < 0 THEN
				SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'negative qty';
			END IF;
		END`)
	if _, err := db.Exec(`INSERT INTO bt VALUES (2, -1)`); err == nil {
		t.Fatalf("expected BEFORE trigger SIGNAL failure")
	}
}

func TestEventSchedulerClausesAndAlter(t *testing.T) {
	db := testDB(t)
	past := time.Now().Add(-2 * time.Second).Format("2006-01-02 15:04:05")
	future := time.Now().Add(5 * time.Second).Format("2006-01-02 15:04:05")
	testExec(t, db, `CREATE TABLE ev (id BIGINT PRIMARY KEY, n INT)`)
	testExec(t, db, `INSERT INTO ev VALUES (1, 0)`)
	testExec(t, db, `CREATE EVENT ev_one ON SCHEDULE EVERY 1 SECOND STARTS '`+past+`' ENDS '`+future+`' ON COMPLETION NOT PRESERVE DO UPDATE ev SET n = n + 1 WHERE id = 1`)
	// Wait for at least one firing.
	deadline := time.Now().Add(4 * time.Second)
	for {
		if got := mustQueryOne(t, db, `SELECT n FROM ev WHERE id = 1`); asI64(t, got) >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("event did not fire")
		}
		time.Sleep(50 * time.Millisecond)
	}
	// Verify SHOW EVENTS fields and ALTER EVENT DISABLE.
	sh := testQuery(t, db, `SHOW EVENTS`)
	if len(sh.Rows) != 1 {
		t.Fatalf("show events rows=%v", sh.Rows)
	}
	if asStr(sh.Rows[0][4]) != "RECURRING" || asI64(t, sh.Rows[0][6]) != 1 || asStr(sh.Rows[0][7]) != "SECOND" {
		t.Fatalf("show events row=%v", sh.Rows[0])
	}
	if asStr(sh.Rows[0][8]) == "" || asStr(sh.Rows[0][9]) == "" {
		t.Fatalf("starts/ends not shown: %v", sh.Rows[0])
	}
	testExec(t, db, `ALTER EVENT ev_one DISABLE`)
	sh = testQuery(t, db, `SHOW EVENTS`)
	if asStr(sh.Rows[0][10]) != "DISABLED" {
		t.Fatalf("alter disable status=%v", sh.Rows[0][10])
	}
	testExec(t, db, `ALTER EVENT ev_one RENAME TO ev_two ON COMPLETION PRESERVE ENABLE`)
	sh = testQuery(t, db, `SHOW EVENTS`)
	if len(sh.Rows) != 1 || asStr(sh.Rows[0][1]) != "ev_two" || asStr(sh.Rows[0][10]) != "ENABLED" {
		t.Fatalf("alter rename/enable rows=%v", sh.Rows)
	}
	ct := testQuery(t, db, `SHOW CREATE EVENT ev_two`)
	if len(ct.Rows) == 0 || !strings.Contains(asStr(ct.Rows[0][0]), "ON COMPLETION PRESERVE") {
		t.Fatalf("show create event=%v", ct.Rows)
	}
	testExec(t, db, `DROP EVENT ev_two`)
	_ = deadline
}

func TestUpdatableViewsTempTablesFunctionalIndexesAndXA(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE base_v (id BIGINT PRIMARY KEY, name CHAR(16), active INT)`)
	testExec(t, db, `INSERT INTO base_v VALUES (1, 'a', 1), (2, 'b', 0)`)
	testExec(t, db, `CREATE VIEW v_active (vid, vname) AS SELECT id AS vid, name FROM base_v WHERE active = 1`)
	testExec(t, db, `INSERT INTO v_active (vid, vname) VALUES (3, 'c')`)
	rs := testQuery(t, db, `SELECT id, name, active FROM base_v ORDER BY id`)
	if len(rs.Rows) != 3 || asI64(t, rs.Rows[1][2]) != 0 || asStr(rs.Rows[2][1]) != "c" {
		t.Fatalf("view insert rows=%v", rs.Rows)
	}
	testExec(t, db, `UPDATE v_active SET vname = 'aa' WHERE vid = 1`)
	if got := mustQueryOne(t, db, `SELECT name FROM base_v WHERE id = 1`); asStr(got) != "aa" {
		t.Fatalf("view update name=%v", got)
	}
	// UPDATE via view must respect view WHERE (id=2 inactive not touched).
	testExec(t, db, `UPDATE v_active SET vname = 'zz' WHERE vid = 2`)
	if got := mustQueryOne(t, db, `SELECT name FROM base_v WHERE id = 2`); asStr(got) != "b" {
		t.Fatalf("view where leak name=%v", got)
	}
	testExec(t, db, `DELETE FROM v_active WHERE vid = 1`)
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM base_v WHERE id = 1`); got != int64(0) {
		t.Fatalf("view delete count=%v", got)
	}

	// Temporary tables are session-scoped and can shadow permanent tables.
	testExec(t, db, `CREATE TABLE shadow_t (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO shadow_t VALUES (1, 100)`)
	s1 := db.NewSession()
	s2 := db.NewSession()
	if _, err := s1.Exec(`CREATE TEMPORARY TABLE shadow_t (id BIGINT PRIMARY KEY, v INT)`); err != nil {
		t.Fatalf("create temp: %v", err)
	}
	if _, err := s1.Exec(`INSERT INTO shadow_t VALUES (1, 7), (2, 8)`); err != nil {
		t.Fatalf("insert temp: %v", err)
	}
	if got := mustQueryOne(t, s1, `SELECT COUNT(*) FROM shadow_t`); got != int64(2) {
		t.Fatalf("temp session count=%v", got)
	}
	if got := mustQueryOne(t, s2, `SELECT COUNT(*) FROM shadow_t`); got != int64(1) {
		t.Fatalf("other session sees permanent count=%v", got)
	}
	if got := mustQueryOne(t, s2, `SELECT v FROM shadow_t WHERE id = 1`); got != int64(100) {
		t.Fatalf("other session permanent v=%v", got)
	}
	if _, err := s1.Exec(`DROP TEMPORARY TABLE shadow_t`); err != nil {
		t.Fatalf("drop temp: %v", err)
	}
	if got := mustQueryOne(t, s1, `SELECT v FROM shadow_t WHERE id = 1`); got != int64(100) {
		t.Fatalf("after drop temp fallback v=%v", got)
	}

	// Functional and prefix unique indexes enforce uniqueness.
	testExec(t, db, `CREATE TABLE fidx (id BIGINT PRIMARY KEY, name CHAR(16), em CHAR(32))`)
	testExec(t, db, `CREATE UNIQUE INDEX idx_lower_name ON fidx ((LOWER(name)))`)
	testExec(t, db, `CREATE UNIQUE INDEX idx_name_prefix ON fidx (name(2))`)
	testExec(t, db, `INSERT INTO fidx VALUES (1, 'Alpha', 'a@x')`)
	if _, err := db.Exec(`INSERT INTO fidx VALUES (2, 'ALPHA', 'b@x')`); err == nil {
		t.Fatalf("expected functional unique index conflict")
	}
	if _, err := db.Exec(`INSERT INTO fidx VALUES (3, 'Alpine', 'c@x')`); err == nil {
		t.Fatalf("expected prefix unique index conflict (Al)")
	}
	if _, err := db.Exec(`INSERT INTO fidx VALUES (4, 'Beta', 'd@x')`); err != nil {
		t.Fatalf("non-conflicting insert failed: %v", err)
	}

	// UDF DDL + invocation without/with registered Go implementation.
	testExec(t, db, `CREATE FUNCTION myudf RETURNS INT SONAME 'myudf.so'`)
	if _, err := db.Query(`SELECT myudf(2)`); err == nil || !strings.Contains(err.Error(), "shared library") {
		t.Fatalf("expected unregistered UDF shared library error, got %v", err)
	}
	RegisterUDF("myudf", func(args []any) (any, error) {
		n, _ := intSQL(args[0])
		return n * 3, nil
	})
	defer UnregisterUDF("myudf")
	if got := mustQueryOne(t, db, `SELECT myudf(7)`); got != int64(21) {
		t.Fatalf("registered UDF result=%v", got)
	}
	testExec(t, db, `DROP FUNCTION myudf`)

	// XA transaction lifecycle and RECOVER.
	testExec(t, db, `CREATE TABLE xat (id BIGINT PRIMARY KEY, v INT)`)
	if _, err := db.Exec(`XA START 'xid-1'`); err != nil {
		t.Fatalf("XA START: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO xat VALUES (1, 1)`); err != nil {
		t.Fatalf("XA insert: %v", err)
	}
	if _, err := db.Exec(`XA END 'xid-1'`); err != nil {
		t.Fatalf("XA END: %v", err)
	}
	if _, err := db.Exec(`XA PREPARE 'xid-1'`); err != nil {
		t.Fatalf("XA PREPARE: %v", err)
	}
	rec := testQuery(t, db, `XA RECOVER`)
	if len(rec.Rows) != 1 || asStr(rec.Rows[0][3]) != "xid-1" {
		t.Fatalf("XA RECOVER rows=%v", rec.Rows)
	}
	if _, err := db.Exec(`XA COMMIT 'xid-1'`); err != nil {
		t.Fatalf("XA COMMIT: %v", err)
	}
	if got := mustQueryOne(t, db, `SELECT v FROM xat WHERE id = 1`); got != int64(1) {
		t.Fatalf("XA committed v=%v", got)
	}
	if len(testQuery(t, db, `XA RECOVER`).Rows) != 0 {
		t.Fatalf("XA RECOVER after commit not empty")
	}
	if _, err := db.Exec(`XA ROLLBACK 'nope'`); err == nil {
		t.Fatalf("expected unknown XID error")
	}
}
