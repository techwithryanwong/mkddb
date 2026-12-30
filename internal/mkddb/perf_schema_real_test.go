package mkddb

import (
	"testing"
	"time"
)

func TestPerformanceSchemaRealInstrumentation(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, `CREATE TABLE pi (id BIGINT PRIMARY KEY, v INT)`)
	mustExec(t, db, `INSERT INTO pi VALUES (1, 10)`)
	mustExec(t, db, `UPDATE pi SET v = 11 WHERE id = 1`)
	mustExec(t, db, `DELETE FROM pi WHERE id = 1`)
	testQuery(t, db, `SELECT COUNT(*) FROM pi`)

	rs := testQuery(t, db, `SELECT COUNT(*) FROM performance_schema.events_stages_history WHERE EVENT_NAME = 'stage/sql/executing' AND TIMER_WAIT > 0`)
	if asI64(t, rs.Rows[0][0]) < 1 {
		t.Fatalf("real stage history rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM performance_schema.events_stages_history WHERE EVENT_NAME = 'stage/sql/parsing'`)
	if asI64(t, rs.Rows[0][0]) < 1 {
		t.Fatalf("parse stage history missing: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*), SUM(COUNT_INSERT), SUM(COUNT_UPDATE), SUM(COUNT_DELETE), SUM(COUNT_READ) FROM performance_schema.table_io_waits_summary_by_table WHERE OBJECT_NAME = 'pi'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) < 1 || asI64(t, rs.Rows[0][1]) < 1 || asI64(t, rs.Rows[0][2]) < 1 || asI64(t, rs.Rows[0][3]) < 1 || asI64(t, rs.Rows[0][4]) < 1 {
		t.Fatalf("table io stats=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT_STAR, SUM_TIMER_WAIT FROM performance_schema.table_io_waits_summary_by_table WHERE OBJECT_NAME = 'pi'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) < 1 || asI64(t, rs.Rows[0][1]) <= 0 {
		t.Fatalf("table io timers=%v", rs.Rows)
	}

	// Real row-lock wait recorded in waits history + table_lock_waits summary.
	mustExec(t, db, `CREATE TABLE lockp (id BIGINT PRIMARY KEY, v INT)`)
	mustExec(t, db, `INSERT INTO lockp VALUES (1, 1)`)
	s1 := db.NewSession()
	s2 := db.NewSession()
	if _, err := s1.Exec(`START TRANSACTION`); err != nil {
		t.Fatal(err)
	}
	mustExec(t, s1, `UPDATE lockp SET v = 2 WHERE id = 1`)
	done := make(chan error, 1)
	go func() {
		if _, err := s2.Exec(`START TRANSACTION`); err != nil {
			done <- err
			return
		}
		if _, err := s2.Exec(`UPDATE lockp SET v = 3 WHERE id = 1`); err != nil {
			_, _ = s2.Exec(`ROLLBACK`)
			done <- err
			return
		}
		_, err := s2.Exec(`COMMIT`)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("s2 did not block (!): err=%v", err)
	case <-time.After(80 * time.Millisecond):
	}
	if _, err := s1.Exec(`COMMIT`); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("contending update: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("contending update did not complete")
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM performance_schema.events_waits_history WHERE EVENT_NAME = 'wait/lock/row/mkddb/lock' AND OBJECT_NAME = 'lockp'`)
	if asI64(t, rs.Rows[0][0]) < 1 {
		t.Fatalf("lock wait history missing: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT_STAR, SUM_TIMER_WAIT FROM performance_schema.table_lock_waits_summary_by_table WHERE OBJECT_NAME = 'lockp'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) < 1 || asI64(t, rs.Rows[0][1]) <= 0 {
		t.Fatalf("table lock wait stats=%v", rs.Rows)
	}

	// setup_consumers/setup_instruments are mutable and gate collection.
	mustExec(t, db, `TRUNCATE TABLE performance_schema.events_statements_history`)
	mustExec(t, db, `UPDATE performance_schema.setup_consumers SET ENABLED='NO' WHERE NAME='events_statements_history'`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM performance_schema.setup_consumers WHERE NAME='events_statements_history' AND ENABLED='NO'`)
	if asI64(t, rs.Rows[0][0]) != 1 {
		t.Fatalf("setup_consumers not updated: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM performance_schema.events_statements_history`)
	if asI64(t, rs.Rows[0][0]) != 0 {
		t.Fatalf("history collected while consumer disabled: %v", rs.Rows)
	}
	mustExec(t, db, `UPDATE performance_schema.setup_consumers SET ENABLED='YES' WHERE NAME='events_statements_history'`)
	testQuery(t, db, `SELECT 1`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM performance_schema.events_statements_history`)
	if asI64(t, rs.Rows[0][0]) < 1 {
		t.Fatalf("history not collected after re-enable: %v", rs.Rows)
	}

	mustExec(t, db, `UPDATE performance_schema.setup_instruments SET ENABLED='NO' WHERE NAME LIKE 'stage/sql/%'`)
	mustExec(t, db, `TRUNCATE TABLE performance_schema.events_stages_history`)
	testQuery(t, db, `SELECT 2`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM performance_schema.events_stages_history`)
	if asI64(t, rs.Rows[0][0]) != 0 {
		t.Fatalf("stages collected while instruments disabled: %v", rs.Rows)
	}
	mustExec(t, db, `UPDATE performance_schema.setup_instruments SET ENABLED='YES' WHERE NAME LIKE 'stage/sql/%'`)
	mustExec(t, db, `TRUNCATE TABLE performance_schema.events_stages_history`)
	testQuery(t, db, `SELECT 2`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM performance_schema.events_stages_history WHERE EVENT_NAME='stage/sql/executing'`)
	if asI64(t, rs.Rows[0][0]) < 1 {
		t.Fatalf("stages not collected after re-enable: %v", rs.Rows)
	}

	mustExec(t, db, `UPDATE performance_schema.setup_consumers SET ENABLED='NO' WHERE NAME='statements_digest'`)
	mustExec(t, db, `TRUNCATE TABLE performance_schema.events_statements_summary_by_digest`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM performance_schema.events_statements_summary_by_digest`)
	if asI64(t, rs.Rows[0][0]) != 0 {
		t.Fatalf("digest summary not cleared: %v", rs.Rows)
	}
	mustExec(t, db, `UPDATE performance_schema.setup_consumers SET ENABLED='YES' WHERE NAME='statements_digest'`)
	testQuery(t, db, `SELECT 3`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM performance_schema.events_statements_summary_by_digest`)
	if asI64(t, rs.Rows[0][0]) < 1 {
		t.Fatalf("digest summary not collected after re-enable: %v", rs.Rows)
	}
}
