package mkddb

import (
	"fmt"
	"os"
	"testing"
)

func TestJoinCoverageLeftRightNaturalAndReorder(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE jl (id INT PRIMARY KEY, k INT, lv VARCHAR(4))`)
	testExec(t, db, `CREATE TABLE jr (id INT PRIMARY KEY, k INT, rv VARCHAR(4))`)
	testExec(t, db, `INSERT INTO jl VALUES (1, 10, 'a'), (2, 20, 'b'), (3, NULL, 'c')`)
	testExec(t, db, `INSERT INTO jr VALUES (1, 20, 'B'), (2, 30, 'C'), (3, 20, 'B2')`)

	// LEFT JOIN unmatched left rows.
	rs := testQuery(t, db, `SELECT jl.id, jr.rv FROM jl LEFT JOIN jr ON jl.k = jr.k ORDER BY jl.id, jr.id`)
	if len(rs.Rows) != 4 {
		t.Fatalf("left join rows=%v", rs.Rows)
	}
	if asI64(t, rs.Rows[0][0]) != 1 || rs.Rows[0][1] != nil {
		t.Fatalf("left join unmatched=%v", rs.Rows[0])
	}
	if asI64(t, rs.Rows[3][0]) != 3 || rs.Rows[3][1] != nil {
		t.Fatalf("left join null key=%v", rs.Rows[3])
	}

	// RIGHT JOIN unmatched right rows and coalesced USING columns.
	rs = testQuery(t, db, `SELECT jl.id, k, lv, rv FROM jl RIGHT JOIN jr USING (k) ORDER BY jr.id`)
	if len(rs.Rows) != 3 {
		t.Fatalf("right join using rows=%v cols=%v", rs.Rows, rs.Columns)
	}
	foundUnmatched := false
	for _, row := range rs.Rows {
		if asI64(t, row[1]) == 30 {
			foundUnmatched = true
			if row[0] != nil || row[2] != nil || row[3] != "C" {
				t.Fatalf("right unmatched row=%v", row)
			}
		}
	}
	if !foundUnmatched {
		t.Fatalf("right join missing unmatched row: %v", rs.Rows)
	}

	// NATURAL joins and outer variants.
	testExec(t, db, `CREATE TABLE jnl (k INT, lv VARCHAR(4))`)
	testExec(t, db, `CREATE TABLE jnr (k INT, rv VARCHAR(4))`)
	testExec(t, db, `INSERT INTO jnl VALUES (1, 'a'), (2, 'b'), (3, 'c')`)
	testExec(t, db, `INSERT INTO jnr VALUES (2, 'B'), (3, 'C'), (4, 'D')`)
	rs = testQuery(t, db, `SELECT * FROM jnl NATURAL JOIN jnr ORDER BY k`)
	if len(rs.Rows) != 2 || len(rs.Columns) != 3 || asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("natural join rows=%v cols=%v", rs.Rows, rs.Columns)
	}
	rs = testQuery(t, db, `SELECT k, lv, rv FROM jnl NATURAL LEFT JOIN jnr ORDER BY k`)
	if len(rs.Rows) != 3 || rs.Rows[0][2] != nil || asI64(t, rs.Rows[2][0]) != 3 {
		t.Fatalf("natural left rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT k, lv, rv FROM jnl NATURAL RIGHT JOIN jnr ORDER BY k`)
	if len(rs.Rows) != 3 || rs.Rows[2][1] != nil || asI64(t, rs.Rows[2][0]) != 4 {
		t.Fatalf("natural right rows=%v", rs.Rows)
	}

	// CROSS + STRAIGHT joins.
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM jl CROSS JOIN jr`); got != int64(9) {
		t.Fatalf("cross join count=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM jl STRAIGHT_JOIN jr ON jl.k = jr.k`); got != int64(2) {
		t.Fatalf("straight join count=%v", got)
	}

	// Multi-way inner joins exercise reordering + hash joins.
	testExec(t, db, `CREATE TABLE r1 (id INT PRIMARY KEY, v INT)`)
	testExec(t, db, `CREATE TABLE r2 (id INT PRIMARY KEY, r1id INT, v INT)`)
	testExec(t, db, `CREATE TABLE r3 (id INT PRIMARY KEY, r2id INT, v INT)`)
	testExec(t, db, `CREATE TABLE r4 (id INT PRIMARY KEY, r3id INT, v INT)`)
	testExec(t, db, `INSERT INTO r1 VALUES (1, 10), (2, 5)`)
	testExec(t, db, `INSERT INTO r2 VALUES (10, 1, 100), (20, 2, 50)`)
	testExec(t, db, `INSERT INTO r3 VALUES (100, 10, 7), (200, 20, 8)`)
	testExec(t, db, `INSERT INTO r4 VALUES (1, 100, 3), (2, 200, 4)`)
	before := db.MetricsSnapshot()["join_hash_joins_total"]
	rs = testQuery(t, db, `SELECT r1.id, r4.v FROM r1 JOIN r2 ON r2.r1id = r1.id JOIN r3 ON r3.r2id = r2.id JOIN r4 ON r4.r3id = r3.id WHERE r1.v >= 10 ORDER BY r1.id`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[0][1]) != 3 {
		t.Fatalf("4-way join rows=%v", rs.Rows)
	}
	if db.MetricsSnapshot()["join_hash_joins_total"] <= before {
		t.Fatal("hash join path was not used for multi-way join")
	}

	// RIGHT join with hash-join eligibility and composite keys.
	testExec(t, db, `CREATE TABLE hc1 (a INT, b INT, v INT)`)
	testExec(t, db, `CREATE TABLE hc2 (a INT, b INT, w INT)`)
	testExec(t, db, `INSERT INTO hc1 VALUES (1, 2, 10), (3, 4, 20)`)
	testExec(t, db, `INSERT INTO hc2 VALUES (1, 2, 100), (5, 6, 200)`)
	rs = testQuery(t, db, `SELECT hc1.a, hc1.b, hc2.w FROM hc1 RIGHT JOIN hc2 ON hc1.a = hc2.a AND hc1.b = hc2.b ORDER BY hc2.a`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][2]) != 100 || rs.Rows[1][0] != nil || asI64(t, rs.Rows[1][2]) != 200 {
		t.Fatalf("right composite hash join=%v", rs.Rows)
	}
}

func TestExpressionVMBroaderCoverage(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE vmx (a INT, b INT, c VARCHAR(8))`)
	schema, err := db.TableSchema("vmx")
	if err != nil {
		t.Fatal(err)
	}
	rows := []map[string]any{
		{"a": int64(4), "b": int64(2), "c": "ok"},
		{"a": int64(1), "b": int64(3), "c": "other"},
		{"a": nil, "b": int64(2), "c": "ok"},
		{"a": int64(10), "b": int64(0), "c": "zzz"},
		{"a": int64(-3), "b": int64(2), "c": nil},
	}
	exprs := []string{
		`a BETWEEN 1 AND 5`,
		`a NOT BETWEEN 1 AND 5`,
		`a IN (1, 3, 4)`,
		`a NOT IN (1, 3, 4)`,
		`c LIKE 'o%'`,
		`c NOT LIKE 'o%'`,
		`a IS NOT NULL`,
		`a IS NULL`,
		`a IS TRUE`,
		`a IS FALSE`,
		`CASE WHEN a > 2 THEN 'big' WHEN a = 1 THEN 'one' ELSE 'small' END`,
		`CASE a WHEN 1 THEN 'one' WHEN 4 THEN 'four' ELSE 'other' END`,
		`(a & 1) = 0`,
		`(a | b) >= 0`,
		`(a ^ b) = a`,
		`a DIV b`,
		`~a`,
		`a XOR b`,
	}
	for _, ex := range exprs {
		e := parseSelectExpr(t, ex)
		vm, ok := compileExprVM(e, schema, nil)
		if !ok {
			t.Fatalf("VM failed to compile %q", ex)
		}
		for _, vals := range rows {
			raw, err := EncodeRow(schema, vals, StatusLive)
			if err != nil {
				t.Fatal(err)
			}
			got, gerr := vm.Eval(raw)
			want, werr := evalRowExpr(e, schema, raw, nil)
			if (gerr == nil) != (werr == nil) {
				t.Fatalf("%q row=%v vmErr=%v evalErr=%v", ex, vals, gerr, werr)
			}
			if gerr != nil {
				continue
			}
			if got == nil && want == nil {
				continue
			}
			cmp, hasNull, cerr := compareValues(got, want)
			if cerr != nil || hasNull || cmp != 0 {
				t.Fatalf("%q row=%v vm=%v want=%v err=%v", ex, vals, got, want, cerr)
			}
		}
	}
	// End-to-end VM path for BETWEEN in WHERE.
	testExec(t, db, `INSERT INTO vmx VALUES (4, 2, 'ok'), (1, 3, 'other'), (10, 0, 'zzz')`)
	before := ExprVMEvalCount()
	rs := testQuery(t, db, `SELECT a FROM vmx WHERE a + b BETWEEN 3 AND 6 ORDER BY a`)
	if ExprVMEvalCount() <= before {
		t.Fatal("expression VM not used for BETWEEN predicate")
	}
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 4 {
		t.Fatalf("VM BETWEEN rows=%v", rs.Rows)
	}
}

func TestVectorKernelExpressionsAndVMFilter(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE vk (id BIGINT PRIMARY KEY, a INT, b INT, d DOUBLE)`)
	s := db.NewSession()
	if _, err := s.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 1200; i++ {
		if _, err := s.Exec(`INSERT INTO vk VALUES (?, ?, ?, ?)`, i, i, i%7, float64(i)*0.25); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Exec(`COMMIT`); err != nil {
		t.Fatal(err)
	}
	before := db.VectorScanCount()
	rs := testQuery(t, db, `SELECT COUNT(a + b), SUM(a + b), AVG(a * 2), MIN(a - b), MAX(a + b), SUM(d) FROM vk WHERE a + b BETWEEN 500 AND 520`)
	if db.VectorScanCount() <= before {
		t.Fatal("vector kernel did not handle expression aggregates with VM predicate")
	}
	if len(rs.Rows) != 1 {
		t.Fatalf("vector rows=%v", rs.Rows)
	}
	row := rs.Rows[0]
	// Count rows with 500 <= i + (i%7) <= 520.
	var wantN, wantSum int64
	var wantMin, wantMax int64
	var wantSumA int64
	for i := int64(1); i <= 1200; i++ {
		v := i + i%7
		if v < 500 || v > 520 {
			continue
		}
		wantN++
		wantSum += v
		wantSumA += i
		if wantN == 1 || i-(i%7) < wantMin {
			wantMin = i - i%7
		}
		if wantN == 1 || v > wantMax {
			wantMax = v
		}
	}
	if asI64(t, row[0]) != wantN || asI64(t, row[1]) != wantSum {
		t.Fatalf("vector count/sum=%v/%v want %d/%d", row[0], row[1], wantN, wantSum)
	}
	if asI64(t, row[3]) != wantMin || asI64(t, row[4]) != wantMax {
		t.Fatalf("vector min/max=%v/%v want %d/%d", row[3], row[4], wantMin, wantMax)
	}
	if want := fmt.Sprintf("%.4f", 2*float64(wantSumA)/float64(wantN)); mustDecimalString(t, row[2]) != want {
		t.Fatalf("vector avg=%v want %v", row[2], 2*float64(wantSumA)/float64(wantN))
	}
	// LIMIT/OFFSET accepted by the vector kernel.
	rs = testQuery(t, db, `SELECT SUM(a) FROM vk LIMIT 0`)
	if len(rs.Rows) != 0 {
		t.Fatalf("vector LIMIT 0 rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT SUM(a) FROM vk LIMIT 1 OFFSET 1`)
	if len(rs.Rows) != 0 {
		t.Fatalf("vector OFFSET 1 rows=%v", rs.Rows)
	}
	// Large integer MIN/MAX preserve exact int64 values.
	testExec(t, db, `CREATE TABLE vbig (id INT PRIMARY KEY, n BIGINT)`)
	testExec(t, db, `INSERT INTO vbig VALUES (1, 9007199254740993), (2, 9007199254740995)`)
	rs = testQuery(t, db, `SELECT MIN(n), MAX(n) FROM vbig`)
	if asI64(t, rs.Rows[0][0]) != 9007199254740993 || asI64(t, rs.Rows[0][1]) != 9007199254740995 {
		t.Fatalf("vector big int min/max=%v", rs.Rows[0])
	}
}

func TestPerformanceSchemaDepthAndInformationSchemaMetadata(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE perf_t (id INT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO perf_t VALUES (1, 10)`)
	testQuery(t, db, `SELECT * FROM perf_t WHERE v = 10`)
	if _, err := db.Query(`SELECT * FROM does_not_exist`); err == nil {
		t.Fatal("expected error for missing table")
	}
	testExec(t, db, `BEGIN`)
	testExec(t, db, `SET @uvar = 7`)
	testExec(t, db, `COMMIT`)
	testExec(t, db, `PREPARE stmt1 FROM 'SELECT 1'`)

	// Statement event history / current / summary.
	hist := testQuery(t, db, `SELECT EVENT_NAME, SQL_TEXT, DIGEST_TEXT, ROWS_AFFECTED, ROWS_SENT FROM performance_schema.events_statements_history`)
	if len(hist.Rows) == 0 {
		t.Fatal("events_statements_history empty")
	}
	cur := testQuery(t, db, `SELECT EVENT_NAME, SQL_TEXT FROM performance_schema.events_statements_current`)
	if len(cur.Rows) != 1 {
		t.Fatalf("events_statements_current rows=%v", cur.Rows)
	}
	dig := testQuery(t, db, `SELECT DIGEST_TEXT, COUNT_STAR, SUM_ROWS_AFFECTED, SUM_ROWS_SENT, SUM_ERRORS FROM performance_schema.events_statements_summary_by_digest`)
	if len(dig.Rows) == 0 {
		t.Fatal("events_statements_summary_by_digest empty")
	}
	global := testQuery(t, db, `SELECT EVENT_NAME, COUNT_STAR FROM performance_schema.events_statements_summary_global_by_event_name WHERE EVENT_NAME = 'statement/sql/select'`)
	if len(global.Rows) != 1 || asI64(t, global.Rows[0][1]) < 1 {
		t.Fatalf("global statement summary=%v", global.Rows)
	}

	// Transactions history records COMMIT.
	txs := testQuery(t, db, `SELECT EVENT_NAME, STATE, AUTOCOMMIT FROM performance_schema.events_transactions_history`)
	if len(txs.Rows) == 0 {
		t.Fatal("events_transactions_history empty")
	}
	foundCommitted := false
	for _, r := range txHistoryRows(db) {
		if r == "COMMITTED" {
			foundCommitted = true
		}
	}
	if !foundCommitted {
		t.Fatal("no COMMITTED transaction event recorded")
	}
	// Error summary catches 1146.
	errs := testQuery(t, db, `SELECT ERROR_NUMBER, SUM_ERROR_RAISED FROM performance_schema.events_errors_summary_global_by_error WHERE ERROR_NUMBER = 1146`)
	if len(errs.Rows) != 1 || asI64(t, errs.Rows[0][1]) < 1 {
		t.Fatalf("error summary=%v", errs.Rows)
	}

	// Setup tables, threads, status, variables, memory, files, tables, locks.
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM performance_schema.setup_instruments`); asI64(t, got) <= 0 {
		t.Fatalf("setup_instruments count=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM performance_schema.setup_consumers`); asI64(t, got) <= 0 {
		t.Fatalf("setup_consumers count=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM performance_schema.threads`); asI64(t, got) <= 0 {
		t.Fatalf("threads count=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Questions'`); asI64(t, got) != 1 {
		t.Fatalf("global_status Questions=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM performance_schema.session_variables WHERE VARIABLE_NAME = 'sql_mode'`); asI64(t, got) != 1 {
		t.Fatalf("session_variables sql_mode=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM performance_schema.global_variables WHERE VARIABLE_NAME = 'character_set_client'`); asI64(t, got) != 1 {
		t.Fatalf("global_variables charset=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM performance_schema.file_instances WHERE FILE_NAME LIKE '%catalog.json'`); asI64(t, got) < 1 {
		t.Fatalf("file_instances catalog=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM performance_schema.table_io_waits_summary_by_table WHERE OBJECT_NAME = 'perf_t'`); asI64(t, got) != 1 {
		t.Fatalf("table_io_waits=%v", got)
	}
	mem := testQuery(t, db, `SELECT EVENT_NAME, CURRENT_NUMBER_OF_BYTES_USED FROM performance_schema.memory_summary_global_by_event_name WHERE EVENT_NAME = 'memory/innodb/mkddb_rows'`)
	if len(mem.Rows) != 1 || asI64(t, mem.Rows[0][1]) <= 0 {
		t.Fatalf("memory summary=%v", mem.Rows)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM performance_schema.mutex_instances`); asI64(t, got) <= 0 {
		t.Fatalf("mutex_instances=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM performance_schema.prepared_statements_instances WHERE STATEMENT_NAME = 'stmt1'`); asI64(t, got) != 1 {
		t.Fatalf("prepared_statements_instances=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM performance_schema.user_variables_by_thread WHERE VARIABLE_NAME = 'uvar'`); asI64(t, got) != 1 {
		t.Fatalf("user_variables_by_thread=%v", got)
	}
	// Active row lock visible in data_locks while transaction holds FOR UPDATE.
	testExec(t, db, `BEGIN`)
	testQuery(t, db, `SELECT * FROM perf_t WHERE id = 1 FOR UPDATE`)
	dl := testQuery(t, db, `SELECT OBJECT_NAME, LOCK_TYPE, LOCK_MODE, LOCK_STATUS FROM performance_schema.data_locks WHERE OBJECT_NAME = 'perf_t'`)
	if len(dl.Rows) == 0 {
		t.Fatalf("data_locks rows=%v", dl.Rows)
	}
	testExec(t, db, `ROLLBACK`)
	// Replication tables exist and are queryable.
	testQuery(t, db, `SELECT * FROM performance_schema.replication_connection_status`)
	testQuery(t, db, `SELECT * FROM performance_schema.replication_group_members`)

	// information_schema metadata depth.
	testExec(t, db, `CREATE TABLE meta_p (id INT PRIMARY KEY, code VARCHAR(4) UNIQUE)`)
	testExec(t, db, `CREATE TABLE meta_c (id INT PRIMARY KEY, pid INT,
		CONSTRAINT fk_meta FOREIGN KEY (pid) REFERENCES meta_p(id) ON DELETE CASCADE,
		CONSTRAINT chk_meta CHECK (pid > 0))`)
	testExec(t, db, `CREATE VIEW meta_v AS SELECT id FROM meta_p`)
	testExec(t, db, `CREATE PROCEDURE meta_proc (IN a INT, OUT b INT) BEGIN SET b = a + 1; END`)
	testExec(t, db, `CREATE TRIGGER meta_tr AFTER INSERT ON meta_p FOR EACH ROW SET @x = 1`)
	testExec(t, db, `CREATE EVENT meta_ev ON SCHEDULE EVERY 1 DAY DO SELECT 1`)
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM information_schema.referential_constraints WHERE CONSTRAINT_NAME = 'fk_meta' AND DELETE_RULE = 'CASCADE'`); asI64(t, got) != 1 {
		t.Fatalf("referential_constraints=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM information_schema.table_constraints WHERE TABLE_NAME = 'meta_c' AND CONSTRAINT_TYPE = 'FOREIGN KEY'`); asI64(t, got) != 1 {
		t.Fatalf("table_constraints FK=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM information_schema.table_constraints WHERE TABLE_NAME = 'meta_c' AND CONSTRAINT_TYPE = 'CHECK'`); asI64(t, got) != 1 {
		t.Fatalf("table_constraints CHECK=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM information_schema.key_column_usage WHERE TABLE_NAME = 'meta_c' AND REFERENCED_TABLE_NAME = 'meta_p'`); asI64(t, got) != 1 {
		t.Fatalf("key_column_usage=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM information_schema.check_constraints WHERE CONSTRAINT_NAME = 'chk_meta'`); asI64(t, got) != 1 {
		t.Fatalf("check_constraints=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM information_schema.views WHERE TABLE_NAME = 'meta_v'`); asI64(t, got) != 1 {
		t.Fatalf("is.views=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM information_schema.routines WHERE ROUTINE_NAME = 'meta_proc' AND ROUTINE_TYPE = 'PROCEDURE'`); asI64(t, got) != 1 {
		t.Fatalf("is.routines=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM information_schema.parameters WHERE SPECIFIC_NAME = 'meta_proc'`); asI64(t, got) != 2 {
		t.Fatalf("is.parameters=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM information_schema.triggers WHERE TRIGGER_NAME = 'meta_tr' AND ACTION_TIMING = 'AFTER'`); asI64(t, got) != 1 {
		t.Fatalf("is.triggers=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM information_schema.events WHERE EVENT_NAME = 'meta_ev'`); asI64(t, got) != 1 {
		t.Fatalf("is.events=%v", got)
	}
}

func txHistoryRows(db *DB) []string {
	db.core.perfMu.Lock()
	defer db.core.perfMu.Unlock()
	out := make([]string, 0, len(db.core.perfTxs))
	for _, tx := range db.core.perfTxs {
		out = append(out, tx.State)
	}
	return out
}

func TestCompressedColdStorageSidecars(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	testExec(t, db, `CREATE TABLE cold (id INT PRIMARY KEY, v INT, body VARCHAR(64), geo VARCHAR(64))`)
	for i := 1; i <= 20; i++ {
		testExec(t, db, `INSERT INTO cold VALUES (?, ?, ?, ?)`, i, i, "quick brown fox quick", "POINT(1 1)")
	}
	testExec(t, db, `CREATE INDEX idx_cold_v ON cold (v)`)
	testExec(t, db, `CREATE FULLTEXT INDEX ft_cold_body ON cold (body)`)
	testExec(t, db, `CREATE SPATIAL INDEX sp_cold_geo ON cold (geo)`)
	// Trigger lazy sidecar builds through queries.
	testQuery(t, db, `SELECT id FROM cold WHERE v = 5 ORDER BY id`)
	testQuery(t, db, `SELECT id FROM cold WHERE MATCH(body) AGAINST('quick') ORDER BY id`)
	testQuery(t, db, `SELECT id FROM cold WHERE ST_Within(geo, ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))')) ORDER BY id`)

	checkCompressed := func(path string) {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("sidecar %s missing: %v", path, err)
		}
		if len(raw) < 8 || string(raw[:4]) != coldSidecarMagic {
			t.Fatalf("sidecar %s is not compressed (prefix %q)", path, raw[:minInt(8, len(raw))])
		}
		if _, err := decodeColdSidecar(raw); err != nil {
			t.Fatalf("sidecar %s decode: %v", path, err)
		}
	}
	schema, err := db.TableSchema("cold")
	if err != nil {
		t.Fatal(err)
	}
	cols := []*Column{schema.ColumnByName("v")}
	checkCompressed(secondaryBTreePath(dir, "cold", cols))
	checkCompressed(fulltextSidecarPath(dir, "cold", "body"))
	checkCompressed(spatialSidecarPath(dir, "cold", "geo"))
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	if got := mustQueryOne(t, db2, `SELECT id FROM cold WHERE v = 7`); got != int64(7) {
		t.Fatalf("reopen indexed lookup=%v", got)
	}
	if got := mustQueryOne(t, db2, `SELECT COUNT(*) FROM cold WHERE MATCH(body) AGAINST('quick')`); got != int64(20) {
		t.Fatalf("reopen fulltext count=%v", got)
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
