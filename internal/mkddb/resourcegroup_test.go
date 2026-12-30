package mkddb

import (
	"strings"
	"testing"

	"world.local/playground/internal/mkddb/query"
)

func TestResourceGroupsLifecycleAndCatalog(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	rs := testQuery(t, db, `SELECT RESOURCE_GROUP_NAME, RESOURCE_GROUP_TYPE, RESOURCE_GROUP_ENABLED, VCPU_IDS, THREAD_PRIORITY FROM information_schema.resource_groups ORDER BY RESOURCE_GROUP_NAME`)
	if len(rs.Rows) != 2 || asText(rs.Rows[0][0]) != "SYS_default" || asText(rs.Rows[1][0]) != "USR_default" {
		t.Fatalf("default groups=%v", rs.Rows)
	}
	if len(testQuery(t, db, `SELECT * FROM mysql.resource_groups`).Rows) != 2 {
		t.Fatalf("mysql.resource_groups missing defaults")
	}

	testExec(t, db, `CREATE RESOURCE GROUP rg1 TYPE = USER VCPU = 0-2,4 THREAD_PRIORITY = 5 ENABLE`)
	rs = testQuery(t, db, `SELECT RESOURCE_GROUP_TYPE, RESOURCE_GROUP_ENABLED, VCPU_IDS, THREAD_PRIORITY FROM information_schema.resource_groups WHERE RESOURCE_GROUP_NAME='rg1'`)
	if len(rs.Rows) != 1 || asText(rs.Rows[0][0]) != "USER" || asI64(t, rs.Rows[0][1]) != 1 || asText(rs.Rows[0][2]) != "0-2,4" || asI64(t, rs.Rows[0][3]) != 5 {
		t.Fatalf("rg1 row=%v", rs.Rows)
	}
	if _, err := db.Exec(`CREATE RESOURCE GROUP rg1 TYPE = USER VCPU = 0`); err == nil || diagCode(err) != 3650 {
		t.Fatalf("duplicate create err=%v code=%d", err, diagCode(err))
	}
	testExec(t, db, `CREATE RESOURCE GROUP rg2 TYPE = SYSTEM VCPU = 1 DISABLE`)
	rs = testQuery(t, db, `SELECT RESOURCE_GROUP_TYPE, RESOURCE_GROUP_ENABLED FROM information_schema.resource_groups WHERE RESOURCE_GROUP_NAME='rg2'`)
	if asText(rs.Rows[0][0]) != "SYSTEM" || asI64(t, rs.Rows[0][1]) != 0 {
		t.Fatalf("rg2 row=%v", rs.Rows)
	}

	testExec(t, db, `SET RESOURCE GROUP rg1`)
	rs = testQuery(t, db, `SELECT RESOURCE_GROUP FROM performance_schema.threads WHERE THREAD_ID=PS_CURRENT_THREAD_ID()`)
	if len(rs.Rows) != 1 || asText(rs.Rows[0][0]) != "rg1" {
		t.Fatalf("threads resource_group=%v", rs.Rows)
	}

	testExec(t, db, `ALTER RESOURCE GROUP rg1 VCPU = 1 THREAD_PRIORITY = -5 DISABLE`)
	rs = testQuery(t, db, `SELECT RESOURCE_GROUP_ENABLED, VCPU_IDS, THREAD_PRIORITY FROM information_schema.resource_groups WHERE RESOURCE_GROUP_NAME='rg1'`)
	if asI64(t, rs.Rows[0][0]) != 0 || asText(rs.Rows[0][1]) != "1" || asI64(t, rs.Rows[0][2]) != -5 {
		t.Fatalf("altered rg1=%v", rs.Rows)
	}

	errCases := []struct {
		sql  string
		code int
	}{
		{`CREATE RESOURCE GROUP rg_bad TYPE = USER VCPU = 999`, 3652},
		{`CREATE RESOURCE GROUP rg_bad2 TYPE = USER VCPU = abc`, 1064},
		{`DROP RESOURCE GROUP rg_missing`, 3651},
		{`ALTER RESOURCE GROUP rg_missing VCPU = 0`, 3651},
		{`SET RESOURCE GROUP rg_missing`, 3651},
		{`DROP RESOURCE GROUP USR_default`, 3655},
		{`ALTER RESOURCE GROUP USR_default THREAD_PRIORITY = 1`, 3655},
	}
	for _, c := range errCases {
		if _, err := db.Exec(c.sql); err == nil || diagCode(err) != c.code {
			t.Fatalf("%s err=%v code=%d want %d", c.sql, err, diagCode(err), c.code)
		}
	}

	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	if got := asText(mustQueryOne(t, db2, `SELECT VCPU_IDS FROM information_schema.resource_groups WHERE RESOURCE_GROUP_NAME='rg1'`)); got != "1" {
		t.Fatalf("persisted rg1 vcpu=%q", got)
	}
	testExec(t, db2, `DROP RESOURCE GROUP rg1`)
	if rs := testQuery(t, db2, `SELECT RESOURCE_GROUP_NAME FROM information_schema.resource_groups WHERE RESOURCE_GROUP_NAME='rg1'`); len(rs.Rows) != 0 {
		t.Fatalf("rg1 not dropped")
	}
}

func TestOptimizerHintsSetVarMaxExecAndIndexHints(t *testing.T) {
	db := testDB(t)
	st, err := query.Parse(`SELECT /*+ MAX_EXECUTION_TIME(100) SET_VAR(sql_mode='ANSI_QUOTES') */ 1`)
	if err != nil {
		t.Fatalf("parse hint: %v", err)
	}
	if len(st.Select.Hints) == 0 {
		t.Fatalf("hints not captured")
	}

	before := asText(mustQueryOne(t, db, `SELECT @@sql_mode`))
	got := asText(mustQueryOne(t, db, `SELECT /*+ SET_VAR(sql_mode='ANSI_QUOTES') */ @@sql_mode`))
	if !strings.Contains(got, "ANSI_QUOTES") {
		t.Fatalf("hint SET_VAR sql_mode=%q want ANSI_QUOTES", got)
	}
	after := asText(mustQueryOne(t, db, `SELECT @@sql_mode`))
	if after != before {
		t.Fatalf("SET_VAR leaked: before=%q after=%q", before, after)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT /*+ MAX_EXECUTION_TIME(0) */ 1`)); got != 1 {
		t.Fatalf("max_exec hint zero=%d", got)
	}

	testExec(t, db, `CREATE TABLE h (id INT PRIMARY KEY)`)
	for i := 0; i < 40; i++ {
		testExec(t, db, `INSERT INTO h VALUES (?)`, i+1)
	}
	_, err = db.Query(`SELECT /*+ MAX_EXECUTION_TIME(1) */ COUNT(*) FROM h a, h b, h c, h d`)
	if err == nil || diagCode(err) != 3024 {
		t.Fatalf("timeout hint err=%v code=%d want 3024", err, diagCode(err))
	}

	testExec(t, db, `CREATE TABLE hi (id INT PRIMARY KEY, v INT, KEY idx_v (v))`)
	testExec(t, db, `INSERT INTO hi VALUES (1, 10), (2, 10), (3, 20)`)
	sel, err := query.Parse(`SELECT id FROM hi WHERE v = 10`)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	p, err := db.planSelectParams(sel.Select, nil)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	if p.Kind != planSecondaryIndex {
		t.Fatalf("baseline plan kind=%v want secondary", p.Kind)
	}
	selIgn, err := query.Parse(`SELECT id FROM hi IGNORE INDEX (idx_v) WHERE v = 10`)
	if err != nil {
		t.Fatalf("parse ignore: %v", err)
	}
	p, err = db.planSelectParams(selIgn.Select, nil)
	if err != nil {
		t.Fatalf("plan ignore: %v", err)
	}
	if p.Kind == planSecondaryIndex && len(p.IndexCols) > 0 && strings.EqualFold(p.IndexCols[0].Name, "v") {
		t.Fatalf("IGNORE INDEX still picked idx_v")
	}
	selForce, err := query.Parse(`SELECT id FROM hi FORCE INDEX (idx_v) WHERE v = 10`)
	if err != nil {
		t.Fatalf("parse force: %v", err)
	}
	p, err = db.planSelectParams(selForce.Select, nil)
	if err != nil {
		t.Fatalf("plan force: %v", err)
	}
	if p.Kind != planSecondaryIndex {
		t.Fatalf("FORCE INDEX plan kind=%v want secondary", p.Kind)
	}
}

func TestJoinOrderHintSelectsOrder(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE j1 (id INT PRIMARY KEY, k INT)`)
	testExec(t, db, `CREATE TABLE j2 (id INT PRIMARY KEY, k INT)`)
	testExec(t, db, `INSERT INTO j1 VALUES (1,1),(2,2)`)
	testExec(t, db, `INSERT INTO j2 VALUES (1,1),(2,2)`)
	testExec(t, db, `SET optimizer_trace='enabled=on'`)
	testQuery(t, db, `SELECT /*+ JOIN_ORDER(j2, j1) */ j1.id, j2.id FROM j1 JOIN j2 ON j1.k = j2.k`)
	tr := asText(mustQueryOne(t, db, `SELECT TRACE FROM information_schema.OPTIMIZER_TRACE`))
	if !strings.Contains(tr, `"order": [`) || !strings.Contains(tr, `"j2"`) {
		t.Fatalf("trace missing hinted join order: %s", tr)
	}
	// Plain inner join still returns rows; NO_JOIN_REORDER disables reordering.
	rs := testQuery(t, db, `SELECT /*+ NO_JOIN_REORDER() */ j1.id, j2.id FROM j1 JOIN j2 ON j1.k = j2.k ORDER BY j1.id`)
	if len(rs.Rows) != 2 {
		t.Fatalf("no_join_reorder rows=%v", rs.Rows)
	}
}

func TestSemiJoinTransformAndNoSemiJoinHint(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE sa (id INT PRIMARY KEY, v INT)`)
	testExec(t, db, `CREATE TABLE sb (id INT PRIMARY KEY, w INT)`)
	testExec(t, db, `INSERT INTO sa VALUES (1,10),(2,20),(3,30),(4,NULL)`)
	testExec(t, db, `INSERT INTO sb VALUES (1,10),(2,20),(5,10)`)

	rs := testQuery(t, db, `SELECT id FROM sa WHERE v IN (SELECT w FROM sb) ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 2 {
		t.Fatalf("IN semi-join rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM sa WHERE v NOT IN (SELECT w FROM sb) ORDER BY id`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 3 {
		t.Fatalf("NOT IN semi-join rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM sa WHERE EXISTS (SELECT 1 FROM sb WHERE w = 10) ORDER BY id`)
	if len(rs.Rows) != 4 {
		t.Fatalf("EXISTS uncorrelated rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM sa WHERE EXISTS (SELECT 1 FROM sb WHERE w = sa.v) ORDER BY id`)
	if len(rs.Rows) != 2 {
		t.Fatalf("EXISTS correlated rows=%v", rs.Rows)
	}

	// NULL in the inner set makes NOT IN yield no rows.
	testExec(t, db, `INSERT INTO sb VALUES (6, NULL)`)
	rs = testQuery(t, db, `SELECT id FROM sa WHERE v NOT IN (SELECT w FROM sb)`)
	if len(rs.Rows) != 0 {
		t.Fatalf("NOT IN with inner NULL rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT /*+ NO_SEMIJOIN() */ id FROM sa WHERE v IN (SELECT w FROM sb) ORDER BY id`)
	if len(rs.Rows) != 2 {
		t.Fatalf("NO_SEMIJOIN result rows=%v", rs.Rows)
	}
	testExec(t, db, `DELETE FROM sb WHERE id = 6`)

	// Optimizer trace visibility and NO_SEMIJOIN gate.
	testExec(t, db, `SET optimizer_trace='enabled=on'`)
	testQuery(t, db, `SELECT id FROM sa WHERE v IN (SELECT w FROM sb)`)
	tr := asText(mustQueryOne(t, db, `SELECT TRACE FROM information_schema.OPTIMIZER_TRACE`))
	if !strings.Contains(tr, `"semijoin"`) || !strings.Contains(tr, `"transformed_predicates": 1`) {
		t.Fatalf("trace missing semijoin: %s", tr)
	}
	testQuery(t, db, `SELECT /*+ NO_SEMIJOIN() */ id FROM sa WHERE v IN (SELECT w FROM sb)`)
	tr = asText(mustQueryOne(t, db, `SELECT TRACE FROM information_schema.OPTIMIZER_TRACE`))
	if !strings.Contains(tr, `"disabled_by_hint": true`) {
		t.Fatalf("trace missing NO_SEMIJOIN gate: %s", tr)
	}
}
