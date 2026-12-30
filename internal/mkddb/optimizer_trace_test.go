package mkddb

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestExhaustiveJoinReorderAndExplainTrace(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ja (id INT PRIMARY KEY, b_id INT)`)
	testExec(t, db, `CREATE TABLE jb (id INT PRIMARY KEY, c_id INT)`)
	testExec(t, db, `CREATE TABLE jc (id INT PRIMARY KEY, v INT)`)
	// b is small, a/c are larger; the input SQL order starts with a.
	for i := 1; i <= 4; i++ {
		testExec(t, db, `INSERT INTO jb VALUES (?, ?)`, i, i)
	}
	for i := 1; i <= 200; i++ {
		testExec(t, db, `INSERT INTO ja VALUES (?, ?)`, i, (i%4)+1)
		testExec(t, db, `INSERT INTO jc VALUES (?, ?)`, i, i*10)
	}
	testExec(t, db, `CREATE INDEX idx_ja_bid ON ja (b_id)`)
	testExec(t, db, `ANALYZE TABLE ja`)
	testExec(t, db, `ANALYZE TABLE jb`)
	testExec(t, db, `ANALYZE TABLE jc`)

	// Aggregate join reorder should start from the small b table. Each of the
	// 4 b rows matches 50 a rows -> 200 joined rows, each joining one c row.
	q := `SELECT COUNT(*) FROM ja JOIN jb ON ja.b_id = jb.id JOIN jc ON jb.c_id = jc.id`
	if got := mustQueryOne(t, db, q); got != int64(200) {
		t.Fatalf("join count=%v want 200", got)
	}
	exp := testQuery(t, db, `EXPLAIN `+q)
	planText := asStr(exp.Rows[0][0])
	if !strings.Contains(planText, "JoinPlan(") || !strings.Contains(planText, "strategy=exhaustive") {
		t.Fatalf("explain missing exhaustive join trace: %s", planText)
	}
	if !strings.Contains(planText, "order=jb->") {
		t.Fatalf("expected reordered join to start with jb, got: %s", planText)
	}
	if !strings.Contains(planText, "reordered=true") {
		t.Fatalf("expected reordered flag: %s", planText)
	}

	// STAR and explicit-column projections both benefit from join reordering.
	starPlan := asStr(testQuery(t, db, `EXPLAIN SELECT * FROM ja JOIN jb ON ja.b_id = jb.id JOIN jc ON jb.c_id = jc.id`).Rows[0][0])
	if !strings.Contains(starPlan, "order=jb->") {
		t.Fatalf("star query not reordered: %s", starPlan)
	}

	// EXPLAIN FORMAT=JSON emits valid JSON with the chosen join plan.
	jsonRS := testQuery(t, db, `EXPLAIN FORMAT=JSON SELECT ja.id FROM ja JOIN jb ON ja.b_id = jb.id JOIN jc ON jb.c_id = jc.id`)
	var doc map[string]any
	if err := json.Unmarshal([]byte(asStr(jsonRS.Rows[0][0])), &doc); err != nil {
		t.Fatalf("EXPLAIN FORMAT=JSON invalid: %v", err)
	}
	qb, _ := doc["query_block"].(map[string]any)
	jp, _ := qb["join_plan"].(map[string]any)
	if jp == nil || jp["strategy"] != "exhaustive" {
		t.Fatalf("EXPLAIN JSON join_plan=%v", qb)
	}
	order, _ := jp["order"].([]any)
	if len(order) != 3 || asStr(order[0]) != "jb" {
		t.Fatalf("EXPLAIN JSON order=%v", jp["order"])
	}

	treePlan := asStr(testQuery(t, db, `EXPLAIN FORMAT=TREE SELECT ja.id FROM ja JOIN jb ON ja.b_id = jb.id JOIN jc ON jb.c_id = jc.id`).Rows[0][0])
	if !strings.Contains(treePlan, "JoinPlan(") || !strings.Contains(treePlan, "jb") {
		t.Fatalf("EXPLAIN FORMAT=TREE=%s", treePlan)
	}

	// optimizer_trace session variable + information_schema.OPTIMIZER_TRACE.
	testExec(t, db, `SET optimizer_trace = 'enabled=on'`)
	rs := testQuery(t, db, q)
	if asI64(t, rs.Rows[0][0]) != 200 {
		t.Fatalf("traced query result=%v", rs.Rows)
	}
	tr := testQuery(t, db, `SELECT QUERY, TRACE, MISSING_BYTES_BEYOND_MAX_MEM_SIZE FROM information_schema.optimizer_trace`)
	if len(tr.Rows) != 1 {
		t.Fatalf("optimizer_trace rows=%v", tr.Rows)
	}
	if asStr(tr.Rows[0][0]) != q {
		t.Fatalf("optimizer_trace QUERY=%q want %q", asStr(tr.Rows[0][0]), q)
	}
	traceText := asStr(tr.Rows[0][1])
	if !strings.Contains(traceText, "join_optimization") || !strings.Contains(traceText, `"order": [`) {
		t.Fatalf("optimizer_trace TRACE missing join plan: %s", traceText)
	}
	var traceDoc map[string]any
	if err := json.Unmarshal([]byte(traceText), &traceDoc); err != nil {
		t.Fatalf("optimizer_trace TRACE invalid JSON: %v", err)
	}
	steps, _ := traceDoc["steps"].([]any)
	if len(steps) == 0 {
		t.Fatalf("optimizer_trace steps empty: %s", traceText)
	}
	var joinOpt map[string]any
	for _, s := range steps {
		if m, ok := s.(map[string]any); ok {
			if jo, ok2 := m["join_optimization"].(map[string]any); ok2 {
				joinOpt = jo
			}
		}
	}
	chosen, _ := joinOpt["chosen_plan"].(map[string]any)
	if chosen == nil {
		t.Fatalf("optimizer_trace join_optimization=%v", joinOpt)
	}
	trOrder, _ := chosen["order"].([]any)
	if len(trOrder) != 3 || asStr(trOrder[0]) != "jb" {
		t.Fatalf("optimizer_trace chosen order=%v", chosen["order"])
	}
	if cp, ok := chosen["considered_plans"].(float64); !ok || cp <= 0 {
		t.Fatalf("optimizer_trace considered_plans=%v", chosen["considered_plans"])
	}

	// Disabling optimizer_trace stops recording new statements.
	testExec(t, db, `SET optimizer_trace = 'enabled=off'`)
	testQuery(t, db, `SELECT 1`)
	tr2 := testQuery(t, db, `SELECT QUERY FROM information_schema.optimizer_trace`)
	if len(tr2.Rows) != 1 || asStr(tr2.Rows[0][0]) != q {
		t.Fatalf("optimizer_trace updated while disabled: %v", tr2.Rows)
	}
}

func TestJoinReorderWithOnlyWherePredicates(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE wa (id INT PRIMARY KEY, bid INT)`)
	testExec(t, db, `CREATE TABLE wb (id INT PRIMARY KEY, cid INT)`)
	testExec(t, db, `CREATE TABLE wc (id INT PRIMARY KEY)`)
	for i := 1; i <= 20; i++ {
		testExec(t, db, `INSERT INTO wa VALUES (?, ?)`, i, i%2+1)
		testExec(t, db, `INSERT INTO wc VALUES (?)`, i)
	}
	testExec(t, db, `INSERT INTO wb VALUES (1,1),(2,2)`)
	testExec(t, db, `CREATE INDEX idx_wa_bid ON wa (bid)`)
	// Comma joins with WHERE-only join predicates still execute correctly.
	rs := testQuery(t, db, `SELECT COUNT(*) FROM wa, wb, wc WHERE wa.bid = wb.id AND wb.cid = wc.id`)
	if asI64(t, rs.Rows[0][0]) != 20 {
		t.Fatalf("where-only join count=%v", rs.Rows)
	}
	plan := asStr(testQuery(t, db, `EXPLAIN SELECT COUNT(*) FROM wa, wb, wc WHERE wa.bid = wb.id AND wb.cid = wc.id`).Rows[0][0])
	if !strings.Contains(plan, "JoinPlan(") {
		t.Fatalf("expected join plan for comma join: %s", plan)
	}
}
