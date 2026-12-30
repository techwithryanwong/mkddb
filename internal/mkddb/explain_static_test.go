package mkddb

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestExplainStaticDescriptorDoesNotExecute(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ex_t (id BIGINT PRIMARY KEY, grp INT NOT NULL, body VARCHAR(64) NOT NULL, created_at DATETIME NOT NULL, KEY idx_ex_grp (grp))`)
	s := db.NewSession()
	if _, err := s.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 120; i++ {
		body := "nothing here"
		if i%10 == 0 {
			body = "let's meet at noon"
		}
		if _, err := s.Exec(`INSERT INTO ex_t VALUES (?, ?, ?, '2026-11-01 00:00:00')`, i, i%3, body); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Exec(`COMMIT`); err != nil {
		t.Fatal(err)
	}
	testExec(t, db, `ANALYZE TABLE ex_t`)

	query := `SELECT grp, COUNT(*) FROM ex_t WHERE body LIKE '%meet%' GROUP BY grp ORDER BY grp LIMIT 5`
	before := db.ExecutionCounters()
	rs := testQuery(t, db, `EXPLAIN `+query)
	after := db.ExecutionCounters()
	if after.RowsDecoded != before.RowsDecoded || after.RelationRowsMaterialized != before.RelationRowsMaterialized ||
		after.StreamGroupsBuilt != before.StreamGroupsBuilt || after.TopKStreamed != before.TopKStreamed {
		t.Fatalf("EXPLAIN executed query: before=%+v after=%+v", before, after)
	}
	if len(rs.Rows) != 1 {
		t.Fatalf("EXPLAIN rows=%v", rs.Rows)
	}
	plan := asStr(rs.Rows[0][0])
	for _, want := range []string{
		"RelationalPlan(fallback",
		"tables=[ex_t:ALL(est_rows=120,stats=true)]",
		"pushed=[",
		"LIKE '%meet%'",
		"group_by=[grp]",
		"order_by=[grp]",
		"limit=5",
		"estimated_rows=",
		"fixed-width direct-slot storage",
	} {
		if !strings.Contains(plan, want) {
			t.Fatalf("EXPLAIN text missing %q: %s", want, plan)
		}
	}

	// FORMAT=JSON is a structured static descriptor.
	jsonRS := testQuery(t, db, `EXPLAIN FORMAT=JSON `+query)
	var doc map[string]any
	if err := json.Unmarshal([]byte(asStr(jsonRS.Rows[0][0])), &doc); err != nil {
		t.Fatalf("EXPLAIN FORMAT=JSON invalid: %v", err)
	}
	qb, _ := doc["query_block"].(map[string]any)
	if qb == nil {
		t.Fatalf("EXPLAIN JSON missing query_block: %v", doc)
	}
	tables, _ := qb["tables"].([]any)
	if len(tables) != 1 {
		t.Fatalf("EXPLAIN JSON tables=%v", qb["tables"])
	}
	tbl, _ := tables[0].(map[string]any)
	if tbl["table_name"] != "ex_t" || tbl["access_type"] != "ALL" || tbl["stats_used"] != true {
		t.Fatalf("EXPLAIN JSON table=%v", tbl)
	}
	if qb["limit"] != float64(5) {
		t.Fatalf("EXPLAIN JSON limit=%v", qb["limit"])
	}
	if gb, ok := qb["group_by"].([]any); !ok || len(gb) != 1 || gb[0] != "grp" {
		t.Fatalf("EXPLAIN JSON group_by=%v", qb["group_by"])
	}
	if ob, ok := qb["order_by"].([]any); !ok || len(ob) != 1 || ob[0] != "grp" {
		t.Fatalf("EXPLAIN JSON order_by=%v", qb["order_by"])
	}
	if pushed, ok := qb["pushed_predicates"].([]any); !ok || len(pushed) != 1 || !strings.Contains(asStr(pushed[0]), "LIKE '%meet%'") {
		t.Fatalf("EXPLAIN JSON pushed_predicates=%v", qb["pushed_predicates"])
	}

	treeRS := testQuery(t, db, `EXPLAIN FORMAT=TREE `+query)
	tree := asStr(treeRS.Rows[0][0])
	if !strings.Contains(tree, "-> RelationalPlan(fallback") || !strings.Contains(tree, "access=ALL") || !strings.Contains(tree, "group_by=[grp]") {
		t.Fatalf("EXPLAIN FORMAT=TREE=%s", tree)
	}

	// A fallback outer join with GROUP BY reports both table leaves and the
	// pushed single-table predicate without decoding rows.
	joinQuery := `SELECT a.grp, COUNT(*) FROM ex_t a LEFT JOIN ex_t b ON a.grp = b.grp WHERE a.body LIKE '%meet%' GROUP BY a.grp ORDER BY a.grp LIMIT 3`
	before = db.ExecutionCounters()
	joinRS := testQuery(t, db, `EXPLAIN `+joinQuery)
	after = db.ExecutionCounters()
	if after.RowsDecoded != before.RowsDecoded || after.RelationRowsMaterialized != before.RelationRowsMaterialized ||
		after.JoinCandidates != before.JoinCandidates {
		t.Fatalf("EXPLAIN join executed query: before=%+v after=%+v", before, after)
	}
	joinPlan := asStr(joinRS.Rows[0][0])
	if !strings.Contains(joinPlan, "tables=[ex_t(a):") || !strings.Contains(joinPlan, "ex_t(b):") {
		t.Fatalf("EXPLAIN join tables=%s", joinPlan)
	}
	if !strings.Contains(joinPlan, "pushed=[") || !strings.Contains(joinPlan, "(a.body LIKE '%meet%')") {
		t.Fatalf("EXPLAIN join pushed=%s", joinPlan)
	}

	// CTE, UNION and derived-table shapes also render a descriptor without
	// executing the query.
	extra := []string{
		`EXPLAIN WITH c AS (SELECT grp FROM ex_t WHERE grp = 1) SELECT grp, COUNT(*) FROM c GROUP BY grp`,
		`EXPLAIN SELECT grp FROM ex_t UNION ALL SELECT grp FROM ex_t`,
		`EXPLAIN SELECT * FROM (SELECT grp, COUNT(*) AS n FROM ex_t GROUP BY grp) d ORDER BY n DESC LIMIT 3`,
	}
	for _, q := range extra {
		before = db.ExecutionCounters()
		exRS := testQuery(t, db, q)
		after = db.ExecutionCounters()
		if after.RowsDecoded != before.RowsDecoded || after.RelationRowsMaterialized != before.RelationRowsMaterialized {
			t.Fatalf("%s executed query: before=%+v after=%+v", q, before, after)
		}
		if len(exRS.Rows) != 1 || !strings.Contains(asStr(exRS.Rows[0][0]), "RelationalPlan(fallback") {
			t.Fatalf("%s EXPLAIN=%v", q, exRS.Rows)
		}
	}
}
