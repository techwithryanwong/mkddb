package mkddb

import (
	"strings"
	"testing"
)

func TestLazySecondaryIndexPushdownAndInvalidation(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE items (id BIGINT PRIMARY KEY, score INT, name CHAR(8))`)
	for i := 1; i <= 100; i++ {
		testExec(t, db, `INSERT INTO items VALUES (?, ?, ?)`, i, i%10, "n")
	}
	testExec(t, db, `CREATE INDEX idx_score ON items (score)`)

	st, err := db.ParseCached(`SELECT id FROM items WHERE score = 5 ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := db.planSelect(st.Select)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Kind != planSecondaryIndex || plan.IndexCol == nil || plan.IndexCol.Name != "score" {
		t.Fatalf("expected secondary index plan, got kind=%v col=%v explain=%s", plan.Kind, plan.IndexCol, plan.Explain(nil))
	}
	rs := testQuery(t, db, `SELECT id FROM items WHERE score = 5 ORDER BY id`)
	if len(rs.Rows) != 10 || asI64(t, cell(t, rs, 0, 0)) != 5 || asI64(t, cell(t, rs, 9, 0)) != 95 {
		t.Fatalf("equality via secondary index: %+v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM items WHERE score BETWEEN 3 AND 4 ORDER BY id`)
	if len(rs.Rows) != 20 || asI64(t, cell(t, rs, 0, 0)) != 3 || asI64(t, cell(t, rs, 19, 0)) != 94 {
		t.Fatalf("range via secondary index: %+v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM items WHERE score > 8 ORDER BY id`)
	if len(rs.Rows) != 10 || asI64(t, cell(t, rs, 0, 0)) != 9 {
		t.Fatalf("greater-than via secondary index: %+v", rs.Rows)
	}
	expl := testQuery(t, db, `EXPLAIN SELECT id FROM items WHERE score = 5`)
	if len(expl.Rows) != 1 || !strings.Contains(asStr(expl.Rows[0][0]), "IndexRangeScan") {
		t.Fatalf("explain: %+v", expl.Rows)
	}
	// DML bumps the table generation; verify index cache refreshes and stays correct.
	testExec(t, db, `UPDATE items SET score = 99 WHERE id = 6`)
	testExec(t, db, `INSERT INTO items VALUES (101, 5, 'new')`)
	testExec(t, db, `DELETE FROM items WHERE id = 15`)
	rs = testQuery(t, db, `SELECT id FROM items WHERE score = 5 ORDER BY id`)
	if len(rs.Rows) != 10 || asI64(t, cell(t, rs, 0, 0)) != 5 || asI64(t, cell(t, rs, 9, 0)) != 101 {
		t.Fatalf("secondary index after DML: %+v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM items WHERE score = 99 ORDER BY id`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 6 {
		t.Fatalf("updated secondary index: %+v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM items WHERE score = 1000`)
	if len(rs.Rows) != 0 {
		t.Fatalf("empty secondary lookup: %+v", rs.Rows)
	}
}

func asStr(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return ""
}
