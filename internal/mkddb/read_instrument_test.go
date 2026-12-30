package mkddb

import (
	"strings"
	"testing"
)

func TestReadPathCountersExposedInStatus(t *testing.T) {
	status := testQuery(t, dbForReadInstrumentTest(t), `SHOW STATUS LIKE 'mkddb_%'`)
	want := []string{
		"mkddb_rows_scanned",
		"mkddb_rows_raw_filtered",
		"mkddb_rows_decoded",
		"mkddb_relation_rows_materialized",
		"mkddb_join_method_index_nested_loop",
		"mkddb_join_method_hash_join",
		"mkddb_join_method_nested_loop",
		"mkddb_join_rows_produced",
		"mkddb_explain_exec_ns",
		"mkddb_like_match_ns",
		"mkddb_sort_rows",
		"mkddb_group_rows",
		"mkddb_cte_rows",
	}
	got := map[string]bool{}
	for _, row := range status.Rows {
		got[asStr(row[0])] = true
	}
	for _, k := range want {
		if !got[k] {
			t.Fatalf("SHOW STATUS missing %s", k)
		}
	}
}

func dbForReadInstrumentTest(t *testing.T) *DB {
	t.Helper()
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ri_a (id BIGINT PRIMARY KEY, k INT NOT NULL, v VARCHAR(20) NOT NULL, KEY idx_ri_k (k))`)
	testExec(t, db, `CREATE TABLE ri_b (id BIGINT PRIMARY KEY, a_id INT NOT NULL, note VARCHAR(20) NOT NULL, KEY idx_ri_aid (a_id))`)
	var vals []string
	for i := 1; i <= 40; i++ {
		vals = append(vals, "("+itoa64(int64(i))+", "+itoa64(int64(i%5))+", 'val_"+itoa64(int64(i))+"')")
	}
	testExec(t, db, "INSERT INTO ri_a VALUES "+joinComma(vals))
	vals = vals[:0]
	for i := 1; i <= 20; i++ {
		vals = append(vals, "("+itoa64(int64(i))+", "+itoa64(int64(i%5))+", 'note')")
	}
	testExec(t, db, "INSERT INTO ri_b VALUES "+joinComma(vals))
	testExec(t, db, `ANALYZE TABLE ri_a, ri_b`)
	return db
}

func TestReadPathCountersRecordStages(t *testing.T) {
	db := dbForReadInstrumentTest(t)
	before := db.ReadPathCounters()

	// Raw filtering, LIKE time, decoding and sorting.
	_ = testQuery(t, db, `SELECT id, v FROM ri_a WHERE v LIKE 'val_1%' ORDER BY id DESC`)
	after := db.ReadPathCounters()
	if after.RowsScanned <= before.RowsScanned {
		t.Fatalf("rows_scanned not counted: before=%+v after=%+v", before, after)
	}
	if after.RowsRawFiltered <= before.RowsRawFiltered {
		t.Fatalf("rows_raw_filtered not counted: before=%+v after=%+v", before, after)
	}
	if after.RowsDecoded <= before.RowsDecoded {
		t.Fatalf("rows_decoded not counted: before=%+v after=%+v", before, after)
	}
	if after.LikeMatchNS <= before.LikeMatchNS || after.LikeMatchCalls <= before.LikeMatchCalls {
		t.Fatalf("like_match counters not counted: before=%+v after=%+v", before, after)
	}
	if after.SortRows <= before.SortRows {
		t.Fatalf("sort_rows not counted: before=%+v after=%+v", before, after)
	}

	// Grouping.
	_ = testQuery(t, db, `SELECT k, COUNT(*) FROM ri_a GROUP BY k ORDER BY k`)
	after = db.ReadPathCounters()
	if after.GroupRows <= before.GroupRows {
		t.Fatalf("group_rows not counted: before=%+v after=%+v", before, after)
	}

	// CTE materialization.
	_ = testQuery(t, db, `WITH c AS (SELECT id, k FROM ri_a WHERE k = 1) SELECT COUNT(*) FROM c`)
	after = db.ReadPathCounters()
	if after.CTERows <= before.CTERows {
		t.Fatalf("cte_rows not counted: before=%+v after=%+v", before, after)
	}

	// Join methods and produced rows (index nested loop and nested loop).
	before = db.ReadPathCounters()
	_ = testQuery(t, db, `SELECT a.id, b.id FROM ri_a a JOIN ri_b b ON a.k = b.a_id`)
	after = db.ReadPathCounters()
	if after.JoinRowsProduced <= before.JoinRowsProduced {
		t.Fatalf("join_rows_produced not counted: before=%+v after=%+v", before, after)
	}
	methods := (after.JoinIndexNestedLoop - before.JoinIndexNestedLoop) +
		(after.JoinHashJoin - before.JoinHashJoin) +
		(after.JoinNestedLoop - before.JoinNestedLoop)
	if methods <= 0 {
		t.Fatalf("no join method counted: before=%+v after=%+v", before, after)
	}
	before = db.ReadPathCounters()
	_ = testQuery(t, db, `SELECT COUNT(*) FROM ri_a a, ri_b b`)
	after = db.ReadPathCounters()
	if after.JoinNestedLoop <= before.JoinNestedLoop {
		t.Fatalf("join_method_nested_loop not counted: before=%+v after=%+v", before, after)
	}
	if after.RelationRowsMaterialized <= before.RelationRowsMaterialized {
		t.Fatalf("relation_rows_materialized not counted: before=%+v after=%+v", before, after)
	}

	// EXPLAIN execution time (static EXPLAIN should be fast but still counted).
	before = db.ReadPathCounters()
	_ = testQuery(t, db, `EXPLAIN SELECT id FROM ri_a WHERE k = 1`)
	after = db.ReadPathCounters()
	if after.ExplainExecNS <= before.ExplainExecNS || after.ExplainExecCalls <= before.ExplainExecCalls {
		t.Fatalf("explain_exec counters not recorded: before=%+v after=%+v", before, after)
	}
}

func TestReadPathCountersInExecutionCountersAndStatus(t *testing.T) {
	db := dbForReadInstrumentTest(t)
	_ = testQuery(t, db, `SELECT id FROM ri_a WHERE k = 1 ORDER BY id`)
	r := db.ReadPathCounters()
	e := db.ExecutionCounters()
	if e.RowsScanned != r.RowsScanned || e.RowsRawFiltered != r.RowsRawFiltered || e.SortRows != r.SortRows {
		t.Fatalf("ExecutionCounters mismatch: %+v vs %+v", e, r)
	}
	j := db.ExecutionCountersJSON()
	if j["rows_scanned"] != r.RowsScanned || j["sort_rows"] != r.SortRows {
		t.Fatalf("ExecutionCountersJSON mismatch: %v vs %+v", j, r)
	}
	rs := testQuery(t, db, `SHOW STATUS LIKE 'mkddb_rows_scanned'`)
	if len(rs.Rows) != 1 || !strings.EqualFold(asStr(rs.Rows[0][1]), itoa64(r.RowsScanned)) {
		t.Fatalf("SHOW STATUS mkddb_rows_scanned=%v want %d", rs.Rows, r.RowsScanned)
	}
}
