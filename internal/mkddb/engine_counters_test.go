package mkddb

import "testing"

func fmtRows(rows [][]any) string {
	out := ""
	for _, r := range rows {
		for _, c := range r {
			out += "|" + asText(c)
		}
		out += ";"
	}
	return out
}

func TestEngineCountersExposedInStatusAndPerfSchema(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ctr_t (id BIGINT PRIMARY KEY, k INT NOT NULL, v VARCHAR(12) NOT NULL, KEY idx_ctr_k (k))`)
	vals := make([]string, 0, 200)
	for i := 1; i <= 200; i++ {
		vals = append(vals, "("+itoa64(int64(i))+", "+itoa64(int64(i%5))+", 'x')")
	}
	testExec(t, db, "INSERT INTO ctr_t VALUES "+joinComma(vals))
	_ = testQuery(t, db, `SELECT COUNT(*) FROM ctr_t WHERE k = 1`)
	_ = testQuery(t, db, `SELECT SUM(k) FROM ctr_t WHERE k = 2`)
	testExec(t, db, `INSERT INTO ctr_t VALUES (201, 1, 'new')`)
	_ = testQuery(t, db, `SELECT COUNT(*) FROM ctr_t WHERE k = 1`)

	counters := db.ExecutionCounters()
	if counters.IndexBaseBuilds < 1 {
		t.Fatalf("expected index base build counter, got %+v", counters)
	}
	if counters.IndexCandidateSlots <= 0 {
		t.Fatalf("expected index candidate slot counter, got %+v", counters)
	}
	if counters.IndexDeltaEntries <= 0 {
		t.Fatalf("expected index delta entry counter, got %+v", counters)
	}
	// SHOW STATUS and performance_schema.global_status expose the same counters.
	rs := testQuery(t, db, `SHOW STATUS LIKE 'mkddb_index_base_builds'`)
	if len(rs.Rows) != 1 || asStr(rs.Rows[0][1]) != itoa64(counters.IndexBaseBuilds) {
		t.Fatalf("SHOW STATUS mkddb_index_base_builds rows=%v counters=%+v", rs.Rows, counters)
	}
	rs = testQuery(t, db, `SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'mkddb_index_candidate_slots'`)
	if len(rs.Rows) != 1 || asStr(rs.Rows[0][0]) != itoa64(counters.IndexCandidateSlots) {
		t.Fatalf("performance_schema.global_status counters rows=%v counters=%+v", rs.Rows, counters)
	}
	jsonCounters := db.ExecutionCountersJSON()
	if jsonCounters["index_base_builds"] != counters.IndexBaseBuilds ||
		jsonCounters["index_candidate_slots"] != counters.IndexCandidateSlots {
		t.Fatalf("ExecutionCountersJSON mismatch: %v vs %+v", jsonCounters, counters)
	}
}
