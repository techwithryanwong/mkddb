package mkddb

import (
	"reflect"
	"testing"
)

func TestAnalyzeTableBoundedSamplingDeterministic(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE stats_big (id BIGINT PRIMARY KEY, grp INT NOT NULL, note VARCHAR(8) NOT NULL)`)
	for batch := 0; batch < 12; batch++ {
		sql := `INSERT INTO stats_big VALUES `
		for i := 0; i < 500; i++ {
			id := batch*500 + i + 1
			if i > 0 {
				sql += ","
			}
			sql += "(" + itoa64(int64(id)) + "," + itoa64(int64(id%2)) + ",'n')"
		}
		testExec(t, db, sql)
	}
	testExec(t, db, `ANALYZE TABLE stats_big`)
	st, ok := db.TableStats("stats_big")
	if !ok || st.RowCount != 6000 {
		t.Fatalf("stats=%+v ok=%v", st, ok)
	}
	grp := st.Columns["grp"]
	if !grp.Approximate || grp.Distinct < 1 || grp.Distinct > 4 {
		t.Fatalf("sampled grp distinct=%d approx=%v", grp.Distinct, grp.Approximate)
	}
	if len(grp.MCVs) == 0 || len(grp.MCVs) > 10 || len(grp.Histogram) == 0 || len(grp.Histogram) > 32 {
		t.Fatalf("sampled grp MCV/hist bounds: mcv=%d hist=%d", len(grp.MCVs), len(grp.Histogram))
	}
	// High-cardinality IDs should estimate far more distinct values than the
	// sample size without retaining a per-row map.
	idStats := st.Columns["id"]
	if idStats.Distinct < 3000 {
		t.Fatalf("sampled id distinct too small: %d", idStats.Distinct)
	}
	// Deterministic across repeated ANALYZE runs.
	testExec(t, db, `ANALYZE TABLE stats_big`)
	st2, _ := db.TableStats("stats_big")
	if !reflect.DeepEqual(st.Columns, st2.Columns) {
		t.Fatalf("sampled stats not deterministic:\n%+v\n%+v", st.Columns, st2.Columns)
	}
}
