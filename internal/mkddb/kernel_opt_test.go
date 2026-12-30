package mkddb

import (
	"math"
	"runtime"
	"testing"

	"world.local/playground/internal/mkddb/query"
)

func TestVectorizedAggregateKernel(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE nums (id BIGINT PRIMARY KEY, v INT, d DOUBLE)`)
	s := db.NewSession()
	if _, err := s.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 1200; i++ {
		if _, err := s.Exec(`INSERT INTO nums VALUES (?, ?, ?)`, i, i, float64(i)*0.5); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Exec(`COMMIT`); err != nil {
		t.Fatal(err)
	}
	before := db.VectorScanCount()
	rs := testQuery(t, db, `SELECT COUNT(*), SUM(v), AVG(v), MIN(v), MAX(v), SUM(d), AVG(d) FROM nums`)
	if db.VectorScanCount() <= before {
		t.Fatal("vectorized aggregate kernel was not used")
	}
	row := rs.Rows[0]
	if asI64(t, row[0]) != 1200 {
		t.Fatalf("count=%v", row[0])
	}
	if asI64(t, row[1]) != 720600 {
		t.Fatalf("sum(v)=%v", row[1])
	}
	if mustDecimalString(t, row[2]) != "600.5000" {
		t.Fatalf("avg(v)=%v", row[2])
	}
	if asI64(t, row[3]) != 1 || asI64(t, row[4]) != 1200 {
		t.Fatalf("min/max=%v/%v", row[3], row[4])
	}
	if f, ok := row[5].(float64); !ok || math.Abs(f-360300) > 1e-6 {
		t.Fatalf("sum(d)=%v", row[5])
	}
	if f, ok := row[6].(float64); !ok || math.Abs(f-300.25) > 1e-6 {
		t.Fatalf("avg(d)=%v", row[6])
	}
	// Filtered vector aggregate (fast predicate pushed into the kernel).
	rs = testQuery(t, db, `SELECT COUNT(*), SUM(v), AVG(v), MIN(v), MAX(v) FROM nums WHERE v >= 601`)
	row = rs.Rows[0]
	if asI64(t, row[0]) != 600 || asI64(t, row[1]) != 540300 || asI64(t, row[3]) != 601 || asI64(t, row[4]) != 1200 {
		t.Fatalf("filtered vector agg=%v", row)
	}
	// Aliases are preserved.
	rs = testQuery(t, db, `SELECT COUNT(*) AS n, SUM(v) AS total FROM nums WHERE v <= 10`)
	if rs.Columns[0] != "n" || rs.Columns[1] != "total" || asI64(t, rs.Rows[0][0]) != 10 || asI64(t, rs.Rows[0][1]) != 55 {
		t.Fatalf("aliased vector agg cols=%v rows=%v", rs.Columns, rs.Rows)
	}
}

func parseSelectExpr(t *testing.T, expr string) query.Expr {
	t.Helper()
	st, err := query.Parse("SELECT " + expr + " FROM vm")
	if err != nil {
		t.Fatalf("parse %q: %v", expr, err)
	}
	if st.Select == nil || len(st.Select.Items) == 0 || st.Select.Items[0].Expr == nil {
		t.Fatalf("no expression parsed from %q", expr)
	}
	return st.Select.Items[0].Expr
}

func TestExpressionVMBytecodeEquivalence(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE vm (a INT, b INT, c CHAR(4))`)
	schema, err := db.TableSchema("vm")
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		a, b any
		c    string
	}{
		{int64(4), int64(3), "ok"},
		{int64(0), int64(0), "no"},
		{nil, int64(5), "ok"},
		{int64(10), int64(-2), "ok"},
	}
	exprs := []string{
		`a + b * 2 > 10`,
		`NOT (a IS NULL)`,
		`a % 2 = 0`,
		`a / 2 < 3`,
		`a - b <= 0 AND c = 'ok'`,
		`a IS NULL OR b >= 5`,
		`-(a + b) < 0`,
	}
	for _, ex := range exprs {
		e := parseSelectExpr(t, ex)
		vm, ok := compileExprVM(e, schema, nil)
		if !ok {
			t.Fatalf("VM failed to compile %q", ex)
		}
		for _, tc := range cases {
			vals := map[string]any{"a": tc.a, "b": tc.b, "c": tc.c}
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
			if tc.a == nil && got == nil && want == nil {
				continue
			}
			cmp, hasNull, err := compareValues(got, want)
			if err != nil || (hasNull && !(got == nil && want == nil)) || (!hasNull && cmp != 0) {
				t.Fatalf("%q row=%v vm=%v want=%v err=%v hasNull=%v", ex, vals, got, want, err, hasNull)
			}
		}
	}
	// Query execution exercises the compiled expression VM when fastpred cannot
	// compile the arithmetic predicate.
	testExec(t, db, `INSERT INTO vm VALUES (4, 4, 'ok'), (1, 1, 'no'), (9, 1, 'ok')`)
	before := ExprVMEvalCount()
	rs := testQuery(t, db, `SELECT a FROM vm WHERE a + b * 2 > 10 ORDER BY a`)
	if ExprVMEvalCount() <= before {
		t.Fatal("expression VM was not used by WHERE execution")
	}
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 4 || asI64(t, cell(t, rs, 1, 0)) != 9 {
		t.Fatalf("vm filtered rows=%v", rs.Rows)
	}
	funcVM, ok := CompileRowExprVM(parseSelectExpr(t, `a * 3 + 1`), schema, nil)
	if !ok {
		t.Fatal("CompileRowExprVM failed")
	}
	raw, _ := EncodeRow(schema, map[string]any{"a": int64(2), "b": int64(0), "c": "ok"}, StatusLive)
	v, err := funcVM(raw)
	if err != nil || asI64(t, v) != 7 {
		t.Fatalf("CompileRowExprVM result=%v err=%v", v, err)
	}
}

func TestParallelWindowTiesAndFilter(t *testing.T) {
	oldProcs := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(oldProcs)

	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, `CREATE TABLE win (id BIGINT PRIMARY KEY, grp INT, val INT)`)
	s := db.NewSession()
	if _, err := s.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	const rows = 8000
	for i := 1; i <= rows; i++ {
		if _, err := s.Exec(`INSERT INTO win VALUES (?, ?, ?)`, i, (i-1)%4, ((i-1)/4)%50); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Exec(`COMMIT`); err != nil {
		t.Fatal(err)
	}
	before := db.ParallelWindowCount()
	rs := mustQuery(t, db, `SELECT id, grp, val, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY val) AS rn, RANK() OVER (PARTITION BY grp ORDER BY val) AS rk FROM win WHERE id <= 6000 LIMIT 300`)
	if db.ParallelWindowCount() <= before {
		t.Fatal("parallel window path was not used")
	}
	if len(rs.Rows) != 300 {
		t.Fatalf("rows=%d want 300", len(rs.Rows))
	}
	grp := func(id int) int64 { return int64((id - 1) % 4) }
	valOf := func(id int) int64 { return int64(((id - 1) / 4) % 50) }
	for i, r := range rs.Rows {
		id := int(asI64(t, r[0]))
		if id != i+1 {
			t.Fatalf("row %d id=%d want %d", i, id, i+1)
		}
		g := asI64(t, r[1])
		v := asI64(t, r[2])
		if g != grp(id) || v != valOf(id) {
			t.Fatalf("row %d grp/val=%d/%d want %d/%d", i, g, v, grp(id), valOf(id))
		}
		var rn, rk int64
		for other := 1; other <= 6000; other++ {
			if grp(other) != g {
				continue
			}
			ov := valOf(other)
			if ov < v {
				rn++
				rk++
			} else if ov == v && other < id {
				rn++
			}
		}
		if asI64(t, r[3]) != rn+1 || asI64(t, r[4]) != rk+1 {
			t.Fatalf("row id=%d val=%d rn/rk=%d/%d want %d/%d", id, v, r[3], r[4], rn+1, rk+1)
		}
	}
}
