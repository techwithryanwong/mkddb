package mkddb

import (
	"context"
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func TestWithRawRowZeroCopy(t *testing.T) {
	db := testDB(t)
	mustExec(t, db, `CREATE TABLE wp1_zc (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	mustExec(t, db, `INSERT INTO wp1_zc VALUES (1, 42)`)
	tbl := db.tables["wp1_zc"]
	hookCalls := 0
	tbl.Inst.Hook = func(off int64, length int) {
		hookCalls++
		if length != tbl.Schema.RowWidth {
			t.Errorf("hook length=%d want %d", length, tbl.Schema.RowWidth)
		}
	}
	var got byte
	allocs := testing.AllocsPerRun(200, func() {
		if err := tbl.WithRawRow(0, func(raw []byte) error {
			got = raw[0]
			return nil
		}); err != nil {
			t.Fatalf("WithRawRow: %v", err)
		}
	})
	if hookCalls < 200 {
		t.Fatalf("read hook calls=%d, want >= 200", hookCalls)
	}
	if got != StatusLive {
		t.Fatalf("raw status=%d want %d", got, StatusLive)
	}
	if allocs != 0 {
		t.Fatalf("WithRawRow allocs/op = %v, want 0", allocs)
	}
	dst := make([]byte, tbl.Schema.RowWidth)
	if err := tbl.ReadRowInto(0, dst); err != nil {
		t.Fatalf("ReadRowInto: %v", err)
	}
	if dst[0] != StatusLive {
		t.Fatalf("ReadRowInto status=%d", dst[0])
	}
}

func TestTypedDecodeMatchesDecodeColumn(t *testing.T) {
	db := testDB(t)
	mustExec(t, db, `CREATE TABLE wp1_typed (id BIGINT PRIMARY KEY, i INT NULL, f DOUBLE NULL, s VARCHAR(16) NULL)`)
	schema, err := db.TableSchema("wp1_typed")
	if err != nil {
		t.Fatal(err)
	}
	row, err := EncodeRow(schema, map[string]any{
		"id": int64(7),
		"i":  int64(-123),
		"f":  float64(3.25),
		"s":  "hello",
	}, StatusLive)
	if err != nil {
		t.Fatal(err)
	}
	rowNull, err := EncodeRow(schema, map[string]any{
		"id": int64(8),
	}, StatusLive)
	if err != nil {
		t.Fatal(err)
	}

	id, isNull, err := DecodeInt64Column(schema, 0, row)
	if err != nil || isNull || id != 7 {
		t.Fatalf("DecodeInt64Column id=%d null=%v err=%v", id, isNull, err)
	}
	iVal, isNull, err := DecodeInt64Column(schema, 1, row)
	refI, _ := DecodeColumn(schema, 1, row)
	if err != nil || isNull || iVal != refI.(int64) {
		t.Fatalf("DecodeInt64Column i=%d null=%v err=%v want %v", iVal, isNull, err, refI)
	}
	fVal, isNull, err := DecodeFloat64Column(schema, 2, row)
	refF, _ := DecodeColumn(schema, 2, row)
	if err != nil || isNull || math.Abs(fVal-refF.(float64)) > 1e-9 {
		t.Fatalf("DecodeFloat64Column f=%v null=%v err=%v want %v", fVal, isNull, err, refF)
	}
	dst := make([]byte, 0, 16)
	sVal, isNull, err := DecodeStringColumn(schema, 3, row, dst)
	refS, _ := DecodeColumn(schema, 3, row)
	if err != nil || isNull || string(sVal) != refS.(string) {
		t.Fatalf("DecodeStringColumn s=%q null=%v err=%v want %v", sVal, isNull, err, refS)
	}
	if _, isNull, err := DecodeInt64Column(schema, 1, rowNull); err != nil || !isNull {
		t.Fatalf("expected NULL int: null=%v err=%v", isNull, err)
	}
	if _, isNull, err := DecodeFloat64Column(schema, 2, rowNull); err != nil || !isNull {
		t.Fatalf("expected NULL double: null=%v err=%v", isNull, err)
	}
	if _, isNull, err := DecodeStringColumn(schema, 3, rowNull, dst); err != nil || !isNull {
		t.Fatalf("expected NULL string: null=%v err=%v", isNull, err)
	}

	vals, err := DecodeRowValues(schema, row, nil)
	if err != nil {
		t.Fatal(err)
	}
	refMap, err := DecodeRow(schema, row)
	if err != nil {
		t.Fatal(err)
	}
	for i, col := range schema.Columns {
		if stringSQL(vals[i]) != stringSQL(refMap[col.Name]) {
			t.Fatalf("DecodeRowValues col %s=%v want %v", col.Name, vals[i], refMap[col.Name])
		}
	}
	reuse, err := DecodeRowValues(schema, rowNull, vals)
	if err != nil {
		t.Fatal(err)
	}
	if len(reuse) != len(schema.Columns) || reuse[1] != nil || reuse[2] != nil || reuse[3] != nil {
		t.Fatalf("DecodeRowValues null row = %v", reuse)
	}
}

func TestDecodeColumnSpecMatchesDecodeColumn(t *testing.T) {
	db := testDB(t)
	mustExec(t, db, `CREATE TABLE wp1_spec_types (
		id BIGINT PRIMARY KEY, i INT NULL, u BIGINT UNSIGNED NULL, med MEDIUMINT NULL, yr YEAR NULL,
		f FLOAT NULL, d DOUBLE NULL, decv DECIMAL(10,2) NULL, b BOOL NULL,
		s VARCHAR(24) NULL, c CHAR(8) NULL, txt TEXT NULL, dt DATETIME NULL, dte DATE NULL)`)
	schema, err := db.TableSchema("wp1_spec_types")
	if err != nil {
		t.Fatal(err)
	}
	row, err := EncodeRow(schema, map[string]any{
		"id": int64(-7), "i": int64(-123), "u": uint64(18446744073709551615), "med": int64(-8388608), "yr": int64(2026),
		"f": float32(1.5), "d": float64(-3.25), "decv": "12.34", "b": true,
		"s": "hello", "c": "xy", "txt": "some longer text", "dt": "2026-01-02 03:04:05", "dte": "2026-01-02",
	}, StatusLive)
	if err != nil {
		t.Fatal(err)
	}
	rowNull, err := EncodeRow(schema, map[string]any{"id": int64(8)}, StatusLive)
	if err != nil {
		t.Fatal(err)
	}
	var scratch []byte
	for i := range schema.Columns {
		spec := makeColumnDecodeSpec(schema, i)
		got, err := decodeColumnSpec(schema, spec, row, &scratch)
		if err != nil {
			t.Fatalf("col %s decodeColumnSpec: %v", schema.Columns[i].Name, err)
		}
		want, err := DecodeColumn(schema, i, row)
		if err != nil {
			t.Fatalf("col %s DecodeColumn: %v", schema.Columns[i].Name, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("col %s (%T/%T) decodeColumnSpec=%#v want %#v", schema.Columns[i].Name, got, want, got, want)
		}
		gotNull, err := decodeColumnSpec(schema, spec, rowNull, &scratch)
		if err != nil {
			t.Fatalf("col %s null decodeColumnSpec: %v", schema.Columns[i].Name, err)
		}
		if i > 0 && gotNull != nil {
			t.Fatalf("col %s null = %#v want nil", schema.Columns[i].Name, gotNull)
		}
	}
	// Only the selected subset is decoded for pruned rows.
	idx := []int{0, 2, 4, 8, 9, 13}
	pruned, err := decodePrunedRow(schema, row, idx)
	if err != nil {
		t.Fatal(err)
	}
	if len(pruned) != len(idx) {
		t.Fatalf("pruned len=%d want %d", len(pruned), len(idx))
	}
	for j, ci := range idx {
		want, err := DecodeColumn(schema, ci, row)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(pruned[j], want) {
			t.Fatalf("pruned col %d=%#v want %#v", ci, pruned[j], want)
		}
	}
	full, err := decodePrunedRow(schema, row, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(full) != len(schema.Columns) {
		t.Fatalf("full len=%d want %d", len(full), len(schema.Columns))
	}
}

func setupZeroCopyTable(t *testing.T) *DB {
	t.Helper()
	db := testDB(t)
	mustExec(t, db, `CREATE TABLE wp1_zc_fast (
		id BIGINT PRIMARY KEY, status VARCHAR(16), email VARCHAR(64) UNIQUE,
		u BIGINT UNSIGNED, i INT NULL, f FLOAT, d DOUBLE, decv DECIMAL(10,2), b BOOL,
		s VARCHAR(24) NULL, c CHAR(8), txt TEXT, dt DATETIME, dte DATE, yr YEAR, med MEDIUMINT)`)
	mustExec(t, db, `CREATE INDEX idx_wp1_zc_status ON wp1_zc_fast (status)`)
	var sb strings.Builder
	sb.WriteString(`INSERT INTO wp1_zc_fast VALUES `)
	for i := 1; i <= 200; i++ {
		if i > 1 {
			sb.WriteByte(',')
		}
		status := "active"
		if i%3 == 0 {
			status = "inactive"
		} else if i%7 == 0 {
			status = "Active"
		}
		nullInt := "NULL"
		nullStr := "NULL"
		nullD := strconv.FormatFloat(float64(i)+0.25, 'f', 2, 64)
		if i%5 == 0 {
			nullInt = "NULL"
			nullStr = "NULL"
			nullD = "NULL"
		} else {
			nullInt = strconv.Itoa((i % 97) - 20)
			nullStr = "'user" + strconv.Itoa(i) + " value'"
		}
		sb.WriteString("(")
		sb.WriteString(strconv.Itoa(i))
		sb.WriteString(",'" + status + "','user" + strconv.Itoa(i) + "@example.com',")
		sb.WriteString(strconv.FormatUint(uint64(i*1000000)+uint64(i), 10))
		sb.WriteString("," + nullInt + ",")
		sb.WriteString(strconv.FormatFloat(float64(i%17)+0.5, 'f', 1, 64))
		sb.WriteString("," + nullD + ",")
		sb.WriteString(strconv.FormatFloat(float64(i)*1.25, 'f', 2, 64))
		if i%2 == 0 {
			sb.WriteString(",1")
		} else {
			sb.WriteString(",0")
		}
		day := strconv.Itoa((i % 28) + 1)
		if len(day) == 1 {
			day = "0" + day
		}
		sb.WriteString("," + nullStr + ",'c" + strconv.Itoa(i%9) + "','text" + strconv.Itoa(i) + "','2026-01-")
		sb.WriteString(day + " 12:00:00','2026-01-" + day + "',")
		sb.WriteString(strconv.Itoa(2000 + i%30))
		sb.WriteString("," + strconv.Itoa((i%1000)-500) + ")")
	}
	mustExec(t, db, sb.String())
	db.SetQueryResultCacheLimit(0)
	return db
}

func TestZeroCopyFastSelectParityAndRawWiring(t *testing.T) {
	db := setupZeroCopyTable(t)
	tbl := db.tables["wp1_zc_fast"]
	hookCalls := 0
	tbl.Inst.Hook = func(off int64, length int) {
		hookCalls++
		if length != tbl.Schema.RowWidth {
			t.Errorf("hook length=%d want %d", length, tbl.Schema.RowWidth)
		}
	}
	fastQueries := []string{
		`SELECT * FROM wp1_zc_fast WHERE id = 42`,
		`SELECT id, status, email, u, i, f, d, decv, b, s, c, txt, dt, dte, yr, med FROM wp1_zc_fast WHERE id = 45`,
		`SELECT id, status, s FROM wp1_zc_fast WHERE email = 'user42@example.com'`,
		`SELECT id, status, s FROM wp1_zc_fast WHERE id BETWEEN 100 AND 110 ORDER BY id`,
		`SELECT id, status, s FROM wp1_zc_fast WHERE id BETWEEN 100 AND 110 ORDER BY d DESC, id DESC LIMIT 5 OFFSET 1`,
		`SELECT id, status, s FROM wp1_zc_fast WHERE id IN (7, 2, 2, 999999) ORDER BY id`,
		`SELECT id, status, email, i, d FROM wp1_zc_fast WHERE status = 'active' AND i > 0 ORDER BY d DESC, id DESC LIMIT 20`,
		`SELECT id, status, s FROM wp1_zc_fast WHERE status = 'ACTIVE' ORDER BY id LIMIT 15 OFFSET 2`,
		`SELECT id, status, s FROM wp1_zc_fast WHERE status = 'active' ORDER BY id LIMIT 0`,
		`SELECT id, status, s FROM wp1_zc_fast WHERE id = 999999`,
		`SELECT id, status, s FROM wp1_zc_fast ORDER BY s ASC, id ASC`,
		`SELECT id, status, s FROM wp1_zc_fast ORDER BY status DESC, id DESC LIMIT 10`,
	}
	for _, sql := range fastQueries {
		st, err := db.ParseCached(sql)
		if err != nil {
			t.Fatalf("parse %s: %v", sql, err)
		}
		spec, handled, err := db.planZeroCopySelect(st.Select, nil)
		if err != nil {
			t.Fatalf("planZeroCopySelect %s: %v", sql, err)
		}
		if !handled {
			t.Fatalf("expected zero-copy fast path for %s", sql)
		}
		spec.release()
		plan, err := db.planSelectParams(st.Select, nil)
		if err != nil {
			t.Fatalf("plan %s: %v", sql, err)
		}
		before := hookCalls
		got, err := db.execQuerySelect(st.Select, nil)
		if err != nil {
			t.Fatalf("fast %s: %v", sql, err)
		}
		candidatePlan := plan.Kind == planPointRowid || plan.Kind == planPointIndex ||
			plan.Kind == planRangeRowid || plan.Kind == planRowidList ||
			plan.Kind == planSecondaryIndex || plan.Kind == planCompositeIndex
		if candidatePlan && !strings.Contains(sql, "999999") && hookCalls == before {
			t.Fatalf("expected WithRawRow read hook to fire for %s (plan %s)", sql, plan.Explain(nil))
		}
		want, err := db.execSelectCtx(context.Background(), plan, nil)
		if err != nil {
			t.Fatalf("legacy %s: %v", sql, err)
		}
		if !reflect.DeepEqual(got.Columns, want.Columns) ||
			!reflect.DeepEqual(got.Rows, want.Rows) ||
			!reflect.DeepEqual(got.ColMeta, want.ColMeta) {
			t.Fatalf("fast/legacy mismatch for %s\ngot=%#v\nwant=%#v", sql, got.Rows, want.Rows)
		}
	}
	// Bind parameters use the same zero-copy point path.
	rs, err := db.QueryParams(`SELECT id, status, s FROM wp1_zc_fast WHERE id = ?`, int64(45))
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 45 {
		t.Fatalf("QueryParams point rows=%v", rs.Rows)
	}
}

func TestZeroCopyReadAllocationReduction(t *testing.T) {
	db := setupZeroCopyTable(t)
	ctxbg := context.Background()
	measure := func(sql string) (fastAllocs, legacyAllocs float64, rows int) {
		st, err := db.ParseCached(sql)
		if err != nil {
			t.Fatalf("parse %s: %v", sql, err)
		}
		plan, err := db.planSelectParams(st.Select, nil)
		if err != nil {
			t.Fatalf("plan %s: %v", sql, err)
		}
		var rsFast, rsLegacy *ResultSet
		fastAllocs = testing.AllocsPerRun(100, func() {
			rsFast, err = db.execQuerySelect(st.Select, nil)
			if err != nil {
				t.Fatalf("fast %s: %v", sql, err)
			}
		})
		legacyAllocs = testing.AllocsPerRun(100, func() {
			rsLegacy, err = db.execSelectCtx(ctxbg, plan, nil)
			if err != nil {
				t.Fatalf("legacy %s: %v", sql, err)
			}
		})
		if len(rsFast.Rows) != len(rsLegacy.Rows) {
			t.Fatalf("rows mismatch for %s: %d vs %d", sql, len(rsFast.Rows), len(rsLegacy.Rows))
		}
		return fastAllocs, legacyAllocs, len(rsFast.Rows)
	}
	pointFast, pointLegacy, pointRows := measure(`SELECT id, status, email, i, d FROM wp1_zc_fast WHERE id = 42`)
	if pointRows != 1 || pointFast+2 > pointLegacy {
		t.Fatalf("point allocs fast=%.1f legacy=%.1f rows=%d, want measurable reduction", pointFast, pointLegacy, pointRows)
	}
	rangeFast, rangeLegacy, rangeRows := measure(`SELECT id, status, email, d FROM wp1_zc_fast WHERE id BETWEEN 100 AND 110 ORDER BY id`)
	if rangeRows != 11 || rangeFast*4 > rangeLegacy*3 {
		t.Fatalf("range allocs fast=%.1f legacy=%.1f rows=%d, want <=0.75x legacy", rangeFast, rangeLegacy, rangeRows)
	}
	filterFast, filterLegacy, filterRows := measure(`SELECT id, status, email, i, d FROM wp1_zc_fast WHERE status = 'active' AND i > 0 ORDER BY d DESC, id DESC LIMIT 20`)
	if filterRows != 20 || filterFast*2 > filterLegacy {
		t.Fatalf("filtered scan allocs fast=%.1f legacy=%.1f rows=%d, want <=0.5x legacy", filterFast, filterLegacy, filterRows)
	}
	t.Logf("allocs/op point %.1f vs %.1f, range %.1f vs %.1f, filtered %.1f vs %.1f",
		pointFast, pointLegacy, rangeFast, rangeLegacy, filterFast, filterLegacy)
}

func TestFastPredicateASCIIStringZeroAlloc(t *testing.T) {
	db := testDB(t)
	mustExec(t, db, `CREATE TABLE wp1_zc_pred (id BIGINT PRIMARY KEY, status VARCHAR(16), n INT)`)
	schema, err := db.TableSchema("wp1_zc_pred")
	if err != nil {
		t.Fatal(err)
	}
	row, err := EncodeRow(schema, map[string]any{"id": int64(1), "status": "Active", "n": int64(5)}, StatusLive)
	if err != nil {
		t.Fatal(err)
	}
	st, err := db.ParseCached(`SELECT id FROM wp1_zc_pred WHERE status = 'active' AND n >= 5`)
	if err != nil {
		t.Fatal(err)
	}
	pred, ok, err := compileFastPredicate(st.Select.Where, schema, nil)
	if err != nil || !ok {
		t.Fatalf("compileFastPredicate ok=%v err=%v", ok, err)
	}
	var got int8
	allocs := testing.AllocsPerRun(200, func() {
		v, err := pred(row)
		if err != nil {
			t.Fatalf("pred: %v", err)
		}
		got = v
	})
	if got != 1 {
		t.Fatalf("predicate value=%d want 1", got)
	}
	if allocs != 0 {
		t.Fatalf("ASCII string fast predicate allocs/op=%.1f want 0", allocs)
	}
}

func TestRelationalZeroCopyPointFilter(t *testing.T) {
	db := testDB(t)
	mustExec(t, db, `CREATE TABLE wp1_zc_rel (id BIGINT PRIMARY KEY, status VARCHAR(16) NULL, s VARCHAR(24) NULL)`)
	mustExec(t, db, `INSERT INTO wp1_zc_rel VALUES (1,'active','one'),(2,'active','two'),(3,NULL,'three')`)
	tbl := db.tables["wp1_zc_rel"]
	hookCalls := 0
	tbl.Inst.Hook = func(off int64, length int) { hookCalls++ }
	db.SetQueryResultCacheLimit(0)
	// The arithmetic predicate keeps this query on the relational executor,
	// which routes the point filter through evalBaseTableRawFilteredFast.
	rs, err := db.Query(`SELECT id, status, s FROM wp1_zc_rel WHERE id = 2 AND (id + 1) > 0`)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 2 || rs.Rows[0][1] != "active" || rs.Rows[0][2] != "two" {
		t.Fatalf("relational point filter rows=%#v", rs.Rows)
	}
	if hookCalls == 0 {
		t.Fatalf("expected WithRawRow read hook for relational point filter")
	}
	rs, err = db.Query(`SELECT id, status, s FROM wp1_zc_rel WHERE id = 3 AND (id + 1) > 0`)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.Rows) != 1 || rs.Rows[0][1] != nil || rs.Rows[0][2] != "three" {
		t.Fatalf("relational null point filter rows=%#v", rs.Rows)
	}
}
