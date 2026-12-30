package mkddb

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
)

func TestParallelFullScanCount(t *testing.T) {
	old := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(old)
	db := testDB(t)
	testExec(t, db, `CREATE TABLE p (id BIGINT PRIMARY KEY, v INT)`)
	var b strings.Builder
	b.WriteString("INSERT INTO p VALUES ")
	for i := 0; i < 20000; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d,%d)", i+1, i)
	}
	testExec(t, db, b.String())
	rs := testQuery(t, db, `SELECT COUNT(*) FROM p`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 20000 {
		t.Fatalf("parallel count all: %+v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM p WHERE v >= 10000`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 10000 {
		t.Fatalf("parallel count filtered: %+v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM p WHERE v >= 5000 AND v < 7000`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 2000 {
		t.Fatalf("parallel count compound filter: %+v", rs.Rows)
	}
}

func TestParallelAggregatesMatchExpected(t *testing.T) {
	old := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(old)
	db := testDB(t)
	testExec(t, db, `CREATE TABLE bigagg (id BIGINT PRIMARY KEY, dept INT, score DOUBLE)`)
	const n = 10000
	var b strings.Builder
	b.WriteString("INSERT INTO bigagg VALUES ")
	type exp struct{ count, sum, mn, mx int64 }
	groups := map[int64]*exp{}
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		dept := int64(i % 3)
		score := int64(i % 10)
		fmt.Fprintf(&b, "(%d,%d,%d)", i+1, dept, score)
		e := groups[dept]
		if e == nil {
			e = &exp{mn: score, mx: score}
			groups[dept] = e
		}
		e.count++
		e.sum += score
		if score < e.mn {
			e.mn = score
		}
		if score > e.mx {
			e.mx = score
		}
	}
	testExec(t, db, b.String())

	rs := testQuery(t, db, `SELECT COUNT(*), SUM(score), MIN(score), MAX(score), AVG(score) FROM bigagg`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != n || asI64(t, cell(t, rs, 0, 1)) != 45000 || asI64(t, cell(t, rs, 0, 2)) != 0 || asI64(t, cell(t, rs, 0, 3)) != 9 {
		t.Fatalf("parallel ungrouped aggregate: %+v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT dept, COUNT(*), SUM(score), MIN(score), MAX(score) FROM bigagg GROUP BY dept ORDER BY dept`)
	if len(rs.Rows) != len(groups) {
		t.Fatalf("parallel grouped count rows=%d want %d", len(rs.Rows), len(groups))
	}
	for _, row := range rs.Rows {
		dept := asI64(t, row[0])
		e := groups[dept]
		if e == nil || asI64(t, row[1]) != e.count || asI64(t, row[2]) != e.sum || asI64(t, row[3]) != e.mn || asI64(t, row[4]) != e.mx {
			t.Fatalf("dept %d: got %v want %+v", dept, row, e)
		}
	}
}

func TestParallelTopKMatchExpected(t *testing.T) {
	old := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(old)
	db := testDB(t)
	testExec(t, db, `CREATE TABLE bigtopk (id BIGINT PRIMARY KEY, grp INT, score INT)`)
	const n = 10000
	var b strings.Builder
	b.WriteString("INSERT INTO bigtopk VALUES ")
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d,%d,%d)", i+1, i%7, i%100)
	}
	testExec(t, db, b.String())
	rs := testQuery(t, db, `SELECT id, score FROM bigtopk ORDER BY score DESC LIMIT 5`)
	if len(rs.Rows) != 5 {
		t.Fatalf("rows=%d", len(rs.Rows))
	}
	for k, row := range rs.Rows {
		wantID := int64((k + 1) * 100)
		if asI64(t, row[0]) != wantID || asI64(t, row[1]) != 99 {
			t.Fatalf("desc row %d got %v want id=%d score=99", k, row, wantID)
		}
	}
	rs = testQuery(t, db, `SELECT id, score AS s FROM bigtopk ORDER BY s ASC, id ASC LIMIT 3`)
	if len(rs.Rows) != 3 {
		t.Fatalf("asc rows=%d", len(rs.Rows))
	}
	for k, row := range rs.Rows {
		wantID := int64(k*100 + 1)
		if asI64(t, row[0]) != wantID || asI64(t, row[1]) != 0 {
			t.Fatalf("asc row %d got %v want id=%d score=0", k, row, wantID)
		}
	}
}
