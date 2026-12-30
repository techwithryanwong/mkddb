package mkddb

import (
	"fmt"
	"strings"
	"testing"
)

func TestRawFilterDecodesOnlySurvivors(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE rf_big (id BIGINT PRIMARY KEY, v INT NOT NULL, pad VARCHAR(16) NOT NULL)`)
	vals := make([]string, 0, 3000)
	for i := 1; i <= 3000; i++ {
		vals = append(vals, fmt.Sprintf("(%d,%d,'p%d')", i, i, i))
	}
	testExec(t, db, `INSERT INTO rf_big VALUES `+strings.Join(vals, ","))
	// Alias form forces the general relational path (legacy planner requires
	// the unaliased sel.Table form).
	before := db.ExecutionCounters()
	ioBefore := db.perfSnapshotTableIO()["rf_big"].RowsRead
	rs := testQuery(t, db, `SELECT b.id, b.pad FROM rf_big b WHERE b.v >= 2990 AND b.v < 2995 ORDER BY b.id`)
	after := db.ExecutionCounters()
	ioAfter := db.perfSnapshotTableIO()["rf_big"].RowsRead
	if len(rs.Rows) != 5 || asI64(t, cell(t, rs, 0, 0)) != 2990 || asI64(t, cell(t, rs, 4, 0)) != 2994 {
		t.Fatalf("raw-filtered rows=%v", rs.Rows)
	}
	if ioAfter-ioBefore < 2500 {
		t.Fatalf("expected full scan read ~3000 rows, got %d", ioAfter-ioBefore)
	}
	decoded := after.RowsDecoded - before.RowsDecoded
	if decoded > 20 {
		t.Fatalf("raw filter decoded %d rows, expected only survivors (<=20)", decoded)
	}

	// Predicate on a joined right leaf is applied before decoding its rows too.
	before = db.ExecutionCounters()
	rs = testQuery(t, db, `SELECT b.id FROM rf_big b JOIN rf_big b2 ON b2.id = b.id WHERE b2.v = 2999`)
	after = db.ExecutionCounters()
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 2999 {
		t.Fatalf("join raw filter rows=%v", rs.Rows)
	}
	if after.RowsDecoded-before.RowsDecoded > 200 {
		t.Fatalf("join raw filter decoded too many rows: %d", after.RowsDecoded-before.RowsDecoded)
	}
}

func TestJoinTopKStreamingOuterSemanticsAndShape(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE jt_l (id BIGINT PRIMARY KEY, grp INT NOT NULL, v INT NOT NULL)`)
	testExec(t, db, `CREATE TABLE jt_r (id BIGINT PRIMARY KEY, lgrp INT NOT NULL, tag VARCHAR(8) NOT NULL)`)
	leftVals := make([]string, 0, 1000)
	for i := 1; i <= 1000; i++ {
		leftVals = append(leftVals, fmt.Sprintf("(%d,%d,%d)", i, i%50, i))
	}
	testExec(t, db, `INSERT INTO jt_l VALUES `+strings.Join(leftVals, ","))
	rightVals := make([]string, 0, 500)
	for i := 1; i <= 500; i++ {
		grp := i % 50
		tag := "miss"
		if grp%10 == 7 {
			tag = "hit"
		}
		rightVals = append(rightVals, fmt.Sprintf("(%d,%d,'%s')", i, grp, tag))
	}
	testExec(t, db, `INSERT INTO jt_r VALUES `+strings.Join(rightVals, ","))

	before := db.ExecutionCounters()
	rs := testQuery(t, db, `SELECT l.id, l.grp, r.tag FROM jt_l l JOIN jt_r r ON r.lgrp = l.grp WHERE l.grp = 7 AND r.tag = 'hit' AND r.id = 7 ORDER BY l.id DESC LIMIT 5`)
	after := db.ExecutionCounters()
	if after.TopKStreamed <= before.TopKStreamed {
		t.Fatalf("expected streaming join top-K path; before=%+v after=%+v", before, after)
	}
	got := make([]string, len(rs.Rows))
	for i, row := range rs.Rows {
		got[i] = fmt.Sprintf("%v:%v", row[0], row[2])
	}
	if strings.Join(got, ",") != "957:hit,907:hit,857:hit,807:hit,757:hit" {
		t.Fatalf("join top-K rows=%v", got)
	}
	if after.RowsDecoded-before.RowsDecoded > 150 {
		t.Fatalf("join top-K decoded %d rows, expected selective leaves only", after.RowsDecoded-before.RowsDecoded)
	}

	// LEFT JOIN: unmatched left rows keep NULL right values under top-K, and a
	// right-side null-rejecting WHERE predicate stays post-join.
	rs = testQuery(t, db, `SELECT l.id, r.tag FROM jt_l l LEFT JOIN jt_r r ON r.lgrp = l.grp AND r.tag = 'hit' WHERE l.grp = 1 ORDER BY l.id DESC LIMIT 3`)
	if len(rs.Rows) != 3 {
		t.Fatalf("left join top-K rows=%v", rs.Rows)
	}
	for _, row := range rs.Rows {
		if row[1] != nil {
			t.Fatalf("expected NULL right tag for unmatched left row: %v", rs.Rows)
		}
	}
	if asI64(t, rs.Rows[0][0]) != 951 {
		t.Fatalf("left join top-K order=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM jt_l l LEFT JOIN jt_r r ON r.lgrp = l.grp WHERE r.tag = 'hit' AND l.grp = 7`)
	if asI64(t, rs.Rows[0][0]) != 200 {
		t.Fatalf("left join post-join null-rejecting filter count=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT l.id, r.tag FROM jt_l l LEFT JOIN jt_r r ON r.lgrp = l.grp AND r.tag = 'hit' WHERE l.grp = 1 AND r.tag IS NULL ORDER BY l.id DESC LIMIT 2`)
	if len(rs.Rows) != 2 || rs.Rows[0][1] != nil {
		t.Fatalf("left join IS NULL predicate rows=%v", rs.Rows)
	}

	// DISTINCT + ORDER BY + LIMIT correctness via general path.
	rs = testQuery(t, db, `SELECT DISTINCT l.grp FROM jt_l l ORDER BY l.grp DESC LIMIT 3`)
	if len(rs.Rows) != 3 || asI64(t, rs.Rows[0][0]) != 49 || asI64(t, rs.Rows[2][0]) != 47 {
		t.Fatalf("distinct order limit rows=%v", rs.Rows)
	}
}
