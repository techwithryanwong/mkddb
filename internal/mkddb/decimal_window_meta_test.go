package mkddb

import (
	"fmt"
	"testing"
)

func TestDecimalDivisionScaleBeforeRound(t *testing.T) {
	db := testDB(t)
	if got := fmt.Sprint(mustQueryOne(t, db, `SELECT ROUND(100.0 * 3360 / 116465, 2)`)); got != "2.88" {
		t.Fatalf("ROUND division got=%s want 2.88", got)
	}
	if got := fmt.Sprint(mustQueryOne(t, db, `SELECT ROUND(100.0 * 3311 / 115154, 2)`)); got != "2.88" {
		t.Fatalf("ROUND division 2 got=%s want 2.88", got)
	}
	if got := fmt.Sprint(mustQueryOne(t, db, `SELECT ROUND(100.0 * 3386 / 114198, 2)`)); got != "2.97" {
		t.Fatalf("ROUND division 3 got=%s want 2.97", got)
	}
}

func TestWindowValueFunctionColumnMetaType(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE wmeta (id BIGINT PRIMARY KEY, dt DATETIME NOT NULL)`)
	testExec(t, db, `INSERT INTO wmeta VALUES (1,'2026-12-20 10:00:00'),(2,'2026-12-20 11:00:00')`)
	rs := testQuery(t, db, `SELECT id, LAG(dt) OVER (ORDER BY id) AS prev_dt, LEAD(dt) OVER (ORDER BY id) AS next_dt FROM wmeta ORDER BY id`)
	if len(rs.Rows) != 2 {
		t.Fatalf("rows=%v", rs.Rows)
	}
	if len(rs.ColMeta) != 3 || !rs.ColMeta[1].HasType || rs.ColMeta[1].Type.Kind != TypeDateTime ||
		!rs.ColMeta[2].HasType || rs.ColMeta[2].Type.Kind != TypeDateTime {
		t.Fatalf("window column meta=%+v", rs.ColMeta)
	}
}
