package mkddb

import (
	"fmt"
	"testing"
)

func TestDecimalLiteralArithmeticAndRoundUpdate(t *testing.T) {
	db := testDB(t)
	if got := mustQueryOne(t, db, `SELECT ROUND(1234 * 0.60)`); fmt.Sprint(got) != "740" {
		t.Fatalf("ROUND(1234*0.60)=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT ROUND(1999 * 0.60)`); fmt.Sprint(got) != "1199" {
		t.Fatalf("ROUND(1999*0.60)=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT ROUND(1299 * 1.05)`); fmt.Sprint(got) != "1364" {
		t.Fatalf("ROUND(1299*1.05)=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT 1234 * 0.6 = 740.4`); fmt.Sprint(got) != "true" {
		t.Fatalf("decimal mul equality=%v", got)
	}
	testExec(t, db, `CREATE TABLE ar_t (id BIGINT PRIMARY KEY, price INT NOT NULL, cost INT NOT NULL)`)
	testExec(t, db, `INSERT INTO ar_t VALUES (1, 1999, 0)`)
	testExec(t, db, `UPDATE ar_t SET cost = ROUND(price * 0.60), price = ROUND(price * 1.05) WHERE id = 1`)
	rs := testQuery(t, db, `SELECT price, cost FROM ar_t WHERE id = 1`)
	if asI64(t, rs.Rows[0][0]) != 2099 || asI64(t, rs.Rows[0][1]) != 1199 {
		t.Fatalf("arithmetic update row=%v", rs.Rows)
	}
}

func TestAutoIncrementGapsReplaceAndUpsert(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ai_t (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT NOT NULL, UNIQUE KEY uq_ai_v (v))`)
	for _, v := range []int{1, 2, 3} {
		testExec(t, db, `INSERT INTO ai_t(v) VALUES (?)`, v)
	}
	res := testExec(t, db, `INSERT IGNORE INTO ai_t(v) VALUES (2)`)
	if res.RowsAffected != 0 {
		t.Fatalf("insert ignore affected=%d", res.RowsAffected)
	}
	testExec(t, db, `INSERT INTO ai_t(v) VALUES (4)`)
	testExec(t, db, `INSERT INTO ai_t(v) VALUES (2) ON DUPLICATE KEY UPDATE v = v`)
	testExec(t, db, `INSERT INTO ai_t(v) VALUES (5)`)
	res = testExec(t, db, `REPLACE INTO ai_t(v) VALUES (3)`)
	if res.RowsAffected != 2 {
		t.Fatalf("replace affected=%d want 2", res.RowsAffected)
	}
	testExec(t, db, `INSERT INTO ai_t(v) VALUES (6)`)
	rs := testQuery(t, db, `SELECT id, v FROM ai_t ORDER BY id`)
	want := [][2]int64{{1, 1}, {2, 2}, {5, 4}, {7, 5}, {8, 3}, {9, 6}}
	if len(rs.Rows) != len(want) {
		t.Fatalf("auto gap rows=%v", rs.Rows)
	}
	for i, w := range want {
		if asI64(t, rs.Rows[i][0]) != w[0] || asI64(t, rs.Rows[i][1]) != w[1] {
			t.Fatalf("auto gap row %d=%v want %v (all=%v)", i, rs.Rows[i], w, rs.Rows)
		}
	}
}

func TestAutoIncrementMultiRowAndSelectBlocks(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ai_block (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT NOT NULL, UNIQUE KEY uq_ab_v (v))`)
	testExec(t, db, `INSERT INTO ai_block(v) VALUES (1),(2),(3)`)
	// INSERT IGNORE reserves a 2-value block; accepted row takes first ID, gap trails.
	testExec(t, db, `INSERT IGNORE INTO ai_block(v) VALUES (2),(4)`)
	testExec(t, db, `INSERT INTO ai_block(v) VALUES (5)`) // id 6
	rs := testQuery(t, db, `SELECT id, v FROM ai_block ORDER BY id`)
	want := [][2]int64{{1, 1}, {2, 2}, {3, 3}, {4, 4}, {6, 5}}
	if len(rs.Rows) != len(want) {
		t.Fatalf("ignore block rows=%v", rs.Rows)
	}
	for i, w := range want {
		if asI64(t, rs.Rows[i][0]) != w[0] || asI64(t, rs.Rows[i][1]) != w[1] {
			t.Fatalf("ignore block row %d=%v want %v", i, rs.Rows[i], w)
		}
	}
	// Two-row INSERT ... SELECT reserves 3 IDs (1,3,7,15... bulk growth).
	testExec(t, db, `INSERT INTO ai_block(v) SELECT 7 UNION ALL SELECT 8`)
	testExec(t, db, `INSERT INTO ai_block(v) VALUES (9)`)
	rs = testQuery(t, db, `SELECT id, v FROM ai_block WHERE v IN (7,8,9) ORDER BY id`)
	if len(rs.Rows) != 3 || asI64(t, rs.Rows[0][0]) != 7 || asI64(t, rs.Rows[1][0]) != 8 || asI64(t, rs.Rows[2][0]) != 10 {
		t.Fatalf("select block rows=%v", rs.Rows)
	}
}
