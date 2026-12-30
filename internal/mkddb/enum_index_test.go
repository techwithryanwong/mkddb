package mkddb

import (
	"path/filepath"
	"testing"
)

func TestEnumAndSetIndexSemantics(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE e_probe (id INT PRIMARY KEY, v ENUM('b','a'), s SET('x','y','z'), KEY idx_v (v), KEY idx_s (s))`)
	testExec(t, db, `INSERT INTO e_probe VALUES (1,'b','z'),(2,'a','x'),(3,'b','x,z')`)

	// Order-by follows ENUM index order (b=1 before a=2), not label order.
	rs := testQuery(t, db, `SELECT id, v FROM e_probe ORDER BY v, id`)
	if len(rs.Rows) != 3 {
		t.Fatalf("rows=%v", rs.Rows)
	}
	wantIDs := []int64{1, 3, 2}
	wantLabels := []string{"b", "b", "a"}
	for i := range wantIDs {
		if id := asI64(t, rs.Rows[i][0]); id != wantIDs[i] {
			t.Fatalf("ORDER BY v row %d id=%d want %d (rows=%v)", i, id, wantIDs[i], rs.Rows)
		}
		if v := asText(rs.Rows[i][1]); v != wantLabels[i] {
			t.Fatalf("ORDER BY v row %d v=%q want %q", i, v, wantLabels[i])
		}
	}
	rs = testQuery(t, db, `SELECT id, v FROM e_probe ORDER BY v DESC, id`)
	if got := []int64{asI64(t, rs.Rows[0][0]), asI64(t, rs.Rows[1][0]), asI64(t, rs.Rows[2][0])}; got[0] != 2 || got[1] != 1 || got[2] != 3 {
		t.Fatalf("ORDER BY v DESC got %v", got)
	}
	rs = testQuery(t, db, `SELECT v FROM e_probe ORDER BY v LIMIT 2`)
	if asText(rs.Rows[0][0]) != "b" || asText(rs.Rows[1][0]) != "b" {
		t.Fatalf("ORDER BY v LIMIT got %v", rs.Rows)
	}

	// Numeric coercion: ENUM -> 1-based index, SET -> bitmask.
	rs = testQuery(t, db, `SELECT v+0, s+0, CAST(v AS SIGNED), CAST(s AS UNSIGNED), v, s FROM e_probe ORDER BY id`)
	wantNums := [][4]int64{{1, 4, 1, 4}, {2, 1, 2, 1}, {1, 5, 1, 5}}
	for i, want := range wantNums {
		row := rs.Rows[i]
		for c := 0; c < 4; c++ {
			if got := asI64(t, row[c]); got != want[c] {
				t.Fatalf("row %d col %d = %d want %d (row=%v)", i, c, got, want[c], row)
			}
		}
		if v := asText(row[4]); v != []string{"b", "a", "b"}[i] {
			t.Fatalf("row %d label v=%q", i, v)
		}
		if s := asText(row[5]); s != []string{"z", "x", "x,z"}[i] {
			t.Fatalf("row %d label s=%q", i, s)
		}
	}

	// Aggregates: SUM/AVG use index/bitmask values, MIN/MAX compare labels
	// (matching MySQL: MIN(v)=a, MAX(v)=b while ORDER BY v puts b first).
	rs = testQuery(t, db, `SELECT SUM(v), MIN(v), MAX(v), SUM(s) FROM e_probe`)
	if asI64(t, rs.Rows[0][0]) != 4 || asText(rs.Rows[0][1]) != "a" || asText(rs.Rows[0][2]) != "b" || asI64(t, rs.Rows[0][3]) != 10 {
		t.Fatalf("aggregates row=%v", rs.Rows[0])
	}
	rs = testQuery(t, db, `SELECT AVG(v) FROM e_probe`)
	if f, ok := floatSQL(rs.Rows[0][0]); !ok || f < 1.33 || f > 1.34 {
		t.Fatalf("AVG(v)=%v", rs.Rows[0][0])
	}

	// GROUP BY ordering and SET bitmask ordering.
	rs = testQuery(t, db, `SELECT v, COUNT(*) FROM e_probe GROUP BY v ORDER BY v`)
	if len(rs.Rows) != 2 || asText(rs.Rows[0][0]) != "b" || asI64(t, rs.Rows[0][1]) != 2 || asText(rs.Rows[1][0]) != "a" {
		t.Fatalf("GROUP BY v rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT s FROM e_probe ORDER BY s`)
	if asText(rs.Rows[0][0]) != "x" || asText(rs.Rows[1][0]) != "z" || asText(rs.Rows[2][0]) != "x,z" {
		t.Fatalf("ORDER BY s rows=%v", rs.Rows)
	}

	// Comparison with numeric literals uses enum index / set bitmask; strings
	// compare by label.
	rs = testQuery(t, db, `SELECT id FROM e_probe WHERE v = 1 ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 3 {
		t.Fatalf("WHERE v = 1 rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM e_probe WHERE v = 'a'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("WHERE v = 'a' rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM e_probe WHERE v + 0 = 2`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("WHERE v + 0 = 2 rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM e_probe WHERE s + 0 = 5`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 3 {
		t.Fatalf("WHERE s + 0 = 5 rows=%v", rs.Rows)
	}
}

func TestEnumSecondaryIndexAndPersistence(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "enum-idx.db")
	open := func() *DB {
		db, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open()
	testExec(t, db, `CREATE TABLE e_idx (id INT PRIMARY KEY, v ENUM('b','a'), KEY idx_v (v))`)
	testExec(t, db, `INSERT INTO e_idx VALUES (1,'b'),(2,'a'),(3,'b')`)
	check := func(db *DB) {
		rs := testQuery(t, db, `SELECT id, v FROM e_idx ORDER BY v, id`)
		if len(rs.Rows) != 3 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 3 || asI64(t, rs.Rows[2][0]) != 2 {
			t.Fatalf("index ORDER BY v rows=%v", rs.Rows)
		}
		rs = testQuery(t, db, `SELECT v FROM e_idx ORDER BY v LIMIT 4`)
		if len(rs.Rows) != 3 || asText(rs.Rows[0][0]) != "b" || asText(rs.Rows[2][0]) != "a" {
			t.Fatalf("index ORDER BY v projection rows=%v", rs.Rows)
		}
		rs = testQuery(t, db, `SELECT id FROM e_idx WHERE v >= 2 ORDER BY id`)
		if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 2 {
			t.Fatalf("index range v>=2 rows=%v", rs.Rows)
		}
		rs = testQuery(t, db, `SELECT id FROM e_idx WHERE v = 1 ORDER BY id`)
		if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 3 {
			t.Fatalf("index eq v=1 rows=%v", rs.Rows)
		}
		// String ordering comparisons use labels (b > a) even with an ENUM index.
		rs = testQuery(t, db, `SELECT id FROM e_idx WHERE v > 'a' ORDER BY id`)
		if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 3 {
			t.Fatalf("string range v>'a' rows=%v", rs.Rows)
		}
	}
	check(db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2 := open()
	defer db2.Close()
	check(db2)
}
