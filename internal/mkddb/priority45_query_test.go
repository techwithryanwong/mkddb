package mkddb

import (
	"strings"
	"testing"
)

// TestInsertPendingCompositeUniqueCache exercises the O(1) pending-key cache
// used by batched INSERT ... ON DUPLICATE KEY UPDATE / REPLACE statements.
// Q0546/Q0986 (INSERT ... SELECT ... ON DUPLICATE KEY UPDATE over a composite
// primary key) previously rescanned and re-encoded every pending row for each
// incoming row, allocating ~54MB for a 700-row statement.
func TestInsertPendingCompositeUniqueCache(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true, DisableBinlog: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE pairk (
		a BIGINT NOT NULL,
		d DATE NOT NULL,
		u INT NOT NULL,
		v INT NOT NULL,
		PRIMARY KEY (a, d),
		UNIQUE KEY uq_u (u)
	)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO pairk VALUES (1, '2026-12-20', 10, 100)`); err != nil {
		t.Fatal(err)
	}
	res, err := db.Exec(`INSERT INTO pairk VALUES
		(1, '2026-12-20', 10, 5),
		(2, '2026-12-20', 20, 6),
		(3, '2026-12-20', 30, 7)
		ON DUPLICATE KEY UPDATE v = v + 10`)
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsAffected != 4 { // one updated row counts 2, two inserted count 1 each
		t.Fatalf("rows affected=%d want 4", res.RowsAffected)
	}
	rs, err := db.Query(`SELECT a, v FROM pairk ORDER BY a`)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.Rows) != 3 || asI64(t, rs.Rows[0][1]) != 110 {
		t.Fatalf("rows after upsert=%v", rs.Rows)
	}

	// Duplicate keys inside the pending batch must still fail as duplicate
	// entry for the composite primary key.
	if _, err := db.Exec(`INSERT INTO pairk VALUES
		(4, '2026-12-20', 40, 1),
		(4, '2026-12-20', 41, 2)`); err == nil || !strings.Contains(err.Error(), "Duplicate entry") {
		t.Fatalf("pending composite duplicate error=%v", err)
	}
	// Duplicate single-column UNIQUE keys inside the pending batch too.
	if _, err := db.Exec(`INSERT INTO pairk VALUES
		(5, '2026-12-20', 50, 1),
		(6, '2026-12-20', 50, 2)`); err == nil || !strings.Contains(err.Error(), "Duplicate entry") {
		t.Fatalf("pending unique duplicate error=%v", err)
	}
	// INSERT IGNORE skips the pending duplicate without aborting the statement.
	res, err = db.Exec(`INSERT IGNORE INTO pairk VALUES
		(7, '2026-12-20', 70, 1),
		(8, '2026-12-20', 70, 2)`)
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsAffected != 1 {
		t.Fatalf("insert ignore affected=%d want 1", res.RowsAffected)
	}
	// Composite-primary-key multi-row INSERT ... SELECT path (the Q0546 shape):
	// source rows collide with an existing row and with each other.
	res, err = db.Exec(`INSERT INTO pairk (a, d, u, v)
		SELECT a, d, u + 1000, v + 1 FROM pairk
		ON DUPLICATE KEY UPDATE v = v + 1`)
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsAffected < 1 {
		t.Fatalf("insert-select rows affected=%d", res.RowsAffected)
	}
}
