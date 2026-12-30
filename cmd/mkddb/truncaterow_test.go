package main

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"world.local/playground/internal/mkddb"
)

func openTruncaterowCLIDB(t *testing.T) (*mkddb.DB, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "db")
	db, err := mkddb.OpenWithOptions(dir, mkddb.OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`CREATE TABLE items (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(16))`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO items (id, v) VALUES (2,'a'),(5,'b'),(9,'c')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM items WHERE id = 5`); err != nil {
		t.Fatalf("delete: %v", err)
	}
	return db, dir
}

func TestRunTruncateRowHumanJSONAndErrors(t *testing.T) {
	db, dir := openTruncaterowCLIDB(t)

	var buf bytes.Buffer
	if err := runTruncateRow(db, dir, "ITEMS", false, strings.NewReader(""), &buf, false); err != nil {
		t.Fatalf("human run: %v", err)
	}
	out := buf.String()
	for _, want := range []string{"items", "slots", "9 -> 2", "reclaimed=7", "rowid ids remapped", "compacted table items"} {
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q:\n%s", want, out)
		}
	}
	rs, err := db.Query(`SELECT id, v FROM items ORDER BY id`)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(rs.Rows) != 2 || rs.Rows[0][0] != int64(1) || rs.Rows[0][1] != "a" || rs.Rows[1][0] != int64(2) || rs.Rows[1][1] != "c" {
		t.Fatalf("rows after truncaterow: %v", rs.Rows)
	}

	// Already compact JSON report.
	buf.Reset()
	if err := runTruncateRow(db, dir, "items", true, strings.NewReader(""), &buf, false); err != nil {
		t.Fatalf("json run: %v", err)
	}
	var rep mkddb.TableCompactReport
	if err := json.Unmarshal(buf.Bytes(), &rep); err != nil {
		t.Fatalf("json decode: %v\n%s", err, buf.String())
	}
	if rep.Table != "items" || rep.Changed || rep.LiveRows != 2 || rep.SlotsBefore != 2 || rep.SlotsAfter != 2 {
		t.Fatalf("unexpected json report: %+v", rep)
	}

	// Errors.
	buf.Reset()
	if err := runTruncateRow(db, dir, "nope", false, strings.NewReader(""), &buf, false); err == nil ||
		!strings.Contains(err.Error(), "does not exist") || !strings.Contains(err.Error(), "items") {
		t.Fatalf("unknown table error = %v", err)
	}
	if err := runTruncateRow(db, dir, "", false, strings.NewReader(""), &buf, false); err == nil ||
		!strings.Contains(err.Error(), "--table") || !strings.Contains(err.Error(), "items") {
		t.Fatalf("missing table error = %v", err)
	}
	if err := runTruncateRow(db, dir, "", true, strings.NewReader(""), &buf, false); err == nil ||
		!strings.Contains(err.Error(), "--table") {
		t.Fatalf("missing json table error = %v", err)
	}
}

func TestRunTruncateRowInteractiveAndApplyDBOptions(t *testing.T) {
	db, dir := openTruncaterowCLIDB(t)
	if _, err := db.Exec(`CREATE TABLE second (id INT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8))`); err != nil {
		t.Fatalf("create second: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO second (v) VALUES ('x')`); err != nil {
		t.Fatalf("insert second: %v", err)
	}
	var buf bytes.Buffer
	// Sorted names: items (1), second (2). Choose items.
	if err := runTruncateRow(db, dir, "", false, strings.NewReader("1\n"), &buf, true); err != nil {
		t.Fatalf("interactive: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "Available tables") || !strings.Contains(out, "compacted table items") {
		t.Fatalf("interactive output:\n%s", out)
	}

	// CLI options applied through applyDBOptions.
	if _, err := db.Exec(`SET GLOBAL backfill_row = 0`); err != nil {
		t.Fatalf("reset backfill: %v", err)
	}
	on := true
	applyDBOptions(db, serveConfig{backfillRow: &on})
	if _, err := db.Exec(`INSERT INTO items (v) VALUES ('d')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM items WHERE id = 1`); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO items (v) VALUES ('e')`); err != nil {
		t.Fatalf("insert2: %v", err)
	}
	rs := mustQueryCLI(t, db, `SELECT id, v FROM items ORDER BY id`)
	if len(rs.Rows) != 3 || rs.Rows[0][0] != int64(1) || rs.Rows[0][1] != "e" {
		t.Fatalf("backfill option rows: %v", rs.Rows)
	}

	// truncaterow_on_compact option drives Compact.
	if _, err := db.Exec(`INSERT INTO second (id, v) VALUES (9,'z')`); err != nil {
		t.Fatalf("insert sparse second: %v", err)
	}
	compactFlag := true
	applyDBOptions(db, serveConfig{truncaterowOnCompact: &compactFlag})
	if err := db.Compact(false); err != nil {
		t.Fatalf("compact: %v", err)
	}
	rs = mustQueryCLI(t, db, `SELECT id, v FROM second ORDER BY id`)
	if len(rs.Rows) != 2 || rs.Rows[0][0] != int64(1) || rs.Rows[1][0] != int64(2) || rs.Rows[1][1] != "z" {
		t.Fatalf("compact rows: %v", rs.Rows)
	}
}

func mustQueryCLI(t *testing.T, db *mkddb.DB, sql string) *mkddb.ResultSet {
	t.Helper()
	rs, err := db.Query(sql)
	if err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	return rs
}
