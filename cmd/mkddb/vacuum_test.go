package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"world.local/playground/internal/mkddb"
)

func openVacuumCLIDB(t *testing.T) (*mkddb.DB, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "db")
	db, err := mkddb.OpenWithOptions(dir, mkddb.OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`CREATE TABLE wp1_vac (id BIGINT PRIMARY KEY, v INT NOT NULL)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO wp1_vac VALUES (1,10),(2,20),(3,30),(4,40),(5,50),(6,60)`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM wp1_vac WHERE id IN (2,4,6)`); err != nil {
		t.Fatalf("delete: %v", err)
	}
	return db, dir
}

func TestRunVacuumHumanJSONDoctorAndErrors(t *testing.T) {
	db, dir := openVacuumCLIDB(t)
	fdbPath := filepath.Join(dir, "wp1_vac.fdb")
	before, err := os.Stat(fdbPath)
	if err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	if err := runVacuum(db, dir, "WP1_VAC", false, &buf); err != nil {
		t.Fatalf("human vacuum: %v", err)
	}
	out := buf.String()
	for _, want := range []string{"wp1_vac", "reclaimed 3", "3 -> 0", "0 -> 3", "unchanged", ".fdb"} {
		if !strings.Contains(out, want) {
			t.Errorf("vacuum output missing %q:\n%s", want, out)
		}
	}
	after, err := os.Stat(fdbPath)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != before.Size() {
		t.Fatalf(".fdb size changed %d -> %d; vacuum must not change file size", before.Size(), after.Size())
	}
	rs := mustQueryCLI(t, db, `SELECT id, v FROM wp1_vac ORDER BY id`)
	if len(rs.Rows) != 3 {
		t.Fatalf("live rows=%v, want ids 1,3,5", rs.Rows)
	}
	for i, wantID := range []int64{1, 3, 5} {
		if rs.Rows[i][0] != wantID || rs.Rows[i][1] != wantID*10 {
			t.Fatalf("row %d = %v, want id %d", i, rs.Rows[i], wantID)
		}
	}
	stats, err := db.TableSlotStats("wp1_vac")
	if err != nil {
		t.Fatal(err)
	}
	if stats.Deleted != 0 || stats.Empty != 3 || stats.Live != 3 || stats.Slots != 6 {
		t.Fatalf("slot stats after vacuum = %+v", stats)
	}
	if err := runDoctor(db, dir, false); err != nil {
		t.Fatalf("doctor after vacuum: %v", err)
	}
	if err := checkHistoryFileForCLI(db, "wp1_vac"); err != nil {
		t.Fatalf("history check after vacuum: %v", err)
	}

	buf.Reset()
	if err := runVacuum(db, dir, "wp1_vac", true, &buf); err != nil {
		t.Fatalf("json vacuum: %v", err)
	}
	var rep vacuumReport
	if err := json.Unmarshal(buf.Bytes(), &rep); err != nil {
		t.Fatalf("json decode: %v\n%s", err, buf.String())
	}
	if len(rep.Tables) != 1 || rep.Tables[0].Table != "wp1_vac" || rep.ReclaimedSlots != 0 || !rep.FDBSizesUnchanged {
		t.Fatalf("unexpected json report: %+v", rep)
	}
	t0 := rep.Tables[0]
	if t0.FDBSizeBefore != after.Size() || t0.FDBSizeAfter != after.Size() || !t0.FDBSizeUnchanged {
		t.Fatalf("json .fdb report = %+v, want unchanged at %d", t0, after.Size())
	}

	buf.Reset()
	if err := runVacuum(db, dir, "missing", false, &buf); err == nil ||
		!strings.Contains(err.Error(), "does not exist") || !strings.Contains(err.Error(), "wp1_vac") {
		t.Fatalf("unknown table error = %v", err)
	}
	if handled, _, err := vacuumTombstonesSQL(db, "VACUUM TOMBSTONES TABLE a b"); !handled || err == nil {
		t.Fatalf("invalid SQL handled=%v err=%v, want handled error", handled, err)
	}
}

func TestVacuumSQLAndAllTables(t *testing.T) {
	db, dir := openVacuumCLIDB(t)
	if _, err := db.Exec(`CREATE TABLE wp1_vac2 (id BIGINT PRIMARY KEY, v INT NOT NULL)`); err != nil {
		t.Fatalf("create second: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO wp1_vac2 VALUES (1,1),(2,2),(3,3),(4,4)`); err != nil {
		t.Fatalf("insert second: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM wp1_vac2 WHERE id IN (2,4)`); err != nil {
		t.Fatalf("delete second: %v", err)
	}
	handled, msg, err := vacuumTombstonesSQL(db, "VACUUM TOMBSTONES TABLE wp1_vac2;")
	if !handled || err != nil {
		t.Fatalf("sql handled=%v err=%v", handled, err)
	}
	for _, want := range []string{"wp1_vac2", "vacuumed 2 tombstone", ".fdb size", "unchanged"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("sql message missing %q: %s", want, msg)
		}
	}
	rs := mustQueryCLI(t, db, `SELECT id FROM wp1_vac2 ORDER BY id`)
	if len(rs.Rows) != 2 || rs.Rows[0][0] != int64(1) || rs.Rows[1][0] != int64(3) {
		t.Fatalf("wp1_vac2 rows after SQL vacuum = %v", rs.Rows)
	}

	// runSQL dispatches VACUUM TOMBSTONES through the CLI SQL path.
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdout
	os.Stdout = w
	err = runSQL(db, "VACUUM TOMBSTONES TABLE wp1_vac", false)
	_ = w.Close()
	os.Stdout = old
	out, _ := io.ReadAll(r)
	if err != nil {
		t.Fatalf("runSQL vacuum: %v", err)
	}
	if !strings.Contains(string(out), "vacuumed 3 tombstone slot(s) from table wp1_vac") {
		t.Fatalf("runSQL vacuum output = %q", string(out))
	}

	// SQL vacuum all tables (no TABLE token) removes remaining tombstones.
	if _, err := db.Exec(`DELETE FROM wp1_vac WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	handled, msg, err = vacuumTombstonesSQL(db, "VACUUM TOMBSTONES")
	if !handled || err != nil {
		t.Fatalf("all-tables sql handled=%v err=%v", handled, err)
	}
	if !strings.Contains(msg, "across 2 table(s)") || !strings.Contains(msg, "vacuumed 1 tombstone") {
		t.Fatalf("all-tables sql message = %s", msg)
	}
	if stats, _ := db.TableSlotStats("wp1_vac"); stats.Deleted != 0 {
		t.Fatalf("wp1_vac stats after all-table vacuum = %+v", stats)
	}
	if err := runDoctor(db, dir, true); err != nil {
		t.Fatalf("doctor after SQL vacuum: %v", err)
	}
}

// checkHistoryFileForCLI validates an optional history sidecar after vacuum.
func checkHistoryFileForCLI(db *mkddb.DB, table string) error {
	sch, err := db.TableSchema(table)
	if err != nil {
		return err
	}
	_, _, hist := mkddb.TableFilePaths(db.Dir(), sch)
	if _, err := os.Stat(hist); os.IsNotExist(err) {
		return nil
	}
	return checkHistorySidecar(hist, sch)
}
