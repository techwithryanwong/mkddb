package mkddb

import (
	"os"
	"path/filepath"
	"testing"
)

func TestVacuumTombstonesKeepsRowIDs(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE wp1_vac (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	for i := 1; i <= 6; i++ {
		mustExec(t, db, `INSERT INTO wp1_vac VALUES (?, ?)`, i, i*10)
	}
	tbl := db.tables["wp1_vac"]
	slotsBefore := tbl.SlotCount()
	fdbBefore, err := os.Stat(filepath.Join(dir, "wp1_vac.fdb"))
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `DELETE FROM wp1_vac WHERE id IN (2, 4, 6)`)
	vacuumed, err := db.VacuumTombstones("wp1_vac")
	if err != nil {
		t.Fatalf("vacuum: %v", err)
	}
	if vacuumed != 3 {
		t.Fatalf("vacuumed=%d, want 3", vacuumed)
	}
	if tbl.SlotCount() != slotsBefore {
		t.Fatalf("slot count changed %d -> %d; vacuum must not renumber slots", slotsBefore, tbl.SlotCount())
	}
	fdbAfter, err := os.Stat(filepath.Join(dir, "wp1_vac.fdb"))
	if err != nil {
		t.Fatal(err)
	}
	wantFDBSize := int64(HeaderSize) + int64(slotsBefore)*int64(tbl.Schema.RowWidth)
	if fdbAfter.Size() != fdbBefore.Size() || fdbAfter.Size() != wantFDBSize {
		t.Fatalf(".fdb size changed or violates fixed-row math: before=%d after=%d want=%d", fdbBefore.Size(), fdbAfter.Size(), wantFDBSize)
	}
	rs := mustQuery(t, db, `SELECT id, v FROM wp1_vac ORDER BY id`)
	if len(rs.Rows) != 3 {
		t.Fatalf("live rows=%v, want ids 1,3,5", rs.Rows)
	}
	for i, wantID := range []int64{1, 3, 5} {
		if asI64(t, rs.Rows[i][0]) != wantID || asI64(t, rs.Rows[i][1]) != wantID*10 {
			t.Fatalf("row %d = %v, want id %d", i, rs.Rows[i], wantID)
		}
	}
	stats := tbl.SlotStats()
	if stats.Deleted != 0 || stats.Empty != 3 || stats.Live != 3 {
		t.Fatalf("slot stats after vacuum = %+v, want live=3 empty=3 deleted=0", stats)
	}
	again, err := db.VacuumTombstones("wp1_vac")
	if err != nil || again != 0 {
		t.Fatalf("second vacuum = %d, %v; want 0,nil", again, err)
	}
	if st, err := os.Stat(filepath.Join(dir, "wp1_vac.used")); err != nil || st.Size() == 0 {
		t.Fatalf(".used sidecar missing after vacuum: st=%v err=%v", st, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	ready, slots, used := db2.tables["wp1_vac"].usedBitmapStats()
	if !ready || slots != 6 || used != 6 {
		t.Fatalf("reopened used bitmap ready=%v slots=%d used=%d, want true 6 6", ready, slots, used)
	}
	if got := mustQueryOne(t, db2, `SELECT v FROM wp1_vac WHERE id = 3`); got != int64(30) {
		t.Fatalf("row 3 after reopen v=%v want 30", got)
	}
}

func TestVacuumTombstonesWithActiveSnapshot(t *testing.T) {
	db := testDB(t)
	mustExec(t, db, `CREATE TABLE wp1_vacsnap (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	mustExec(t, db, `INSERT INTO wp1_vacsnap VALUES (1, 10), (2, 20)`)
	v0 := db.SnapshotVersion()
	snap := db.SnapshotView(v0)
	defer snap.ReleaseSnapshot()
	mustExec(t, db, `DELETE FROM wp1_vacsnap WHERE id = 1`)
	vacuumed, err := db.VacuumTombstones("wp1_vacsnap")
	if err != nil {
		t.Fatalf("vacuum with active snapshot: %v", err)
	}
	if vacuumed != 0 {
		t.Fatalf("vacuumed=%d with active snapshot needing pre-image, want 0", vacuumed)
	}
	rs, err := snap.Query(`SELECT id, v FROM wp1_vacsnap ORDER BY id`)
	if err != nil || len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[0][1]) != 10 {
		t.Fatalf("active snapshot rows=%v err=%v", rs, err)
	}
	latest := mustQuery(t, db, `SELECT id FROM wp1_vacsnap ORDER BY id`)
	if len(latest.Rows) != 1 || asI64(t, latest.Rows[0][0]) != 2 {
		t.Fatalf("latest rows=%v want [2]", latest.Rows)
	}
	snap.ReleaseSnapshot()
	vacuumed, err = db.VacuumTombstones("wp1_vacsnap")
	if err != nil || vacuumed != 1 {
		t.Fatalf("vacuum after snapshot release = %d, %v; want 1,nil", vacuumed, err)
	}
	latest = mustQuery(t, db, `SELECT id FROM wp1_vacsnap ORDER BY id`)
	if len(latest.Rows) != 1 || asI64(t, latest.Rows[0][0]) != 2 {
		t.Fatalf("latest after vacuum rows=%v want [2]", latest.Rows)
	}
	if st := db.tables["wp1_vacsnap"].SlotStats(); st.Deleted != 0 || st.Empty < 1 {
		t.Fatalf("slot stats after vacuum = %+v, want no deleted tombstones", st)
	}
}

func TestVacuumTombstonesPreservesSnapshotPreImageAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE wp1_vacreopen (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	mustExec(t, db, `INSERT INTO wp1_vacreopen VALUES (1, 10), (2, 20), (3, 30)`)
	v0 := db.SnapshotVersion()
	snap := db.SnapshotView(v0)
	mustExec(t, db, `DELETE FROM wp1_vacreopen WHERE id = 2`)
	rs, err := snap.Query(`SELECT id, v FROM wp1_vacreopen ORDER BY id`)
	if err != nil || len(rs.Rows) != 3 {
		t.Fatalf("active snapshot before close rows=%v err=%v", rs, err)
	}
	schema, err := db.TableSchema("wp1_vacreopen")
	if err != nil {
		t.Fatal(err)
	}
	slotsBefore := db.tables["wp1_vacreopen"].SlotCount()
	vacuumed, err := db.VacuumTombstones("wp1_vacreopen")
	if err != nil || vacuumed != 0 {
		t.Fatalf("vacuum with active snapshot = %d, %v; want 0,nil", vacuumed, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := CheckHistoryFile(filepath.Join(dir, "wp1_vacreopen.hist"), schema); err != nil {
		t.Fatalf("history after close: %v", err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	view := db2.SnapshotView(v0)
	rs, err = view.Query(`SELECT id, v FROM wp1_vacreopen ORDER BY id`)
	if err != nil || len(rs.Rows) != 3 {
		t.Fatalf("snapshot view after restart rows=%v err=%v", rs, err)
	}
	fdbBefore, err := os.Stat(filepath.Join(dir, "wp1_vacreopen.fdb"))
	if err != nil {
		t.Fatal(err)
	}
	vacuumed, err = db2.VacuumTombstones("wp1_vacreopen")
	if err != nil || vacuumed != 0 {
		t.Fatalf("vacuum with active restart snapshot = %d, %v; want 0,nil", vacuumed, err)
	}
	latest := mustQuery(t, db2, `SELECT id FROM wp1_vacreopen ORDER BY id`)
	if len(latest.Rows) != 2 || asI64(t, latest.Rows[0][0]) != 1 || asI64(t, latest.Rows[1][0]) != 3 {
		t.Fatalf("latest rows with active snapshot = %v, want ids 1,3", latest.Rows)
	}
	view.ReleaseSnapshot()
	vacuumed, err = db2.VacuumTombstones("wp1_vacreopen")
	if err != nil || vacuumed != 1 {
		t.Fatalf("vacuum after snapshot release = %d, %v; want 1,nil", vacuumed, err)
	}
	fdbAfter, err := os.Stat(filepath.Join(dir, "wp1_vacreopen.fdb"))
	if err != nil {
		t.Fatal(err)
	}
	wantFDBSize := int64(HeaderSize) + int64(slotsBefore)*int64(schema.RowWidth)
	if fdbAfter.Size() != fdbBefore.Size() || fdbAfter.Size() != wantFDBSize {
		t.Fatalf(".fdb size changed by vacuum: before=%d after=%d want=%d", fdbBefore.Size(), fdbAfter.Size(), wantFDBSize)
	}
	latest = mustQuery(t, db2, `SELECT id FROM wp1_vacreopen ORDER BY id`)
	if len(latest.Rows) != 2 || asI64(t, latest.Rows[0][0]) != 1 || asI64(t, latest.Rows[1][0]) != 3 {
		t.Fatalf("latest rows after reopen+vacuum = %v, want ids 1,3", latest.Rows)
	}
}
