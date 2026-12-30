package mkddb

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSparseUsedSlotBitmapSkipsEmptySlots(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()
	testExec(t, db, `CREATE TABLE sparse (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	testExec(t, db, `INSERT INTO sparse VALUES (50000, 7)`)

	tbl := db.tables["sparse"]
	if tbl == nil {
		t.Fatal("missing table")
	}
	fdbPath := filepath.Join(dir, "sparse.fdb")
	st, err := os.Stat(fdbPath)
	if err != nil {
		t.Fatal(err)
	}
	wantFdb := int64(HeaderSize) + 50000*int64(tbl.Schema.RowWidth)
	if st.Size() != wantFdb {
		t.Fatalf(".fdb size=%d want %d (fixed-width layout unchanged)", st.Size(), wantFdb)
	}
	ready, slots, used := tbl.usedBitmapStats()
	if !ready || slots != 50000 || used != 1 {
		t.Fatalf("used bitmap stats ready=%v slots=%d used=%d want ready true 50000 1", ready, slots, used)
	}

	before := db.perfSnapshotTableIO()["sparse"].RowsRead
	rs := testQuery(t, db, `SELECT COUNT(*) FROM sparse`)
	if asI64(t, cell(t, rs, 0, 0)) != 1 {
		t.Fatalf("count=%v want 1", rs.Rows)
	}
	after := db.perfSnapshotTableIO()["sparse"].RowsRead
	if after-before > 2 || after-before >= 1000 {
		t.Fatalf("sparse COUNT read %d slots (before %d after %d); expected bitmap to skip empty ranges", after-before, before, after)
	}

	before = db.perfSnapshotTableIO()["sparse"].RowsRead
	rs = testQuery(t, db, `SELECT id, v FROM sparse WHERE v = 7`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 50000 {
		t.Fatalf("sparse select rows=%v", rs.Rows)
	}
	after = db.perfSnapshotTableIO()["sparse"].RowsRead
	if after-before > 2 {
		t.Fatalf("sparse full scan read %d slots; expected only used slots", after-before)
	}

	// Deleted slots remain marked (conservative ever-used semantics), so the
	// MVCC visibility path can still reach historical rows.
	testExec(t, db, `DELETE FROM sparse WHERE id = 50000`)
	ready, _, used = tbl.usedBitmapStats()
	if !ready || used != 1 {
		t.Fatalf("used bitmap after delete ready=%v used=%d want 1", ready, used)
	}
	before = db.perfSnapshotTableIO()["sparse"].RowsRead
	rs = testQuery(t, db, `SELECT COUNT(*) FROM sparse WHERE v = 7`)
	if asI64(t, cell(t, rs, 0, 0)) != 0 {
		t.Fatalf("count after delete=%v want 0", rs.Rows)
	}
	after = db.perfSnapshotTableIO()["sparse"].RowsRead
	if after-before > 2 {
		t.Fatalf("deleted-slot scan read %d slots; bitmap should still visit the one used slot", after-before)
	}

	// Persist and reopen: the sidecar loads without a rebuild scan.
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	closed = true
	usedPath := filepath.Join(dir, "sparse.used")
	data, err := os.ReadFile(usedPath)
	if err != nil {
		t.Fatalf("read .used: %v", err)
	}
	if string(data[0:8]) != usedMagic || binary.LittleEndian.Uint32(data[12:16])&usedFlagClean == 0 {
		t.Fatalf(".used header magic/flags invalid: %q flags=%d", data[0:8], binary.LittleEndian.Uint32(data[12:16]))
	}
	db2, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()
	ready, slots, used = db2.tables["sparse"].usedBitmapStats()
	if !ready || slots != 50000 || used != 1 {
		t.Fatalf("reopened used bitmap ready=%v slots=%d used=%d", ready, slots, used)
	}
	// Reuse the slot via backfill and verify the bitmap stays consistent.
	testExec(t, db2, `SET GLOBAL backfill_row = 1`)
	testExec(t, db2, `INSERT INTO sparse (id, v) VALUES (50000, 8)`)
	if got := asI64(t, mustQueryOne(t, db2, `SELECT v FROM sparse WHERE id = 50000`)); got != 8 {
		t.Fatalf("backfilled value=%d want 8", got)
	}
}

func TestUsedBitmapMVCCRollbackAndSnapshotVisibility(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE used_mvcc (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO used_mvcc VALUES (1, 10), (2, 20), (3, 30)`)
	v0 := db.SnapshotVersion()
	snap := db.SnapshotView(v0)
	defer snap.ReleaseSnapshot()

	testExec(t, db, `DELETE FROM used_mvcc WHERE id = 1`)
	// Snapshot before the delete must still see the deleted row through the
	// conservative used bitmap + history pre-image path.
	rs, err := snap.Query(`SELECT id, v FROM used_mvcc ORDER BY id`)
	if err != nil {
		t.Fatalf("snapshot query: %v", err)
	}
	if len(rs.Rows) != 3 {
		t.Fatalf("snapshot rows=%v want 3 (deleted row visible)", rs.Rows)
	}
	// Latest view sees only live rows, yet all three slots remain marked used.
	rs = testQuery(t, db, `SELECT id, v FROM used_mvcc ORDER BY id`)
	if len(rs.Rows) != 2 {
		t.Fatalf("latest rows=%v want 2", rs.Rows)
	}
	ready, _, used := db.tables["used_mvcc"].usedBitmapStats()
	if !ready || used != 3 {
		t.Fatalf("used=%d ready=%v want 3", used, ready)
	}

	// Explicit transaction rollback restores deleted rows and the bitmap keeps
	// the slot marked (never cleared by delete/undo).
	if err := db.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`DELETE FROM used_mvcc WHERE id = 2`); err != nil {
		t.Fatalf("tx delete: %v", err)
	}
	// Inside the transaction the delete is visible only to this session.
	rs = testQuery(t, db, `SELECT id FROM used_mvcc ORDER BY id`)
	if len(rs.Rows) != 1 {
		t.Fatalf("in-tx rows=%v want 1", rs.Rows)
	}
	if err := db.RollbackTransaction(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	rs = testQuery(t, db, `SELECT id, v FROM used_mvcc ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 2 || asI64(t, rs.Rows[1][0]) != 3 {
		t.Fatalf("after rollback rows=%v want [(2,20),(3,30)]", rs.Rows)
	}
	ready, _, used = db.tables["used_mvcc"].usedBitmapStats()
	if !ready || used != 3 {
		t.Fatalf("used after rollback=%d ready=%v want 3", used, ready)
	}

	// Savepoint rollback within a transaction also preserves rows and bitmap.
	if err := db.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`SAVEPOINT sp1`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`DELETE FROM used_mvcc WHERE id = 3`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`ROLLBACK TO SAVEPOINT sp1`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE used_mvcc SET v = 21 WHERE id = 2`); err != nil {
		t.Fatal(err)
	}
	if err := db.CommitTransaction(); err != nil {
		t.Fatal(err)
	}
	rs = testQuery(t, db, `SELECT id, v FROM used_mvcc ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][1]) != 21 || asI64(t, rs.Rows[1][0]) != 3 {
		t.Fatalf("after savepoint rollback+commit rows=%v", rs.Rows)
	}
}

func TestUsedBitmapRebuildOnMissingStaleAndTruncate(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	testExec(t, db, `CREATE TABLE rb (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO rb VALUES (1, 10), (200, 20)`)
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	usedPath := filepath.Join(dir, "rb.used")

	// Missing .used -> lazy rebuild on first scan.
	if err := os.Remove(usedPath); err != nil {
		t.Fatalf("remove used: %v", err)
	}
	db2, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	ready, _, _ := db2.tables["rb"].usedBitmapStats()
	if ready {
		t.Fatal("expected missing .used to require lazy rebuild")
	}
	rs := testQuery(t, db2, `SELECT COUNT(*) FROM rb`)
	if asI64(t, cell(t, rs, 0, 0)) != 2 {
		t.Fatalf("count after missing .used=%v", rs.Rows)
	}
	ready, slots, used := db2.tables["rb"].usedBitmapStats()
	if !ready || slots != 200 || used != 2 {
		t.Fatalf("rebuilt bitmap ready=%v slots=%d used=%d", ready, slots, used)
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("close2: %v", err)
	}

	// Corrupt .used -> lazy rebuild.
	if err := os.WriteFile(usedPath, []byte("not a valid used bitmap"), 0o644); err != nil {
		t.Fatal(err)
	}
	db3, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen3: %v", err)
	}
	rs = testQuery(t, db3, `SELECT COUNT(*) FROM rb WHERE v = 20`)
	if asI64(t, cell(t, rs, 0, 0)) != 1 {
		t.Fatalf("count after corrupt .used=%v", rs.Rows)
	}
	ready, _, used = db3.tables["rb"].usedBitmapStats()
	if !ready || used != 2 {
		t.Fatalf("corrupt rebuild ready=%v used=%d", ready, used)
	}
	sch, err := db3.TableSchema("rb")
	if err != nil {
		t.Fatal(err)
	}
	if err := db3.Close(); err != nil {
		t.Fatal(err)
	}

	// Valid file with wrong slot count -> lazy rebuild.
	badWords := make([]uint64, usedWordCount(199))
	if err := saveUsedBitmapFile(usedPath, 199, 1, badWords, sch.SchemaHash); err != nil {
		t.Fatal(err)
	}
	db4, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen4: %v", err)
	}
	ready, _, _ = db4.tables["rb"].usedBitmapStats()
	if ready {
		t.Fatal("expected slot-count mismatch to require rebuild")
	}
	rs = testQuery(t, db4, `SELECT COUNT(*) FROM rb`)
	if asI64(t, cell(t, rs, 0, 0)) != 2 {
		t.Fatalf("count after slot mismatch=%v", rs.Rows)
	}
	// TRUNCATEROW compacts slots and resets the bitmap; the next scan rebuilds
	// it for the dense table (2 live rows in 2 slots).
	if _, err := db4.TruncateRow("rb"); err != nil {
		t.Fatalf("truncaterow: %v", err)
	}
	rs = testQuery(t, db4, `SELECT id, v FROM rb ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 2 {
		t.Fatalf("rows after truncaterow=%v", rs.Rows)
	}
	ready, slots, used = db4.tables["rb"].usedBitmapStats()
	if !ready || slots != 2 || used != 2 {
		t.Fatalf("post-truncaterow bitmap ready=%v slots=%d used=%d", ready, slots, used)
	}
	if err := db4.Close(); err != nil {
		t.Fatal(err)
	}
	// The derived .used header must never introduce variable-length row files.
	fdbBytes, err := os.ReadFile(filepath.Join(dir, "rb.fdb"))
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(fdbBytes)) != int64(HeaderSize)+2*int64(sch.RowWidth) {
		t.Fatalf("rb.fdb size=%d want %d", len(fdbBytes), HeaderSize+2*sch.RowWidth)
	}
	if files, _ := filepath.Glob(filepath.Join(dir, "*.ovf")); len(files) != 0 {
		t.Fatalf("unexpected overflow sidecar files: %v", files)
	}
	if _, err := os.Stat(filepath.Join(dir, "rb.used")); err != nil {
		t.Fatalf("expected rb.used after close: %v", err)
	}
}

func TestUsedBitmapDenseTablesStillWork(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE dense_u (id BIGINT PRIMARY KEY, v INT)`)
	var vals []string
	for i := 1; i <= 200; i++ {
		vals = append(vals, fmt.Sprintf("(%d, %d)", i, i))
	}
	testExec(t, db, "INSERT INTO dense_u VALUES "+strings.Join(vals, ","))
	rs := testQuery(t, db, `SELECT COUNT(*) FROM dense_u WHERE v > 100`)
	if asI64(t, cell(t, rs, 0, 0)) != 100 {
		t.Fatalf("dense count=%v want 100", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM dense_u WHERE v = 200`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 200 {
		t.Fatalf("dense lookup rows=%v", rs.Rows)
	}
}
