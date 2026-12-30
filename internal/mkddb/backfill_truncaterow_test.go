package mkddb

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func openBackfillTestDB(t *testing.T) (*DB, string) {
	t.Helper()
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, dir
}

func fdbFileSize(t *testing.T, dir, table string) int64 {
	t.Helper()
	st, err := os.Stat(filepath.Join(dir, table+".fdb"))
	if err != nil {
		t.Fatalf("stat %s.fdb: %v", table, err)
	}
	return st.Size()
}

func checkFDBMatchesSchema(t *testing.T, db *DB, dir, table string, wantSlots uint64) {
	t.Helper()
	sch, err := db.TableSchema(table)
	if err != nil {
		t.Fatalf("schema %s: %v", table, err)
	}
	data, err := os.ReadFile(filepath.Join(dir, table+".fdb"))
	if err != nil {
		t.Fatalf("read %s.fdb: %v", table, err)
	}
	if len(data) != HeaderSize+int(wantSlots)*sch.RowWidth {
		t.Fatalf("%s.fdb size %d want 4096 + %d*%d = %d", table, len(data), wantSlots, sch.RowWidth, HeaderSize+int(wantSlots)*sch.RowWidth)
	}
	if string(data[:8]) != fileMagic {
		t.Fatalf("%s.fdb bad magic %q", table, string(data[:8]))
	}
}

func TestBackfillRowGlobalAndTableOptions(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Default OFF preserves append behavior.
	testExec(t, db, `CREATE TABLE append_t (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8))`)
	testExec(t, db, `INSERT INTO append_t (v) VALUES ('a'),('b'),('c')`)
	testExec(t, db, `DELETE FROM append_t WHERE id = 2`)
	testExec(t, db, `INSERT INTO append_t (v) VALUES ('d')`)
	rs := testQuery(t, db, `SELECT id FROM append_t ORDER BY id`)
	if len(rs.Rows) != 3 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 3 || asI64(t, rs.Rows[2][0]) != 4 {
		t.Fatalf("default append ids: %v", rs.Rows)
	}
	checkFDBMatchesSchema(t, db, dir, "append_t", 4)

	// Global setting.
	testExec(t, db, `SET GLOBAL backfill_row = 1`)
	if !db.BackfillRowGlobalEnabled() {
		t.Fatal("backfill_row global not enabled")
	}
	if v, ok := db.serverVarValue("global.backfill_row"); !ok || asIntVal(v) != 1 {
		t.Fatalf("@@global.backfill_row = %v ok=%v", v, ok)
	}
	sv := testQuery(t, db, `SHOW VARIABLES LIKE 'backfill_row'`)
	if len(sv.Rows) != 1 || sv.Rows[0][1] != "ON" {
		t.Fatalf("SHOW VARIABLES backfill_row = %v", sv.Rows)
	}

	// Delete then auto-insert reuses the lowest free slot/id and does not grow.
	testExec(t, db, `CREATE TABLE t2 (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8))`)
	testExec(t, db, `INSERT INTO t2 (v) VALUES ('a'),('b'),('c')`)
	testExec(t, db, `DELETE FROM t2 WHERE id = 2`)
	testExec(t, db, `INSERT INTO t2 (v) VALUES ('d')`)
	rs = testQuery(t, db, `SELECT id, v FROM t2 ORDER BY id`)
	want := [][]any{{int64(1), "a"}, {int64(2), "d"}, {int64(3), "c"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("backfill reuse rows = %v want %v", rs.Rows, want)
	}
	checkFDBMatchesSchema(t, db, dir, "t2", 3)

	// Sparse explicit IDs create empty holes; auto inserts fill the lowest gaps.
	testExec(t, db, `CREATE TABLE t3 (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8))`)
	testExec(t, db, `INSERT INTO t3 (id, v) VALUES (2,'a'),(5,'b')`)
	checkFDBMatchesSchema(t, db, dir, "t3", 5)
	testExec(t, db, `INSERT INTO t3 (v) VALUES ('c')`) // id 1
	testExec(t, db, `INSERT INTO t3 (v) VALUES ('d')`) // id 3
	testExec(t, db, `INSERT INTO t3 (v) VALUES ('e')`) // id 4
	testExec(t, db, `INSERT INTO t3 (v) VALUES ('f')`) // id 6 (append)
	rs = testQuery(t, db, `SELECT id FROM t3 ORDER BY id`)
	for i, r := range rs.Rows {
		if asI64(t, r[0]) != int64(i+1) {
			t.Fatalf("t3 ids after gap backfill = %v", rs.Rows)
		}
	}
	checkFDBMatchesSchema(t, db, dir, "t3", 6)

	// Per-table override OFF overrides global ON.
	testExec(t, db, `CREATE TABLE t_no (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8)) BACKFILL_ROW=0`)
	testExec(t, db, `INSERT INTO t_no (v) VALUES ('a'),('b')`)
	testExec(t, db, `DELETE FROM t_no WHERE id = 1`)
	testExec(t, db, `INSERT INTO t_no (v) VALUES ('c')`)
	rs = testQuery(t, db, `SELECT id FROM t_no ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[1][0]) != 3 {
		t.Fatalf("override OFF ids = %v", rs.Rows)
	}
	ct := testQuery(t, db, `SHOW CREATE TABLE t_no`)
	if !strings.Contains(fmt.Sprint(ct.Rows[0][1]), "BACKFILL_ROW=0") {
		t.Fatalf("SHOW CREATE missing BACKFILL_ROW=0: %v", ct.Rows[0][1])
	}
	// ALTER TABLE toggles override on; next insert reuses slot 0 (id 1).
	testExec(t, db, `ALTER TABLE t_no BACKFILL_ROW=1`)
	testExec(t, db, `INSERT INTO t_no (v) VALUES ('d')`)
	rs = testQuery(t, db, `SELECT id FROM t_no ORDER BY id`)
	if len(rs.Rows) != 3 || asI64(t, rs.Rows[0][0]) != 1 {
		t.Fatalf("override ON ids = %v", rs.Rows)
	}
	// ALTER TABLE DEFAULT clears override; show create omits option.
	testExec(t, db, `ALTER TABLE t_no BACKFILL_ROW=DEFAULT`)
	ct = testQuery(t, db, `SHOW CREATE TABLE t_no`)
	if strings.Contains(fmt.Sprint(ct.Rows[0][1]), "BACKFILL_ROW") {
		t.Fatalf("SHOW CREATE kept cleared BACKFILL_ROW: %v", ct.Rows[0][1])
	}

	// Global OFF with per-table override ON.
	testExec(t, db, `SET GLOBAL backfill_row = 0`)
	testExec(t, db, `CREATE TABLE t_yes (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8)) BACKFILL_ROW=1`)
	testExec(t, db, `INSERT INTO t_yes (v) VALUES ('a'),('b'),('c')`)
	testExec(t, db, `DELETE FROM t_yes WHERE id = 2`)
	testExec(t, db, `INSERT INTO t_yes (v) VALUES ('d')`)
	rs = testQuery(t, db, `SELECT id, v FROM t_yes ORDER BY id`)
	want = [][]any{{int64(1), "a"}, {int64(2), "d"}, {int64(3), "c"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("table override ON rows = %v", rs.Rows)
	}
	override, effective, global, err := db.TableBackfillRowInfo("t_yes")
	if err != nil || override == nil || !*override || !effective || global {
		t.Fatalf("TableBackfillRowInfo = override=%v effective=%v global=%v err=%v", override, effective, global, err)
	}
	stats, err := db.TableSlotStats("t_yes")
	if err != nil || stats.Slots != 3 || stats.Live != 3 || stats.Free != 0 {
		t.Fatalf("TableSlotStats = %+v err=%v", stats, err)
	}

	// Persisted cursor survives close/reopen (slot 0 live, slot 1 deleted).
	testExec(t, db, `DELETE FROM t_yes WHERE id = 2`)
	if cur := db.tables["t_yes"].freeCursorHint(); cur != 1 {
		t.Fatalf("free cursor hint = %d want 1", cur)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	db2, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()
	if cur := db2.tables["t_yes"].freeCursorHint(); cur != 1 {
		t.Fatalf("reloaded free cursor = %d want 1", cur)
	}
	testExec(t, db2, `INSERT INTO t_yes (v) VALUES ('e')`)
	rs = testQuery(t, db2, `SELECT id, v FROM t_yes ORDER BY id`)
	want = [][]any{{int64(1), "a"}, {int64(2), "e"}, {int64(3), "c"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("reopen backfill rows = %v", rs.Rows)
	}

	// PERSIST survives a fresh open.
	testExec(t, db2, `SET PERSIST backfill_row = 1`)
	if err := db2.Close(); err != nil {
		t.Fatalf("close2: %v", err)
	}
	db3, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen2: %v", err)
	}
	defer func() { _ = db3.Close() }()
	if !db3.BackfillRowGlobalEnabled() {
		t.Fatal("persisted backfill_row not loaded")
	}
	if _, err := os.Stat(filepath.Join(dir, "mysqld-auto.json")); err != nil {
		t.Fatalf("mysqld-auto.json missing: %v", err)
	}
}

func asIntVal(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case int32:
		return int64(x)
	default:
		var n int64
		_, _ = fmt.Sscan(fmt.Sprint(v), &n)
		return n
	}
}

func TestBackfillRowNonRowidIndexesDeletePathsAndImport(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	testExec(t, db, `SET GLOBAL backfill_row = 1`)

	// Non-rowid PK (hash index).
	testExec(t, db, `CREATE TABLE kv (k VARCHAR(12) PRIMARY KEY, v VARCHAR(8))`)
	testExec(t, db, `CREATE INDEX idx_kv_v ON kv (v)`)
	testExec(t, db, `INSERT INTO kv VALUES ('a','one'),('b','two'),('c','three')`)
	testExec(t, db, `DELETE FROM kv WHERE k = 'b'`)
	testExec(t, db, `INSERT INTO kv VALUES ('d','two')`)
	checkFDBMatchesSchema(t, db, dir, "kv", 3)
	// Slot 1 is reused by 'd'.
	raw, err := db.tables["kv"].ReadRow(1)
	if err != nil {
		t.Fatalf("read slot1: %v", err)
	}
	kvSchema := db.tables["kv"].Schema
	vals, err := DecodeRow(kvSchema, raw)
	if err != nil || vals["k"] != "d" {
		t.Fatalf("slot1 row = %v err=%v", vals, err)
	}
	rs := testQuery(t, db, `SELECT k FROM kv WHERE k = 'd'`)
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "d" {
		t.Fatalf("hash index lookup after backfill: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT k FROM kv WHERE v = 'three' ORDER BY k`)
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "c" {
		t.Fatalf("secondary index lookup after backfill: %v", rs.Rows)
	}
	// Unique constraint still enforced.
	if _, err := db.Exec(`INSERT INTO kv VALUES ('a','dup')`); err == nil {
		t.Fatal("expected duplicate key error")
	}
	// Delete + insert on no-PK table reuses slot too.
	testExec(t, db, `CREATE TABLE logp (v VARCHAR(8))`)
	testExec(t, db, `INSERT INTO logp VALUES ('x'),('y'),('z')`)
	testExec(t, db, `DELETE FROM logp WHERE v = 'y'`)
	testExec(t, db, `INSERT INTO logp VALUES ('w')`)
	checkFDBMatchesSchema(t, db, dir, "logp", 3)
	rs = testQuery(t, db, `SELECT v FROM logp ORDER BY v`)
	if len(rs.Rows) != 3 {
		t.Fatalf("logp rows: %v", rs.Rows)
	}

	// General DELETE path (inbound FK) frees slots for later backfill.
	testExec(t, db, `CREATE TABLE parent (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8))`)
	testExec(t, db, `CREATE TABLE child (id BIGINT PRIMARY KEY AUTO_INCREMENT, pid BIGINT, CONSTRAINT fk_cp FOREIGN KEY (pid) REFERENCES parent(id) ON DELETE CASCADE)`)
	testExec(t, db, `INSERT INTO parent (v) VALUES ('a'),('b'),('c')`)
	testExec(t, db, `INSERT INTO child (pid) VALUES (1),(2),(3)`)
	testExec(t, db, `DELETE FROM parent WHERE id = 2`)
	// Child id 2 cascaded away (slot 1 freed); parent slot 1 freed.
	testExec(t, db, `INSERT INTO parent (v) VALUES ('d')`)
	testExec(t, db, `INSERT INTO child (pid) VALUES (3)`)
	rs = testQuery(t, db, `SELECT id, v FROM parent ORDER BY id`)
	want := [][]any{{int64(1), "a"}, {int64(2), "d"}, {int64(3), "c"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("parent after FK delete backfill = %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id, pid FROM child ORDER BY id`)
	want = [][]any{{int64(1), int64(1)}, {int64(2), int64(3)}, {int64(3), int64(3)}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("child after cascade backfill = %v", rs.Rows)
	}

	// REPLACE conflict reuses a previously freed slot via cursor reset.
	testExec(t, db, `CREATE TABLE rp (k VARCHAR(8) PRIMARY KEY, v VARCHAR(8))`)
	testExec(t, db, `INSERT INTO rp VALUES ('a','x'),('b','y')`)
	testExec(t, db, `REPLACE INTO rp VALUES ('a','z')`)
	rs = testQuery(t, db, `SELECT k, v FROM rp ORDER BY k`)
	want = [][]any{{"a", "z"}, {"b", "y"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("replace rows = %v", rs.Rows)
	}

	// CSV import honors backfill: delete row 2 then import a row without id.
	testExec(t, db, `CREATE TABLE csv_t (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8)) BACKFILL_ROW=1`)
	testExec(t, db, `INSERT INTO csv_t (v) VALUES ('a'),('b'),('c')`)
	testExec(t, db, `DELETE FROM csv_t WHERE id = 2`)
	imp, err := db.ImportCSV("csv_t", strings.NewReader("v\nimported\n"))
	if err != nil {
		t.Fatalf("import csv: %v", err)
	}
	if imp.RowsAffected != 1 {
		t.Fatalf("import rows affected = %d", imp.RowsAffected)
	}
	rs = testQuery(t, db, `SELECT id, v FROM csv_t ORDER BY id`)
	want = [][]any{{int64(1), "a"}, {int64(2), "imported"}, {int64(3), "c"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("csv backfill rows = %v", rs.Rows)
	}
	checkFDBMatchesSchema(t, db, dir, "csv_t", 3)

	// Transaction rollback restores freed slot and cursor.
	testExec(t, db, `CREATE TABLE tx_t (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8))`)
	testExec(t, db, `INSERT INTO tx_t (v) VALUES ('a'),('b'),('c')`)
	testExec(t, db, `DELETE FROM tx_t WHERE id = 2`)
	testExec(t, db, `BEGIN`)
	testExec(t, db, `INSERT INTO tx_t (v) VALUES ('rolled')`)
	rs = testQuery(t, db, `SELECT id FROM tx_t WHERE v = 'rolled'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("tx insert id = %v", rs.Rows)
	}
	testExec(t, db, `ROLLBACK`)
	rs = testQuery(t, db, `SELECT id, v FROM tx_t ORDER BY id`)
	want = [][]any{{int64(1), "a"}, {int64(3), "c"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("after rollback rows = %v", rs.Rows)
	}
	testExec(t, db, `INSERT INTO tx_t (v) VALUES ('after')`)
	rs = testQuery(t, db, `SELECT id, v FROM tx_t ORDER BY id`)
	want = [][]any{{int64(1), "a"}, {int64(2), "after"}, {int64(3), "c"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("after rollback reinsert rows = %v", rs.Rows)
	}
}

func TestTruncateRowRowidCompactionAndSQLForms(t *testing.T) {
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

	testExec(t, db, `CREATE TABLE t (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8))`)
	testExec(t, db, `INSERT INTO t (id, v) VALUES (2,'a'),(5,'b'),(9,'c')`)
	testExec(t, db, `DELETE FROM t WHERE id = 5`)
	checkFDBMatchesSchema(t, db, dir, "t", 9)
	beforeSize := fdbFileSize(t, dir, "t")
	sch, _ := db.TableSchema("t")

	report, err := db.TruncateRow("t")
	if err != nil {
		t.Fatalf("truncaterow: %v", err)
	}
	if !report.Changed || !report.Applied || !report.RowID {
		t.Fatalf("report flags: %+v", report)
	}
	if report.LiveRows != 2 || report.SlotsBefore != 9 || report.SlotsAfter != 2 ||
		report.DeletedSlots != 1 || report.EmptySlots != 6 || report.ReclaimedSlots != 7 {
		t.Fatalf("report counts: %+v", report)
	}
	if report.IDsRemapped != 2 {
		t.Fatalf("ids remapped = %d want 2", report.IDsRemapped)
	}
	wantAfter := int64(HeaderSize) + 2*int64(sch.RowWidth)
	if report.DataBytesAfter != wantAfter || report.DataBytesBefore != beforeSize {
		t.Fatalf("bytes report: %+v before=%d afterStat=%d", report, beforeSize, fdbFileSize(t, dir, "t"))
	}
	rs := testQuery(t, db, `SELECT id, v FROM t ORDER BY id`)
	want := [][]any{{int64(1), "a"}, {int64(2), "c"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("compacted rows = %v want %v", rs.Rows, want)
	}
	checkFDBMatchesSchema(t, db, dir, "t", 2)

	// Auto intersection continues at N+1.
	testExec(t, db, `INSERT INTO t (v) VALUES ('d')`)
	rs = testQuery(t, db, `SELECT id FROM t ORDER BY id`)
	if len(rs.Rows) != 3 || asI64(t, rs.Rows[2][0]) != 3 {
		t.Fatalf("post-compact auto id: %v", rs.Rows)
	}
	checkFDBMatchesSchema(t, db, dir, "t", 3)

	// Already compact is a no-op.
	report2, err := db.TruncateRow("t")
	if err != nil {
		t.Fatalf("second truncaterow: %v", err)
	}
	if report2.Changed || report2.Applied || report2.BytesFreed != 0 {
		t.Fatalf("expected no-op report: %+v", report2)
	}

	// SQL statement forms.
	testExec(t, db, `CREATE TABLE sq (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8))`)
	testExec(t, db, `INSERT INTO sq (id, v) VALUES (3,'x'),(7,'y')`)
	testExec(t, db, `TRUNCATEROW TABLE sq`)
	rs = testQuery(t, db, `SELECT id, v FROM sq ORDER BY id`)
	want = [][]any{{int64(1), "x"}, {int64(2), "y"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("SQL truncaterow table rows = %v", rs.Rows)
	}
	testExec(t, db, `TRUNCATEROW sq`)
	testExec(t, db, `TRUNCATEROW(sq)`)
	testExec(t, db, `TRUNCATEROW('sq')`)

	// Empty table compacts to a header-only file.
	testExec(t, db, `CREATE TABLE empty_t (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8))`)
	testExec(t, db, `INSERT INTO empty_t (v) VALUES ('a'),('b')`)
	testExec(t, db, `DELETE FROM empty_t`)
	reportEmpty, err := db.TruncateRow("empty_t")
	if err != nil {
		t.Fatalf("empty truncaterow: %v", err)
	}
	if !reportEmpty.Applied || reportEmpty.SlotsAfter != 0 || reportEmpty.DataBytesAfter != HeaderSize {
		t.Fatalf("empty report: %+v", reportEmpty)
	}
	checkFDBMatchesSchema(t, db, dir, "empty_t", 0)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM empty_t`)
	if asI64(t, rs.Rows[0][0]) != 0 {
		t.Fatalf("empty count = %v", rs.Rows)
	}

	// Invalid targets.
	if _, err := db.TruncateRow("missing"); err == nil {
		t.Fatal("expected missing table error")
	}
	testExec(t, db, `CREATE TEMPORARY TABLE temp_tr (id INT)`)
	if _, err := db.TruncateRow("temp_tr"); err == nil {
		t.Fatal("expected temp table error")
	}
	testExec(t, db, `BEGIN`)
	if _, err := db.TruncateRow("t"); err == nil {
		t.Fatal("expected active transaction error")
	}
	testExec(t, db, `ROLLBACK`)
	db.readOnly = true
	if _, err := db.TruncateRow("t"); err == nil {
		t.Fatal("expected read-only error")
	}
	db.readOnly = false

	// Reopen persistence.
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	closed = true
	db2, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()
	rs = testQuery(t, db2, `SELECT id, v FROM t ORDER BY id`)
	want = [][]any{{int64(1), "a"}, {int64(2), "c"}, {int64(3), "d"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("reopened compacted rows = %v", rs.Rows)
	}
	checkFDBMatchesSchema(t, db2, dir, "t", 3)
}

func TestTruncateRowNonRowidAndIndexes(t *testing.T) {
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

	testExec(t, db, `CREATE TABLE nk (k VARCHAR(12) PRIMARY KEY, v VARCHAR(8))`)
	testExec(t, db, `CREATE INDEX idx_nk_v ON nk (v)`)
	testExec(t, db, `INSERT INTO nk VALUES ('a','one'),('b','two'),('c','three')`)
	testExec(t, db, `DELETE FROM nk WHERE k = 'b'`)
	// Force a persisted B-tree sidecar.
	rs := testQuery(t, db, `SELECT k FROM nk WHERE v = 'three'`)
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "c" {
		t.Fatalf("pre-compact btree query: %v", rs.Rows)
	}
	btreesBefore, _ := filepath.Glob(filepath.Join(dir, "nk.*.btree"))
	if len(btreesBefore) == 0 {
		t.Fatal("expected persisted btree before truncaterow")
	}
	report, err := db.TruncateRow("nk")
	if err != nil {
		t.Fatalf("truncaterow non-rowid: %v", err)
	}
	if !report.Applied || report.IDsRemapped != 0 || report.SlotsBefore != 3 || report.SlotsAfter != 2 {
		t.Fatalf("non-rowid report: %+v", report)
	}
	checkFDBMatchesSchema(t, db, dir, "nk", 2)
	rs = testQuery(t, db, `SELECT k, v FROM nk ORDER BY k`)
	want := [][]any{{"a", "one"}, {"c", "three"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("non-rowid rows = %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT k FROM nk WHERE k = 'c'`)
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "c" {
		t.Fatalf("hash lookup after compact: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT k FROM nk WHERE v = 'three'`)
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "c" {
		t.Fatalf("secondary lookup after compact: %v", rs.Rows)
	}
	// Stale sidecar header must not survive compact (width/slot count). Query/reopen.
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	closed = true
	db2, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()
	rs = testQuery(t, db2, `SELECT k FROM nk WHERE v = 'three'`)
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "c" {
		t.Fatalf("reopen secondary lookup after compact: %v", rs.Rows)
	}
	rs = testQuery(t, db2, `SELECT k FROM nk WHERE k = 'a'`)
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "a" {
		t.Fatalf("reopen hash lookup after compact: %v", rs.Rows)
	}
}

func TestTruncateRowForeignKeysAndSelfReference(t *testing.T) {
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

	testExec(t, db, `CREATE TABLE p (id BIGINT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(8))`)
	testExec(t, db, `CREATE TABLE c (id BIGINT PRIMARY KEY AUTO_INCREMENT, pid BIGINT, CONSTRAINT fk_cp FOREIGN KEY (pid) REFERENCES p(id))`)
	testExec(t, db, `INSERT INTO p (id, name) VALUES (2,'a'),(4,'b'),(6,'c')`)
	testExec(t, db, `INSERT INTO c (pid) VALUES (4),(6)`)
	report, err := db.TruncateRow("p")
	if err != nil {
		t.Fatalf("truncaterow parent: %v", err)
	}
	if report.IDsRemapped != 3 || report.ForeignKeyRowsUpdated != 2 {
		t.Fatalf("parent fk report: %+v", report)
	}
	rs := testQuery(t, db, `SELECT id, name FROM p ORDER BY id`)
	want := [][]any{{int64(1), "a"}, {int64(2), "b"}, {int64(3), "c"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("parent rows after compact = %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT c.id, p.name FROM c JOIN p ON c.pid = p.id ORDER BY c.id`)
	want = [][]any{{int64(1), "b"}, {int64(2), "c"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("child join after parent compact = %v", rs.Rows)
	}
	// FK still enforced with remapped ids.
	testExec(t, db, `INSERT INTO c (pid) VALUES (1)`)
	if _, err := db.Exec(`INSERT INTO c (pid) VALUES (99)`); err == nil {
		t.Fatal("expected FK violation after remap")
	}

	// Self-referencing FK table remaps within its own rows.
	testExec(t, db, `CREATE TABLE emp (id BIGINT PRIMARY KEY AUTO_INCREMENT, mgr BIGINT, CONSTRAINT fk_mgr FOREIGN KEY (mgr) REFERENCES emp(id))`)
	testExec(t, db, `INSERT INTO emp (id, mgr) VALUES (2, NULL)`)
	testExec(t, db, `INSERT INTO emp (id, mgr) VALUES (5, 2)`)
	testExec(t, db, `INSERT INTO emp (id, mgr) VALUES (9, 5)`)
	reportSelf, err := db.TruncateRow("emp")
	if err != nil {
		t.Fatalf("truncaterow self fk: %v", err)
	}
	if reportSelf.IDsRemapped != 3 {
		t.Fatalf("self fk report: %+v", reportSelf)
	}
	rs = testQuery(t, db, `SELECT id, mgr FROM emp ORDER BY id`)
	want = [][]any{{int64(1), nil}, {int64(2), int64(1)}, {int64(3), int64(2)}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("self-fk rows = %v want %v", rs.Rows, want)
	}
	checkFDBMatchesSchema(t, db, dir, "emp", 3)

	// Reopen and verify FK join still works.
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	closed = true
	db2, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()
	rs = testQuery(t, db2, `SELECT c.id, p.name FROM c JOIN p ON c.pid = p.id ORDER BY c.id`)
	if len(rs.Rows) != 3 {
		t.Fatalf("reopen child join rows = %v", rs.Rows)
	}
}

func TestBackfillTruncateRowFixedWidthProof(t *testing.T) {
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

	testExec(t, db, `CREATE TABLE proof (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8)) BACKFILL_ROW=1`)
	sch, err := db.TableSchema("proof")
	if err != nil {
		t.Fatalf("schema: %v", err)
	}
	if sch.RowWidth != 1+1+8+8 {
		t.Fatalf("row_width = %d want 18", sch.RowWidth)
	}
	vOff := sch.ColumnByName("v").Offset
	testExec(t, db, `INSERT INTO proof (id, v) VALUES (2,'a'),(4,'b')`)
	checkFDBMatchesSchema(t, db, dir, "proof", 4)

	readRaw := func() []byte {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(dir, "proof.fdb"))
		if err != nil {
			t.Fatalf("read raw fdb: %v", err)
		}
		return data
	}
	slot := func(raw []byte, i int) []byte {
		off := HeaderSize + i*sch.RowWidth
		return raw[off : off+sch.RowWidth]
	}
	raw := readRaw()
	if slot(raw, 0)[0] != StatusEmpty || slot(raw, 1)[0] != StatusLive ||
		slot(raw, 2)[0] != StatusEmpty || slot(raw, 3)[0] != StatusLive {
		t.Fatalf("raw initial statuses: %d %d %d %d", slot(raw, 0)[0], slot(raw, 1)[0], slot(raw, 2)[0], slot(raw, 3)[0])
	}
	if string(slot(raw, 1)[vOff:vOff+8]) != "a\x00\x00\x00\x00\x00\x00\x00" {
		t.Fatalf("raw slot1 v bytes = %q", slot(raw, 1)[vOff:vOff+8])
	}

	testExec(t, db, `SET GLOBAL backfill_row = 1`)
	testExec(t, db, `DELETE FROM proof WHERE id = 2`)
	raw = readRaw()
	if slot(raw, 1)[0] != StatusDeleted {
		t.Fatalf("raw deleted status = %d want %d", slot(raw, 1)[0], StatusDeleted)
	}
	// Fill lowest free slots: slot 0 (empty), then slot 1 (deleted).
	testExec(t, db, `INSERT INTO proof (v) VALUES ('c')`)
	testExec(t, db, `INSERT INTO proof (v) VALUES ('d')`)
	checkFDBMatchesSchema(t, db, dir, "proof", 4)
	raw = readRaw()
	if slot(raw, 0)[0] != StatusLive || slot(raw, 1)[0] != StatusLive {
		t.Fatalf("raw backfilled statuses: %d %d", slot(raw, 0)[0], slot(raw, 1)[0])
	}
	if string(slot(raw, 1)[vOff:vOff+1]) != "d" {
		t.Fatalf("raw reused slot1 v = %q", slot(raw, 1)[vOff:vOff+1])
	}
	// Cursor=2 is persisted in header bytes 88..95 on close.
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	closed = true
	raw = readRaw()
	cur := uint64(raw[88]) | uint64(raw[89])<<8 | uint64(raw[90])<<16 | uint64(raw[91])<<24 |
		uint64(raw[92])<<32 | uint64(raw[93])<<40 | uint64(raw[94])<<48 | uint64(raw[95])<<56
	if cur != 2 {
		t.Fatalf("header free cursor = %d want 2", cur)
	}
	db2, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()
	// Cursor survives reopen: next insert fills slot 2 (id 3) without growing.
	testExec(t, db2, `INSERT INTO proof (v) VALUES ('e')`)
	checkFDBMatchesSchema(t, db2, dir, "proof", 4)
	rs := testQuery(t, db2, `SELECT id, v FROM proof ORDER BY id`)
	if len(rs.Rows) != 4 || asI64(t, rs.Rows[2][0]) != 3 || rs.Rows[2][1] != "e" {
		t.Fatalf("reopen gap fill rows = %v", rs.Rows)
	}
	// Next insert appends (slot 4, id 5).
	testExec(t, db2, `INSERT INTO proof (v) VALUES ('f')`)
	checkFDBMatchesSchema(t, db2, dir, "proof", 5)

	// Delete a slot and compact: ids renumber 1..N and .fdb = 4096 + N*18.
	testExec(t, db2, `DELETE FROM proof WHERE id = 1`)
	rep, err := db2.TruncateRow("proof")
	if err != nil {
		t.Fatalf("truncaterow: %v", err)
	}
	if !rep.Applied || rep.LiveRows != 4 || rep.SlotsAfter != 4 || rep.IDsRemapped != 4 {
		t.Fatalf("proof compact report: %+v", rep)
	}
	raw = readRaw()
	if len(raw) != HeaderSize+4*18 {
		t.Fatalf("compacted file size = %d want %d", len(raw), HeaderSize+4*18)
	}
	for i := 0; i < 4; i++ {
		if slot(raw, i)[0] != StatusLive {
			t.Fatalf("compacted slot %d status = %d", i, slot(raw, i)[0])
		}
	}
	rs = testQuery(t, db2, `SELECT id, v FROM proof ORDER BY id`)
	want := [][]any{{int64(1), "d"}, {int64(2), "e"}, {int64(3), "b"}, {int64(4), "f"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("compacted proof rows = %v want %v", rs.Rows, want)
	}
	// No overflow/sidecar files introduced.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	allowed := map[string]bool{
		"catalog.json": true, "version": true, "mysqld-auto.json": true,
		"proof.fdb": true, "proof.wal": true, "proof.lock": true, "proof.hist": true,
		"proof.used": true, // derived fixed-width used-slot bitmap sidecar
	}
	for _, ent := range entries {
		name := ent.Name()
		if allowed[name] || name == "binlog.index" || name == "gtid_executed" || strings.HasPrefix(name, "binlog.") {
			continue
		}
		t.Fatalf("unexpected sidecar/file %q in data dir", name)
	}
}

func TestTruncateRowMultiLevelFKRemapAndSQLPath(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Parent uses a non-"id" PK name; child PK is itself an FK to the parent;
	// grandchild references the child PK. Compact via the SQL path.
	testExec(t, db, `CREATE TABLE p (pk INT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8))`)
	testExec(t, db, `INSERT INTO p (pk, v) VALUES (2,'a'),(4,'b'),(6,'c')`)
	testExec(t, db, `CREATE TABLE c (id INT PRIMARY KEY, note VARCHAR(8), CONSTRAINT fk_cp FOREIGN KEY (id) REFERENCES p(pk))`)
	testExec(t, db, `INSERT INTO c (id, note) VALUES (4,'x'),(6,'y')`)
	testExec(t, db, `CREATE TABLE g (id INT PRIMARY KEY AUTO_INCREMENT, cid INT, CONSTRAINT fk_gc FOREIGN KEY (cid) REFERENCES c(id))`)
	testExec(t, db, `INSERT INTO g (cid) VALUES (4),(6)`)

	testExec(t, db, `TRUNCATEROW TABLE p`)

	rs := testQuery(t, db, `SELECT pk, v FROM p ORDER BY pk`)
	want := [][]any{{int64(1), "a"}, {int64(2), "b"}, {int64(3), "c"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("parent after SQL truncaterow = %v want %v", rs.Rows, want)
	}
	rs = testQuery(t, db, `SELECT id, note FROM c ORDER BY id`)
	want = [][]any{{int64(2), "x"}, {int64(3), "y"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("child PK/FK after parent compact = %v want %v", rs.Rows, want)
	}
	rs = testQuery(t, db, `SELECT cid FROM g ORDER BY id`)
	want = [][]any{{int64(2)}, {int64(3)}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("grandchild FK after parent compact = %v want %v", rs.Rows, want)
	}
	rs = testQuery(t, db, `SELECT p.pk, c.note, g.cid FROM g JOIN c ON g.cid=c.id JOIN p ON c.id=p.pk ORDER BY g.id`)
	want = [][]any{{int64(2), "x", int64(2)}, {int64(3), "y", int64(3)}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("multi-level FK join after compact = %v want %v", rs.Rows, want)
	}
	checkFDBMatchesSchema(t, db, dir, "p", 3)
	// FK still enforced against remapped ids.
	testExec(t, db, `INSERT INTO c (id, note) VALUES (1,'a')`)
	if _, err := db.Exec(`INSERT INTO c (id, note) VALUES (99,'bad')`); err == nil {
		t.Fatal("expected FK violation for unmapped parent id")
	}
	if _, err := db.Exec(`INSERT INTO g (cid) VALUES (99)`); err == nil {
		t.Fatal("expected FK violation for unmapped child id")
	}

	// Multiple child tables referencing the same parent all get remapped.
	testExec(t, db, `CREATE TABLE p2 (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8))`)
	testExec(t, db, `INSERT INTO p2 (id, v) VALUES (3,'a'),(8,'b')`)
	testExec(t, db, `CREATE TABLE c2a (id INT PRIMARY KEY AUTO_INCREMENT, pid BIGINT, FOREIGN KEY (pid) REFERENCES p2(id))`)
	testExec(t, db, `CREATE TABLE c2b (id INT PRIMARY KEY AUTO_INCREMENT, pid BIGINT, FOREIGN KEY (pid) REFERENCES p2(id))`)
	testExec(t, db, `CREATE INDEX idx_c2a_pid ON c2a (pid)`)
	testExec(t, db, `CREATE INDEX idx_c2b_pid ON c2b (pid)`)
	testExec(t, db, `INSERT INTO c2a (pid) VALUES (8),(3)`)
	testExec(t, db, `INSERT INTO c2b (pid) VALUES (3)`)
	// Force persisted secondary sidecars before compaction.
	if rs := testQuery(t, db, `SELECT id FROM c2a WHERE pid = 8`); len(rs.Rows) != 1 {
		t.Fatalf("pre-compact child index lookup: %v", rs.Rows)
	}
	rep, err := db.TruncateRow("p2")
	if err != nil {
		t.Fatalf("truncaterow p2: %v", err)
	}
	if rep.IDsRemapped != 2 || rep.ForeignKeyRowsUpdated != 3 {
		t.Fatalf("p2 remap report: %+v", rep)
	}
	rs = testQuery(t, db, `SELECT pid FROM c2a ORDER BY id`)
	want = [][]any{{int64(2)}, {int64(1)}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("c2a refs = %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT pid FROM c2b ORDER BY id`)
	want = [][]any{{int64(1)}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("c2b refs = %v", rs.Rows)
	}
	// Secondary indexes on the remapped FK columns resolve the new IDs.
	rs = testQuery(t, db, `SELECT id FROM c2a WHERE pid = 2`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 1 {
		t.Fatalf("c2a remapped pid index lookup = %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM c2b WHERE pid = 1`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 1 {
		t.Fatalf("c2b remapped pid index lookup = %v", rs.Rows)
	}
}

func TestTruncateRowOnCompactSettingAndPersist(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	testExec(t, db, `CREATE TABLE a (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8))`)
	testExec(t, db, `INSERT INTO a (id, v) VALUES (2,'x'),(7,'y')`)
	testExec(t, db, `CREATE TABLE b (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8))`)
	testExec(t, db, `INSERT INTO b (id, v) VALUES (4,'p')`)
	testExec(t, db, `DELETE FROM b WHERE id = 4`)
	testExec(t, db, `INSERT INTO b (id, v) VALUES (8,'q')`)
	testExec(t, db, `SET PERSIST truncaterow_on_compact = 1`)
	if !db.TruncateRowOnCompactEnabled() {
		t.Fatal("truncaterow_on_compact not enabled")
	}
	if err := db.Compact(false); err != nil {
		t.Fatalf("compact: %v", err)
	}
	rs := testQuery(t, db, `SELECT id, v FROM a ORDER BY id`)
	want := [][]any{{int64(1), "x"}, {int64(2), "y"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("compact table a = %v", rs.Rows)
	}
	checkFDBMatchesSchema(t, db, dir, "a", 2)
	rs = testQuery(t, db, `SELECT id, v FROM b ORDER BY id`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 1 || rs.Rows[0][1] != "q" {
		t.Fatalf("compact table b = %v", rs.Rows)
	}
	checkFDBMatchesSchema(t, db, dir, "b", 1)
	// Disable and verify compact no longer remaps.
	testExec(t, db, `SET GLOBAL truncaterow_on_compact = 0`)
	testExec(t, db, `INSERT INTO a (id, v) VALUES (5,'z')`)
	if err := db.Compact(false); err != nil {
		t.Fatalf("compact disabled: %v", err)
	}
	rs = testQuery(t, db, `SELECT id FROM a ORDER BY id`)
	if len(rs.Rows) != 3 || asI64(t, rs.Rows[2][0]) != 5 {
		t.Fatalf("compact with setting off changed ids: %v", rs.Rows)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	// PERSIST from before remains the persisted default after reopen? We later
	// ran SET GLOBAL (not PERSIST) so the persisted value stays 1.
	db2, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()
	if !db2.TruncateRowOnCompactEnabled() {
		t.Fatal("persisted truncaterow_on_compact not restored")
	}
}
