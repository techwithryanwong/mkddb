package mkddb

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func TestSingleRowWALFrameCollapseAndOneWritePerStatement(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE p3_wal (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	testExec(t, db, `INSERT INTO p3_wal VALUES (1, 10)`)
	tbl := db.tables["p3_wal"]
	w := tbl.Schema.RowWidth

	frames := decodeAllWALFrames(t, tbl.walPath)
	if len(frames) != 1 {
		t.Fatalf("single-row insert WAL frames=%d, want 1 combined frame (types=%v)", len(frames), frameTypes(frames))
	}
	f := frames[0]
	if f.Type != walSingleRow || f.Flags != walSingleFlagEmpty || len(f.Payload) != w {
		t.Fatalf("insert frame type=%d flags=%d payload=%d, want walSingleRow empty flag payload=%d", f.Type, f.Flags, len(f.Payload), w)
	}

	before := db.WritePathCounters()
	testExec(t, db, `UPDATE p3_wal SET v = 11 WHERE id = 1`)
	after := db.WritePathCounters()
	if got := after.WALWriteCalls - before.WALWriteCalls; got != 1 {
		t.Fatalf("single-row UPDATE WAL WriteAt calls=%d, want 1", got)
	}
	frames = decodeAllWALFrames(t, tbl.walPath)
	if len(frames) != 2 {
		t.Fatalf("after update WAL frames=%d, want 2 (types=%v)", len(frames), frameTypes(frames))
	}
	f = frames[1]
	if f.Type != walSingleRow || f.Flags&walSingleFlagHasOld == 0 {
		t.Fatalf("update frame type=%d flags=%d, want walSingleRow with HasOld", f.Type, f.Flags)
	}
	if len(f.Payload) != 2*w {
		t.Fatalf("update frame payload=%d, want 2*row_width=%d", len(f.Payload), 2*w)
	}
	if f.Payload[0] != StatusLive || f.Payload[w] != StatusLive {
		t.Fatalf("update frame old/new status bytes = %d/%d, want live/live", f.Payload[0], f.Payload[w])
	}

	// A multi-row statement stages all frames but still issues one WriteAt and
	// does not collapse into a single-row frame.
	before = db.WritePathCounters()
	testExec(t, db, `INSERT INTO p3_wal VALUES (2, 20), (3, 30)`)
	after = db.WritePathCounters()
	if got := after.WALWriteCalls - before.WALWriteCalls; got != 1 {
		t.Fatalf("multi-row INSERT WAL WriteAt calls=%d, want 1", got)
	}
	frames = decodeAllWALFrames(t, tbl.walPath)
	if len(frames) != 2+6 {
		t.Fatalf("after multi-row insert WAL frames=%d, want 8 (types=%v)", len(frames), frameTypes(frames))
	}
	multi := frames[2:]
	wantTypes := []byte{walBegin, walUndoEmpty, walRow, walUndoEmpty, walRow, walCommit}
	for i, wt := range wantTypes {
		if multi[i].Type != wt {
			t.Fatalf("multi-row frame %d type=%d want %d (types=%v)", i, multi[i].Type, wt, frameTypes(multi))
		}
	}

	// Multi-row UPDATE (raw-row fast path) also uses one WriteAt; all frames
	// decode with valid CRCs.
	before = db.WritePathCounters()
	testExec(t, db, `UPDATE p3_wal SET v = v + 1`)
	after = db.WritePathCounters()
	if got := after.WALWriteCalls - before.WALWriteCalls; got != 1 {
		t.Fatalf("multi-row UPDATE WAL WriteAt calls=%d, want 1", got)
	}
	frames = decodeAllWALFrames(t, tbl.walPath)
	if gt := mustQueryOne(t, db, `SELECT SUM(v) FROM p3_wal`); gt != int64(11+1+21+31) {
		t.Fatalf("sum after multi-row update=%v", gt)
	}

	// Explicit transaction: one WriteAt for the staged statement frames and one
	// for the durable walTxCommit frame at COMMIT.
	s := db.NewSession()
	before = db.WritePathCounters()
	mustExec(t, s, `BEGIN`)
	mustExec(t, s, `UPDATE p3_wal SET v = 100 WHERE id = 1`)
	mustExec(t, s, `COMMIT`)
	after = db.WritePathCounters()
	if got := after.WALWriteCalls - before.WALWriteCalls; got != 2 {
		t.Fatalf("explicit tx WAL WriteAt calls=%d, want 2 (statement batch + commit decision)", got)
	}
	frames = decodeAllWALFrames(t, tbl.walPath)
	if !hasFrameType(frames, walTxCommit) {
		t.Fatalf("explicit tx WAL missing walTxCommit (types=%v)", frameTypes(frames))
	}

	status := db.showStatusRows("mkddb_write_wal_write_calls")
	if len(status) != 1 {
		t.Fatalf("SHOW STATUS mkddb_write_wal_write_calls rows=%v", status)
	}
}

func frameTypes(frames []walFrame) []byte {
	out := make([]byte, len(frames))
	for i, f := range frames {
		out[i] = f.Type
	}
	return out
}

func hasFrameType(frames []walFrame, typ byte) bool {
	for _, f := range frames {
		if f.Type == typ {
			return true
		}
	}
	return false
}

func TestSingleRowWALRecoveryAndHistorySnapshotParity(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE p3_crash (id BIGINT PRIMARY KEY, v INT NOT NULL, s VARCHAR(40))`)
	mustExec(t, db, `INSERT INTO p3_crash VALUES (1, 10, 'one')`)
	vAfter1 := db.SnapshotVersion()
	mustExec(t, db, `INSERT INTO p3_crash VALUES (2, 20, 'two')`)
	mustExec(t, db, `INSERT INTO p3_crash VALUES (3, 30, 'three')`)
	vBeforeUpdate := db.SnapshotVersion()
	mustExec(t, db, `UPDATE p3_crash SET v = 111, s = 'updated' WHERE id = 2`)
	mustExec(t, db, `DELETE FROM p3_crash WHERE id = 3`)
	vAfter := db.SnapshotVersion()

	// Simulate a process crash while the WAL still contains committed frames
	// (copy without checkpointing/truncating WAL).
	frames := decodeAllWALFrames(t, db.tables["p3_crash"].walPath)
	if !hasFrameType(frames, walSingleRow) {
		t.Fatalf("expected combined single-row frames before crash (types=%v)", frameTypes(frames))
	}
	beforeCrash := make([]string, 3)
	for _, id := range []int{1, 2, 3} {
		rs, err := db.Query(fmt.Sprintf(`SELECT id, v, s FROM p3_crash WHERE id = %d`, id))
		if err != nil {
			t.Fatal(err)
		}
		beforeCrash[id-1] = fmt.Sprint(rs.Rows)
	}
	crashDir := copyDBDirForCrash(t, dir)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(crashDir)
	if err != nil {
		t.Fatalf("open crash copy: %v", err)
	}
	defer db2.Close()
	for _, id := range []int{1, 2} {
		rs, err := db2.Query(fmt.Sprintf(`SELECT id, v, s FROM p3_crash WHERE id = %d`, id))
		if err != nil {
			t.Fatal(err)
		}
		if got := fmt.Sprint(rs.Rows); got != beforeCrash[id-1] {
			t.Fatalf("crash recovered row %d = %s, want %s", id, got, beforeCrash[id-1])
		}
	}
	if rs, err := db2.Query(`SELECT id FROM p3_crash WHERE id = 3`); err != nil || len(rs.Rows) != 0 {
		t.Fatalf("deleted row resurrected after crash: rows=%v err=%v", rs, err)
	}
	// Hold all versions as active snapshots before querying so releasing one
	// does not prune history another version still needs.
	snapFirst := db2.SnapshotView(vAfter1)
	snapBefore := db2.SnapshotView(vBeforeUpdate)
	snapAfter := db2.SnapshotView(vAfter)
	defer snapAfter.ReleaseSnapshot()
	defer snapBefore.ReleaseSnapshot()
	defer snapFirst.ReleaseSnapshot()
	rs, err := snapFirst.Query(`SELECT id, v, s FROM p3_crash ORDER BY id`)
	if err != nil {
		t.Fatalf("snapshot vAfter1: %v", err)
	}
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[0][1]) != 10 {
		t.Fatalf("snapshot vAfter1 rows=%v", rs.Rows)
	}
	rs, err = snapBefore.Query(`SELECT id, v, s FROM p3_crash ORDER BY id`)
	if err != nil {
		t.Fatalf("snapshot vBeforeUpdate: %v", err)
	}
	if len(rs.Rows) != 3 || asI64(t, rs.Rows[1][1]) != 20 || asStr(rs.Rows[1][2]) != "two" {
		t.Fatalf("snapshot vBeforeUpdate rows=%v", rs.Rows)
	}
	rs, err = snapAfter.Query(`SELECT id, v, s FROM p3_crash ORDER BY id`)
	if err != nil {
		t.Fatalf("snapshot vAfter: %v", err)
	}
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[1][0]) != 2 || asI64(t, rs.Rows[1][1]) != 111 || asStr(rs.Rows[1][2]) != "updated" {
		t.Fatalf("snapshot vAfter rows=%v", rs.Rows)
	}
}

func TestRawUpdateFastPathParityAndAllocations(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE p3_upd (id BIGINT PRIMARY KEY, a INT NOT NULL, b VARCHAR(40), c CHAR(8), d DOUBLE, e BIGINT NULL)`)
	testExec(t, db, `INSERT INTO p3_upd VALUES (1, 1, 'x', 'abc', 2.0, 9), (2, 2, 'y', 'def', 3.0, NULL), (3, 3, 'z', 'ghi', 4.0, 1)`)

	r := testExec(t, db, `UPDATE p3_upd SET b = 'hello' WHERE id = 1`)
	if r.RowsAffected != 1 || r.RowsMatched != 1 {
		t.Fatalf("const update affected/matched = %d/%d", r.RowsAffected, r.RowsMatched)
	}
	// Same value at storage precision: zero affected rows, one matched.
	r = testExec(t, db, `UPDATE p3_upd SET b = 'hello' WHERE id = 1`)
	if r.RowsAffected != 0 || r.RowsMatched != 1 {
		t.Fatalf("noop update affected/matched = %d/%d", r.RowsAffected, r.RowsMatched)
	}
	// CHAR trailing spaces compare equal at storage precision.
	testExec(t, db, `UPDATE p3_upd SET c = 'ABC' WHERE id = 1`)
	r = testExec(t, db, `UPDATE p3_upd SET c = 'ABC  ' WHERE id = 1`)
	if r.RowsAffected != 0 {
		t.Fatalf("CHAR trailing-space noop affected=%d, want 0", r.RowsAffected)
	}
	testExec(t, db, `UPDATE p3_upd SET a = a + 5 WHERE id = 1`)
	testExec(t, db, `UPDATE p3_upd SET d = d * 2.5 WHERE id = 2`)
	testExec(t, db, `UPDATE p3_upd SET e = NULL WHERE id = 1`)
	testExec(t, db, `UPDATE p3_upd SET b = ? WHERE id = ?`, "param", 3)
	testExec(t, db, `UPDATE p3_upd SET a = a, b = b WHERE id = 3`) // unchanged
	if _, err := db.Exec(`UPDATE p3_upd SET a = NULL WHERE id = 1`); err == nil || !strings.Contains(err.Error(), "NOT NULL") {
		t.Fatalf("NOT NULL update error=%v, want NOT NULL error", err)
	}
	rs := testQuery(t, db, `SELECT id, a, b, c, d, e FROM p3_upd ORDER BY id`)
	if len(rs.Rows) != 3 {
		t.Fatalf("rows=%d", len(rs.Rows))
	}
	if asI64(t, rs.Rows[0][1]) != 6 || asStr(rs.Rows[0][2]) != "hello" || asStr(rs.Rows[0][3]) != "ABC" || rs.Rows[0][5] != nil {
		t.Fatalf("row1=%v", rs.Rows[0])
	}
	if asI64(t, rs.Rows[1][1]) != 2 || asStr(rs.Rows[1][2]) != "y" || rs.Rows[1][5] != nil {
		t.Fatalf("row2=%v", rs.Rows[1])
	}
	if asI64(t, rs.Rows[2][1]) != 3 || asStr(rs.Rows[2][2]) != "param" || asI64(t, rs.Rows[2][5]) != 1 {
		t.Fatalf("row3=%v", rs.Rows[2])
	}

	// Reference legacy map path (unique secondary index => raw path disabled)
	// should allocate materially more per statement than the raw fast path.
	testExec(t, db, `CREATE TABLE p3_upd_slow (id BIGINT PRIMARY KEY, a INT NOT NULL, b VARCHAR(40), CONSTRAINT chk_p3_a CHECK (a > 0))`)
	testExec(t, db, `INSERT INTO p3_upd_slow VALUES (1, 1, 'x')`)
	testExec(t, db, `CREATE TABLE p3_upd_fast (id BIGINT PRIMARY KEY, a INT NOT NULL, b VARCHAR(40))`)
	testExec(t, db, `INSERT INTO p3_upd_fast VALUES (1, 1, 'x')`)
	fastSQL := `UPDATE p3_upd_fast SET a = a + 1 WHERE id = 1`
	// CHECK constraints are intentionally outside the raw fast path and exercise
	// the decoded-map general path as the allocation reference.
	slowSQL := `UPDATE p3_upd_slow SET a = a + 1 WHERE id = 1`
	fastAllocs := testing.AllocsPerRun(50, func() {
		if _, err := db.Exec(fastSQL); err != nil {
			t.Fatal(err)
		}
	})
	slowAllocs := testing.AllocsPerRun(50, func() {
		if _, err := db.Exec(slowSQL); err != nil {
			t.Fatal(err)
		}
	})
	if fastAllocs >= slowAllocs {
		t.Fatalf("raw update allocs=%.1f, map update allocs=%.1f; raw path should allocate fewer", fastAllocs, slowAllocs)
	}
}

func TestRawInsertFastPathParityAndAllocations(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE p3_ins_fast (id BIGINT PRIMARY KEY, a INT NOT NULL, b VARCHAR(40), e BIGINT NULL)`)
	testExec(t, db, `CREATE TABLE p3_ins_slow (id BIGINT PRIMARY KEY, a INT NOT NULL, b VARCHAR(40), e BIGINT NULL, UNIQUE KEY uq_p3_ins_a (a))`)

	check := func(sqlFmt string, args ...any) {
		t.Helper()
		rsFast := testExec(t, db, fmt.Sprintf(sqlFmt, "p3_ins_fast"), args...)
		rsSlow := testExec(t, db, fmt.Sprintf(sqlFmt, "p3_ins_slow"), args...)
		if rsFast.RowsAffected != rsSlow.RowsAffected || rsFast.LastInsertID != rsSlow.LastInsertID {
			t.Fatalf("insert %q result fast=%+v slow=%+v", sqlFmt, rsFast, rsSlow)
		}
	}
	check(`INSERT INTO %s (id, a, b, e) VALUES (1, 10, 'one', 100)`)
	check(`INSERT INTO %s (id, a, b) VALUES (2, 2 + 3, 'two')`)
	check(`INSERT INTO %s (id, a, b, e) VALUES (?, ?, ?, ?)`, 3, 30, "three", 300)
	check(`INSERT INTO %s (id, a, b) VALUES (4, 4, NULL)`)

	got := testQuery(t, db, `SELECT id, a, b, e FROM p3_ins_fast ORDER BY id`)
	ref := testQuery(t, db, `SELECT id, a, b, e FROM p3_ins_slow ORDER BY id`)
	if fmt.Sprint(got.Rows) != fmt.Sprint(ref.Rows) {
		t.Fatalf("rows differ:\n got=%v\n ref=%v", got.Rows, ref.Rows)
	}
	if _, err := db.Exec(`INSERT INTO p3_ins_fast (id, a, b) VALUES (1, 99, 'dup')`); err == nil || !strings.Contains(strings.ToLower(err.Error()), "duplicate") {
		t.Fatalf("duplicate PK insert error=%v, want duplicate error", err)
	}

	// Auto-increment primary key allocation matches the legacy insert path.
	testExec(t, db, `CREATE TABLE p3_ins_auto (id BIGINT PRIMARY KEY AUTO_INCREMENT, v INT NOT NULL)`)
	r := testExec(t, db, `INSERT INTO p3_ins_auto (v) VALUES (7)`)
	if r.RowsAffected != 1 || r.LastInsertID != 1 {
		t.Fatalf("auto insert result=%+v", r)
	}
	r = testExec(t, db, `INSERT INTO p3_ins_auto VALUES (10, 8)`)
	if r.RowsAffected != 1 || r.LastInsertID != 10 {
		t.Fatalf("explicit auto id insert result=%+v", r)
	}
	rs := testQuery(t, db, `SELECT id, v FROM p3_ins_auto ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 10 {
		t.Fatalf("auto rows=%v", rs.Rows)
	}

	fastSQL := `INSERT INTO p3_ins_fast (id, a, b) VALUES (?, ?, 'x')`
	slowSQL := `INSERT INTO p3_ins_slow (id, a, b) VALUES (?, ?, 'x')`
	nextID := int64(1000)
	nextA := int64(1000)
	fastAllocs := testing.AllocsPerRun(20, func() {
		nextID++
		nextA++
		if _, err := db.Exec(fastSQL, nextID, nextA); err != nil {
			t.Fatal(err)
		}
	})
	nextID = 2000
	nextA = 2000
	slowAllocs := testing.AllocsPerRun(20, func() {
		nextID++
		nextA++
		if _, err := db.Exec(slowSQL, nextID, nextA); err != nil {
			t.Fatal(err)
		}
	})
	if fastAllocs >= slowAllocs {
		t.Fatalf("raw insert allocs=%.1f, map insert allocs=%.1f; raw path should allocate fewer", fastAllocs, slowAllocs)
	}
}

func TestBatchedSecondaryIndexMaintenanceParity(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE p3_idx (id BIGINT PRIMARY KEY, k INT NOT NULL, v VARCHAR(20))`)
	testExec(t, db, `CREATE INDEX idx_p3_k ON p3_idx(k)`)
	testExec(t, db, `CREATE TABLE p3_idx_ref (id BIGINT PRIMARY KEY, k INT NOT NULL, v VARCHAR(20))`)
	testExec(t, db, `ANALYZE TABLE p3_idx`)
	testExec(t, db, `ANALYZE TABLE p3_idx_ref`)

	var vals []string
	for i := 1; i <= 40; i++ {
		vals = append(vals, fmt.Sprintf("(%d,%d,'v%d')", i, i%7, i))
	}
	ins := "INSERT INTO p3_idx VALUES " + strings.Join(vals, ",")
	insRef := "INSERT INTO p3_idx_ref VALUES " + strings.Join(vals, ",")
	testExec(t, db, ins)
	testExec(t, db, insRef)
	// Exercise the warmed secondary-index delta cache.
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM p3_idx WHERE k = 3`); got != mustQueryOne(t, db, `SELECT COUNT(*) FROM p3_idx_ref WHERE k = 3`) {
		t.Fatalf("index count after multi-row insert mismatch: %v", got)
	}

	testExec(t, db, `UPDATE p3_idx SET k = k + 2, v = 'u' WHERE id <= 20`)
	testExec(t, db, `UPDATE p3_idx_ref SET k = k + 2, v = 'u' WHERE id <= 20`)
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM p3_idx WHERE k = 5`); got != mustQueryOne(t, db, `SELECT COUNT(*) FROM p3_idx_ref WHERE k = 5`) {
		t.Fatalf("index count after multi-row update mismatch: %v", got)
	}

	testExec(t, db, `DELETE FROM p3_idx WHERE id > 30`)
	testExec(t, db, `DELETE FROM p3_idx_ref WHERE id > 30`)
	gotRows := testQuery(t, db, `SELECT id, k, v FROM p3_idx ORDER BY id`)
	refRows := testQuery(t, db, `SELECT id, k, v FROM p3_idx_ref ORDER BY id`)
	if fmt.Sprint(gotRows.Rows) != fmt.Sprint(refRows.Rows) {
		t.Fatalf("rows after batched maintenance differ:\n got=%v\n ref=%v", gotRows.Rows, refRows.Rows)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM p3_idx WHERE k = 6`); got != mustQueryOne(t, db, `SELECT COUNT(*) FROM p3_idx_ref WHERE k = 6`) {
		t.Fatalf("index count after multi-row delete mismatch: %v", got)
	}
}

func TestAutoAnalyzeSkipsKnownStatsAndRefreshesUnknown(t *testing.T) {
	db := testDB(t)
	db.SetAutoAnalyzeThreshold(0)
	testExec(t, db, `CREATE TABLE p3_stats (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	testExec(t, db, `INSERT INTO p3_stats VALUES (1, 1), (2, 2)`)
	testExec(t, db, `ANALYZE TABLE p3_stats`)
	if !db.statsKnownFor("p3_stats") {
		t.Fatal("statsKnownFor false after ANALYZE TABLE")
	}
	genBefore := db.core.statsGen.Load()
	before := db.WritePathCounters()
	db.SetAutoAnalyzeThreshold(2)
	for i := 0; i < 10; i++ {
		testExec(t, db, `UPDATE p3_stats SET v = ? WHERE id = 1`, i)
	}
	if got := db.WritePathCounters().WALWriteCalls - before.WALWriteCalls; got != 10 {
		t.Fatalf("known-stats updates WAL writes=%d, want 10", got)
	}
	if db.core.statsGen.Load() != genBefore {
		t.Fatalf("auto-analyze refreshed known stats (statsGen changed)")
	}
	db.core.statsMu.Lock()
	pending := db.core.autoStatsPending["p3_stats"]
	db.core.statsMu.Unlock()
	if pending != 0 {
		t.Fatalf("known-stats table accumulated autoStatsPending=%d, want 0", pending)
	}

	// Unknown table still refreshes automatically at the threshold.
	testExec(t, db, `CREATE TABLE p3_stats_new (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	db.SetAutoAnalyzeThreshold(2)
	testExec(t, db, `INSERT INTO p3_stats_new VALUES (1, 1)`)
	testExec(t, db, `UPDATE p3_stats_new SET v = 2 WHERE id = 1`)
	if !db.statsKnownFor("p3_stats_new") {
		t.Fatal("auto-analyze did not run for unknown-stats table")
	}
	if _, ok := db.TableStats("p3_stats_new"); !ok {
		t.Fatal("TableStats missing after auto-analyze")
	}
}

func TestDataFileGrowReusesMappingWithoutRemap(t *testing.T) {
	db := testDB(t)
	db.SetAutoAnalyzeThreshold(0)
	testExec(t, db, `CREATE TABLE p3_grow (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	tbl := db.tables["p3_grow"]
	tbl.mu.RLock()
	base := &tbl.mmap[0]
	capLen := len(tbl.mmap)
	tbl.mu.RUnlock()
	const rows = 64
	for i := 1; i <= rows; i++ {
		testExec(t, db, `INSERT INTO p3_grow VALUES (?, ?)`, i, i*2)
	}
	tbl.mu.RLock()
	gotBase := &tbl.mmap[0]
	gotLen := tbl.mmapLen
	gotCap := len(tbl.mmap)
	slotCount := tbl.slotCount
	tbl.mu.RUnlock()
	wantLen := HeaderSize + rows*tbl.Schema.RowWidth
	if gotLen != wantLen {
		t.Fatalf("mmapLen=%d, want %d", gotLen, wantLen)
	}
	if slotCount != rows {
		t.Fatalf("slotCount=%d, want %d", slotCount, rows)
	}
	if gotCap != capLen || gotBase != base {
		t.Fatalf("mapping was remapped while growing inside capacity (cap %d->%d)", capLen, gotCap)
	}
	st, err := os.Stat(tbl.dataPath)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() != int64(wantLen) {
		t.Fatalf(".fdb size=%d, want 4096 + %d*row_width=%d", st.Size(), rows, wantLen)
	}
	if got := mustQueryOne(t, db, `SELECT SUM(v) FROM p3_grow`); got != int64(rows*(rows+1)) {
		t.Fatalf("SUM(v)=%v, want %d", got, rows*(rows+1))
	}
}

func TestAsyncSingleRowStatementWALCounterSanity(t *testing.T) {
	db := testDB(t)
	db.SetAsyncWAL(time.Hour)
	defer db.SetAsyncWAL(0)
	testExec(t, db, `CREATE TABLE p3_async (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	before := db.WritePathCounters()
	for i := 1; i <= 20; i++ {
		testExec(t, db, `INSERT INTO p3_async VALUES (?, ?)`, i, i)
	}
	after := db.WritePathCounters()
	if got := after.WALWriteCalls - before.WALWriteCalls; got != 20 {
		t.Fatalf("20 single-row inserts WAL writes=%d, want 20", got)
	}
	if got := after.WALSyncCalls - before.WALSyncCalls; got != 0 {
		t.Fatalf("async WAL sync calls=%d, want 0", got)
	}
}
