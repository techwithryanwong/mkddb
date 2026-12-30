package mkddb

import (
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestKillMidWriteRecoveryMatchesState(t *testing.T) {
	if os.Getenv("MKDD_KILL_HELPER") == "1" {
		dir := os.Getenv("MKDD_KILL_DIR")
		db, err := Open(dir)
		if err != nil {
			fmt.Fprintln(os.Stderr, "helper open:", err)
			os.Exit(1)
		}
		for round := 1; round <= 5; round++ {
			for i := 1; i <= 40; i++ {
				if _, err := db.Exec(`UPDATE wp1_kill SET v = ? WHERE id = ?`, round*100+i, i); err != nil {
					fmt.Fprintln(os.Stderr, "helper update:", err)
					os.Exit(1)
				}
			}
		}
		os.Exit(9)
	}
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE wp1_kill (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	for i := 1; i <= 40; i++ {
		mustExec(t, db, `INSERT INTO wp1_kill VALUES (?, 0)`, i)
	}
	v0 := db.SnapshotVersion()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestKillMidWriteRecoveryMatchesState$")
	cmd.Env = append(os.Environ(), "MKDD_KILL_HELPER=1", "MKDD_KILL_DIR="+dir)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("helper exited cleanly, expected abrupt exit: %s", out)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen after crash: %v (helper output: %s)", err, out)
	}
	defer db2.Close()
	rs := mustQuery(t, db2, `SELECT id, v FROM wp1_kill ORDER BY id`)
	if len(rs.Rows) != 40 {
		t.Fatalf("rows after crash = %d, want 40", len(rs.Rows))
	}
	for i, r := range rs.Rows {
		want := int64(500 + i + 1)
		if asI64(t, r[0]) != int64(i+1) || asI64(t, r[1]) != want {
			t.Fatalf("latest row %d = %v, want (%d,%d)", i, r, i+1, want)
		}
	}
	snapRS, err := db2.SnapshotAtVersion(v0, `SELECT id, v FROM wp1_kill ORDER BY id`)
	if err != nil {
		t.Fatalf("snapshot after crash: %v", err)
	}
	if len(snapRS.Rows) != 40 {
		t.Fatalf("snapshot rows = %d, want 40", len(snapRS.Rows))
	}
	for i, r := range snapRS.Rows {
		if asI64(t, r[0]) != int64(i+1) || asI64(t, r[1]) != 0 {
			t.Fatalf("snapshot row %d = %v, want (%d,0)", i, r, i+1)
		}
	}
	schema, _ := db2.TableSchema("wp1_kill")
	histPath := filepath.Join(dir, "wp1_kill.hist")
	if err := CheckHistoryFile(histPath, schema); err != nil {
		t.Fatalf("history alignment after crash: %v", err)
	}
}

func TestDirtyFlushBoundsSyscalls(t *testing.T) {
	db, dir := openTestDB(t)
	mustExec(t, db, `CREATE TABLE wp1_dirty (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	for i := 1; i <= 100; i++ {
		mustExec(t, db, `INSERT INTO wp1_dirty VALUES (?, ?)`, i, i)
	}
	before := db.WritePathCounters()
	const updates = 300
	start := time.Now()
	for i := 0; i < updates; i++ {
		mustExec(t, db, `UPDATE wp1_dirty SET v = ? WHERE id = ?`, i, (i%100)+1)
	}
	elapsed := time.Since(start)
	after := db.WritePathCounters()
	commits := int64(updates)
	fdbCalls := after.FDBWriteCalls - before.FDBWriteCalls
	histCalls := after.HistWriteCalls - before.HistWriteCalls
	maxFDB := int64(elapsed/(50*time.Millisecond)) + 5
	if fdbCalls >= commits || fdbCalls > maxFDB {
		t.Fatalf("fdb_write_calls = %d over %d commits (%v elapsed, bound %d); write-behind should coalesce dirty flushes", fdbCalls, commits, elapsed, maxFDB)
	}
	maxHist := int64(elapsed/(10*time.Millisecond)) + 5
	if histCalls >= commits || histCalls > maxHist {
		t.Fatalf("hist_write_calls = %d over %d commits (%v elapsed, bound %d); history writes should be batched", histCalls, commits, elapsed, maxHist)
	}
	tbl := db.tables["wp1_dirty"]
	if err := db.CheckpointAllParallel(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	tbl.mu.RLock()
	dirtyBytes := tbl.dirtyBytes
	histBufLen := len(tbl.histBuf)
	tbl.mu.RUnlock()
	if dirtyBytes != 0 || histBufLen != 0 {
		t.Fatalf("after checkpoint dirtyBytes=%d histBuf=%d, want 0/0", dirtyBytes, histBufLen)
	}
	if st, err := os.Stat(filepath.Join(dir, "wp1_dirty.hist")); err != nil || st.Size() == 0 {
		t.Fatalf("expected persisted history after checkpoint: st=%v err=%v", st, err)
	}
}

func TestSnapshotHistoryAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE wp1_restart (id BIGINT PRIMARY KEY, a CHAR(32) NOT NULL, b INT NOT NULL)`)
	mustExec(t, db, `INSERT INTO wp1_restart VALUES (1, 'one', 10), (2, 'two', 20), (3, 'three', 30)`)
	v0 := db.SnapshotVersion()
	pad := "abcdefghijklmnopqrstuvwxyz012345"
	for i := 0; i < 20; i++ {
		mustExec(t, db, `UPDATE wp1_restart SET a = ?, b = ? WHERE id = 2`, pad, 20+i)
		mustExec(t, db, `UPDATE wp1_restart SET b = ? WHERE id = 3`, 30+i)
	}
	mustExec(t, db, `DELETE FROM wp1_restart WHERE id = 1`)
	mustExec(t, db, `INSERT INTO wp1_restart VALUES (4, 'four', 40)`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	histPath := filepath.Join(dir, "wp1_restart.hist")
	hdr := make([]byte, 9)
	f, err := os.Open(histPath)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.ReadAt(hdr, 0)
	_ = f.Close()
	if string(hdr[:8]) != histMagic || hdr[8] != histFormatV2 {
		t.Fatalf("history header = %q v%d, want %s v2", hdr[:8], hdr[8], histMagic)
	}
	schema, _ := db2.TableSchema("wp1_restart")
	if err := CheckHistoryFile(histPath, schema); err != nil {
		t.Fatalf("hist alignment: %v", err)
	}
	rs, err := db2.SnapshotAtVersion(v0, `SELECT id, a, b FROM wp1_restart ORDER BY id`)
	if err != nil {
		t.Fatalf("snapshot after restart: %v", err)
	}
	if len(rs.Rows) != 3 || asI64(t, rs.Rows[0][0]) != 1 || asStr(rs.Rows[0][1]) != "one" ||
		asI64(t, rs.Rows[0][2]) != 10 || asI64(t, rs.Rows[1][0]) != 2 || asStr(rs.Rows[1][1]) != "two" ||
		asI64(t, rs.Rows[1][2]) != 20 || asI64(t, rs.Rows[2][0]) != 3 || asI64(t, rs.Rows[2][2]) != 30 {
		t.Fatalf("restarted snapshot rows = %v", rs.Rows)
	}
	latest := mustQuery(t, db2, `SELECT id, a, b FROM wp1_restart ORDER BY id`)
	if len(latest.Rows) != 3 || asI64(t, latest.Rows[0][0]) != 2 || asStr(latest.Rows[0][1]) != pad ||
		asI64(t, latest.Rows[0][2]) != 39 || asI64(t, latest.Rows[1][0]) != 3 || asI64(t, latest.Rows[1][2]) != 49 ||
		asI64(t, latest.Rows[2][0]) != 4 {
		t.Fatalf("latest rows after restart = %v", latest.Rows)
	}
}

func TestDoctorHistAlignmentAfterCrash(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE wp1_doctor (id BIGINT PRIMARY KEY, a CHAR(16), v INT)`)
	mustExec(t, db, `INSERT INTO wp1_doctor VALUES (1, 'x', 1), (2, 'y', 2)`)
	v0 := db.SnapshotVersion()
	mustExec(t, db, `UPDATE wp1_doctor SET v = 11 WHERE id = 1`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	histPath := filepath.Join(dir, "wp1_doctor.hist")
	schema, _ := db.TableSchema("wp1_doctor")
	if err := CheckHistoryFile(histPath, schema); err != nil {
		t.Fatalf("baseline hist invalid: %v", err)
	}
	// Simulate a torn history write tail after a crash.
	f, err := os.OpenFile(histPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	var partial [7]byte
	binary.LittleEndian.PutUint64([]byte{1, 2, 3, 4, 5, 6, 7, 0}, 9)
	_, _ = f.Write(partial[:])
	_ = f.Close()
	if err := CheckHistoryFile(histPath, schema); err == nil {
		t.Fatal("expected doctor check to flag torn history tail before open")
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatalf("open with torn hist tail: %v", err)
	}
	defer db2.Close()
	if err := CheckHistoryFile(histPath, schema); err != nil {
		t.Fatalf("history not truncated to valid alignment: %v", err)
	}
	rs, err := db2.SnapshotAtVersion(v0, `SELECT v FROM wp1_doctor WHERE id = 1`)
	if err != nil || len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 1 {
		t.Fatalf("snapshot after truncated hist tail rows=%v err=%v", rs, err)
	}
}
