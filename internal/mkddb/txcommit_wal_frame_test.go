package mkddb

import (
	"os"
	"path/filepath"
	"testing"
)

func tableWALFrameTypes(t *testing.T, tbl *Table) map[byte]int {
	t.Helper()
	data, err := os.ReadFile(tbl.walPath)
	if err != nil {
		t.Fatalf("read WAL: %v", err)
	}
	counts := map[byte]int{}
	off := 0
	for off < len(data) {
		fr, next, err := decodeWalFrame(data, off)
		if err != nil {
			break
		}
		counts[fr.Type]++
		off = next
	}
	return counts
}

func TestWalTxCommitRecovery(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE wp1_txc (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	mustExec(t, db, `INSERT INTO wp1_txc VALUES (1, 10)`)
	s := db.NewSession()
	mustExec(t, s, `BEGIN`)
	mustExec(t, s, `UPDATE wp1_txc SET v = 110 WHERE id = 1`)
	mustExec(t, s, `COMMIT`)
	tbl := db.tables["wp1_txc"]
	counts := tableWALFrameTypes(t, tbl)
	if counts[walTxCommit] == 0 {
		t.Fatalf("WAL missing walTxCommit frame (types=%v)", counts)
	}
	if st, err := os.Stat(commitLogPath(dir)); err == nil && st.Size() != 0 {
		t.Fatalf("txcommit.log written in default mode: size=%d", st.Size())
	}
	crashDir := copyDBDirForCrash(t, dir)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(crashDir)
	if err != nil {
		t.Fatalf("recover crash copy: %v", err)
	}
	defer db2.Close()
	if got := mustQueryOne(t, db2, `SELECT v FROM wp1_txc WHERE id = 1`); got != int64(110) {
		t.Fatalf("recovered v=%v, want 110", got)
	}
}

func TestWalTxUncommittedRevertWithNewFrame(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE wp1_uncomm (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	mustExec(t, db, `INSERT INTO wp1_uncomm VALUES (1, 5)`)
	s := db.NewSession()
	mustExec(t, s, `BEGIN`)
	mustExec(t, s, `UPDATE wp1_uncomm SET v = 50 WHERE id = 1`)
	crashDir := copyDBDirForCrash(t, dir)
	db2, err := Open(crashDir)
	if err != nil {
		t.Fatalf("open crash copy: %v", err)
	}
	defer db2.Close()
	if got := mustQueryOne(t, db2, `SELECT v FROM wp1_uncomm WHERE id = 1`); got != int64(5) {
		t.Fatalf("uncommitted tx was not reverted: v=%v want 5", got)
	}
	_ = db.RollbackTransaction()
	_ = db.Close()
}

func TestLegacyCommitLogStillRecovered(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE wp1_legacy (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	mustExec(t, db, `INSERT INTO wp1_legacy VALUES (1, 5)`)
	s := db.NewSession()
	mustExec(t, s, `BEGIN`)
	mustExec(t, s, `UPDATE wp1_legacy SET v = 99 WHERE id = 1`)
	txID := s.txID
	if txID == "" {
		t.Fatal("empty explicit txID")
	}
	crashDir := copyDBDirForCrash(t, dir)
	if err := os.WriteFile(filepath.Join(crashDir, "txcommit.log"), []byte(txID+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(crashDir)
	if err != nil {
		t.Fatalf("open legacy crash copy: %v", err)
	}
	defer db2.Close()
	if got := mustQueryOne(t, db2, `SELECT v FROM wp1_legacy WHERE id = 1`); got != int64(99) {
		t.Fatalf("legacy commit log tx not recovered: v=%v want 99", got)
	}
	_ = db.RollbackTransaction()
	_ = db.Close()
}

func TestExplicitCommitSingleBarrier(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, `CREATE TABLE wp1_barrier (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	mustExec(t, db, `INSERT INTO wp1_barrier VALUES (1, 1), (2, 2)`)
	s := db.NewSession()
	mustExec(t, s, `BEGIN`)
	for i := 0; i < 5; i++ {
		mustExec(t, s, `UPDATE wp1_barrier SET v = ? WHERE id = 1`, 10+i)
		mustExec(t, s, `UPDATE wp1_barrier SET v = ? WHERE id = 2`, 20+i)
	}
	before := db.WritePathCounters()
	mustExec(t, s, `COMMIT`)
	after := db.WritePathCounters()
	if delta := after.WALSyncCalls - before.WALSyncCalls; delta != 1 {
		t.Fatalf("explicit COMMIT WAL sync calls = %d, want 1", delta)
	}
	if st, err := os.Stat(commitLogPath(dir)); err == nil && st.Size() != 0 {
		t.Fatalf("txcommit.log opened/filled on default explicit commit: size=%d", st.Size())
	}
	if got := mustQueryOne(t, db, `SELECT v FROM wp1_barrier WHERE id = 1`); got != int64(14) {
		t.Fatalf("row 1 v=%v want 14", got)
	}
	if got := mustQueryOne(t, db, `SELECT v FROM wp1_barrier WHERE id = 2`); got != int64(24) {
		t.Fatalf("row 2 v=%v want 24", got)
	}
}
