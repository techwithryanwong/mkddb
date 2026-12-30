package mkddb

import (
	"os"
	"testing"
)

func TestCommitDoesNotReadBackWAL(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, `CREATE TABLE wp1_noread (id BIGINT PRIMARY KEY, v INT NOT NULL, pad CHAR(64) NOT NULL)`)
	pad := "abcdefghijklmnopqrstuvwxyz0123456789"
	for i := 1; i <= 20; i++ {
		mustExec(t, db, `INSERT INTO wp1_noread VALUES (?, ?, ?)`, i, i, pad)
	}
	for i := 1; i <= 20; i++ {
		mustExec(t, db, `UPDATE wp1_noread SET v = ? WHERE id = ?`, i*10, i)
	}
	if c := db.WritePathCounters(); c.WALReadbackBytes != 0 {
		t.Fatalf("WALReadbackBytes after normal commits = %d, want 0", c.WALReadbackBytes)
	}
	db.SetWALCompression(true)
	for i := 1; i <= 20; i++ {
		mustExec(t, db, `UPDATE wp1_noread SET v = ? WHERE id = ?`, i*100, i)
	}
	if c := db.WritePathCounters(); c.WALReadbackBytes != 0 {
		t.Fatalf("WALReadbackBytes with compressed WAL = %d, want 0", c.WALReadbackBytes)
	}
	rs := mustQuery(t, db, `SELECT COUNT(*), SUM(v) FROM wp1_noread`)
	if asI64(t, rs.Rows[0][0]) != 20 || asI64(t, rs.Rows[0][1]) != 20*21/2*100 {
		t.Fatalf("rows after compressed commits = %v", rs.Rows)
	}
}

func TestApplyInMemoryMatchesWALRecovery(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE wp1_apply (id BIGINT PRIMARY KEY, v INT NOT NULL, name CHAR(24) NOT NULL)`)
	for i := 1; i <= 100; i++ {
		mustExec(t, db, `INSERT INTO wp1_apply VALUES (?, ?, ?)`, i, i*7, "row")
	}
	schema, err := db.TableSchema("wp1_apply")
	if err != nil {
		t.Fatal(err)
	}
	rs := mustQuery(t, db, `SELECT id, v, name FROM wp1_apply ORDER BY id`)
	before := make([]string, len(rs.Rows))
	for i, r := range rs.Rows {
		before[i] = fmtRows([][]any{r})
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	fdb := dir + "/wp1_apply.fdb"
	st, err := os.Stat(fdb)
	if err != nil {
		t.Fatal(err)
	}
	wantSize := int64(HeaderSize) + 100*int64(schema.RowWidth)
	if st.Size() != wantSize {
		t.Fatalf(".fdb size = %d, want %d (4096 + 100*%d)", st.Size(), wantSize, schema.RowWidth)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	rs2 := mustQuery(t, db2, `SELECT id, v, name FROM wp1_apply ORDER BY id`)
	if len(rs2.Rows) != 100 {
		t.Fatalf("reopened rows = %d, want 100", len(rs2.Rows))
	}
	for i, r := range rs2.Rows {
		if got := fmtRows([][]any{r}); got != before[i] {
			t.Fatalf("row %d mismatch after reopen: got %s want %s", i, got, before[i])
		}
	}
}

func TestGrowDataFileOnlyOnNewHighSlot(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, `CREATE TABLE wp1_grow (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	for i := 1; i <= 5; i++ {
		mustExec(t, db, `INSERT INTO wp1_grow VALUES (?, ?)`, i, i)
	}
	schema, _ := db.TableSchema("wp1_grow")
	fdb := dir + "/wp1_grow.fdb"
	want5 := int64(HeaderSize) + 5*int64(schema.RowWidth)
	st, err := os.Stat(fdb)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() != want5 {
		t.Fatalf("initial .fdb size = %d, want %d", st.Size(), want5)
	}
	// Overwriting existing slots must not grow the file.
	for round := 1; round <= 25; round++ {
		mustExec(t, db, `UPDATE wp1_grow SET v = ? WHERE id = ?`, round, (round%5)+1)
	}
	st, _ = os.Stat(fdb)
	if st.Size() != want5 {
		t.Fatalf(".fdb grew on in-place updates: %d -> %d", want5, st.Size())
	}
	// A new high slot grows the file by exactly one row width.
	mustExec(t, db, `INSERT INTO wp1_grow VALUES (6, 60)`)
	want6 := want5 + int64(schema.RowWidth)
	st, _ = os.Stat(fdb)
	if st.Size() != want6 {
		t.Fatalf(".fdb size after new high slot = %d, want %d", st.Size(), want6)
	}
	tbl := db.tables["wp1_grow"]
	tbl.mu.RLock()
	slotCount := tbl.slotCount
	mmapOK := tbl.mmapOK
	tbl.mu.RUnlock()
	if slotCount != 6 || !mmapOK {
		t.Fatalf("slotCount=%d mmapOK=%v, want 6/true", slotCount, mmapOK)
	}
	if got := mustQueryOne(t, db, `SELECT v FROM wp1_grow WHERE id = 6`); got != int64(60) {
		t.Fatalf("row 6 v=%v, want 60", got)
	}
}
