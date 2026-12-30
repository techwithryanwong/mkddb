package mkddb

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestHistoryAutoModeNoPreImageWithoutSnapshot(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{HistoryMode: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE wp1_auto (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	for i := 1; i <= 10; i++ {
		mustExec(t, db, `INSERT INTO wp1_auto VALUES (?, ?)`, i, i)
	}
	mustExec(t, db, `UPDATE wp1_auto SET v = 99 WHERE id = 3`)
	mustExec(t, db, `DELETE FROM wp1_auto WHERE id = 4`)
	tbl := db.tables["wp1_auto"]
	tbl.mu.RLock()
	histEntries := 0
	for _, entries := range tbl.rowHist {
		histEntries += len(entries)
	}
	tbl.mu.RUnlock()
	if histEntries != 0 {
		t.Fatalf("auto mode recorded %d pre-images without snapshot/tx", histEntries)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if st, err := os.Stat(filepath.Join(dir, "wp1_auto.hist")); err != nil {
		t.Fatal(err)
	} else if st.Size() != 0 {
		t.Fatalf("auto mode .hist size = %d, want 0", st.Size())
	}
}

func TestHistoryAutoSnapshotStillExact(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{HistoryMode: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE wp1_autosnap (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	mustExec(t, db, `INSERT INTO wp1_autosnap VALUES (1, 10), (2, 20), (3, 30)`)
	v0 := db.SnapshotVersion()
	snap := db.SnapshotView(v0)
	mustExec(t, db, `UPDATE wp1_autosnap SET v = 111 WHERE id = 1`)
	mustExec(t, db, `DELETE FROM wp1_autosnap WHERE id = 2`)
	mustExec(t, db, `INSERT INTO wp1_autosnap VALUES (4, 40)`)
	rs, err := snap.Query(`SELECT id, v FROM wp1_autosnap ORDER BY id`)
	if err != nil {
		t.Fatalf("snapshot query: %v", err)
	}
	if len(rs.Rows) != 3 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[0][1]) != 10 ||
		asI64(t, rs.Rows[1][0]) != 2 || asI64(t, rs.Rows[2][0]) != 3 {
		t.Fatalf("auto snapshot rows = %v", rs.Rows)
	}
	snap.ReleaseSnapshot()
	// Capture another snapshot before the next write so auto mode records its
	// pre-image, then verify across restart while it is active.
	v1 := db.SnapshotVersion()
	snap2 := db.SnapshotView(v1)
	mustExec(t, db, `UPDATE wp1_autosnap SET v = 112 WHERE id = 1`)
	if rs, err := snap2.Query(`SELECT v FROM wp1_autosnap WHERE id = 1`); err != nil || asI64(t, rs.Rows[0][0]) != 111 {
		t.Fatalf("active snapshot before close rows=%v err=%v", rs, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := OpenWithOptions(dir, OpenOptions{HistoryMode: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	rs2, err := db2.SnapshotAtVersion(v1, `SELECT v FROM wp1_autosnap WHERE id = 1`)
	if err != nil || len(rs2.Rows) != 1 || asI64(t, rs2.Rows[0][0]) != 111 {
		t.Fatalf("auto snapshot after restart rows=%v err=%v", rs2, err)
	}
}

func TestDeltaHistRoundTripAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE wp1_delta (id BIGINT PRIMARY KEY, a CHAR(64), b CHAR(64), c CHAR(64), n INT NOT NULL)`)
	va := strings.Repeat("A", 32)
	vb := strings.Repeat("B", 32)
	vc := strings.Repeat("C", 32)
	for i := 1; i <= 5; i++ {
		mustExec(t, db, `INSERT INTO wp1_delta VALUES (?, ?, ?, ?, ?)`, i, va, vb, vc, i)
	}
	v0 := db.SnapshotVersion()
	for round := 1; round <= 30; round++ {
		mustExec(t, db, `UPDATE wp1_delta SET n = ? WHERE id = ?`, round, (round%5)+1)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	histPath := filepath.Join(dir, "wp1_delta.hist")
	st, err := os.Stat(histPath)
	if err != nil {
		t.Fatal(err)
	}
	schema, _ := db.TableSchema("wp1_delta")
	estimateV1 := int64(35) * int64(16+schema.RowWidth)
	if st.Size() >= estimateV1/2 {
		t.Fatalf("v2 delta .hist size = %d, expected well below v1 estimate %d", st.Size(), estimateV1)
	}
	if err := CheckHistoryFile(histPath, schema); err != nil {
		t.Fatalf("delta hist alignment: %v", err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	latest := mustQuery(t, db2, `SELECT n FROM wp1_delta WHERE id = 1`)
	if asI64(t, latest.Rows[0][0]) != 30 {
		t.Fatalf("latest n=%v want 30", latest.Rows[0][0])
	}
	// Append more delta records after a load (without releasing an active
	// snapshot, which prunes history) and round-trip again.
	mustExec(t, db2, `UPDATE wp1_delta SET n = 777 WHERE id = 1`)
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	db3, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db3.Close()
	rs3, err := db3.SnapshotAtVersion(v0, `SELECT a, n FROM wp1_delta WHERE id = 1`)
	if err != nil || len(rs3.Rows) != 1 || asStr(rs3.Rows[0][0]) != va || asI64(t, rs3.Rows[0][1]) != 1 {
		t.Fatalf("snapshot after appended delta rows=%v err=%v", rs3, err)
	}
	if got := mustQueryOne(t, db3, `SELECT n FROM wp1_delta WHERE id = 1`); got != int64(777) {
		t.Fatalf("latest n=%v want 777", got)
	}
}

func TestHistoryAutoRestartSnapshotCertification(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{HistoryMode: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE wp1_autocert (id BIGINT PRIMARY KEY, a CHAR(64), b CHAR(64), c CHAR(64), n INT NOT NULL)`)
	va := strings.Repeat("A", 32)
	vb := strings.Repeat("B", 32)
	vc := strings.Repeat("C", 32)
	for i := 1; i <= 8; i++ {
		mustExec(t, db, `INSERT INTO wp1_autocert VALUES (?, ?, ?, ?, ?)`, i, va, vb, vc, i)
	}
	v0 := db.SnapshotVersion()
	snap0 := db.SnapshotView(v0)
	expected0 := mustQuery(t, snap0, `SELECT id, a, b, c, n FROM wp1_autocert ORDER BY id`)
	for round := 1; round <= 40; round++ {
		mustExec(t, db, `UPDATE wp1_autocert SET n = ? WHERE id = ?`, round, (round%8)+1)
	}
	v1 := db.SnapshotVersion()
	expected1 := mustQuery(t, db, `SELECT id, a, b, c, n FROM wp1_autocert ORDER BY id`)
	mid := mustQuery(t, snap0, `SELECT id, a, b, c, n FROM wp1_autocert ORDER BY id`)
	if !reflect.DeepEqual(mid.Rows, expected0.Rows) {
		t.Fatalf("active auto snapshot rows changed before close: got %v want %v", mid.Rows, expected0.Rows)
	}
	mustExec(t, db, `DELETE FROM wp1_autocert WHERE id = 2`)
	mustExec(t, db, `INSERT INTO wp1_autocert VALUES (9, ?, ?, ?, ?)`, vc, vc, vc, 99)
	mustExec(t, db, `UPDATE wp1_autocert SET a = ? WHERE id = 3`, vc)
	schema, err := db.TableSchema("wp1_autocert")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	histPath := filepath.Join(dir, "wp1_autocert.hist")
	st, err := os.Stat(histPath)
	if err != nil {
		t.Fatal(err)
	}
	estimateV1 := int64(44) * int64(16+schema.RowWidth)
	if st.Size() >= estimateV1/2 {
		t.Fatalf("auto v2 delta .hist size = %d, expected well below v1 estimate %d", st.Size(), estimateV1)
	}
	if err := CheckHistoryFile(histPath, schema); err != nil {
		t.Fatalf("auto delta hist alignment: %v", err)
	}
	hdr := make([]byte, 9)
	f, err := os.Open(histPath)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.ReadAt(hdr, 0)
	_ = f.Close()
	if hdr[8] != 2 {
		t.Fatalf("auto .hist version = %d, want 2", hdr[8])
	}
	db2, err := OpenWithOptions(dir, OpenOptions{HistoryMode: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if db2.HistoryDisabled() {
		t.Fatal("reopened auto database reports history disabled")
	}
	restartView := db2.SnapshotView(v0)
	defer restartView.ReleaseSnapshot()
	viewRows, err := restartView.Query(`SELECT id, a, b, c, n FROM wp1_autocert ORDER BY id`)
	if err != nil {
		t.Fatalf("restart snapshot view v%d: %v", v0, err)
	}
	if !reflect.DeepEqual(viewRows.Rows, expected0.Rows) {
		t.Fatalf("restart snapshot view v%d mismatch:\ngot  %v\nwant %v", v0, viewRows.Rows, expected0.Rows)
	}
	for _, tc := range []struct {
		version uint64
		want    [][]any
	}{
		{v0, expected0.Rows},
		{v1, expected1.Rows},
	} {
		rs, err := db2.SnapshotAtVersion(tc.version, `SELECT id, a, b, c, n FROM wp1_autocert ORDER BY id`)
		if err != nil {
			t.Fatalf("restart snapshot v%d: %v", tc.version, err)
		}
		if !reflect.DeepEqual(rs.Rows, tc.want) {
			t.Fatalf("restart snapshot v%d mismatch:\ngot  %v\nwant %v", tc.version, rs.Rows, tc.want)
		}
	}
	restartView.ReleaseSnapshot()
	latest := mustQuery(t, db2, `SELECT id FROM wp1_autocert ORDER BY id`)
	wantIDs := []int64{1, 3, 4, 5, 6, 7, 8, 9}
	if len(latest.Rows) != len(wantIDs) {
		t.Fatalf("latest ids = %v, want %v", latest.Rows, wantIDs)
	}
	for i, id := range wantIDs {
		if asI64(t, latest.Rows[i][0]) != id {
			t.Fatalf("latest ids = %v, want %v", latest.Rows, wantIDs)
		}
	}
}

func TestDoctorHistAlignmentV1V2(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE wp1_align (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	mustExec(t, db, `INSERT INTO wp1_align VALUES (1, 10)`)
	v0 := db.SnapshotVersion()
	mustExec(t, db, `UPDATE wp1_align SET v = 20 WHERE id = 1`)
	schema, _ := db.TableSchema("wp1_align")
	histPath := filepath.Join(dir, "wp1_align.hist")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := CheckHistoryFile(histPath, schema); err != nil {
		t.Fatalf("v2 hist rejected: %v", err)
	}
	hdr := make([]byte, 9)
	f, _ := os.Open(histPath)
	_, _ = f.ReadAt(hdr, 0)
	_ = f.Close()
	if hdr[8] != 2 {
		t.Fatalf("default .hist version = %d, want 2", hdr[8])
	}
	// Rewrite the same table history as a v1 (fixed full-row) file and ensure
	// both the validator and loadHistory accept it.
	oldRow, err := EncodeRow(schema, map[string]any{"id": int64(1), "v": int64(10)}, StatusLive)
	if err != nil {
		t.Fatal(err)
	}
	v1 := v0 + 1
	rec := make([]byte, 16+len(oldRow))
	binary.LittleEndian.PutUint64(rec[0:8], v1)
	binary.LittleEndian.PutUint64(rec[8:16], 0)
	copy(rec[16:], oldRow)
	v1Data := make([]byte, 0, 16+len(rec))
	v1Hdr := make([]byte, 16)
	copy(v1Hdr, []byte(histMagic))
	v1Hdr[8] = 1
	v1Data = append(v1Data, v1Hdr...)
	v1Data = append(v1Data, rec...)
	if err := os.WriteFile(histPath, v1Data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := CheckHistoryFile(histPath, schema); err != nil {
		t.Fatalf("v1 hist rejected: %v", err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatalf("open v1 hist: %v", err)
	}
	rs, err := db2.SnapshotAtVersion(v0, `SELECT v FROM wp1_align WHERE id = 1`)
	if err != nil || len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 10 {
		t.Fatalf("v1 snapshot rows=%v err=%v", rs, err)
	}
	mustExec(t, db2, `UPDATE wp1_align SET v = 30 WHERE id = 1`)
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	if err := CheckHistoryFile(histPath, schema); err != nil {
		t.Fatalf("v1 hist after append invalid: %v", err)
	}
	// Unsupported version must be reported.
	bad := append([]byte(nil), v1Hdr...)
	bad[8] = 9
	if err := os.WriteFile(histPath, bad, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := CheckHistoryFile(histPath, schema); err == nil {
		t.Fatal("expected unsupported history version error")
	}
}
