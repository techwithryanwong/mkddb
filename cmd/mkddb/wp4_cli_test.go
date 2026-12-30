package main

import (
	"bytes"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"world.local/playground/internal/mkddb"
)

func TestPrintUsageWP4Flags(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdout
	os.Stdout = w
	printUsage()
	_ = w.Close()
	os.Stdout = old
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	for _, want := range []string{
		"--history on|auto|off",
		"--no-history",
		"--history-max-bytes N",
		"--checkpoint-interval 60s",
		"--wal-checkpoint-bytes 67108864",
		"--gc-percent N",
		"--mem-limit N",
		"--auto-optimize",
		"vacuum [--table TABLE] [--json]",
		"VACUUM TOMBSTONES",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("help missing %q", want)
		}
	}
}

func TestCLIOpenOptionsHistoryMode(t *testing.T) {
	on := cliOpenOptions("on", 99, true)
	if on.DisableHistory || on.HistoryMode != "on" || on.HistoryMaxBytes != 99 || !on.DisableBinlog {
		t.Fatalf("on options = %+v", on)
	}
	auto := cliOpenOptions("auto", 0, false)
	if auto.DisableHistory || auto.HistoryMode != "auto" {
		t.Fatalf("auto options = %+v", auto)
	}
	off := cliOpenOptions("off", 0, false)
	if !off.DisableHistory || off.HistoryMode != "off" {
		t.Fatalf("off options = %+v", off)
	}

	dir := t.TempDir()
	db, err := mkddb.OpenWithOptions(dir, cliOpenOptions("off", 0, false))
	if err != nil {
		t.Fatal(err)
	}
	if !db.HistoryDisabled() {
		t.Fatal("HistoryMode off should disable history")
	}
	_ = db.Close()

	db, err = mkddb.OpenWithOptions(filepath.Join(dir, "auto"), cliOpenOptions("auto", 0, false))
	if err != nil {
		t.Fatal(err)
	}
	if db.HistoryDisabled() {
		t.Fatal("HistoryMode auto should keep history available")
	}
	_ = db.Close()
}

func TestServeCheckpointDefaults(t *testing.T) {
	interval, wal := applyServeCheckpointDefaults("exec", 0, false, 0, false)
	if interval != 0 || wal != 0 {
		t.Fatalf("one-shot defaults = %s / %d, want 0", interval, wal)
	}
	interval, wal = applyServeCheckpointDefaults("serve", 0, false, 0, false)
	if interval != 60*time.Second || wal != 64<<20 {
		t.Fatalf("serve defaults = %s / %d", interval, wal)
	}
	interval, wal = applyServeCheckpointDefaults("serve", 0, true, 0, true)
	if interval != 0 || wal != 0 {
		t.Fatalf("explicit serve zeros = %s / %d", interval, wal)
	}
	interval, wal = applyServeCheckpointDefaults("import", 0, false, 0, false)
	if interval != 0 || wal != 0 {
		t.Fatalf("import defaults = %s / %d, want 0", interval, wal)
	}
}

func TestDoctorHistV1AndV2(t *testing.T) {
	dir := t.TempDir()
	dbDir := filepath.Join(dir, "db")
	db, err := mkddb.Open(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE t (id BIGINT PRIMARY KEY, name CHAR(8), n INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO t VALUES (1, 'alice', 10)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE t SET n = 11 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	sch, err := db.TableSchema("t")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	_, _, hist := mkddb.TableFilePaths(dbDir, sch)
	st, err := os.Stat(hist)
	if err != nil {
		t.Fatalf("engine hist missing: %v", err)
	}
	if st.Size() <= 16 {
		t.Fatalf("engine hist too small: %d", st.Size())
	}
	if err := checkHistorySidecar(hist, sch); err != nil {
		t.Fatalf("engine hist sidecar: %v", err)
	}

	db, err = mkddb.OpenWithOptions(dbDir, mkddb.OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := runDoctor(db, dbDir, true); err != nil {
		_ = db.Close()
		t.Fatalf("doctor engine hist: %v", err)
	}
	_ = db.Close()

	v1 := encodeTestHistV1(sch, 2, 0)
	if err := os.WriteFile(hist, v1, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := checkHistorySidecar(hist, sch); err != nil {
		t.Fatalf("v1 sidecar: %v", err)
	}
	db, err = mkddb.OpenWithOptions(dbDir, mkddb.OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := runDoctor(db, dbDir, true); err != nil {
		_ = db.Close()
		t.Fatalf("doctor v1: %v", err)
	}
	_ = db.Close()

	v2 := encodeTestHistV2(t, sch, []testHistDelta{
		{version: 2, slot: 0, cols: []int{2}},
		{version: 3, slot: 0, cols: []int{1}, nulls: []int{1}},
	})
	if err := os.WriteFile(hist, v2, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := checkHistorySidecar(hist, sch); err != nil {
		t.Fatalf("v2 sidecar: %v", err)
	}
	db, err = mkddb.OpenWithOptions(dbDir, mkddb.OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := runDoctor(db, dbDir, true); err != nil {
		_ = db.Close()
		t.Fatalf("doctor v2: %v", err)
	}
	_ = db.Close()

	bad := append([]byte{}, v2...)
	bad = append(bad, 0x00)
	if err := os.WriteFile(hist, bad, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := checkHistorySidecar(hist, sch); err == nil {
		t.Fatal("expected truncated/unaligned v2 history to fail")
	}
}

func TestHistoryAutoSkipsPreImagesWithoutSnapshot(t *testing.T) {
	dir := t.TempDir()
	db, err := mkddb.OpenWithOptions(dir, cliOpenOptions("auto", 0, false))
	if err != nil {
		t.Fatal(err)
	}
	if db.HistoryDisabled() {
		t.Fatal("auto mode should not disable history")
	}
	if _, err := db.Exec(`CREATE TABLE t (id BIGINT PRIMARY KEY, n INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO t VALUES (1, 10)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE t SET n = 11 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	sch, err := db.TableSchema("t")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	_, _, hist := mkddb.TableFilePaths(dir, sch)
	st, err := os.Stat(hist)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if err == nil && st.Size() > 16 {
		t.Fatalf("auto mode wrote history without snapshot/tx: %d bytes", st.Size())
	}
}

func TestServeHistoryDefaults(t *testing.T) {
	if got := applyServeHistoryDefaults("serve", "on", false); got != "auto" {
		t.Fatalf("serve default history mode = %q, want auto", got)
	}
	if got := applyServeHistoryDefaults("serve", "on", true); got != "on" {
		t.Fatalf("explicit serve --history on = %q, want on", got)
	}
	if got := applyServeHistoryDefaults("serve", "off", true); got != "off" {
		t.Fatalf("explicit serve --history off = %q, want off", got)
	}
	if got := applyServeHistoryDefaults("exec", "on", false); got != "on" {
		t.Fatalf("one-shot exec default history mode = %q, want on", got)
	}
	if got := applyServeHistoryDefaults("import", "on", false); got != "on" {
		t.Fatalf("import default history mode = %q, want on", got)
	}
}

func TestServeAutoHistoryDoctorAndRestart(t *testing.T) {
	dir := t.TempDir()
	mode := applyServeHistoryDefaults("serve", "on", false)
	db, err := mkddb.OpenWithOptions(dir, cliOpenOptions(mode, 0, false))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE auto_cli (id BIGINT PRIMARY KEY, a CHAR(64), n INT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 6; i++ {
		if _, err := db.Exec(`INSERT INTO auto_cli VALUES (?, ?, ?)`, i, strings.Repeat("W", 20), i); err != nil {
			t.Fatal(err)
		}
	}
	v0 := db.SnapshotVersion()
	snap := db.SnapshotView(v0)
	want, err := snap.Query(`SELECT id, n FROM auto_cli ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE auto_cli SET n = 99 WHERE id = 2`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := mkddb.OpenWithOptions(dir, cliOpenOptions(mode, 0, false))
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	got, err := db2.SnapshotAtVersion(v0, `SELECT id, n FROM auto_cli ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Rows) != len(want.Rows) {
		t.Fatalf("auto snapshot rows after restart = %v, want %v", got.Rows, want.Rows)
	}
	for i := range want.Rows {
		if got.Rows[i][0] != want.Rows[i][0] || got.Rows[i][1] != want.Rows[i][1] {
			t.Fatalf("auto snapshot row %d = %v, want %v", i, got.Rows[i], want.Rows[i])
		}
	}
	if err := runDoctor(db2, dir, false); err != nil {
		t.Fatalf("doctor on auto v2 .hist: %v", err)
	}
}

func TestServeBackfillDefaultPersistedOverrideAndChurn(t *testing.T) {
	// serve keeps backfill_row OFF by default for MySQL-compatible
	// delete/reinsert state hashes; --backfill-row opts in.
	{
		dir := filepath.Join(t.TempDir(), "db")
		db, err := mkddb.OpenWithOptions(dir, mkddb.OpenOptions{DisableHistory: true})
		if err != nil {
			t.Fatal(err)
		}
		applyDBOptions(db, serveConfig{serveDefaults: true})
		if db.BackfillRowGlobalEnabled() {
			t.Fatal("serve default backfill_row should stay OFF for MySQL parity")
		}
		db.Close()
	}
	type churnResult struct {
		fdbBytes int64
		slots    uint64
		rowWidth int
	}
	runChurn := func(backfill bool) churnResult {
		t.Helper()
		dir := filepath.Join(t.TempDir(), "db")
		db, err := mkddb.OpenWithOptions(dir, mkddb.OpenOptions{DisableHistory: true})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if db.BackfillRowGlobalEnabled() {
			t.Fatal("engine default backfill_row should stay OFF without serve defaults")
		}
		flag := backfill
		applyDBOptions(db, serveConfig{serveDefaults: true, backfillRow: &flag})
		if got := db.BackfillRowGlobalEnabled(); got != backfill {
			t.Fatalf("backfillRow=%v backfill_row=%v, want %v", backfill, got, backfill)
		}
		if _, err := db.Exec(`CREATE TABLE churn (id BIGINT PRIMARY KEY AUTO_INCREMENT, payload CHAR(64))`); err != nil {
			t.Fatal(err)
		}
		batch := "INSERT INTO churn (payload) VALUES " + strings.TrimSuffix(strings.Repeat("('row-payload'),", 100), ",")
		for i := 0; i < 10; i++ {
			if _, err := db.Exec(batch); err != nil {
				t.Fatalf("insert batch %d: %v", i, err)
			}
		}
		if _, err := db.Exec(`DELETE FROM churn WHERE id > 500`); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 5; i++ {
			if _, err := db.Exec(batch); err != nil {
				t.Fatalf("reinsert batch %d: %v", i, err)
			}
		}
		sch, err := db.TableSchema("churn")
		if err != nil {
			t.Fatal(err)
		}
		stats, err := db.TableSlotStats("churn")
		if err != nil {
			t.Fatal(err)
		}
		st, err := os.Stat(filepath.Join(dir, "churn.fdb"))
		if err != nil {
			t.Fatal(err)
		}
		if stats.Live != 1000 {
			t.Fatalf("live rows after churn = %d, want 1000", stats.Live)
		}
		return churnResult{fdbBytes: st.Size(), slots: stats.Slots, rowWidth: sch.RowWidth}
	}
	on := runChurn(true)
	off := runChurn(false)
	t.Logf("delete/reinsert churn (1000 rows, 500 deleted + 500 reinserted, row_width=%d): backfill ON .fdb=%d bytes (slots=%d); OFF .fdb=%d bytes (slots=%d); saved %d bytes",
		on.rowWidth, on.fdbBytes, on.slots, off.fdbBytes, off.slots, off.fdbBytes-on.fdbBytes)
	if on.slots != 1000 || off.slots != 1500 {
		t.Fatalf("churn slots on=%d off=%d, want 1000/1500", on.slots, off.slots)
	}
	if on.fdbBytes != int64(mkddb.HeaderSize)+int64(on.slots)*int64(on.rowWidth) {
		t.Fatalf("ON .fdb size %d violates fixed-row math", on.fdbBytes)
	}
	if off.fdbBytes != int64(mkddb.HeaderSize)+int64(off.slots)*int64(off.rowWidth) {
		t.Fatalf("OFF .fdb size %d violates fixed-row math", off.fdbBytes)
	}
	if on.fdbBytes >= off.fdbBytes {
		t.Fatalf("serve default backfill did not reduce churn .fdb size: on=%d off=%d", on.fdbBytes, off.fdbBytes)
	}

	// Explicit --backfill-row off overrides the serve default.
	dir := filepath.Join(t.TempDir(), "db")
	db, err := mkddb.OpenWithOptions(dir, mkddb.OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatal(err)
	}
	offFlag := false
	applyDBOptions(db, serveConfig{serveDefaults: true, backfillRow: &offFlag})
	if db.BackfillRowGlobalEnabled() {
		t.Fatal("explicit --backfill-row off should override serve default")
	}
	_ = db.Close()

	// A persisted SET PERSIST backfill_row value wins over the serve default.
	for _, persisted := range []bool{false, true} {
		pdir := filepath.Join(t.TempDir(), "db")
		pdb, err := mkddb.OpenWithOptions(pdir, mkddb.OpenOptions{DisableHistory: true})
		if err != nil {
			t.Fatal(err)
		}
		val := "0"
		if persisted {
			val = "1"
		}
		if _, err := pdb.Exec(`SET PERSIST backfill_row = ` + val); err != nil {
			t.Fatal(err)
		}
		if err := pdb.Close(); err != nil {
			t.Fatal(err)
		}
		pdb2, err := mkddb.OpenWithOptions(pdir, mkddb.OpenOptions{DisableHistory: true})
		if err != nil {
			t.Fatal(err)
		}
		if applied := pdb2.SetDefaultBackfillRow(!persisted); applied {
			t.Fatalf("SetDefaultBackfillRow overrode persisted backfill_row=%v", persisted)
		}
		if got := pdb2.BackfillRowGlobalEnabled(); got != persisted {
			t.Fatalf("persisted backfill_row=%v got %v", persisted, got)
		}
		_ = pdb2.Close()
	}
}

func TestAutoOptimizeAfterBulkImportCSVAndLoadData(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	db, err := mkddb.OpenWithOptions(dir, mkddb.OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE bulk_imp (id BIGINT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(200), body TEXT, payload BLOB)`); err != nil {
		t.Fatal(err)
	}
	sch, err := db.TableSchema("bulk_imp")
	if err != nil {
		t.Fatal(err)
	}
	if sch.ColumnByName("body").Width != 65535 || sch.ColumnByName("payload").Width != 65535 {
		t.Fatalf("default TEXT/BLOB widths = %d/%d, want 65535", sch.ColumnByName("body").Width, sch.ColumnByName("payload").Width)
	}
	csvPath := filepath.Join(t.TempDir(), "bulk.csv")
	if err := os.WriteFile(csvPath, []byte("name,body,payload\nann,short,abc\nbob,longer body,xyz\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(csvPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ImportCSV("bulk_imp", f); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()
	schemaAfterImport, err := db.TableSchema("bulk_imp")
	if err != nil {
		t.Fatal(err)
	}
	if schemaAfterImport.ColumnByName("body").Width != 65535 || schemaAfterImport.ColumnByName("payload").Width != 65535 {
		t.Fatalf("import without --auto-optimize changed default TEXT/BLOB widths: %d/%d",
			schemaAfterImport.ColumnByName("body").Width, schemaAfterImport.ColumnByName("payload").Width)
	}
	dry, err := db.OptimizeTableWidths("bulk_imp", mkddb.OptimizeWidthOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !autoOptimizeMeaningful(dry) {
		t.Fatalf("dry-run report not meaningful: %+v", dry)
	}
	fdbBefore, _ := os.Stat(filepath.Join(dir, "bulk_imp.fdb"))
	var buf bytes.Buffer
	if err := autoOptimizeAfterBulkLoad(db, "bulk_imp", &buf); err != nil {
		t.Fatalf("auto optimize: %v", err)
	}
	if !strings.Contains(buf.String(), "auto-optimize: rebuilt table bulk_imp") || !strings.Contains(buf.String(), "row width") {
		t.Fatalf("auto-optimize output = %q", buf.String())
	}
	sch2, err := db.TableSchema("bulk_imp")
	if err != nil {
		t.Fatal(err)
	}
	if sch2.ColumnByName("body").Width >= 65535 || sch2.ColumnByName("payload").Width >= 65535 {
		t.Fatalf("auto-optimize did not shrink TEXT/BLOB widths: %d/%d",
			sch2.ColumnByName("body").Width, sch2.ColumnByName("payload").Width)
	}
	if sch2.ColumnByName("body").Width < len("longer body") || sch2.ColumnByName("payload").Width < len("xyz") {
		t.Fatalf("auto-optimize widths too small: %+v", sch2.Columns)
	}
	rs := mustQueryCLI(t, db, `SELECT name, body, payload FROM bulk_imp ORDER BY id`)
	if len(rs.Rows) != 2 || rs.Rows[0][1] != "short" || rs.Rows[1][1] != "longer body" {
		t.Fatalf("rows after auto-optimize = %v", rs.Rows)
	}
	fdbAfter, _ := os.Stat(filepath.Join(dir, "bulk_imp.fdb"))
	if fdbAfter.Size() != int64(mkddb.HeaderSize)+2*int64(sch2.RowWidth) || fdbAfter.Size() >= fdbBefore.Size() {
		t.Fatalf("bulk .fdb size after auto-optimize = %d (before %d), want %d", fdbAfter.Size(), fdbBefore.Size(), int64(mkddb.HeaderSize)+2*int64(sch2.RowWidth))
	}
	buf.Reset()
	if err := autoOptimizeAfterBulkLoad(db, "bulk_imp", &buf); err != nil {
		t.Fatalf("second auto optimize: %v", err)
	}
	if !strings.Contains(buf.String(), "unchanged") {
		t.Fatalf("second auto-optimize output = %q", buf.String())
	}

	// SQL LOAD DATA through import --format sql --auto-optimize.
	if _, err := db.Exec(`CREATE TABLE load_imp (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(64))`); err != nil {
		t.Fatal(err)
	}
	tsvPath := filepath.Join(t.TempDir(), "load.tsv")
	if err := os.WriteFile(tsvPath, []byte("hello\nworld!\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	loadSQL := `LOAD DATA INFILE '` + strings.ReplaceAll(tsvPath, `'`, `''`) + `' INTO TABLE load_imp (v) FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n'`
	if got := extractLoadDataTable(loadSQL); got != "load_imp" {
		t.Fatalf("extractLoadDataTable = %q, want load_imp", got)
	}
	sqlPath := filepath.Join(t.TempDir(), "load.sql")
	if err := os.WriteFile(sqlPath, []byte(loadSQL+";\n"+`UPDATE load_imp SET v = 'world!' WHERE v = 'hello'`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var importBuf bytes.Buffer
	if err := runImportSQLWithOptions(db, sqlPath, sqlImportOptions{autoOptimize: true, out: &importBuf}); err != nil {
		t.Fatalf("sql import auto-optimize: %v", err)
	}
	if !strings.Contains(importBuf.String(), "auto-optimize: rebuilt table load_imp") {
		t.Fatalf("sql import auto-optimize output = %q", importBuf.String())
	}
	schLoad, err := db.TableSchema("load_imp")
	if err != nil {
		t.Fatal(err)
	}
	if got := schLoad.ColumnByName("v").Width; got != len("world!") {
		t.Fatalf("load_imp v width after auto-optimize = %d, want %d", got, len("world!"))
	}
	loadRows := mustQueryCLI(t, db, `SELECT v FROM load_imp ORDER BY id`)
	if len(loadRows.Rows) != 2 || loadRows.Rows[0][0] != "world!" || loadRows.Rows[1][0] != "world!" {
		t.Fatalf("load_imp rows after auto-optimize = %v", loadRows.Rows)
	}

	// LOAD DATA via --exec with auto-optimize.
	if _, err := db.Exec(`CREATE TABLE load_imp2 (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(64))`); err != nil {
		t.Fatal(err)
	}
	loadSQL2 := `LOAD DATA INFILE '` + strings.ReplaceAll(tsvPath, `'`, `''`) + `' INTO TABLE load_imp2 (v) FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n'`
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdout
	os.Stdout = w
	err = runSQL(db, loadSQL2, true)
	_ = w.Close()
	os.Stdout = old
	out, _ := io.ReadAll(r)
	if err != nil {
		t.Fatalf("runSQL LOAD DATA auto-optimize: %v", err)
	}
	if !strings.Contains(string(out), "auto-optimize: rebuilt table load_imp2") {
		t.Fatalf("runSQL LOAD DATA auto-optimize output = %q", string(out))
	}
	schLoad2, err := db.TableSchema("load_imp2")
	if err != nil {
		t.Fatal(err)
	}
	if got := schLoad2.ColumnByName("v").Width; got != len("world!") {
		t.Fatalf("load_imp2 v width after auto-optimize = %d, want %d", got, len("world!"))
	}
}

func TestServeStartupAndWALCheckpoint(t *testing.T) {
	dir := t.TempDir()
	db, err := mkddb.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE t (id BIGINT PRIMARY KEY, payload CHAR(64))`); err != nil {
		t.Fatal(err)
	}

	interval, walBytes := applyServeCheckpointDefaults("serve", 0, false, 0, false)
	applyDBOptions(db, serveConfig{
		checkpointInterval: interval,
		walCheckpointBytes: walBytes,
		walSync:            "full",
	})
	applyServeGCKnobs(serveConfig{gcPercentSet: true, gcPercent: 100, memLimitSet: true, memLimit: 1 << 30})

	srv, err := startMySQLServer(db, "127.0.0.1:0", 1, 8, time.Second, 5*time.Second, "", "", "", "", "", "", 0, false, true, false, false)
	if err != nil {
		t.Fatalf("serve startup: %v", err)
	}
	defer srv.Close()
	conn, err := net.DialTimeout("tcp", srv.Addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial serve addr %s: %v", srv.Addr(), err)
	}
	_ = conn.Close()

	db.ConfigureBackgroundCheckpoint(0, 8<<10)
	sch, err := db.TableSchema("t")
	if err != nil {
		t.Fatal(err)
	}
	_, walPath, _ := mkddb.TableFilePaths(dir, sch)
	for i := 0; i < 200; i++ {
		if _, err := db.Exec(`INSERT INTO t VALUES (` + strconv.Itoa(i+1) + `, 'row')`); err != nil {
			t.Fatalf("insert %d: %v", i+1, err)
		}
	}
	deadline := time.Now().Add(3 * time.Second)
	var walSize int64
	for time.Now().Before(deadline) {
		st, err := os.Stat(walPath)
		if err != nil {
			if os.IsNotExist(err) {
				walSize = 0
				break
			}
			t.Fatal(err)
		}
		walSize = st.Size()
		if walSize < 8<<10 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if walSize >= 8<<10 {
		t.Fatalf("WAL stayed unbounded at %d bytes after size-triggered checkpoint", walSize)
	}
}

type testHistDelta struct {
	version uint64
	slot    uint64
	cols    []int
	nulls   []int
}

func encodeTestHistV1(sch *mkddb.Schema, version, slot uint64) []byte {
	hdr := make([]byte, 16)
	copy(hdr, []byte("FMVCHIST"))
	hdr[8] = 1
	rec := make([]byte, 16+sch.RowWidth)
	putU64(rec[0:8], version)
	putU64(rec[8:16], slot)
	rec[16] = 1
	return append(hdr, rec...)
}

func encodeTestHistV2(t *testing.T, sch *mkddb.Schema, recs []testHistDelta) []byte {
	t.Helper()
	maskLen := (len(sch.Columns) + 7) / 8
	var buf bytes.Buffer
	hdr := make([]byte, 16)
	copy(hdr, []byte("FMVCHIST"))
	hdr[8] = 2
	buf.Write(hdr)
	for _, rec := range recs {
		mask := make([]byte, maskLen)
		nulls := make([]byte, sch.NullBitmapBytes)
		nullSet := map[int]bool{}
		for _, idx := range rec.cols {
			mask[idx/8] |= 1 << uint(idx%8)
		}
		for _, idx := range rec.nulls {
			nullSet[idx] = true
			if idx/8 < len(nulls) {
				nulls[idx/8] |= 1 << uint(idx%8)
			}
		}
		recBuf := make([]byte, 16+maskLen+1+sch.NullBitmapBytes)
		putU64(recBuf[0:8], rec.version)
		putU64(recBuf[8:16], rec.slot)
		copy(recBuf[16:], mask)
		recBuf[16+maskLen] = 1
		copy(recBuf[16+maskLen+1:], nulls)
		buf.Write(recBuf)
		for _, idx := range rec.cols {
			if nullSet[idx] {
				continue
			}
			buf.Write(make([]byte, sch.Columns[idx].Width))
		}
	}
	return buf.Bytes()
}

func putU64(b []byte, v uint64) {
	b[0] = byte(v)
	b[1] = byte(v >> 8)
	b[2] = byte(v >> 16)
	b[3] = byte(v >> 24)
	b[4] = byte(v >> 32)
	b[5] = byte(v >> 40)
	b[6] = byte(v >> 48)
	b[7] = byte(v >> 56)
}
