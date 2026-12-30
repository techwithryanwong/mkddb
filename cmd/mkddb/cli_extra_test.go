package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"world.local/playground/internal/mkddb"
)

func TestSplitSQLStatements(t *testing.T) {
	cases := []struct {
		sql  string
		want int
	}{
		{`SELECT 1; SELECT 2;`, 2},
		{`SELECT 'a;b'; /* comment ; */ SELECT "c;d";`, 2},
		{"-- lead\nSELECT 1;\n# hash ;\nSELECT 2", 2},
		{"INSERT INTO `we;ird` VALUES ('it''s; fine', 1);", 1},
		{";; ;", 0},
		{`SELECT 1`, 1},
	}
	for _, tc := range cases {
		if got := len(splitSQLStatements(tc.sql)); got != tc.want {
			t.Errorf("splitSQLStatements(%q) = %d statements, want %d: %v", tc.sql, got, tc.want, splitSQLStatements(tc.sql))
		}
	}
}

func TestExportImportRoundTrip(t *testing.T) {
	dir := t.TempDir()
	dbDir := filepath.Join(dir, "db")
	db, err := mkddb.OpenWithOptions(dbDir, mkddb.OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE t (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(24), note CHAR(64), age INT)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t (name, note, age) VALUES ('alice', 'it''s ok', 30), ('bob', 'back\\slash', 25), ('carol', 'line1', NULL)`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	sqlOut := filepath.Join(dir, "dump.sql")
	if err := runExport(db, "t", "", "sql", sqlOut); err != nil {
		t.Fatalf("export sql: %v", err)
	}
	data, err := os.ReadFile(sqlOut)
	if err != nil {
		t.Fatalf("read dump: %v", err)
	}
	if !strings.Contains(string(data), "CREATE TABLE `t`") || !strings.Contains(string(data), "INSERT INTO `t`") {
		t.Fatalf("unexpected dump:\n%s", data)
	}
	csvOut := filepath.Join(dir, "t.csv")
	if err := runExport(db, "t", "", "csv", csvOut); err != nil {
		t.Fatalf("export csv: %v", err)
	}
	csvData, _ := os.ReadFile(csvOut)
	if !strings.Contains(string(csvData), "id,name,note,age") || !strings.Contains(string(csvData), `\N`) {
		t.Fatalf("unexpected csv:\n%s", csvData)
	}
	jsonOut := filepath.Join(dir, "t.json")
	if err := runExport(db, "t", "", "json", jsonOut); err != nil {
		t.Fatalf("export json: %v", err)
	}
	jsonData, _ := os.ReadFile(jsonOut)
	if !strings.Contains(string(jsonData), `"name":"alice"`) || !strings.Contains(string(jsonData), `"age":null`) {
		t.Fatalf("unexpected json:\n%s", jsonData)
	}
	// Import the SQL dump into a fresh database.
	db2, err := mkddb.OpenWithOptions(filepath.Join(dir, "db2"), mkddb.OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open db2: %v", err)
	}
	defer db2.Close()
	if err := runImportSQL(db2, sqlOut); err != nil {
		t.Fatalf("import sql: %v", err)
	}
	rs, err := db2.Query(`SELECT id, name, note, age FROM t ORDER BY id`)
	if err != nil {
		t.Fatalf("select: %v", err)
	}
	if len(rs.Rows) != 3 {
		t.Fatalf("rows = %d, want 3: %v", len(rs.Rows), rs.Rows)
	}
	if got := exportCellString(rs.Rows[0][2]); got != "it's ok" {
		t.Fatalf("note 0 = %q", got)
	}
	if got := exportCellString(rs.Rows[1][2]); got != `back\slash` {
		t.Fatalf("note 1 = %q", got)
	}
	if rs.Rows[2][3] != nil {
		t.Fatalf("age 2 = %v, want NULL", rs.Rows[2][3])
	}
	// doctor should pass on a healthy DB; status should run.
	if err := runDoctor(db2, filepath.Join(dir, "db2"), false); err != nil {
		t.Fatalf("doctor: %v", err)
	}
	if err := runStatus(db2, filepath.Join(dir, "db2"), true, true); err != nil {
		t.Fatalf("status: %v", err)
	}
}

func TestExportQueryAndBackupVerifyArchive(t *testing.T) {
	dir := t.TempDir()
	dbDir := filepath.Join(dir, "db")
	db, err := mkddb.OpenWithOptions(dbDir, mkddb.OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE t (id BIGINT PRIMARY KEY AUTO_INCREMENT, v INT)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t (v) VALUES (10), (20), (30)`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	qOut := filepath.Join(dir, "query.csv")
	if err := runExport(db, "", "SELECT id, v FROM t WHERE v >= 20 ORDER BY id", "csv", qOut); err != nil {
		t.Fatalf("export query: %v", err)
	}
	qData, _ := os.ReadFile(qOut)
	if got := strings.TrimSpace(string(qData)); got != "id,v\n2,20\n3,30" {
		t.Fatalf("query csv = %q", got)
	}
	if err := runExport(db, "t", "SELECT 1", "csv", filepath.Join(dir, "x.csv")); err == nil {
		t.Fatal("expected error when both table and query are set")
	}
	if err := runExport(db, "", "DELETE FROM t", "csv", filepath.Join(dir, "x.csv")); err == nil {
		t.Fatal("expected read-only error for query export")
	}
	backupDir := filepath.Join(dir, "backups", "b1")
	if err := db.BackupTo(backupDir); err != nil {
		t.Fatalf("backup: %v", err)
	}
	if err := mkddb.VerifyBackup(backupDir); err != nil {
		t.Fatalf("verify backup: %v", err)
	}
	// Tamper with a file and confirm verification fails.
	fdb, err := os.ReadFile(filepath.Join(backupDir, "t.fdb"))
	if err != nil {
		t.Fatalf("read fdb: %v", err)
	}
	fdb[len(fdb)-1] ^= 0xff
	if err := os.WriteFile(filepath.Join(backupDir, "t.fdb"), fdb, 0o644); err != nil {
		t.Fatalf("write tampered fdb: %v", err)
	}
	if err := mkddb.VerifyBackup(backupDir); err == nil {
		t.Fatal("expected checksum mismatch")
	}
	// Rebuild a good backup, archive it, and restore from the archive.
	backup2 := filepath.Join(dir, "backups", "b2")
	if err := db.BackupTo(backup2); err != nil {
		t.Fatalf("backup 2: %v", err)
	}
	archive := filepath.Join(dir, "backup.tar.gz")
	if err := mkddb.ArchiveBackup(backup2, archive); err != nil {
		t.Fatalf("archive: %v", err)
	}
	if st, err := os.Stat(archive); err != nil || st.Size() == 0 {
		t.Fatalf("archive stat: %v", err)
	}
	restored := filepath.Join(dir, "restored-archive")
	if err := mkddb.RestoreBackupArchive(archive, restored); err != nil {
		t.Fatalf("restore archive: %v", err)
	}
	db2, err := mkddb.OpenWithOptions(restored, mkddb.OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open restored: %v", err)
	}
	defer db2.Close()
	rs, err := db2.Query(`SELECT COUNT(*) FROM t`)
	if err != nil || len(rs.Rows) != 1 || rs.Rows[0][0] != int64(3) {
		t.Fatalf("restored count: %v err=%v", rs, err)
	}
	// Retention pruning keeps the newest N backups and only touches backup dirs.
	pruned, err := pruneBackups(backup2, 1)
	if err != nil {
		t.Fatalf("prune: %v", err)
	}
	if pruned != 1 {
		t.Fatalf("pruned = %d, want 1", pruned)
	}
	if _, err := os.Stat(backupDir); !os.IsNotExist(err) {
		t.Fatalf("expected older backup removed, stat err=%v", err)
	}
	if _, err := os.Stat(backup2); err != nil {
		t.Fatalf("newest backup missing: %v", err)
	}
	if err := printCompletion("bash"); err != nil {
		t.Fatalf("completion bash: %v", err)
	}
	if err := printCompletion("fish"); err != nil {
		t.Fatalf("completion fish: %v", err)
	}
}

func TestSQLQuoteRoundTrip(t *testing.T) {
	if got := sqlLiteral("a'b\\c\nd"); got != `'a\'b\\c\nd'` {
		t.Fatalf("sqlLiteral = %q", got)
	}
	if got := sqlLiteral(nil); got != "NULL" {
		t.Fatalf("nil literal = %q", got)
	}
}
