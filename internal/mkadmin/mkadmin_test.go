package mkadmin_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"world.local/playground/internal/mkadmin"
	"world.local/playground/internal/mkddb"
	"world.local/playground/internal/mkddb/mysqlwire"
)

func TestPasswordHash(t *testing.T) {
	hash, err := mkadmin.HashPassword("correct horse battery staple")
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	if !strings.HasPrefix(hash, "pbkdf2-sha256$") {
		t.Fatalf("unexpected hash prefix: %q", hash)
	}
	if !mkadmin.VerifyPassword("correct horse battery staple", hash) {
		t.Fatal("verify valid password failed")
	}
	if mkadmin.VerifyPassword("wrong", hash) {
		t.Fatal("verify accepted wrong password")
	}
	if mkadmin.VerifyPassword("x", "not-a-hash") {
		t.Fatal("verify accepted malformed hash")
	}
	h2, _ := mkadmin.HashPassword("correct horse battery staple")
	if h2 == hash {
		t.Fatal("hashes should use distinct random salts")
	}
}

func TestSplitAndClassify(t *testing.T) {
	stmts := mkadmin.SplitStatements("SELECT 'a;b'; -- c\nINSERT INTO `t;x` VALUES (1); /* ; */ SHOW TABLES")
	if len(stmts) != 3 {
		t.Fatalf("statements = %d: %v", len(stmts), stmts)
	}
	if read, err := mkadmin.ClassifySQL("SELECT 1"); err != nil || !read {
		t.Fatalf("SELECT classify = %v, %v", read, err)
	}
	if read, err := mkadmin.ClassifySQL("INSERT INTO t VALUES (1)"); err != nil || read {
		t.Fatalf("INSERT classify = %v, %v", read, err)
	}
	if _, err := mkadmin.ClassifySQL("SELECT FROM WHERE"); err == nil {
		t.Fatal("expected parse error")
	}
	if got := mkadmin.QuoteStringLiteral("a'b\\c"); got != `'a\'b\\c'` {
		t.Fatalf("QuoteStringLiteral = %q", got)
	}
	if got := mkadmin.SQLValueLiteral(nil); got != "NULL" {
		t.Fatalf("nil literal = %q", got)
	}
}

func TestLocalEngineWorkflow(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	dir := filepath.Join(root, "db")
	le, err := mkadmin.OpenLocal(dir, true)
	if err != nil {
		t.Fatalf("open local: %v", err)
	}
	defer le.Close()
	if !le.HistoryDisabled() {
		t.Fatal("history should be disabled")
	}
	if _, err := le.Exec(ctx, `CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(24) NOT NULL, email CHAR(48), age INT)`, nil); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := le.Exec(ctx, `INSERT INTO users (name, email, age) VALUES ('alice', 'a@example.com', 30), ('bob', 'b@example.com', 25)`, nil); err != nil {
		t.Fatalf("insert: %v", err)
	}
	res, err := le.Query(ctx, `SELECT id, name, age FROM users ORDER BY id`, nil, mkadmin.QueryOptions{MaxRows: 1})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(res.Rows) != 1 || !res.Truncated {
		t.Fatalf("max rows: rows=%d truncated=%v", len(res.Rows), res.Truncated)
	}
	if read, err := le.Run(ctx, `SELECT COUNT(*) FROM users`, nil, mkadmin.QueryOptions{}); err != nil || !read.Read {
		t.Fatalf("run select: %+v err=%v", read, err)
	}
	writeRes, err := le.Run(ctx, `INSERT INTO users (name, age) VALUES ('carol', 41)`, nil, mkadmin.QueryOptions{})
	if err != nil || writeRes.Read || writeRes.RowsAffected != 1 || writeRes.LastInsertID != 3 {
		t.Fatalf("run insert: %+v err=%v", writeRes, err)
	}
	batch, err := le.RunBatch(ctx, []string{"SELECT COUNT(*) FROM users", "BEGIN", "UPDATE users SET age = 26 WHERE name = 'bob'", "COMMIT"}, mkadmin.QueryOptions{})
	if err != nil || len(batch) != 4 {
		t.Fatalf("run batch: len=%d err=%v", len(batch), err)
	}
	rows, err := le.Query(ctx, `SELECT age FROM users WHERE name = 'bob'`, nil, mkadmin.QueryOptions{})
	if err != nil || len(rows.Rows) != 1 || rows.Rows[0][0] != int64(26) {
		t.Fatalf("updated bob: %v err=%v", rows, err)
	}
	var buf strings.Builder
	err = le.Stream(ctx, `SELECT id, name FROM users ORDER BY id`, nil, mkadmin.StreamHandler{
		OnColumns: func(cols []string) error { buf.WriteString(strings.Join(cols, ",") + "\n"); return nil },
		OnRow:     func(row []any) error { buf.WriteString(mkadmin.NormalizeValue(row[1]).(string) + "\n"); return nil },
	})
	if err != nil || !strings.Contains(buf.String(), "id,name") || !strings.Contains(buf.String(), "carol") {
		t.Fatalf("stream: %q err=%v", buf.String(), err)
	}
	imported, err := le.ImportCSV(ctx, "users", strings.NewReader("name,email,age\ndave,d@example.com,22\n"))
	if err != nil || imported != 1 {
		t.Fatalf("import csv: %d err=%v", imported, err)
	}

	tables, err := mkadmin.ListTables(ctx, le)
	if err != nil || len(tables) != 1 {
		t.Fatalf("list tables: %v err=%v", tables, err)
	}
	if tables[0].Name != "users" || tables[0].RowWidth <= 0 || tables[0].Columns != 4 {
		t.Fatalf("table info: %+v", tables[0])
	}
	st, err := mkadmin.GetTableStructure(ctx, le, "users")
	if err != nil {
		t.Fatalf("structure: %v", err)
	}
	if len(st.Columns) != 4 || len(st.PrimaryKey) != 1 || st.PrimaryKey[0] != "id" || st.CreateSQL == "" {
		t.Fatalf("structure: %+v", st)
	}
	users, err := mkadmin.ListUsers(ctx, le)
	if err != nil || len(users) == 0 {
		t.Fatalf("users: %v err=%v", users, err)
	}
	grants, err := mkadmin.UserGrants(ctx, le, users[0].User, users[0].Host)
	if err != nil || len(grants) == 0 {
		t.Fatalf("grants: %v err=%v", grants, err)
	}
	pl, err := mkadmin.Processlist(ctx, le)
	if err != nil || pl.Columns == nil {
		t.Fatalf("processlist: %+v err=%v", pl, err)
	}

	backupDir := filepath.Join(root, "backups", "b1")
	if err := le.BackupTo(backupDir); err != nil {
		t.Fatalf("backup: %v", err)
	}
	if _, err := os.Stat(filepath.Join(backupDir, "backup.json")); err != nil {
		t.Fatalf("backup manifest: %v", err)
	}
	restoredDir := filepath.Join(root, "restored")
	if err := mkddb.RestoreBackup(backupDir, restoredDir); err != nil {
		t.Fatalf("restore: %v", err)
	}
	le2, err := mkadmin.OpenLocal(restoredDir, true)
	if err != nil {
		t.Fatalf("open restored: %v", err)
	}
	defer le2.Close()
	countRes, err := le2.Query(ctx, `SELECT COUNT(*) FROM users`, nil, mkadmin.QueryOptions{})
	if err != nil || countRes.Rows[0][0] != int64(4) {
		t.Fatalf("restored count: %v err=%v", countRes, err)
	}
	if err := le.Compact(false); err != nil {
		t.Fatalf("compact: %v", err)
	}
}

func TestWireEngineWorkflow(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "wiredb")
	db, err := mkddb.OpenWithOptions(dir, mkddb.OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(24) NOT NULL, email CHAR(48), age INT)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO users (name, email, age) VALUES ('alice', 'a@example.com', 30)`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	srv := mysqlwire.NewServer(db, "127.0.0.1:0")
	srv.ConfigurePool(4, 64, 5*time.Second)
	if err := srv.Listen(); err != nil {
		t.Fatalf("listen: %v", err)
	}
	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() { _ = srv.Serve(serveCtx) }()
	defer srv.Close()

	we, err := mkadmin.OpenWire("root@tcp(" + srv.Addr() + ")/")
	if err != nil {
		t.Fatalf("open wire: %v", err)
	}
	defer we.Close()
	if we.Kind() != "wire" || we.Capabilities().LocalFiles {
		t.Fatalf("wire capabilities: %s %+v", we.Kind(), we.Capabilities())
	}
	if _, err := we.Exec(ctx, `INSERT INTO users (name, email, age) VALUES ('bob', 'b@example.com', 25)`, nil); err != nil {
		t.Fatalf("wire insert: %v", err)
	}
	res, err := we.Query(ctx, `SELECT id, name, age FROM users ORDER BY id`, nil, mkadmin.QueryOptions{MaxRows: 10})
	if err != nil || len(res.Rows) != 2 {
		t.Fatalf("wire query: %+v err=%v", res, err)
	}
	if _, err := we.RunBatch(ctx, []string{"SELECT COUNT(*) FROM users", "UPDATE users SET age = 26 WHERE name = 'bob'"}, mkadmin.QueryOptions{}); err != nil {
		t.Fatalf("wire batch: %v", err)
	}
	imported, err := we.ImportCSV(ctx, "users", strings.NewReader("name,email,age\ncarol,c@example.com,41\n"))
	if err != nil || imported != 1 {
		t.Fatalf("wire import: %d err=%v", imported, err)
	}
	res, err = we.Query(ctx, `SELECT COUNT(*) FROM users`, nil, mkadmin.QueryOptions{})
	if err != nil || res.Rows[0][0] != "3" {
		t.Fatalf("wire count: %+v err=%v", res, err)
	}
	tables, err := mkadmin.ListTables(ctx, we)
	if err != nil || len(tables) != 1 || tables[0].Name != "users" {
		t.Fatalf("wire tables: %v err=%v", tables, err)
	}
	st, err := mkadmin.GetTableStructure(ctx, we, "users")
	if err != nil || len(st.Columns) != 4 || len(st.PrimaryKey) != 1 {
		t.Fatalf("wire structure: %+v err=%v", st, err)
	}
	var names []string
	err = we.Stream(ctx, `SELECT name FROM users ORDER BY id`, nil, mkadmin.StreamHandler{
		OnColumns: func(cols []string) error { names = append(names, "cols:"+strings.Join(cols, ",")); return nil },
		OnRow:     func(row []any) error { names = append(names, mkadmin.NormalizeValue(row[0]).(string)); return nil },
	})
	if err != nil || len(names) != 4 || names[0] != "cols:name" || names[3] != "carol" {
		t.Fatalf("wire stream: %v err=%v", names, err)
	}
}
