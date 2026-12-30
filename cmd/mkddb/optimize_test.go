package main

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"world.local/playground/internal/mkddb"
)

func openOptimizeCLIDB(t *testing.T) (*mkddb.DB, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "db")
	db, err := mkddb.OpenWithOptions(dir, mkddb.OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(200), bio TEXT, age INT)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO users (name, bio, age) VALUES ('alice', 'short bio', 42), ('bob', NULL, 7)`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	return db, dir
}

func TestRunOptimizeDryRunJSONApplyAndErrors(t *testing.T) {
	db, dir := openOptimizeCLIDB(t)

	var buf bytes.Buffer
	if err := runOptimize(db, dir, "USERS", false, 0, false, strings.NewReader(""), &buf, false); err != nil {
		t.Fatalf("dry run: %v", err)
	}
	out := buf.String()
	for _, want := range []string{"users", "VARCHAR(5)", "TEXT(9)", "TINYINT", "dry run", "row width"} {
		if !strings.Contains(out, want) {
			t.Errorf("dry-run output missing %q:\n%s", want, out)
		}
	}
	schema, err := db.TableSchema("users")
	if err != nil || schema.ColumnByName("name").Type.String() != "VARCHAR(200)" {
		t.Fatalf("dry run mutated schema: %+v err=%v", schema, err)
	}

	buf.Reset()
	if err := runOptimize(db, dir, "users", false, 0, true, strings.NewReader(""), &buf, false); err != nil {
		t.Fatalf("json dry run: %v", err)
	}
	var rep mkddb.TableWidthReport
	if err := json.Unmarshal(buf.Bytes(), &rep); err != nil {
		t.Fatalf("json decode: %v\n%s", err, buf.String())
	}
	if rep.Table != "users" || rep.Rows != 2 || !rep.Changed || rep.Applied {
		t.Fatalf("unexpected json report: %+v", rep)
	}
	if len(rep.Columns) != 4 {
		t.Fatalf("json columns = %d want 4", len(rep.Columns))
	}

	buf.Reset()
	if err := runOptimize(db, dir, "users", true, 1, false, strings.NewReader(""), &buf, false); err != nil {
		t.Fatalf("apply: %v", err)
	}
	out = buf.String()
	for _, want := range []string{"rebuilt table users", "data file", "VARCHAR(6)", "TEXT(10)"} {
		if !strings.Contains(out, want) {
			t.Errorf("apply output missing %q:\n%s", want, out)
		}
	}
	schema, err = db.TableSchema("users")
	if err != nil {
		t.Fatalf("schema after apply: %v", err)
	}
	if got := schema.ColumnByName("name").Type.String(); got != "VARCHAR(6)" {
		t.Fatalf("name type after slack apply = %q", got)
	}
	if got := schema.ColumnByName("bio").Type.String(); got != "TEXT(10)" {
		t.Fatalf("bio type after slack apply = %q", got)
	}
	rs, err := db.Query(`SELECT name, bio, age FROM users ORDER BY id`)
	if err != nil || len(rs.Rows) != 2 || rs.Rows[0][0] != "alice" || rs.Rows[0][1] != "short bio" {
		t.Fatalf("rows after apply: %v err=%v", rs, err)
	}

	// Errors: unknown table lists available tables; missing table in
	// non-interactive/json mode points at --table.
	buf.Reset()
	if err := runOptimize(db, dir, "nope", false, 0, false, strings.NewReader(""), &buf, false); err == nil ||
		!strings.Contains(err.Error(), "does not exist") || !strings.Contains(err.Error(), "users") {
		t.Fatalf("unknown table error = %v", err)
	}
	if err := runOptimize(db, dir, "", false, 0, false, strings.NewReader(""), &buf, false); err == nil ||
		!strings.Contains(err.Error(), "--table") || !strings.Contains(err.Error(), "users") {
		t.Fatalf("missing table error = %v", err)
	}
	if err := runOptimize(db, dir, "", false, 0, true, strings.NewReader(""), &buf, false); err == nil ||
		!strings.Contains(err.Error(), "--table") {
		t.Fatalf("missing json table error = %v", err)
	}
	if err := runOptimize(db, dir, "users", false, -1, false, strings.NewReader(""), &buf, false); err == nil {
		t.Fatal("expected negative slack error")
	}
}

func TestRunOptimizeInteractiveSelection(t *testing.T) {
	db, dir := openOptimizeCLIDB(t)
	if _, err := db.Exec(`CREATE TABLE second (id INT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(40))`); err != nil {
		t.Fatalf("create second: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO second (v) VALUES ('hello')`); err != nil {
		t.Fatalf("insert second: %v", err)
	}
	var buf bytes.Buffer
	// Table names are sorted: second is 1, users is 2. Pick by number.
	if err := runOptimize(db, dir, "", false, 0, false, strings.NewReader("1\n"), &buf, true); err != nil {
		t.Fatalf("interactive select: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "Available tables") || !strings.Contains(out, "table") ||
		!strings.Contains(out, "second") || !strings.Contains(out, "VARCHAR(5)") {
		t.Fatalf("interactive output:\n%s", out)
	}
	if strings.Contains(out, "users") && strings.Contains(out, "VARCHAR(5)") && !strings.Contains(out, "second") {
		t.Fatalf("wrong table selected:\n%s", out)
	}
}

func TestChooseOptimizeTable(t *testing.T) {
	var w bytes.Buffer
	got, err := chooseOptimizeTable([]string{"alpha", "beta"}, strings.NewReader("9\nBETA\n"), &w)
	if err != nil || got != "beta" {
		t.Fatalf("choose by retry name = %q err=%v\n%s", got, err, w.String())
	}
	if !strings.Contains(w.String(), "Invalid selection") {
		t.Fatalf("expected invalid selection prompt:\n%s", w.String())
	}
	w.Reset()
	got, err = chooseOptimizeTable([]string{"alpha", "beta"}, strings.NewReader("2\n"), &w)
	if err != nil || got != "beta" {
		t.Fatalf("choose by number = %q err=%v", got, err)
	}
	if _, err := chooseOptimizeTable([]string{"alpha"}, strings.NewReader(""), &bytes.Buffer{}); err == nil {
		t.Fatal("expected EOF error")
	}
	if _, err := chooseOptimizeTable(nil, strings.NewReader("1\n"), &bytes.Buffer{}); err == nil {
		t.Fatal("expected empty table list error")
	}
}

func TestNormalizeOptimizeTable(t *testing.T) {
	got, err := normalizeOptimizeTable([]string{"users", "orders"}, "USERS")
	if err != nil || got != "users" {
		t.Fatalf("normalize = %q err=%v", got, err)
	}
	if _, err := normalizeOptimizeTable([]string{"users"}, "missing"); err == nil ||
		!strings.Contains(err.Error(), "available: users") {
		t.Fatalf("normalize error = %v", err)
	}
	if _, err := normalizeOptimizeTable(nil, "users"); err == nil ||
		!strings.Contains(err.Error(), "no tables") {
		t.Fatalf("normalize empty error = %v", err)
	}
}
