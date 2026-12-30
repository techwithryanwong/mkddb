package main

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"world.local/playground/internal/mkddb/query"
)

func TestCorpusHasOneThousandUniqueParsableStatements(t *testing.T) {
	items, err := loadQueries("../../testdata/mysql_compat/queries.sql")
	if err != nil {
		t.Fatalf("load queries: %v", err)
	}
	if len(items) != 1000 {
		t.Fatalf("corpus has %d statements, want 1000", len(items))
	}
	seen := map[string]bool{}
	cats := map[string]int{}
	for _, it := range items {
		if seen[it.SQL] {
			t.Fatalf("duplicate statement #%d: %s", it.Index, it.SQL)
		}
		seen[it.SQL] = true
		cats[it.Category]++
		if _, err := query.Parse(it.SQL); err != nil {
			t.Errorf("statement #%d (%s) failed to parse: %v\n%s", it.Index, it.Category, err, it.SQL)
		}
	}
	if len(cats) != 10 {
		t.Fatalf("got %d categories, want 10: %v", len(cats), cats)
	}
	for cat, n := range cats {
		if n != 100 {
			t.Fatalf("category %q has %d statements, want 100", cat, n)
		}
	}
	seed, err := loadQueries("../../testdata/mysql_compat/seed.sql")
	if err != nil {
		t.Fatalf("load seed: %v", err)
	}
	// seed.sql is multi-statement; verify it has the three table definitions and inserts.
	raw, err := readFileString("../../testdata/mysql_compat/seed.sql")
	if err != nil {
		t.Fatal(err)
	}
	stmts := splitSeedSQL(raw)
	if len(stmts) != 6 || !strings.Contains(raw, "CREATE TABLE users") || !strings.Contains(raw, "CREATE TABLE orders") || !strings.Contains(raw, "CREATE TABLE depts") {
		t.Fatalf("unexpected seed statements: %d (loaded %d)", len(stmts), len(seed))
	}
}

func TestExtendedCorpusCoversParityCategories(t *testing.T) {
	items, err := loadQueries("../../testdata/mysql_compat/extended.sql")
	if err != nil {
		t.Fatalf("load extended queries: %v", err)
	}
	if len(items) < 200 {
		t.Fatalf("extended corpus has %d statements, want >= 200", len(items))
	}
	cats := map[string]int{}
	for _, it := range items {
		cats[it.Category]++
		if it.Category == "errors" {
			// The errors category intentionally contains malformed SQL that must
			// reach the server and produce MySQL error codes; skip parser checks.
			continue
		}
		if _, err := query.Parse(it.SQL); err != nil {
			t.Errorf("extended statement #%d (%s) failed to parse: %v\n%s", it.Index, it.Category, err, it.SQL)
		}
	}
	for _, want := range []string{"dml", "ddl", "errors", "collations", "transactions", "wire"} {
		if cats[want] == 0 {
			t.Fatalf("extended corpus missing category %q: %v", want, cats)
		}
	}
	if len(cats) != 6 {
		t.Fatalf("extended corpus categories=%v, want 6", cats)
	}
}

func TestExtendedResultsAllPass(t *testing.T) {
	raw, err := os.ReadFile("../../testdata/mysql_compat/extended_results.json")
	if err != nil {
		t.Fatalf("read extended results: %v", err)
	}
	var rep struct {
		Total       int `json:"total"`
		Pass        int `json:"pass"`
		MkddbErrors int `json:"mkddb_errors"`
		MysqlErrors int `json:"mysql_errors"`
		Mismatches  int `json:"mismatches"`
	}
	if err := json.Unmarshal(raw, &rep); err != nil {
		t.Fatalf("parse extended results: %v", err)
	}
	if rep.Total < 200 || rep.Pass != rep.Total || rep.MkddbErrors != 0 || rep.MysqlErrors != 0 || rep.Mismatches != 0 {
		t.Fatalf("extended differential report not clean: %+v", rep)
	}
}

func readFileString(path string) (string, error) {
	b, err := os.ReadFile(path)
	return string(b), err
}
