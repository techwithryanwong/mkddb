package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testMarkdown(t *testing.T) []byte {
	t.Helper()
	p := filepath.Join("..", "..", "..", "..", "REALHEAVYWRITETEST.md")
	p, _ = filepath.Abs(p)
	data, err := os.ReadFile(p)
	if err != nil {
		t.Skipf("REALHEAVYWRITETEST.md not available at %s: %v", p, err)
	}
	return data
}

func TestParseQueryCorpusCountsAndOrdering(t *testing.T) {
	md := testMarkdown(t)
	corpus, err := ParseQueryCorpus(md)
	if err != nil {
		t.Fatal(err)
	}
	if len(corpus.Queries) != 1000 || corpus.Reads != 300 || corpus.Writes != 700 {
		t.Fatalf("corpus counts total=%d read=%d write=%d want 1000/300/700", len(corpus.Queries), corpus.Reads, corpus.Writes)
	}
	if corpus.Sections != 12 {
		t.Fatalf("sections=%d want 12", corpus.Sections)
	}
	for i, q := range corpus.Queries {
		wantID := fmt.Sprintf("Q%04d", i+1)
		if q.ID != wantID {
			t.Fatalf("query[%d] id=%s want %s", i, q.ID, wantID)
		}
		if q.Kind != "read" && q.Kind != "write" {
			t.Fatalf("%s kind=%q", q.ID, q.Kind)
		}
		if strings.TrimSpace(q.SQL) == "" || strings.HasSuffix(strings.TrimSpace(q.SQL), ";") {
			t.Fatalf("%s bad SQL normalization: %q", q.ID, q.SQL)
		}
		if q.Label == "" {
			t.Fatalf("%s missing label", q.ID)
		}
	}
	if !strings.Contains(corpus.Queries[0].SQL, "FROM users WHERE id = 1") {
		t.Fatalf("Q0001 SQL=%q", corpus.Queries[0].SQL)
	}
	if !strings.Contains(corpus.Queries[347].SQL, "UPDATE") {
		t.Fatalf("Q0348 expected UPDATE write query: %q", corpus.Queries[347].SQL)
	}
}

func TestParseSchemaAndReferenceCounts(t *testing.T) {
	md := testMarkdown(t)
	tables, err := ParseSchemaDDL(md)
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) != 23 {
		t.Fatalf("tables=%d want 23", len(tables))
	}
	byName := map[string]TableDef{}
	for _, td := range tables {
		byName[td.Name] = td
	}
	users, ok := byName["users"]
	if !ok || len(users.Columns) < 10 {
		t.Fatalf("users schema missing/short: %+v", users)
	}
	if col := users.Columns[1]; col.Name != "username" || col.TypeName != "VARCHAR" || col.Length != 32 || col.Nullable {
		t.Fatalf("users.username parse=%+v", col)
	}
	likes := byName["post_likes"]
	if strings.Join(likes.PrimaryCols, ",") != "post_id,user_id" {
		t.Fatalf("post_likes PK=%v", likes.PrimaryCols)
	}
	comments := byName["comments"]
	if len(comments.FKRefs) == 0 || comments.FKRefs[0] != "posts" {
		t.Fatalf("comments FKs=%v", comments.FKRefs)
	}
	refs := ParseReferenceCounts(md)
	if len(refs) != 23 {
		t.Fatalf("reference counts=%d want 23", len(refs))
	}
	if refs["users"] != 100000 || refs["notifications"] != 3500000 || refs["post_likes"] != 4000000 {
		t.Fatalf("reference counts mismatch: %v", refs)
	}
}

func TestDenseSeedPlanGenerationAndUniqueCompositeKeys(t *testing.T) {
	md := testMarkdown(t)
	plan, err := BuildSeedPlan(md, 0.001)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.DDL) != 23 {
		t.Fatalf("DDL statements=%d want 23", len(plan.DDL))
	}
	if plan.Counts["users"] != 100 || plan.Counts["notifications"] != 3500 || plan.Counts["hashtags"] != 8 {
		t.Fatalf("scaled counts wrong: users=%d notifications=%d hashtags=%d", plan.Counts["users"], plan.Counts["notifications"], plan.Counts["hashtags"])
	}
	byName := map[string]*TableDef{}
	for i := range plan.Tables {
		byName[plan.Tables[i].Name] = &plan.Tables[i]
	}
	// Composite primary/unique key pairs must be unique within generated data.
	pairTables := []string{
		"follows", "blocks", "mutes", "post_likes", "comment_likes", "post_hashtags",
		"bookmarks", "conversation_participants", "story_views", "user_daily_stats", "hashtag_daily_stats",
	}
	for _, tname := range pairTables {
		td := byName[tname]
		if td == nil || len(td.PrimaryCols) == 0 {
			t.Fatalf("pair table %s missing PK", tname)
		}
		seen := map[string]bool{}
		n := plan.Counts[tname]
		for i := int64(1); i <= n; i++ {
			vals := map[string]any{}
			for _, c := range td.Columns {
				vals[c.Name] = genValue(td, c, tname, i, plan.Counts)
			}
			keyParts := make([]string, len(td.PrimaryCols))
			for pi, pc := range td.PrimaryCols {
				keyParts[pi] = fmt.Sprint(vals[pc])
			}
			key := strings.Join(keyParts, "\x00")
			if seen[key] {
				t.Fatalf("%s duplicate composite key %q at row %d", tname, key, i)
			}
			seen[key] = true
		}
	}
	// NOT NULL columns must be populated and length-bearing strings must fit.
	for _, td := range plan.Tables {
		n := plan.Counts[td.Name]
		samples := n
		if samples > 40 {
			samples = 40
		}
		for i := int64(1); i <= samples; i++ {
			for _, c := range td.Columns {
				v := genValue(&td, c, td.Name, i, plan.Counts)
				if v == nil && !c.Nullable {
					t.Fatalf("%s.%s is NULL at row %d but NOT NULL", td.Name, c.Name, i)
				}
				if c.Length > 0 && (c.TypeName == "VARCHAR" || c.TypeName == "CHAR") {
					s := fmt.Sprint(v)
					if len(s) > c.Length {
						t.Fatalf("%s.%s value %q exceeds width %d at row %d", td.Name, c.Name, s, c.Length, i)
					}
				}
			}
		}
	}
	// Emit a small users-only seed and verify SQL structure/seed conventions.
	usersTD := byName["users"]
	small := &SeedPlan{Tables: []TableDef{*usersTD}, Counts: map[string]int64{"users": 3}, Scale: 0.001, DDL: nil}
	stmts, err := small.EmitSeedSQL(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(stmts) != 1 {
		t.Fatalf("small seed statements=%d want 1", len(stmts))
	}
	if !strings.HasPrefix(stmts[0], "INSERT INTO users (") ||
		!strings.Contains(stmts[0], "'alice'") ||
		!strings.Contains(stmts[0], "'user000001@example.test'") ||
		!strings.Contains(stmts[0], "'user000002@example.test'") {
		t.Fatalf("small seed SQL=%q", stmts[0])
	}
}

func TestChecksumHelpersAndPercentiles(t *testing.T) {
	rowsA := [][]any{{[]byte("1"), []byte("a")}, {[]byte("2"), nil}}
	rowsB := [][]any{{[]byte("2"), nil}, {[]byte("1"), []byte("a")}}
	if c1, c2 := checksumRows(rowsA, true), checksumRows(rowsB, true); c1 != c2 || c1 == "" {
		t.Fatalf("order-insensitive checksum mismatch: %s vs %s", c1, c2)
	}
	if checksumRows(rowsA, true) == checksumRows([][]any{{[]byte("1"), []byte("b")}}, true) {
		t.Fatal("checksum failed to distinguish different values")
	}
	vals := []float64{1, 2, 3, 4, 5}
	if median(vals) != 3 || percentile(vals, 0.5) < 2.9 || percentile(vals, 1) != 5 {
		t.Fatalf("stats helpers wrong")
	}
	if _, err := BuildSeedPlan([]byte("no schema"), 1); err == nil {
		t.Fatal("expected malformed markdown error")
	}
	_ = time.Second
}
