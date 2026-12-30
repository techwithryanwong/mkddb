package mkddb

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestFunctionalAndPrefixIndexExecution(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE fix (id INT PRIMARY KEY, name VARCHAR(32), v INT)`)
	testExec(t, db, `INSERT INTO fix VALUES (1, 'Alpha', 10), (2, 'Alpine', 20), (3, 'Beta', 30), (4, 'Gamma', 40), (5, 'alphabet', 50)`)
	testExec(t, db, `CREATE INDEX idx_fix_lower ON fix ((LOWER(name)))`)
	testExec(t, db, `CREATE INDEX idx_fix_prefix ON fix (name(3))`)

	// Functional expression equality / range / LIKE use the computed index key.
	plan := asStr(testQuery(t, db, `EXPLAIN SELECT id FROM fix WHERE LOWER(name) = 'alpha'`).Rows[0][0])
	if !strings.Contains(plan, "IndexRangeScan") || !strings.Contains(plan, "idx_fix_lower") || !strings.Contains(plan, "functional/prefix") {
		t.Fatalf("functional equality explain=%s", plan)
	}
	rs := testQuery(t, db, `SELECT id FROM fix WHERE LOWER(name) = 'alpha' ORDER BY id`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 1 {
		t.Fatalf("functional equality rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM fix WHERE LOWER(name) = 'ALPHA' ORDER BY id`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 1 {
		t.Fatalf("functional equality uppercase rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM fix WHERE LOWER(name) >= 'beta' ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 3 || asI64(t, cell(t, rs, 1, 0)) != 4 {
		t.Fatalf("functional range rows=%v", rs.Rows)
	}
	plan = asStr(testQuery(t, db, `EXPLAIN SELECT id FROM fix WHERE LOWER(name) LIKE 'alp%'`).Rows[0][0])
	if !strings.Contains(plan, "idx_fix_lower") {
		t.Fatalf("functional like explain=%s", plan)
	}
	rs = testQuery(t, db, `SELECT id FROM fix WHERE LOWER(name) LIKE 'alp%' ORDER BY id`)
	if len(rs.Rows) != 3 || asI64(t, cell(t, rs, 0, 0)) != 1 || asI64(t, cell(t, rs, 1, 0)) != 2 || asI64(t, cell(t, rs, 2, 0)) != 5 {
		t.Fatalf("functional like rows=%v", rs.Rows)
	}

	// Prefix column equality / range / LIKE narrow from the truncated key and
	// the residual WHERE predicate enforces exact semantics.
	plan = asStr(testQuery(t, db, `EXPLAIN SELECT id FROM fix WHERE name = 'Alpine'`).Rows[0][0])
	if !strings.Contains(plan, "IndexRangeScan") || !strings.Contains(plan, "idx_fix_prefix") {
		t.Fatalf("prefix equality explain=%s", plan)
	}
	rs = testQuery(t, db, `SELECT id FROM fix WHERE name = 'Alpine' ORDER BY id`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 2 {
		t.Fatalf("prefix equality rows=%v", rs.Rows)
	}
	plan = asStr(testQuery(t, db, `EXPLAIN SELECT id FROM fix WHERE name LIKE 'Alp%'`).Rows[0][0])
	if !strings.Contains(plan, "idx_fix_prefix") {
		t.Fatalf("prefix like explain=%s", plan)
	}
	rs = testQuery(t, db, `SELECT id FROM fix WHERE name LIKE 'Alp%' ORDER BY id`)
	if len(rs.Rows) != 3 || asI64(t, cell(t, rs, 0, 0)) != 1 || asI64(t, cell(t, rs, 1, 0)) != 2 || asI64(t, cell(t, rs, 2, 0)) != 5 {
		t.Fatalf("prefix like rows=%v", rs.Rows)
	}
	plan = asStr(testQuery(t, db, `EXPLAIN SELECT id FROM fix WHERE name >= 'Alp' AND name < 'B'`).Rows[0][0])
	if !strings.Contains(plan, "idx_fix_prefix") {
		t.Fatalf("prefix range explain=%s", plan)
	}
	rs = testQuery(t, db, `SELECT id FROM fix WHERE name >= 'Alp' AND name < 'B' ORDER BY id`)
	if len(rs.Rows) != 3 || asI64(t, cell(t, rs, 0, 0)) != 1 || asI64(t, cell(t, rs, 1, 0)) != 2 || asI64(t, cell(t, rs, 2, 0)) != 5 {
		t.Fatalf("prefix range rows=%v", rs.Rows)
	}

	// DML generation invalidation rebuilds the computed index caches.
	testExec(t, db, `UPDATE fix SET name = 'Zeta' WHERE id = 1`)
	if got := testQuery(t, db, `SELECT id FROM fix WHERE LOWER(name) = 'zeta'`); len(got.Rows) != 1 || asI64(t, cell(t, got, 0, 0)) != 1 {
		t.Fatalf("functional lookup after update rows=%v", got.Rows)
	}
	if got := testQuery(t, db, `SELECT id FROM fix WHERE LOWER(name) = 'alpha'`); len(got.Rows) != 0 {
		t.Fatalf("stale functional entry after update rows=%v", got.Rows)
	}
	testExec(t, db, `DELETE FROM fix WHERE id = 2`)
	rs = testQuery(t, db, `SELECT id FROM fix WHERE name LIKE 'Alp%' ORDER BY id`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 5 {
		t.Fatalf("prefix lookup after delete rows=%v", rs.Rows)
	}
	testExec(t, db, `INSERT INTO fix VALUES (6, 'Alpaca', 60)`)
	rs = testQuery(t, db, `SELECT id FROM fix WHERE name LIKE 'Alp%' ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 5 || asI64(t, cell(t, rs, 1, 0)) != 6 {
		t.Fatalf("prefix lookup after insert rows=%v", rs.Rows)
	}

	// Index nested-loop join lookup through the prefix index.
	tfix := db.tableOrNil("fix")
	if tfix == nil {
		t.Fatal("missing fix table")
	}
	slots, err := db.lookupIndexJoinSlots(tfix, []string{"name"}, []any{"Alpaca"})
	if err != nil || len(slots) != 2 || slots[0] != 4 || slots[1] != 5 {
		t.Fatalf("prefix join lookup slots=%v err=%v (expected prefix candidates for alphabet/Alpaca)", slots, err)
	}
	testExec(t, db, `CREATE TABLE jfix (id INT PRIMARY KEY, nm VARCHAR(32))`)
	testExec(t, db, `INSERT INTO jfix VALUES (1, 'Alpaca')`)
	rs = testQuery(t, db, `SELECT f.id FROM jfix j JOIN fix f ON j.nm = f.name`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 6 {
		t.Fatalf("prefix indexed join rows=%v", rs.Rows)
	}

	// SHOW INDEX exposes expression and prefix metadata.
	si := testQuery(t, db, `SHOW INDEX FROM fix`)
	foundExpr, foundPrefix := false, false
	for _, r := range si.Rows {
		if asStr(r[2]) == "idx_fix_lower" {
			foundExpr = true
			if r[4] != nil || asStr(r[14]) != "LOWER(name)" {
				t.Fatalf("functional SHOW INDEX row=%v", r)
			}
		}
		if asStr(r[2]) == "idx_fix_prefix" {
			foundPrefix = true
			if asStr(r[4]) != "name" || asI64(t, r[7]) != 3 || r[14] != nil {
				t.Fatalf("prefix SHOW INDEX row=%v", r)
			}
		}
	}
	if !foundExpr || !foundPrefix {
		t.Fatalf("SHOW INDEX missing special indexes: %v", si.Rows)
	}
	rs = testQuery(t, db, `SELECT EXPRESSION FROM information_schema.statistics WHERE TABLE_NAME = 'fix' AND INDEX_NAME = 'idx_fix_lower'`)
	if len(rs.Rows) != 1 || asStr(rs.Rows[0][0]) != "LOWER(name)" {
		t.Fatalf("statistics expression rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT SUB_PART FROM information_schema.statistics WHERE TABLE_NAME = 'fix' AND INDEX_NAME = 'idx_fix_prefix'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 3 {
		t.Fatalf("statistics sub_part rows=%v", rs.Rows)
	}
}

func TestOnlineFunctionalAndPrefixIndexBuilds(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "online_special.db")
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	testExec(t, db, `CREATE TABLE onl (id INT PRIMARY KEY, name VARCHAR(32), v INT)`)
	for i := 1; i <= 5; i++ {
		testExec(t, db, `INSERT INTO onl VALUES (?, ?, ?)`, i, []string{"Alpha", "Beta", "Gamma", "Delta", "Echo"}[i-1], i*10)
	}
	hookEntered := make(chan struct{})
	release := make(chan struct{})
	db.SetOnlineIndexBuildHook(func(table string) {
		if table == "onl" {
			close(hookEntered)
			<-release
		}
	})
	done := make(chan error, 1)
	go func() {
		_, err := db.Exec(`ALTER TABLE onl ADD INDEX idx_onl_lower ((LOWER(name)))`)
		done <- err
	}()
	select {
	case <-hookEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("online functional index build did not invoke concurrent hook")
	}
	writer := db.NewSession()
	wd := make(chan error, 1)
	go func() {
		if _, err := writer.Exec(`INSERT INTO onl VALUES (6, 'Zeta', 60)`); err != nil {
			wd <- err
			return
		}
		if _, err := writer.Exec(`UPDATE onl SET name = 'Zulu' WHERE id = 2`); err != nil {
			wd <- err
			return
		}
		if _, err := writer.Exec(`DELETE FROM onl WHERE id = 3`); err != nil {
			wd <- err
			return
		}
		wd <- nil
	}()
	select {
	case err := <-wd:
		if err != nil {
			t.Fatalf("concurrent writer: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent writer blocked during online functional build")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("online functional CREATE INDEX failed: %v", err)
	}
	db.SetOnlineIndexBuildHook(nil)
	schema, err := db.TableSchema("onl")
	if err != nil {
		t.Fatal(err)
	}
	if idx, ok := findSchemaIndex(schema, "idx_onl_lower"); !ok || len(idx.Expressions) != 1 || idx.Expressions[0] == "" {
		t.Fatalf("functional index metadata missing: %+v", schema.Indexes)
	}
	if got := testQuery(t, db, `SELECT id FROM onl WHERE LOWER(name) = 'zeta'`); len(got.Rows) != 1 || asI64(t, cell(t, got, 0, 0)) != 6 {
		t.Fatalf("functional online lookup rows=%v", got.Rows)
	}
	if got := testQuery(t, db, `SELECT id FROM onl WHERE LOWER(name) = 'zulu'`); len(got.Rows) != 1 || asI64(t, cell(t, got, 0, 0)) != 2 {
		t.Fatalf("functional online update lookup rows=%v", got.Rows)
	}
	plan := asStr(testQuery(t, db, `EXPLAIN SELECT id FROM onl WHERE LOWER(name) = 'zeta'`).Rows[0][0])
	if !strings.Contains(plan, "idx_onl_lower") {
		t.Fatalf("online functional index not used: %s", plan)
	}
	if got := testQuery(t, db, `SELECT COUNT(*) FROM onl`); asI64(t, cell(t, got, 0, 0)) != 5 {
		t.Fatalf("online functional row count=%v", got.Rows)
	}

	// Prefix index online build also supports expression-free prefix metadata.
	entered := make(chan struct{})
	rel2 := make(chan struct{})
	db.SetOnlineIndexBuildHook(func(table string) {
		if table == "onl" {
			close(entered)
			<-rel2
		}
	})
	done2 := make(chan error, 1)
	go func() {
		_, err := db.Exec(`CREATE INDEX idx_onl_prefix ON onl (name(2))`)
		done2 <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("online prefix index build did not invoke concurrent hook")
	}
	wd2 := make(chan error, 1)
	go func() {
		_, err := writer.Exec(`INSERT INTO onl VALUES (7, 'Zephyr', 70)`)
		wd2 <- err
	}()
	if err := <-wd2; err != nil {
		t.Fatalf("concurrent writer during prefix build: %v", err)
	}
	close(rel2)
	if err := <-done2; err != nil {
		t.Fatalf("online prefix CREATE INDEX failed: %v", err)
	}
	db.SetOnlineIndexBuildHook(nil)
	plan = asStr(testQuery(t, db, `EXPLAIN SELECT id FROM onl WHERE name LIKE 'Ze%'`).Rows[0][0])
	if !strings.Contains(plan, "idx_onl_prefix") {
		t.Fatalf("online prefix index not used: %s", plan)
	}
	rs := testQuery(t, db, `SELECT id FROM onl WHERE name LIKE 'Ze%' ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 6 || asI64(t, cell(t, rs, 1, 0)) != 7 {
		t.Fatalf("online prefix lookup rows=%v", rs.Rows)
	}

	// Unique functional online build rejects duplicates and leaves schema intact.
	testExec(t, db, `CREATE TABLE onlu (id INT PRIMARY KEY, name VARCHAR(16))`)
	testExec(t, db, `INSERT INTO onlu VALUES (1, 'x'), (2, 'X')`)
	if _, err := db.Exec(`ALTER TABLE onlu ADD UNIQUE INDEX uq_lower ((LOWER(name)))`); err == nil || diagCodeOf(err) != 1062 {
		t.Fatalf("expected duplicate functional online build error, got %v", err)
	}
	uschema, _ := db.TableSchema("onlu")
	if _, ok := findSchemaIndex(uschema, "uq_lower"); ok {
		t.Fatalf("failed functional unique build left metadata behind: %+v", uschema.Indexes)
	}

	// Reopen preserves expression/prefix metadata and computed index behavior.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	schema2, err := db2.TableSchema("onl")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := findSchemaIndex(schema2, "idx_onl_lower"); !ok {
		t.Fatalf("functional index missing after reopen: %+v", schema2.Indexes)
	}
	if _, ok := findSchemaIndex(schema2, "idx_onl_prefix"); !ok {
		t.Fatalf("prefix index missing after reopen: %+v", schema2.Indexes)
	}
	if got := testQuery(t, db2, `SELECT id FROM onl WHERE LOWER(name) = 'zeta'`); len(got.Rows) != 1 || asI64(t, cell(t, got, 0, 0)) != 6 {
		t.Fatalf("reopen functional lookup rows=%v", got.Rows)
	}
	if got := testQuery(t, db2, `SELECT id FROM onl WHERE name LIKE 'Ze%' ORDER BY id`); len(got.Rows) != 2 {
		t.Fatalf("reopen prefix lookup rows=%v", got.Rows)
	}
}
