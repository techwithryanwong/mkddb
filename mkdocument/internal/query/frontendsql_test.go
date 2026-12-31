package query

import (
	"fmt"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func mustParseSQL(t *testing.T, sql string) LogicalPlan {
	t.Helper()
	plan, err := ParseSQL(sql)
	if err != nil {
		t.Fatalf("ParseSQL(%q): %v", sql, err)
	}
	return plan
}

func planKindPath(p LogicalPlan) []PlanKind {
	out := []PlanKind{p.Kind}
	for cur := p.Input; cur != nil; cur = cur.Input {
		out = append(out, cur.Kind)
	}
	return out
}

func assertKindPath(t *testing.T, plan LogicalPlan, want ...PlanKind) {
	t.Helper()
	got := planKindPath(plan)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("plan kind path = %v, want %v", got, want)
	}
}

func TestSQLParseAndLowerDocExamples(t *testing.T) {
	t.Run("find with json path cast order limit", func(t *testing.T) {
		plan := mustParseSQL(t, `
SELECT doc->>'name' AS name, doc->'$.age' AS age FROM users
WHERE doc->>'age'::int > 30 ORDER BY name LIMIT 10;`)
		assertKindPath(t, plan, PlanTopK, PlanProject, PlanFilter, PlanScan)
		if plan.Kind != PlanTopK || plan.Limit != 10 || plan.Keys != "name ASC" || plan.Offset != 0 {
			t.Fatalf("topk = %+v", plan)
		}
		if plan.Collection != "users" {
			t.Fatalf("collection = %q", plan.Collection)
		}
		proj := plan.Input
		if proj.Spec != "doc->>'name' AS name, doc->'$.age' AS age" {
			t.Fatalf("project spec = %q", proj.Spec)
		}
		filter := proj.Input
		if filter.Predicate != "doc->>'age'::INT > 30" {
			t.Fatalf("predicate = %q", filter.Predicate)
		}
		scan := filter.Input
		if scan.Collection != "users" || scan.Kind != PlanScan {
			t.Fatalf("scan = %+v", scan)
		}
	})

	t.Run("group by having order limit", func(t *testing.T) {
		plan := mustParseSQL(t, `
SELECT doc->>'status' AS status, COUNT(*) AS n, SUM(doc->>'total'::int) AS total
FROM shop.orders
WHERE doc->>'status' <> 'cancelled'
GROUP BY doc->>'status'
HAVING COUNT(*) > 1
ORDER BY n DESC
LIMIT 5;`)
		assertKindPath(t, plan, PlanTopK, PlanProject, PlanFilter, PlanAggregate, PlanFilter, PlanScan)
		if plan.Limit != 5 || plan.Keys != "n DESC" {
			t.Fatalf("topk = %+v", plan)
		}
		if plan.Collection != "shop.orders" {
			t.Fatalf("root collection = %q", plan.Collection)
		}
		proj := plan.Input
		if proj.Spec != "doc->>'status' AS status, COUNT(*) AS n, SUM(doc->>'total'::INT) AS total" {
			t.Fatalf("project = %q", proj.Spec)
		}
		having := proj.Input
		if having.Predicate != "COUNT(*) > 1" {
			t.Fatalf("having = %q", having.Predicate)
		}
		agg := having.Input
		if agg.Group != "doc->>'status'" {
			t.Fatalf("group = %q", agg.Group)
		}
		wantAggs := []string{"COUNT(*)", "SUM(doc->>'total'::INT)"}
		if !reflect.DeepEqual(agg.Aggs, wantAggs) {
			t.Fatalf("aggs = %v, want %v", agg.Aggs, wantAggs)
		}
		where := agg.Input
		if where.Predicate != "doc->>'status' <> 'cancelled'" {
			t.Fatalf("where = %q", where.Predicate)
		}
		if where.Input.Collection != "shop.orders" || where.Input.Kind != PlanScan {
			t.Fatalf("scan = %+v", where.Input)
		}
	})

	t.Run("join lowering", func(t *testing.T) {
		plan := mustParseSQL(t, `
SELECT o.doc->>'_id' AS id, c.doc->>'name' AS customer
FROM orders o
INNER JOIN customers c ON o.doc->>'customerId' = c.doc->>'_id'
WHERE o.doc->>'status' = 'paid'
ORDER BY id;`)
		assertKindPath(t, plan, PlanSort, PlanProject, PlanFilter, PlanLookup, PlanScan)
		if plan.Keys != "id ASC" {
			t.Fatalf("sort keys = %q", plan.Keys)
		}
		filter := plan.Input.Input
		if filter.Predicate != "o.doc->>'status' = 'paid'" {
			t.Fatalf("where = %q", filter.Predicate)
		}
		lookup := filter.Input
		if lookup.Kind != PlanLookup || lookup.RightCollection != "customers" || lookup.AsField != "c" ||
			lookup.Spec != "inner" || lookup.Predicate != "o.doc->>'customerId' = c.doc->>'_id'" {
			t.Fatalf("lookup = %+v", lookup)
		}
		left := lookup.Input
		if left.Kind != PlanScan || left.Collection != "orders" || left.AsField != "o" {
			t.Fatalf("left scan = %+v", left)
		}
	})

	t.Run("left and cross joins", func(t *testing.T) {
		plan := mustParseSQL(t, `SELECT * FROM a LEFT OUTER JOIN b ON a.doc->>'x' = b.doc->>'x' CROSS JOIN c;`)
		assertKindPath(t, plan, PlanProject, PlanLookup, PlanLookup, PlanScan)
		project := plan
		if project.Spec != "*" {
			t.Fatalf("project = %q", project.Spec)
		}
		cross := project.Input
		if cross.Spec != "cross" || cross.RightCollection != "c" || cross.AsField != "c" || cross.Predicate != "" {
			t.Fatalf("cross lookup = %+v", cross)
		}
		left := cross.Input
		if left.Spec != "left" || left.RightCollection != "b" || left.Predicate != "a.doc->>'x' = b.doc->>'x'" {
			t.Fatalf("left lookup = %+v", left)
		}
	})

	t.Run("union and distinct", func(t *testing.T) {
		all := mustParseSQL(t, `SELECT doc->>'name' AS name FROM users UNION ALL SELECT doc->>'name' AS name FROM admins ORDER BY name LIMIT 20;`)
		assertKindPath(t, all, PlanTopK, PlanUnion)
		if all.Limit != 20 || all.Keys != "name ASC" {
			t.Fatalf("topk = %+v", all)
		}
		union := all.Input
		if union.Spec != "all" || len(union.Inputs) != 2 {
			t.Fatalf("union = %+v", union)
		}
		if union.Inputs[0].Collection != "users" || union.Inputs[1].Collection != "admins" {
			t.Fatalf("union inputs = %+v", union.Inputs)
		}
		distinctUnion := mustParseSQL(t, `SELECT doc->>'city' AS city FROM users UNION SELECT doc->>'city' AS city FROM admins;`)
		if distinctUnion.Kind != PlanUnion || distinctUnion.Spec != "distinct" || len(distinctUnion.Inputs) != 2 {
			t.Fatalf("distinct union = %+v", distinctUnion)
		}

		plan := mustParseSQL(t, `SELECT DISTINCT doc->>'city' AS city FROM users;`)
		assertKindPath(t, plan, PlanDistinct, PlanProject, PlanScan)
	})

	t.Run("limit and offset without order", func(t *testing.T) {
		plan := mustParseSQL(t, `SELECT doc->>'city' AS city FROM users LIMIT 3 OFFSET 2;`)
		assertKindPath(t, plan, PlanLimit, PlanSkip, PlanProject, PlanScan)
		if plan.Limit != 3 || plan.Input.Offset != 2 {
			t.Fatalf("limit/skip = %+v / %+v", plan, plan.Input)
		}
		// Offset before LIMIT in the source is also accepted.
		plan2 := mustParseSQL(t, `SELECT doc->>'city' AS city FROM users OFFSET 2 LIMIT 3;`)
		assertKindPath(t, plan2, PlanLimit, PlanSkip, PlanProject, PlanScan)
		// Offset without limit and order-by offset without limit.
		plan3 := mustParseSQL(t, `SELECT doc->>'city' AS city FROM users ORDER BY city OFFSET 1;`)
		assertKindPath(t, plan3, PlanSkip, PlanSort, PlanProject, PlanScan)
	})

	t.Run("dml doc examples", func(t *testing.T) {
		ins := mustParseSQL(t, `INSERT INTO shop.orders (doc) VALUES ('{"_id":"ord-1","status":"new","total":1500}');`)
		if ins.Kind != PlanCommand || ins.CmdName != "insert" || ins.Collection != "shop.orders" ||
			ins.Spec != "(doc)" || ins.Args != `VALUES ('{"_id":"ord-1","status":"new","total":1500}')` ||
			ins.Input != nil {
			t.Fatalf("insert plan = %+v", ins)
		}
		insMulti := mustParseSQL(t, `INSERT INTO t (a, b) VALUES (1, 'x'), (2, 'y') RETURNING doc;`)
		if insMulti.Kind != PlanCommand || insMulti.CmdName != "insert" || insMulti.Spec != "(a, b)" ||
			insMulti.Args != "VALUES (1, 'x'), (2, 'y')" || insMulti.Keys != "doc" {
			t.Fatalf("multi insert = %+v", insMulti)
		}
		insSelect := mustParseSQL(t, `INSERT INTO archive (doc) SELECT doc FROM shop.orders WHERE doc->>'status' = 'old' RETURNING doc;`)
		if insSelect.CmdName != "insert" || insSelect.Input == nil || insSelect.Input.Collection != "shop.orders" ||
			insSelect.Input.Input.Predicate != "doc->>'status' = 'old'" || insSelect.Keys != "doc" {
			t.Fatalf("insert select = %+v", insSelect)
		}

		upd := mustParseSQL(t, `UPDATE shop.orders
SET doc = json_set(doc, '$.status', 'paid', '$.paidAt', CAST(now() AS TIMESTAMP))
WHERE doc->>'_id' = 'ord-1'
RETURNING doc;`)
		if upd.Kind != PlanCommand || upd.CmdName != "update" || upd.Collection != "shop.orders" ||
			upd.Spec != "doc = json_set(doc, '$.status', 'paid', '$.paidAt', CAST(now() AS TIMESTAMP))" ||
			upd.Predicate != "doc->>'_id' = 'ord-1'" || upd.Keys != "doc" {
			t.Fatalf("update plan = %+v", upd)
		}

		del := mustParseSQL(t, `DELETE FROM shop.orders WHERE doc->>'status' = 'cancelled';`)
		if del.Kind != PlanCommand || del.CmdName != "delete" || del.Collection != "shop.orders" ||
			del.Predicate != "doc->>'status' = 'cancelled'" {
			t.Fatalf("delete plan = %+v", del)
		}
		delAlias := mustParseSQL(t, `DELETE FROM shop.orders o WHERE o.doc->>'status' = 'x' RETURNING o.doc->>'_id';`)
		if delAlias.AsField != "o" || delAlias.Keys != "o.doc->>'_id'" {
			t.Fatalf("delete alias = %+v", delAlias)
		}
	})

	t.Run("with cte and subquery from", func(t *testing.T) {
		plan := mustParseSQL(t, `WITH paid AS (SELECT doc->>'id' AS id FROM orders WHERE doc->>'status' = 'paid')
SELECT doc->>'name' AS name FROM paid;`)
		assertKindPath(t, plan, PlanProject, PlanProject, PlanFilter, PlanScan)
		if plan.Collection != "orders" {
			t.Fatalf("root collection = %q", plan.Collection)
		}
		if path := plan.Input.Input.Input; path.Kind != PlanScan || path.Collection != "orders" {
			t.Fatalf("cte scan = %+v", path)
		}
		withCols := mustParseSQL(t, `WITH paid (order_id) AS (SELECT doc->>'_id' FROM orders) SELECT doc->>'order_id' AS id FROM paid;`)
		if withCols.Kind != PlanProject {
			t.Fatalf("with columns plan = %+v", withCols)
		}
		if withCols.Input.Kind != PlanMaterialize || withCols.Input.Spec != "order_id" ||
			withCols.Input.Input == nil || withCols.Input.Input.Kind != PlanProject {
			t.Fatalf("with columns materialize chain = %+v", withCols.Input)
		}

		sub := mustParseSQL(t, `SELECT s.doc->>'name' AS name FROM (SELECT doc->>'name' AS name FROM users) s WHERE s.doc->>'name' LIKE 'A%';`)
		assertKindPath(t, sub, PlanProject, PlanFilter, PlanMaterialize, PlanProject, PlanScan)
		if sub.Input.Predicate != "s.doc->>'name' LIKE 'A%'" {
			t.Fatalf("subquery where = %q", sub.Input.Predicate)
		}
		mat := sub.Input.Input
		if mat.Spec != "subquery" || mat.AsField != "s" || mat.Input.Collection != "users" {
			t.Fatalf("subquery materialize = %+v", mat)
		}
	})

	t.Run("unnest and constant select", func(t *testing.T) {
		plan := mustParseSQL(t, `SELECT u.value AS val FROM unnest(doc->'items') u;`)
		assertKindPath(t, plan, PlanProject, PlanUnwind)
		unwind := plan.Input
		if unwind.Path != "doc->'items'" || unwind.AsField != "u" {
			t.Fatalf("unwind = %+v", unwind)
		}
		constPlan := mustParseSQL(t, `SELECT 1;`)
		assertKindPath(t, constPlan, PlanProject, PlanScan)
		if constPlan.Spec != "1" || constPlan.Input.Collection != "" {
			t.Fatalf("constant plan = %+v / %+v", constPlan, constPlan.Input)
		}
	})
}

func TestSQLParseAndLowerExpressionsAndFunctions(t *testing.T) {
	cases := []struct {
		sql  string
		want string // either full project Spec for simple SELECT or substring
	}{
		{
			`SELECT doc->>'customer.address.city' AS city, json_exists(doc, 'field') AS has FROM users`,
			"doc->>'customer.address.city' AS city, json_exists(doc, 'field') AS has",
		},
		{
			`SELECT CAST(doc->>'age' AS INTEGER) AS age FROM users WHERE doc.age >= 18`,
			"CAST(doc->>'age' AS INTEGER) AS age",
		},
		{
			`SELECT CAST(doc->>'age' AS BIGINT)::DOUBLE FROM users`,
			"CAST(doc->>'age' AS BIGINT)::DOUBLE",
		},
		{
			`SELECT doc->'$.age'::int FROM users`,
			"doc->'$.age'::INT",
		},
		{
			`SELECT CASE WHEN doc->>'age'::int >= 65 THEN 'senior' WHEN doc->>'age'::int >= 18 THEN 'adult' ELSE 'minor' END AS bucket, COALESCE(doc->>'name', 'anon') AS name, NULLIF(doc->>'nick', '') AS nick FROM users`,
			"CASE WHEN doc->>'age'::INT >= 65 THEN 'senior' WHEN doc->>'age'::INT >= 18 THEN 'adult' ELSE 'minor' END AS bucket, COALESCE(doc->>'name', 'anon') AS name, NULLIF(doc->>'nick', '') AS nick",
		},
		{
			`SELECT COUNT(DISTINCT doc->>'email') FILTER (WHERE doc->>'active'::bool = TRUE) AS n FROM users`,
			"COUNT(DISTINCT doc->>'email') FILTER (WHERE doc->>'active'::BOOL = TRUE) AS n",
		},
		{
			`SELECT doc->>'name' AS name, ROW_NUMBER() OVER (PARTITION BY doc->>'city' ORDER BY doc->>'age'::int DESC) AS rn FROM users`,
			"doc->>'name' AS name, ROW_NUMBER() OVER (PARTITION BY doc->>'city' ORDER BY doc->>'age'::INT DESC) AS rn",
		},
		{
			`SELECT EXTRACT(YEAR FROM doc->>'createdAt') AS y, doc->>'ts' AT TIME ZONE 'UTC' AS ts FROM users`,
			"EXTRACT(YEAR FROM doc->>'createdAt') AS y, doc->>'ts' AT TIME ZONE 'UTC' AS ts",
		},
		{
			`SELECT doc->>'name' || '!' AS shout FROM users WHERE doc->>'name' NOT IN ('bot') AND doc->>'age'::int NOT BETWEEN 1 AND 10 AND doc->>'name' IS NOT NULL`,
			"doc->>'name' || '!' AS shout",
		},
		{
			`SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY doc->>'age'::int) AS median FROM users`,
			"PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY doc->>'age'::INT ASC) AS median",
		},
		{
			`-- leading comment
SELECT /* inline */ doc->>'name' AS n FROM users;`,
			"doc->>'name' AS n",
		},
		{
			"SELECT `doc`->>'name' AS `n` FROM \"users\"",
			"doc->>'name' AS n",
		},
		{
			`SELECT doc->>'age'::int + 1 AS next_age FROM users WHERE doc->>'age'::int % 2 = 0 AND doc->>'name' IN ('a', 'b') AND doc->>'name' LIKE 'A%'`,
			"doc->>'age'::INT + 1 AS next_age",
		},
		{
			`SELECT doc->>'field' AS f FROM users WHERE doc->>'field' = 'x'`,
			"doc->>'field' AS f",
		},
		{
			`SELECT "select" AS "from" FROM users`,
			`"select" AS "from"`,
		},
	}
	for _, tc := range cases {
		plan := mustParseSQL(t, tc.sql)
		if plan.Kind != PlanProject {
			t.Errorf("%q: root kind = %v, want Project", tc.sql, plan.Kind)
			continue
		}
		if plan.Spec != tc.want {
			t.Errorf("%q:\n got  %q\n want %q", tc.sql, plan.Spec, tc.want)
		}
	}

	// Verify window plan and filter predicates for specific shapes.
	plan := mustParseSQL(t, `SELECT doc->>'name' AS name, ROW_NUMBER() OVER (PARTITION BY doc->>'city' ORDER BY doc->>'age'::int DESC) AS rn FROM users`)
	assertKindPath(t, plan, PlanProject, PlanWindow, PlanScan)
	if plan.Input.Kind != PlanWindow || plan.Input.Spec != "ROW_NUMBER() OVER (PARTITION BY doc->>'city' ORDER BY doc->>'age'::INT DESC)" {
		t.Fatalf("window node = %+v", plan.Input)
	}

	plan = mustParseSQL(t, `SELECT doc->>'name' AS shout FROM users WHERE doc->>'name' NOT IN ('bot') AND doc->>'age'::int NOT BETWEEN 1 AND 10 AND doc->>'name' IS NOT NULL`)
	if plan.Input.Predicate != "doc->>'name' NOT IN ('bot') AND doc->>'age'::INT NOT BETWEEN 1 AND 10 AND doc->>'name' IS NOT NULL" {
		t.Fatalf("predicate = %q", plan.Input.Predicate)
	}

	plan = mustParseSQL(t, `SELECT doc->>'age' FROM users WHERE doc->>'age'::int >= 18`)
	if plan.Input.Predicate != "doc->>'age'::INT >= 18" {
		t.Fatalf("shorthand/cast predicate = %q", plan.Input.Predicate)
	}

	// CASE with simple base expression.
	plan = mustParseSQL(t, `SELECT CASE doc->>'status' WHEN 'new' THEN 1 ELSE 0 END AS n FROM orders`)
	if plan.Spec != "CASE doc->>'status' WHEN 'new' THEN 1 ELSE 0 END AS n" {
		t.Fatalf("case base spec = %q", plan.Spec)
	}
	// IS TRUE / IS FALSE and nested parens.
	plan = mustParseSQL(t, `SELECT doc->>'name' AS name FROM users WHERE (doc->>'active'::bool IS FALSE) OR (NOT (doc->>'age'::int > 65))`)
	if !strings.Contains(plan.Input.Predicate, "IS FALSE") || !strings.Contains(plan.Input.Predicate, "NOT") {
		t.Fatalf("boolean predicate = %q", plan.Input.Predicate)
	}
}

func TestSQLParseErrorsAndUnsupportedFeatures(t *testing.T) {
	syntaxErrors := []struct {
		sql     string
		wantSub string
	}{
		{"", "expected SQL statement"},
		{"   -- only comment", "expected SQL statement"},
		{"SELECT FROM users", "unexpected keyword FROM"},
		{"SELECT doc->>'x' FROM", "expected table name"},
		{"SELECT 'unterminated FROM users", "unterminated string literal"},
		{"SELECT \"unterminated FROM users", "unterminated quoted identifier"},
		{"SELECT /* unterminated", "unterminated block comment"},
		{"SELECT doc->>'x' FROM users WHERE", "expected expression"},
		{"SELECT doc->>'x' FROM users ORDER LIMIT 1", "expected keyword BY"},
		{"SELECT doc->>'x' FROM users LIMIT -1", "LIMIT requires a non-negative integer"},
		{"SELECT doc->>'x' FROM users LIMIT 1 LIMIT 2", "duplicate LIMIT"},
		{"SELECT doc->>'x' FROM users OFFSET 1 OFFSET 2", "duplicate OFFSET"},
		{"SELECT doc->>'x' FROM users a INNER JOIN b", "expected ON condition"},
		{"SELECT doc->>'x' FROM users WHERE doc->>'x' IN ()", "expected expression"},
		{"SELECT doc->>'x' FROM users; SELECT 1", "unexpected token after statement"},
		{"SELECT doc->>'x'::UNKNOWNTYPE FROM users", "unsupported cast type"},
		{"SELECT doc->>'x' FROM users WHERE doc->>'x' =", "expected expression"},
		{"SELECT doc->>'x' FROM users WHERE doc->>'x' @ 'a'", "unexpected character"},
		{"INSERT INTO t VALUES ()", "expected expression"},
		{"UPDATE t WHERE x = 1", "expected keyword SET"},
		{"SELECT doc->>'x' FROM users WHERE doc >> 'bad'", "expected expression"},
		{"SELECT 1 SELECT 2", "unexpected token after statement"},
		{"WITH a AS SELECT 1 SELECT 2", "expected"},
		{"SELECT CASE WHEN TRUE THEN 1 FROM users", "expected keyword END"},
		{"SELECT COUNT(DISTINCT) FROM users", "expected expression"},
		{"SELECT f(1,) FROM users", "expected expression"},
		{"SELECT doc->>'x' FROM users WHERE doc->>'x' IS", "expected NULL"},
		{"SELECT doc->>'x' FROM users ORDER BY", "expected expression"},
	}
	for _, tc := range syntaxErrors {
		_, err := ParseSQL(tc.sql)
		if err == nil {
			t.Errorf("ParseSQL(%q) succeeded, want error", tc.sql)
			continue
		}
		if !core.IsKind(err, core.KindValidation) {
			t.Errorf("ParseSQL(%q) kind = %v, want validation: %v", tc.sql, core.KindOf(err), err)
			continue
		}
		ce, ok := core.AsError(err)
		if !ok {
			t.Errorf("ParseSQL(%q) err is not *core.Error: %v", tc.sql, err)
			continue
		}
		if ce.Details["line"] == "" || ce.Details["column"] == "" || ce.Details["token"] == "" {
			t.Errorf("ParseSQL(%q) missing line/column/token details: %+v", tc.sql, ce.Details)
		}
		if tc.wantSub != "" && !strings.Contains(err.Error(), tc.wantSub) {
			t.Errorf("ParseSQL(%q) error %q does not contain %q", tc.sql, err.Error(), tc.wantSub)
		}
	}

	// Line/column reporting on multi-line input.
	_, err := ParseSQL("SELECT doc->>'x'\nFROM users\nWHERE doc >> 'bad'")
	if err == nil {
		t.Fatal("expected multi-line syntax error")
	}
	ce, _ := core.AsError(err)
	if ce == nil || ce.Details["line"] != "3" {
		t.Fatalf("multi-line error line = %+v (%v)", ce, err)
	}

	unsupported := []struct {
		sql     string
		feature string
	}{
		{"CREATE TABLE users (id int)", "CREATE TABLE"},
		{"DROP TABLE users", "DROP TABLE"},
		{"ALTER TABLE users ADD COLUMN x int", "ALTER TABLE"},
		{"EXPLAIN SELECT 1", "EXPLAIN"},
		{"WITH RECURSIVE t AS (SELECT 1) SELECT 1", "WITH RECURSIVE"},
		{"SELECT doc->>'x' FROM users RIGHT JOIN b ON TRUE", "RIGHT JOIN"},
		{"SELECT doc->>'x' FROM users FULL JOIN b ON TRUE", "FULL JOIN"},
		{"SELECT doc->>'x' FROM users JOIN b USING (id)", "JOIN USING"},
		{"SELECT doc->>'x' FROM users WHERE doc->>'x' IN (SELECT doc FROM users)", "IN subquery"},
		{"SELECT (SELECT 1) AS x", "scalar subquery"},
		{"SELECT doc->>'x' FROM mytablefunc()", "table function mytablefunc"},
		{"WITH a AS (SELECT 1), b AS (SELECT * FROM b) SELECT 1", "WITH RECURSIVE"},
	}
	for _, tc := range unsupported {
		_, err := ParseSQL(tc.sql)
		if err == nil {
			t.Errorf("ParseSQL(%q) succeeded, want unsupported error", tc.sql)
			continue
		}
		if !core.IsKind(err, core.KindUnsupported) {
			t.Errorf("ParseSQL(%q) kind = %v, want unsupported: %v", tc.sql, core.KindOf(err), err)
			continue
		}
		ce, _ := core.AsError(err)
		if ce == nil {
			t.Errorf("ParseSQL(%q) err not *core.Error", tc.sql)
			continue
		}
		if ce.Details["feature"] != tc.feature && !strings.Contains(ce.Details["feature"], tc.feature) {
			t.Errorf("ParseSQL(%q) feature = %q, want %q", tc.sql, ce.Details["feature"], tc.feature)
		}
		if ce.Details["line"] == "" || ce.Details["column"] == "" {
			t.Errorf("ParseSQL(%q) unsupported error missing line/column: %+v", tc.sql, ce.Details)
		}
		if !strings.Contains(err.Error(), tc.feature) {
			t.Errorf("ParseSQL(%q) message %q does not name feature %q", tc.sql, err.Error(), tc.feature)
		}
	}
}

// --- small in-test evaluator (differential execution acceptance) ---
//
// The real executor lands in M4-05/M4-06; these tests execute the parsed AST
// over a small in-memory dataset so the SQL frontend's semantics (paths,
// casts, filters, joins, grouping, aggregate, union, order/limit) can be
// checked against hand-computed expected results.

type sqlEvalDataset map[string][]core.Document

type sqlEvalRow struct {
	docs map[string]core.Document
	doc  core.Document
	cols map[string]core.Value
}

type sqlResultRow struct {
	cols  map[string]core.Value
	row   sqlEvalRow
	group []sqlEvalRow
}

type sqlResultSet struct {
	colNames []string
	rows     []sqlResultRow
}

func sqlVNull() core.Value                { return core.Value{Kind: core.KindNull} }
func sqlVString(s string) core.Value      { return core.Value{Kind: core.KindString, Str: s} }
func sqlVBool(b bool) core.Value          { return core.Value{Kind: core.KindBool, Bool: b} }
func sqlVInt(i int64) core.Value          { return core.Value{Kind: core.KindInt64, Int64: i} }
func sqlVDouble(f float64) core.Value     { return core.Value{Kind: core.KindDouble, Double: f} }
func sqlVDoc(d core.Document) core.Value  { return core.Value{Kind: core.KindDocument, Doc: d} }
func sqlVArray(a []core.Value) core.Value { return core.Value{Kind: core.KindArray, Array: a} }

func sqlDocGet(d core.Document, key string) (core.Value, bool) {
	for _, f := range d {
		if f.Key == key {
			return f.Value, true
		}
	}
	return core.Value{}, false
}

func sqlPathLookup(d core.Document, path string) (core.Value, bool) {
	path = strings.TrimSpace(path)
	path = strings.TrimPrefix(path, "$")
	path = strings.TrimPrefix(path, ".")
	if path == "" {
		return sqlVDoc(d), true
	}
	cur := sqlVDoc(d)
	for _, p := range strings.Split(path, ".") {
		switch cur.Kind {
		case core.KindDocument:
			v, ok := sqlDocGet(cur.Doc, p)
			if !ok {
				return sqlVNull(), false
			}
			cur = v
		case core.KindArray:
			idx, err := strconv.Atoi(p)
			if err != nil || idx < 0 || idx >= len(cur.Array) {
				return sqlVNull(), false
			}
			cur = cur.Array[idx]
		default:
			return sqlVNull(), false
		}
	}
	return cur, true
}

func sqlDisplayValue(v core.Value) string {
	switch v.Kind {
	case core.KindNull:
		return "NULL"
	case core.KindString:
		return v.Str
	case core.KindBool:
		if v.Bool {
			return "true"
		}
		return "false"
	case core.KindInt32:
		return strconv.FormatInt(int64(v.Int32), 10)
	case core.KindInt64:
		return strconv.FormatInt(v.Int64, 10)
	case core.KindDouble:
		return strconv.FormatFloat(v.Double, 'g', -1, 64)
	case core.KindArray:
		parts := make([]string, len(v.Array))
		for i, e := range v.Array {
			parts[i] = sqlDisplayValue(e)
		}
		return "[" + strings.Join(parts, ",") + "]"
	case core.KindDocument:
		parts := make([]string, len(v.Doc))
		for i, f := range v.Doc {
			parts[i] = f.Key + ":" + sqlDisplayValue(f.Value)
		}
		return "{" + strings.Join(parts, ",") + "}"
	default:
		return fmt.Sprintf("%v", v)
	}
}

func sqlTextValue(v core.Value) core.Value {
	if v.Kind == core.KindNull {
		return v
	}
	if v.Kind == core.KindString {
		return v
	}
	return sqlVString(sqlDisplayValue(v))
}

func sqlValueKey(v core.Value) string {
	return fmt.Sprintf("%d:%s", v.Kind, sqlDisplayValue(v))
}

func sqlAsFloat(v core.Value) (float64, bool) {
	switch v.Kind {
	case core.KindInt32:
		return float64(v.Int32), true
	case core.KindInt64:
		return float64(v.Int64), true
	case core.KindDouble:
		return v.Double, true
	}
	return 0, false
}

func sqlTruthy(v core.Value) bool {
	switch v.Kind {
	case core.KindBool:
		return v.Bool
	case core.KindNull:
		return false
	case core.KindInt32:
		return v.Int32 != 0
	case core.KindInt64:
		return v.Int64 != 0
	case core.KindDouble:
		return v.Double != 0
	}
	return false
}

func sqlValuesEqual(a, b core.Value) bool {
	if a.Kind == core.KindNull || b.Kind == core.KindNull {
		return a.Kind == core.KindNull && b.Kind == core.KindNull
	}
	if fa, ok := sqlAsFloat(a); ok {
		if fb, ok := sqlAsFloat(b); ok {
			return fa == fb
		}
		return false
	}
	if a.Kind != b.Kind {
		return false
	}
	switch a.Kind {
	case core.KindString:
		return a.Str == b.Str
	case core.KindBool:
		return a.Bool == b.Bool
	case core.KindArray:
		if len(a.Array) != len(b.Array) {
			return false
		}
		for i := range a.Array {
			if !sqlValuesEqual(a.Array[i], b.Array[i]) {
				return false
			}
		}
		return true
	case core.KindDocument:
		if len(a.Doc) != len(b.Doc) {
			return false
		}
		for i := range a.Doc {
			if a.Doc[i].Key != b.Doc[i].Key || !sqlValuesEqual(a.Doc[i].Value, b.Doc[i].Value) {
				return false
			}
		}
		return true
	default:
		return sqlDisplayValue(a) == sqlDisplayValue(b)
	}
}

func sqlCompareValues(a, b core.Value) int {
	if fa, ok := sqlAsFloat(a); ok {
		if fb, ok := sqlAsFloat(b); ok {
			switch {
			case fa < fb:
				return -1
			case fa > fb:
				return 1
			default:
				return 0
			}
		}
	}
	if a.Kind == core.KindString && b.Kind == core.KindString {
		return strings.Compare(a.Str, b.Str)
	}
	if a.Kind == core.KindBool && b.Kind == core.KindBool {
		switch {
		case a.Bool == b.Bool:
			return 0
		case !a.Bool:
			return -1
		default:
			return 1
		}
	}
	return strings.Compare(sqlDisplayValue(a), sqlDisplayValue(b))
}

func sqlCastValue(v core.Value, typ string) (core.Value, error) {
	base := strings.ToUpper(typ)
	if i := strings.IndexByte(base, '('); i >= 0 {
		base = base[:i]
	}
	if v.Kind == core.KindNull {
		return v, nil
	}
	switch base {
	case "INT", "INTEGER", "BIGINT", "SMALLINT":
		if f, ok := sqlAsFloat(v); ok {
			return sqlVInt(int64(f)), nil
		}
		if v.Kind == core.KindString {
			i, err := strconv.ParseInt(strings.TrimSpace(v.Str), 10, 64)
			if err != nil {
				return core.Value{}, err
			}
			return sqlVInt(i), nil
		}
		if v.Kind == core.KindBool {
			if v.Bool {
				return sqlVInt(1), nil
			}
			return sqlVInt(0), nil
		}
	case "DOUBLE", "DOUBLE PRECISION", "FLOAT", "REAL", "DECIMAL", "NUMERIC":
		if f, ok := sqlAsFloat(v); ok {
			return sqlVDouble(f), nil
		}
		if v.Kind == core.KindString {
			f, err := strconv.ParseFloat(strings.TrimSpace(v.Str), 64)
			if err != nil {
				return core.Value{}, err
			}
			return sqlVDouble(f), nil
		}
	case "TEXT", "VARCHAR", "CHAR", "CHARACTER VARYING":
		return sqlTextValue(v), nil
	case "BOOLEAN", "BOOL":
		if v.Kind == core.KindBool {
			return v, nil
		}
		if v.Kind == core.KindString {
			switch strings.ToLower(strings.TrimSpace(v.Str)) {
			case "true", "t", "1":
				return sqlVBool(true), nil
			case "false", "f", "0":
				return sqlVBool(false), nil
			}
		}
		if f, ok := sqlAsFloat(v); ok {
			return sqlVBool(f != 0), nil
		}
	case "DATE", "TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE", "TIME":
		return v, nil
	}
	return core.Value{}, fmt.Errorf("cannot cast %s to %s", v.TypeName(), typ)
}

func sqlEvalErr(format string, args ...any) (core.Value, error) {
	return core.Value{}, fmt.Errorf("sql eval: "+format, args...)
}

func evalSQLExpr(e sqlExpr, row *sqlEvalRow, group []sqlEvalRow) (core.Value, error) {
	if e == nil {
		return sqlVNull(), nil
	}
	switch x := e.(type) {
	case *sqlLiteral:
		return x.Val, nil
	case *sqlIdent:
		return evalSQLIdent(x, row)
	case *sqlBinary:
		return evalSQLBinary(x, row, group)
	case *sqlUnary:
		v, err := evalSQLExpr(x.X, row, group)
		if err != nil {
			return core.Value{}, err
		}
		if strings.EqualFold(x.Op, "NOT") {
			if v.Kind == core.KindNull {
				return sqlVNull(), nil
			}
			return sqlVBool(!sqlTruthy(v)), nil
		}
		if v.Kind == core.KindNull {
			return sqlVNull(), nil
		}
		if v.Kind == core.KindInt64 {
			if x.Op == "-" {
				return sqlVInt(-v.Int64), nil
			}
			return v, nil
		}
		if f, ok := sqlAsFloat(v); ok {
			if x.Op == "-" {
				f = -f
			}
			return sqlVDouble(f), nil
		}
		return sqlEvalErr("unary %s on %s", x.Op, v.TypeName())
	case *sqlIsNull:
		v, err := evalSQLExpr(x.X, row, group)
		if err != nil {
			return core.Value{}, err
		}
		isNull := v.Kind == core.KindNull
		if x.Not {
			isNull = !isNull
		}
		return sqlVBool(isNull), nil
	case *sqlIsBool:
		v, err := evalSQLExpr(x.X, row, group)
		if err != nil {
			return core.Value{}, err
		}
		var match bool
		if v.Kind == core.KindBool {
			match = v.Bool == x.Val
		}
		if x.Not {
			match = !match
		}
		return sqlVBool(match), nil
	case *sqlIn:
		left, err := evalSQLExpr(x.X, row, group)
		if err != nil {
			return core.Value{}, err
		}
		if left.Kind == core.KindNull {
			return sqlVNull(), nil
		}
		found := false
		for _, item := range x.List {
			v, err := evalSQLExpr(item, row, group)
			if err != nil {
				return core.Value{}, err
			}
			if v.Kind != core.KindNull && sqlValuesEqual(left, v) {
				found = true
				break
			}
		}
		if x.Not {
			found = !found
		}
		return sqlVBool(found), nil
	case *sqlBetween:
		v, err := evalSQLExpr(x.X, row, group)
		if err != nil {
			return core.Value{}, err
		}
		lo, err := evalSQLExpr(x.Lo, row, group)
		if err != nil {
			return core.Value{}, err
		}
		hi, err := evalSQLExpr(x.Hi, row, group)
		if err != nil {
			return core.Value{}, err
		}
		if v.Kind == core.KindNull || lo.Kind == core.KindNull || hi.Kind == core.KindNull {
			return sqlVNull(), nil
		}
		inRange := sqlCompareValues(v, lo) >= 0 && sqlCompareValues(v, hi) <= 0
		if x.Not {
			inRange = !inRange
		}
		return sqlVBool(inRange), nil
	case *sqlLike:
		v, err := evalSQLExpr(x.X, row, group)
		if err != nil {
			return core.Value{}, err
		}
		pat, err := evalSQLExpr(x.Pat, row, group)
		if err != nil {
			return core.Value{}, err
		}
		if v.Kind == core.KindNull || pat.Kind == core.KindNull {
			return sqlVNull(), nil
		}
		escape := rune(0)
		if x.Escape != nil {
			ev, err := evalSQLExpr(x.Escape, row, group)
			if err != nil {
				return core.Value{}, err
			}
			if ev.Kind != core.KindString || len(ev.Str) == 0 {
				return sqlEvalErr("LIKE ESCAPE must be a single character")
			}
			escape = []rune(ev.Str)[0]
		}
		matched, err := sqlLikeMatch(sqlDisplayValue(v), sqlDisplayValue(pat), x.Op == "ILIKE", escape)
		if err != nil {
			return core.Value{}, err
		}
		if x.Not {
			matched = !matched
		}
		return sqlVBool(matched), nil
	case *sqlCast:
		v, err := evalSQLExpr(x.X, row, group)
		if err != nil {
			return core.Value{}, err
		}
		return sqlCastValue(v, x.Type)
	case *sqlJsonOp:
		base, err := evalSQLExpr(x.X, row, group)
		if err != nil {
			return core.Value{}, err
		}
		pathVal, err := evalSQLExpr(x.Path, row, group)
		if err != nil {
			return core.Value{}, err
		}
		if base.Kind == core.KindNull {
			return sqlVNull(), nil
		}
		path := sqlDisplayValue(pathVal)
		if base.Kind == core.KindArray {
			idx, err := strconv.Atoi(path)
			if err != nil || idx < 0 || idx >= len(base.Array) {
				return sqlVNull(), nil
			}
			if x.Text {
				return sqlTextValue(base.Array[idx]), nil
			}
			return base.Array[idx], nil
		}
		raw, ok := sqlPathLookup(base.Doc, path)
		if !ok || raw.Kind == core.KindNull {
			return sqlVNull(), nil
		}
		if x.Text {
			return sqlTextValue(raw), nil
		}
		return raw, nil
	case *sqlExtract:
		v, err := evalSQLExpr(x.X, row, group)
		if err != nil {
			return core.Value{}, err
		}
		if v.Kind == core.KindString {
			if t, err := timeParseSQLDate(v.Str); err == nil {
				switch x.Field {
				case "YEAR":
					return sqlVInt(int64(t.Year())), nil
				case "MONTH":
					return sqlVInt(int64(t.Month())), nil
				case "DAY":
					return sqlVInt(int64(t.Day())), nil
				case "HOUR":
					return sqlVInt(int64(t.Hour())), nil
				case "MINUTE":
					return sqlVInt(int64(t.Minute())), nil
				case "SECOND":
					return sqlVInt(int64(t.Second())), nil
				}
			}
		}
		return sqlVNull(), nil
	case *sqlCase:
		var baseVal core.Value
		haveBase := false
		if x.Base != nil {
			v, err := evalSQLExpr(x.Base, row, group)
			if err != nil {
				return core.Value{}, err
			}
			baseVal = v
			haveBase = true
		}
		for _, w := range x.Whens {
			cv, err := evalSQLExpr(w.Cond, row, group)
			if err != nil {
				return core.Value{}, err
			}
			match := false
			if haveBase {
				match = sqlValuesEqual(baseVal, cv)
			} else {
				match = sqlTruthy(cv)
			}
			if match {
				return evalSQLExpr(w.Then, row, group)
			}
		}
		if x.Else != nil {
			return evalSQLExpr(x.Else, row, group)
		}
		return sqlVNull(), nil
	case *sqlCall:
		return evalSQLCall(x, row, group)
	}
	return sqlEvalErr("unsupported expression %T", e)
}

func evalSQLIdent(x *sqlIdent, row *sqlEvalRow) (core.Value, error) {
	parts := x.Parts
	if len(parts) == 1 {
		name := parts[0]
		if name == "doc" {
			return sqlVDoc(row.doc), nil
		}
		if row.cols != nil {
			if v, ok := row.cols[name]; ok {
				return v, nil
			}
		}
		if row.docs != nil {
			if d, ok := row.docs[name]; ok {
				return sqlVDoc(d), nil
			}
		}
		if v, ok := sqlDocGet(row.doc, name); ok {
			return v, nil
		}
		return sqlVNull(), nil
	}
	if parts[0] == "doc" {
		path := strings.Join(parts[1:], ".")
		raw, ok := sqlPathLookup(row.doc, path)
		if !ok || raw.Kind == core.KindNull {
			return sqlVNull(), nil
		}
		return sqlTextValue(raw), nil
	}
	if row.docs != nil {
		if d, ok := row.docs[parts[0]]; ok {
			if parts[1] == "doc" {
				if len(parts) == 2 {
					return sqlVDoc(d), nil
				}
				if len(parts) > 2 {
					raw, ok := sqlPathLookup(d, strings.Join(parts[2:], "."))
					if !ok {
						return sqlVNull(), nil
					}
					return raw, nil
				}
			}
			raw, ok := sqlPathLookup(d, strings.Join(parts[1:], "."))
			if !ok || raw.Kind == core.KindNull {
				return sqlVNull(), nil
			}
			return sqlTextValue(raw), nil
		}
	}
	return sqlVNull(), nil
}

func evalSQLBinary(x *sqlBinary, row *sqlEvalRow, group []sqlEvalRow) (core.Value, error) {
	if x.Op == "AND" || x.Op == "OR" {
		l, err := evalSQLExpr(x.L, row, group)
		if err != nil {
			return core.Value{}, err
		}
		r, err := evalSQLExpr(x.R, row, group)
		if err != nil {
			return core.Value{}, err
		}
		lNull, rNull := l.Kind == core.KindNull, r.Kind == core.KindNull
		lb, rb := sqlTruthy(l), sqlTruthy(r)
		if x.Op == "AND" {
			if (!lNull && !lb) || (!rNull && !rb) {
				return sqlVBool(false), nil
			}
			if lNull || rNull {
				return sqlVNull(), nil
			}
			return sqlVBool(true), nil
		}
		if (!lNull && lb) || (!rNull && rb) {
			return sqlVBool(true), nil
		}
		if lNull || rNull {
			return sqlVNull(), nil
		}
		return sqlVBool(false), nil
	}
	l, err := evalSQLExpr(x.L, row, group)
	if err != nil {
		return core.Value{}, err
	}
	r, err := evalSQLExpr(x.R, row, group)
	if err != nil {
		return core.Value{}, err
	}
	if x.Op == "AT TIME ZONE" {
		return l, nil
	}
	if l.Kind == core.KindNull || r.Kind == core.KindNull {
		return sqlVNull(), nil
	}
	switch x.Op {
	case "=":
		return sqlVBool(sqlValuesEqual(l, r)), nil
	case "<>":
		return sqlVBool(!sqlValuesEqual(l, r)), nil
	case "<":
		return sqlVBool(sqlCompareValues(l, r) < 0), nil
	case "<=":
		return sqlVBool(sqlCompareValues(l, r) <= 0), nil
	case ">":
		return sqlVBool(sqlCompareValues(l, r) > 0), nil
	case ">=":
		return sqlVBool(sqlCompareValues(l, r) >= 0), nil
	case "||":
		return sqlVString(sqlDisplayValue(l) + sqlDisplayValue(r)), nil
	case "+", "-", "*", "/", "%":
		lf, lok := sqlAsFloat(l)
		rf, rok := sqlAsFloat(r)
		if !lok || !rok {
			return sqlEvalErr("operator %s requires numbers, got %s and %s", x.Op, l.TypeName(), r.TypeName())
		}
		if l.Kind != core.KindDouble && r.Kind != core.KindDouble {
			li, ri := int64(lf), int64(rf)
			switch x.Op {
			case "+":
				return sqlVInt(li + ri), nil
			case "-":
				return sqlVInt(li - ri), nil
			case "*":
				return sqlVInt(li * ri), nil
			case "/":
				if ri == 0 {
					return sqlEvalErr("division by zero")
				}
				return sqlVInt(li / ri), nil
			case "%":
				if ri == 0 {
					return sqlEvalErr("division by zero")
				}
				return sqlVInt(li % ri), nil
			}
		}
		switch x.Op {
		case "+":
			return sqlVDouble(lf + rf), nil
		case "-":
			return sqlVDouble(lf - rf), nil
		case "*":
			return sqlVDouble(lf * rf), nil
		case "/":
			if rf == 0 {
				return sqlEvalErr("division by zero")
			}
			return sqlVDouble(lf / rf), nil
		case "%":
			if rf == 0 {
				return sqlEvalErr("division by zero")
			}
			return sqlVDouble(float64(int64(lf) % int64(rf))), nil
		}
	}
	return sqlEvalErr("unknown operator %s", x.Op)
}

func evalSQLCall(x *sqlCall, row *sqlEvalRow, group []sqlEvalRow) (core.Value, error) {
	low := strings.ToLower(x.Name)
	if x.Over == nil && isSQLAggregateName(low) {
		if group == nil {
			group = []sqlEvalRow{*row}
		}
		rows := group
		if x.Filter != nil {
			filtered := make([]sqlEvalRow, 0, len(rows))
			for _, r := range rows {
				rr := r
				v, err := evalSQLExpr(x.Filter, &rr, nil)
				if err != nil {
					return core.Value{}, err
				}
				if sqlTruthy(v) {
					filtered = append(filtered, r)
				}
			}
			rows = filtered
		}
		if low == "count" && x.Star {
			return sqlVInt(int64(len(rows))), nil
		}
		vals := make([]core.Value, 0, len(rows))
		seen := map[string]bool{}
		for _, r := range rows {
			rr := r
			rowPtr := &rr
			argVal := sqlVInt(1)
			if len(x.Args) > 0 {
				v, err := evalSQLExpr(x.Args[0], rowPtr, nil)
				if err != nil {
					return core.Value{}, err
				}
				argVal = v
			}
			if argVal.Kind == core.KindNull {
				continue
			}
			if x.Distinct {
				k := sqlValueKey(argVal)
				if seen[k] {
					continue
				}
				seen[k] = true
			}
			vals = append(vals, argVal)
		}
		switch low {
		case "count":
			return sqlVInt(int64(len(vals))), nil
		case "sum":
			if len(vals) == 0 {
				return sqlVNull(), nil
			}
			allInt := true
			var totalF float64
			var totalI int64
			for _, v := range vals {
				f, ok := sqlAsFloat(v)
				if !ok {
					return sqlEvalErr("SUM requires numbers")
				}
				if v.Kind == core.KindDouble {
					allInt = false
				}
				if v.Kind == core.KindInt64 {
					totalI += v.Int64
				}
				totalF += f
			}
			if allInt {
				return sqlVInt(totalI), nil
			}
			return sqlVDouble(totalF), nil
		case "avg":
			if len(vals) == 0 {
				return sqlVNull(), nil
			}
			var sum float64
			for _, v := range vals {
				f, ok := sqlAsFloat(v)
				if !ok {
					return sqlEvalErr("AVG requires numbers")
				}
				sum += f
			}
			return sqlVDouble(sum / float64(len(vals))), nil
		case "min", "max":
			if len(vals) == 0 {
				return sqlVNull(), nil
			}
			best := vals[0]
			for _, v := range vals[1:] {
				c := sqlCompareValues(v, best)
				if (low == "min" && c < 0) || (low == "max" && c > 0) {
					best = v
				}
			}
			return best, nil
		case "array_agg":
			return sqlVArray(vals), nil
		case "string_agg":
			parts := make([]string, len(vals))
			for i, v := range vals {
				parts[i] = sqlDisplayValue(v)
			}
			sep := ","
			if len(x.Args) > 1 {
				sv, err := evalSQLExpr(x.Args[1], row, group)
				if err != nil {
					return core.Value{}, err
				}
				if sv.Kind == core.KindString {
					sep = sv.Str
				}
			}
			return sqlVString(strings.Join(parts, sep)), nil
		default:
			return sqlVNull(), nil
		}
	}

	args := make([]core.Value, len(x.Args))
	for i, a := range x.Args {
		v, err := evalSQLExpr(a, row, group)
		if err != nil {
			return core.Value{}, err
		}
		args[i] = v
	}
	switch low {
	case "coalesce":
		for _, v := range args {
			if v.Kind != core.KindNull {
				return v, nil
			}
		}
		return sqlVNull(), nil
	case "nullif":
		if len(args) != 2 {
			return sqlEvalErr("NULLIF requires 2 arguments")
		}
		if sqlValuesEqual(args[0], args[1]) {
			return sqlVNull(), nil
		}
		return args[0], nil
	case "json_text", "json_get", "json_int", "json_double", "json_bool", "json_exists", "json_type":
		if len(args) == 0 {
			return sqlEvalErr("%s requires arguments", x.Name)
		}
		raw := args[0]
		exists := raw.Kind != core.KindNull
		if len(args) >= 2 && raw.Kind == core.KindDocument {
			path := sqlDisplayValue(args[1])
			raw, exists = sqlPathLookup(raw.Doc, path)
		}
		switch low {
		case "json_exists":
			return sqlVBool(exists), nil
		case "json_type":
			if !exists || raw.Kind == core.KindNull {
				return sqlVNull(), nil
			}
			return sqlVString(raw.TypeName()), nil
		case "json_get":
			if !exists {
				return sqlVNull(), nil
			}
			return raw, nil
		case "json_text":
			if !exists || raw.Kind == core.KindNull {
				return sqlVNull(), nil
			}
			return sqlTextValue(raw), nil
		case "json_int":
			if !exists {
				return sqlVNull(), nil
			}
			return sqlCastValue(raw, "BIGINT")
		case "json_double":
			if !exists {
				return sqlVNull(), nil
			}
			return sqlCastValue(raw, "DOUBLE")
		case "json_bool":
			if !exists {
				return sqlVNull(), nil
			}
			return sqlCastValue(raw, "BOOLEAN")
		}
	case "array_contains":
		if len(args) < 2 || args[0].Kind != core.KindArray {
			return sqlVNull(), nil
		}
		for _, e := range args[0].Array {
			if sqlValuesEqual(e, args[1]) {
				return sqlVBool(true), nil
			}
		}
		return sqlVBool(false), nil
	case "array_length", "json_length":
		if len(args) == 0 {
			return sqlEvalErr("%s requires an argument", x.Name)
		}
		target := args[0]
		if len(args) >= 2 && target.Kind == core.KindDocument {
			target, _ = sqlPathLookup(target.Doc, sqlDisplayValue(args[1]))
		}
		switch target.Kind {
		case core.KindArray:
			return sqlVInt(int64(len(target.Array))), nil
		case core.KindDocument:
			return sqlVInt(int64(len(target.Doc))), nil
		case core.KindString:
			return sqlVInt(int64(len(target.Str))), nil
		default:
			return sqlVNull(), nil
		}
	case "json_keys":
		if len(args) == 0 || args[0].Kind != core.KindDocument {
			return sqlVNull(), nil
		}
		target := args[0]
		if len(args) >= 2 {
			target, _ = sqlPathLookup(args[0].Doc, sqlDisplayValue(args[1]))
		}
		if target.Kind != core.KindDocument {
			return sqlVNull(), nil
		}
		out := make([]core.Value, len(target.Doc))
		for i, f := range target.Doc {
			out[i] = sqlVString(f.Key)
		}
		return sqlVArray(out), nil
	case "now":
		return sqlVString("2026-01-01T00:00:00Z"), nil
	}
	return sqlEvalErr("unknown function %s", x.Name)
}

func sqlLikeMatch(s, pat string, caseInsensitive bool, escape rune) (bool, error) {
	var b strings.Builder
	if caseInsensitive {
		b.WriteString("(?i)")
	}
	b.WriteString("^")
	runes := []rune(pat)
	for i := 0; i < len(runes); i++ {
		r := runes[i]
		if escape != 0 && r == escape && i+1 < len(runes) {
			i++
			b.WriteString(regexp.QuoteMeta(string(runes[i])))
			continue
		}
		switch r {
		case '%':
			b.WriteString(".*")
		case '_':
			b.WriteString(".")
		default:
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	b.WriteString("$")
	return regexp.MatchString(b.String(), s)
}

// timeParseSQLDate parses ISO dates/timestamps used by EXTRACT tests.
func timeParseSQLDate(s string) (time.Time, error) {
	layouts := []string{time.RFC3339, "2006-01-02", "2006-01-02 15:04:05", "2006-01-02T15:04:05"}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("invalid date %q", s)
}

func evalSQLTableRef(ref *sqlTableRef, ds sqlEvalDataset) ([]sqlEvalRow, error) {
	if ref == nil {
		return nil, nil
	}
	switch ref.Kind {
	case sqlTableCollection:
		docs := ds[ref.Name]
		if docs == nil {
			if i := strings.LastIndexByte(ref.Name, '.'); i >= 0 {
				docs = ds[ref.Name[i+1:]]
			}
		}
		alias := ref.Alias
		if alias == "" {
			alias = ref.Name
		}
		rows := make([]sqlEvalRow, 0, len(docs))
		for _, d := range docs {
			m := map[string]core.Document{alias: d, ref.Name: d}
			if alias != ref.Name {
				m[alias] = d
			}
			rows = append(rows, sqlEvalRow{docs: m, doc: d})
		}
		return rows, nil
	case sqlTableSubquery:
		// Not needed by the differential query set; parse/lower coverage handles it.
		return nil, fmt.Errorf("sql eval: subquery FROM not supported in test evaluator")
	case sqlTableUnnest:
		return nil, fmt.Errorf("sql eval: unnest FROM not supported in test evaluator")
	}
	return nil, fmt.Errorf("sql eval: unsupported table ref")
}

func mergeSQLRows(left, right sqlEvalRow) sqlEvalRow {
	docs := make(map[string]core.Document, len(left.docs)+len(right.docs))
	for k, v := range left.docs {
		docs[k] = v
	}
	for k, v := range right.docs {
		docs[k] = v
	}
	return sqlEvalRow{docs: docs, doc: left.doc}
}

func evalSQLFrom(sel *sqlSelectCore, ds sqlEvalDataset) ([]sqlEvalRow, error) {
	var rows []sqlEvalRow
	if sel.From == nil {
		return []sqlEvalRow{{docs: map[string]core.Document{}}}, nil
	}
	rows, err := evalSQLTableRef(sel.From, ds)
	if err != nil {
		return nil, err
	}
	for _, j := range sel.Joins {
		rightRows, err := evalSQLTableRef(j.Ref, ds)
		if err != nil {
			return nil, err
		}
		var joined []sqlEvalRow
		for _, l := range rows {
			matched := false
			for _, r := range rightRows {
				combined := mergeSQLRows(l, r)
				if j.On != nil {
					v, err := evalSQLExpr(j.On, &combined, nil)
					if err != nil {
						return nil, err
					}
					if !sqlTruthy(v) {
						continue
					}
				}
				joined = append(joined, combined)
				matched = true
			}
			if j.Kind == "left" && !matched {
				joined = append(joined, l)
			}
		}
		rows = joined
	}
	return rows, nil
}

func evalSQLSelectCore(sel *sqlSelectCore, ds sqlEvalDataset) (*sqlResultSet, error) {
	rows, err := evalSQLFrom(sel, ds)
	if err != nil {
		return nil, err
	}
	if sel.Where != nil {
		filtered := make([]sqlEvalRow, 0, len(rows))
		for i := range rows {
			r := rows[i]
			v, err := evalSQLExpr(sel.Where, &r, nil)
			if err != nil {
				return nil, err
			}
			if sqlTruthy(v) {
				filtered = append(filtered, r)
			}
		}
		rows = filtered
	}

	aggs := collectSQLAggregates(sel.Items, sel.Having)
	hasAgg := len(aggs) > 0
	hasGroup := len(sel.GroupBy) > 0 || hasAgg
	type group struct {
		rep  sqlEvalRow
		rows []sqlEvalRow
	}
	var groups []group
	if hasGroup {
		if len(sel.GroupBy) == 0 {
			rep := sqlEvalRow{docs: map[string]core.Document{}}
			if len(rows) > 0 {
				rep = rows[0]
			}
			groups = []group{{rep: rep, rows: rows}}
		} else {
			index := map[string]int{}
			for _, r := range rows {
				var keyParts []string
				for _, ge := range sel.GroupBy {
					v, err := evalSQLExpr(ge, &r, nil)
					if err != nil {
						return nil, err
					}
					keyParts = append(keyParts, sqlValueKey(v))
				}
				key := strings.Join(keyParts, "|")
				if idx, ok := index[key]; ok {
					groups[idx].rows = append(groups[idx].rows, r)
				} else {
					index[key] = len(groups)
					groups = append(groups, group{rep: r, rows: []sqlEvalRow{r}})
				}
			}
		}
	} else {
		for _, r := range rows {
			groups = append(groups, group{rep: r, rows: []sqlEvalRow{r}})
		}
	}
	if sel.Having != nil {
		filtered := make([]group, 0, len(groups))
		for _, g := range groups {
			v, err := evalSQLExpr(sel.Having, &g.rep, g.rows)
			if err != nil {
				return nil, err
			}
			if sqlTruthy(v) {
				filtered = append(filtered, g)
			}
		}
		groups = filtered
	}

	colNames := make([]string, 0, len(sel.Items))
	for _, it := range sel.Items {
		if it.Star {
			if len(groups) > 0 {
				for _, f := range groups[0].rep.doc {
					colNames = append(colNames, f.Key)
				}
			}
			continue
		}
		name := it.Alias
		if !it.HasAlias {
			name = canonicalSQLExpr(it.Expr)
		}
		colNames = append(colNames, name)
	}
	res := &sqlResultSet{colNames: colNames}
	for _, g := range groups {
		cols := make(map[string]core.Value, len(colNames))
		for _, it := range sel.Items {
			if it.Star {
				for _, f := range g.rep.doc {
					cols[f.Key] = f.Value
				}
				continue
			}
			v, err := evalSQLExpr(it.Expr, &g.rep, g.rows)
			if err != nil {
				return nil, err
			}
			name := it.Alias
			if !it.HasAlias {
				name = canonicalSQLExpr(it.Expr)
			}
			cols[name] = v
		}
		orderRow := sqlEvalRow{docs: g.rep.docs, doc: g.rep.doc, cols: cols}
		res.rows = append(res.rows, sqlResultRow{cols: cols, row: orderRow, group: g.rows})
	}
	if sel.Distinct {
		res.rows = dedupeSQLRows(res)
	}
	return res, nil
}

func dedupeSQLRows(res *sqlResultSet) []sqlResultRow {
	seen := map[string]bool{}
	out := make([]sqlResultRow, 0, len(res.rows))
	for _, r := range res.rows {
		var parts []string
		for _, name := range res.colNames {
			parts = append(parts, sqlValueKey(r.cols[name]))
		}
		key := strings.Join(parts, "|")
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, r)
	}
	return out
}

func evalSQLQuery(q *sqlQuery, ds sqlEvalDataset) (*sqlResultSet, error) {
	res, err := evalSQLSelectCore(q.Select, ds)
	if err != nil {
		return nil, err
	}
	for _, arm := range q.Unions {
		right, err := evalSQLSelectCore(arm.Body, ds)
		if err != nil {
			return nil, err
		}
		if len(right.colNames) != len(res.colNames) {
			return nil, fmt.Errorf("sql eval: UNION column count mismatch %d vs %d", len(res.colNames), len(right.colNames))
		}
		for _, rr := range right.rows {
			cols := make(map[string]core.Value, len(res.colNames))
			for i, name := range res.colNames {
				cols[name] = rr.cols[right.colNames[i]]
			}
			orderRow := sqlEvalRow{docs: rr.row.docs, doc: rr.row.doc, cols: cols}
			res.rows = append(res.rows, sqlResultRow{cols: cols, row: orderRow, group: rr.group})
		}
		if !arm.All {
			res.rows = dedupeSQLRows(res)
		}
	}
	if err := applySQLOrderLimit(res, q); err != nil {
		return nil, err
	}
	return res, nil
}

func applySQLOrderLimit(res *sqlResultSet, q *sqlQuery) error {
	if len(q.OrderBy) > 0 {
		var sortErr error
		sort.SliceStable(res.rows, func(i, j int) bool {
			if sortErr != nil {
				return false
			}
			c := compareSQLResultRows(&res.rows[i], &res.rows[j], q.OrderBy)
			if c == 0 {
				return false
			}
			return c < 0
		})
		if sortErr != nil {
			return sortErr
		}
	}
	if q.HasOffset {
		if q.Offset >= uint64(len(res.rows)) {
			res.rows = nil
		} else {
			res.rows = res.rows[q.Offset:]
		}
	}
	if q.HasLimit && q.Limit < uint64(len(res.rows)) {
		res.rows = res.rows[:q.Limit]
	}
	return nil
}

func compareSQLResultRows(a, b *sqlResultRow, orders []sqlOrder) int {
	for _, ord := range orders {
		ra := a.row
		ra.cols = a.cols
		rb := b.row
		rb.cols = b.cols
		va, err := evalSQLExpr(ord.Expr, &ra, a.group)
		if err != nil {
			va = sqlVNull()
		}
		vb, err := evalSQLExpr(ord.Expr, &rb, b.group)
		if err != nil {
			vb = sqlVNull()
		}
		aNull, bNull := va.Kind == core.KindNull, vb.Kind == core.KindNull
		var c int
		switch {
		case aNull && bNull:
			c = 0
		case aNull || bNull:
			nullsFirst := ord.Nulls == "first" || (ord.Nulls == "" && ord.Desc)
			if aNull {
				if nullsFirst {
					c = -1
				} else {
					c = 1
				}
			} else {
				if nullsFirst {
					c = 1
				} else {
					c = -1
				}
			}
		default:
			c = sqlCompareValues(va, vb)
			if ord.Desc {
				c = -c
			}
		}
		if c != 0 {
			return c
		}
	}
	return 0
}

func formatSQLResultRows(res *sqlResultSet) []string {
	out := make([]string, 0, len(res.rows))
	for _, r := range res.rows {
		parts := make([]string, len(res.colNames))
		for i, name := range res.colNames {
			parts[i] = sqlDisplayValue(r.cols[name])
		}
		out = append(out, strings.Join(parts, "|"))
	}
	return out
}

func runSQLQuery(t *testing.T, ds sqlEvalDataset, sql string) []string {
	t.Helper()
	stmt, err := parseSQLText(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	q, ok := stmt.(*sqlQuery)
	if !ok {
		t.Fatalf("%q parsed as %T, want *sqlQuery", sql, stmt)
	}
	// Lowering must also succeed for every differential query.
	plan, err := ParseSQL(sql)
	if err != nil {
		t.Fatalf("lower %q: %v", sql, err)
	}
	if !planHasEmptyScan(&plan) {
		if err := ValidatePlan(&plan); err != nil {
			t.Fatalf("ValidatePlan(%q): %v", sql, err)
		}
	}
	res, err := evalSQLQuery(q, ds)
	if err != nil {
		t.Fatalf("eval %q: %v", sql, err)
	}
	return formatSQLResultRows(res)
}

func testSQLDataset() sqlEvalDataset {
	f := func(k string, v core.Value) core.Field { return core.Field{Key: k, Value: v} }
	user := func(id, name string, age int64, city string, active bool, nick *string, tags []string, addrCity string) core.Document {
		d := core.Document{
			f("_id", sqlVString(id)),
			f("name", sqlVString(name)),
			f("age", sqlVInt(age)),
			f("city", sqlVString(city)),
			f("active", sqlVBool(active)),
		}
		if nick != nil {
			d = append(d, f("nick", sqlVString(*nick)))
		}
		arr := make([]core.Value, len(tags))
		for i, tg := range tags {
			arr[i] = sqlVString(tg)
		}
		d = append(d, f("tags", sqlVArray(arr)))
		d = append(d, f("address", sqlVDoc(core.Document{f("city", sqlVString(addrCity))})))
		return d
	}
	empty := ""
	b := "b"
	d := "d"
	users := []core.Document{
		user("u1", "Alice", 34, "Paris", true, &empty, []string{"admin", "dev"}, "Paris"),
		user("u2", "Bob", 25, "Berlin", true, &b, []string{"dev"}, "Berlin"),
		user("u3", "Carol", 40, "Paris", false, nil, []string{"ops"}, "Paris"),
		user("u4", "Dave", 17, "London", false, &d, []string{}, "London"),
	}
	order := func(id, status string, total int64, userID string) core.Document {
		return core.Document{
			f("_id", sqlVString(id)),
			f("status", sqlVString(status)),
			f("total", sqlVInt(total)),
			f("userId", sqlVString(userID)),
		}
	}
	orders := []core.Document{
		order("o1", "paid", 1500, "u1"),
		order("o2", "paid", 800, "u3"),
		order("o3", "cancelled", 200, "u2"),
		order("o4", "paid", 1200, "u2"),
	}
	return sqlEvalDataset{"users": users, "orders": orders}
}

func TestSQLDifferentialExecutionOnSmallDataset(t *testing.T) {
	ds := testSQLDataset()
	cases := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "doc example filter cast order limit",
			sql: `SELECT doc->>'name' AS name, doc->'$.age' AS age FROM users
WHERE doc->>'age'::int > 30 ORDER BY name LIMIT 10;`,
			want: []string{"Alice|34", "Carol|40"},
		},
		{
			name: "group by having order limit",
			sql: `SELECT doc->>'city' AS city, COUNT(*) AS n FROM users
GROUP BY doc->>'city' HAVING COUNT(*) >= 2 ORDER BY n DESC, city ASC;`,
			want: []string{"Paris|2"},
		},
		{
			name: "group all cities ordered",
			sql:  `SELECT doc->>'city' AS city, COUNT(*) AS n FROM users GROUP BY doc->>'city' ORDER BY city ASC;`,
			want: []string{"Berlin|1", "London|1", "Paris|2"},
		},
		{
			name: "between in like and cast",
			sql:  `SELECT doc->>'name' AS name FROM users WHERE doc->>'age'::int BETWEEN 25 AND 40 AND doc->>'city' IN ('Paris','Berlin') AND doc->>'name' LIKE 'C%' ORDER BY name DESC;`,
			want: []string{"Carol"},
		},
		{
			name: "distinct order",
			sql:  `SELECT DISTINCT doc->>'city' AS city FROM users ORDER BY city ASC;`,
			want: []string{"Berlin", "London", "Paris"},
		},
		{
			name: "limit offset over expression order",
			sql:  `SELECT doc->>'name' AS name FROM users ORDER BY doc->>'age'::int ASC LIMIT 2 OFFSET 1;`,
			want: []string{"Bob", "Alice"},
		},
		{
			name: "aggregates count sum min max avg",
			sql:  `SELECT COUNT(*) AS n, SUM(doc->>'age'::int) AS total, MIN(doc->>'age'::int) AS lo, MAX(doc->>'age'::int) AS hi, AVG(doc->>'age'::int) AS avg FROM users;`,
			want: []string{"4|116|17|40|29"},
		},
		{
			name: "count distinct and filter",
			sql:  `SELECT COUNT(DISTINCT doc->>'city') AS cities, COUNT(*) FILTER (WHERE doc->>'active'::bool = TRUE) AS active_count FROM users;`,
			want: []string{"3|2"},
		},
		{
			name: "case coalesce missing vs empty",
			sql: `SELECT doc->>'name' AS name,
CASE WHEN doc->>'age'::int >= 65 THEN 'senior' WHEN doc->>'age'::int >= 18 THEN 'adult' ELSE 'minor' END AS bucket,
COALESCE(doc->>'nick', 'none') AS nick
FROM users ORDER BY name ASC;`,
			want: []string{"Alice|adult|", "Bob|adult|b", "Carol|adult|none", "Dave|minor|d"},
		},
		{
			name: "inner join",
			sql:  `SELECT o.doc->>'_id' AS id, u.doc->>'name' AS name FROM orders o INNER JOIN users u ON o.doc->>'userId' = u.doc->>'_id' WHERE o.doc->>'status' = 'paid' ORDER BY id ASC;`,
			want: []string{"o1|Alice", "o2|Carol", "o4|Bob"},
		},
		{
			name: "union all",
			sql:  `SELECT doc->>'city' AS city FROM users WHERE doc->>'age'::int < 30 UNION ALL SELECT doc->>'city' AS city FROM users WHERE doc->>'age'::int > 35 ORDER BY city ASC;`,
			want: []string{"Berlin", "London", "Paris"},
		},
		{
			name: "union distinct",
			sql:  `SELECT doc->>'city' AS city FROM users WHERE doc->>'age'::int < 40 UNION SELECT doc->>'city' AS city FROM users WHERE doc->>'city' = 'Paris' ORDER BY city ASC;`,
			want: []string{"Berlin", "London", "Paris"},
		},
		{
			name: "union all duplicate kept",
			sql:  `SELECT doc->>'city' AS city FROM users WHERE doc->>'age'::int < 40 UNION ALL SELECT doc->>'city' AS city FROM users WHERE doc->>'city' = 'Paris' ORDER BY city ASC;`,
			want: []string{"Berlin", "London", "Paris", "Paris", "Paris"},
		},
		{
			name: "ilike and concat",
			sql:  `SELECT doc->>'name' || ' (' || doc->>'city' || ')' AS label FROM users WHERE doc->>'city' ILIKE 'p%' ORDER BY label;`,
			want: []string{"Alice (Paris)", "Carol (Paris)"},
		},
		{
			name: "doc shorthand path",
			sql:  `SELECT doc.name AS name FROM users WHERE doc.age::int > 30 ORDER BY doc.name;`,
			want: []string{"Alice", "Carol"},
		},
		{
			name: "json_exists and array_contains",
			sql:  `SELECT doc->>'name' AS name FROM users WHERE json_exists(doc, 'nick') = TRUE ORDER BY name;`,
			want: []string{"Alice", "Bob", "Dave"},
		},
		{
			name: "array_contains",
			sql:  `SELECT doc->>'name' AS name FROM users WHERE array_contains(doc->'tags', 'dev') ORDER BY name;`,
			want: []string{"Alice", "Bob"},
		},
		{
			name: "nested json path both operators",
			sql:  `SELECT doc->>'address.city' AS city, doc->'address'->>'city' AS city2 FROM users WHERE doc->>'name' = 'Alice';`,
			want: []string{"Paris|Paris"},
		},
		{
			name: "arithmetic modulo precedence",
			sql:  `SELECT doc->>'name' AS name, doc->>'age'::int + 1 AS next_age FROM users WHERE doc->>'age'::int % 2 = 0 ORDER BY name;`,
			want: []string{"Alice|35", "Carol|41"},
		},
		{
			name: "is not null",
			sql:  `SELECT doc->>'name' AS name FROM users WHERE doc->>'nick' IS NOT NULL ORDER BY name;`,
			want: []string{"Alice", "Bob", "Dave"},
		},
		{
			name: "not operator and active",
			sql:  `SELECT doc->>'name' AS name FROM users WHERE NOT (doc->>'city' = 'Paris') AND doc->>'active'::bool = TRUE ORDER BY name;`,
			want: []string{"Bob"},
		},
		{
			name: "nullif and coalesce",
			sql:  `SELECT COALESCE(NULLIF(doc->>'nick', ''), 'none') AS nick FROM users WHERE doc->>'name' = 'Alice';`,
			want: []string{"none"},
		},
		{
			name: "left join keeps unmatched",
			sql:  `SELECT u.doc->>'name' AS name, o.doc->>'status' AS status FROM users u LEFT JOIN orders o ON u.doc->>'_id' = o.doc->>'userId' AND o.doc->>'status' = 'paid' WHERE u.doc->>'name' = 'Dave';`,
			want: []string{"Dave|NULL"},
		},
		{
			name: "extract and at time zone",
			sql:  `SELECT EXTRACT(YEAR FROM '2024-05-06') AS y, '2024-05-06T10:00:00Z' AT TIME ZONE 'UTC' AS ts;`,
			want: []string{"2024|2024-05-06T10:00:00Z"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := runSQLQuery(t, ds, tc.sql)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("SQL %q\n got  %v\n want %v", tc.sql, got, tc.want)
			}
		})
	}
}

func TestSQLDifferentialMatchesReferenceEvaluator(t *testing.T) {
	// Compare the SQL frontend results against an independent hand-written
	// reference over the same dataset: users aged 18..39 grouped by city.
	ds := testSQLDataset()
	sqlRows := runSQLQuery(t, ds, `SELECT doc->>'city' AS city, COUNT(*) AS n FROM users WHERE doc->>'age'::int >= 18 AND doc->>'age'::int < 40 GROUP BY doc->>'city' ORDER BY city ASC;`)

	// Reference: iterate users by hand, filter, tally by city, sort by city.
	counts := map[string]int{}
	for _, doc := range ds["users"] {
		ageVal, _ := sqlDocGet(doc, "age")
		if ageVal.Kind != core.KindInt64 || ageVal.Int64 < 18 || ageVal.Int64 >= 40 {
			continue
		}
		cityVal, _ := sqlDocGet(doc, "city")
		counts[cityVal.Str]++
	}
	var cities []string
	for city := range counts {
		cities = append(cities, city)
	}
	sort.Strings(cities)
	var want []string
	for _, city := range cities {
		want = append(want, fmt.Sprintf("%s|%d", city, counts[city]))
	}
	if !reflect.DeepEqual(sqlRows, want) {
		t.Fatalf("SQL result %v != reference %v", sqlRows, want)
	}
}

func planHasEmptyScan(p *LogicalPlan) bool {
	if p == nil {
		return false
	}
	if p.Kind == PlanScan && p.Collection == "" {
		return true
	}
	if planHasEmptyScan(p.Input) {
		return true
	}
	for i := range p.Inputs {
		if planHasEmptyScan(&p.Inputs[i]) {
			return true
		}
	}
	return false
}

func TestSQLTypedIRLoweringAndValidation(t *testing.T) {
	// Find example: typed predicate/projection/sort keys + ValidatePlan.
	findPlan := mustParseSQL(t, `
SELECT doc->>'name' AS name, doc->'$.age' AS age FROM users
WHERE doc->>'age'::int > 30 ORDER BY name LIMIT 10;`)
	if err := ValidatePlan(&findPlan); err != nil {
		t.Fatalf("find plan validation: %v", err)
	}
	if len(findPlan.SortKeys) != 1 || findPlan.SortKeys[0].Path != "name" || findPlan.SortKeys[0].Descending {
		t.Fatalf("find sort keys = %+v", findPlan.SortKeys)
	}
	filter := findPlan.Input.Input
	if filter.PredicateExpr == nil {
		t.Fatal("find filter missing PredicateExpr")
	}
	bin, ok := filter.PredicateExpr.(BinaryOp)
	if !ok || bin.Op != "$gt" {
		t.Fatalf("find predicate typed = %T %+v", filter.PredicateExpr, filter.PredicateExpr)
	}
	cast, ok := bin.Left.(Call)
	if !ok || cast.Name != "$toInt" {
		t.Fatalf("find predicate cast = %T %+v", bin.Left, bin.Left)
	}
	textCall, ok := cast.Args[0].(Call)
	if !ok || textCall.Name != "json_text" {
		t.Fatalf("find predicate json text = %T %+v", cast.Args[0], cast.Args[0])
	}
	if fp, ok := textCall.Args[0].(FieldPath); !ok || fp.Path != "age" {
		t.Fatalf("find predicate field path = %+v", textCall.Args)
	}
	if lit, ok := bin.Right.(Literal); !ok || lit.Value.Kind != core.KindInt64 || lit.Value.Int64 != 30 {
		t.Fatalf("find predicate literal = %+v", bin.Right)
	}
	proj := findPlan.Input
	if len(proj.Projection) != 2 {
		t.Fatalf("find projection typed = %+v", proj.Projection)
	}
	if proj.Projection[0].Path != "name" || proj.Projection[1].Path != "age" {
		t.Fatalf("find projection paths = %+v", proj.Projection)
	}
	if fp, ok := proj.Projection[1].Expr.(FieldPath); !ok || fp.Path != "age" {
		t.Fatalf("doc->'$.age' typed = %T %+v", proj.Projection[1].Expr, proj.Projection[1].Expr)
	}

	// GROUP BY / HAVING typed aggregate specs.
	groupPlan := mustParseSQL(t, `
SELECT doc->>'status' AS status, COUNT(*) AS n, SUM(doc->>'total'::int) AS total
FROM shop.orders GROUP BY doc->>'status' HAVING COUNT(*) > 1 ORDER BY n DESC;`)
	if err := ValidatePlan(&groupPlan); err != nil {
		t.Fatalf("group plan validation: %v", err)
	}
	if groupPlan.SortKeys == nil || len(groupPlan.SortKeys) != 1 || groupPlan.SortKeys[0].Path != "n" || !groupPlan.SortKeys[0].Descending {
		t.Fatalf("group sort keys = %+v", groupPlan.SortKeys)
	}
	having := groupPlan.Input.Input
	if having.PredicateExpr == nil || !strings.Contains(ExplainString(having.PredicateExpr), "$count") {
		t.Fatalf("having typed = %v", ExplainString(having.PredicateExpr))
	}
	agg := having.Input
	if agg.GroupExpr == nil {
		t.Fatal("aggregate missing GroupExpr")
	}
	if !strings.Contains(ExplainString(agg.GroupExpr), "json_text") {
		t.Fatalf("group expr = %s", ExplainString(agg.GroupExpr))
	}
	if len(agg.AggregateSpecs) != 2 {
		t.Fatalf("aggregate specs = %+v", agg.AggregateSpecs)
	}
	if agg.AggregateSpecs[0].Name != "$count" || agg.AggregateSpecs[1].Name != "$sum" {
		t.Fatalf("aggregate spec names = %+v", agg.AggregateSpecs)
	}
	if agg.AggregateSpecs[1].Expr == nil || agg.AggregateSpecs[1].Args == nil {
		t.Fatalf("sum spec = %+v", agg.AggregateSpecs[1])
	}

	// JOIN typed JoinSpec + ValidatePlan.
	joinPlan := mustParseSQL(t, `
SELECT o.doc->>'_id' AS id, c.doc->>'name' AS customer FROM orders o
INNER JOIN customers c ON o.doc->>'customerId' = c.doc->>'_id';`)
	if err := ValidatePlan(&joinPlan); err != nil {
		t.Fatalf("join plan validation: %v", err)
	}
	lookup := joinPlan.Input
	if lookup.Join == nil || lookup.Join.RightCollection != "customers" || lookup.Join.AsField != "c" || lookup.Join.Predicate == nil {
		t.Fatalf("join typed = %+v", lookup.Join)
	}

	// UNION plan validates.
	unionPlan := mustParseSQL(t, `SELECT doc->>'name' AS name FROM users UNION ALL SELECT doc->>'name' AS name FROM admins ORDER BY name LIMIT 5;`)
	if err := ValidatePlan(&unionPlan); err != nil {
		t.Fatalf("union plan validation: %v", err)
	}
	if unionPlan.SortKeys == nil || unionPlan.SortKeys[0].Path != "name" {
		t.Fatalf("union sort keys = %+v", unionPlan.SortKeys)
	}

	// DISTINCT / OFFSET / subquery-from validate.
	for _, sql := range []string{
		`SELECT DISTINCT doc->>'city' AS city FROM users LIMIT 3 OFFSET 2;`,
		`SELECT s.doc->>'name' AS name FROM (SELECT doc->>'name' AS name FROM users) s WHERE s.doc->>'name' LIKE 'A%';`,
		`WITH paid AS (SELECT doc->>'id' AS id FROM orders WHERE doc->>'status' = 'paid') SELECT doc->>'name' AS name FROM paid;`,
		`SELECT doc->>'name' AS name, ROW_NUMBER() OVER (PARTITION BY doc->>'city' ORDER BY doc->>'age'::int DESC) AS rn FROM users;`,
		`SELECT CASE WHEN doc->>'age'::int >= 18 THEN 'adult' ELSE 'minor' END AS bucket, COALESCE(doc->>'nick', 'none') AS nick, NULLIF(doc->>'nick', '') AS n2 FROM users;`,
		`SELECT doc->>'name' FROM users WHERE doc->>'age'::int IN (25, 34) AND doc->>'age'::int NOT BETWEEN 30 AND 20 AND doc->>'name' ILIKE 'a%' AND doc->>'name' || 'x' = 'Alicex';`,
	} {
		p := mustParseSQL(t, sql)
		if err := ValidatePlan(&p); err != nil {
			t.Errorf("ValidatePlan(%q): %v", sql, err)
		}
	}

	// Window projection expression is typed as a Call and window plan is valid.
	windowPlan := mustParseSQL(t, `SELECT doc->>'name' AS name, ROW_NUMBER() OVER (PARTITION BY doc->>'city' ORDER BY doc->>'age'::int DESC) AS rn FROM users;`)
	winProj := windowPlan.Projection
	if len(winProj) != 2 {
		t.Fatalf("window projection = %+v", winProj)
	}
	call, ok := winProj[1].Expr.(Call)
	if !ok || call.Name != "row_number" {
		t.Fatalf("window expr typed = %T %+v", winProj[1].Expr, winProj[1].Expr)
	}

	// DML typed CommandSpec + predicate.
	insertPlan := mustParseSQL(t, `INSERT INTO shop.orders (doc) VALUES ('{"_id":"ord-1"}') RETURNING doc;`)
	if err := ValidatePlan(&insertPlan); err != nil {
		t.Fatalf("insert plan validation: %v", err)
	}
	if insertPlan.Command == nil || insertPlan.Command.CmdName != "insert" {
		t.Fatalf("insert Command = %+v", insertPlan.Command)
	}
	if !strings.Contains(fmt.Sprint(insertPlan.Command.Args), "columns") || !strings.Contains(fmt.Sprint(insertPlan.Command.Args), "returning") {
		t.Fatalf("insert Command args = %+v", insertPlan.Command.Args)
	}
	updatePlan := mustParseSQL(t, `UPDATE shop.orders SET doc = json_set(doc, '$.status', 'paid') WHERE doc->>'_id' = 'ord-1' RETURNING doc;`)
	if err := ValidatePlan(&updatePlan); err != nil {
		t.Fatalf("update plan validation: %v", err)
	}
	if updatePlan.Command == nil || updatePlan.Command.CmdName != "update" || updatePlan.PredicateExpr == nil {
		t.Fatalf("update typed = %+v / %v", updatePlan.Command, updatePlan.PredicateExpr)
	}
	deletePlan := mustParseSQL(t, `DELETE FROM shop.orders WHERE doc->>'status' = 'cancelled';`)
	if err := ValidatePlan(&deletePlan); err != nil {
		t.Fatalf("delete plan validation: %v", err)
	}
	if deletePlan.Command == nil || deletePlan.Command.CmdName != "delete" || deletePlan.PredicateExpr == nil {
		t.Fatalf("delete typed = %+v / %v", deletePlan.Command, deletePlan.PredicateExpr)
	}
}
