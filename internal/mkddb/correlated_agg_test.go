package mkddb

import (
	"fmt"
	"strings"
	"testing"
)

func TestDependentAggregateScalarSemantics(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ca_orders (id BIGINT PRIMARY KEY, customer_id BIGINT NOT NULL, amount INT NOT NULL, placed_at DATETIME NOT NULL, status VARCHAR(16) NOT NULL)`)
	testExec(t, db, `CREATE TABLE ca_customers (id BIGINT PRIMARY KEY, tier VARCHAR(8) NOT NULL)`)
	testExec(t, db, `CREATE TABLE ca_returns (id BIGINT PRIMARY KEY, order_id BIGINT NOT NULL, refunded_at DATETIME NULL, amount INT NOT NULL)`)
	testExec(t, db, `CREATE TABLE ca_daily (sales_date DATE NOT NULL, customer_id BIGINT NOT NULL, refund_cents INT NOT NULL, PRIMARY KEY (sales_date, customer_id))`)
	for i := 1; i <= 12; i++ {
		cust := int64((i-1)%4 + 1)
		amount := int64(i * 10)
		day := "2026-12-01"
		if i > 8 {
			day = "2026-12-02"
		}
		testExec(t, db, `INSERT INTO ca_orders VALUES (?, ?, ?, ?, ?)`, i, cust, amount, day+" 10:00:00", "delivered")
		testExec(t, db, `INSERT INTO ca_customers VALUES (?, ?)`, i, "gold")
	}
	testExec(t, db, `INSERT INTO ca_returns VALUES (1, 1, '2026-12-02 12:00:00', 25)`)
	testExec(t, db, `INSERT INTO ca_returns VALUES (2, 2, NULL, 99)`)
	testExec(t, db, `INSERT INTO ca_daily VALUES ('2026-12-02', 1, 0), ('2026-12-02', 99, 0)`)

	// Q0642 shape: outer rows above their customer's average, with a zero-row
	// customer exercising empty aggregate groups.
	rs := testQuery(t, db, `SELECT o.id FROM ca_orders o WHERE o.amount > (SELECT AVG(o2.amount) FROM ca_orders o2 WHERE o2.customer_id = o.customer_id) ORDER BY o.id`)
	if len(rs.Rows) == 0 {
		t.Fatalf("expected above-average orders, got none")
	}
	got := []string{}
	for _, r := range rs.Rows {
		got = append(got, fmt.Sprint(r[0]))
	}
	if strings.Join(got, ",") != "9,10,11,12" {
		t.Fatalf("above-average ids=%v", got)
	}

	// Empty group and NULL outer key semantics.
	rs = testQuery(t, db, `SELECT c.id, (SELECT COALESCE(SUM(o.amount), 0) FROM ca_orders o WHERE o.customer_id = c.id) FROM ca_customers c WHERE c.id IN (5, 99) ORDER BY c.id`)
	if len(rs.Rows) != 1 || fmt.Sprint(rs.Rows[0][0]) != "5" || asI64(t, rs.Rows[0][1]) != 0 {
		t.Fatalf("empty group wrapper rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id, (SELECT SUM(o.amount) FROM ca_orders o WHERE o.customer_id = ca_customers.id) FROM ca_customers WHERE id = 999`)
	if len(rs.Rows) != 0 {
		t.Fatalf("unexpected rows for missing customer: %v", rs.Rows)
	}

	// JOINed inner source.
	testExec(t, db, `CREATE TABLE ca_lines (order_id BIGINT NOT NULL, product_id BIGINT NOT NULL, line_total INT NOT NULL)`)
	testExec(t, db, `INSERT INTO ca_lines VALUES (1, 1, 30), (1, 2, 20), (2, 1, 50), (3, 2, 90)`)
	rs = testQuery(t, db, `SELECT o.id, (SELECT SUM(li.line_total) FROM ca_lines li JOIN ca_orders oi ON oi.id = li.order_id WHERE oi.customer_id = o.customer_id) FROM ca_orders o WHERE o.id = 1`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][1]) != 50 {
		t.Fatalf("joined dependent aggregate rows=%v", rs.Rows)
	}

	// Expression-key correlation: DATE(inner datetime) = outer DATE column.
	// Only row 1 has a refunded return placed on 2026-12-02.
	rs = testQuery(t, db, `SELECT d.sales_date, d.customer_id, (SELECT COALESCE(SUM(r.amount), 0) FROM ca_returns r JOIN ca_orders o ON o.id = r.order_id WHERE o.customer_id = d.customer_id AND r.refunded_at IS NOT NULL AND DATE(r.refunded_at) = d.sales_date) FROM ca_daily d ORDER BY d.sales_date, d.customer_id`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][2]) != 25 || asI64(t, rs.Rows[1][2]) != 0 {
		t.Fatalf("date expression correlation rows=%v", rs.Rows)
	}

	// Composite key with NULL inner key ignored.
	rs = testQuery(t, db, `SELECT c.id, (SELECT SUM(o.amount) FROM ca_orders o WHERE o.customer_id = c.id AND o.status = c.tier) FROM ca_customers c WHERE c.id = 1`)
	if len(rs.Rows) != 1 || rs.Rows[0][1] != nil {
		t.Fatalf("tier composite rows=%v", rs.Rows)
	}
}

func TestDependentAggregateCountersAndUpdate(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE cau_orders (id BIGINT PRIMARY KEY, customer_id BIGINT NOT NULL, amount DECIMAL(18,2) NOT NULL)`)
	testExec(t, db, `CREATE TABLE cau_stats (customer_id BIGINT NOT NULL, total DECIMAL(18,2) NOT NULL, cnt INT NOT NULL, PRIMARY KEY (customer_id))`)
	for i := 1; i <= 40; i++ {
		testExec(t, db, `INSERT INTO cau_orders VALUES (?, ?, ?)`, i, (i-1)%5+1, "10.25")
	}
	for i := 1; i <= 5; i++ {
		testExec(t, db, `INSERT INTO cau_stats VALUES (?, 0, 0)`, i)
	}
	before := db.ExecutionCounters()
	rs := testQuery(t, db, `SELECT o.id FROM cau_orders o WHERE o.amount >= (SELECT AVG(o2.amount) FROM cau_orders o2 WHERE o2.customer_id = o.customer_id)`)
	if len(rs.Rows) != 40 {
		t.Fatalf("avg rows=%d", len(rs.Rows))
	}
	after := db.ExecutionCounters()
	if after.CorrelatedAggBuilds <= before.CorrelatedAggBuilds {
		t.Fatalf("expected dependent aggregate build; before=%+v after=%+v", before, after)
	}
	if after.CorrelatedAggInnerRows-before.CorrelatedAggInnerRows > 1000 {
		t.Fatalf("inner rows visited should be linear, got %d", after.CorrelatedAggInnerRows-before.CorrelatedAggInnerRows)
	}
	// UPDATE assignment using a dependent aggregate, decimal precision preserved.
	before = db.ExecutionCounters()
	testExec(t, db, `UPDATE cau_stats s SET total = (SELECT SUM(o.amount) FROM cau_orders o WHERE o.customer_id = s.customer_id), cnt = (SELECT COUNT(*) FROM cau_orders o WHERE o.customer_id = s.customer_id)`)
	got := testQuery(t, db, `SELECT total, cnt FROM cau_stats WHERE customer_id = 1`)
	if fmt.Sprint(got.Rows[0][0]) != "82.00" || asI64(t, got.Rows[0][1]) != 8 {
		t.Fatalf("update dependent aggregate=%v", got.Rows)
	}
	after = db.ExecutionCounters()
	if after.CorrelatedAggInnerRows-before.CorrelatedAggInnerRows > 1000 {
		t.Fatalf("update inner rows linear=%d", after.CorrelatedAggInnerRows-before.CorrelatedAggInnerRows)
	}

	// Same-table inner source under a mutating UPDATE must fall back to normal
	// per-row evaluation and stay correct.
	testExec(t, db, `CREATE TABLE cau_self (id BIGINT PRIMARY KEY, grp INT NOT NULL, v INT NOT NULL)`)
	testExec(t, db, `INSERT INTO cau_self VALUES (1,1,10),(2,1,30),(3,2,5)`)
	before = db.ExecutionCounters()
	testExec(t, db, `UPDATE cau_self s SET v = (SELECT MAX(x.v) FROM cau_self x WHERE x.grp = s.grp) WHERE grp = 1`)
	after = db.ExecutionCounters()
	if after.CorrelatedAggBuilds != before.CorrelatedAggBuilds {
		t.Fatalf("same-table mutation should not use dependent aggregate build")
	}
	rs = testQuery(t, db, `SELECT id, v FROM cau_self WHERE grp = 1 ORDER BY id`)
	if asI64(t, rs.Rows[0][1]) != 30 || asI64(t, rs.Rows[1][1]) != 30 {
		t.Fatalf("self update values=%v", rs.Rows)
	}
}

func TestDependentAggregateBatchedIndexProbeAndCollation(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE cab_inner (id BIGINT PRIMARY KEY, k BIGINT NOT NULL, amount INT NOT NULL)`)
	testExec(t, db, `CREATE INDEX idx_cab_k ON cab_inner(k)`)
	for i := 1; i <= 100; i++ {
		testExec(t, db, `INSERT INTO cab_inner VALUES (?, ?, ?)`, i, i, 10)
	}
	testExec(t, db, `ANALYZE TABLE cab_inner`)
	testExec(t, db, `CREATE TABLE cab_outer (id BIGINT PRIMARY KEY, k BIGINT NOT NULL)`)
	for i := 1; i <= 4; i++ {
		testExec(t, db, `INSERT INTO cab_outer VALUES (?, ?)`, i, i)
	}
	before := db.ExecutionCounters()
	rs := testQuery(t, db, `SELECT o.id, (SELECT SUM(i.amount) FROM cab_inner i WHERE i.k = o.k) FROM cab_outer o ORDER BY o.id`)
	if len(rs.Rows) != 4 || asI64(t, rs.Rows[0][1]) != 10 {
		t.Fatalf("batched probe rows=%v", rs.Rows)
	}
	after := db.ExecutionCounters()
	if after.CorrelatedAggProbes-before.CorrelatedAggProbes < 4 {
		t.Fatalf("expected per-key probes, got %d", after.CorrelatedAggProbes-before.CorrelatedAggProbes)
	}
	if after.CorrelatedAggInnerRows-before.CorrelatedAggInnerRows > 100 {
		t.Fatalf("batched probe visited too many rows: %d", after.CorrelatedAggInnerRows-before.CorrelatedAggInnerRows)
	}

	// Case-insensitive collation grouping/lookup.
	testExec(t, db, `CREATE TABLE cab_names (id BIGINT PRIMARY KEY, name VARCHAR(16) COLLATE utf8mb4_general_ci NOT NULL, amount INT NOT NULL)`)
	testExec(t, db, `INSERT INTO cab_names VALUES (1,'Alpha',5),(2,'alpha',7),(3,'Beta',11)`)
	rs = testQuery(t, db, `SELECT 'ALPHA', (SELECT SUM(n.amount) FROM cab_names n WHERE n.name = 'ALPHA')`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][1]) != 12 {
		t.Fatalf("collation dependent aggregate=%v", rs.Rows)
	}
}

func TestDependentAggregateExplainAndOptimizerTrace(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ca_et (id BIGINT PRIMARY KEY, customer_id BIGINT NOT NULL, amount INT NOT NULL)`)
	testExec(t, db, `INSERT INTO ca_et VALUES (1,1,10),(2,1,30),(3,2,5)`)
	expl := testQuery(t, db, `EXPLAIN SELECT id FROM ca_et o WHERE o.amount > (SELECT AVG(o2.amount) FROM ca_et o2 WHERE o2.customer_id = o.customer_id)`)
	if len(expl.Rows) != 1 {
		t.Fatalf("explain rows=%v", expl.Rows)
	}
	planText := fmt.Sprint(expl.Rows[0][0])
	if !strings.Contains(planText, "dependent aggregate: hash_group") || !strings.Contains(planText, "o2.customer_id") {
		t.Fatalf("dependent aggregate explain=%q", planText)
	}
	expl = testQuery(t, db, `EXPLAIN FORMAT=TREE SELECT id FROM ca_et o WHERE o.amount > (SELECT AVG(o2.amount) FROM ca_et o2 WHERE o2.customer_id = o.customer_id)`)
	if len(expl.Rows) != 1 || !strings.Contains(fmt.Sprint(expl.Rows[0][0]), "dependent aggregate: hash_group") {
		t.Fatalf("dependent aggregate tree explain=%v", expl.Rows)
	}
	// Fallback reason is reported for a correlated aggregate outside normal form.
	expl = testQuery(t, db, `EXPLAIN SELECT id FROM ca_et o WHERE o.amount > (SELECT AVG(o2.amount) FROM ca_et o2 WHERE o2.customer_id = o.customer_id LIMIT 1)`)
	if len(expl.Rows) != 1 || !strings.Contains(fmt.Sprint(expl.Rows[0][0]), "dependent aggregate: fallback_relational") {
		t.Fatalf("fallback explain=%v", expl.Rows)
	}
	testExec(t, db, `SET optimizer_trace = 'enabled=on'`)
	_ = testQuery(t, db, `SELECT id FROM ca_et o WHERE o.amount > (SELECT AVG(o2.amount) FROM ca_et o2 WHERE o2.customer_id = o.customer_id)`)
	tr := testQuery(t, db, `SELECT TRACE FROM information_schema.optimizer_trace`)
	if len(tr.Rows) != 1 {
		t.Fatalf("trace rows=%v", tr.Rows)
	}
	traceText := fmt.Sprint(tr.Rows[0][0])
	if !strings.Contains(traceText, "dependent_aggregates") || !strings.Contains(traceText, "hash_group") || !strings.Contains(traceText, "o2.customer_id") {
		t.Fatalf("trace missing dependent aggregate decision: %.500s", traceText)
	}
}

func TestDependentAggregateUngroupedCacheDuplicatesAndNulls(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE dag_orders (id BIGINT PRIMARY KEY, customer_id BIGINT NULL, amount INT NULL)`)
	testExec(t, db, `CREATE TABLE dag_outer (seq BIGINT PRIMARY KEY, customer_id BIGINT NULL, tag VARCHAR(4))`)
	testExec(t, db, `INSERT INTO dag_orders VALUES (1,1,10),(2,1,20),(3,1,NULL),(4,2,5),(5,2,15),(6,NULL,100),(7,3,7)`)
	// Duplicate outer keys, a NULL outer key, and a key with an empty group.
	testExec(t, db, `INSERT INTO dag_outer VALUES (1,1,'a'),(2,1,'b'),(3,2,'c'),(4,2,'d'),(5,NULL,'e'),(6,99,'f')`)

	// Multiple scalar subqueries in the projection exercise the per-expression
	// type cache across rows with duplicate outer keys and NULL keys.
	rs := testQuery(t, db, `SELECT o.seq,
		(SELECT AVG(i.amount) FROM dag_orders i WHERE i.customer_id = o.customer_id),
		(SELECT SUM(i.amount) FROM dag_orders i WHERE i.customer_id = o.customer_id),
		(SELECT COUNT(i.amount) FROM dag_orders i WHERE i.customer_id = o.customer_id),
		(SELECT COUNT(*) FROM dag_orders i WHERE i.customer_id = o.customer_id),
		(SELECT COALESCE(SUM(i.amount), 0) FROM dag_orders i WHERE i.customer_id = o.customer_id)
		FROM dag_outer o ORDER BY o.seq`)
	if len(rs.Rows) != 6 {
		t.Fatalf("rows=%v", rs.Rows)
	}
	type wantAgg struct {
		avg  string
		sum  int64
		cnt  int64
		star int64
		co   int64
	}
	want := []wantAgg{
		{"15.0000", 30, 2, 3, 30},
		{"15.0000", 30, 2, 3, 30},
		{"10.0000", 20, 2, 2, 20},
		{"10.0000", 20, 2, 2, 20},
		{"", 0, 0, 0, 0},
		{"", 0, 0, 0, 0},
	}
	for i, w := range want {
		if cell(t, rs, i, 1) == nil {
			if w.avg != "" {
				t.Fatalf("row %d avg=NULL want %s", i, w.avg)
			}
		} else if got := mustDecimalString(t, cell(t, rs, i, 1)); got != w.avg {
			t.Fatalf("row %d avg=%s want %s", i, got, w.avg)
		}
		if cell(t, rs, i, 2) == nil {
			if w.sum != 0 {
				t.Fatalf("row %d sum=NULL want %d", i, w.sum)
			}
		} else if got := asI64(t, cell(t, rs, i, 2)); got != w.sum {
			t.Fatalf("row %d sum=%d want %d", i, got, w.sum)
		}
		if got := asI64(t, cell(t, rs, i, 3)); got != w.cnt {
			t.Fatalf("row %d count=%d want %d", i, got, w.cnt)
		}
		if got := asI64(t, cell(t, rs, i, 4)); got != w.star {
			t.Fatalf("row %d count(*)=%d want %d", i, got, w.star)
		}
		if got := asI64(t, cell(t, rs, i, 5)); got != w.co {
			t.Fatalf("row %d coalesce=%d want %d", i, got, w.co)
		}
	}

	before := db.ExecutionCounters()
	rs = testQuery(t, db, `SELECT oi.id FROM dag_orders oi WHERE oi.amount > (SELECT AVG(oi2.amount) FROM dag_orders oi2 WHERE oi2.customer_id = oi.customer_id) ORDER BY oi.id`)
	after := db.ExecutionCounters()
	if after.CorrelatedAggBuilds-before.CorrelatedAggBuilds != 1 {
		t.Fatalf("expected one dependent aggregate build, got %d", after.CorrelatedAggBuilds-before.CorrelatedAggBuilds)
	}
	if got := after.CorrelatedAggInnerRows - before.CorrelatedAggInnerRows; got != 7 {
		t.Fatalf("expected one inner scan of 7 rows, got %d", got)
	}
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 2 || asI64(t, cell(t, rs, 1, 0)) != 5 {
		t.Fatalf("above-average rows=%v", rs.Rows)
	}
	expl := testQuery(t, db, `EXPLAIN SELECT oi.id FROM dag_orders oi WHERE oi.amount > (SELECT AVG(oi2.amount) FROM dag_orders oi2 WHERE oi2.customer_id = oi.customer_id)`)
	if len(expl.Rows) != 1 || !strings.Contains(fmt.Sprint(expl.Rows[0][0]), "dependent aggregate: hash_group") {
		t.Fatalf("explain=%v", expl.Rows)
	}
}
