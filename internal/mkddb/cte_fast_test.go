package mkddb

import (
	"fmt"
	"strings"
	"testing"
)

func TestRankedCTEScansOnlySelectedPartitions(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ranked_input (id BIGINT PRIMARY KEY, grp BIGINT, KEY by_grp (grp))`)
	var values []string
	for id := 1; id <= 1000; id++ {
		values = append(values, fmt.Sprintf("(%d,%d)", id, id%100))
	}
	testExec(t, db, "INSERT INTO ranked_input VALUES "+strings.Join(values, ","))
	testQuery(t, db, `SELECT COUNT(*) FROM ranked_input WHERE grp = 7`)

	before := db.ExecutionCounters()
	result := testQuery(t, db, `WITH ranked (id, g, rn) AS (
		SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id DESC) FROM ranked_input
	) SELECT r.id FROM ranked AS r WHERE r.g IN (12, 7, 12) AND r.rn = 1 AND r.id <> 907 ORDER BY r.id`)
	if len(result.Rows) != 1 || result.Rows[0][0] != int64(912) {
		t.Fatalf("rank before applying the ID filter: %v", result.Rows)
	}
	after := db.ExecutionCounters()
	if slots := after.IndexCandidateSlots - before.IndexCandidateSlots; slots != 20 {
		t.Fatalf("ranked CTE visited %d index candidates, want 20", slots)
	}

	result = testQuery(t, db, `WITH ranked AS (
		SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id DESC) AS rn,
		ROW_NUMBER() OVER (ORDER BY id DESC) AS global_rn FROM ranked_input
	) SELECT id, global_rn FROM ranked WHERE grp = 7 AND rn = 1`)
	if len(result.Rows) != 1 || result.Rows[0][0] != int64(907) || result.Rows[0][1] != int64(94) {
		t.Fatalf("window spanning all partitions changed: %v", result.Rows)
	}
}

func TestCTEDateSeriesHashAggFastPath(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE cte_orders (id BIGINT PRIMARY KEY AUTO_INCREMENT, placed_at DATETIME NULL, grand_total_cents BIGINT NOT NULL)`)
	testExec(t, db, `INSERT INTO cte_orders (placed_at, grand_total_cents) VALUES
		('2026-12-01 08:00:00', 100),
		('2026-12-01 23:59:59', 200),
		('2026-12-03 10:30:00', 50),
		(NULL, 999),
		('2026-11-30 10:00:00', 77)`)

	q := `WITH RECURSIVE days AS (
		SELECT DATE('2026-12-01') AS day
		UNION ALL
		SELECT DATE_ADD(day, INTERVAL 1 DAY) FROM days WHERE day < '2026-12-04'
	)
	SELECT d.day, COUNT(o.id) AS orders, COALESCE(SUM(o.grand_total_cents), 0) AS revenue
	FROM days d LEFT JOIN cte_orders o ON DATE(o.placed_at) = d.day
	GROUP BY d.day ORDER BY d.day`
	rs := testQuery(t, db, q)
	if len(rs.Rows) != 4 {
		t.Fatalf("rows=%v, want 4", rs.Rows)
	}
	wantDays := []string{"2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04"}
	wantCounts := []int64{2, 0, 1, 0}
	wantSums := []int64{300, 0, 50, 0}
	for i := range wantDays {
		if got := asStr(cell(t, rs, i, 0)); got != wantDays[i] {
			t.Fatalf("row %d day=%q want %q", i, got, wantDays[i])
		}
		if got := asI64(t, cell(t, rs, i, 1)); got != wantCounts[i] {
			t.Fatalf("row %d count=%d want %d", i, got, wantCounts[i])
		}
		if got := asI64(t, cell(t, rs, i, 2)); got != wantSums[i] {
			t.Fatalf("row %d sum=%d want %d", i, got, wantSums[i])
		}
	}

	expl := testQuery(t, db, "EXPLAIN "+q)
	plan := asStr(expl.Rows[0][0])
	if !strings.Contains(plan, "RelationalPlan(cte_date_series_hash_agg") || strings.Contains(plan, "fallback") {
		t.Fatalf("EXPLAIN plan=%s", plan)
	}
}

func TestCTEDateSeriesHashAggEmptyAndDuplicateRows(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE cte_orders2 (id BIGINT PRIMARY KEY AUTO_INCREMENT, placed_at DATETIME NULL, grand_total_cents BIGINT NOT NULL)`)
	testExec(t, db, `INSERT INTO cte_orders2 (placed_at, grand_total_cents) VALUES
		('2026-12-01 00:00:00', 10), ('2026-12-01 12:00:00', 20)`)

	// Empty CTE: LEFT JOIN still yields no groups.
	empty := `WITH days AS (SELECT DATE('2026-12-01') AS day WHERE 1 = 0)
	SELECT d.day, COUNT(o.id), COALESCE(SUM(o.grand_total_cents), 0)
	FROM days d LEFT JOIN cte_orders2 o ON DATE(o.placed_at) = d.day
	GROUP BY d.day ORDER BY d.day`
	if rs := testQuery(t, db, empty); len(rs.Rows) != 0 {
		t.Fatalf("empty CTE rows=%v", rs.Rows)
	}

	// Duplicate CTE rows multiply the matching join rows before grouping.
	dup := `WITH days AS (
		SELECT '2026-12-01' AS day UNION ALL SELECT '2026-12-01' AS day
	)
	SELECT d.day, COUNT(o.id), COALESCE(SUM(o.grand_total_cents), 0)
	FROM days d LEFT JOIN cte_orders2 o ON DATE(o.placed_at) = d.day
	GROUP BY d.day ORDER BY d.day`
	rs := testQuery(t, db, dup)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 1)) != 4 || asI64(t, cell(t, rs, 0, 2)) != 60 {
		t.Fatalf("duplicate CTE rows=%v", rs.Rows)
	}

	// String literal day coerces against DATE(placed_at).
	lit := `WITH days AS (SELECT '2026-12-01' AS day)
	SELECT d.day, COUNT(o.id), COALESCE(SUM(o.grand_total_cents), 0)
	FROM days d LEFT JOIN cte_orders2 o ON DATE(o.placed_at) = d.day
	GROUP BY d.day ORDER BY d.day`
	rs = testQuery(t, db, lit)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 1)) != 2 || asI64(t, cell(t, rs, 0, 2)) != 30 {
		t.Fatalf("literal-day rows=%v", rs.Rows)
	}
}

func TestCTEStreamTopKFastPath(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE cte_variants (id BIGINT PRIMARY KEY, sku VARCHAR(32) NOT NULL, product_id BIGINT NOT NULL)`)
	testExec(t, db, `CREATE TABLE cte_inventory (variant_id BIGINT NOT NULL, warehouse_id INT NOT NULL, quantity INT NOT NULL, reorder_point INT NOT NULL, PRIMARY KEY (variant_id, warehouse_id))`)
	for i := 1; i <= 6; i++ {
		testExec(t, db, `INSERT INTO cte_variants VALUES (?, ?, ?)`, i, "SKU-"+string(rune('0'+i)), i)
	}
	// Low-stock rows have (reorder_point+20-quantity): 56, 56, 50, 40; ties on 56.
	testExec(t, db, `INSERT INTO cte_inventory VALUES
		(1, 2, 0, 36),
		(1, 1, 0, 36),
		(2, 1, 0, 36),
		(3, 1, 0, 30),
		(4, 1, 0, 20),
		(5, 1, 10, 5),
		(6, 1, 10, 5)`)

	q := `WITH low_stock AS (
		SELECT i.variant_id, i.warehouse_id, i.quantity, i.reorder_point, v.sku, v.product_id
		FROM cte_inventory i JOIN cte_variants v ON v.id = i.variant_id
		WHERE i.quantity <= i.reorder_point
	)
	SELECT variant_id, warehouse_id, sku, product_id, quantity, reorder_point,
	       (reorder_point + 20 - quantity) AS suggested_order
	FROM low_stock
	ORDER BY suggested_order DESC, variant_id, warehouse_id LIMIT 3`
	// Warm the query once, then measure raw-filter counter delta.
	rs := testQuery(t, db, q)
	if len(rs.Rows) != 3 {
		t.Fatalf("rows=%v", rs.Rows)
	}
	// Expected order: (1,1,56), (1,2,56), (2,1,56).
	want := [][2]int64{{1, 1}, {1, 2}, {2, 1}}
	for i, w := range want {
		if got1, got2 := asI64(t, cell(t, rs, i, 0)), asI64(t, cell(t, rs, i, 1)); got1 != w[0] || got2 != w[1] {
			t.Fatalf("row %d got (%d,%d) want %v", i, got1, got2, w)
		}
		if got := asI64(t, cell(t, rs, i, 6)); got != 56 {
			t.Fatalf("row %d suggested_order=%d want 56", i, got)
		}
	}

	db.ClearQueryCache()
	before := db.ExecutionCounters()
	_ = testQuery(t, db, q)
	after := db.ExecutionCounters()
	if after.RowsRawFiltered-before.RowsRawFiltered == 0 {
		t.Fatalf("expected pushed left-leaf predicate to filter raw rows: before=%+v after=%+v", before, after)
	}
	if after.TopKStreamed-before.TopKStreamed == 0 {
		t.Fatalf("expected CTE top-K fast path to run: before=%+v after=%+v", before, after)
	}

	expl := testQuery(t, db, "EXPLAIN "+q)
	plan := asStr(expl.Rows[0][0])
	if !strings.Contains(plan, "RelationalPlan(cte_stream_topk") || strings.Contains(plan, "fallback") {
		t.Fatalf("EXPLAIN plan=%s", plan)
	}
}

func TestFastCTEWindowRankedOuterOrderLimit(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE cte_rank_customers (id BIGINT PRIMARY KEY, email VARCHAR(32), country VARCHAR(8), created_at DATETIME, status VARCHAR(8))`)
	testExec(t, db, `INSERT INTO cte_rank_customers VALUES
		(1,'a@x','US','2026-01-01 10:00:00','active'),
		(2,'b@x','US','2026-01-01 10:00:00','active'),
		(3,'c@x','US','2026-01-02 10:00:00','active'),
		(4,'d@x','US','2026-01-03 10:00:00','active'),
		(5,'e@x','GB','2026-01-01 10:00:00','active'),
		(6,'f@x','GB','2026-01-02 10:00:00','inactive'),
		(7,'g@x','CA','2026-01-01 10:00:00','inactive')`)
	q := `WITH ranked AS (
		SELECT id, email, country, created_at,
		       ROW_NUMBER() OVER (PARTITION BY country ORDER BY created_at DESC, id DESC) AS rn
		FROM cte_rank_customers WHERE status = 'active'
	)
	SELECT country, id, email, created_at
	FROM ranked WHERE rn <= 2
	ORDER BY country, rn, id LIMIT 10`
	db.ClearQueryCache()
	before := db.ExecutionCounters()
	rs := testQuery(t, db, q)
	after := db.ExecutionCounters()
	if after.TopKStreamed-before.TopKStreamed == 0 {
		t.Fatalf("expected CTE window fast path, counters before=%+v after=%+v", before, after)
	}
	// US: ids 4,3; GB: id 5 only (id 6 is inactive) => 3 rows.
	if len(rs.Rows) != 3 {
		t.Fatalf("rows=%v want 3", rs.Rows)
	}
	want := [][2]any{{"GB", int64(5)}, {"US", int64(4)}, {"US", int64(3)}}
	for i, w := range want {
		if got := cell(t, rs, i, 0); got != w[0] {
			t.Fatalf("row %d country=%v want %v", i, got, w[0])
		}
		if got := asI64(t, cell(t, rs, i, 1)); got != w[1] {
			t.Fatalf("row %d id=%v want %v", i, got, w[1])
		}
	}
	// rn = 1 picks only newest active per country.
	rs = testQuery(t, db, `WITH ranked AS (
		SELECT id, country, ROW_NUMBER() OVER (PARTITION BY country ORDER BY created_at DESC, id DESC) AS rn
		FROM cte_rank_customers WHERE status = 'active'
	) SELECT id, country FROM ranked WHERE rn = 1 ORDER BY country`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 5 || asI64(t, cell(t, rs, 1, 0)) != 4 {
		t.Fatalf("rn=1 rows=%v", rs.Rows)
	}
}

func TestFastCTEWindowDenseRankNullPartitionsAndTies(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE cte_rank_scores (id BIGINT PRIMARY KEY, dept INT NULL, score INT)`)
	testExec(t, db, `INSERT INTO cte_rank_scores VALUES
		(1,1,10),(2,1,8),(3,1,8),(4,1,5),(5,2,7),(6,2,7),(7,NULL,9),(8,NULL,4),(9,NULL,9)`)
	q := `WITH ranked AS (
		SELECT id, dept, score, DENSE_RANK() OVER (PARTITION BY dept ORDER BY score DESC) AS rnk
		FROM cte_rank_scores
	) SELECT dept, id, score, rnk FROM ranked WHERE rnk <= 2 ORDER BY dept, rnk, id LIMIT 20`
	rs := testQuery(t, db, q)
	// dept 1: score 10 -> rnk1 (id1), score 8 -> rnk2 (ids 2,3)
	// dept 2: score 7 -> rnk1 (ids 5,6)
	// NULL dept: score 9 -> rnk1 (ids 7,9), score 4 -> rnk2 (id8)
	if len(rs.Rows) != 8 {
		t.Fatalf("rows=%v want 8", rs.Rows)
	}
	got := map[int64]int64{}
	for i := range rs.Rows {
		id := asI64(t, cell(t, rs, i, 1))
		got[id] = asI64(t, cell(t, rs, i, 3))
	}
	want := map[int64]int64{1: 1, 2: 2, 3: 2, 5: 1, 6: 1, 7: 1, 8: 2, 9: 1}
	for id, rnk := range want {
		if got[id] != rnk {
			t.Fatalf("id %d rank=%d want %d (all=%v rows=%v)", id, got[id], rnk, got, rs.Rows)
		}
	}
}

func TestFastCTEWindowLAGLeadNTILEAndAggregateCTE(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE cte_events (id BIGINT PRIMARY KEY, ym VARCHAR(7), amount INT)`)
	testExec(t, db, `INSERT INTO cte_events VALUES
		(1,'2026-01',10),(2,'2026-01',20),(3,'2026-02',5),(4,'2026-02',5),(5,'2026-03',30)`)
	// Aggregate CTE + LAG window in outer query.
	q := `WITH monthly AS (
		SELECT ym, SUM(amount) AS total FROM cte_events GROUP BY ym
	) SELECT ym, total, LAG(total, 1, 0) OVER (ORDER BY ym) AS prev,
	         LEAD(total) OVER (ORDER BY ym) AS nxt,
	         NTILE(2) OVER (ORDER BY ym) AS half
	  FROM monthly ORDER BY ym LIMIT 10`
	db.ClearQueryCache()
	before := db.ExecutionCounters()
	rs := testQuery(t, db, q)
	after := db.ExecutionCounters()
	if after.TopKStreamed-before.TopKStreamed == 0 {
		t.Fatalf("expected CTE aggregate window fast path")
	}
	wantTotals := []int64{30, 10, 30}
	wantPrev := []int64{0, 30, 10}
	wantNxt := []any{int64(10), int64(30), nil}
	wantHalf := []int64{1, 1, 2}
	if len(rs.Rows) != 3 {
		t.Fatalf("rows=%v", rs.Rows)
	}
	for i := range wantTotals {
		if got := asI64(t, cell(t, rs, i, 1)); got != wantTotals[i] {
			t.Fatalf("row %d total=%d want %d", i, got, wantTotals[i])
		}
		if got := asI64(t, cell(t, rs, i, 2)); got != wantPrev[i] {
			t.Fatalf("row %d prev=%d want %d", i, got, wantPrev[i])
		}
		if got := cell(t, rs, i, 3); got != wantNxt[i] {
			t.Fatalf("row %d next=%v want %v", i, got, wantNxt[i])
		}
		if got := asI64(t, cell(t, rs, i, 4)); got != wantHalf[i] {
			t.Fatalf("row %d ntile=%d want %d", i, got, wantHalf[i])
		}
	}
	// Empty CTE input yields no rows (and no panic).
	empty := testQuery(t, db, `WITH monthly AS (
		SELECT ym, SUM(amount) AS total FROM cte_events WHERE id < 0 GROUP BY ym
	) SELECT ym, total, LAG(total) OVER (ORDER BY ym) AS prev FROM monthly ORDER BY ym LIMIT 5`)
	if len(empty.Rows) != 0 {
		t.Fatalf("empty rows=%v", empty.Rows)
	}
}

func TestFastWindowLAGLeadNTILEOuterOrderTopK(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE win_series (id BIGINT PRIMARY KEY, grp INT, v INT NULL)`)
	testExec(t, db, `INSERT INTO win_series VALUES
		(1,1,10),(2,1,NULL),(3,1,30),(4,2,5),(5,2,15),(6,2,25),(7,2,35)`)
	q := `SELECT id, grp, v,
	             LAG(v, 1, -1) OVER (PARTITION BY grp ORDER BY id) AS prev_v,
	             LEAD(v) OVER (PARTITION BY grp ORDER BY id) AS next_v,
	             NTILE(2) OVER (PARTITION BY grp ORDER BY id) AS bucket
	      FROM win_series
	      ORDER BY bucket, v, id LIMIT 3 OFFSET 1`
	db.ClearQueryCache()
	before := db.ExecutionCounters()
	rs := testQuery(t, db, q)
	after := db.ExecutionCounters()
	if after.TopKStreamed-before.TopKStreamed == 0 {
		t.Fatalf("expected extended window top-K path")
	}
	if len(rs.Rows) != 3 {
		t.Fatalf("rows=%v", rs.Rows)
	}
	// Rows bucket 1: grp1 id1(v10), id2(vNULL); grp2 id4(v5), id5(v15).
	// Sorted by v ASC: NULL(id2), 5(id4), 10(id1), 15(id5); offset 1 keeps
	// id4, id1, id5. Columns: id, grp, v, prev_v, next_v, bucket.
	if asI64(t, cell(t, rs, 0, 0)) != 4 || asI64(t, cell(t, rs, 0, 3)) != -1 || asI64(t, cell(t, rs, 0, 4)) != 15 || asI64(t, cell(t, rs, 0, 5)) != 1 {
		t.Fatalf("row0=%v", rs.Rows[0])
	}
	if asI64(t, cell(t, rs, 1, 0)) != 1 || asI64(t, cell(t, rs, 1, 3)) != -1 || cell(t, rs, 1, 4) != nil || asI64(t, cell(t, rs, 1, 5)) != 1 {
		t.Fatalf("row1=%v", rs.Rows[1])
	}
	if asI64(t, cell(t, rs, 2, 0)) != 5 || asI64(t, cell(t, rs, 2, 2)) != 15 || asI64(t, cell(t, rs, 2, 3)) != 5 || asI64(t, cell(t, rs, 2, 4)) != 25 || asI64(t, cell(t, rs, 2, 5)) != 1 {
		t.Fatalf("row2=%v", rs.Rows[2])
	}
}

func TestFastCTEWindowJoinDuplicatesAndAliases(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE cte_orders (id BIGINT PRIMARY KEY, customer_id BIGINT, placed_at DATETIME, status VARCHAR(12))`)
	testExec(t, db, `CREATE TABLE cte_items (id BIGINT PRIMARY KEY, order_id BIGINT, sku VARCHAR(16), line_total_cents BIGINT)`)
	testExec(t, db, `INSERT INTO cte_orders VALUES
		(1,10,'2026-11-20 10:00:00','paid'),
		(2,10,'2026-11-21 10:00:00','paid'),
		(3,20,'2026-11-22 10:00:00','paid'),
		(4,30,'2026-10-01 10:00:00','paid')`)
	testExec(t, db, `INSERT INTO cte_items VALUES
		(1,1,'A',100),(2,1,'A',100),(3,1,'B',50),
		(4,2,'C',300),(5,3,'D',80),(6,3,'E',80)`)

	// Aliased inner table + JOIN CTE => duplicate rows flow through outer window.
	q := `WITH ranked AS (
		SELECT oi.id, oi.order_id, oi.sku, oi.line_total_cents,
		       ROW_NUMBER() OVER (PARTITION BY oi.order_id ORDER BY oi.line_total_cents DESC, oi.id) AS rn
		FROM cte_items oi JOIN cte_orders o ON o.id = oi.order_id
		WHERE o.placed_at >= '2026-11-20 00:00:00'
	)
	SELECT order_id, id, sku, line_total_cents, rn
	FROM ranked WHERE rn <= 2
	ORDER BY order_id, rn, id LIMIT 20`
	db.ClearQueryCache()
	before := db.ExecutionCounters()
	rs := testQuery(t, db, q)
	after := db.ExecutionCounters()
	if after.TopKStreamed-before.TopKStreamed == 0 {
		t.Fatalf("expected fused CTE join window path")
	}
	// order 1: (id4? no) items 1(100),2(100),3(50): top2 ids 1,2 (tie by id)
	// order 2: item 4
	// order 3: items 5,6 (tied 80) both included
	if len(rs.Rows) != 5 {
		t.Fatalf("rows=%v want 5", rs.Rows)
	}
	got := make([]string, 0, len(rs.Rows))
	for i := range rs.Rows {
		got = append(got, fmt.Sprintf("%d/%d/%d", asI64(t, cell(t, rs, i, 0)), asI64(t, cell(t, rs, i, 1)), asI64(t, cell(t, rs, i, 4))))
	}
	want := []string{"1/1/1", "1/2/2", "2/4/1", "3/5/1", "3/6/2"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d=%s want %s (all=%v)", i, got[i], want[i], got)
		}
	}

	// Single-table inner CTE with table alias and qualified window columns.
	aliasQ := `WITH ranked AS (
		SELECT o.id, o.customer_id, o.placed_at,
		       ROW_NUMBER() OVER (PARTITION BY o.customer_id ORDER BY o.placed_at DESC, o.id DESC) AS rn
		FROM cte_orders o WHERE o.status = 'paid'
	)
	SELECT customer_id, id FROM ranked WHERE rn = 1 ORDER BY customer_id`
	rs = testQuery(t, db, aliasQ)
	if len(rs.Rows) != 3 || asI64(t, cell(t, rs, 0, 1)) != 2 || asI64(t, cell(t, rs, 1, 1)) != 3 || asI64(t, cell(t, rs, 2, 1)) != 4 {
		t.Fatalf("alias ranked rows=%v", rs.Rows)
	}

	// LAG over a joined/duplicated CTE input.
	lagQ := `WITH lines AS (
		SELECT oi.order_id, oi.id, oi.line_total_cents
		FROM cte_items oi JOIN cte_orders o ON o.id = oi.order_id
		WHERE o.status = 'paid'
	)
	SELECT order_id, id, line_total_cents,
	       LAG(line_total_cents) OVER (PARTITION BY order_id ORDER BY id) AS prev_total
	FROM lines ORDER BY order_id, id LIMIT 10`
	rs = testQuery(t, db, lagQ)
	if len(rs.Rows) != 6 {
		t.Fatalf("lag rows=%v", rs.Rows)
	}
	if cell(t, rs, 0, 3) != nil || asI64(t, cell(t, rs, 1, 3)) != 100 || asI64(t, cell(t, rs, 2, 3)) != 100 {
		t.Fatalf("order1 lag rows=%v %v %v", rs.Rows[0], rs.Rows[1], rs.Rows[2])
	}
}
