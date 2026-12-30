package mkddb

import (
	"crypto/sha256"
	"fmt"
	"math"
	"testing"
)

func TestDMLPointAndInListPushdown(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE parent (id BIGINT PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE child (
		id BIGINT PRIMARY KEY,
		parent_id BIGINT NOT NULL,
		val INT NOT NULL,
		status VARCHAR(16) NOT NULL,
		KEY idx_child_parent (parent_id, status),
		CONSTRAINT fk_child_parent FOREIGN KEY (parent_id) REFERENCES parent(id)
	)`)
	testExec(t, db, `CREATE TABLE grandchild (
		id BIGINT PRIMARY KEY,
		child_id BIGINT NOT NULL,
		CONSTRAINT fk_gc_child FOREIGN KEY (child_id) REFERENCES child(id)
	)`)
	testExec(t, db, `INSERT INTO parent VALUES (1),(2)`)
	var vals []string
	for i := 1; i <= 200; i++ {
		vals = append(vals, fmt.Sprintf("(%d, %d, %d, '%s')", i, (i%2)+1, i, "active"))
	}
	testExec(t, db, "INSERT INTO child VALUES "+joinComma(vals))
	testExec(t, db, `INSERT INTO grandchild VALUES (1, 1)`)

	res := testExec(t, db, `UPDATE child SET val = val + 1 WHERE id = 42`)
	if res.RowsAffected != 1 {
		t.Fatalf("point update affected=%d want 1", res.RowsAffected)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT val FROM child WHERE id = 42`)); got != 43 {
		t.Fatalf("point update val=%d want 43", got)
	}
	// Delta after the point update must not include a table scan.
	before := db.perfSnapshotTableIO()["child"].RowsRead
	res = testExec(t, db, `UPDATE child SET val = val + 1 WHERE id IN (1, 2, 3)`)
	if res.RowsAffected != 3 {
		t.Fatalf("IN update affected=%d want 3", res.RowsAffected)
	}
	after := db.perfSnapshotTableIO()["child"].RowsRead
	if after-before > int64(len(vals)) {
		t.Fatalf("IN update scanned %d rows unexpectedly", after-before)
	}
	if after-before > 3*3 {
		t.Fatalf("IN update read %d child rows; expected only direct row reads", after-before)
	}

	before = db.perfSnapshotTableIO()["child"].RowsRead
	res = testExec(t, db, `DELETE FROM child WHERE id = 150`)
	if res.RowsAffected != 1 {
		t.Fatalf("point delete affected=%d want 1", res.RowsAffected)
	}
	after = db.perfSnapshotTableIO()["child"].RowsRead
	if after-before > 4 {
		t.Fatalf("point delete read %d child rows; expected direct row reads only", after-before)
	}

	before = db.perfSnapshotTableIO()["child"].RowsRead
	res = testExec(t, db, `DELETE FROM child WHERE id IN (SELECT p.id FROM parent p WHERE p.id = 2)`)
	if res.RowsAffected != 1 {
		t.Fatalf("subquery delete affected=%d want 1", res.RowsAffected)
	}
	after = db.perfSnapshotTableIO()["child"].RowsRead
	if after-before > 4 {
		t.Fatalf("IN-subquery delete read %d child rows; expected direct slots", after-before)
	}
}

func TestDMLRowidInSubqueryInsideTransaction(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE txn_parent (id BIGINT PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE txn_child (id BIGINT PRIMARY KEY, parent_id BIGINT NOT NULL, val INT NOT NULL, KEY idx_txn_child_parent (parent_id))`)
	testExec(t, db, `INSERT INTO txn_parent VALUES (1),(2)`)
	var vals []string
	for i := 1; i <= 120; i++ {
		vals = append(vals, fmt.Sprintf("(%d, %d, %d)", i, (i%2)+1, i))
	}
	testExec(t, db, "INSERT INTO txn_child VALUES "+joinComma(vals))
	s := db.NewSession()
	if _, err := s.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	res, err := s.Exec(`UPDATE txn_child SET val = val + 10 WHERE id IN (
		SELECT id FROM (
			SELECT c.id FROM txn_child c JOIN txn_parent p ON p.id = c.parent_id
			WHERE p.id = 1 ORDER BY c.id LIMIT 5
		) x)`)
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsAffected != 5 {
		t.Fatalf("tx in-subquery update affected=%d want 5", res.RowsAffected)
	}
	if _, err := s.Exec(`COMMIT`); err != nil {
		t.Fatal(err)
	}
	rs := testQuery(t, db, `SELECT COUNT(*) FROM txn_child WHERE val >= 11 AND id <= 10`)
	if got := asI64(t, cell(t, rs, 0, 0)); got != 5 {
		t.Fatalf("updated rows=%d want 5", got)
	}
}

func dmlStateDigest(t *testing.T, db *DB, queries ...string) string {
	t.Helper()
	db.ClearQueryCache()
	h := sha256.New()
	for _, q := range queries {
		rs := testQuery(t, db, q)
		fmt.Fprintf(h, "%s\n", q)
		for _, row := range rs.Rows {
			for _, v := range row {
				fmt.Fprintf(h, "%T:%v|", v, v)
			}
			h.Write([]byte("\n"))
		}
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func TestDMLMultiTableJoinPushdownAndStateParity(t *testing.T) {
	db1 := testDB(t)
	db2 := testDB(t)
	setup := []string{
		`CREATE TABLE jm_customers (id BIGINT PRIMARY KEY, tier VARCHAR(8) NOT NULL)`,
		`CREATE TABLE jm_orders (id BIGINT PRIMARY KEY, customer_id BIGINT NOT NULL, order_number VARCHAR(32) NOT NULL,
			status VARCHAR(12) NOT NULL, touch_count INT NOT NULL DEFAULT 0, updated_at DATETIME NOT NULL,
			UNIQUE KEY uq_jm_order_number (order_number), KEY idx_jm_orders_status (status),
			CONSTRAINT fk_jm_orders_customer FOREIGN KEY (customer_id) REFERENCES jm_customers(id))`,
		`CREATE TABLE jm_items (id BIGINT PRIMARY KEY, order_id BIGINT NOT NULL, product_id BIGINT NOT NULL,
			line_total BIGINT NOT NULL, created_at DATETIME NOT NULL,
			KEY idx_jm_items_order (order_id), KEY idx_jm_items_product (product_id),
			CONSTRAINT fk_jm_items_order FOREIGN KEY (order_id) REFERENCES jm_orders(id) ON DELETE CASCADE)`,
	}
	for _, d := range []*DB{db1, db2} {
		for _, s := range setup {
			testExec(t, d, s)
		}
	}
	var custVals, ordVals, itemVals []string
	for i := 1; i <= 20; i++ {
		tier := "silver"
		if i%4 == 0 {
			tier = "gold"
		}
		custVals = append(custVals, fmt.Sprintf("(%d,'%s')", i, tier))
	}
	for i := 1; i <= 300; i++ {
		status := "pending"
		if i%3 == 0 {
			status = "shipped"
		}
		ordVals = append(ordVals, fmt.Sprintf("(%d,%d,'ORD-%06d','%s',0,'2026-12-01 00:00:00')", i, (i%20)+1, i, status))
	}
	for i := 1; i <= 900; i++ {
		itemVals = append(itemVals, fmt.Sprintf("(%d,%d,%d,%d,'2026-12-01 10:00:00')", i, (i-1)/3+1, (i%15)+1, i*10))
	}
	for _, d := range []*DB{db1, db2} {
		testExec(t, d, "INSERT INTO jm_customers VALUES "+joinComma(custVals))
		testExec(t, d, "INSERT INTO jm_orders (id, customer_id, order_number, status, touch_count, updated_at) VALUES "+joinComma(ordVals))
		testExec(t, d, "INSERT INTO jm_items VALUES "+joinComma(itemVals))
	}

	// Multi-table DELETE with a selective unique predicate on the joined table.
	res := testExec(t, db1, `DELETE i FROM jm_items i JOIN jm_orders o ON o.id = i.order_id
		WHERE o.order_number = 'ORD-000150'`)
	if res.RowsAffected != 3 {
		t.Fatalf("join delete affected=%d want 3", res.RowsAffected)
	}
	testExec(t, db2, `DELETE FROM jm_items WHERE order_id = 150`)
	digestQ := []string{
		`SELECT * FROM jm_customers ORDER BY id`,
		`SELECT * FROM jm_orders ORDER BY id`,
		`SELECT * FROM jm_items ORDER BY id`,
	}
	if d1, d2 := dmlStateDigest(t, db1, digestQ...), dmlStateDigest(t, db2, digestQ...); d1 != d2 {
		t.Fatalf("join delete state digest mismatch")
	}

	// Duplicate target rows from a one-to-many join must still update the target
	// row exactly once (three items per order).
	res = testExec(t, db1, `UPDATE jm_orders o JOIN jm_items i ON i.order_id = o.id
		SET o.touch_count = o.touch_count + 1, o.updated_at = '2026-12-20 12:00:00'
		WHERE o.order_number = 'ORD-000042'`)
	if res.RowsAffected != 1 {
		t.Fatalf("duplicate-target update affected=%d want 1", res.RowsAffected)
	}
	testExec(t, db2, `UPDATE jm_orders SET touch_count = touch_count + 1, updated_at = '2026-12-20 12:00:00'
		WHERE order_number = 'ORD-000042'`)
	if d1, d2 := dmlStateDigest(t, db1, digestQ...), dmlStateDigest(t, db2, digestQ...); d1 != d2 {
		t.Fatalf("duplicate-target update state digest mismatch")
	}
	if got := asI64(t, mustQueryOne(t, db1, `SELECT touch_count FROM jm_orders WHERE id = 42`)); got != 1 {
		t.Fatalf("touch_count=%d want 1", got)
	}

	// Multi-table UPDATE joining a filter table with an IN-list on the parent PK.
	res = testExec(t, db1, `UPDATE jm_orders o JOIN jm_customers c ON c.id = o.customer_id
		SET o.status = 'vip', o.updated_at = '2026-12-20 13:00:00'
		WHERE c.id IN (4, 8) AND o.status = 'pending'`)
	testExec(t, db2, `UPDATE jm_orders SET status = 'vip', updated_at = '2026-12-20 13:00:00'
		WHERE customer_id IN (4, 8) AND status = 'pending'`)
	if d1, d2 := dmlStateDigest(t, db1, digestQ...), dmlStateDigest(t, db2, digestQ...); d1 != d2 {
		t.Fatalf("join update state digest mismatch")
	}
	if res.RowsAffected == 0 {
		t.Fatalf("expected joined update to affect pending orders")
	}

	// PK IN-list pushed into the join removes only the selected orders' items.
	res = testExec(t, db1, `DELETE i FROM jm_items i JOIN jm_orders o ON o.id = i.order_id
		WHERE o.id IN (10, 20)`)
	if res.RowsAffected != 6 {
		t.Fatalf("join PK-IN delete affected=%d want 6", res.RowsAffected)
	}
	testExec(t, db2, `DELETE FROM jm_items WHERE order_id IN (10, 20)`)
	if d1, d2 := dmlStateDigest(t, db1, digestQ...), dmlStateDigest(t, db2, digestQ...); d1 != d2 {
		t.Fatalf("join PK-IN delete state digest mismatch")
	}

	// Multi-table DELETE whose target appears in multiple joined rows dedups to
	// one parent delete (cascading its items).
	res = testExec(t, db1, `DELETE o FROM jm_orders o JOIN jm_items i ON i.order_id = o.id
		WHERE o.order_number = 'ORD-000160'`)
	if res.RowsAffected != 1 {
		t.Fatalf("duplicate-target delete affected=%d want 1", res.RowsAffected)
	}
	testExec(t, db2, `DELETE FROM jm_orders WHERE order_number = 'ORD-000160'`)
	if d1, d2 := dmlStateDigest(t, db1, digestQ...), dmlStateDigest(t, db2, digestQ...); d1 != d2 {
		t.Fatalf("duplicate-target delete state digest mismatch")
	}
	if got := asI64(t, mustQueryOne(t, db1, `SELECT COUNT(*) FROM jm_items WHERE order_id = 160`)); got != 0 {
		t.Fatalf("cascaded items for deleted order=%d want 0", got)
	}
}

func TestDMLPredicateMultirowOrderLimitParity(t *testing.T) {
	db1 := testDB(t)
	db2 := testDB(t)
	ddl := `CREATE TABLE pm_rows (id BIGINT PRIMARY KEY, status VARCHAR(12) NOT NULL,
		created_at DATETIME NOT NULL, score INT NOT NULL,
		KEY idx_pm_status_created (status, created_at))`
	for _, d := range []*DB{db1, db2} {
		testExec(t, d, ddl)
	}
	var vals []string
	for i := 1; i <= 500; i++ {
		status := "pending"
		if i > 400 {
			status = "done"
		}
		vals = append(vals, fmt.Sprintf("(%d,'%s','2026-12-01 %02d:%02d:00',0)", i, status, (i/60)%24, i%60))
	}
	for _, d := range []*DB{db1, db2} {
		testExec(t, d, "INSERT INTO pm_rows VALUES "+joinComma(vals))
	}
	digestQ := `SELECT * FROM pm_rows ORDER BY id`

	res := testExec(t, db1, `UPDATE pm_rows SET status = 'done', score = score + 1
		WHERE status = 'pending' ORDER BY created_at, id LIMIT 100`)
	testExec(t, db2, `UPDATE pm_rows SET status = 'done', score = score + 1 WHERE id BETWEEN 1 AND 100`)
	if res.RowsAffected != 100 {
		t.Fatalf("ordered update affected=%d want 100", res.RowsAffected)
	}
	if d1, d2 := dmlStateDigest(t, db1, digestQ), dmlStateDigest(t, db2, digestQ); d1 != d2 {
		t.Fatalf("ordered update state digest mismatch")
	}
	if got := asI64(t, mustQueryOne(t, db1, `SELECT COUNT(*) FROM pm_rows WHERE id BETWEEN 1 AND 100 AND status='done' AND score=1`)); got != 100 {
		t.Fatalf("ordered update rows=%d want 100", got)
	}
	if got := fmt.Sprint(mustQueryOne(t, db1, `SELECT status FROM pm_rows WHERE id = 101`)); got != "pending" {
		t.Fatalf("row 101 status=%q want pending", got)
	}

	res = testExec(t, db1, `DELETE FROM pm_rows
		WHERE status = 'pending' AND created_at < '2026-12-01 23:00:00'
		ORDER BY created_at DESC, id LIMIT 50`)
	testExec(t, db2, `DELETE FROM pm_rows WHERE id BETWEEN 351 AND 400`)
	if res.RowsAffected != 50 {
		t.Fatalf("ordered delete affected=%d want 50", res.RowsAffected)
	}
	if d1, d2 := dmlStateDigest(t, db1, digestQ), dmlStateDigest(t, db2, digestQ); d1 != d2 {
		t.Fatalf("ordered delete state digest mismatch")
	}

	// ORDER BY + LIMIT edge cases: zero limit and no matching rows.
	before := dmlStateDigest(t, db1, digestQ)
	res = testExec(t, db1, `UPDATE pm_rows SET score = 99 WHERE status = 'pending' ORDER BY id LIMIT 0`)
	if res.RowsAffected != 0 || dmlStateDigest(t, db1, digestQ) != before {
		t.Fatalf("limit 0 update affected=%d", res.RowsAffected)
	}
	res = testExec(t, db1, `DELETE FROM pm_rows WHERE status = 'missing' ORDER BY id LIMIT 10`)
	if res.RowsAffected != 0 || dmlStateDigest(t, db1, digestQ) != before {
		t.Fatalf("empty delete affected=%d", res.RowsAffected)
	}
}

func TestDMLCorrelatedSubqueryHoistCSEAndEmptyResults(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE cq_carts (id BIGINT PRIMARY KEY, item_count BIGINT NOT NULL DEFAULT 0, subtotal_cents BIGINT NOT NULL DEFAULT 0, total_cents BIGINT NULL, updated_at DATETIME NULL)`)
	testExec(t, db, `CREATE TABLE cq_items (id BIGINT PRIMARY KEY, cart_id BIGINT NOT NULL, line_total_cents BIGINT NOT NULL)`)
	testExec(t, db, `INSERT INTO cq_carts VALUES (1,0,0,NULL,'2026-01-01 00:00:00'),(2,0,0,NULL,'2026-01-01 00:00:00'),(3,0,0,NULL,'2026-01-01 00:00:00')`)
	testExec(t, db, `INSERT INTO cq_items VALUES (1,1,100),(2,1,250),(3,3,40)`)

	before := db.ExecutionCounters()
	res := testExec(t, db, `UPDATE cq_carts
		SET item_count = (SELECT COUNT(*) FROM cq_items WHERE cart_id = 1),
		    subtotal_cents = (SELECT COALESCE(SUM(line_total_cents), 0) FROM cq_items WHERE cart_id = 1),
		    total_cents = (SELECT COALESCE(SUM(line_total_cents), 0) FROM cq_items WHERE cart_id = 1),
		    updated_at = '2026-12-20 12:13:00'
		WHERE id = 1`)
	after := db.ExecutionCounters()
	if res.RowsAffected != 1 {
		t.Fatalf("affected=%d want 1", res.RowsAffected)
	}
	if got := after.SubqueryCacheBuilds - before.SubqueryCacheBuilds; got != 2 {
		t.Fatalf("uncorrelated CSE builds=%d want 2 (COUNT + shared SUM)", got)
	}
	rs := testQuery(t, db, `SELECT id, item_count, subtotal_cents, total_cents, updated_at FROM cq_carts ORDER BY id`)
	wantUpdated, okUpdated := parseTimeSQL("2026-12-20 12:13:00")
	if asI64(t, cell(t, rs, 0, 1)) != 2 || asI64(t, cell(t, rs, 0, 2)) != 350 || asI64(t, cell(t, rs, 0, 3)) != 350 ||
		!okUpdated || asI64(t, cell(t, rs, 0, 4)) != wantUpdated.UTC().UnixMicro() {
		t.Fatalf("cart1 row=%v", rs.Rows[0])
	}
	if asI64(t, cell(t, rs, 1, 1)) != 0 || cell(t, rs, 1, 3) != nil {
		t.Fatalf("cart2 should remain unchanged: %v", rs.Rows[1])
	}

	// One evaluation of a constant subquery shared by multiple target rows.
	before = db.ExecutionCounters()
	res = testExec(t, db, `UPDATE cq_carts
		SET item_count = (SELECT COUNT(*) FROM cq_items WHERE cart_id = 1)
		WHERE id IN (1,2,3)`)
	after = db.ExecutionCounters()
	if res.RowsAffected != 2 {
		t.Fatalf("multi-row affected=%d want 2 (changed rows only)", res.RowsAffected)
	}
	if got := after.SubqueryCacheBuilds - before.SubqueryCacheBuilds; got != 1 {
		t.Fatalf("multi-row constant subquery builds=%d want 1", got)
	}
	rs = testQuery(t, db, `SELECT id, item_count FROM cq_carts ORDER BY id`)
	for i := 0; i < 3; i++ {
		if asI64(t, cell(t, rs, i, 1)) != 2 {
			t.Fatalf("row %d item_count=%v want 2", i, cell(t, rs, i, 1))
		}
	}

	// Empty aggregate subquery: SUM returns NULL, COALESCE returns zero.
	res = testExec(t, db, `UPDATE cq_carts
		SET item_count = (SELECT COUNT(*) FROM cq_items WHERE cart_id = 2),
		    subtotal_cents = (SELECT COALESCE(SUM(line_total_cents), 0) FROM cq_items WHERE cart_id = 2),
		    total_cents = (SELECT SUM(line_total_cents) FROM cq_items WHERE cart_id = 2)
		WHERE id = 2`)
	if res.RowsAffected != 1 {
		t.Fatalf("empty-group affected=%d want 1", res.RowsAffected)
	}
	rs = testQuery(t, db, `SELECT item_count, subtotal_cents, total_cents FROM cq_carts WHERE id = 2`)
	if asI64(t, cell(t, rs, 0, 0)) != 0 || asI64(t, cell(t, rs, 0, 1)) != 0 || cell(t, rs, 0, 2) != nil {
		t.Fatalf("empty-group values=%v", rs.Rows[0])
	}

	// A subquery that reads the mutating target stays per-row and observes the
	// pre-statement values (updates are collected then applied).
	testExec(t, db, `UPDATE cq_carts SET subtotal_cents = (SELECT SUM(item_count) FROM cq_carts) WHERE id IN (1,2,3)`)
	rs = testQuery(t, db, `SELECT DISTINCT subtotal_cents FROM cq_carts ORDER BY subtotal_cents`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 4 {
		t.Fatalf("self-referencing subquery rows=%v want [4]", rs.Rows)
	}
}

func TestDMLCorrelatedAggregateRoundAndJoinDate(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE cr_products (id BIGINT PRIMARY KEY, rating_avg DECIMAL(4,2) NOT NULL DEFAULT 0, review_count INT NOT NULL DEFAULT 0)`)
	testExec(t, db, `CREATE TABLE cr_reviews (id BIGINT PRIMARY KEY, product_id BIGINT NOT NULL, rating INT NOT NULL, status VARCHAR(12) NOT NULL, KEY idx_cr_reviews_product (product_id, status))`)
	testExec(t, db, `INSERT INTO cr_products VALUES (1,0,0),(2,0,0),(3,0,0),(4,0,0)`)
	testExec(t, db, `INSERT INTO cr_reviews VALUES (1,1,4,'approved'),(2,1,5,'approved'),(3,1,1,'rejected'),(4,2,3,'approved'),(5,3,2,'rejected')`)

	before := db.ExecutionCounters()
	res := testExec(t, db, `UPDATE cr_products
		SET rating_avg = COALESCE((
			SELECT ROUND(AVG(r.rating), 2) FROM cr_reviews r
			WHERE r.product_id = cr_products.id AND r.status = 'approved'
		), 0.00),
		review_count = (
			SELECT COUNT(*) FROM cr_reviews r
			WHERE r.product_id = cr_products.id AND r.status = 'approved'
		)
		WHERE id IN (1,2,3,4)`)
	after := db.ExecutionCounters()
	if res.RowsAffected != 2 {
		t.Fatalf("round update affected=%d want 2 (changed rows only)", res.RowsAffected)
	}
	if after.CorrelatedAggBuilds <= before.CorrelatedAggBuilds {
		t.Fatalf("expected ROUND(AVG(...)) dependent aggregate build; before=%+v after=%+v", before, after)
	}
	rs := testQuery(t, db, `SELECT id, rating_avg, review_count FROM cr_products ORDER BY id`)
	wantRating := []float64{4.5, 3.0, 0.0, 0.0}
	wantCount := []int64{2, 1, 0, 0}
	for i := range wantRating {
		if asI64(t, cell(t, rs, i, 0)) != int64(i+1) {
			t.Fatalf("row %d id=%v", i, cell(t, rs, i, 0))
		}
		got, ok := floatSQL(cell(t, rs, i, 1))
		if !ok || math.Abs(got-wantRating[i]) > 1e-9 {
			t.Fatalf("row %d rating_avg=%v want %v", i, cell(t, rs, i, 1), wantRating[i])
		}
		if asI64(t, cell(t, rs, i, 2)) != wantCount[i] {
			t.Fatalf("row %d review_count=%v want %d", i, cell(t, rs, i, 2), wantCount[i])
		}
	}

	// Multi-table inner join with DATE(datetime) correlation key and a pushed
	// single-table filter, matching the Q0969/Q0970 shape.
	testExec(t, db, `CREATE TABLE cr_orders (id BIGINT PRIMARY KEY, placed_at DATETIME NOT NULL, status VARCHAR(12) NOT NULL)`)
	testExec(t, db, `CREATE TABLE cr_order_items (id BIGINT PRIMARY KEY, order_id BIGINT NOT NULL, product_id BIGINT NOT NULL, line_total_cents BIGINT NOT NULL)`)
	testExec(t, db, `CREATE TABLE cr_daily (sales_date DATE NOT NULL, product_id BIGINT NOT NULL, gross BIGINT NOT NULL DEFAULT 0, PRIMARY KEY (sales_date, product_id))`)
	testExec(t, db, `INSERT INTO cr_orders VALUES (1,'2026-12-19 10:00:00','delivered'),(2,'2026-12-19 11:00:00','shipped'),(3,'2026-12-18 09:00:00','delivered')`)
	testExec(t, db, `INSERT INTO cr_order_items VALUES (1,1,1,100),(2,1,1,50),(3,1,2,70),(4,2,1,999),(5,3,1,300)`)
	testExec(t, db, `INSERT INTO cr_daily VALUES ('2026-12-19',1,0),('2026-12-19',2,0),('2026-12-19',3,0),('2026-12-18',1,0)`)

	before = db.ExecutionCounters()
	res = testExec(t, db, `UPDATE cr_daily d
		SET gross = COALESCE((
			SELECT SUM(oi.line_total_cents)
			FROM cr_order_items oi JOIN cr_orders o ON o.id = oi.order_id
			WHERE oi.product_id = d.product_id
			  AND DATE(o.placed_at) = d.sales_date
			  AND o.status = 'delivered'
		), 0)
		WHERE d.sales_date = '2026-12-19'`)
	after = db.ExecutionCounters()
	if res.RowsAffected != 2 {
		t.Fatalf("date join update affected=%d want 2 (changed rows only)", res.RowsAffected)
	}
	if after.CorrelatedAggBuilds <= before.CorrelatedAggBuilds {
		t.Fatalf("expected date join dependent aggregate build")
	}
	if got := after.CorrelatedAggInnerRows - before.CorrelatedAggInnerRows; got <= 0 || got > 10 {
		t.Fatalf("date join inner rows=%d, expected one linear scan", got)
	}
	rs = testQuery(t, db, `SELECT sales_date, product_id, gross FROM cr_daily ORDER BY sales_date, product_id`)
	type drow struct {
		date string
		pid  int64
		g    int64
	}
	want := []drow{{"2026-12-18", 1, 0}, {"2026-12-19", 1, 150}, {"2026-12-19", 2, 70}, {"2026-12-19", 3, 0}}
	for i, w := range want {
		tm, ok := parseTimeSQL(w.date)
		if !ok {
			t.Fatalf("bad want date %q", w.date)
		}
		wantDay := tm.UTC().Unix() / 86400
		if asI64(t, cell(t, rs, i, 0)) != wantDay || asI64(t, cell(t, rs, i, 1)) != w.pid || asI64(t, cell(t, rs, i, 2)) != w.g {
			t.Fatalf("daily row %d=%v want %+v", i, rs.Rows[i], w)
		}
	}
}
