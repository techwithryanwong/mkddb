package mkddb

import (
	"testing"
)

func TestStreamGroupedAggregatesGeneralJoins(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE sg_products (id BIGINT PRIMARY KEY, category_id INT NOT NULL)`)
	testExec(t, db, `CREATE TABLE sg_reviews (id BIGINT PRIMARY KEY, product_id BIGINT NOT NULL, rating INT NOT NULL, status VARCHAR(12) NOT NULL)`)
	testExec(t, db, `CREATE TABLE sg_order_items (id BIGINT PRIMARY KEY, product_id BIGINT NOT NULL, line_total_cents INT NOT NULL)`)
	testExec(t, db, `INSERT INTO sg_products VALUES (1,1),(2,1),(3,2)`)
	testExec(t, db, `INSERT INTO sg_reviews VALUES (1,1,5,'approved'),(2,1,3,'approved'),(3,2,4,'rejected'),(4,3,2,'approved')`)
	testExec(t, db, `INSERT INTO sg_order_items VALUES (1,1,100),(2,1,50),(3,3,200)`)

	before := db.ExecutionCounters()
	rs := testQuery(t, db, `SELECT p.category_id, AVG(r.rating) AS avg_rating, COUNT(DISTINCT r.id) AS reviews, COALESCE(SUM(oi.line_total_cents), 0) AS revenue
FROM sg_reviews r JOIN sg_products p ON p.id = r.product_id LEFT JOIN sg_order_items oi ON oi.product_id = p.id
WHERE r.status = 'approved'
GROUP BY p.category_id ORDER BY revenue DESC, p.category_id LIMIT 20`)
	after := db.ExecutionCounters()
	if after.StreamGroupsBuilt <= before.StreamGroupsBuilt {
		t.Fatalf("expected streaming grouped aggregate path; before=%+v after=%+v", before, after)
	}
	if len(rs.Rows) != 2 {
		t.Fatalf("group rows=%v", rs.Rows)
	}
	// category 2 has one approved review (id4), no order items -> avg 2, revenue 0.
	// category 1 has reviews 1,2 and items 100+50=150 (join to 2 products means
	// 150 per review row matched via product map: product1 only).
	var cat1, cat2 []any
	for _, r := range rs.Rows {
		if asI64(t, r[0]) == 1 {
			cat1 = r
		} else if asI64(t, r[0]) == 2 {
			cat2 = r
		}
	}
	if cat1 == nil || asI64(t, cat1[2]) != 2 || asI64(t, cat1[3]) != 300 {
		t.Fatalf("category1 row=%v", cat1)
	}
	if cat2 == nil || asI64(t, cat2[2]) != 1 || asI64(t, cat2[3]) != 200 {
		t.Fatalf("category2 row=%v", cat2)
	}

	// Q0957 shape: expression residual in LEFT JOIN ON, HAVING, multi-column
	// group key with DATE column.
	testExec(t, db, `CREATE TABLE sg_daily (sales_date DATE NOT NULL, product_id BIGINT NOT NULL, gross_revenue_cents INT NOT NULL, PRIMARY KEY (sales_date, product_id))`)
	testExec(t, db, `CREATE TABLE sg_oi2 (id BIGINT PRIMARY KEY, product_id BIGINT NOT NULL, line_total_cents INT NOT NULL, created_at DATETIME NOT NULL)`)
	testExec(t, db, `INSERT INTO sg_daily VALUES ('2026-12-18',1,100),('2026-12-18',2,500),('2026-12-19',1,200)`)
	testExec(t, db, `INSERT INTO sg_oi2 VALUES (1,1,60,'2026-12-18 10:00:00'),(2,1,120,'2026-12-19 10:00:00'),(3,2,30,'2026-12-18 10:00:00')`)
	before = db.ExecutionCounters()
	rs = testQuery(t, db, `SELECT ds.sales_date, ds.product_id, ds.gross_revenue_cents, COALESCE(SUM(oi.line_total_cents), 0) AS computed_revenue
FROM sg_daily ds LEFT JOIN sg_oi2 oi ON oi.product_id = ds.product_id AND DATE(oi.created_at) = ds.sales_date
WHERE ds.sales_date BETWEEN '2026-12-01' AND '2026-12-19'
GROUP BY ds.sales_date, ds.product_id, ds.gross_revenue_cents
HAVING ABS(ds.gross_revenue_cents - COALESCE(SUM(oi.line_total_cents), 0)) > 100
ORDER BY ds.sales_date, ds.product_id LIMIT 50`)
	after = db.ExecutionCounters()
	if after.StreamGroupsBuilt <= before.StreamGroupsBuilt {
		t.Fatalf("expected streaming grouped path for Q0957 shape")
	}
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][1]) != 2 || asI64(t, rs.Rows[0][3]) != 30 {
		t.Fatalf("having rows=%v", rs.Rows)
	}
}

func TestStreamGroupedAggregateHavingAndEmptyGlobal(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE sg_h (id BIGINT PRIMARY KEY, grp INT NOT NULL, v INT)`)
	testExec(t, db, `INSERT INTO sg_h VALUES (1,1,10),(2,1,20),(3,2,5),(4,2,NULL)`)
	rs := testQuery(t, db, `SELECT grp, COUNT(*), COUNT(v), SUM(v), COALESCE(MAX(v), -1) FROM sg_h GROUP BY grp HAVING SUM(v) >= 15 ORDER BY grp`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[0][1]) != 2 || asI64(t, rs.Rows[0][2]) != 2 || asI64(t, rs.Rows[0][3]) != 30 {
		t.Fatalf("grouped having rows=%v", rs.Rows)
	}
	// Global aggregate over an empty filtered set still returns one row.
	rs = testQuery(t, db, `SELECT COUNT(*), COALESCE(SUM(v), 0), MAX(v) FROM sg_h WHERE id > 999`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 0 || asI64(t, rs.Rows[0][1]) != 0 || rs.Rows[0][2] != nil {
		t.Fatalf("empty global aggregate rows=%v", rs.Rows)
	}
}
