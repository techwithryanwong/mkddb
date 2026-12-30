package mkddb

import (
	"testing"

	"world.local/playground/internal/mkddb/query"
)

func TestFindColumnInRelCaseInsensitive(t *testing.T) {
	rel := &relation{cols: []relColumn{
		{Name: "id", Table: "orders", OrgTable: "orders"},
		{Name: "country", Table: "customers", OrgTable: "customers"},
	}}
	idx, amb, found := findColumnInRel(rel, &query.ColumnRef{Name: "ID", Qualifiers: []string{"ORDERS"}})
	if amb || !found || idx != 0 {
		t.Fatalf("qualified lookup idx=%d amb=%v found=%v", idx, amb, found)
	}
	idx, amb, found = findColumnInRel(rel, &query.ColumnRef{Name: "COUNTRY"})
	if amb || !found || idx != 1 {
		t.Fatalf("unqualified lookup idx=%d amb=%v found=%v", idx, amb, found)
	}
}

func TestActiveTxMultiTableRowidDML(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE tx_orders (
		id BIGINT PRIMARY KEY AUTO_INCREMENT,
		customer_id BIGINT NOT NULL,
		currency CHAR(3) NOT NULL DEFAULT 'USD',
		updated_at DATETIME NOT NULL,
		KEY idx_tx_orders_customer (customer_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	testExec(t, db, `CREATE TABLE tx_customers (
		id BIGINT PRIMARY KEY AUTO_INCREMENT,
		country CHAR(2) NOT NULL DEFAULT 'US'
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	testExec(t, db, `CREATE TABLE tx_order_items (
		id BIGINT PRIMARY KEY AUTO_INCREMENT,
		order_id BIGINT NOT NULL,
		KEY idx_tx_items_order (order_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	testExec(t, db, `INSERT INTO tx_customers (country) VALUES ('US'), ('GB'), ('US')`)
	testExec(t, db, `INSERT INTO tx_orders (customer_id, updated_at) VALUES
		(1, '2026-12-20 00:00:00'), (2, '2026-12-20 00:00:00'), (3, '2026-12-20 00:00:00')`)
	testExec(t, db, `INSERT INTO tx_order_items (order_id) VALUES (1), (2), (3)`)

	if err := db.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	res := mustExec(t, db, `UPDATE tx_orders o JOIN tx_customers c ON c.id = o.customer_id
		SET o.currency = 'EUR', o.updated_at = '2026-12-20 01:00:00'
		WHERE o.id IN (1, 2) AND c.country = 'US'`)
	if res.RowsAffected != 1 {
		t.Fatalf("joined rowid-list update affected=%d want 1", res.RowsAffected)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM tx_orders WHERE currency = 'EUR'`); asI64(t, got) != 1 {
		t.Fatalf("updated currency rows=%v want 1", got)
	}
	if got := mustQueryOne(t, db, `SELECT currency FROM tx_orders WHERE id = 2`); asStr(got) != "USD" {
		t.Fatalf("id=2 currency=%v want USD (customer not US)", got)
	}
	if err := db.CommitTransaction(); err != nil {
		t.Fatal(err)
	}

	if err := db.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	dres := mustExec(t, db, `DELETE i FROM tx_order_items i JOIN tx_orders o ON o.id = i.order_id
		WHERE o.id IN (1, 3)`)
	if dres.RowsAffected != 2 {
		t.Fatalf("joined rowid-list delete affected=%d want 2", dres.RowsAffected)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM tx_order_items`); asI64(t, got) != 1 {
		t.Fatalf("remaining order items=%v want 1", got)
	}
	if err := db.CommitTransaction(); err != nil {
		t.Fatal(err)
	}
}
