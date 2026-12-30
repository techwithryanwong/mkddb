package mysqlwire

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"
)

func TestWireSnapshotReadsDuringExplicitTransaction(t *testing.T) {
	addr, _, _ := startConfiguredWireServer(t, nil)
	dsn := fmt.Sprintf("root@tcp(%s)/mkddb?timeout=5s&readTimeout=5s&writeTimeout=5s", addr)
	admin, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := admin.Exec(`CREATE TABLE iso (id BIGINT PRIMARY KEY, v INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(`INSERT INTO iso VALUES (1, 10)`); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	writer, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	reader, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	writer.SetMaxOpenConns(1)
	reader.SetMaxOpenConns(1)
	tx, err := writer.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE iso SET v = 20 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO iso VALUES (2, 30)`); err != nil {
		t.Fatal(err)
	}
	var ownCount, ownV int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM iso`).Scan(&ownCount); err != nil {
		t.Fatalf("own count: %v", err)
	}
	if ownCount != 2 {
		t.Fatalf("transaction owner should see own writes, count=%d", ownCount)
	}
	if err := tx.QueryRowContext(ctx, `SELECT v FROM iso WHERE id = 1`).Scan(&ownV); err != nil || ownV != 20 {
		t.Fatalf("own val=%d err=%v", ownV, err)
	}
	var count int64
	readCtx, readCancel := context.WithTimeout(ctx, 2*time.Second)
	defer readCancel()
	if err := reader.QueryRowContext(readCtx, `SELECT COUNT(*) FROM iso`).Scan(&count); err != nil {
		t.Fatalf("reader count during tx: %v", err)
	}
	if count != 1 {
		t.Fatalf("reader saw uncommitted rows: count=%d", count)
	}
	var v int64
	if err := reader.QueryRowContext(readCtx, `SELECT v FROM iso WHERE id = 1`).Scan(&v); err != nil {
		t.Fatalf("reader value during tx: %v", err)
	}
	if v != 10 {
		t.Fatalf("reader saw uncommitted update: v=%d", v)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if err := reader.QueryRowContext(ctx, `SELECT COUNT(*) FROM iso`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("after commit count=%d err=%v", count, err)
	}
	if err := reader.QueryRowContext(ctx, `SELECT v FROM iso WHERE id = 1`).Scan(&v); err != nil || v != 20 {
		t.Fatalf("after commit val=%d err=%v", v, err)
	}
	// Rollback must keep earlier committed state visible.
	tx2, err := writer.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.ExecContext(ctx, `UPDATE iso SET v = 99 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if err := reader.QueryRowContext(ctx, `SELECT v FROM iso WHERE id = 1`).Scan(&v); err != nil || v != 20 {
		t.Fatalf("reader during second tx val=%d err=%v", v, err)
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := reader.QueryRowContext(ctx, `SELECT v FROM iso WHERE id = 1`).Scan(&v); err != nil || v != 20 {
		t.Fatalf("after rollback val=%d err=%v", v, err)
	}
}
