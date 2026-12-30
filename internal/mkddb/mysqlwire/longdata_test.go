package mysqlwire

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

func TestWireStmtSendLongData(t *testing.T) {
	addr, _, _ := startConfiguredWireServer(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Small maxAllowedPacket makes go-sql-driver use COM_STMT_SEND_LONG_DATA for
	// parameters larger than its dynamic threshold.
	db, err := sql.Open("mysql", fmt.Sprintf("root@tcp(%s)/mkddb?maxAllowedPacket=512&timeout=5s", addr))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `CREATE TABLE longdata (id BIGINT PRIMARY KEY, v CHAR(1600))`); err != nil {
		t.Fatalf("create: %v", err)
	}
	stmt, err := db.PrepareContext(ctx, `INSERT INTO longdata (id, v) VALUES (?, ?)`)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer stmt.Close()
	big := strings.Repeat("x", 1500)
	if _, err := stmt.ExecContext(ctx, 1, big); err != nil {
		t.Fatalf("long-data insert: %v", err)
	}
	var got string
	if err := db.QueryRowContext(ctx, `SELECT v FROM longdata WHERE id = 1`).Scan(&got); err != nil {
		t.Fatalf("select: %v", err)
	}
	if got != big {
		t.Fatalf("long-data value length=%d, want %d", len(got), len(big))
	}
}

func TestCOMChangeUserResetsSession(t *testing.T) {
	addr, _, _ := startConfiguredWireServer(t, nil)
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pc := rawHandshake(t, conn)
	// Issue a query first.
	if err := pc.writePacket(0, append([]byte{comQuery}, []byte("SELECT 1")...)); err != nil {
		t.Fatal(err)
	}
	// Read result set: column count, column def, EOF, row, EOF.
	for i := 0; i < 5; i++ {
		if _, _, err := pc.readPacket(); err != nil {
			t.Fatalf("read query response %d: %v", i, err)
		}
	}
	payload := append([]byte{comChangeUser}, []byte("newuser")...)
	payload = append(payload, 0) // username terminator
	payload = append(payload, 0) // auth response length
	payload = append(payload, []byte("mkddb")...)
	payload = append(payload, 0)                     // database terminator
	payload = append(payload, []byte{0x21, 0x00}...) // utf8mb4 charset
	payload = append(payload, []byte("mysql_native_password")...)
	payload = append(payload, 0)
	if err := pc.writePacket(0, payload); err != nil {
		t.Fatal(err)
	}
	_, resp, err := pc.readPacket()
	if err != nil || len(resp) == 0 || resp[0] != 0x00 {
		t.Fatalf("COM_CHANGE_USER response seq=%v payload=%v err=%v", resp, resp, err)
	}
	// PING after change user works and session is usable.
	if err := pc.writePacket(0, []byte{comPing}); err != nil {
		t.Fatal(err)
	}
	_, resp, err = pc.readPacket()
	if err != nil || len(resp) == 0 || resp[0] != 0x00 {
		t.Fatalf("ping after change user: %v %v", resp, err)
	}
}

func TestWireMultiStatements(t *testing.T) {
	addr, _, _ := startConfiguredWireServer(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := sql.Open("mysql", fmt.Sprintf("root@tcp(%s)/mkddb?multiStatements=true&timeout=5s", addr))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `CREATE TABLE multi_t (id BIGINT PRIMARY KEY, v INT); INSERT INTO multi_t VALUES (1, 10), (2, 20); SELECT COUNT(*) FROM multi_t; SELECT SUM(v) FROM multi_t`); err != nil {
		// Exec runs all statements; go-sql-driver returns first result for Exec.
		t.Fatalf("multi statement exec: %v", err)
	}
	rows, err := db.QueryContext(ctx, `SELECT id FROM multi_t ORDER BY id; SELECT v FROM multi_t ORDER BY id`)
	if err != nil {
		t.Fatalf("multi query: %v", err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan ids: %v", err)
		}
		ids = append(ids, id)
	}
	if len(ids) != 2 || ids[0] != 1 || ids[1] != 2 {
		t.Fatalf("ids=%v", ids)
	}
	if !rows.NextResultSet() {
		t.Fatalf("expected second result set: err=%v", rows.Err())
	}
	var vs []int64
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			t.Fatalf("scan values: %v", err)
		}
		vs = append(vs, v)
	}
	if len(vs) != 2 || vs[0] != 10 || vs[1] != 20 || rows.Err() != nil {
		t.Fatalf("values=%v err=%v", vs, rows.Err())
	}
}
