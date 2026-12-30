package mysqlwire

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func rawMySQLConnect(t *testing.T, addr string) *packetConn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial wire: %v", err)
	}
	pc := newPacketConn(conn)
	seq, _, err := pc.readPacket()
	if err != nil {
		conn.Close()
		t.Fatalf("read handshake: %v", err)
	}
	caps := uint32(capLongPassword | capProtocol41 | capSecureConnection)
	resp := make([]byte, 0, 64)
	var b4 [4]byte
	binary.LittleEndian.PutUint32(b4[:], caps)
	resp = append(resp, b4[:]...)
	binary.LittleEndian.PutUint32(b4[:], 16777216)
	resp = append(resp, b4[:]...)
	resp = append(resp, charsetUtf8mb4General)
	resp = append(resp, make([]byte, 23)...)
	resp = append(resp, []byte("root")...)
	resp = append(resp, 0) // username terminator
	resp = append(resp, 0) // empty auth response length
	if err := pc.writePacket(seq+1, resp); err != nil {
		conn.Close()
		t.Fatal(err)
	}
	if err := pc.flush(); err != nil {
		conn.Close()
		t.Fatal(err)
	}
	_, authResp, err := pc.readPacket()
	if err != nil || len(authResp) == 0 || authResp[0] != 0x00 {
		conn.Close()
		t.Fatalf("raw auth failed: %v resp=%v", err, authResp)
	}
	return pc
}

func TestWireSQLModeCollationAndFilteredStreaming(t *testing.T) {
	addr, _, _ := startConfiguredWireServer(t, func(s *Server) {
		s.ConfigurePool(4, 16, 2*time.Second)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	rawDSN := fmt.Sprintf("root@tcp(%s)/mkddb?timeout=5s", addr)
	db, err := sql.Open("mysql", rawDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `CREATE TABLE sw (id BIGINT PRIMARY KEY, v INT, name CHAR(16))`); err != nil {
		t.Fatal(err)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	const batchRows = 50
	insertSQL := `INSERT INTO sw VALUES ` + strings.TrimSuffix(strings.Repeat("(?, ?, ?),", batchRows), ",")
	insStmt, err := tx.PrepareContext(ctx, insertSQL)
	if err != nil {
		t.Fatal(err)
	}
	for start := 1; start <= 1200; start += batchRows {
		args := make([]any, 0, batchRows*3)
		for i := start; i < start+batchRows; i++ {
			name := "Alice"
			if i%2 == 0 {
				name = "alice"
			}
			args = append(args, i, (i*37)%101, name)
		}
		if _, err := insStmt.ExecContext(ctx, args...); err != nil {
			t.Fatal(err)
		}
	}
	if err := insStmt.Close(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	// Filtered + ordered streaming query.
	rows, err := conn.QueryContext(ctx, `SELECT id, v FROM sw WHERE v >= 80 ORDER BY id LIMIT 7`)
	if err != nil {
		t.Fatalf("filtered ordered query: %v", err)
	}
	var gotIDs []int64
	for rows.Next() {
		var id, v int64
		if err := rows.Scan(&id, &v); err != nil {
			t.Fatal(err)
		}
		if v < 80 {
			t.Fatalf("filtered row had v=%d", v)
		}
		gotIDs = append(gotIDs, id)
	}
	rows.Close()
	if len(gotIDs) != 7 {
		t.Fatalf("filtered ordered rows=%v", gotIDs)
	}
	for i := 1; i < len(gotIDs); i++ {
		if gotIDs[i] <= gotIDs[i-1] {
			t.Fatalf("not ordered by id: %v", gotIDs)
		}
	}
	// Ordered non-index streaming (bounded top-K).
	rows, err = conn.QueryContext(ctx, `SELECT id, v FROM sw ORDER BY v DESC LIMIT 5`)
	if err != nil {
		t.Fatalf("topk stream: %v", err)
	}
	var lastV int64 = 1 << 30
	nrows := 0
	for rows.Next() {
		var id, v int64
		if err := rows.Scan(&id, &v); err != nil {
			t.Fatal(err)
		}
		if v > lastV {
			t.Fatalf("topk not descending: %d after %d", v, lastV)
		}
		lastV = v
		nrows++
	}
	rows.Close()
	if nrows != 5 {
		t.Fatalf("topk rows=%d", nrows)
	}
	// Case-insensitive collation over wire.
	var cnt int64
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM sw WHERE name = 'ALICE'`).Scan(&cnt); err != nil || cnt != 1200 {
		t.Fatalf("CI count=%d err=%v", cnt, err)
	}
	// SQL mode session variable + ONLY_FULL_GROUP_BY enforcement.
	if _, err := conn.ExecContext(ctx, `SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'`); err != nil {
		t.Fatalf("set sql_mode: %v", err)
	}
	var mode string
	if err := conn.QueryRowContext(ctx, `SHOW VARIABLES LIKE 'sql_mode'`).Scan(new(string), &mode); err != nil || mode != "ONLY_FULL_GROUP_BY" {
		// QueryRow with two columns: scan into two variables
		var name, val string
		_ = conn.QueryRowContext(ctx, `SHOW VARIABLES LIKE 'sql_mode'`).Scan(&name, &val)
		mode = val
	}
	if mode != "ONLY_FULL_GROUP_BY" {
		t.Fatalf("sql_mode=%q want ONLY_FULL_GROUP_BY", mode)
	}
	_, err = conn.QueryContext(ctx, `SELECT id, COUNT(*) FROM sw GROUP BY name`)
	var me *mysql.MySQLError
	if !errors.As(err, &me) || me.Number != 1055 {
		t.Fatalf("expected 1055 ONLY_FULL_GROUP_BY error, got %v", err)
	}
	var c2 int64
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM sw GROUP BY name ORDER BY COUNT(*) DESC LIMIT 1`).Scan(&c2); err != nil || c2 != 1200 {
		t.Fatalf("valid full-group count=%d err=%v", c2, err)
	}
	// Collation variable tracking.
	if _, err := conn.ExecContext(ctx, `SET collation_connection = 'utf8mb4_bin'`); err != nil {
		t.Fatal(err)
	}
	var varName, coll string
	if err := conn.QueryRowContext(ctx, `SHOW VARIABLES LIKE 'collation_connection'`).Scan(&varName, &coll); err != nil || coll != "utf8mb4_bin" {
		t.Fatalf("collation_connection=%q err=%v", coll, err)
	}
}

func TestWireDisconnectCancelsRunningQuery(t *testing.T) {
	addr, srv, _ := startConfiguredWireServer(t, func(s *Server) {
		s.ConfigurePool(1, 16, 2*time.Second)
	})
	_ = srv
	pc := rawMySQLConnect(t, addr)
	// Send SELECT SLEEP(5); once running it holds the only pool slot.
	q := append([]byte{0x03}, []byte("SELECT SLEEP(5)")...)
	if err := pc.writePacket(0, q); err != nil {
		t.Fatal(err)
	}
	if err := pc.flush(); err != nil {
		t.Fatal(err)
	}
	// Wait until the query owns the pool slot.
	deadline := time.Now().Add(time.Second)
	for srv.poolActive.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if srv.poolActive.Load() == 0 {
		t.Fatal("query did not start")
	}
	// Abruptly disconnect the client while SLEEP is running.
	_ = pc.conn.Close()
	// With cancellation and pool release, a second client must be served well
	// before SLEEP(5) would naturally finish.
	start := time.Now()
	db, err := sql.Open("mysql", fmt.Sprintf("root@tcp(%s)/mkddb?timeout=2s&readTimeout=2s", addr))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	var one int64
	if err := db.QueryRowContext(ctx, `SELECT 1`).Scan(&one); err != nil || one != 1 {
		t.Fatalf("query after disconnect failed (elapsed %s): %v", time.Since(start), err)
	}
	if time.Since(start) > 1500*time.Millisecond {
		t.Fatalf("second query waited too long after disconnect: %s", time.Since(start))
	}
}
