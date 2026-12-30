package mysqlwire

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestServerPoolTimeoutAndClientLimit(t *testing.T) {
	srv, _ := startRawTestServer(t)
	srv.ConfigurePool(1, 1, 120*time.Millisecond)

	conn1, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial1: %v", err)
	}
	defer conn1.Close()
	_ = conn1.SetDeadline(time.Now().Add(3 * time.Second))
	pc1 := rawHandshake(t, conn1)

	// Second client is rejected because max_clients=1.
	conn2, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial2: %v", err)
	}
	_ = conn2.SetDeadline(time.Now().Add(3 * time.Second))
	pc2 := newPacketConn(conn2)
	_, payload, err := pc2.readPacket()
	_ = conn2.Close()
	if err != nil {
		t.Fatalf("read reject: %v", err)
	}
	if len(payload) < 3 || payload[0] != 0xff || binary.LittleEndian.Uint16(payload[1:3]) != 1040 {
		t.Fatalf("expected ERR 1040, got %v", payload)
	}

	// Occupy the only command slot; a ping must time out with ERR 1205.
	if !srv.acquireCommandSlot() {
		t.Fatalf("acquire slot failed")
	}
	if err := pc1.writePacket(0, []byte{comPing}); err != nil {
		srv.releaseCommandSlot()
		t.Fatalf("write ping: %v", err)
	}
	seq, resp, err := pc1.readPacket()
	if err != nil {
		srv.releaseCommandSlot()
		t.Fatalf("read timeout ping: %v", err)
	}
	if seq != 1 || len(resp) < 3 || resp[0] != 0xff || binary.LittleEndian.Uint16(resp[1:3]) != 1205 {
		srv.releaseCommandSlot()
		t.Fatalf("expected ERR 1205, got seq=%d %v", seq, resp)
	}
	srv.releaseCommandSlot()
	if err := pc1.writePacket(0, []byte{comPing}); err != nil {
		t.Fatalf("write ping2: %v", err)
	}
	_, resp, err = pc1.readPacket()
	if err != nil || len(resp) == 0 || resp[0] != 0x00 {
		t.Fatalf("expected OK after release, got %v err=%v", resp, err)
	}
	active, queued, acquired, timeouts := srv.PoolStats()
	if active != 0 || queued != 0 || acquired < 2 || timeouts != 1 {
		t.Fatalf("pool stats active=%d queued=%d acquired=%d timeouts=%d", active, queued, acquired, timeouts)
	}
	if srv.db.ShowStatusValue("mkddb_pool_wait_ns") == "0" {
		t.Fatal("pool timeout did not record queue wait time")
	}
}

func TestWireTransactionGateAndDisconnectCleanup(t *testing.T) {
	sqlDB, srv, _ := startWireTestServer(t)
	srv.ConfigurePool(4, 16, 2*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE txgate (id BIGINT PRIMARY KEY, name CHAR(8))`); err != nil {
		t.Fatalf("create: %v", err)
	}
	c1, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatalf("conn1: %v", err)
	}
	c2, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatalf("conn2: %v", err)
	}
	if _, err := c1.ExecContext(ctx, `BEGIN`); err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := c1.ExecContext(ctx, `INSERT INTO txgate VALUES (1, 'a')`); err != nil {
		t.Fatalf("insert1: %v", err)
	}
	// Concurrent multi-writer transactions: a second connection can run its
	// own transaction and write a different row while the first is open.
	done := make(chan error, 1)
	go func() {
		_, err := c2.ExecContext(ctx, `INSERT INTO txgate VALUES (2, 'b')`)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("second connection concurrent insert failed (err=%v)", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("second connection was unexpectedly serialized behind the first transaction")
	}
	if _, err := c1.ExecContext(ctx, `COMMIT`); err != nil {
		t.Fatalf("commit: %v", err)
	}
	var n int64
	if err := c2.QueryRowContext(ctx, `SELECT COUNT(*) FROM txgate`).Scan(&n); err != nil || n != 2 {
		t.Fatalf("count=%d err=%v", n, err)
	}
	// Uncommitted work on a connection that disconnects must be rolled back.
	rawConn, err := sql.Open("mysql", "root@tcp("+srv.Addr()+")/mkddb?timeout=5s")
	if err != nil {
		t.Fatalf("raw open: %v", err)
	}
	rc, err := rawConn.Conn(ctx)
	if err != nil {
		t.Fatalf("raw conn: %v", err)
	}
	if _, err := rc.ExecContext(ctx, `BEGIN`); err != nil {
		t.Fatalf("raw begin: %v", err)
	}
	if _, err := rc.ExecContext(ctx, `INSERT INTO txgate VALUES (99, 'z')`); err != nil {
		t.Fatalf("raw insert: %v", err)
	}
	// Force-close the underlying TCP connection while the transaction is open.
	_ = rc.Raw(func(dc any) error {
		if closer, ok := dc.(interface{ Close() error }); ok {
			_ = closer.Close()
		}
		return driver.ErrBadConn
	})
	_ = rc.Close()
	_ = rawConn.Close()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if err := c2.QueryRowContext(ctx, `SELECT COUNT(*) FROM txgate WHERE id = 99`).Scan(&n); err == nil && n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("disconnected transaction was not rolled back (count=%d)", n)
		}
		time.Sleep(20 * time.Millisecond)
	}
	_ = c1.Close()
	_ = c2.Close()
}

func TestConcurrentTransactionsThroughPoolDoNotStarve(t *testing.T) {
	sqlDB, srv, _ := startWireTestServer(t)
	sqlDB.SetMaxOpenConns(16)
	srv.ConfigurePool(2, 16, 2*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE txpool (id BIGINT PRIMARY KEY, name CHAR(8))`); err != nil {
		t.Fatalf("create: %v", err)
	}
	const workers = 6
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		go func(w int) {
			conn, err := sqlDB.Conn(ctx)
			if err != nil {
				errCh <- err
				return
			}
			defer conn.Close()
			id := w + 1
			if _, err := conn.ExecContext(ctx, `BEGIN`); err != nil {
				errCh <- err
				return
			}
			if _, err := conn.ExecContext(ctx, `INSERT INTO txpool VALUES (?, 'x')`, id); err != nil {
				_, _ = conn.ExecContext(ctx, `ROLLBACK`)
				errCh <- err
				return
			}
			if _, err := conn.ExecContext(ctx, `INSERT INTO txpool VALUES (?, 'y')`, id+100); err != nil {
				_, _ = conn.ExecContext(ctx, `ROLLBACK`)
				errCh <- err
				return
			}
			_, err = conn.ExecContext(ctx, `COMMIT`)
			errCh <- err
		}(w)
	}
	for i := 0; i < workers; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("worker %d: %v", i, err)
		}
	}
	var n int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM txpool`).Scan(&n); err != nil || n != workers*2 {
		t.Fatalf("count=%d err=%v (want %d)", n, err, workers*2)
	}
}

func TestWireQueryTimeoutReturns3024(t *testing.T) {
	sqlDB, srv, _ := startWireTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE timeout_t (id BIGINT PRIMARY KEY, v INT)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	var b strings.Builder
	b.WriteString("INSERT INTO timeout_t VALUES ")
	for i := 1; i <= 2000; i++ {
		if i > 1 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d,%d)", i, i)
	}
	if _, err := sqlDB.ExecContext(ctx, b.String()); err != nil {
		t.Fatalf("insert: %v", err)
	}
	srv.ConfigureQueryTimeout(1 * time.Nanosecond)
	rows0, err := sqlDB.QueryContext(ctx, `SELECT id, v FROM timeout_t`)
	if err == nil {
		for rows0.Next() {
		}
		err = rows0.Err()
		_ = rows0.Close()
	}
	if err == nil {
		t.Fatalf("expected query timeout error")
	}
	var me *mysql.MySQLError
	if !errors.As(err, &me) || me.Number != 3024 {
		t.Fatalf("expected MySQL error 3024, got %v", err)
	}
	srv.ConfigureQueryTimeout(0)
	rows, err := sqlDB.QueryContext(ctx, `SELECT id, v FROM timeout_t`)
	if err != nil {
		t.Fatalf("query after timeout disabled: %v", err)
	}
	_ = rows.Close()
}

func TestWireMaxResultRows(t *testing.T) {
	sqlDB, srv, _ := startWireTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE cap_t (id BIGINT PRIMARY KEY, v INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO cap_t VALUES (1, 10), (2, 20), (3, 30)`); err != nil {
		t.Fatal(err)
	}
	srv.ConfigureMaxResultRows(2)
	rows, err := sqlDB.QueryContext(ctx, `SELECT id, v FROM cap_t WHERE id >= 1`)
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
		_ = rows.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "max_result_rows") {
		t.Fatalf("expected max_result_rows error, got %v", err)
	}
	srv.ConfigureMaxResultRows(0)
	rows, err = sqlDB.QueryContext(ctx, `SELECT id, v FROM cap_t WHERE id >= 1`)
	if err != nil {
		t.Fatalf("query after disabling cap: %v", err)
	}
	n := 0
	for rows.Next() {
		n++
	}
	if err := rows.Err(); err != nil || n != 3 {
		t.Fatalf("rows=%d err=%v", n, err)
	}
	_ = rows.Close()
}
