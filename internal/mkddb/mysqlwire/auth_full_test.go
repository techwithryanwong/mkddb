package mysqlwire

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestCachingSHA2FullAuthAndFastReauth(t *testing.T) {
	admin, srv, _ := startWireTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, q := range []string{
		`CREATE USER 'cacheuser'@'localhost' IDENTIFIED WITH caching_sha2_password BY 'pw1'`,
		`GRANT SELECT ON *.* TO 'cacheuser'@'localhost'`,
	} {
		if _, err := admin.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	dsn := fmt.Sprintf("cacheuser:pw1@tcp(%s)/mkddb?timeout=5s&readTimeout=5s&writeTimeout=5s", srv.Addr())
	conn, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetMaxOpenConns(1)
	// First connection: cold caching_sha2 cache forces full authentication
	// (RSA public key request over plaintext TCP).
	if err := conn.PingContext(ctx); err != nil {
		t.Fatalf("first caching_sha2 ping (full auth): %v", err)
	}
	// Second connection: fast-auth path.
	if err := conn.PingContext(ctx); err != nil {
		t.Fatalf("second caching_sha2 ping (fast auth): %v", err)
	}
	// Wrong password must still be denied.
	badDSN := fmt.Sprintf("cacheuser:wrong@tcp(%s)/mkddb?timeout=5s", srv.Addr())
	bad, _ := sql.Open("mysql", badDSN)
	defer bad.Close()
	if err := bad.PingContext(ctx); err == nil {
		t.Fatal("wrong caching_sha2 password accepted")
	} else {
		var me *mysql.MySQLError
		if !errors.As(err, &me) || me.Number != 1045 {
			t.Fatalf("wrong password err=%v want 1045", err)
		}
	}
}

func TestSHA256PasswordAuth(t *testing.T) {
	admin, srv, _ := startWireTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, q := range []string{
		`CREATE USER 'shauser'@'localhost' IDENTIFIED WITH sha256_password BY 'pw2'`,
		`GRANT SELECT ON *.* TO 'shauser'@'localhost'`,
	} {
		if _, err := admin.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	dsn := fmt.Sprintf("shauser:pw2@tcp(%s)/mkddb?timeout=5s&readTimeout=5s&writeTimeout=5s", srv.Addr())
	conn, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.PingContext(ctx); err != nil {
		t.Fatalf("sha256_password ping: %v", err)
	}
	badDSN := fmt.Sprintf("shauser:nope@tcp(%s)/mkddb?timeout=5s", srv.Addr())
	bad, _ := sql.Open("mysql", badDSN)
	defer bad.Close()
	if err := bad.PingContext(ctx); err == nil {
		t.Fatal("wrong sha256_password accepted")
	}
}

func TestAuthSocketPluginAndUnknownPlugin(t *testing.T) {
	admin, srv, _ := startWireTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := admin.ExecContext(ctx, `CREATE USER 'sockuser'@'localhost' IDENTIFIED WITH auth_socket`); err != nil {
		t.Fatalf("create auth_socket user: %v", err)
	}
	_, err := admin.ExecContext(ctx, `CREATE USER badplug IDENTIFIED WITH nonexistent_plugin BY 'x'`)
	if err == nil {
		t.Fatal("expected unknown plugin error")
	}
	var me *mysql.MySQLError
	if !errors.As(err, &me) || me.Number != 1524 {
		t.Fatalf("unknown plugin err=%v want 1524", err)
	}
	// Raw handshake as sockuser without a password: auth_socket over loopback.
	conn, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pc := newPacketConn(conn)
	_, _ = handshakeParams(t, pc)
	caps := uint32(capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth)
	writeHandshakeResponse(t, pc, caps, "sockuser", "auth_socket", nil, nil, 0, false)
	_, payload, err := pc.readPacket()
	if err != nil {
		t.Fatal(err)
	}
	if len(payload) == 0 || payload[0] != 0x00 {
		t.Fatalf("auth_socket expected OK, got %v", payload)
	}
}
