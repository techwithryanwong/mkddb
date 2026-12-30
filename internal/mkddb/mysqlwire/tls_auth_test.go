package mysqlwire

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"world.local/playground/internal/mkddb"
)

func testSelfSignedCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "mkddb-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

func startConfiguredWireServer(t *testing.T, configure func(*Server)) (string, *Server, *mkddb.DB) {
	t.Helper()
	db, err := mkddb.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(db, "127.0.0.1:0")
	if configure != nil {
		configure(srv)
	}
	if err := srv.Listen(); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = srv.Serve(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		_ = srv.Close()
		<-done
		_ = db.Close()
	})
	return srv.Addr(), srv, db
}

func expectAccessDenied(t *testing.T, db *sql.DB, ctx context.Context, wantCode uint16) {
	t.Helper()
	err := db.PingContext(ctx)
	if err == nil {
		t.Fatalf("expected auth error %d, got nil", wantCode)
	}
	var me *mysql.MySQLError
	if !errors.As(err, &me) || me.Number != wantCode {
		t.Fatalf("expected MySQL error %d, got %v", wantCode, err)
	}
}

func TestNativePasswordAuthentication(t *testing.T) {
	addr, _, _ := startConfiguredWireServer(t, func(s *Server) {
		s.ConfigureAuth("app", "s3cret")
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	okDB, err := sql.Open("mysql", fmt.Sprintf("app:s3cret@tcp(%s)/mkddb?timeout=5s", addr))
	if err != nil {
		t.Fatal(err)
	}
	defer okDB.Close()
	if err := okDB.PingContext(ctx); err != nil {
		t.Fatalf("valid auth ping: %v", err)
	}
	var one int
	if err := okDB.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("query after auth: one=%d err=%v", one, err)
	}

	badPass, _ := sql.Open("mysql", fmt.Sprintf("app:wrong@tcp(%s)/mkddb?timeout=5s", addr))
	defer badPass.Close()
	expectAccessDenied(t, badPass, ctx, 1045)

	badUser, _ := sql.Open("mysql", fmt.Sprintf("other:s3cret@tcp(%s)/mkddb?timeout=5s", addr))
	defer badUser.Close()
	expectAccessDenied(t, badUser, ctx, 1045)
}

func TestTLSHandshakeAndAuth(t *testing.T) {
	cert := testSelfSignedCert(t)
	addr, _, _ := startConfiguredWireServer(t, func(s *Server) {
		s.SetTLSConfig(&tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
		s.ConfigureAuth("app", "s3cret")
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	tlsDB, err := sql.Open("mysql", fmt.Sprintf("app:s3cret@tcp(%s)/mkddb?tls=skip-verify&timeout=5s", addr))
	if err != nil {
		t.Fatal(err)
	}
	defer tlsDB.Close()
	if err := tlsDB.PingContext(ctx); err != nil {
		t.Fatalf("TLS ping: %v", err)
	}
	var one int
	if err := tlsDB.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("TLS query: one=%d err=%v", one, err)
	}

	// Wrong password over TLS must still fail auth.
	badTLS, _ := sql.Open("mysql", fmt.Sprintf("app:wrong@tcp(%s)/mkddb?tls=skip-verify&timeout=5s", addr))
	defer badTLS.Close()
	expectAccessDenied(t, badTLS, ctx, 1045)

	// Plaintext is still accepted when the client does not request SSLRequest.
	plainDB, _ := sql.Open("mysql", fmt.Sprintf("app:s3cret@tcp(%s)/mkddb?timeout=5s", addr))
	defer plainDB.Close()
	if err := plainDB.PingContext(ctx); err != nil {
		t.Fatalf("plaintext fallback ping: %v", err)
	}
}
