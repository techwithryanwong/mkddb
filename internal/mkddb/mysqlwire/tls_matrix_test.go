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
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func writeTLSMatrixCertFiles(t *testing.T) (certFile, keyFile, caFile string, pool *x509.CertPool) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "mkddb-matrix-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serverTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTmpl, caCert, &serverKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	serverPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverDER})
	serverKeyDER, err := x509.MarshalECPrivateKey(serverKey)
	if err != nil {
		t.Fatal(err)
	}
	serverKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: serverKeyDER})

	dir := t.TempDir()
	caFile = filepath.Join(dir, "ca.pem")
	certFile = filepath.Join(dir, "server-cert.pem")
	keyFile = filepath.Join(dir, "server-key.pem")
	if err := os.WriteFile(caFile, caPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certFile, serverPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, serverKeyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	pool = x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("failed to parse CA PEM")
	}
	return certFile, keyFile, caFile, pool
}

func splitHostPort(t *testing.T, addr string) (string, string) {
	t.Helper()
	i := strings.LastIndex(addr, ":")
	if i < 0 {
		t.Fatalf("bad addr %q", addr)
	}
	return addr[:i], addr[i+1:]
}

func TestTLSMatrixGoDriverAndExternalCLI(t *testing.T) {
	certFile, keyFile, caFile, pool := writeTLSMatrixCertFiles(t)
	addr, _, _ := startConfiguredWireServer(t, func(s *Server) {
		if err := s.ConfigureTLS(certFile, keyFile); err != nil {
			t.Fatal(err)
		}
		s.ConfigureAuth("app", "s3cret")
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tlsName := fmt.Sprintf("mkddb-matrix-%d", time.Now().UnixNano())
	mysql.RegisterTLSConfig(tlsName, &tls.Config{
		RootCAs:    pool,
		ServerName: "127.0.0.1",
		MinVersion: tls.VersionTLS12,
	})
	defer mysql.DeregisterTLSConfig(tlsName)

	gdb, err := sql.Open("mysql", fmt.Sprintf("app:s3cret@tcp(%s)/mkddb?tls=%s&timeout=5s&readTimeout=5s&writeTimeout=5s", addr, tlsName))
	if err != nil {
		t.Fatal(err)
	}
	defer gdb.Close()
	if err := gdb.PingContext(ctx); err != nil {
		t.Fatalf("go driver TLS verify ping: %v", err)
	}
	var one int
	if err := gdb.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("go driver TLS query: one=%d err=%v", one, err)
	}
	badDB, _ := sql.Open("mysql", fmt.Sprintf("app:wrong@tcp(%s)/mkddb?tls=%s&timeout=5s", addr, tlsName))
	defer badDB.Close()
	expectAccessDenied(t, badDB, ctx, 1045)

	host, port := splitHostPort(t, addr)
	for _, clientName := range []string{"mysql", "mariadb"} {
		path, err := exec.LookPath(clientName)
		if err != nil {
			continue
		}
		t.Run("cli-"+clientName, func(t *testing.T) {
			run := func(password string) ([]byte, error) {
				cmd := exec.CommandContext(ctx, path, "--no-defaults", "--protocol=TCP",
					"-h", host, "-P", port, "-u", "app",
					"--ssl-ca="+caFile, "--ssl-verify-server-cert",
					"-N", "-B", "-e", "SELECT 42")
				cmd.Env = append(os.Environ(), "MYSQL_PWD="+password)
				return cmd.CombinedOutput()
			}
			out, err := run("s3cret")
			if err != nil {
				t.Fatalf("%s TLS connect failed: %v output=%s", clientName, err, out)
			}
			if strings.TrimSpace(string(out)) != "42" {
				t.Fatalf("%s TLS output=%q", clientName, out)
			}
			if out, err := run("wrong"); err == nil {
				t.Fatalf("%s accepted wrong password over TLS: %q", clientName, out)
			}
		})
	}
}

func TestTLSMatrixAuthPluginClearPassword(t *testing.T) {
	certFile, keyFile, caFile, _ := writeTLSMatrixCertFiles(t)
	addr, _, db := startConfiguredWireServer(t, func(s *Server) {
		if err := s.ConfigureTLS(certFile, keyFile); err != nil {
			t.Fatal(err)
		}
		if err := s.ConfigureAuthPlugin("authentication_pam"); err != nil {
			t.Fatal(err)
		}
		if err := s.ConfigurePAM(PAMConfig{Accounts: map[string]string{"pamuser": "pampw"}}); err != nil {
			t.Fatal(err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_ = db

	// Go driver with mysql_clear_password (auth switch from advertised plugin).
	gdb, err := sql.Open("mysql", fmt.Sprintf("pamuser:pampw@tcp(%s)/mkddb?tls=skip-verify&allowCleartextPasswords=true&timeout=5s", addr))
	if err != nil {
		t.Fatal(err)
	}
	defer gdb.Close()
	if err := gdb.PingContext(ctx); err != nil {
		t.Fatalf("go driver clear-password TLS ping: %v", err)
	}
	bad, _ := sql.Open("mysql", fmt.Sprintf("pamuser:wrong@tcp(%s)/mkddb?tls=skip-verify&allowCleartextPasswords=true&timeout=5s", addr))
	defer bad.Close()
	expectAccessDenied(t, bad, ctx, 1045)

	// External CLI with --enable-cleartext-plugin.
	host, port := splitHostPort(t, addr)
	for _, clientName := range []string{"mysql", "mariadb"} {
		path, err := exec.LookPath(clientName)
		if err != nil {
			continue
		}
		t.Run("cli-cleartext-"+clientName, func(t *testing.T) {
			cmd := exec.CommandContext(ctx, path, "--no-defaults", "--protocol=TCP",
				"-h", host, "-P", port, "-u", "pamuser",
				"--enable-cleartext-plugin", "--ssl-ca="+caFile, "--ssl-verify-server-cert",
				"-N", "-B", "-e", "SELECT 7")
			cmd.Env = append(os.Environ(), "MYSQL_PWD=pampw")
			out, err := cmd.Output()
			if err != nil {
				t.Fatalf("%s cleartext TLS connect failed: %v output=%s", clientName, err, out)
			}
			lines := strings.Split(strings.TrimSpace(string(out)), "\n")
			if len(lines) == 0 || strings.TrimSpace(lines[len(lines)-1]) != "7" {
				t.Fatalf("%s cleartext TLS output=%q", clientName, out)
			}
		})
	}
}
