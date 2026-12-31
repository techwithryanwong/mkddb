package security

import (
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func writeTempFile(t *testing.T, dir, name string, data []byte) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func tlsPipeHandshake(serverCfg, clientCfg *tls.Config) (*tls.Conn, *tls.Conn, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	defer ln.Close()
	type srvResult struct {
		conn *tls.Conn
		err  error
	}
	srvCh := make(chan srvResult, 1)
	go func() {
		raw, err := ln.Accept()
		if err != nil {
			srvCh <- srvResult{err: err}
			return
		}
		sc := tls.Server(raw, serverCfg)
		err = sc.Handshake()
		srvCh <- srvResult{conn: sc, err: err}
	}()
	raw, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second)
	if err != nil {
		<-srvCh
		return nil, nil, err
	}
	cc := tls.Client(raw, clientCfg)
	cerr := cc.Handshake()
	sr := <-srvCh
	if cerr != nil {
		_ = cc.Close()
		if sr.conn != nil {
			_ = sr.conn.Close()
		}
		return nil, nil, cerr
	}
	if sr.err != nil {
		_ = cc.Close()
		if sr.conn != nil {
			_ = sr.conn.Close()
		}
		return nil, nil, sr.err
	}
	return sr.conn, cc, nil
}

func TestBuildServerConfigValidationAndSelfSignedHandshake(t *testing.T) {
	dir := t.TempDir()
	certPEM, keyPEM, err := GenerateSelfSignedCert("localhost", []string{"localhost"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	certPath := writeTempFile(t, dir, "cert.pem", certPEM)
	keyPath := writeTempFile(t, dir, "key.pem", keyPEM)

	if _, err := BuildServerConfig(TLSConfig{}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty config err=%v", err)
	}
	if _, err := BuildServerConfig(TLSConfig{CertPath: certPath, KeyPath: keyPath, RequireClientCert: true}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("RequireClientCert without CA err=%v", err)
	}
	if _, err := BuildServerConfig(TLSConfig{CertPath: certPath, KeyPath: keyPath, MinVersion: tls.VersionTLS12}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("TLS1.2 min err=%v", err)
	}
	if _, err := BuildServerConfig(TLSConfig{CertPath: filepath.Join(dir, "missing"), KeyPath: keyPath}); err == nil {
		t.Fatal("missing cert should fail")
	}
	if _, err := BuildServerConfig(TLSConfig{CertPath: certPath, KeyPath: keyPath, ALPN: []string{""}}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty ALPN err=%v", err)
	}
	serverCfg, reloader, err := BuildServerConfigWithReloader(TLSConfig{CertPath: certPath, KeyPath: keyPath, ALPN: []string{"h2", "h2"}})
	if err != nil {
		t.Fatal(err)
	}
	if serverCfg.MinVersion != tls.VersionTLS13 {
		t.Fatalf("MinVersion = %x want TLS1.3", serverCfg.MinVersion)
	}
	if len(serverCfg.NextProtos) != 1 || serverCfg.NextProtos[0] != "h2" {
		t.Fatalf("ALPN dedupe = %v", serverCfg.NextProtos)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(certPEM) {
		t.Fatal("append cert failed")
	}
	clientCfg := &tls.Config{RootCAs: pool, ServerName: "localhost", MinVersion: tls.VersionTLS13}
	server, client, err := tlsPipeHandshake(serverCfg, clientCfg)
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	go func() { _, _ = server.Write([]byte("ok")) }()
	buf := make([]byte, 2)
	if _, err := io.ReadFull(client, buf); err != nil || string(buf) != "ok" {
		t.Fatalf("data = %q err=%v", buf, err)
	}
	srvCert := client.ConnectionState().PeerCertificates[0]
	firstSerial := srvCert.SerialNumber.String()
	_ = server.Close()
	_ = client.Close()
	if reloader.ReloadCount() == 0 {
		t.Fatal("reload count not incremented")
	}

	// Hot reload picks a new certificate when files change.
	time.Sleep(10 * time.Millisecond)
	certPEM2, keyPEM2, err := GenerateSelfSignedCert("localhost", []string{"localhost"}, 2*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certPath, certPEM2, 0o600); err != nil {
		t.Fatal(err)
	}
	// Change key file size/modtime deterministically.
	if err := os.WriteFile(keyPath, append(keyPEM2, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	pool2 := x509.NewCertPool()
	if !pool2.AppendCertsFromPEM(certPEM2) {
		t.Fatal("append new cert failed")
	}
	clientCfg2 := &tls.Config{RootCAs: pool2, ServerName: "localhost", MinVersion: tls.VersionTLS13}
	server2, client2, err := tlsPipeHandshake(serverCfg, clientCfg2)
	if err != nil {
		t.Fatalf("reloaded handshake: %v", err)
	}
	secondSerial := client2.ConnectionState().PeerCertificates[0].SerialNumber.String()
	if secondSerial == firstSerial {
		t.Fatal("reload did not pick new certificate")
	}
	if reloader.ReloadCount() < 2 {
		t.Fatalf("reload count = %d want >=2", reloader.ReloadCount())
	}
	_ = server2.Close()
	_ = client2.Close()
	if _, ok := reloader.Current(); !ok {
		t.Fatal("Current cert missing")
	}
}

func TestMTLSRejectsUntrustedClientCert(t *testing.T) {
	dir := t.TempDir()
	ca1Cert, ca1Key, err := GenerateTestCA("ca1")
	if err != nil {
		t.Fatal(err)
	}
	ca2Cert, ca2Key, err := GenerateTestCA("ca2")
	if err != nil {
		t.Fatal(err)
	}
	srvCert, srvKey, err := GenerateTestCertSignedByCA("localhost", []string{"localhost"}, ca1Cert, ca1Key)
	if err != nil {
		t.Fatal(err)
	}
	goodCert, goodKey, err := GenerateTestCertSignedByCA("client-good", []string{"localhost"}, ca1Cert, ca1Key)
	if err != nil {
		t.Fatal(err)
	}
	badCert, badKey, err := GenerateTestCertSignedByCA("client-bad", []string{"localhost"}, ca2Cert, ca2Key)
	if err != nil {
		t.Fatal(err)
	}
	srvCertPath := writeTempFile(t, dir, "srv.pem", srvCert)
	srvKeyPath := writeTempFile(t, dir, "srv.key", srvKey)
	ca1Path := writeTempFile(t, dir, "ca1.pem", ca1Cert)
	goodCertPath := writeTempFile(t, dir, "good.pem", goodCert)
	goodKeyPath := writeTempFile(t, dir, "good.key", goodKey)
	badCertPath := writeTempFile(t, dir, "bad.pem", badCert)
	badKeyPath := writeTempFile(t, dir, "bad.key", badKey)

	serverCfg, err := BuildServerConfig(TLSConfig{CertPath: srvCertPath, KeyPath: srvKeyPath, ClientCAPath: ca1Path, RequireClientCert: true})
	if err != nil {
		t.Fatal(err)
	}
	goodClientCfg, err := BuildClientConfig(goodCertPath, goodKeyPath, ca1Path, "localhost")
	if err != nil {
		t.Fatal(err)
	}
	server, client, err := tlsPipeHandshake(serverCfg, goodClientCfg)
	if err != nil {
		t.Fatalf("mTLS good client failed: %v", err)
	}
	_ = server.Close()
	_ = client.Close()

	badClientCfg, err := BuildClientConfig(badCertPath, badKeyPath, ca1Path, "localhost")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tlsPipeHandshake(serverCfg, badClientCfg); err == nil {
		t.Fatal("mTLS accepted client cert from untrusted CA")
	}
	// Client config validation and node helper.
	if _, err := BuildClientConfig(goodCertPath, "", ca1Path, "localhost"); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("mismatched cert/key err=%v", err)
	}
	if _, err := NodeClientConfig("", "", "", "x"); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("node client missing paths err=%v", err)
	}
	if _, err := BuildClientConfig("", "", filepath.Join(dir, "nope.pem"), "x"); err == nil {
		t.Fatal("missing CA should error")
	}
	// Self-signed test cert helper works as a client/server cert.
	if cert, err := GenerateTestCertificate("localhost", "localhost"); err != nil || len(cert.Certificate) == 0 {
		t.Fatalf("GenerateTestCertificate: %v", err)
	}
}

func TestTLSReloadConcurrentRace(t *testing.T) {
	dir := t.TempDir()
	certPEM, keyPEM, _ := GenerateSelfSignedCert("localhost", []string{"localhost"}, time.Hour)
	certPath := writeTempFile(t, dir, "c.pem", certPEM)
	keyPath := writeTempFile(t, dir, "k.pem", keyPEM)
	cfg, reloader, err := BuildServerConfigWithReloader(TLSConfig{CertPath: certPath, KeyPath: keyPath})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 30; j++ {
				_ = reloader.ReloadIfChanged()
				_, _ = reloader.GetCertificate(nil)
				_ = cfg.MinVersion
			}
		}()
	}
	// Concurrent explicit reload.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < 10; j++ {
			_ = reloader.Reload()
		}
	}()
	wg.Wait()
}
