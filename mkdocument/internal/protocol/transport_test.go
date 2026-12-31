package protocol

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

func echoHandler(ctx context.Context, s Stream) error {
	buf := make([]byte, 4096)
	for {
		n, err := s.Read(buf)
		if n > 0 {
			if _, werr := s.Write(buf[:n]); werr != nil {
				return werr
			}
		}
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
}

func startTestListener(t *testing.T, cfg ListenerConfig, handler StreamHandler) (*Listener, context.CancelFunc, <-chan error) {
	t.Helper()
	ln, err := Listen(cfg)
	if err != nil {
		t.Fatalf("Listen(%+v): %v", cfg, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ln.AcceptLoop(ctx, handler) }()
	return ln, cancel, done
}

func TestTransportTCPAcceptEchoAndUsedBytes(t *testing.T) {
	cfg := DefaultListenerConfig()
	cfg.Bind = "127.0.0.1:0"
	cfg.Workers = 2
	ln, cancel, done := startTestListener(t, cfg, echoHandler)
	defer ln.Close()
	conn, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	msg := []byte("hello transport")
	if _, err := conn.Write(msg); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != string(msg) {
		t.Fatalf("echo = %q want %q", buf, msg)
	}
	_ = conn.Close()
	// Wait for handler to observe close.
	deadline := time.Now().Add(time.Second)
	for ln.ActiveConnections() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	read, written := ln.UsedBytes()
	if read < int64(len(msg)) || written < int64(len(msg)) {
		t.Fatalf("used bytes read=%d written=%d", read, written)
	}
	if ln.AcceptedConnections() < 1 {
		t.Fatal("accepted count not recorded")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("AcceptLoop returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("AcceptLoop did not stop on cancel")
	}
}

func TestTransportUnixSocket(t *testing.T) {
	if _, ok := interface{}(&net.UnixAddr{}).(*net.UnixAddr); !ok {
		t.Skip("no unix sockets")
	}
	sock := filepath.Join(os.TempDir(), fmt.Sprintf("mkdocument-prop-%d.sock", time.Now().UnixNano()))
	defer os.Remove(sock)
	cfg := DefaultListenerConfig()
	cfg.Bind = sock
	cfg.Network = "unix"
	ln, cancel, done := startTestListener(t, cfg, echoHandler)
	defer ln.Close()
	conn, err := net.DialTimeout("unix", sock, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("unix")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := io.ReadFull(conn, buf); err != nil || string(buf) != "unix" {
		t.Fatalf("unix echo = %q err=%v", buf, err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("unix AcceptLoop: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("unix AcceptLoop did not stop")
	}
	// Listener removed the socket on close.
	if _, err := os.Stat(sock); !os.IsNotExist(err) {
		t.Fatalf("socket still exists after close: %v", err)
	}
}

func TestTransportConnectionCap(t *testing.T) {
	started := make(chan struct{}, 4)
	release := make(chan struct{})
	var active, maxActive atomic.Int64
	handler := func(ctx context.Context, s Stream) error {
		cur := active.Add(1)
		for {
			old := maxActive.Load()
			if cur <= old || maxActive.CompareAndSwap(old, cur) {
				break
			}
		}
		started <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
		active.Add(-1)
		return nil
	}
	cfg := DefaultListenerConfig()
	cfg.Bind = "127.0.0.1:0"
	cfg.MaxConnections = 1
	ln, cancel, done := startTestListener(t, cfg, handler)
	defer ln.Close()
	defer cancel()
	c1, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("first connection handler did not start")
	}
	// Second connection should be rejected immediately.
	c2, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second)
	if err == nil {
		_ = c2.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		buf := make([]byte, 1)
		if _, rerr := c2.Read(buf); rerr == nil {
			t.Fatal("second connection unexpectedly open")
		}
		_ = c2.Close()
	}
	deadline := time.Now().Add(time.Second)
	for ln.RejectedConnections() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if ln.RejectedConnections() == 0 {
		t.Fatal("connection cap did not reject second connection")
	}
	if maxActive.Load() > 1 {
		t.Fatalf("max concurrent handlers = %d want <= 1", maxActive.Load())
	}
	close(release)
	cancel()
	select {
	case err := <-done:
		_ = err
	case <-time.After(time.Second):
		t.Fatal("AcceptLoop did not stop")
	}
	// Ensure active handler finishes and slot is freed.
	deadline = time.Now().Add(time.Second)
	for ln.ActiveConnections() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
}

func TestTransportGracefulShutdownWaitsHandlers(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var finished atomic.Bool
	handler := func(ctx context.Context, s Stream) error {
		close(started)
		<-release
		finished.Store(true)
		return nil
	}
	cfg := DefaultListenerConfig()
	cfg.Bind = "127.0.0.1:0"
	ln, _, done := startTestListener(t, cfg, handler)
	conn, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("handler not started")
	}
	shutDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		shutDone <- ln.Shutdown(ctx)
	}()
	time.Sleep(30 * time.Millisecond)
	select {
	case err := <-shutDone:
		t.Fatalf("Shutdown returned before handler finished: %v", err)
	default:
	}
	close(release)
	select {
	case err := <-shutDone:
		if err != nil {
			t.Fatalf("Shutdown err=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Shutdown did not return")
	}
	if !finished.Load() {
		t.Fatal("handler did not finish")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("AcceptLoop did not return after Shutdown")
	}
	// Shutdown timeout force-closes stuck handlers.
	block := make(chan struct{})
	started2 := make(chan struct{})
	ln2, err := Listen(ListenerConfig{Bind: "127.0.0.1:0", Workers: 1, MaxConnections: 10})
	if err != nil {
		t.Fatal(err)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	go func() {
		_ = ln2.AcceptLoop(ctx2, func(ctx context.Context, s Stream) error {
			close(started2)
			<-block
			return nil
		})
	}()
	c, err := net.DialTimeout("tcp", ln2.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	select {
	case <-started2:
	case <-time.After(time.Second):
		t.Fatal("second handler not started")
	}
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer shortCancel()
	if err := ln2.Shutdown(shortCtx); err == nil {
		// Depending on timing handler may still be blocked; require deadline error.
		t.Fatal("Shutdown on stuck handler should return context error")
	}
	close(block)
}

func TestTransportSOReusePortTwoListeners(t *testing.T) {
	if !supportsReusePort() {
		t.Skip("SO_REUSEPORT unsupported on this platform")
	}
	l1, err := Listen(ListenerConfig{Bind: "127.0.0.1:0", Workers: 1, MaxConnections: 10})
	if err != nil {
		t.Fatal(err)
	}
	defer l1.Close()
	addr := l1.Addr().String()
	// Second listener on the same address should bind with SO_REUSEPORT.
	l2, err := Listen(ListenerConfig{Bind: addr, Workers: 1, MaxConnections: 10})
	if err != nil {
		t.Skipf("SO_REUSEPORT second bind unavailable in environment: %v", err)
	}
	defer l2.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done1 := make(chan error, 1)
	done2 := make(chan error, 1)
	go func() { done1 <- l1.AcceptLoop(ctx, echoHandler) }()
	go func() { done2 <- l2.AcceptLoop(ctx, echoHandler) }()
	// Connect several clients; at least one should be served.
	var wg sync.WaitGroup
	var successes atomic.Int64
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(time.Second))
			msg := []byte(fmt.Sprintf("msg-%d", i))
			if _, err := conn.Write(msg); err != nil {
				return
			}
			buf := make([]byte, len(msg))
			if _, err := io.ReadFull(conn, buf); err == nil && string(buf) == string(msg) {
				successes.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if successes.Load() == 0 {
		t.Fatal("no client succeeded against reuseport listeners")
	}
	cancel()
	select {
	case <-done1:
	case <-time.After(2 * time.Second):
		t.Fatal("listener1 did not stop")
	}
	select {
	case <-done2:
	case <-time.After(2 * time.Second):
		t.Fatal("listener2 did not stop")
	}
}

func TestTransportTLSHook(t *testing.T) {
	certPEM, keyPEM, err := security.GenerateSelfSignedCert("localhost", []string{"localhost"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultListenerConfig()
	cfg.Bind = "127.0.0.1:0"
	cfg.TLS = true
	cfg.TLSConfig = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	ln, cancel, done := startTestListener(t, cfg, echoHandler)
	defer ln.Close()
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", ln.Addr().String(), &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13})
	if err != nil {
		t.Fatalf("tls dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if _, err := conn.Write([]byte("tls")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 3)
	if _, err := io.ReadFull(conn, buf); err != nil || string(buf) != "tls" {
		t.Fatalf("tls echo = %q err=%v", buf, err)
	}
	// TLS listener without TLSConfig is a validation error.
	if _, err := Listen(ListenerConfig{Bind: "127.0.0.1:0", Workers: 1, TLS: true}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("TLS without config err=%v", err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("tls acceptloop did not stop")
	}
}

func TestTransportPipePairAndConcurrentRace(t *testing.T) {
	a, b := NewPipePair()
	go func() {
		buf := make([]byte, 64)
		n, err := a.Read(buf)
		if err == nil {
			_, _ = a.Write(buf[:n])
		}
		_ = a.Close()
	}()
	if _, err := b.Write([]byte("pipe")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(b, buf); err != nil || string(buf) != "pipe" {
		t.Fatalf("pipe echo=%q err=%v", buf, err)
	}
	_ = b.Close()

	cfg := DefaultListenerConfig()
	cfg.Bind = "127.0.0.1:0"
	cfg.MaxConnections = 64
	cfg.Workers = 4
	ln, cancel, done := startTestListener(t, cfg, echoHandler)
	defer ln.Close()
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			conn, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
			msg := []byte(fmt.Sprintf("concurrent-%d", i))
			if _, err := conn.Write(msg); err != nil {
				return
			}
			buf := make([]byte, len(msg))
			if _, err := io.ReadFull(conn, buf); err != nil || string(buf) != string(msg) {
				t.Errorf("concurrent echo mismatch: %q err=%v", buf, err)
			}
		}(i)
	}
	wg.Wait()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("AcceptLoop did not stop")
	}
}
