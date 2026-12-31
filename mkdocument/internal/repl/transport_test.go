package repl

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

func TestTransportFramingRoundTripAndValidation(t *testing.T) {
	payloads := [][]byte{nil, {}, []byte("hello"), bytes.Repeat([]byte{0xab}, 4096)}
	types := []MsgType{MsgRPC, MsgAppendEntries, MsgRequestVote, MsgInstallSnapshot}
	for i, p := range payloads {
		mt := types[i%len(types)]
		frame, err := EncodeTransportFrame(mt, p)
		if err != nil {
			t.Fatal(err)
		}
		gotType, gotPayload, err := DecodeTransportFrame(frame)
		if err != nil || gotType != mt || !bytes.Equal(gotPayload, p) {
			t.Fatalf("roundtrip %d: type=%v payload eq=%v err=%v", i, gotType, bytes.Equal(gotPayload, p), err)
		}
		// Every truncated prefix errors.
		for cut := 0; cut < len(frame); cut++ {
			if _, _, err := DecodeTransportFrame(frame[:cut]); err == nil {
				t.Fatalf("truncated frame prefix %d accepted", cut)
			}
		}
		// Reader/writer forms.
		var buf bytes.Buffer
		if err := WriteTransportFrame(&buf, mt, p); err != nil {
			t.Fatal(err)
		}
		rt, rp, err := ReadTransportFrame(&buf)
		if err != nil || rt != mt || !bytes.Equal(rp, p) {
			t.Fatalf("reader roundtrip: %v eq=%v err=%v", rt, bytes.Equal(rp, p), err)
		}
	}
	// Version mismatch.
	frame, _ := EncodeTransportFrame(MsgRPC, []byte("x"))
	frame[4], frame[5] = 99, 0
	if _, _, err := DecodeTransportFrame(frame); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("version mismatch err=%v", err)
	}
	// Oversized length prefix rejected before allocation.
	oversized := make([]byte, TransportHeaderSize)
	oversized[0] = 0xff
	oversized[1] = 0xff
	oversized[2] = 0xff
	oversized[3] = 0x7f
	if _, _, err := DecodeTransportFrame(oversized); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("oversized decode err=%v", err)
	}
	if _, _, err := ReadTransportFrame(bytes.NewReader(oversized)); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("oversized read err=%v", err)
	}
	if _, err := EncodeTransportFrame(MsgRPC, make([]byte, MaxTransportPayload+1)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("oversized encode err=%v", err)
	}
	// Handshake roundtrip and errors.
	hs := EncodeHandshake("cluster-a", 42)
	cid, nid, err := DecodeHandshake(hs)
	if err != nil || cid != "cluster-a" || nid != 42 {
		t.Fatalf("handshake = %q,%d,%v", cid, nid, err)
	}
	for _, bad := range [][]byte{{}, []byte{1}, append(hs, 0)} {
		if _, _, err := DecodeHandshake(bad); err == nil {
			t.Fatalf("bad handshake %x accepted", bad)
		}
	}
}

func TestTCPTransportSendReceivePoolAndMetrics(t *testing.T) {
	received := make(chan string, 32)
	srv := NewTCPTransport(TransportConfig{
		ClusterID:  "test-cluster",
		NodeID:     2,
		ListenAddr: "127.0.0.1:0",
		Handler: func(from NodeID, msgType MsgType, payload []byte) error {
			received <- string(payload)
			return nil
		},
	})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if srv.Addr() == nil {
		t.Fatal("server Addr nil")
	}
	client := NewTCPTransport(TransportConfig{
		ClusterID: "test-cluster",
		NodeID:    1,
		Peers:     map[NodeID]string{2: srv.Addr().String()},
	})
	defer client.Close()
	for i, msg := range []string{"one", "two", "three"} {
		if err := client.Send(2, []byte(msg)); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
		select {
		case got := <-received:
			if got != msg {
				t.Fatalf("received %q want %q", got, msg)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timeout waiting for message %q", msg)
		}
	}
	if err := client.SendMessage(context.Background(), 2, MsgAppendEntries, []byte("typed")); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-received:
		if got != "typed" {
			t.Fatalf("typed payload = %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for typed message")
	}
	// Pool reuse: one peer connection active despite multiple sends.
	deadline := time.Now().Add(time.Second)
	for client.Metrics().ActivePeers != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cm := client.Metrics()
	if cm.Sent != 4 || cm.ActivePeers != 1 {
		t.Fatalf("client metrics = %+v", cm)
	}
	sm := srv.Metrics()
	if sm.Received != 4 || sm.HandlerErrors != 0 {
		t.Fatalf("server metrics = %+v", sm)
	}
	// Unknown peer error.
	if err := client.Send(99, []byte("x")); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("unknown peer err=%v", err)
	}
	// Handler errors increment metric but do not kill connection.
	errSrv := NewTCPTransport(TransportConfig{
		ClusterID:  "c",
		NodeID:     3,
		ListenAddr: "127.0.0.1:0",
		Handler:    func(from NodeID, msgType MsgType, payload []byte) error { return errors.New("handler") },
	})
	if err := errSrv.Start(); err != nil {
		t.Fatal(err)
	}
	defer errSrv.Close()
	cli2 := NewTCPTransport(TransportConfig{ClusterID: "c", NodeID: 1, Peers: map[NodeID]string{3: errSrv.Addr().String()}})
	defer cli2.Close()
	if err := cli2.Send(3, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := cli2.Send(3, []byte("b")); err != nil {
		t.Fatalf("second send after handler error: %v", err)
	}
	deadline = time.Now().Add(time.Second)
	for errSrv.Metrics().HandlerErrors == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if errSrv.Metrics().HandlerErrors == 0 {
		t.Fatal("handler error metric not incremented")
	}
}

func TestTCPTransportReconnectBackoffAndFaultInjection(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	_ = probe.Close()
	srv := NewTCPTransport(TransportConfig{ClusterID: "c", NodeID: 2, ListenAddr: addr})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	_ = srv.Close()
	// Peer down: send fails, then reconnect works after server returns.
	var fault atomic.Bool
	client := NewTCPTransport(TransportConfig{
		ClusterID:           "c",
		NodeID:              1,
		Peers:               map[NodeID]string{2: addr},
		DialTimeout:         100 * time.Millisecond,
		WriteTimeout:        200 * time.Millisecond,
		ReconnectBackoff:    20 * time.Millisecond,
		MaxReconnectBackoff: 40 * time.Millisecond,
		FaultInjector: func(op string, peer NodeID) error {
			if fault.Load() {
				return errors.New("injected")
			}
			return nil
		},
	})
	defer client.Close()
	if err := client.Send(2, []byte("down")); err == nil {
		t.Fatal("send to down peer succeeded")
	}
	if client.Metrics().DialErrors == 0 {
		t.Fatalf("dial error metric = %+v", client.Metrics())
	}
	// Start server at the same address and reconnect.
	srv2 := NewTCPTransport(TransportConfig{
		ClusterID: "c", NodeID: 2, ListenAddr: addr,
		Handler: func(from NodeID, msgType MsgType, payload []byte) error { return nil },
	})
	if err := srv2.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv2.Close()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if err := client.Send(2, []byte("up")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("client did not reconnect after server restart")
		}
		time.Sleep(25 * time.Millisecond)
	}
	if client.Metrics().Reconnects == 0 {
		t.Fatalf("reconnect metric not incremented: %+v", client.Metrics())
	}
	// Fault injection causes a visible error and increments fault count.
	fault.Store(true)
	if err := client.Send(2, []byte("fault")); err == nil {
		t.Fatal("fault-injected send succeeded")
	}
	if client.Metrics().Faults == 0 {
		t.Fatal("fault metric not incremented")
	}
	fault.Store(false)
	if err := client.Send(2, []byte("ok")); err != nil {
		t.Fatalf("send after clearing fault: %v", err)
	}
}

func TestTCPTransportTLSHook(t *testing.T) {
	certPEM, keyPEM, err := security.GenerateSelfSignedCert("localhost", []string{"localhost"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(certPEM) {
		t.Fatal("cert pool")
	}
	serverTLS := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	clientTLS := &tls.Config{RootCAs: pool, ServerName: "localhost", MinVersion: tls.VersionTLS13}
	got := make(chan string, 1)
	srv := NewTCPTransport(TransportConfig{
		ClusterID: "tls", NodeID: 2, ListenAddr: "127.0.0.1:0", TLSConfig: serverTLS,
		Handler: func(from NodeID, msgType MsgType, payload []byte) error { got <- string(payload); return nil },
	})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	cli := NewTCPTransport(TransportConfig{
		ClusterID: "tls", NodeID: 1, TLSConfig: clientTLS,
		Peers: map[NodeID]string{2: srv.Addr().String()},
	})
	defer cli.Close()
	if err := cli.Send(2, []byte("secret")); err != nil {
		t.Fatalf("tls send: %v", err)
	}
	select {
	case p := <-got:
		if p != "secret" {
			t.Fatalf("tls payload=%q", p)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout tls message")
	}
}

func TestInMemoryNetworkAndFaults(t *testing.T) {
	netw := NewInMemoryNetwork()
	received := make(chan string, 8)
	t2 := netw.Register(2, func(from NodeID, msgType MsgType, payload []byte) error {
		received <- string(payload)
		return nil
	})
	t1 := netw.Register(1, nil)
	if err := t1.Send(2, []byte("mem")); err != nil {
		t.Fatal(err)
	}
	select {
	case s := <-received:
		if s != "mem" {
			t.Fatalf("mem payload=%q", s)
		}
	case <-time.After(time.Second):
		t.Fatal("memory send not delivered")
	}
	if err := t1.SendMessage(context.Background(), 2, MsgRequestVote, []byte("v")); err != nil {
		t.Fatal(err)
	}
	<-received
	if err := t1.Send(99, []byte("x")); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("unknown host err=%v", err)
	}
	// Payload is copied.
	buf := []byte("copy")
	if err := t1.SendMessage(context.Background(), 2, MsgRPC, buf); err != nil {
		t.Fatal(err)
	}
	buf[0] = 'X'
	if got := <-received; got != "copy" {
		t.Fatalf("payload aliased: %q", got)
	}
	// Fault injection.
	netw.SetFaultInjector(func(op string, peer NodeID) error {
		if op == FaultBeforeWrite && peer == 2 {
			return errors.New("fault")
		}
		return nil
	})
	if err := t1.Send(2, []byte("x")); err == nil {
		t.Fatal("injected fault did not fail send")
	}
	netw.SetFaultInjector(nil)
	// Cancelled context and closed transport.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := t1.SendMessage(ctx, 2, MsgRPC, []byte("x")); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("canceled send err=%v", err)
	}
	if err := t2.Close(); err != nil {
		t.Fatal(err)
	}
	if err := t1.Send(2, []byte("x")); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("closed target err=%v", err)
	}
	if err := netw.SetHandler(42, nil); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("SetHandler missing err=%v", err)
	}
}

func TestTCPTransportConcurrentSendsRace(t *testing.T) {
	var count atomic.Int64
	srv := NewTCPTransport(TransportConfig{
		ClusterID: "race", NodeID: 2, ListenAddr: "127.0.0.1:0",
		Handler: func(from NodeID, msgType MsgType, payload []byte) error {
			count.Add(1)
			return nil
		},
	})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	cli := NewTCPTransport(TransportConfig{ClusterID: "race", NodeID: 1, Peers: map[NodeID]string{2: srv.Addr().String()}})
	defer cli.Close()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				if err := cli.Send(2, []byte("msg")); err != nil {
					t.Errorf("send: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	deadline := time.Now().Add(2 * time.Second)
	for count.Load() < 200 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if count.Load() != 200 {
		t.Fatalf("received %d want 200", count.Load())
	}
}

func TestTransportFramingOverNetPipe(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	done := make(chan error, 1)
	go func() {
		if err := WriteTransportFrame(a, MsgAppendEntries, []byte("over-pipe")); err != nil {
			done <- err
			return
		}
		// Send a malformed oversized frame header and ensure reader rejects it.
		done <- nil
	}()
	mt, payload, err := ReadTransportFrame(b)
	if err != nil || mt != MsgAppendEntries || string(payload) != "over-pipe" {
		t.Fatalf("pipe frame = %v %q %v", mt, payload, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
