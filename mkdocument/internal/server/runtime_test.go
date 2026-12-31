package server

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/protocol"
)

type rtFakeEngine struct {
	handler func(ctx context.Context, sess *protocol.Session, db, cmd string, args protocol.WireDoc) (protocol.WireDoc, error)
}

func (e *rtFakeEngine) RunCommand(ctx context.Context, sess *protocol.Session, db, cmd string, args protocol.WireDoc) (protocol.WireDoc, error) {
	if e.handler != nil {
		return e.handler(ctx, sess, db, cmd, args)
	}
	raw, err := codec.EncodeBSON(core.Document{
		{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}},
		{Key: "cmd", Value: core.Value{Kind: core.KindString, Str: cmd}},
	})
	if err != nil {
		return nil, err
	}
	return protocol.WireDoc(raw), nil
}

func okWireDoc(t *testing.T, cmd string) protocol.WireDoc {
	t.Helper()
	doc := core.Document{
		{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}},
		{Key: "cmd", Value: core.Value{Kind: core.KindString, Str: cmd}},
	}
	raw, err := codec.EncodeBSON(doc)
	if err != nil {
		t.Fatal(err)
	}
	return protocol.WireDoc(raw)
}

func TestRuntimeActorPanicIsolationAndCancellation(t *testing.T) {
	engine := &rtFakeEngine{}
	engine.handler = func(ctx context.Context, sess *protocol.Session, db, cmd string, args protocol.WireDoc) (protocol.WireDoc, error) {
		switch cmd {
		case "boom":
			panic("kaboom")
		case "wait":
			<-ctx.Done()
			return nil, ctx.Err()
		default:
			return okWireDoc(t, cmd), nil
		}
	}
	rt := NewRuntime(RuntimeConfig{MaxConnections: 8, ShardCount: 2})
	rt.Engine = engine
	if err := rt.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := rt.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	}()

	// Panic in one actor request must be isolated and not kill the runtime.
	_, err := rt.RunCommand(context.Background(), nil, "app", "boom", nil)
	if !core.IsKind(err, core.KindInternal) {
		t.Fatalf("panic err = %v, want KindInternal", err)
	}
	if m := rt.Metrics(); m.ActorPanics != 1 {
		t.Fatalf("actor panics metric = %d", m.ActorPanics)
	}
	// Subsequent requests (on any shard) still work.
	reply, err := rt.RunCommand(context.Background(), nil, "app", "ok", nil)
	if err != nil {
		t.Fatalf("request after panic: %v", err)
	}
	doc, derr := codec.DecodeBSON(reply)
	if derr != nil {
		t.Fatal(derr)
	}
	v, _ := testDocGet(doc, "cmd")
	if v.Kind != core.KindString || v.Str != "ok" {
		t.Fatalf("reply cmd = %+v", v)
	}

	// Context deadline cancels an in-flight command promptly.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = rt.RunCommand(ctx, nil, "app", "wait", nil)
	if !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("canceled command err = %v, want KindTimeout", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("cancellation took too long: %s", time.Since(start))
	}
}

func TestRuntimeCommandPoolAdmissionTimeoutMetrics(t *testing.T) {
	started := make(chan struct{}, 1)
	unblock := make(chan struct{})
	engine := &rtFakeEngine{}
	engine.handler = func(ctx context.Context, sess *protocol.Session, db, cmd string, args protocol.WireDoc) (protocol.WireDoc, error) {
		if cmd == "block" {
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-unblock:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return okWireDoc(t, cmd), nil
	}
	rt := NewRuntime(RuntimeConfig{
		MaxConnections: 16,
		CommandPool:    CommandPoolConfig{MaxActive: 1, MaxWait: 30 * time.Millisecond},
	})
	rt.Engine = engine
	if err := rt.Start(); err != nil {
		t.Fatal(err)
	}
	firstDone := make(chan error, 1)
	go func() {
		_, err := rt.RunCommand(context.Background(), nil, "app", "block", nil)
		firstDone <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("blocking command never started")
	}
	start := time.Now()
	_, err := rt.RunCommand(context.Background(), nil, "app", "second", nil)
	if !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("admission timeout err = %v, want KindOverloaded", err)
	}
	if time.Since(start) < 20*time.Millisecond || time.Since(start) > time.Second {
		t.Fatalf("pool wait duration = %s, want ~30ms", time.Since(start))
	}
	st := rt.Pool().Stats()
	if st.Active != 1 || st.Timeouts != 1 || st.Acquired != 1 {
		t.Fatalf("pool stats = %+v", st)
	}
	if m := rt.Metrics(); m.CommandsTimeouts != 1 || m.CommandsActive != 1 {
		t.Fatalf("runtime metrics = %+v", m)
	}
	close(unblock)
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("first command failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("first command did not finish")
	}
	// Pool slot is released after the command completes.
	if st := rt.Pool().Stats(); st.Active != 0 {
		t.Fatalf("pool active after completion = %d", st.Active)
	}
	if err := rt.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.RunCommand(context.Background(), nil, "app", "after", nil); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("command after shutdown err = %v", err)
	}
}

func TestRuntimeGracefulShutdownDrainsAndCleansBuffers(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	engine := &rtFakeEngine{}
	engine.handler = func(ctx context.Context, sess *protocol.Session, db, cmd string, args protocol.WireDoc) (protocol.WireDoc, error) {
		if cmd == "slow" {
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
		}
		return okWireDoc(t, cmd), nil
	}
	rt := NewRuntime(RuntimeConfig{MaxConnections: 16})
	rt.Engine = engine
	if err := rt.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := rt.RunCommand(context.Background(), nil, "app", "slow", nil)
		done <- err
	}()
	<-started
	close(release)
	shutdownDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		shutdownDone <- rt.Shutdown(ctx)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("in-flight command err = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("in-flight command did not drain")
	}
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown did not complete")
	}
	if m := rt.Metrics(); m.BuffersActive != 0 {
		t.Fatalf("buffers leaked after shutdown: %+v", m)
	}
	// Idempotent shutdown.
	if err := rt.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
}

func writeMongoHello(t *testing.T, w io.Writer) {
	t.Helper()
	body, err := codec.EncodeBSON(core.Document{
		{Key: "hello", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := protocol.EncodeWire(protocol.WireMessage{
		Header: protocol.WireHeader{RequestID: 1, OpCode: protocol.OpMsg},
		Msg:    &protocol.WireMsg{Body: protocol.WireDoc(body)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(raw); err != nil {
		t.Fatal(err)
	}
}

func readMongoReply(t *testing.T, r io.Reader) core.Document {
	t.Helper()
	msg, err := protocol.ReadWire(r)
	if err != nil {
		t.Fatal(err)
	}
	var body []byte
	switch msg.Header.OpCode {
	case protocol.OpMsg:
		body = msg.Msg.Body
	case protocol.OpReply:
		body = msg.Reply.Documents[0]
	default:
		t.Fatalf("unexpected reply opcode %d", msg.Header.OpCode)
	}
	doc, err := codec.DecodeBSON(body)
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

func TestRuntimeBackpressurePausesReadsAndBuffersReused(t *testing.T) {
	rt := NewRuntime(RuntimeConfig{
		MaxConnections:        4,
		BackpressureHighWater: 2,
		BackpressureLowWater:  1,
	})
	rt.Engine = &rtFakeEngine{}
	if err := rt.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv, cli := protocol.NewPipePair()
	streamDone := make(chan error, 1)
	go func() { streamDone <- rt.HandleStream(ctx, srv) }()

	// Hold backpressure above the high-water mark: reads must pause.
	rt.Backpressure().Add(2)
	replyCh := make(chan core.Document, 1)
	go func() {
		writeMongoHello(t, cli)
		replyCh <- readMongoReply(t, cli)
	}()
	select {
	case doc := <-replyCh:
		t.Fatalf("read proceeded while backpressure paused: %v", doc)
	case <-time.After(40 * time.Millisecond):
	}
	rt.Backpressure().Done(1)
	select {
	case doc := <-replyCh:
		if okVal, found := testDocGet(doc, "ok"); !found {
			t.Fatalf("hello reply has no ok: %v", doc)
		} else if okVal.Kind == core.KindInt32 && okVal.Int32 == 0 {
			t.Fatalf("hello reply ok=0: %v", doc)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("read did not resume after backpressure drained")
	}
	_ = cli.Close()
	select {
	case <-streamDone:
	case <-time.After(2 * time.Second):
		t.Fatal("connection handler did not exit")
	}
	m := rt.Metrics()
	if m.BufferGets == 0 || m.BufferGets != m.BufferPuts || m.BuffersActive != 0 {
		t.Fatalf("buffer metrics = %+v", m)
	}
	if m.ConnectionsTotal != 1 || m.ConnectionsActive != 0 {
		t.Fatalf("connection metrics = %+v", m)
	}
	if err := rt.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeConnectionStormRespectsCapsAndCursorsCleaned(t *testing.T) {
	rt := NewRuntime(RuntimeConfig{MaxConnections: 4})
	rt.Engine = &rtFakeEngine{}
	if err := rt.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ln, err := protocol.Listen(protocol.ListenerConfig{Bind: "127.0.0.1:0", Workers: 1, MaxConnections: 4})
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- rt.ServeListener(ctx, ln) }()

	// Fill the cap with four live connections.
	var mu sync.Mutex
	var held []net.Conn
	for i := 0; i < 4; i++ {
		conn, derr := net.DialTimeout("tcp", ln.Addr().String(), 2*time.Second)
		if derr != nil {
			t.Fatalf("dial %d: %v", i, derr)
		}
		mu.Lock()
		held = append(held, conn)
		mu.Unlock()
	}
	waitFor(t, 2*time.Second, func() bool { return ln.ActiveConnections() == 4 })
	if ln.ActiveConnections() > 4 {
		t.Fatalf("active connections exceeded cap: %d", ln.ActiveConnections())
	}
	// Extra dials are rejected once the cap is full.
	var extra []net.Conn
	for i := 0; i < 8 && ln.RejectedConnections() == 0; i++ {
		conn, derr := net.DialTimeout("tcp", ln.Addr().String(), 2*time.Second)
		if derr == nil {
			extra = append(extra, conn)
			_, _ = conn.Write([]byte("x"))
		}
		waitFor(t, 300*time.Millisecond, func() bool { return ln.RejectedConnections() > 0 || ln.ActiveConnections() <= 4 })
	}
	deadline := time.Now().Add(time.Second)
	for ln.RejectedConnections() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if ln.RejectedConnections() == 0 {
		t.Fatalf("connection storm did not hit cap: active=%d accepted=%d rejected=%d",
			ln.ActiveConnections(), ln.AcceptedConnections(), ln.RejectedConnections())
	}
	if ln.ActiveConnections() > 4 {
		t.Fatalf("active connections exceeded cap during storm: %d", ln.ActiveConnections())
	}
	for _, c := range extra {
		_ = c.Close()
	}
	for _, c := range held {
		_ = c.Close()
	}
	waitFor(t, 2*time.Second, func() bool { return ln.ActiveConnections() == 0 })
	cancel()
	select {
	case <-serveDone:
	case <-time.After(2 * time.Second):
		t.Fatal("listener accept loop did not stop")
	}
	if err := rt.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Cursors opened on a connection are killed when that connection closes.
	rt2 := NewRuntime(RuntimeConfig{})
	rt2.Engine = &rtFakeEngine{}
	regCh := make(chan *protocol.CursorRegistry, 1)
	rt2.Mongo.OnSession = func(sess *protocol.Session, cursors *protocol.CursorRegistry) {
		if _, err := cursors.Open(protocol.NewSliceSource([][]byte{[]byte("doc")})); err != nil {
			t.Errorf("open cursor: %v", err)
		}
		regCh <- cursors
	}
	if err := rt2.Start(); err != nil {
		t.Fatal(err)
	}
	srv, cli := protocol.NewPipePair()
	connDone := make(chan error, 1)
	go func() { connDone <- rt2.HandleStream(context.Background(), srv) }()
	var reg *protocol.CursorRegistry
	select {
	case reg = <-regCh:
	case <-time.After(time.Second):
		t.Fatal("OnSession not called")
	}
	if reg.ActiveCount() != 1 {
		t.Fatalf("cursor not open: active=%d", reg.ActiveCount())
	}
	if rt2.Metrics().SessionsActive != 1 {
		t.Fatalf("sessions active = %d", rt2.Metrics().SessionsActive)
	}
	_ = cli.Close()
	select {
	case <-connDone:
	case <-time.After(2 * time.Second):
		t.Fatal("connection did not close")
	}
	waitFor(t, 2*time.Second, func() bool { return reg.ActiveCount() == 0 })
	if m := rt2.Metrics(); m.SessionsActive != 0 {
		t.Fatalf("session registry not cleaned: %+v", m)
	}

	// Cursors still open at shutdown are cleaned by the tracker.
	regCh2 := make(chan *protocol.CursorRegistry, 1)
	rt3 := NewRuntime(RuntimeConfig{})
	rt3.Engine = &rtFakeEngine{}
	rt3.Mongo.OnSession = func(sess *protocol.Session, cursors *protocol.CursorRegistry) {
		_, _ = cursors.Open(protocol.NewSliceSource([][]byte{[]byte("doc")}))
		regCh2 <- cursors
	}
	if err := rt3.Start(); err != nil {
		t.Fatal(err)
	}
	srv3, cli3 := protocol.NewPipePair()
	done3 := make(chan error, 1)
	go func() { done3 <- rt3.HandleStream(context.Background(), srv3) }()
	var reg3 *protocol.CursorRegistry
	select {
	case reg3 = <-regCh2:
	case <-time.After(time.Second):
		t.Fatal("OnSession not called (shutdown test)")
	}
	if err := rt3.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Second, func() bool { return reg3.ActiveCount() == 0 })
	if m := rt3.Metrics(); m.CursorsCleaned == 0 {
		t.Fatalf("cursors cleaned metric = %d", m.CursorsCleaned)
	}
	_ = cli3.Close()
	<-done3
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func testDocGet(doc core.Document, key string) (core.Value, bool) {
	for _, f := range doc {
		if f.Key == key {
			return f.Value, true
		}
	}
	return core.Value{}, false
}

var _ = errors.New
var _ = atomic.Int64{}
var _ = sync.Mutex{}
