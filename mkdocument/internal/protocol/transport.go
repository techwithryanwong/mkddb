package protocol

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Network transport: listeners, accept loops, per-connection state, TLS hooks.
//
// Performance model (D12, Go): one accept loop per configured worker, optional
// SO_REUSEPORT so each worker has its own listener, goroutine-per-connection
// with pooled buffers, connection limits, idle timeouts and graceful shutdown.

// ListenerConfig configures a listener.
type ListenerConfig struct {
	Bind           string
	Workers        int
	MaxConnections int
	TLS            bool
	// TLSConfig is the TLS hook applied to accepted connections (built by
	// internal/security in M12). Required when TLS is true.
	TLSConfig *tls.Config
	// Network is "", "tcp" or "unix" (auto-detected from Bind when empty).
	Network string
	// IdleTimeout closes idle connections after this duration (0 disables).
	IdleTimeout time.Duration
	// ReusePort disables/enables SO_REUSEPORT when Workers > 1; nil means on.
	DisableReusePort bool
}

// DefaultListenerConfig returns defaults.
func DefaultListenerConfig() ListenerConfig {
	return ListenerConfig{Bind: "127.0.0.1:27017", Workers: 1, MaxConnections: 1024}
}

// Stream is an abstract byte stream (TCP/Unix/TLS/in-memory test stream).
type Stream interface {
	Read(p []byte) (int, error)
	Write(p []byte) (int, error)
	Close() error
}

// StreamHandler handles one accepted connection. Returning closes the stream.
type StreamHandler func(ctx context.Context, stream Stream) error

// Listener owns one or more bound network listeners and tracks active
// connections.
type Listener struct {
	cfg       ListenerConfig
	listeners []net.Listener
	unixPath  string

	mu        sync.Mutex
	active    map[net.Conn]struct{}
	closed    bool
	closing   atomic.Bool
	acceptErr error
	started   bool

	acceptWG  sync.WaitGroup
	handlerWG sync.WaitGroup
	limitCh   chan struct{}
	ctx       context.Context
	cancel    context.CancelFunc

	bufPool sync.Pool

	readBytes  atomic.Int64
	writeBytes atomic.Int64
	accepted   atomic.Int64
	activeCnt  atomic.Int64
	rejected   atomic.Int64

	fatalMu sync.Mutex
	fatal   error
}

// Listen binds the configured address(es) and returns a ready Listener. Call
// AcceptLoop (or Serve) to accept connections.
func Listen(cfg ListenerConfig) (*Listener, error) {
	if cfg.Workers <= 0 {
		cfg.Workers = 1
	}
	if cfg.MaxConnections <= 0 {
		cfg.MaxConnections = 1024
	}
	if cfg.Bind == "" {
		cfg.Bind = "127.0.0.1:27017"
	}
	if cfg.TLS && cfg.TLSConfig == nil {
		return nil, core.Newf(core.KindValidation, "TLS listener requires TLSConfig")
	}
	network := strings.ToLower(cfg.Network)
	bind := cfg.Bind
	if network == "" {
		switch {
		case strings.HasPrefix(bind, "unix:"):
			network = "unix"
			bind = strings.TrimPrefix(bind, "unix:")
		case strings.HasPrefix(bind, "/") || strings.HasPrefix(bind, "./"):
			network = "unix"
		default:
			network = "tcp"
		}
	} else if network == "unix" && strings.HasPrefix(bind, "unix:") {
		bind = strings.TrimPrefix(bind, "unix:")
	}
	ctx, cancel := context.WithCancel(context.Background())
	l := &Listener{
		cfg:     cfg,
		active:  make(map[net.Conn]struct{}),
		limitCh: make(chan struct{}, cfg.MaxConnections),
		ctx:     ctx,
		cancel:  cancel,
	}
	l.bufPool.New = func() any { b := make([]byte, 32*1024); return &b }
	if network == "unix" {
		if fi, err := os.Stat(bind); err == nil {
			if fi.Mode()&os.ModeSocket != 0 {
				_ = os.Remove(bind)
			} else {
				cancel()
				return nil, core.Newf(core.KindValidation, "unix socket path %q already exists and is not a socket", bind)
			}
		}
		ln, err := net.Listen("unix", bind)
		if err != nil {
			cancel()
			return nil, core.Wrap(core.KindIO, err, "listen unix %s", bind)
		}
		l.listeners = []net.Listener{ln}
		l.unixPath = bind
		return l, nil
	}

	// TCP: optionally bind one listener per worker with SO_REUSEPORT.
	useReuse := !cfg.DisableReusePort && supportsReusePort()
	makeLC := func() net.ListenConfig {
		lc := net.ListenConfig{}
		if useReuse {
			lc.Control = reusePortControl
		}
		return lc
	}
	lc := makeLC()
	first, err := lc.Listen(context.Background(), "tcp", bind)
	if err != nil {
		cancel()
		return nil, core.Wrap(core.KindIO, err, "listen tcp %s", bind)
	}
	l.listeners = append(l.listeners, first)
	if cfg.Workers > 1 && useReuse {
		addr := first.Addr().String()
		for i := 1; i < cfg.Workers; i++ {
			lc2 := makeLC()
			ln, err := lc2.Listen(context.Background(), "tcp", addr)
			if err != nil {
				// Fall back to sharing the already-bound listener.
				break
			}
			l.listeners = append(l.listeners, ln)
		}
	}
	return l, nil
}

// Addr returns the first listener address (nil if none).
func (l *Listener) Addr() net.Addr {
	if l == nil || len(l.listeners) == 0 {
		return nil
	}
	return l.listeners[0].Addr()
}

// Addrs returns all bound listener addresses.
func (l *Listener) Addrs() []net.Addr {
	if l == nil {
		return nil
	}
	out := make([]net.Addr, len(l.listeners))
	for i, ln := range l.listeners {
		out[i] = ln.Addr()
	}
	return out
}

// Config returns the effective listener configuration.
func (l *Listener) Config() ListenerConfig { return l.cfg }

// AcceptLoop accepts connections and dispatches each to handler until ctx is
// cancelled or the listener is closed. It waits for the accept goroutines but
// not for active handlers; use Shutdown for graceful handler draining.
func (l *Listener) AcceptLoop(ctx context.Context, handler StreamHandler) error {
	if l == nil {
		return core.Newf(core.KindValidation, "nil listener")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	l.mu.Lock()
	if l.started {
		l.mu.Unlock()
		return core.Newf(core.KindInternal, "listener AcceptLoop already started")
	}
	l.started = true
	l.mu.Unlock()

	stopDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			l.stopAccept()
		case <-stopDone:
		}
	}()
	defer close(stopDone)

	workers := l.cfg.Workers
	if workers < 1 {
		workers = 1
	}
	if workers < len(l.listeners) {
		workers = len(l.listeners)
	}
	for i := 0; i < workers; i++ {
		ln := l.listeners[i%len(l.listeners)]
		l.acceptWG.Add(1)
		go func(ln net.Listener) {
			defer l.acceptWG.Done()
			l.acceptOn(ln, handler)
		}(ln)
	}
	l.acceptWG.Wait()
	l.fatalMu.Lock()
	err := l.fatal
	l.fatalMu.Unlock()
	if l.closing.Load() || ctx.Err() != nil {
		return nil
	}
	return err
}

// Serve is an alias for AcceptLoop.
func (l *Listener) Serve(ctx context.Context, handler StreamHandler) error {
	return l.AcceptLoop(ctx, handler)
}

func (l *Listener) setFatal(err error) {
	l.fatalMu.Lock()
	if l.fatal == nil {
		l.fatal = err
	}
	l.fatalMu.Unlock()
}

func (l *Listener) acceptOn(ln net.Listener, handler StreamHandler) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			if l.closing.Load() {
				return
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			if errors.Is(err, net.ErrClosed) || errors.Is(err, syscall.EINVAL) {
				return
			}
			if !l.closing.Load() {
				l.setFatal(core.Wrap(core.KindIO, err, "accept failed"))
			}
			return
		}
		select {
		case l.limitCh <- struct{}{}:
		default:
			l.rejected.Add(1)
			_ = conn.Close()
			continue
		}
		if l.closing.Load() {
			<-l.limitCh
			_ = conn.Close()
			return
		}
		l.accepted.Add(1)
		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			<-l.limitCh
			_ = conn.Close()
			return
		}
		l.active[conn] = struct{}{}
		l.mu.Unlock()
		l.activeCnt.Add(1)
		l.handlerWG.Add(1)
		go l.handleConn(conn, handler)
	}
}

type trackedStream struct {
	conn   net.Conn
	l      *Listener
	idle   time.Duration
	buf    *[]byte
	closed atomic.Bool
}

func (s *trackedStream) Read(p []byte) (int, error) {
	if s.idle > 0 {
		_ = s.conn.SetReadDeadline(time.Now().Add(s.idle))
	}
	n, err := s.conn.Read(p)
	if n > 0 {
		s.l.readBytes.Add(int64(n))
	}
	if err != nil && isTimeout(err) {
		return n, core.Wrap(core.KindTimeout, err, "connection idle timeout")
	}
	return n, err
}

func (s *trackedStream) Write(p []byte) (int, error) {
	if s.idle > 0 {
		_ = s.conn.SetWriteDeadline(time.Now().Add(s.idle))
	}
	n, err := s.conn.Write(p)
	if n > 0 {
		s.l.writeBytes.Add(int64(n))
	}
	if err != nil && isTimeout(err) {
		return n, core.Wrap(core.KindTimeout, err, "connection write timeout")
	}
	return n, err
}

func (s *trackedStream) Close() error {
	if s.closed.Swap(true) {
		return nil
	}
	if s.buf != nil {
		s.l.bufPool.Put(s.buf)
		s.buf = nil
	}
	return s.conn.Close()
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func (l *Listener) handleConn(conn net.Conn, handler StreamHandler) {
	defer func() {
		l.handlerWG.Done()
		_ = conn.Close()
		l.mu.Lock()
		delete(l.active, conn)
		l.mu.Unlock()
		l.activeCnt.Add(-1)
		<-l.limitCh
	}()
	if l.cfg.IdleTimeout > 0 {
		_ = conn.SetDeadline(time.Now().Add(l.cfg.IdleTimeout))
	}
	streamConn := conn
	if l.cfg.TLSConfig != nil {
		streamConn = tls.Server(conn, l.cfg.TLSConfig)
	}
	buf := l.bufPool.Get().(*[]byte)
	ts := &trackedStream{conn: streamConn, l: l, idle: l.cfg.IdleTimeout, buf: buf}
	if handler != nil {
		_ = handler(l.ctx, ts)
	}
	_ = ts.Close()
}

// stopAccept closes listeners and marks the listener closing.
func (l *Listener) stopAccept() {
	if l.closing.Swap(true) {
		return
	}
	l.mu.Lock()
	l.closed = true
	listeners := append([]net.Listener(nil), l.listeners...)
	l.mu.Unlock()
	for _, ln := range listeners {
		_ = ln.Close()
	}
	if l.unixPath != "" {
		_ = os.Remove(l.unixPath)
	}
}

// Shutdown stops accepting new connections and waits for active handlers to
// finish, or force-closes connections when ctx expires.
func (l *Listener) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	l.stopAccept()
	done := make(chan struct{})
	go func() {
		l.handlerWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		l.cancel()
		return nil
	case <-ctx.Done():
		l.cancel()
		l.closeActive()
		// Do not block past the caller's deadline on handlers that ignore
		// connection close; they will observe cancellation/closed streams.
		return ctx.Err()
	}
}

func (l *Listener) closeActive() {
	l.mu.Lock()
	conns := make([]net.Conn, 0, len(l.active))
	for c := range l.active {
		conns = append(conns, c)
	}
	l.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

// Close immediately stops accepting and closes active connections.
func (l *Listener) Close() error {
	l.cancel()
	l.stopAccept()
	l.closeActive()
	l.handlerWG.Wait()
	return nil
}

// UsedBytes returns total bytes read from and written to accepted connections.
func (l *Listener) UsedBytes() (read, written int64) {
	return l.readBytes.Load(), l.writeBytes.Load()
}

// ReadBytes returns total bytes read.
func (l *Listener) ReadBytes() int64 { return l.readBytes.Load() }

// WriteBytes returns total bytes written.
func (l *Listener) WriteBytes() int64 { return l.writeBytes.Load() }

// AcceptedConnections returns the number of accepted connections.
func (l *Listener) AcceptedConnections() int64 { return l.accepted.Load() }

// RejectedConnections returns the number of connections rejected due to the
// MaxConnections cap.
func (l *Listener) RejectedConnections() int64 { return l.rejected.Load() }

// ActiveConnections returns the number of currently active connections.
func (l *Listener) ActiveConnections() int64 { return l.activeCnt.Load() }

// GetBuffer returns a pooled 32 KiB buffer for protocol framing.
func (l *Listener) GetBuffer() []byte {
	p := l.bufPool.Get().(*[]byte)
	return (*p)[:0]
}

// PutBuffer returns a buffer obtained from GetBuffer to the pool.
func (l *Listener) PutBuffer(b []byte) {
	if cap(b) < 32*1024 {
		return
	}
	b = b[:32*1024]
	l.bufPool.Put(&b)
}

// NewPipePair returns two connected in-memory Stream endpoints (net.Pipe) for
// tests and the in-memory transport test harness.
func NewPipePair() (Stream, Stream) {
	a, b := net.Pipe()
	return a, b
}

// PipeStreams is an alias for NewPipePair.
func PipeStreams() (Stream, Stream) { return NewPipePair() }

// StreamFromConn adapts a net.Conn to Stream (identity, provided for clarity).
func StreamFromConn(c net.Conn) Stream { return c }

// Ensure io is referenced for callers expecting stream EOF semantics.
var _ = io.EOF
