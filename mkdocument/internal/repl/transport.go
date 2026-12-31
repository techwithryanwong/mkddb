package repl

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Raft transport: framed binary RPCs over TCP (+TLS hook), connection pooling
// per peer, backpressure, timeouts, reconnect/backoff, handshake with cluster
// and node ids, fault-injection hooks, metrics and an in-memory transport for
// simulation tests (task M8-03).
//
// Frame layout: | len:u32 | version:u16 | msg_type:u8 | payload[len] |
// len is the payload length in bytes; all integers are little-endian.

const (
	TransportVersion    uint16 = 1
	TransportHeaderSize        = 4 + 2 + 1
	// MaxTransportPayload bounds one frame payload (checked before allocation).
	MaxTransportPayload = 16 << 20
)

// MsgType is the framed Raft RPC message type.
type MsgType uint8

const (
	MsgRPC MsgType = iota
	MsgHandshake
	MsgAppendEntries
	MsgAppendEntriesReply
	MsgRequestVote
	MsgRequestVoteReply
	MsgInstallSnapshot
	MsgInstallSnapshotReply
)

// Fault hook operation names.
const (
	FaultBeforeDial  = "before_dial"
	FaultAfterDial   = "after_dial"
	FaultBeforeWrite = "before_write"
	FaultAfterWrite  = "after_write"
	FaultBeforeRead  = "before_read"
	FaultAfterRead   = "after_read"
)

// FaultInjector can fail transport operations in tests.
type FaultInjector func(op string, peer NodeID) error

// MessageHandler receives inbound frames. Returning an error increments the
// handler-error metric but does not tear down the connection.
type MessageHandler func(from NodeID, msgType MsgType, payload []byte) error

// EncodeTransportFrame encodes one frame.
func EncodeTransportFrame(msgType MsgType, payload []byte) ([]byte, error) {
	if len(payload) > MaxTransportPayload {
		return nil, core.Newf(core.KindValidation, "transport payload %d exceeds max %d", len(payload), MaxTransportPayload)
	}
	out := make([]byte, TransportHeaderSize+len(payload))
	binary.LittleEndian.PutUint32(out[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint16(out[4:6], TransportVersion)
	out[6] = byte(msgType)
	copy(out[TransportHeaderSize:], payload)
	return out, nil
}

// DecodeTransportFrame decodes one complete frame from b.
func DecodeTransportFrame(b []byte) (MsgType, []byte, error) {
	if len(b) < TransportHeaderSize {
		return 0, nil, core.Newf(core.KindCorrupt, "transport frame truncated: %d < %d", len(b), TransportHeaderSize)
	}
	plen := binary.LittleEndian.Uint32(b[0:4])
	if plen > MaxTransportPayload {
		return 0, nil, core.Newf(core.KindCorrupt, "transport frame length %d exceeds max %d", plen, MaxTransportPayload)
	}
	version := binary.LittleEndian.Uint16(b[4:6])
	if version != TransportVersion {
		return 0, nil, core.Newf(core.KindCorrupt, "unsupported transport version %d", version)
	}
	total := TransportHeaderSize + int(plen)
	if len(b) < total {
		return 0, nil, core.Newf(core.KindCorrupt, "transport frame truncated: need %d have %d", total, len(b))
	}
	payload := make([]byte, plen)
	copy(payload, b[TransportHeaderSize:total])
	return MsgType(b[6]), payload, nil
}

// WriteTransportFrame writes one framed message.
func WriteTransportFrame(w io.Writer, msgType MsgType, payload []byte) error {
	frame, err := EncodeTransportFrame(msgType, payload)
	if err != nil {
		return err
	}
	n, err := w.Write(frame)
	if err != nil {
		return core.Wrap(core.KindIO, err, "write transport frame")
	}
	if n != len(frame) {
		return core.Newf(core.KindIO, "short write: %d of %d bytes", n, len(frame))
	}
	return nil
}

// ReadTransportFrame reads one framed message from r, rejecting oversized
// frames before allocating the payload buffer.
func ReadTransportFrame(r io.Reader) (MsgType, []byte, error) {
	var hdr [TransportHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	plen := binary.LittleEndian.Uint32(hdr[0:4])
	if plen > MaxTransportPayload {
		return 0, nil, core.Newf(core.KindCorrupt, "transport frame length %d exceeds max %d", plen, MaxTransportPayload)
	}
	version := binary.LittleEndian.Uint16(hdr[4:6])
	if version != TransportVersion {
		return 0, nil, core.Newf(core.KindCorrupt, "unsupported transport version %d", version)
	}
	if plen == 0 {
		return MsgType(hdr[6]), nil, nil
	}
	payload := make([]byte, plen)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	return MsgType(hdr[6]), payload, nil
}

// EncodeHandshake encodes cluster id + node id for the handshake frame.
func EncodeHandshake(clusterID string, nodeID NodeID) []byte {
	out := make([]byte, 2+len(clusterID)+8)
	binary.LittleEndian.PutUint16(out[0:2], uint16(len(clusterID)))
	copy(out[2:2+len(clusterID)], clusterID)
	binary.LittleEndian.PutUint64(out[2+len(clusterID):], uint64(nodeID))
	return out
}

// DecodeHandshake decodes the handshake payload.
func DecodeHandshake(payload []byte) (clusterID string, nodeID NodeID, err error) {
	if len(payload) < 10 {
		return "", 0, core.Newf(core.KindCorrupt, "handshake payload too short")
	}
	clen := int(binary.LittleEndian.Uint16(payload[0:2]))
	if 2+clen+8 != len(payload) {
		return "", 0, core.Newf(core.KindCorrupt, "invalid handshake cluster id length")
	}
	return string(payload[2 : 2+clen]), NodeID(binary.LittleEndian.Uint64(payload[2+clen:])), nil
}

// TransportConfig configures a TCPTransport.
type TransportConfig struct {
	ClusterID  string
	NodeID     NodeID
	ListenAddr string
	TLSConfig  *tls.Config
	// Peers maps peer node ids to dial addresses.
	Peers   map[NodeID]string
	Handler MessageHandler

	DialTimeout      time.Duration
	WriteTimeout     time.Duration
	ReadTimeout      time.Duration
	HandshakeTimeout time.Duration

	ReconnectBackoff    time.Duration
	MaxReconnectBackoff time.Duration
	MaxInFlight         int

	FaultInjector FaultInjector
}

func (c TransportConfig) withDefaults() TransportConfig {
	if c.DialTimeout <= 0 {
		c.DialTimeout = 500 * time.Millisecond
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = 2 * time.Second
	}
	if c.HandshakeTimeout <= 0 {
		c.HandshakeTimeout = time.Second
	}
	if c.ReconnectBackoff <= 0 {
		c.ReconnectBackoff = 25 * time.Millisecond
	}
	if c.MaxReconnectBackoff <= 0 {
		c.MaxReconnectBackoff = time.Second
	}
	if c.MaxInFlight <= 0 {
		c.MaxInFlight = 128
	}
	return c
}

// TransportMetrics is a snapshot of transport counters.
type TransportMetrics struct {
	Sent          uint64
	Received      uint64
	SentBytes     uint64
	ReceivedBytes uint64
	DialErrors    uint64
	Reconnects    uint64
	HandlerErrors uint64
	Faults        uint64
	ActivePeers   int
}

type backoffState struct {
	nextDialAt time.Time
	backoff    time.Duration
}

type peerConn struct {
	nodeID   NodeID
	conn     net.Conn
	writeMu  sync.Mutex
	inflight chan struct{}
}

// TCPTransport is a TCP/TLS Raft transport with per-peer pooling.
type TCPTransport struct {
	cfg TransportConfig

	mu       sync.Mutex
	listener net.Listener
	peers    map[NodeID]string
	conns    map[NodeID]*peerConn
	backoff  map[NodeID]*backoffState
	dialMu   map[NodeID]*sync.Mutex
	closed   bool
	acceptWG sync.WaitGroup
	readWG   sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc

	sent          atomic.Uint64
	received      atomic.Uint64
	sentBytes     atomic.Uint64
	receivedBytes atomic.Uint64
	dialErrors    atomic.Uint64
	reconnects    atomic.Uint64
	handlerErrors atomic.Uint64
	faults        atomic.Uint64
}

// NewTCPTransport creates a transport; call Start to bind the listener.
func NewTCPTransport(cfg TransportConfig) *TCPTransport {
	cfg = cfg.withDefaults()
	peers := make(map[NodeID]string, len(cfg.Peers))
	for k, v := range cfg.Peers {
		peers[k] = v
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &TCPTransport{
		cfg:     cfg,
		peers:   peers,
		conns:   make(map[NodeID]*peerConn),
		backoff: make(map[NodeID]*backoffState),
		dialMu:  make(map[NodeID]*sync.Mutex),
		ctx:     ctx,
		cancel:  cancel,
	}
}

// AddPeer registers/updates a peer address.
func (t *TCPTransport) AddPeer(id NodeID, addr string) {
	t.mu.Lock()
	t.peers[id] = addr
	t.mu.Unlock()
}

// Start binds ListenAddr (if non-empty) and starts the accept loop.
func (t *TCPTransport) Start() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return core.Newf(core.KindIO, "transport is closed")
	}
	if t.listener != nil {
		t.mu.Unlock()
		return nil
	}
	t.mu.Unlock()
	if t.cfg.ListenAddr == "" {
		return nil
	}
	var ln net.Listener
	var err error
	if strings.HasPrefix(t.cfg.ListenAddr, "unix:") {
		path := strings.TrimPrefix(t.cfg.ListenAddr, "unix:")
		ln, err = net.Listen("unix", path)
	} else {
		ln, err = net.Listen("tcp", t.cfg.ListenAddr)
	}
	if err != nil {
		return core.Wrap(core.KindIO, err, "listen %s", t.cfg.ListenAddr)
	}
	t.mu.Lock()
	t.listener = ln
	t.mu.Unlock()
	t.acceptWG.Add(1)
	go func() {
		defer t.acceptWG.Done()
		t.acceptLoop(ln)
	}()
	return nil
}

// Addr returns the bound listener address, if any.
func (t *TCPTransport) Addr() net.Addr {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.listener == nil {
		return nil
	}
	return t.listener.Addr()
}

func (t *TCPTransport) checkFault(op string, peer NodeID) error {
	if t.cfg.FaultInjector == nil {
		return nil
	}
	if err := t.cfg.FaultInjector(op, peer); err != nil {
		t.faults.Add(1)
		return core.Wrap(core.KindIO, err, "fault injected at %s", op)
	}
	return nil
}

func (t *TCPTransport) acceptLoop(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			t.mu.Lock()
			closed := t.closed
			t.mu.Unlock()
			if closed || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		t.acceptWG.Add(1)
		go func() {
			defer t.acceptWG.Done()
			t.handleAccepted(conn)
		}()
	}
}

func (t *TCPTransport) handleAccepted(raw net.Conn) {
	conn := raw
	if t.cfg.TLSConfig != nil {
		tc := tls.Server(raw, t.cfg.TLSConfig)
		conn = tc
	}
	if t.cfg.HandshakeTimeout > 0 {
		_ = conn.SetDeadline(time.Now().Add(t.cfg.HandshakeTimeout))
	}
	msgType, payload, err := ReadTransportFrame(conn)
	if err != nil {
		_ = conn.Close()
		return
	}
	if msgType != MsgHandshake {
		_ = conn.Close()
		return
	}
	cluster, nodeID, err := DecodeHandshake(payload)
	if err != nil || cluster != t.cfg.ClusterID {
		_ = conn.Close()
		return
	}
	_ = conn.SetDeadline(time.Time{})
	pc := &peerConn{nodeID: nodeID, conn: conn, inflight: make(chan struct{}, t.cfg.MaxInFlight)}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		_ = conn.Close()
		return
	}
	// Register an inbound connection for replies when we have no outbound one.
	if _, exists := t.conns[nodeID]; !exists {
		t.conns[nodeID] = pc
	}
	t.mu.Unlock()
	t.readWG.Add(1)
	go func() {
		defer t.readWG.Done()
		t.readLoop(pc)
	}()
}

func (t *TCPTransport) getDialLock(id NodeID) *sync.Mutex {
	t.mu.Lock()
	defer t.mu.Unlock()
	m := t.dialMu[id]
	if m == nil {
		m = &sync.Mutex{}
		t.dialMu[id] = m
	}
	return m
}

func (t *TCPTransport) dialPeer(id NodeID, addr string) (*peerConn, error) {
	dl := t.getDialLock(id)
	dl.Lock()
	defer dl.Unlock()
	t.mu.Lock()
	if pc, ok := t.conns[id]; ok {
		t.mu.Unlock()
		return pc, nil
	}
	if t.closed {
		t.mu.Unlock()
		return nil, core.Newf(core.KindIO, "transport is closed")
	}
	if addr == "" {
		addr = t.peers[id]
	}
	t.mu.Unlock()
	if addr == "" {
		return nil, core.Newf(core.KindNotFound, "unknown peer %d", uint64(id))
	}
	if err := t.checkFault(FaultBeforeDial, id); err != nil {
		return nil, err
	}
	dialer := &net.Dialer{Timeout: t.cfg.DialTimeout}
	network := "tcp"
	dialAddr := addr
	if strings.HasPrefix(addr, "unix:") {
		network = "unix"
		dialAddr = strings.TrimPrefix(addr, "unix:")
	}
	raw, err := dialer.DialContext(t.ctx, network, dialAddr)
	if err != nil {
		t.dialErrors.Add(1)
		return nil, core.Wrap(core.KindIO, err, "dial peer %d at %s", uint64(id), addr)
	}
	conn := raw
	if t.cfg.TLSConfig != nil {
		cfg := t.cfg.TLSConfig.Clone()
		if cfg.ServerName == "" && network == "tcp" {
			if host, _, err := net.SplitHostPort(dialAddr); err == nil {
				cfg.ServerName = host
			}
		}
		tc := tls.Client(raw, cfg)
		if t.cfg.HandshakeTimeout > 0 {
			_ = tc.SetDeadline(time.Now().Add(t.cfg.HandshakeTimeout))
		}
		if err := tc.Handshake(); err != nil {
			_ = raw.Close()
			t.dialErrors.Add(1)
			return nil, core.Wrap(core.KindIO, err, "TLS handshake with peer %d", uint64(id))
		}
		_ = tc.SetDeadline(time.Time{})
		conn = tc
	}
	if err := t.checkFault(FaultAfterDial, id); err != nil {
		_ = conn.Close()
		return nil, err
	}
	// Handshake frame.
	hs := EncodeHandshake(t.cfg.ClusterID, t.cfg.NodeID)
	if err := t.checkFault(FaultBeforeWrite, id); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if t.cfg.WriteTimeout > 0 {
		_ = conn.SetWriteDeadline(time.Now().Add(t.cfg.WriteTimeout))
	}
	if err := WriteTransportFrame(conn, MsgHandshake, hs); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if t.cfg.WriteTimeout > 0 {
		_ = conn.SetWriteDeadline(time.Time{})
	}
	if err := t.checkFault(FaultAfterWrite, id); err != nil {
		_ = conn.Close()
		return nil, err
	}
	pc := &peerConn{nodeID: id, conn: conn, inflight: make(chan struct{}, t.cfg.MaxInFlight)}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		_ = conn.Close()
		return nil, core.Newf(core.KindIO, "transport is closed")
	}
	if existing, ok := t.conns[id]; ok {
		t.mu.Unlock()
		_ = conn.Close()
		return existing, nil
	}
	t.conns[id] = pc
	if bs := t.backoff[id]; bs != nil && bs.backoff > 0 {
		bs.backoff = 0
		bs.nextDialAt = time.Time{}
	}
	t.mu.Unlock()
	t.readWG.Add(1)
	go func() {
		defer t.readWG.Done()
		t.readLoop(pc)
	}()
	return pc, nil
}

func (t *TCPTransport) readLoop(pc *peerConn) {
	defer func() {
		_ = pc.conn.Close()
		t.mu.Lock()
		if t.conns[pc.nodeID] == pc {
			delete(t.conns, pc.nodeID)
		}
		t.mu.Unlock()
	}()
	for {
		if err := t.checkFault(FaultBeforeRead, pc.nodeID); err != nil {
			return
		}
		if t.cfg.ReadTimeout > 0 {
			_ = pc.conn.SetReadDeadline(time.Now().Add(t.cfg.ReadTimeout))
		}
		msgType, payload, err := ReadTransportFrame(pc.conn)
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				// Idle connections time out and are re-established on demand.
				continue
			}
			return
		}
		if t.cfg.ReadTimeout > 0 {
			_ = pc.conn.SetReadDeadline(time.Time{})
		}
		if err := t.checkFault(FaultAfterRead, pc.nodeID); err != nil {
			return
		}
		if msgType == MsgHandshake {
			continue
		}
		t.received.Add(1)
		t.receivedBytes.Add(uint64(len(payload)))
		if t.cfg.Handler != nil {
			if err := t.cfg.Handler(pc.nodeID, msgType, payload); err != nil {
				t.handlerErrors.Add(1)
			}
		}
	}
}

func (t *TCPTransport) ensureConn(ctx context.Context, to NodeID) (*peerConn, error) {
	for {
		t.mu.Lock()
		if t.closed {
			t.mu.Unlock()
			return nil, core.Newf(core.KindIO, "transport is closed")
		}
		if pc, ok := t.conns[to]; ok {
			t.mu.Unlock()
			return pc, nil
		}
		addr := t.peers[to]
		if addr == "" {
			t.mu.Unlock()
			return nil, core.Newf(core.KindNotFound, "unknown peer %d", uint64(to))
		}
		bs := t.backoff[to]
		if bs == nil {
			bs = &backoffState{}
			t.backoff[to] = bs
		}
		now := time.Now()
		if !bs.nextDialAt.IsZero() && now.Before(bs.nextDialAt) {
			wait := bs.nextDialAt.Sub(now)
			t.mu.Unlock()
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, core.Wrap(core.KindTimeout, ctx.Err(), "waiting to reconnect peer %d", uint64(to))
			case <-timer.C:
				continue
			}
		}
		t.mu.Unlock()
		pc, err := t.dialPeer(to, addr)
		if err != nil {
			t.mu.Lock()
			bs := t.backoff[to]
			if bs == nil {
				bs = &backoffState{}
				t.backoff[to] = bs
			}
			if bs.backoff <= 0 {
				bs.backoff = t.cfg.ReconnectBackoff
			} else {
				bs.backoff *= 2
				if bs.backoff > t.cfg.MaxReconnectBackoff {
					bs.backoff = t.cfg.MaxReconnectBackoff
				}
			}
			bs.nextDialAt = time.Now().Add(bs.backoff)
			t.reconnects.Add(1)
			t.mu.Unlock()
			return nil, err
		}
		return pc, nil
	}
}

// Send sends a generic RPC message to a peer.
func (t *TCPTransport) Send(to NodeID, message []byte) error {
	return t.SendMessage(context.Background(), to, MsgRPC, message)
}

// SendMessage sends a typed framed message to a peer, enforcing in-flight
// backpressure and timeouts.
func (t *TCPTransport) SendMessage(ctx context.Context, to NodeID, msgType MsgType, payload []byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, t.cfg.DialTimeout+t.cfg.WriteTimeout)
		defer cancel()
	}
	frame, err := EncodeTransportFrame(msgType, payload)
	if err != nil {
		return err
	}
	for attempt := 0; attempt < 2; attempt++ {
		pc, err := t.ensureConn(ctx, to)
		if err != nil {
			return err
		}
		select {
		case pc.inflight <- struct{}{}:
		case <-ctx.Done():
			return core.Wrap(core.KindTimeout, ctx.Err(), "transport send canceled")
		}
		if err := t.checkFault(FaultBeforeWrite, to); err != nil {
			<-pc.inflight
			return err
		}
		pc.writeMu.Lock()
		if t.cfg.WriteTimeout > 0 {
			_ = pc.conn.SetWriteDeadline(time.Now().Add(t.cfg.WriteTimeout))
		}
		n, werr := pc.conn.Write(frame)
		if t.cfg.WriteTimeout > 0 {
			_ = pc.conn.SetWriteDeadline(time.Time{})
		}
		pc.writeMu.Unlock()
		if werr != nil || n != len(frame) {
			t.mu.Lock()
			if t.conns[to] == pc {
				delete(t.conns, to)
			}
			if bs := t.backoff[to]; bs == nil {
				t.backoff[to] = &backoffState{backoff: t.cfg.ReconnectBackoff, nextDialAt: time.Now().Add(t.cfg.ReconnectBackoff)}
			} else {
				bs.nextDialAt = time.Now().Add(t.cfg.ReconnectBackoff)
				if bs.backoff <= 0 {
					bs.backoff = t.cfg.ReconnectBackoff
				}
			}
			t.mu.Unlock()
			_ = pc.conn.Close()
			<-pc.inflight
			if werr == nil {
				werr = io.ErrShortWrite
			}
			// A pooled connection may have been closed concurrently by its
			// reader; retry once on a fresh connection before surfacing error.
			if attempt == 0 && ctx.Err() == nil {
				continue
			}
			return core.Wrap(core.KindIO, werr, "send to peer %d", uint64(to))
		}
		<-pc.inflight
		if err := t.checkFault(FaultAfterWrite, to); err != nil {
			return err
		}
		t.sent.Add(1)
		t.sentBytes.Add(uint64(len(frame)))
		return nil
	}
	return core.Newf(core.KindIO, "send to peer %d failed", uint64(to))
}

// Metrics returns a snapshot of transport metrics.
func (t *TCPTransport) Metrics() TransportMetrics {
	t.mu.Lock()
	peers := len(t.conns)
	t.mu.Unlock()
	return TransportMetrics{
		Sent:          t.sent.Load(),
		Received:      t.received.Load(),
		SentBytes:     t.sentBytes.Load(),
		ReceivedBytes: t.receivedBytes.Load(),
		DialErrors:    t.dialErrors.Load(),
		Reconnects:    t.reconnects.Load(),
		HandlerErrors: t.handlerErrors.Load(),
		Faults:        t.faults.Load(),
		ActivePeers:   peers,
	}
}

// Close stops the accept loop and closes all peer connections.
func (t *TCPTransport) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	ln := t.listener
	conns := make([]*peerConn, 0, len(t.conns))
	for _, pc := range t.conns {
		conns = append(conns, pc)
	}
	t.conns = make(map[NodeID]*peerConn)
	t.mu.Unlock()
	t.cancel()
	if ln != nil {
		_ = ln.Close()
	}
	for _, pc := range conns {
		_ = pc.conn.Close()
	}
	t.acceptWG.Wait()
	t.readWG.Wait()
	return nil
}

// InMemoryNetwork simulates a cluster network for Raft transport tests.
type InMemoryNetwork struct {
	mu      sync.Mutex
	nodes   map[NodeID]*InMemoryTransport
	fault   FaultInjector
	sent    atomic.Uint64
	recv    atomic.Uint64
	metrics bool
}

// NewInMemoryNetwork creates an empty simulated network.
func NewInMemoryNetwork() *InMemoryNetwork {
	return &InMemoryNetwork{nodes: make(map[NodeID]*InMemoryTransport)}
}

// SetFaultInjector installs a fault hook on the simulated network.
func (n *InMemoryNetwork) SetFaultInjector(fn FaultInjector) {
	n.mu.Lock()
	n.fault = fn
	n.mu.Unlock()
}

// Register creates/registers a node transport with handler.
func (n *InMemoryNetwork) Register(nodeID NodeID, handler MessageHandler) *InMemoryTransport {
	t := &InMemoryTransport{nodeID: nodeID, network: n, handler: handler}
	n.mu.Lock()
	n.nodes[nodeID] = t
	n.mu.Unlock()
	return t
}

// Unregister removes a node from the network.
func (n *InMemoryNetwork) Unregister(nodeID NodeID) {
	n.mu.Lock()
	delete(n.nodes, nodeID)
	n.mu.Unlock()
}

// InMemoryTransport implements RaftTransport over an InMemoryNetwork.
type InMemoryTransport struct {
	nodeID  NodeID
	network *InMemoryNetwork
	mu      sync.RWMutex
	handler MessageHandler
	closed  atomic.Bool
}

// NewInMemoryTransport registers a node on network and returns its transport.
func NewInMemoryTransport(network *InMemoryNetwork, nodeID NodeID, handler MessageHandler) *InMemoryTransport {
	return network.Register(nodeID, handler)
}

// SetHandler installs/replaces the inbound message handler.
func (t *InMemoryTransport) SetHandler(handler MessageHandler) {
	t.mu.Lock()
	t.handler = handler
	t.mu.Unlock()
}

// Close disconnects this transport from the network.
func (t *InMemoryTransport) Close() error {
	if t.closed.Swap(true) {
		return nil
	}
	t.network.mu.Lock()
	if t.network.nodes[t.nodeID] == t {
		delete(t.network.nodes, t.nodeID)
	}
	t.network.mu.Unlock()
	return nil
}

// Send delivers a generic RPC message to another node.
func (t *InMemoryTransport) Send(to NodeID, message []byte) error {
	return t.SendMessage(context.Background(), to, MsgRPC, message)
}

// SendMessage delivers a typed message to another node.
func (t *InMemoryTransport) SendMessage(ctx context.Context, to NodeID, msgType MsgType, payload []byte) error {
	if t.closed.Load() {
		return core.Newf(core.KindIO, "in-memory transport closed")
	}
	if ctx != nil && ctx.Err() != nil {
		return core.Wrap(core.KindTimeout, ctx.Err(), "in-memory send canceled")
	}
	if len(payload) > MaxTransportPayload {
		return core.Newf(core.KindValidation, "transport payload %d exceeds max %d", len(payload), MaxTransportPayload)
	}
	n := t.network
	n.mu.Lock()
	fault := n.fault
	target := n.nodes[to]
	n.mu.Unlock()
	if fault != nil {
		if err := fault(FaultBeforeWrite, to); err != nil {
			return core.Wrap(core.KindIO, err, "fault injected at %s", FaultBeforeWrite)
		}
	}
	if target == nil {
		return core.Newf(core.KindNotFound, "unknown peer %d", uint64(to))
	}
	copied := append([]byte(nil), payload...)
	target.mu.RLock()
	h := target.handler
	target.mu.RUnlock()
	n.sent.Add(1)
	n.recv.Add(1)
	if h != nil {
		if err := h(t.nodeID, msgType, copied); err != nil {
			return err
		}
	}
	if fault != nil {
		if err := fault(FaultAfterWrite, to); err != nil {
			return core.Wrap(core.KindIO, err, "fault injected at %s", FaultAfterWrite)
		}
	}
	return nil
}

// SetHandler is used by InMemoryNetwork callers that register first and assign
// handlers later.
func (n *InMemoryNetwork) SetHandler(nodeID NodeID, handler MessageHandler) error {
	n.mu.Lock()
	t := n.nodes[nodeID]
	n.mu.Unlock()
	if t == nil {
		return core.Newf(core.KindNotFound, "unknown node %d", uint64(nodeID))
	}
	t.SetHandler(handler)
	return nil
}

// MemoryMessages is a helper for deterministic payloads in tests.
func MemoryMessages(payload []byte) []byte { return bytes.Clone(payload) }
