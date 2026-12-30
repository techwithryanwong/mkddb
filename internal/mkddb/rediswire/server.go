package rediswire

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"world.local/playground/internal/mkddb/kv"
)

type Server struct {
	store      *kv.Store
	addr       string
	mu         sync.Mutex
	shardLocks [redisShardLockCount]sync.Mutex
	ln         net.Listener
	conns      map[net.Conn]struct{}
	wg         sync.WaitGroup
	nextConnID atomic.Uint64
	closed     bool
	subMu      sync.Mutex
	subs       map[string]map[uint64]*session
	psubs      map[string]map[uint64]*session

	scriptMu           sync.Mutex
	scripts            map[string]string
	replicaMu          sync.Mutex
	replicas           map[*session]struct{}
	replicaTarget      string
	replicaStop        chan struct{}
	replicaClientConn  net.Conn
	replicaWG          sync.WaitGroup
	clusterMu          sync.Mutex
	clusterSlots       map[int]bool
	clusterRedirect    map[int]string
	clusterNodes       map[string]*clusterNode
	clusterSlotOwner   map[int]string
	clusterImporting   map[int]string
	clusterMigrating   map[int]string
	clusterConfigEpoch uint64
	clusterEnabled     bool
	clusterSyncing     bool
	clusterLastSync    time.Time
	nodeID             string
	streamNotifyMu     sync.Mutex
	streamNotifyCh     chan struct{}
	configMu           sync.Mutex
	config             map[string]string
	sessions           map[uint64]*session
	statsMu            sync.Mutex
	cmdStats           map[string]*cmdStat
	slowlog            []slowEntry
	nextSlowID         int64
	monitorMu          sync.Mutex
	monitors           map[uint64]*session
}

func NewServer(store *kv.Store, addr string) *Server {
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	return &Server{
		store:           store,
		addr:            addr,
		conns:           map[net.Conn]struct{}{},
		subs:            map[string]map[uint64]*session{},
		psubs:           map[string]map[uint64]*session{},
		scripts:         map[string]string{},
		replicas:        map[*session]struct{}{},
		clusterSlots:    map[int]bool{},
		clusterRedirect: map[int]string{},
		streamNotifyCh:  make(chan struct{}),
		config: map[string]string{
			"notify-keyspace-events":  "",
			"appendonly":              "yes",
			"save":                    "",
			"maxmemory-policy":        "noeviction",
			"slowlog-log-slower-than": "10000",
			"slowlog-max-len":         "128",
			"maxmemory":               "0",
			"maxclients":              "10000",
			"appendfsync":             "everysec",
			"timeout":                 "0",
			"databases":               "16",
			"lazyfree-lazy-expire":    "no",
			"proto-max-bulk-len":      "536870912",
		},
		sessions: map[uint64]*session{},
		cmdStats: map[string]*cmdStat{},
		monitors: map[uint64]*session{},
		nodeID:   randomNodeID(),
	}
}

func (s *Server) signalStreamWaiters() {
	s.streamNotifyMu.Lock()
	close(s.streamNotifyCh)
	s.streamNotifyCh = make(chan struct{})
	s.streamNotifyMu.Unlock()
}

func (s *Server) streamWaitCh() <-chan struct{} {
	s.streamNotifyMu.Lock()
	ch := s.streamNotifyCh
	s.streamNotifyMu.Unlock()
	return ch
}

func (s *Server) Listen() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln != nil {
		return nil
	}
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.ln = ln
	s.addr = ln.Addr().String()
	s.clusterMu.Lock()
	s.ensureClusterSelfLocked(s.addr)
	s.clusterMu.Unlock()
	return nil
}

func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return s.addr
	}
	return s.ln.Addr().String()
}

func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	ln := s.ln
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	s.signalStreamWaiters()
	s.stopReplication()
	var firstErr error
	if ln != nil {
		if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			firstErr = err
		}
	}
	for _, c := range conns {
		_ = c.Close()
	}
	return firstErr
}

func (s *Server) Serve(ctx context.Context) error {
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			_ = s.Close()
		case <-done:
		}
	}()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			if ctx.Err() != nil || s.isClosed() || errors.Is(err, net.ErrClosed) {
				s.wg.Wait()
				return nil
			}
			return err
		}
		id := s.nextConnID.Add(1)
		s.mu.Lock()
		s.conns[conn] = struct{}{}
		s.mu.Unlock()
		s.wg.Add(1)
		go func(c net.Conn, id uint64) {
			defer s.wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
				_ = c.Close()
			}()
			s.serveConn(c, id)
		}(conn, id)
	}
}

func (s *Server) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

type session struct {
	srv             *Server
	conn            net.Conn
	br              *bufio.Reader
	bw              *bufio.Writer
	req             *requestReader
	connID          uint64
	clientName      []byte
	closeAfter      bool
	proto           int
	multi           bool
	multiQueue      [][][]byte
	watched         map[string]watchVersion
	writeMu         sync.Mutex
	subs            map[string]struct{}
	psubs           map[string]struct{}
	applyingReplica bool
	asking          bool
	lastCmd         string
	monitor         bool
}

type watchVersion struct {
	epoch   uint64
	version uint64
}

func (s *Server) serveConn(conn net.Conn, id uint64) {
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	bw := bufio.NewWriterSize(conn, 64*1024)
	br := bufio.NewReaderSize(conn, 64*1024)
	sess := &session{
		srv:    s,
		conn:   conn,
		br:     br,
		bw:     bw,
		req:    newRequestReader(br),
		connID: id,
	}
	s.mu.Lock()
	s.sessions[id] = sess
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.sessions, id)
		s.mu.Unlock()
		s.monitorMu.Lock()
		delete(s.monitors, id)
		s.monitorMu.Unlock()
		s.removeAllSubscriptions(sess)
		s.unregisterReplica(sess)
	}()
	for {
		if sess.br.Buffered() == 0 {
			sess.writeMu.Lock()
			err := sess.bw.Flush()
			sess.writeMu.Unlock()
			if err != nil {
				return
			}
		}
		args, err := sess.req.readCommand()
		if err != nil {
			if errors.Is(err, errProtocol) || errors.Is(err, errTooLarge) {
				sess.writeMu.Lock()
				sess.writeError("ERR " + err.Error())
				_ = sess.bw.Flush()
				sess.writeMu.Unlock()
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		sess.lastCmd = strings.ToLower(string(args[0]))
		start := time.Now()
		s.notifyMonitors(sess, args)
		sess.dispatch(args)
		s.recordCommand(args, time.Since(start), sess)
		if sess.closeAfter {
			_ = sess.bw.Flush()
			return
		}
	}
}

func (s *Server) removeAllSubscriptions(sess *session) {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	for ch := range sess.subs {
		if m := s.subs[ch]; m != nil {
			delete(m, sess.connID)
			if len(m) == 0 {
				delete(s.subs, ch)
			}
		}
	}
	for pat := range sess.psubs {
		if m := s.psubs[pat]; m != nil {
			delete(m, sess.connID)
			if len(m) == 0 {
				delete(s.psubs, pat)
			}
		}
	}
	sess.subs = nil
	sess.psubs = nil
}

func (sess *session) pushPubSub(kind string, fields ...[]byte) {
	sess.writeMu.Lock()
	defer sess.writeMu.Unlock()
	sess.writeArrayHeader(len(fields) + 1)
	sess.writeBulkString(kind)
	for _, f := range fields {
		sess.writeBulk(f)
	}
	_ = sess.bw.Flush()
}

func (sess *session) pubSubCount() int {
	return len(sess.subs) + len(sess.psubs)
}

func (sess *session) writePubSubAck(kind string, channel []byte, count int) {
	sess.writeArrayHeader(3)
	sess.writeBulkString(kind)
	if channel == nil {
		sess.writeNullBulk()
	} else {
		sess.writeBulk(channel)
	}
	sess.writeInt(int64(count))
}

func (sess *session) writeSimple(line string) {
	sess.bw.WriteByte('+')
	sess.bw.WriteString(line)
	sess.bw.WriteString("\r\n")
}

func (sess *session) writeError(msg string) {
	// RESP errors are single-line.
	msg = strings.ReplaceAll(msg, "\r", " ")
	msg = strings.ReplaceAll(msg, "\n", " ")
	sess.bw.WriteByte('-')
	sess.bw.WriteString(msg)
	sess.bw.WriteString("\r\n")
}

func (sess *session) writeInt(n int64) {
	sess.bw.WriteByte(':')
	var buf [32]byte
	sess.bw.Write(strconv.AppendInt(buf[:0], n, 10))
	sess.bw.WriteString("\r\n")
}

func (sess *session) writeBulk(b []byte) {
	var buf [32]byte
	sess.bw.WriteByte('$')
	sess.bw.Write(strconv.AppendInt(buf[:0], int64(len(b)), 10))
	sess.bw.WriteString("\r\n")
	sess.bw.Write(b)
	sess.bw.WriteString("\r\n")
}

func (sess *session) writeBulkString(v string) { sess.writeBulk([]byte(v)) }

func (sess *session) writeNullBulk() {
	if sess.proto == 3 {
		sess.bw.WriteString("_\r\n")
		return
	}
	sess.bw.WriteString("$-1\r\n")
}

func (sess *session) writeMapHeader(n int) {
	var buf [32]byte
	sess.bw.WriteByte('%')
	sess.bw.Write(strconv.AppendInt(buf[:0], int64(n), 10))
	sess.bw.WriteString("\r\n")
}

func (sess *session) writeArrayHeader(n int) {
	var buf [32]byte
	sess.bw.WriteByte('*')
	sess.bw.Write(strconv.AppendInt(buf[:0], int64(n), 10))
	sess.bw.WriteString("\r\n")
}

func (sess *session) writeNullArray() {
	if sess.proto == 3 {
		sess.bw.WriteString("_\r\n")
		return
	}
	sess.bw.WriteString("*-1\r\n")
}

func (sess *session) writeEmptyArray() { sess.bw.WriteString("*0\r\n") }

func (sess *session) wrongArity(cmd string) {
	sess.writeError(fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(cmd)))
}

func (sess *session) writeKVError(err error) {
	switch {
	case errors.Is(err, kv.ErrWrongType):
		sess.writeError("WRONGTYPE Operation against a key holding the wrong kind of value")
	default:
		sess.writeError("ERR " + err.Error())
	}
}

func parseI64(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	n, err := strconv.ParseInt(string(b), 10, 64)
	return n, err == nil
}

func nowMs() int64 { return time.Now().UnixMilli() }

func randomNodeID() string {
	var b [20]byte
	if _, err := rand.Read(b[:]); err != nil {
		for i := range b {
			b[i] = byte(i + 1)
		}
	}
	return hex.EncodeToString(b[:])
}
