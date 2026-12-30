package mysqlwire

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"world.local/playground/internal/mkddb"
)

const defaultServerVersion = mkddb.ServerVersion

// Server implements the MySQL client/server wire protocol on top of mkddb.
// NOTE: this first wire milestone accepts any username/password and does not
// implement TLS; bind it to localhost or a trusted network only.
type Server struct {
	db            *mkddb.DB
	addr          string
	serverVersion string
	mu            sync.Mutex
	ln            net.Listener
	conns         map[net.Conn]struct{}
	connIDs       map[uint32]net.Conn
	replicas      map[uint32]registeredReplica
	wg            sync.WaitGroup
	nextConnID    uint32
	closed        bool

	poolSlots              chan struct{}
	clientSlots            chan struct{}
	poolTimeout            time.Duration
	poolActive             atomic.Int64
	poolQueued             atomic.Int64
	poolAcquired           atomic.Int64
	poolTimeouts           atomic.Int64
	queryTimeoutNs         atomic.Int64
	clockNs                atomic.Int64
	clockStop              chan struct{}
	clockCloseOnce         sync.Once
	clockStartOnce         sync.Once
	tlsConfig              *tls.Config
	authUser               string
	authPassword           string
	authPluginName         string
	authRSA                serverAuthRSA
	authExtMu              sync.RWMutex
	authExt                externalAuthConfig
	cachingMu              sync.Mutex
	cachingSeen            map[string]bool
	maxResultRows          atomic.Int64
	requireSecureTransport bool
	localInfile            bool
	reusePort              bool
	allowInsecureRemote    bool
}

// NewServer creates a wire server for db. addr defaults to 127.0.0.1:3306.
func NewServer(db *mkddb.DB, addr string) *Server {
	if addr == "" {
		addr = "127.0.0.1:3306"
	}
	s := &Server{
		db:             db,
		addr:           addr,
		serverVersion:  defaultServerVersion,
		conns:          map[net.Conn]struct{}{},
		connIDs:        map[uint32]net.Conn{},
		poolTimeout:    30 * time.Second,
		clockStop:      make(chan struct{}),
		authPluginName: "mysql_native_password",
		localInfile:    true,
	}
	s.clockNs.Store(time.Now().UnixNano())
	if db != nil {
		db.SetLocalInfileAllowed(s.localInfile)
	}
	return s
}

// startClock starts the coarse query-timeout clock only when a query timeout
// is configured. The tick interval scales with the configured timeout: a short
// timeout keeps 5ms precision, while the default 30s timeout wakes at most 4x/s
// instead of 200x/s, avoiding timer wakeups that steal CPU from writes.
func (s *Server) startClock() {
	s.clockStartOnce.Do(func() {
		s.clockNs.Store(time.Now().UnixNano())
		interval := 5 * time.Millisecond
		if d := s.queryTimeout(); d > 5*time.Millisecond {
			interval = d / 100
			if interval < 5*time.Millisecond {
				interval = 5 * time.Millisecond
			}
			if interval > 250*time.Millisecond {
				interval = 250 * time.Millisecond
			}
		}
		go func() {
			t := time.NewTicker(interval)
			defer t.Stop()
			for {
				select {
				case <-s.clockStop:
					return
				case <-t.C:
					s.clockNs.Store(time.Now().UnixNano())
				}
			}
		}()
	})
}

// ConfigurePool enables PgBouncer-style connection multiplexing: many client
// connections share at most poolSize concurrently executing commands. A
// non-positive poolSize disables the active-command limit. maxClients > 0 caps
// accepted client connections (0 = unbounded), and wait bounds queue time.
func (s *Server) ConfigurePool(poolSize, maxClients int, wait time.Duration) {
	if wait <= 0 {
		wait = 30 * time.Second
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if poolSize > 0 {
		s.poolSlots = make(chan struct{}, poolSize)
	} else {
		s.poolSlots = nil
	}
	if maxClients > 0 {
		s.clientSlots = make(chan struct{}, maxClients)
	} else {
		s.clientSlots = nil
	}
	s.poolTimeout = wait
}

// ConfigureQueryTimeout sets the per-query execution deadline for read queries
// (0 disables the deadline).
func (s *Server) ConfigureQueryTimeout(d time.Duration) {
	if d < 0 {
		d = 0
	}
	s.queryTimeoutNs.Store(int64(d))
	if d > 0 {
		s.startClock()
	}
}

func (s *Server) queryTimeout() time.Duration {
	return time.Duration(s.queryTimeoutNs.Load())
}

// ConfigureMaxResultRows caps the number of rows a single result set may emit
// (0 disables the cap). Materialized queries are still computed before the cap
// is checked; streaming scans stop at the limit.
func (s *Server) ConfigureMaxResultRows(n int64) {
	if n < 0 {
		n = 0
	}
	s.maxResultRows.Store(n)
}

func (s *Server) maxResultRowsLimit() int64 { return s.maxResultRows.Load() }

// PoolStats returns counters for the connection multiplexer.
func (s *Server) PoolStats() (active, queued, acquired, timeouts int64) {
	return s.poolActive.Load(), s.poolQueued.Load(), s.poolAcquired.Load(), s.poolTimeouts.Load()
}

func (s *Server) acquireCommandSlot() bool {
	if s.poolSlots == nil {
		return true
	}
	select {
	case s.poolSlots <- struct{}{}:
	default:
		start := time.Now()
		s.poolQueued.Add(1)
		timer := time.NewTimer(s.poolTimeout)
		defer timer.Stop()
		var timedOut bool
		select {
		case s.poolSlots <- struct{}{}:
		case <-timer.C:
			timedOut = true
		}
		s.poolQueued.Add(-1)
		s.db.NoteCommandPoolWait(time.Since(start))
		if timedOut {
			s.poolTimeouts.Add(1)
			return false
		}
	}
	s.poolActive.Add(1)
	s.poolAcquired.Add(1)
	return true
}

func (s *Server) releaseCommandSlot() {
	if s.poolSlots == nil {
		return
	}
	<-s.poolSlots
	s.poolActive.Add(-1)
}

// Listen binds the TCP listener.
func (s *Server) Listen() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln != nil {
		return nil
	}
	ln, err := listenTCPWithOptions(s.addr, s.reusePort)
	if err != nil {
		return err
	}
	s.ln = ln
	s.addr = ln.Addr().String()
	return nil
}

// ConfigureReusePort enables SO_REUSEPORT on the listener socket.
func (s *Server) ConfigureAllowInsecureRemote(v bool) {
	s.mu.Lock()
	s.allowInsecureRemote = v
	s.mu.Unlock()
}

func (s *Server) allowInsecureRemoteEnabled() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.allowInsecureRemote
}

func (s *Server) ConfigureReusePort(v bool) {
	s.mu.Lock()
	s.reusePort = v
	s.mu.Unlock()
}

// Addr returns the bound listener address (after Listen).
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return s.addr
	}
	return s.ln.Addr().String()
}

// Close closes the listener and all active client connections.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.clockCloseOnce.Do(func() { close(s.clockStop) })
	ln := s.ln
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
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

// Serve accepts connections until ctx is canceled or Close is called.
func (s *Server) Serve(ctx context.Context) error {
	if err := s.Listen(); err != nil {
		return err
	}
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			_ = s.Close()
		case <-stop:
		}
	}()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			if s.isClosed() || ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				s.wg.Wait()
				return nil
			}
			if ne, ok := err.(net.Error); ok && ne.Temporary() {
				time.Sleep(50 * time.Millisecond)
				continue
			}
			s.wg.Wait()
			return err
		}
		s.mu.Lock()
		clientsCh := s.clientSlots
		s.mu.Unlock()
		if clientsCh != nil {
			select {
			case clientsCh <- struct{}{}:
			default:
				go func(conn net.Conn) {
					pc := newPacketConn(conn)
					_ = pc.writePacket(0, errPacket(1040, "08004", "Too many connections"))
					_ = pc.flush()
					_ = conn.Close()
				}(c)
				continue
			}
		}
		id := atomic.AddUint32(&s.nextConnID, 1)
		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
				_ = c.Close()
				if clientsCh != nil {
					<-clientsCh
				}
			}()
			s.handleConn(c, id)
		}()
	}
}

func (s *Server) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// wireDeadlineCtx is a per-query context with an optional cached-clock
// deadline and a cancel channel fired when the client disconnects.
type wireDeadlineCtx struct {
	deadlineNano int64
	clock        *atomic.Int64
	done         chan struct{}
	cancelled    atomic.Bool
}

func (c *wireDeadlineCtx) Deadline() (time.Time, bool) {
	if c.clock != nil {
		return time.Unix(0, c.deadlineNano), true
	}
	return time.Time{}, false
}
func (c *wireDeadlineCtx) Done() <-chan struct{} { return c.done }
func (c *wireDeadlineCtx) Err() error {
	if c.cancelled.Load() {
		return context.Canceled
	}
	if c.clock != nil && c.clock.Load() > c.deadlineNano {
		return context.DeadlineExceeded
	}
	return nil
}
func (c *wireDeadlineCtx) Value(any) any { return nil }
func (c *wireDeadlineCtx) cancel() {
	if c.cancelled.CompareAndSwap(false, true) {
		close(c.done)
	}
}

type session struct {
	srv           *Server
	db            *mkddb.DB
	pc            *packetConn
	connID        uint32
	user          string
	currentDB     string
	status        uint16
	userVars      map[string]any
	bindParams    []any
	stmts         map[uint32]*preparedStmt
	nextStmt      uint32
	txOwner       bool
	currentRole   string
	currentSQL    string
	authPlugin    string
	scramble      []byte
	clientCaps    uint32
	moreResults   bool
	connAttrs     map[string]string
	zstdLevel     byte
	usedTLS       bool
	peerCert      *x509.Certificate
	queryAttrs    map[string]string
	trackSchema   bool
	trackState    bool
	trackInfo     string
	trackSysRaw   string
	trackGTIDs    string
	lastTracked   map[string]string
	usingPassword bool
	activeQuery   atomic.Pointer[wireDeadlineCtx]
	connClosed    atomic.Bool
	rowBuf        []byte
}

func (sess *session) attachPacketStats(pc *packetConn) {
	if sess == nil || sess.db == nil || pc == nil {
		return
	}
	id := uint64(sess.connID)
	pc.onRead = func(n, ops int64, dur time.Duration) {
		sess.db.NoteNetworkRead(n)
		sess.db.NoteSocketRead(id, n, dur)
	}
	pc.onWrite = func(n, ops int64, dur time.Duration) {
		sess.db.NoteNetworkWrite(n)
		sess.db.NoteSocketWrite(id, n, dur)
	}
}

func remoteAddrParts(conn net.Conn) (string, int64) {
	if conn == nil {
		return "localhost", 0
	}
	ra := conn.RemoteAddr()
	if tcp, ok := ra.(*net.TCPAddr); ok {
		return tcp.IP.String(), int64(tcp.Port)
	}
	return "localhost", 0
}

func (s *Server) handleConn(conn net.Conn, connID uint32) {
	pc := newPacketConn(conn)
	pc.autoFlush = false
	s.mu.Lock()
	if s.connIDs == nil {
		s.connIDs = map[uint32]net.Conn{}
	}
	s.connIDs[connID] = conn
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.connIDs, connID)
		s.mu.Unlock()
	}()
	sess := &session{
		srv:         s,
		db:          s.db.NewSession(),
		pc:          pc,
		connID:      connID,
		currentDB:   filepath.Base(s.db.Dir()),
		status:      serverStatusAutocommit,
		userVars:    map[string]any{},
		stmts:       map[uint32]*preparedStmt{},
		connAttrs:   map[string]string{},
		queryAttrs:  map[string]string{},
		trackSchema: true,
		trackSysRaw: "autocommit,character_set_client,character_set_connection,character_set_results,character_set_server,time_zone",
		trackInfo:   "OFF",
		trackGTIDs:  "OFF",
		lastTracked: map[string]string{},
	}
	sess.attachPacketStats(pc)
	sess.db.SetCurrentDatabase(sess.currentDB)
	sess.db.NoteConnectionOpened()
	defer sess.db.NoteConnectionClosed()
	ip, port := remoteAddrParts(conn)
	sess.db.NoteSocketOpen(uint64(connID), ip, port)
	defer sess.db.NoteSocketClose(uint64(connID))
	if err := sess.handshake(); err != nil {
		sess.db.NoteAbortedConnect()
		return
	}
	defer sess.cleanupTransaction()
	watcherStop := make(chan struct{})
	go watchConnClose(conn, sess.handleConnClosed, watcherStop)
	defer close(watcherStop)
	sess.commandLoop()
}

func (sess *session) handleConnClosed() {
	sess.connClosed.Store(true)
	if q := sess.activeQuery.Load(); q != nil {
		q.cancel()
	}
}

func (sess *session) cleanupTransaction() {
	if !sess.txOwner {
		return
	}
	_ = sess.db.RollbackTransaction()
	sess.txOwner = false
}

func (sess *session) newScramble() []byte {
	b := make([]byte, 20)
	if _, err := rand.Read(b); err != nil {
		for i := range b {
			b[i] = byte(i + 1)
		}
	}
	for i := range b {
		if b[i] == 0 {
			b[i] = 1
		}
	}
	return b
}

func (sess *session) handshake() error {
	scramble := sess.newScramble()
	sess.scramble = scramble
	sess.srv.mu.Lock()
	tlsCfg := sess.srv.tlsConfig
	sess.srv.mu.Unlock()
	caps := uint32(serverCaps)
	if tlsCfg != nil {
		caps |= capSSL
	}
	payload := make([]byte, 0, 128)
	payload = append(payload, 0x0a)
	payload = append(payload, []byte(sess.srv.serverVersion)...)
	payload = append(payload, 0)
	var tmp4 [4]byte
	binary.LittleEndian.PutUint32(tmp4[:], sess.connID)
	payload = append(payload, tmp4[:]...)
	payload = append(payload, scramble[:8]...)
	payload = append(payload, 0x00)
	var tmp2 [2]byte
	binary.LittleEndian.PutUint16(tmp2[:], uint16(caps&0xffff))
	payload = append(payload, tmp2[:]...)
	payload = append(payload, charsetUtf8mb4General)
	binary.LittleEndian.PutUint16(tmp2[:], sess.status)
	payload = append(payload, tmp2[:]...)
	binary.LittleEndian.PutUint16(tmp2[:], uint16(caps>>16))
	payload = append(payload, tmp2[:]...)
	payload = append(payload, 21) // auth plugin data length including NUL
	payload = append(payload, make([]byte, 10)...)
	payload = append(payload, scramble[8:20]...)
	payload = append(payload, 0x00)
	payload = append(payload, []byte(clientPluginName(sess.srv.authPlugin().Name()))...)
	payload = append(payload, 0x00)
	if err := sess.pc.writePacket(0, payload); err != nil {
		return err
	}
	if err := sess.pc.flush(); err != nil {
		return err
	}

	clientSeq, resp, err := sess.pc.readPacket()
	if err != nil {
		return err
	}
	usedTLS := false
	// SSLRequest: a 32-byte response with CLIENT_SSL set upgrades to TLS before
	// the real handshake response packet is read.
	if len(resp) == 32 && tlsCfg != nil && binary.LittleEndian.Uint32(resp[0:4])&capSSL != 0 {
		tlsConn := tls.Server(&bufferedConn{Conn: sess.pc.conn, r: sess.pc.br}, tlsCfg)
		if err := tlsConn.Handshake(); err != nil {
			return err
		}
		usedTLS = true
		sess.usedTLS = true
		if cs := tlsConn.ConnectionState(); len(cs.PeerCertificates) > 0 {
			sess.peerCert = cs.PeerCertificates[0]
		}
		pc := newPacketConn(tlsConn)
		pc.autoFlush = false
		sess.pc = pc
		sess.attachPacketStats(pc)
		clientSeq, resp, err = pc.readPacket()
		if err != nil {
			return err
		}
	}
	remoteLoopback := true
	if ra := sess.pc.conn.RemoteAddr(); ra != nil {
		if tcp, ok := ra.(*net.TCPAddr); ok {
			remoteLoopback = tcp.IP.IsLoopback()
		}
	}
	allowInsecure := sess.srv.allowInsecureRemoteEnabled()
	requireTLS := sess.srv.requireSecureTransportEnabled() || (!remoteLoopback && !allowInsecure)
	if requireTLS && !usedTLS {
		_ = sess.pc.writePacket(clientSeq+1, errPacket(3159, "HY000", "Connections using insecure transport are prohibited while --require_secure_transport=ON."))
		_ = sess.pc.flush()
		return errProtocol
	}
	if len(resp) < 32 {
		_ = sess.pc.writePacket(clientSeq+1, errPacket(1043, "08S01", "malformed handshake response"))
		_ = sess.pc.flush()
		return errProtocol
	}
	clientCaps := binary.LittleEndian.Uint32(resp[0:4])
	sess.clientCaps = clientCaps
	if sess.db != nil {
		sess.db.SetOptionalResultsetMetadataSupported(clientCaps&capOptionalResultsetMetadata != 0)
	}
	if clientCaps&capProtocol41 == 0 {
		_ = sess.pc.writePacket(clientSeq+1, errPacket(1043, "08S01", "client does not support protocol 41"))
		_ = sess.pc.flush()
		return errProtocol
	}
	off := 32
	user, next, ok := readNullString(resp, off)
	if !ok {
		_ = sess.pc.writePacket(clientSeq+1, errPacket(1043, "08S01", "malformed username in handshake"))
		_ = sess.pc.flush()
		return errProtocol
	}
	off = next
	sess.user = user
	if sess.user == "" {
		sess.user = "root"
	}
	var authResp []byte
	if clientCaps&capPluginAuthLenencClientData != 0 {
		authResp, next, ok = readLenEncString(resp, off)
		if !ok {
			return sess.writeHandshakeError(clientSeq, "malformed auth response")
		}
		off = next
	} else if clientCaps&capSecureConnection != 0 {
		if off >= len(resp) {
			return sess.writeHandshakeError(clientSeq, "malformed auth response")
		}
		n := int(resp[off])
		off++
		if off+n > len(resp) {
			return sess.writeHandshakeError(clientSeq, "malformed auth response")
		}
		authResp = resp[off : off+n]
		off += n
	} else {
		var next int
		authResp, next, ok = readNullStringBytes(resp, off)
		if !ok {
			return sess.writeHandshakeError(clientSeq, "malformed auth response")
		}
		off = next
	}
	if clientCaps&capConnectWithDB != 0 {
		if off < len(resp) {
			dbname, next, ok := readNullString(resp, off)
			if !ok {
				return sess.writeHandshakeError(clientSeq, "malformed database name")
			}
			off = next
			if dbname != "" {
				sess.currentDB = dbname
				if sess.db != nil {
					sess.db.SetCurrentDatabase(dbname)
				}
			}
		}
	}
	clientPlugin := ""
	if clientCaps&capPluginAuth != 0 && off < len(resp) {
		if name, next, ok := readNullString(resp, off); ok {
			clientPlugin = name
			off = next
		}
	}
	// Connection attributes (lenenc key/value pairs) and optional zstd level.
	if clientCaps&capConnectAttrs != 0 && off < len(resp) {
		total, next, ok := readLenEncInt(resp, off)
		if ok {
			off = next
			end := off + int(total)
			if end > len(resp) {
				end = len(resp)
			}
			attrs := map[string]string{}
			for off < end {
				k, n1, ok1 := readLenEncString(resp, off)
				if !ok1 {
					break
				}
				v, n2, ok2 := readLenEncString(resp, n1)
				if !ok2 {
					break
				}
				attrs[string(k)] = string(v)
				off = n2
			}
			sess.connAttrs = attrs
			sess.db.SetConnectionAttrs(attrs)
			if off < end {
				off = end
			}
		}
	}
	if clientCaps&capZstdCompression != 0 && off < len(resp) {
		sess.zstdLevel = resp[off]
		off++
	}
	_ = off
	if !remoteLoopback && !allowInsecure {
		_, _, authEnabled := sess.srv.authConfig()
		if !authEnabled && !sess.db.HasAuthzUsers() {
			_ = sess.pc.writePacket(clientSeq+1, errPacket(1045, "28000", fmt.Sprintf("Access denied for user '%s' (using password: NO)", sess.user)))
			_ = sess.pc.flush()
			return errProtocol
		}
	}
	advertisedServer := strings.ToLower(sess.srv.authPlugin().Name())
	advertisedClient := clientPluginName(advertisedServer)
	acctPlugin, hasAcct := sess.db.AuthUserPlugin(sess.user)
	acctPlugin = strings.ToLower(strings.TrimSpace(acctPlugin))
	explicitAcctPlugin := hasAcct && acctPlugin != ""
	desiredServer := advertisedServer
	desiredClient := advertisedClient
	if explicitAcctPlugin {
		if _, ok := authPluginRegistry[acctPlugin]; ok {
			desiredServer = acctPlugin
			desiredClient = clientPluginName(acctPlugin)
		}
	}
	usedPlugin := advertisedServer
	authSeq := clientSeq + 1
	needSwitch := false
	switchName := desiredClient
	if explicitAcctPlugin {
		switch {
		case clientPlugin == "":
			if !strings.EqualFold(advertisedClient, desiredClient) {
				needSwitch = true
				switchName = desiredClient
			}
		case strings.EqualFold(clientPlugin, desiredClient):
			// Client already used the plugin's client-side protocol.
		default:
			needSwitch = true
			switchName = desiredClient
		}
		usedPlugin = desiredServer
	} else if clientPlugin != "" && !strings.EqualFold(clientPlugin, advertisedClient) {
		if _, ok := authPluginRegistry[strings.ToLower(clientPlugin)]; ok {
			if advertisedClient != advertisedServer {
				// The server's default plugin (PAM/LDAP/Kerberos) has a fixed
				// client-side plugin; switch the client to it rather than
				// letting the client override the server-side authenticator.
				needSwitch = true
				switchName = advertisedClient
				usedPlugin = advertisedServer
			} else {
				desiredServer = strings.ToLower(clientPlugin)
				desiredClient = clientPluginName(desiredServer)
				needSwitch = true
				switchName = desiredClient
				usedPlugin = desiredServer
			}
		}
	} else {
		usedPlugin = advertisedServer
	}
	if needSwitch {
		sw := make([]byte, 0, 1+len(switchName)+1+len(scramble)+1)
		sw = append(sw, 0xfe)
		sw = append(sw, []byte(switchName)...)
		sw = append(sw, 0)
		sw = append(sw, scramble...)
		sw = append(sw, 0)
		if err := sess.pc.writePacket(authSeq, sw); err != nil {
			return err
		}
		if err := sess.pc.flush(); err != nil {
			return err
		}
		authSeq++
		swSeq, swResp, err := sess.pc.readPacket()
		if err != nil {
			return err
		}
		authResp = swResp
		usedPlugin = desiredServer
		authSeq = swSeq + 1
	}
	sess.authPlugin = usedPlugin
	secureAuth := usedTLS
	if ra := sess.pc.conn.RemoteAddr(); ra != nil {
		if _, ok := ra.(*net.UnixAddr); ok {
			secureAuth = true
		}
	}
	outcome, err := sess.authenticatePlugin(usedPlugin, scramble, authResp, secureAuth, &authSeq)
	if err != nil {
		return err
	}
	sess.usingPassword = outcome.usingPassword || len(authResp) > 0
	if !outcome.ok {
		using := "NO"
		if outcome.usingPassword || len(authResp) > 0 {
			using = "YES"
		}
		_ = sess.pc.writePacket(authSeq, errPacket(1045, "28000", fmt.Sprintf("Access denied for user '%s' (using password: %s)", sess.user, using)))
		_ = sess.pc.flush()
		return errProtocol
	}
	if err := sess.enforceAccountTLSRequirement(); err != nil {
		_ = sess.pc.writePacket(authSeq, errPacket(1045, "28000", err.Error()))
		_ = sess.pc.flush()
		return errProtocol
	}
	if sess.db != nil {
		sess.db.SetSessionUser(sess.user)
		sess.db.SetSessionRole("")
	}
	if outcome.fastCaching {
		if err := sess.pc.writePacket(authSeq, []byte{0x01, 0x03}); err != nil {
			return err
		}
		authSeq++
	}
	if err := sess.pc.writePacket(authSeq, okPacket(0, 0, sess.status, 0, "")); err != nil {
		return err
	}
	if err := sess.pc.flush(); err != nil {
		return err
	}
	if clientCaps&capZstdCompression != 0 {
		sess.pc.enableCompression("zstd")
	} else if clientCaps&capCompress != 0 {
		sess.pc.enableCompression("zlib")
	}
	return nil
}

func emailEqualFoldish(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

func (sess *session) writeHandshakeError(clientSeq byte, msg string) error {
	_ = sess.pc.writePacket(clientSeq+1, errPacket(1043, "08S01", msg))
	_ = sess.pc.flush()
	return errProtocol
}

const (
	comQuit             = 0x01
	comInitDB           = 0x02
	comQuery            = 0x03
	comFieldList        = 0x04
	comRefresh          = 0x07
	comShutdown         = 0x08
	comStatistics       = 0x09
	comProcessInfo      = 0x0a
	comProcessKill      = 0x0c
	comDebug            = 0x0d
	comPing             = 0x0e
	comTime             = 0x0f
	comBinlogDump       = 0x12
	comRegisterSlave    = 0x15
	comBinlogDumpGTID   = 0x1e
	comChangeUser       = 0x11
	comStmtPrepare      = 0x16
	comStmtExecute      = 0x17
	comStmtSendLongData = 0x18
	comStmtClose        = 0x19
	comStmtReset        = 0x1a
	comSetOption        = 0x1b
	comStmtFetch        = 0x1c
	comResetConnection  = 0x1f
	comStmtBulkExecute  = 0xfa

	serverStatusCursorExists = 0x0040
	serverStatusLastRowSent  = 0x0080
)

func (sess *session) commandLoop() {
	for {
		clientSeq, payload, err := sess.pc.readPacket()
		if err != nil {
			return
		}
		if len(payload) == 0 {
			if err := sess.writeErrPacket(clientSeq+1, 1047, "08S01", "empty command packet"); err != nil {
				return
			}
			continue
		}
		cmd := payload[0]
		data := payload[1:]
		if cmd == comQuit {
			return
		}
		// An active transaction owns/pins its execution slot: the owner bypasses
		// pool acquisition so connections waiting on the transaction gate cannot
		// occupy every pool slot and starve the owner (PgBouncer-style pinning).
		pooled := !sess.txOwner
		if pooled && !sess.srv.acquireCommandSlot() {
			if err := sess.writeErrPacket(clientSeq+1, 1205, "HY000", "connection pool timeout: too many active requests"); err != nil {
				return
			}
			continue
		}
		err = sess.processCommand(cmd, clientSeq, data)
		if sess.db != nil {
			sess.db.NoteSocketState(uint64(sess.connID), "IDLE")
		}
		if pooled {
			sess.srv.releaseCommandSlot()
		}
		if err != nil {
			return
		}
	}
}

func (sess *session) processCommand(cmd byte, clientSeq byte, data []byte) error {
	seq := clientSeq + 1
	if sess.db != nil {
		sess.db.NoteSocketState(uint64(sess.connID), "ACTIVE")
	}
	switch cmd {
	case comInitDB:
		if len(data) > 0 {
			sess.currentDB = string(data)
			if sess.db != nil {
				sess.db.SetCurrentDatabase(sess.currentDB)
			}
		}
		return sess.writeOK(seq, 0, 0)
	case comQuery:
		sess.db.ClearQueryAttributes()
		sql, attrs, perr := sess.parseCOMQueryAttrs(data)
		if perr != nil {
			return sess.writeErrPacket(seq, 1210, "HY000", "Incorrect arguments to COM_QUERY query attributes")
		}
		if len(attrs) > 0 {
			sess.db.SetQueryAttributes(attrs)
		}
		return sess.handleQuery(seq, sql)
	case comFieldList:
		return sess.handleFieldList(seq, data)
	case comRefresh, comDebug, comTime:
		return sess.writeOK(seq, 0, 0)
	case comShutdown:
		if err := sess.writeOK(seq, 0, 0); err != nil {
			return err
		}
		go func() { _ = sess.srv.Close() }()
		return errProtocol
	case comProcessInfo:
		cmd := sess.db.LastCommand()
		if cmd == "" {
			cmd = "Sleep"
		}
		rows := [][]any{{int64(sess.connID), sess.user, "localhost", sess.currentDB, cmd, int64(0), "", sess.db.LastSQL()}}
		cur := seq
		return sess.writeTextResultSet(&cur, []string{"ID", "USER", "HOST", "DB", "COMMAND", "TIME", "STATE", "INFO"}, rows)
	case comProcessKill:
		if len(data) < 4 {
			return sess.writeErrPacket(seq, 1094, "HY000", "Unknown thread id: 0")
		}
		id := binary.LittleEndian.Uint32(data[0:4])
		sess.srv.mu.Lock()
		target := sess.srv.connIDs[id]
		sess.srv.mu.Unlock()
		if id == sess.connID {
			if err := sess.writeOK(seq, 0, 0); err != nil {
				return err
			}
			return errProtocol
		}
		if target == nil {
			return sess.writeErrPacket(seq, 1094, "HY000", fmt.Sprintf("Unknown thread id: %d", id))
		}
		_ = target.Close()
		return sess.writeOK(seq, 0, 0)
	case comSetOption:
		if len(data) < 2 {
			return sess.writeErrPacket(seq, 1210, "HY000", "Incorrect arguments to mysql_set_server_option")
		}
		opt := binary.LittleEndian.Uint16(data[0:2])
		switch opt {
		case 0:
			sess.clientCaps |= capMultiStatements
		case 1:
			sess.clientCaps &^= capMultiStatements
		default:
			return sess.writeErrPacket(seq, 1047, "08S01", "Unknown server option")
		}
		if err := sess.pc.writePacket(seq, sess.eofOrOK(sess.status, sess.warningCount())); err != nil {
			return err
		}
		return sess.pc.flush()
	case comStatistics:
		threads := sess.db.ShowStatusValue("Threads_connected")
		if threads == "" || threads == "0" {
			threads = "1"
		}
		questions := sess.db.ShowStatusValue("Questions")
		uptime := sess.db.ShowStatusValue("Uptime")
		slow := sess.db.ShowStatusValue("Slow_queries")
		openTables := sess.db.ShowStatusValue("Open_tables")
		stats := fmt.Sprintf("Uptime: %s  Threads: %s  Questions: %s  Slow queries: %s  Opens: 0  Flush tables: 1  Open tables: %s  Queries per second avg: 0.000", uptime, threads, questions, slow, openTables)
		if err := sess.pc.writePacket(seq, []byte(stats)); err != nil {
			return err
		}
		return sess.pc.flush()
	case comPing:
		return sess.writeOK(seq, 0, 0)
	case comStmtPrepare:
		return sess.handleStmtPrepare(seq, string(data))
	case comStmtExecute:
		return sess.handleStmtExecute(seq, data)
	case comStmtBulkExecute:
		return sess.handleStmtBulkExecute(seq, data)
	case comStmtFetch:
		return sess.handleStmtFetch(seq, data)
	case comStmtSendLongData:
		if len(data) >= 6 {
			id := binary.LittleEndian.Uint32(data[0:4])
			pid := binary.LittleEndian.Uint16(data[4:6])
			if st, ok := sess.stmts[id]; ok {
				if st.longData == nil {
					st.longData = map[uint16][]byte{}
				}
				st.longData[pid] = append(st.longData[pid], data[6:]...)
			}
		}
		return nil
	case comRegisterSlave:
		return sess.handleRegisterSlave(seq, data)
	case comBinlogDump:
		return sess.handleBinlogDump(clientSeq, data, false)
	case comBinlogDumpGTID:
		return sess.handleBinlogDump(clientSeq, data, true)
	case comChangeUser:
		return sess.handleChangeUser(seq, data)
	case comStmtClose:
		if len(data) >= 4 {
			id := binary.LittleEndian.Uint32(data[0:4])
			delete(sess.stmts, id)
		}
		return nil
	case comStmtReset:
		if len(data) >= 4 {
			id := binary.LittleEndian.Uint32(data[0:4])
			if st, ok := sess.stmts[id]; ok {
				st.paramTypes = nil
				st.longData = nil
				st.cursorActive = false
				st.cursorCols = nil
				st.cursorRows = nil
				st.cursorPos = 0
			}
		}
		return sess.writeOK(seq, 0, 0)
	case comResetConnection:
		sess.cleanupTransaction()
		_ = sess.db.ResetSession()
		sess.stmts = map[uint32]*preparedStmt{}
		sess.userVars = map[string]any{}
		sess.queryAttrs = map[string]string{}
		sess.lastTracked = map[string]string{}
		sess.db.ClearQueryAttributes()
		sess.bindParams = nil
		sess.currentRole = ""
		if sess.db != nil {
			sess.db.SetSessionRole("")
		}
		sess.status = serverStatusAutocommit
		return sess.writeOK(seq, 0, 0)
	default:
		return sess.writeErrPacket(seq, 1047, "08S01", fmt.Sprintf("unknown command %d", cmd))
	}
}

func (sess *session) responseStatus() uint16 {
	st := sess.status
	if sess.moreResults {
		st |= serverStatusMoreResultsExists
	}
	return st
}

func (sess *session) writeOK(seq byte, affectedRows, lastInsertID uint64) error {
	return sess.writeOKSeq(&seq, affectedRows, lastInsertID)
}

func (sess *session) warningCount() uint16 {
	if sess.db == nil {
		return 0
	}
	n := len(sess.db.Warnings())
	if n > 65535 {
		n = 65535
	}
	return uint16(n)
}

// eofOrOK returns a resultset terminator: an OK packet with header 0xfe when
// the client negotiated CLIENT_DEPRECATE_EOF, otherwise the legacy EOF packet.
func (sess *session) eofOrOK(status, warnings uint16) []byte {
	if sess.clientCaps&capDeprecateEOF != 0 {
		return okEOFResultPacket(status, warnings)
	}
	return eofPacket(status, warnings)
}

func (sess *session) writeOKSeq(seq *byte, affectedRows, lastInsertID uint64) error {
	status := sess.responseStatus()
	warnings := sess.warningCount()
	var blob []byte
	if sess.clientCaps&capSessionTrack != 0 {
		if sess.trackSchema && sess.currentDB != "" {
			var payload []byte
			payload = appendLenEncBytes(payload, []byte(sess.currentDB))
			blob = append(blob, 0x01)
			blob = appendLenEncInt(blob, uint64(len(payload)))
			blob = append(blob, payload...)
		}
		if list := parseTrackedSysvars(sess.trackSysRaw); len(list) > 0 {
			if sess.lastTracked == nil {
				sess.lastTracked = map[string]string{}
			}
			for _, name := range list {
				val, ok := sess.trackedVarText(name)
				if !ok {
					continue
				}
				if prev, seen := sess.lastTracked[name]; !seen || prev != val {
					var payload []byte
					payload = appendLenEncBytes(payload, []byte(name))
					payload = appendLenEncBytes(payload, []byte(val))
					blob = append(blob, 0x00)
					blob = appendLenEncInt(blob, uint64(len(payload)))
					blob = append(blob, payload...)
					sess.lastTracked[name] = val
				}
			}
		}
		if sess.trackState {
			blob = append(blob, 0x02, 0x01, '1')
		}
		if sess.trackInfo != "" && !strings.EqualFold(sess.trackInfo, "OFF") {
			state := "________"
			if sess.status&serverStatusInTrans != 0 || sess.txOwner {
				state = "T_______"
			}
			var payload []byte
			payload = appendLenEncBytes(payload, []byte(state))
			blob = append(blob, 0x05)
			blob = appendLenEncInt(blob, uint64(len(payload)))
			blob = append(blob, payload...)
		}
	}
	var packet []byte
	info := ""
	if sess.clientCaps&capSessionTrack != 0 {
		if len(blob) > 0 {
			status |= serverStatusSessionStateChanged
		}
		packet = append(packet, 0x00)
		packet = appendLenEncInt(packet, affectedRows)
		packet = appendLenEncInt(packet, lastInsertID)
		var tail [4]byte
		binary.LittleEndian.PutUint16(tail[0:2], status)
		binary.LittleEndian.PutUint16(tail[2:4], warnings)
		packet = append(packet, tail[:]...)
		packet = appendLenEncBytes(packet, []byte(info))
		if status&serverStatusSessionStateChanged != 0 {
			packet = appendLenEncInt(packet, uint64(len(blob)))
			packet = append(packet, blob...)
		}
	} else {
		packet = okPacket(affectedRows, lastInsertID, status, warnings, info)
	}
	if err := sess.pc.writePacket(*seq, packet); err != nil {
		return err
	}
	*seq++
	return sess.pc.flush()
}

func parseTrackedSysvars(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.EqualFold(raw, "NONE") || strings.EqualFold(raw, "OFF") {
		return nil
	}
	if raw == "*" {
		return []string{"autocommit", "time_zone", "character_set_client", "character_set_connection", "character_set_results"}
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.ToLower(strings.TrimSpace(p))
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func (sess *session) trackedVarText(name string) (string, bool) {
	if strings.EqualFold(name, "autocommit") {
		if sess.status&serverStatusAutocommit != 0 {
			return "ON", true
		}
		return "OFF", true
	}
	v := sess.systemVar(name)
	if v == nil {
		return "", false
	}
	switch x := v.(type) {
	case string:
		return x, true
	case int64:
		return fmt.Sprintf("%d", x), true
	case bool:
		if x {
			return "1", true
		}
		return "0", true
	default:
		return fmt.Sprintf("%v", x), true
	}
}

func (sess *session) writeErrPacket(seq byte, code uint16, sqlState, msg string) error {
	if err := sess.pc.writePacket(seq, errPacket(code, sqlState, msg)); err != nil {
		return err
	}
	return sess.pc.flush()
}

func (sess *session) sqlError(seq *byte, code uint16, sqlState, msg string) error {
	if len(msg) > 2048 {
		msg = msg[:2048]
	}
	if err := sess.writeErrPacket(*seq, code, sqlState, msg); err != nil {
		return err
	}
	*seq++
	return nil
}

func (sess *session) writeTextResultHeader(seq *byte, names []string) error {
	return sess.writeTextResultHeaderMeta(seq, names, nil)
}

// resultsetMetadataOmitted reports whether result-set column definitions must
// be omitted: the client negotiated CLIENT_OPTIONAL_RESULTSET_METADATA and
// SET SESSION resultset_metadata=NONE is active.
func (sess *session) resultsetMetadataOmitted() bool {
	if sess.clientCaps&capOptionalResultsetMetadata == 0 {
		return false
	}
	if sess.db == nil {
		return false
	}
	v, ok := sess.db.SessionVariable("resultset_metadata")
	if !ok || v == nil {
		return false
	}
	if s, ok := v.(string); ok {
		return strings.EqualFold(strings.TrimSpace(s), "NONE")
	}
	return false
}

func (sess *session) resultsetMetadataText() string {
	if sess.db == nil {
		return "FULL"
	}
	v, ok := sess.db.SessionVariable("resultset_metadata")
	if !ok || v == nil {
		return "FULL"
	}
	if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
		return strings.ToUpper(strings.TrimSpace(s))
	}
	return "FULL"
}

// writeResultsetColumnCount writes the column-count packet. When the client
// negotiated CLIENT_OPTIONAL_RESULTSET_METADATA, MySQL appends a one-byte
// resultset_metadata flag to this packet (1 = FULL metadata follows, 0 = NONE).
// The return value reports whether column definitions must follow.
func (sess *session) writeResultsetColumnCount(seq *byte, count int) (bool, error) {
	payload := appendLenEncInt(nil, uint64(count))
	include := true
	if sess.clientCaps&capOptionalResultsetMetadata != 0 {
		if sess.resultsetMetadataOmitted() {
			payload = append(payload, 0)
			include = false
		} else {
			payload = append(payload, 1)
		}
	}
	if err := sess.pc.writePacket(*seq, payload); err != nil {
		return false, err
	}
	*seq++
	return include, nil
}

func (sess *session) writeTextResultHeaderMeta(seq *byte, names []string, meta []mkddb.ColumnMeta) error {
	cols := textColumns(names)
	for i := range cols {
		if m := metaForColumn(meta, i); m != nil {
			cols[i] = columnDefFromMeta(*m)
			if cols[i].Name == "" && i < len(names) {
				cols[i].Name = names[i]
			}
			if cols[i].OrgName == "" {
				cols[i].OrgName = names[i]
			}
		}
	}
	include, err := sess.writeResultsetColumnCount(seq, len(cols))
	if err != nil {
		return err
	}
	if include {
		for _, c := range cols {
			if err := sess.pc.writePacket(*seq, columnDefPacket(c)); err != nil {
				return err
			}
			*seq++
		}
	}
	// Even when result-set metadata is omitted, MySQL still sends the
	// header-terminating EOF packet for clients without CLIENT_DEPRECATE_EOF.
	if sess.clientCaps&capDeprecateEOF == 0 {
		if err := sess.pc.writePacket(*seq, sess.eofOrOK(sess.responseStatus(), sess.warningCount())); err != nil {
			return err
		}
		*seq++
	}
	return nil
}

func (sess *session) writeTextResultSet(seq *byte, names []string, rows [][]any) error {
	return sess.writeTextResultSetMeta(seq, names, rows, nil)
}

func (sess *session) writeTextResultSetMeta(seq *byte, names []string, rows [][]any, meta []mkddb.ColumnMeta) error {
	if lim := sess.srv.maxResultRowsLimit(); lim > 0 && int64(len(rows)) > lim {
		return sess.writeErrPacket(*seq, 1105, "HY000", fmt.Sprintf("result set exceeds max_result_rows (%d)", lim))
	}
	if err := sess.writeTextResultHeaderMeta(seq, names, meta); err != nil {
		return err
	}
	for _, row := range rows {
		sess.rowBuf = appendTextRowWithMeta(sess.rowBuf[:0], row, meta)
		if err := sess.pc.writePacket(*seq, sess.rowBuf); err != nil {
			return err
		}
		*seq++
	}
	if err := sess.pc.writePacket(*seq, sess.eofOrOK(sess.responseStatus(), sess.warningCount())); err != nil {
		return err
	}
	*seq++
	return sess.pc.flush()
}

func (sess *session) writeBinaryResultSet(seq *byte, names []string, rows [][]any) error {
	return sess.writeBinaryResultSetMeta(seq, names, rows, nil)
}

func (sess *session) writeBinaryResultSetMeta(seq *byte, names []string, rows [][]any, meta []mkddb.ColumnMeta) error {
	if lim := sess.srv.maxResultRowsLimit(); lim > 0 && int64(len(rows)) > lim {
		return sess.writeErrPacket(*seq, 1105, "HY000", fmt.Sprintf("result set exceeds max_result_rows (%d)", lim))
	}
	var cols []columnDef
	if len(meta) == len(names) && len(meta) > 0 {
		cols = make([]columnDef, len(names))
		for i := range names {
			if meta[i].HasType {
				cols[i] = columnDefFromMeta(meta[i])
				if cols[i].Name == "" {
					cols[i].Name = names[i]
				}
				if cols[i].OrgName == "" {
					cols[i].OrgName = names[i]
				}
			} else {
				cols[i] = columnDef{Name: names[i], OrgName: names[i], Charset: charsetUtf8mb4General, Length: 1024, Type: typeVarString}
			}
		}
	} else {
		cols = inferColumns(names, rows)
	}
	include, err := sess.writeResultsetColumnCount(seq, len(cols))
	if err != nil {
		return err
	}
	if include {
		for _, c := range cols {
			if err := sess.pc.writePacket(*seq, columnDefPacket(c)); err != nil {
				return err
			}
			*seq++
		}
	}
	if sess.clientCaps&capDeprecateEOF == 0 {
		if err := sess.pc.writePacket(*seq, eofPacket(sess.responseStatus(), sess.warningCount())); err != nil {
			return err
		}
		*seq++
	}
	for _, row := range rows {
		sess.rowBuf = appendBinaryRow(sess.rowBuf[:0], cols, row)
		if err := sess.pc.writePacket(*seq, sess.rowBuf); err != nil {
			return err
		}
		*seq++
	}
	if err := sess.pc.writePacket(*seq, sess.eofOrOK(sess.responseStatus(), sess.warningCount())); err != nil {
		return err
	}
	*seq++
	return sess.pc.flush()
}

func (sess *session) sendFieldDefinitions(seq *byte, cols []columnDef) error {
	for _, c := range cols {
		if err := sess.pc.writePacket(*seq, columnDefPacket(c)); err != nil {
			return err
		}
		*seq++
	}
	if sess.clientCaps&capDeprecateEOF == 0 {
		if err := sess.pc.writePacket(*seq, eofPacket(sess.responseStatus(), sess.warningCount())); err != nil {
			return err
		}
		*seq++
	}
	return nil
}
