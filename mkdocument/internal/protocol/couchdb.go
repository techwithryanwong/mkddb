package protocol

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

// Optional CouchDB Replication Protocol compatibility frontend (task M11-11).
//
// Why: reusing PouchDB (and other CouchDB-compatible clients) gives mkdocument a
// battle-tested offline-first JS/React Native client without writing a new sync
// SDK. The CouchDB Replication Protocol is a documented algorithm over the
// public CouchDB HTTP API (docs/OFFLINE_SYNC.md §14;
// https://docs.couchdb.org/en/stable/replication/protocol.html).
//
// Implemented endpoints:
//
//	GET  /                                              server welcome/version
//	GET/POST/DELETE /_session                           cookie/Basic auth session
//	HEAD/GET/PUT /{db}                                  database info / create
//	POST /{db}                                          create document (POST)
//	GET  /{db}/_changes?since=&limit=&feed=normal|longpoll|continuous
//	POST /{db}/_revs_diff                               missing revisions
//	POST /{db}/_bulk_docs {"docs":[...],"new_edits":false}
//	POST /{db}/_bulk_get                                batch fetch
//	GET/PUT/DELETE /{db}/_local/{id}                    replication checkpoints
//	GET/PUT/DELETE/HEAD /{db}/{docid}                   document CRUD (+ ?revs, ?rev, ?open_revs)
//	POST /{db}/_ensure_full_commit and /_ensure_full_commit durability barrier
//
// Revision mapping: _rev = "<gen>-<hash>" where gen is the document version
// counter (monotonic lineage generation) and hash is the lower-hex first 32
// chars of SHA-256 over canonical encoded doc bytes + parent rev hash. Ancestry
// is retained up to MaxAncestryDepth (default 1000); conflicting leaf revisions
// are stored as bounded sibling records retained for
// ConflictSiblingRetention (default 30 days) and capped per document (default
// 10). Exceeding the cap returns a clear 409 conflict error, never silent loss.
// _id maps to the engine primary key; deletes replicate as _deleted:true
// tombstones retained for the sync window. Attachments are inline base64. The
// _changes feed is backed by the server's monotonic change sequence.
//
// Auth: HTTP Basic and AuthSession cookie on every endpoint, RBAC principals,
// HttpOnly+Secure+SameSiteStrict cookies, TLS required for non-loopback
// connections (unless AllowInsecureRemote is set for tests/dev), audit and
// rate-limit hooks.
//
// Optional PouchDB end-to-end check: see testdata/couchdb-pouchdb-e2e.md.

// CouchDBAuthenticator authenticates CouchDB Basic/cookie credentials and
// manages session cookies.
type CouchDBAuthenticator interface {
	AuthenticateBasic(ctx context.Context, username, password string) (security.Principal, error)
	AuthenticateSession(ctx context.Context, token string) (security.Principal, error)
	Login(ctx context.Context, username, password string) (token string, principal security.Principal, err error)
	Logout(ctx context.Context, token string) error
}

// CouchAuthFuncs adapts function fields to CouchDBAuthenticator (tests/dev).
type CouchAuthFuncs struct {
	Basic    func(ctx context.Context, username, password string) (security.Principal, error)
	Session  func(ctx context.Context, token string) (security.Principal, error)
	LoginFn  func(ctx context.Context, username, password string) (string, security.Principal, error)
	LogoutFn func(ctx context.Context, token string) error
}

func (a CouchAuthFuncs) AuthenticateBasic(ctx context.Context, username, password string) (security.Principal, error) {
	if a.Basic == nil {
		return security.Principal{}, core.Newf(core.KindValidation, "invalid credentials")
	}
	return a.Basic(ctx, username, password)
}
func (a CouchAuthFuncs) AuthenticateSession(ctx context.Context, token string) (security.Principal, error) {
	if a.Session == nil {
		return security.Principal{}, core.Newf(core.KindValidation, "invalid session")
	}
	return a.Session(ctx, token)
}
func (a CouchAuthFuncs) Login(ctx context.Context, username, password string) (string, security.Principal, error) {
	if a.LoginFn == nil {
		return "", security.Principal{}, core.Newf(core.KindUnsupported, "login is not configured")
	}
	return a.LoginFn(ctx, username, password)
}
func (a CouchAuthFuncs) Logout(ctx context.Context, token string) error {
	if a.LogoutFn != nil {
		return a.LogoutFn(ctx, token)
	}
	return nil
}

// SecurityCouchAuth adapts security.AuthService to CouchDBAuthenticator.
type SecurityCouchAuth struct {
	Auth *security.AuthService
	TTL  time.Duration
}

func (a *SecurityCouchAuth) AuthenticateBasic(ctx context.Context, username, password string) (security.Principal, error) {
	if a == nil || a.Auth == nil || a.Auth.Store == nil {
		return security.Principal{}, core.Newf(core.KindValidation, "authentication service is not configured")
	}
	candidates := []string{"admin"}
	if _, found, err := a.Auth.Store.Lookup(username, "admin"); err == nil && !found {
		if users, uerr := a.Auth.Store.UsersInfo(username); uerr == nil && len(users) == 1 && users[0].Source != "admin" {
			candidates = []string{users[0].Source}
		}
	}
	var lastErr error
	for _, src := range candidates {
		p, err := a.Auth.Authenticate(security.Credential{Username: username, Source: src}, []byte(password))
		if err == nil {
			return p, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = core.Newf(core.KindValidation, "invalid credentials")
	}
	return security.Principal{}, lastErr
}

func (a *SecurityCouchAuth) AuthenticateSession(ctx context.Context, token string) (security.Principal, error) {
	if a == nil || a.Auth == nil {
		return security.Principal{}, core.Newf(core.KindValidation, "authentication service is not configured")
	}
	return a.Auth.AuthenticateSession(token, "")
}

func (a *SecurityCouchAuth) Login(ctx context.Context, username, password string) (string, security.Principal, error) {
	p, err := a.AuthenticateBasic(ctx, username, password)
	if err != nil {
		return "", security.Principal{}, err
	}
	store := a.Auth.Store
	source := "admin"
	if user, found, lerr := store.Lookup(username, "admin"); lerr == nil && !found {
		if users, uerr := store.UsersInfo(username); uerr == nil && len(users) == 1 {
			source = users[0].Source
		}
	} else if lerr != nil {
		return "", security.Principal{}, lerr
	} else if found {
		_ = user
	}
	ttl := a.TTL
	if ttl <= 0 {
		ttl = 12 * time.Hour
	}
	token, err := a.Auth.IssueSession(security.Credential{Username: username, Source: source}, "couchdb", ttl)
	if err != nil {
		return "", security.Principal{}, err
	}
	return token, p, nil
}

func (a *SecurityCouchAuth) Logout(ctx context.Context, token string) error {
	if a == nil || a.Auth == nil || a.Auth.Store == nil || token == "" {
		return nil
	}
	users, err := a.Auth.Store.UsersInfo("*")
	if err != nil {
		return nil
	}
	for _, u := range users {
		_ = a.Auth.Store.RevokeSession(security.Credential{Username: u.Username, Source: u.Source}, token)
	}
	return nil
}

// CouchDBConfig configures the CouchDB-compatible HTTP frontend.
type CouchDBConfig struct {
	Engine      Engine
	Auth        CouchDBAuthenticator
	Authorize   func(principal security.Principal, resource string, action security.Action) bool
	Audit       *security.AuditLog
	RateLimiter *security.RateLimiter

	// AllowInsecureRemote permits plain-HTTP non-loopback connections (dev/tests).
	// Production deployments must terminate TLS for non-loopback listeners.
	AllowInsecureRemote bool
	AllowAnonymous      bool
	// Namespace maps a CouchDB database name to an engine db + collection.
	// Default: db = name, collection = "docs".
	Namespace func(db string) (engineDB, collection string)

	MaxAncestryDepth         int
	MaxConflictSiblings      int
	ConflictSiblingRetention time.Duration
	LongPollTimeout          time.Duration
	ChangePollInterval       time.Duration
	SessionTTL               time.Duration
	CookieName               string
	MaxBodyBytes             int64
	Now                      func() time.Time
}

// CouchDBServer implements the CouchDB Replication Protocol HTTP subset.
type CouchDBServer struct {
	cfg CouchDBConfig

	mu        sync.Mutex
	dbs       map[string]*couchDBState
	startedAt time.Time

	initOnce sync.Once
	mux      *http.ServeMux
}

type couchDBState struct {
	name    string
	created bool
	seq     uint64
	docs    map[string]*couchRevTree
	local   map[string]core.Document
	localN  map[string]int
	changes []couchChange
}

type couchRevNode struct {
	rev     string
	gen     int
	hash    string
	parent  string
	deleted bool
	body    core.Document
	at      time.Time
	hasBody bool
}

type couchRevTree struct {
	id     string
	nodes  map[string]*couchRevNode
	leaves map[string]bool
	winner string
}

type couchChange struct {
	Seq     uint64
	ID      string
	Rev     string
	Deleted bool
	At      time.Time
}

type couchCtxKey int

const couchPrincipalKey couchCtxKey = iota

func (s *CouchDBServer) now() time.Time {
	if s.cfg.Now != nil {
		return s.cfg.Now()
	}
	return time.Now()
}

func (s *CouchDBServer) maxAncestryDepth() int {
	if s.cfg.MaxAncestryDepth > 0 {
		return s.cfg.MaxAncestryDepth
	}
	return 1000
}

func (s *CouchDBServer) maxConflictSiblings() int {
	if s.cfg.MaxConflictSiblings > 0 {
		return s.cfg.MaxConflictSiblings
	}
	return 10
}

func (s *CouchDBServer) conflictRetention() time.Duration {
	if s.cfg.ConflictSiblingRetention > 0 {
		return s.cfg.ConflictSiblingRetention
	}
	return 30 * 24 * time.Hour
}

func (s *CouchDBServer) cookieName() string {
	if s.cfg.CookieName != "" {
		return s.cfg.CookieName
	}
	return "AuthSession"
}

func (s *CouchDBServer) longPollTimeout() time.Duration {
	if s.cfg.LongPollTimeout > 0 {
		return s.cfg.LongPollTimeout
	}
	return 60 * time.Second
}

func (s *CouchDBServer) pollInterval() time.Duration {
	if s.cfg.ChangePollInterval > 0 {
		return s.cfg.ChangePollInterval
	}
	return 25 * time.Millisecond
}

func (s *CouchDBServer) namespace(cdb string) (string, string) {
	if s.cfg.Namespace != nil {
		return s.cfg.Namespace(cdb)
	}
	return cdb, "docs"
}

// NewCouchDBServer creates the CouchDB-compatible server.
func NewCouchDBServer(cfg CouchDBConfig) *CouchDBServer {
	return &CouchDBServer{cfg: cfg, dbs: make(map[string]*couchDBState), startedAt: time.Now()}
}

func (s *CouchDBServer) init() {
	s.initOnce.Do(func() {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /", s.handleWelcome)
		mux.HandleFunc("GET /_session", s.handleSessionGet)
		mux.HandleFunc("POST /_session", s.handleSessionPost)
		mux.HandleFunc("DELETE /_session", s.handleSessionDelete)
		mux.HandleFunc("POST /_ensure_full_commit", s.handleEnsureFullCommit)

		mux.HandleFunc("GET /{db}", s.handleDBInfo)
		mux.HandleFunc("PUT /{db}", s.handleDBCreate)
		mux.HandleFunc("POST /{db}", s.handleDocPost)

		mux.HandleFunc("GET /{db}/_changes", s.handleChanges)
		mux.HandleFunc("POST /{db}/_revs_diff", s.handleRevsDiff)
		mux.HandleFunc("POST /{db}/_bulk_docs", s.handleBulkDocs)
		mux.HandleFunc("POST /{db}/_bulk_get", s.handleBulkGet)
		mux.HandleFunc("POST /{db}/_ensure_full_commit", s.handleEnsureFullCommit)
		mux.HandleFunc("GET /{db}/_local/{id}", s.handleLocalGet)
		mux.HandleFunc("PUT /{db}/_local/{id}", s.handleLocalPut)
		mux.HandleFunc("DELETE /{db}/_local/{id}", s.handleLocalDelete)

		mux.HandleFunc("GET /{db}/{docid...}", s.handleDocGet)
		mux.HandleFunc("PUT /{db}/{docid...}", s.handleDocPut)
		mux.HandleFunc("DELETE /{db}/{docid...}", s.handleDocDelete)
		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			writeCouchError(w, http.StatusNotFound, "not_found", "missing")
		})
		s.mux = mux
	})
}

// Handler returns the HTTP handler for the CouchDB-compatible API.
func (s *CouchDBServer) Handler() http.Handler {
	s.init()
	return http.HandlerFunc(s.serveHTTP)
}

// ServeHTTP implements http.Handler.
func (s *CouchDBServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.init()
	s.serveHTTP(w, r)
}

// ServeStream serves one connection accepted by the transport listener.
func (s *CouchDBServer) ServeStream(stream Stream) error {
	if stream == nil {
		return core.Newf(core.KindValidation, "nil connection stream")
	}
	conn := &couchStreamConn{stream: stream, done: make(chan struct{})}
	ln := &couchOneConnListener{conn: conn, done: conn.done}
	server := &http.Server{Handler: s.Handler()}
	err := server.Serve(ln)
	if errors.Is(err, net.ErrClosed) || errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// --- wiring helpers ---

var (
	defaultCouchMu     sync.RWMutex
	defaultCouchServer *CouchDBServer
)

// SetDefaultCouchDBServer configures the server used by ServeCouchDBConnection.
func SetDefaultCouchDBServer(s *CouchDBServer) {
	defaultCouchMu.Lock()
	defaultCouchServer = s
	defaultCouchMu.Unlock()
}

// DefaultCouchDBServer returns the configured default server, if any.
func DefaultCouchDBServer() *CouchDBServer {
	defaultCouchMu.RLock()
	defer defaultCouchMu.RUnlock()
	return defaultCouchServer
}

// ServeCouchDBConnection handles one CouchDB-compatible HTTP connection.
func ServeCouchDBConnection(stream Stream) error {
	srv := DefaultCouchDBServer()
	if srv == nil {
		srv = NewCouchDBServer(CouchDBConfig{AllowInsecureRemote: true})
	}
	return srv.ServeStream(stream)
}

type couchStreamConn struct {
	stream Stream
	once   sync.Once
	done   chan struct{}
}

func (c *couchStreamConn) Read(p []byte) (int, error)  { return c.stream.Read(p) }
func (c *couchStreamConn) Write(p []byte) (int, error) { return c.stream.Write(p) }
func (c *couchStreamConn) Close() error {
	err := c.stream.Close()
	c.once.Do(func() { close(c.done) })
	return err
}
func (c *couchStreamConn) LocalAddr() net.Addr              { return couchAddr("local") }
func (c *couchStreamConn) RemoteAddr() net.Addr             { return couchAddr("remote") }
func (c *couchStreamConn) SetDeadline(time.Time) error      { return nil }
func (c *couchStreamConn) SetReadDeadline(time.Time) error  { return nil }
func (c *couchStreamConn) SetWriteDeadline(time.Time) error { return nil }

type couchAddr string

func (a couchAddr) Network() string { return "tcp" }
func (a couchAddr) String() string  { return string(a) }

type couchOneConnListener struct {
	conn  net.Conn
	done  <-chan struct{}
	mu    sync.Mutex
	first bool
}

func (l *couchOneConnListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	if !l.first {
		l.first = true
		conn := l.conn
		l.mu.Unlock()
		return conn, nil
	}
	l.mu.Unlock()
	<-l.done
	return nil, net.ErrClosed
}

func (l *couchOneConnListener) Close() error   { return nil }
func (l *couchOneConnListener) Addr() net.Addr { return couchAddr("mkdocument") }

// --- HTTP plumbing: auth, errors, helpers ---

type couchError struct {
	status int
	name   string
	reason string
}

func (e *couchError) Error() string { return e.name + ": " + e.reason }

func couchErrf(status int, name, format string, args ...any) *couchError {
	return &couchError{status: status, name: name, reason: fmt.Sprintf(format, args...)}
}

func writeCouchJSON(w http.ResponseWriter, status int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		writeCouchError(w, http.StatusInternalServerError, "internal_server_error", "failed to encode response")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Server", "mkdocument-couchdb/1.0")
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

func writeCouchError(w http.ResponseWriter, status int, errName, reason string) {
	body, _ := json.Marshal(map[string]string{"error": errName, "reason": reason})
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Server", "mkdocument-couchdb/1.0")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func (s *CouchDBServer) writeErr(w http.ResponseWriter, err *couchError) {
	if err == nil {
		err = couchErrf(http.StatusInternalServerError, "internal_server_error", "unknown error")
	}
	writeCouchError(w, err.status, err.name, err.reason)
}

func couchPrincipal(r *http.Request) security.Principal {
	if p, ok := r.Context().Value(couchPrincipalKey).(security.Principal); ok {
		return p
	}
	return security.Principal{}
}

func couchClientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil {
		return host
	}
	return r.RemoteAddr
}

func couchIsLoopback(r *http.Request) bool {
	host := couchClientIP(r)
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (s *CouchDBServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	defer func() {
		if rec := recover(); rec != nil {
			writeCouchError(w, http.StatusInternalServerError, "internal_server_error", fmt.Sprintf("panic: %v", rec))
		}
	}()
	// CouchDB clients probe GET / without credentials.
	if r.URL.Path == "/" && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
		s.handleWelcome(w, r)
		return
	}
	if !s.cfg.AllowInsecureRemote && r.TLS == nil && !couchIsLoopback(r) {
		s.writeErr(w, couchErrf(http.StatusForbidden, "forbidden", "TLS is required for non-loopback connections"))
		return
	}
	principal, hadCreds, err := s.authenticate(r)
	if err != nil {
		if s.cfg.Audit != nil {
			_ = s.cfg.Audit.EmitAuth("[couchdb]", couchClientIP(r), "failure", map[string]any{"mechanism": "couchdb"})
		}
		writeCouchError(w, http.StatusUnauthorized, "unauthorized", "Name or password is incorrect.")
		return
	}
	sessionPath := r.URL.Path == "/_session"
	if !hadCreds && !sessionPath {
		if s.cfg.AllowAnonymous {
			principal = security.Principal{Name: "anonymous"}
		} else {
			writeCouchError(w, http.StatusUnauthorized, "unauthorized", "Authentication required.")
			return
		}
	}
	if s.cfg.RateLimiter != nil {
		key := principal.Name
		if key == "" {
			key = "ip:" + couchClientIP(r)
		}
		ok, wait := s.cfg.RateLimiter.Allow("couchdb", key, 1, 0, s.now().UnixMilli())
		if !ok {
			secs := (wait + 999) / 1000
			if secs < 1 {
				secs = 1
			}
			w.Header().Set("Retry-After", strconv.FormatInt(secs, 10))
			writeCouchError(w, http.StatusTooManyRequests, "too_many_requests", "rate limit exceeded")
			return
		}
	}
	ctx := context.WithValue(r.Context(), couchPrincipalKey, principal)
	s.mux.ServeHTTP(w, r.WithContext(ctx))
}

func (s *CouchDBServer) authenticate(r *http.Request) (security.Principal, bool, error) {
	if s.cfg.Auth == nil {
		return security.Principal{}, false, nil
	}
	if auth := r.Header.Get("Authorization"); auth != "" {
		if len(auth) < 6 || !strings.EqualFold(auth[:6], "basic ") {
			return security.Principal{}, true, core.Newf(core.KindValidation, "unsupported authorization scheme")
		}
		raw, derr := base64.StdEncoding.DecodeString(strings.TrimSpace(auth[6:]))
		if derr != nil {
			return security.Principal{}, true, core.Newf(core.KindValidation, "malformed basic credentials")
		}
		user, pass, ok := strings.Cut(string(raw), ":")
		if !ok {
			return security.Principal{}, true, core.Newf(core.KindValidation, "malformed basic credentials")
		}
		p, aerr := s.cfg.Auth.AuthenticateBasic(r.Context(), user, pass)
		if aerr != nil {
			return security.Principal{}, true, aerr
		}
		return p, true, nil
	}
	if c, cerr := r.Cookie(s.cookieName()); cerr == nil && c.Value != "" {
		p, aerr := s.cfg.Auth.AuthenticateSession(r.Context(), c.Value)
		if aerr != nil {
			return security.Principal{}, true, aerr
		}
		return p, true, nil
	}
	return security.Principal{}, false, nil
}

func (s *CouchDBServer) authorize(w http.ResponseWriter, r *http.Request, db string, action security.Action) bool {
	if s.cfg.Authorize == nil {
		return true
	}
	p := couchPrincipal(r)
	resource := db
	if resource == "" {
		resource = "*"
	}
	if !s.cfg.Authorize(p, resource, action) {
		writeCouchError(w, http.StatusForbidden, "forbidden", "You are not allowed to perform this operation.")
		return false
	}
	return true
}

func (s *CouchDBServer) audit(r *http.Request, db, id, action, outcome string) {
	if s.cfg.Audit == nil {
		return
	}
	p := couchPrincipal(r)
	resource := db
	if id != "" {
		resource = db + "/" + id
	}
	if resource == "" {
		resource = "couchdb"
	}
	_ = s.cfg.Audit.Emit(p.Name, couchClientIP(r), "couchdb."+action, resource, outcome, map[string]any{"action": action})
}

func (s *CouchDBServer) readJSONBody(w http.ResponseWriter, r *http.Request) (core.Document, *couchError) {
	maxBody := s.cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = 32 << 20
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	data, err := io.ReadAll(r.Body)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return nil, couchErrf(http.StatusRequestEntityTooLarge, "too_large", "request body is too large")
		}
		return nil, couchErrf(http.StatusBadRequest, "bad_request", "failed to read request body: %v", err)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return core.Document{}, nil
	}
	doc, err := codec.FromJSON(string(data))
	if err != nil {
		return nil, couchErrf(http.StatusBadRequest, "bad_request", "invalid JSON: %v", err)
	}
	return doc, nil
}

func couchDocGet(doc core.Document, key string) (core.Value, bool) {
	for i := range doc {
		if doc[i].Key == key {
			return doc[i].Value, true
		}
	}
	return core.Value{}, false
}

func couchDocSet(doc core.Document, key string, v core.Value) core.Document {
	for i := range doc {
		if doc[i].Key == key {
			doc[i].Value = v
			return doc
		}
	}
	return append(doc, core.Field{Key: key, Value: v})
}

func couchDocRemove(doc core.Document, key string) core.Document {
	out := make(core.Document, 0, len(doc))
	for _, f := range doc {
		if f.Key != key {
			out = append(out, f)
		}
	}
	return out
}

func couchString(doc core.Document, key string) string {
	if v, ok := couchDocGet(doc, key); ok && v.Kind == core.KindString {
		return v.Str
	}
	return ""
}

func couchBool(doc core.Document, key string) bool {
	if v, ok := couchDocGet(doc, key); ok && v.Kind == core.KindBool {
		return v.Bool
	}
	return false
}

func couchStr(s string) core.Value { return core.Value{Kind: core.KindString, Str: s} }

func couchDocJSON(doc core.Document) (json.RawMessage, error) {
	s, err := codec.ToRelaxedJSON(doc)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(s), nil
}

// --- revision mapping ---

func parseCouchRev(rev string) (gen int, hash string, ok bool) {
	i := strings.IndexByte(rev, '-')
	if i <= 0 || i == len(rev)-1 {
		return 0, "", false
	}
	gen, err := strconv.Atoi(rev[:i])
	if err != nil || gen < 1 {
		return 0, "", false
	}
	hash = rev[i+1:]
	for _, c := range hash {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') || (c >= 'g' && c <= 'z')) {
			return 0, "", false
		}
	}
	return gen, hash, true
}

func couchControlField(key string) bool {
	switch key {
	case "_rev", "_revisions", "_conflicts", "_deleted", "_revs_info", "_local_seq":
		return true
	}
	return false
}

func normalizeCouchDoc(doc core.Document, id string) core.Document {
	out := make(core.Document, 0, len(doc)+1)
	hasID := false
	for _, f := range doc {
		if couchControlField(f.Key) {
			continue
		}
		if f.Key == "_id" {
			hasID = true
		}
		out = append(out, core.Field{Key: f.Key, Value: f.Value.Clone()})
	}
	if id != "" || !hasID {
		out = couchDocSet(out, "_id", couchStr(id))
	}
	return out
}

func sortCouchDoc(doc core.Document) core.Document {
	out := make(core.Document, len(doc))
	for i, f := range doc {
		out[i] = core.Field{Key: f.Key, Value: sortCouchValue(f.Value)}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

func sortCouchValue(v core.Value) core.Value {
	switch v.Kind {
	case core.KindDocument:
		v.Doc = sortCouchDoc(v.Doc)
	case core.KindArray:
		arr := make([]core.Value, len(v.Array))
		for i, el := range v.Array {
			arr[i] = sortCouchValue(el)
		}
		v.Array = arr
	}
	return v
}

func canonicalCouchBytes(body core.Document, deleted bool) []byte {
	canon := sortCouchDoc(body)
	if deleted {
		canon = couchDocSet(canon, "_deleted", core.Value{Kind: core.KindBool, Bool: true})
		// _deleted sorts before most fields after sorting; re-sort for determinism.
		canon = sortCouchDoc(canon)
	}
	b, err := codec.EncodeBSON(canon)
	if err != nil {
		// Fall back to canonical extended JSON; BSON encoding only fails for
		// unsupported value shapes which are rejected earlier.
		s, _ := codec.ToExtendedJSON(canon)
		return []byte(s)
	}
	return b
}

func computeCouchRev(gen int, body core.Document, deleted bool, parentHash string) (rev, hash string) {
	h := sha256.New()
	h.Write(canonicalCouchBytes(body, deleted))
	if parentHash != "" {
		h.Write([]byte(parentHash))
	}
	sum := hex.EncodeToString(h.Sum(nil))
	hash = sum[:32]
	return fmt.Sprintf("%d-%s", gen, hash), hash
}

func validateCouchAttachments(doc core.Document) *couchError {
	v, ok := couchDocGet(doc, "_attachments")
	if !ok || v.Kind == core.KindNull {
		return nil
	}
	if v.Kind != core.KindDocument {
		return couchErrf(http.StatusBadRequest, "bad_request", "Invalid _attachments field")
	}
	for _, f := range v.Doc {
		if f.Value.Kind != core.KindDocument {
			return couchErrf(http.StatusBadRequest, "bad_request", "Invalid attachment %q", f.Key)
		}
		if data, ok := couchDocGet(f.Value.Doc, "data"); ok && data.Kind == core.KindString {
			cleaned := strings.TrimSpace(data.Str)
			if _, err := base64.StdEncoding.DecodeString(cleaned); err != nil {
				return couchErrf(http.StatusBadRequest, "bad_request", "Invalid base64 attachment data for %q", f.Key)
			}
		}
	}
	return nil
}

// --- revision tree helpers ---

func cloneCouchTree(t *couchRevTree) *couchRevTree {
	if t == nil {
		return &couchRevTree{nodes: map[string]*couchRevNode{}, leaves: map[string]bool{}}
	}
	out := &couchRevTree{id: t.id, nodes: make(map[string]*couchRevNode, len(t.nodes)), leaves: make(map[string]bool, len(t.leaves)), winner: t.winner}
	for k, n := range t.nodes {
		cp := *n
		cp.body = n.body.Clone()
		out.nodes[k] = &cp
	}
	for k, v := range t.leaves {
		out.leaves[k] = v
	}
	return out
}

func revLess(a, b string) bool {
	// CouchDB revision ordering: generation first, then hash lexicographically.
	ag, ah, _ := parseCouchRev(a)
	bg, bh, _ := parseCouchRev(b)
	if ag != bg {
		return ag < bg
	}
	return ah < bh
}

func isLeaf(t *couchRevTree, rev string) bool { return t.leaves[rev] }

func pickCouchWinner(t *couchRevTree) string {
	var best string
	var bestNode *couchRevNode
	for rev := range t.leaves {
		n := t.nodes[rev]
		if n == nil {
			continue
		}
		if bestNode == nil {
			best, bestNode = rev, n
			continue
		}
		if bestNode.deleted != n.deleted {
			if bestNode.deleted && !n.deleted {
				best, bestNode = rev, n
			}
			continue
		}
		if revLess(best, rev) {
			best, bestNode = rev, n
		}
	}
	return best
}

func (t *couchRevTree) siblingLeaves() []string {
	if t.winner == "" {
		return nil
	}
	out := make([]string, 0, len(t.leaves))
	for rev := range t.leaves {
		if rev != t.winner {
			out = append(out, rev)
		}
	}
	sort.Slice(out, func(i, j int) bool { return revLess(out[i], out[j]) })
	return out
}

func (t *couchRevTree) ancestry(rev string, maxDepth int) []string {
	var out []string
	cur := rev
	seen := map[string]bool{}
	for cur != "" && len(out) < maxDepth {
		if seen[cur] {
			break
		}
		seen[cur] = true
		n := t.nodes[cur]
		if n == nil {
			break
		}
		out = append(out, n.hash)
		cur = n.parent
	}
	return out
}

// pruneTree drops expired non-winning conflict leaves and ancestors beyond
// maxDepth from every remaining leaf. Winner is recomputed afterwards.
func (s *CouchDBServer) pruneTreeLocked(t *couchRevTree, now time.Time) {
	if len(t.nodes) == 0 {
		return
	}
	// Determine current winner before dropping expired siblings.
	if t.winner == "" || t.nodes[t.winner] == nil {
		t.winner = pickCouchWinner(t)
	}
	retention := s.conflictRetention()
	for rev := range t.leaves {
		if rev == t.winner {
			continue
		}
		n := t.nodes[rev]
		if n == nil {
			delete(t.leaves, rev)
			continue
		}
		if retention > 0 && !n.at.IsZero() && now.Sub(n.at) > retention {
			delete(t.leaves, rev)
		}
	}
	if len(t.leaves) == 0 && t.winner != "" {
		t.leaves[t.winner] = true
	}
	// Keep only nodes within maxDepth generations of a live leaf.
	maxDepth := s.maxAncestryDepth()
	keep := map[string]bool{}
	for leaf := range t.leaves {
		cur := leaf
		depth := 0
		for cur != "" && depth < maxDepth {
			if keep[cur] {
				break
			}
			keep[cur] = true
			n := t.nodes[cur]
			if n == nil {
				break
			}
			cur = n.parent
			depth++
		}
	}
	for rev := range t.nodes {
		if !keep[rev] {
			delete(t.nodes, rev)
		}
	}
	for rev := range t.leaves {
		if t.nodes[rev] == nil {
			delete(t.leaves, rev)
		}
	}
	if len(t.leaves) == 0 {
		t.winner = ""
	} else {
		t.winner = pickCouchWinner(t)
	}
}

// --- engine adapter ---

func (s *CouchDBServer) runEngineLocked(ctx context.Context, dbName, cmd string, args core.Document) (core.Document, error) {
	if s.cfg.Engine == nil {
		return nil, core.Newf(core.KindUnsupported, "couchdb engine is not configured")
	}
	rawArgs, err := codec.EncodeBSON(args)
	if err != nil {
		return nil, err
	}
	engDB, engColl := s.namespace(dbName)
	_ = engColl
	replyBytes, err := s.cfg.Engine.RunCommand(ctx, &Session{}, engDB, cmd, WireDoc(rawArgs))
	if err != nil {
		return nil, err
	}
	reply, err := codec.DecodeBSON(replyBytes)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "engine returned malformed BSON reply")
	}
	if okv, ok := couchDocGet(reply, "ok"); ok {
		failed := false
		switch okv.Kind {
		case core.KindBool:
			failed = !okv.Bool
		case core.KindInt32:
			failed = okv.Int32 == 0
		case core.KindInt64:
			failed = okv.Int64 == 0
		case core.KindDouble:
			failed = okv.Double == 0
		}
		if failed {
			msg := "engine command " + cmd + " failed"
			if mv, ok := couchDocGet(reply, "errmsg"); ok && mv.Kind == core.KindString && mv.Str != "" {
				msg = mv.Str
			}
			return nil, core.Newf(core.KindInternal, "%s", msg)
		}
	}
	return reply, nil
}

func extractCouchBatch(reply core.Document, keys ...string) []core.Document {
	var out []core.Document
	if cv, ok := couchDocGet(reply, "cursor"); ok && cv.Kind == core.KindDocument {
		for _, key := range keys {
			if bv, ok := couchDocGet(cv.Doc, key); ok && bv.Kind == core.KindArray {
				for _, item := range bv.Array {
					if item.Kind == core.KindDocument {
						out = append(out, item.Doc.Clone())
					}
				}
				return out
			}
		}
	}
	for _, key := range keys {
		if bv, ok := couchDocGet(reply, key); ok && bv.Kind == core.KindArray {
			for _, item := range bv.Array {
				if item.Kind == core.KindDocument {
					out = append(out, item.Doc.Clone())
				}
			}
			return out
		}
	}
	return out
}

func (s *CouchDBServer) engineFindLocked(ctx context.Context, cdb, id string) (core.Document, bool, error) {
	engDB, engColl := s.namespace(cdb)
	args := core.Document{
		{Key: "find", Value: couchStr(engColl)},
		{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "_id", Value: couchStr(id)}}}},
		{Key: "limit", Value: core.Value{Kind: core.KindInt64, Int64: 1}},
	}
	reply, err := s.runEngineLocked(ctx, cdb, "find", args)
	if err != nil {
		return nil, false, err
	}
	_ = engDB
	docs := extractCouchBatch(reply, "firstBatch", "documents")
	if len(docs) == 0 {
		return nil, false, nil
	}
	return docs[0], true, nil
}

func (s *CouchDBServer) engineWriteWinnerLocked(ctx context.Context, cdb string, t *couchRevTree) error {
	if t == nil || t.winner == "" {
		return nil
	}
	n := t.nodes[t.winner]
	if n == nil {
		return nil
	}
	engDB, engColl := s.namespace(cdb)
	_ = engDB
	if n.deleted {
		args := core.Document{
			{Key: "delete", Value: couchStr(engColl)},
			{Key: "deletes", Value: core.Value{Kind: core.KindArray, Array: []core.Value{{Kind: core.KindDocument, Doc: core.Document{
				{Key: "q", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "_id", Value: couchStr(t.id)}}}},
				{Key: "limit", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
			}}}}},
		}
		_, err := s.runEngineLocked(ctx, cdb, "delete", args)
		return err
	}
	doc := n.body.Clone()
	doc = couchDocSet(doc, "_id", couchStr(t.id))
	doc = couchDocSet(doc, "_rev", couchStr(n.rev))
	args := core.Document{
		{Key: "update", Value: couchStr(engColl)},
		{Key: "updates", Value: core.Value{Kind: core.KindArray, Array: []core.Value{{Kind: core.KindDocument, Doc: core.Document{
			{Key: "q", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "_id", Value: couchStr(t.id)}}}},
			{Key: "u", Value: core.Value{Kind: core.KindDocument, Doc: doc}},
			{Key: "upsert", Value: core.Value{Kind: core.KindBool, Bool: true}},
			{Key: "multi", Value: core.Value{Kind: core.KindBool, Bool: false}},
		}}}}},
		{Key: "ordered", Value: core.Value{Kind: core.KindBool, Bool: true}},
	}
	_, err := s.runEngineLocked(ctx, cdb, "update", args)
	return err
}

// ensureTreeLocked returns the revision tree for id, hydrating it from the
// engine when a document exists outside this server instance.
func (s *CouchDBServer) ensureTreeLocked(ctx context.Context, db *couchDBState, id string) (*couchRevTree, error) {
	if t := db.docs[id]; t != nil {
		return t, nil
	}
	doc, found, err := s.engineFindLocked(ctx, db.name, id)
	if err != nil {
		// An engine may not be able to look up a not-yet-existing document.
		return nil, nil
	}
	if !found {
		return nil, nil
	}
	t := &couchRevTree{id: id, nodes: map[string]*couchRevNode{}, leaves: map[string]bool{}}
	body := normalizeCouchDoc(doc, id)
	rev := ""
	if rv, ok := couchDocGet(doc, "_rev"); ok && rv.Kind == core.KindString {
		rev = rv.Str
	}
	gen, hash, ok := parseCouchRev(rev)
	if !ok {
		rev, hash = computeCouchRev(1, body, false, "")
		gen = 1
	}
	deleted := couchBool(doc, "_deleted")
	node := &couchRevNode{rev: rev, gen: gen, hash: hash, deleted: deleted, body: body, at: s.now(), hasBody: true}
	t.nodes[rev] = node
	t.leaves[rev] = true
	t.winner = rev
	return t, nil
}

func (s *CouchDBServer) getOrCreateDBLocked(name string, create bool) *couchDBState {
	db := s.dbs[name]
	if db == nil {
		if !create {
			return nil
		}
		db = &couchDBState{name: name, docs: map[string]*couchRevTree{}, local: map[string]core.Document{}, localN: map[string]int{}}
		s.dbs[name] = db
	}
	return db
}

func (s *CouchDBServer) requireDB(w http.ResponseWriter, r *http.Request, name string) *couchDBState {
	s.mu.Lock()
	db := s.dbs[name]
	s.mu.Unlock()
	if db == nil {
		writeCouchError(w, http.StatusNotFound, "not_found", "Database does not exist.")
		return nil
	}
	return db
}

// --- revision apply operations ---

type couchApplyOutcome struct {
	rev      string
	change   bool
	winner   string
	deleted  bool
	noChange bool
}

// applyLocalEdit creates a child revision of parentRev (new_edits=true).
func (s *CouchDBServer) applyLocalEdit(ctx context.Context, dbName, id string, body core.Document, deleted bool, parentRev string) (couchApplyOutcome, *couchError) {
	s.mu.Lock()
	defer s.mu.Unlock()
	db := s.getOrCreateDBLocked(dbName, true)
	existing, err := s.ensureTreeLocked(ctx, db, id)
	if err != nil {
		return couchApplyOutcome{}, couchErrf(http.StatusInternalServerError, "internal_server_error", "failed to load document: %v", err)
	}
	var tree *couchRevTree
	if existing != nil {
		tree = cloneCouchTree(existing)
	} else {
		tree = &couchRevTree{id: id, nodes: map[string]*couchRevNode{}, leaves: map[string]bool{}}
	}
	if len(tree.leaves) > 0 {
		if parentRev == "" {
			return couchApplyOutcome{}, couchErrf(http.StatusConflict, "conflict", "Document update conflict.")
		}
		parent := tree.nodes[parentRev]
		if parent == nil || !tree.leaves[parentRev] {
			return couchApplyOutcome{}, couchErrf(http.StatusConflict, "conflict", "Document update conflict.")
		}
	}
	if parentRev != "" {
		if _, _, ok := parseCouchRev(parentRev); !ok {
			return couchApplyOutcome{}, couchErrf(http.StatusBadRequest, "bad_request", "Invalid rev format")
		}
		if tree.nodes[parentRev] == nil || !tree.leaves[parentRev] {
			return couchApplyOutcome{}, couchErrf(http.StatusConflict, "conflict", "Document update conflict.")
		}
	}
	parentHash := ""
	gen := 1
	if parentRev != "" {
		parent := tree.nodes[parentRev]
		parentHash = parent.hash
		gen = parent.gen + 1
	}
	newRev, hash := computeCouchRev(gen, body, deleted, parentHash)
	if tree.nodes[newRev] != nil {
		// Retried identical edit: idempotent success.
		return couchApplyOutcome{rev: newRev, winner: tree.winner, noChange: true}, nil
	}
	node := &couchRevNode{rev: newRev, gen: gen, hash: hash, parent: parentRev, deleted: deleted, body: body.Clone(), at: s.now(), hasBody: true}
	tree.nodes[newRev] = node
	if parentRev != "" {
		delete(tree.leaves, parentRev)
	}
	tree.leaves[newRev] = true
	if capErr := s.checkConflictCapLocked(tree, s.now()); capErr != nil {
		return couchApplyOutcome{}, capErr
	}
	oldWinner := ""
	if existing != nil {
		oldWinner = existing.winner
	}
	s.pruneTreeLocked(tree, s.now())
	tree.winner = pickCouchWinner(tree)
	winnerChanged := tree.winner != oldWinner
	if winnerChanged || existing == nil {
		if err := s.engineWriteWinnerLocked(ctx, dbName, tree); err != nil {
			return couchApplyOutcome{}, couchErrf(http.StatusInternalServerError, "internal_server_error", "backing store write failed: %v", err)
		}
	}
	db.docs[id] = tree
	wnode := tree.nodes[tree.winner]
	changed := winnerChanged || existing == nil
	if changed {
		db.seq++
		db.changes = append(db.changes, couchChange{Seq: db.seq, ID: id, Rev: tree.winner, Deleted: wnode != nil && wnode.deleted, At: s.now()})
	}
	return couchApplyOutcome{rev: newRev, change: changed, winner: tree.winner, deleted: wnode != nil && wnode.deleted}, nil
}

func (s *CouchDBServer) checkConflictCapLocked(tree *couchRevTree, now time.Time) *couchError {
	winner := pickCouchWinner(tree)
	if winner == "" {
		winner = tree.winner
	}
	// Expired siblings do not count against the cap.
	retention := s.conflictRetention()
	siblings := 0
	for rev := range tree.leaves {
		if rev == winner {
			continue
		}
		n := tree.nodes[rev]
		if n == nil {
			continue
		}
		if retention > 0 && !n.at.IsZero() && now.Sub(n.at) > retention {
			continue
		}
		siblings++
	}
	maxSiblings := s.maxConflictSiblings()
	if siblings > maxSiblings {
		return couchErrf(http.StatusConflict, "conflict", "conflict sibling cap exceeded (max %d)", maxSiblings)
	}
	return nil
}

type couchAncestry struct {
	start int
	ids   []string
}

func parseCouchRevisions(doc core.Document) (*couchAncestry, *couchError) {
	v, ok := couchDocGet(doc, "_revisions")
	if !ok || v.Kind == core.KindNull {
		return nil, nil
	}
	if v.Kind != core.KindDocument {
		return nil, couchErrf(http.StatusBadRequest, "bad_request", "Invalid _revisions field")
	}
	startV, hasStart := couchDocGet(v.Doc, "start")
	idsV, hasIDs := couchDocGet(v.Doc, "ids")
	if !hasStart || !hasIDs || idsV.Kind != core.KindArray {
		return nil, couchErrf(http.StatusBadRequest, "bad_request", "Invalid _revisions field")
	}
	var start int
	switch startV.Kind {
	case core.KindInt32:
		start = int(startV.Int32)
	case core.KindInt64:
		start = int(startV.Int64)
	case core.KindDouble:
		start = int(startV.Double)
	default:
		return nil, couchErrf(http.StatusBadRequest, "bad_request", "Invalid _revisions.start")
	}
	if start < 1 || len(idsV.Array) == 0 || len(idsV.Array) > 100000 {
		return nil, couchErrf(http.StatusBadRequest, "bad_request", "Invalid _revisions")
	}
	anc := &couchAncestry{start: start}
	for _, item := range idsV.Array {
		if item.Kind != core.KindString || item.Str == "" {
			return nil, couchErrf(http.StatusBadRequest, "bad_request", "Invalid _revisions.ids")
		}
		anc.ids = append(anc.ids, item.Str)
	}
	return anc, nil
}

// applyExplicitEdit stores a client-supplied revision (new_edits=false).
func (s *CouchDBServer) applyExplicitEdit(ctx context.Context, dbName, id string, body core.Document, deleted bool, rev string, anc *couchAncestry) (couchApplyOutcome, *couchError) {
	gen, hash, ok := parseCouchRev(rev)
	if !ok {
		return couchApplyOutcome{}, couchErrf(http.StatusBadRequest, "bad_request", "Invalid rev format %q", rev)
	}
	if anc != nil {
		if anc.start != gen || anc.ids[0] != hash {
			return couchApplyOutcome{}, couchErrf(http.StatusBadRequest, "bad_request", "Invalid _revisions for rev %q", rev)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	db := s.getOrCreateDBLocked(dbName, true)
	existing, err := s.ensureTreeLocked(ctx, db, id)
	if err != nil {
		return couchApplyOutcome{}, couchErrf(http.StatusInternalServerError, "internal_server_error", "failed to load document: %v", err)
	}
	var tree *couchRevTree
	if existing != nil {
		tree = cloneCouchTree(existing)
	} else {
		tree = &couchRevTree{id: id, nodes: map[string]*couchRevNode{}, leaves: map[string]bool{}}
	}
	parentRev := ""
	// Materialize ancestor chain stubs from _revisions (newest-to-oldest).
	// The leaf (i == 0) is handled below; only its ancestors become stubs.
	if anc != nil {
		for i, h := range anc.ids {
			if i == 0 {
				continue
			}
			g := anc.start - i
			if g < 1 {
				break
			}
			arev := fmt.Sprintf("%d-%s", g, h)
			if tree.nodes[arev] == nil {
				parentOf := ""
				if i+1 < len(anc.ids) {
					parentOf = fmt.Sprintf("%d-%s", g-1, anc.ids[i+1])
				}
				tree.nodes[arev] = &couchRevNode{rev: arev, gen: g, hash: h, parent: parentOf, at: s.now()}
			}
		}
		if len(anc.ids) > 1 {
			parentRev = fmt.Sprintf("%d-%s", anc.start-1, anc.ids[1])
		}
	}
	if existingNode := tree.nodes[rev]; existingNode != nil && existingNode.hasBody {
		// A repeated upload of an already stored revision is idempotent.
		return couchApplyOutcome{rev: rev, winner: tree.winner, noChange: true}, nil
	}
	if tree.nodes[rev] == nil {
		tree.nodes[rev] = &couchRevNode{rev: rev, gen: gen, hash: hash, parent: parentRev, at: s.now()}
	}
	node := tree.nodes[rev]
	node.deleted = deleted
	node.body = body.Clone()
	node.hasBody = true
	node.at = s.now()
	if node.parent == "" && parentRev != "" {
		node.parent = parentRev
	}
	if node.parent != "" {
		delete(tree.leaves, node.parent)
	}
	tree.leaves[rev] = true
	if capErr := s.checkConflictCapLocked(tree, s.now()); capErr != nil {
		return couchApplyOutcome{}, capErr
	}
	oldWinner := ""
	if existing != nil {
		oldWinner = existing.winner
	}
	s.pruneTreeLocked(tree, s.now())
	tree.winner = pickCouchWinner(tree)
	winnerChanged := tree.winner != oldWinner
	if winnerChanged {
		if err := s.engineWriteWinnerLocked(ctx, dbName, tree); err != nil {
			return couchApplyOutcome{}, couchErrf(http.StatusInternalServerError, "internal_server_error", "backing store write failed: %v", err)
		}
	}
	db.docs[id] = tree
	wnode := tree.nodes[tree.winner]
	db.seq++
	db.changes = append(db.changes, couchChange{Seq: db.seq, ID: id, Rev: tree.winner, Deleted: wnode != nil && wnode.deleted, At: s.now()})
	return couchApplyOutcome{rev: rev, change: true, winner: tree.winner, deleted: wnode != nil && wnode.deleted}, nil
}

// --- document rendering ---

func (s *CouchDBServer) renderCouchDoc(t *couchRevTree, node *couchRevNode, includeRevs, includeConflicts bool) core.Document {
	doc := node.body.Clone()
	doc = couchDocSet(doc, "_id", couchStr(t.id))
	doc = couchDocSet(doc, "_rev", couchStr(node.rev))
	if node.deleted {
		doc = couchDocSet(doc, "_deleted", core.Value{Kind: core.KindBool, Bool: true})
	} else {
		doc = couchDocRemove(doc, "_deleted")
	}
	if includeRevs {
		ids := t.ancestry(node.rev, s.maxAncestryDepth())
		start := node.gen
		arr := make([]core.Value, len(ids))
		for i, h := range ids {
			arr[i] = couchStr(h)
		}
		revs := core.Document{
			{Key: "start", Value: core.Value{Kind: core.KindInt32, Int32: int32(start)}},
			{Key: "ids", Value: core.Value{Kind: core.KindArray, Array: arr}},
		}
		doc = couchDocSet(doc, "_revisions", core.Value{Kind: core.KindDocument, Doc: revs})
	}
	if includeConflicts {
		siblings := t.siblingLeaves()
		if len(siblings) > 0 {
			arr := make([]core.Value, len(siblings))
			for i, r := range siblings {
				arr[i] = couchStr(r)
			}
			doc = couchDocSet(doc, "_conflicts", core.Value{Kind: core.KindArray, Array: arr})
		}
	}
	return doc
}

func newCouchUUID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%032x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

// --- welcome and session endpoints ---

func (s *CouchDBServer) handleWelcome(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Server", "mkdocument-couchdb/1.0")
		w.WriteHeader(http.StatusOK)
		return
	}
	resp := map[string]any{
		"couchdb": "Welcome",
		"version": "3.3.3",
		"git_sha": "mkdocument",
		"uuid":    newCouchUUID(),
		"features": []string{
			"access-ready", "partitioned", "pluggable-storage-engines", "reshard", "scheduler",
		},
		"vendor": map[string]string{"name": "mkdocument"},
	}
	writeCouchJSON(w, http.StatusOK, resp)
}

func (s *CouchDBServer) handleSessionGet(w http.ResponseWriter, r *http.Request) {
	p := couchPrincipal(r)
	var name any
	roles := []string{}
	if p.Name != "" && p.Name != "anonymous" {
		name = p.Name
		roles = append(roles, p.Roles...)
	}
	resp := map[string]any{
		"ok": true,
		"userCtx": map[string]any{
			"name":  name,
			"roles": roles,
		},
		"info": map[string]any{
			"authentication_db":       "_users",
			"authentication_handlers": []string{"cookie", "default"},
			"authenticated":           "default",
		},
	}
	writeCouchJSON(w, http.StatusOK, resp)
}

func (s *CouchDBServer) handleSessionPost(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Auth == nil {
		writeCouchError(w, http.StatusNotImplemented, "unsupported", "authentication is not configured")
		return
	}
	// Accept application/json or application/x-www-form-urlencoded bodies.
	ct := r.Header.Get("Content-Type")
	username, password := "", ""
	if strings.HasPrefix(strings.ToLower(ct), "application/x-www-form-urlencoded") {
		maxBody := s.cfg.MaxBodyBytes
		if maxBody <= 0 {
			maxBody = 1 << 20
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		if err := r.ParseForm(); err != nil {
			writeCouchError(w, http.StatusBadRequest, "bad_request", "invalid form body")
			return
		}
		username = r.FormValue("name")
		password = r.FormValue("password")
	} else {
		doc, cerr := s.readJSONBody(w, r)
		if cerr != nil {
			s.writeErr(w, cerr)
			return
		}
		username = couchString(doc, "name")
		password = couchString(doc, "password")
	}
	if username == "" || password == "" {
		writeCouchError(w, http.StatusBadRequest, "bad_request", "name and password are required")
		return
	}
	token, p, err := s.cfg.Auth.Login(r.Context(), username, password)
	if err != nil {
		if s.cfg.Audit != nil {
			_ = s.cfg.Audit.EmitAuth(username, couchClientIP(r), "failure", map[string]any{"mechanism": "couchdb_session"})
		}
		writeCouchError(w, http.StatusUnauthorized, "unauthorized", "Name or password is incorrect.")
		return
	}
	ttl := s.cfg.SessionTTL
	if ttl <= 0 {
		ttl = 12 * time.Hour
	}
	http.SetCookie(w, &http.Cookie{
		Name:     s.cookieName(),
		Value:    token,
		Path:     "/",
		HttpOnly: true,
		Secure:   true,
		SameSite: http.SameSiteStrictMode,
		MaxAge:   int(ttl.Seconds()),
	})
	if s.cfg.Audit != nil {
		_ = s.cfg.Audit.EmitAuth(p.Name, couchClientIP(r), "success", map[string]any{"mechanism": "couchdb_session"})
	}
	writeCouchJSON(w, http.StatusOK, map[string]any{"ok": true, "name": p.Name, "roles": append([]string{}, p.Roles...)})
}

func (s *CouchDBServer) handleSessionDelete(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Auth != nil {
		if c, err := r.Cookie(s.cookieName()); err == nil && c.Value != "" {
			_ = s.cfg.Auth.Logout(r.Context(), c.Value)
		}
	}
	http.SetCookie(w, &http.Cookie{Name: s.cookieName(), Value: "", Path: "/", HttpOnly: true, Secure: true, SameSite: http.SameSiteStrictMode, MaxAge: -1})
	writeCouchJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *CouchDBServer) handleEnsureFullCommit(w http.ResponseWriter, r *http.Request) {
	writeCouchJSON(w, http.StatusOK, map[string]any{"ok": true, "instance_start_time": "0"})
}

// --- database endpoints ---

func validCouchDBName(name string) bool {
	if name == "" || len(name) > 238 {
		return false
	}
	if name[0] == '_' {
		return false
	}
	for _, c := range name {
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '$' || c == '(' || c == ')' || c == '+' || c == '-' || c == '/' {
			continue
		}
		return false
	}
	return true
}

func (s *CouchDBServer) handleDBHead(w http.ResponseWriter, r *http.Request) {
	// Require authentication before probing database existence.
	p := couchPrincipal(r)
	if p.Name == "" && !s.cfg.AllowAnonymous {
		writeCouchError(w, http.StatusUnauthorized, "unauthorized", "Authentication required.")
		return
	}
	dbName := r.PathValue("db")
	s.mu.Lock()
	db := s.dbs[dbName]
	s.mu.Unlock()
	if db == nil {
		w.Header().Set("Server", "mkdocument-couchdb/1.0")
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Server", "mkdocument-couchdb/1.0")
	w.WriteHeader(http.StatusOK)
}

func (s *CouchDBServer) dbInfoLocked(db *couchDBState) map[string]any {
	live, deleted := 0, 0
	for _, t := range db.docs {
		if t.winner == "" {
			continue
		}
		if n := t.nodes[t.winner]; n != nil && n.deleted {
			deleted++
		} else {
			live++
		}
	}
	return map[string]any{
		"db_name":              db.name,
		"doc_count":            live,
		"doc_del_count":        deleted,
		"update_seq":           db.seq,
		"purge_seq":            0,
		"compact_running":      false,
		"sizes":                map[string]any{"file": 0, "external": 0, "active": 0},
		"disk_format_version":  8,
		"committed_update_seq": db.seq,
		"instance_start_time":  "0",
		"cluster":              map[string]any{"q": 1, "n": 1, "w": 1, "r": 1},
	}
}

func (s *CouchDBServer) handleDBInfo(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodHead {
		s.handleDBHead(w, r)
		return
	}
	dbName := r.PathValue("db")
	if !s.authorize(w, r, dbName, security.ActionFind) {
		return
	}
	s.mu.Lock()
	db := s.dbs[dbName]
	var info map[string]any
	if db != nil {
		info = s.dbInfoLocked(db)
	}
	s.mu.Unlock()
	if info == nil {
		writeCouchError(w, http.StatusNotFound, "not_found", "Database does not exist.")
		return
	}
	writeCouchJSON(w, http.StatusOK, info)
}

func (s *CouchDBServer) handleDBCreate(w http.ResponseWriter, r *http.Request) {
	dbName := r.PathValue("db")
	if !s.authorize(w, r, "*", security.ActionCreateCollection) {
		return
	}
	if !validCouchDBName(dbName) {
		writeCouchError(w, http.StatusBadRequest, "illegal_database_name", "Name: '"+dbName+"'. Only lowercase characters (a-z), digits (0-9), and any of the characters _, $, (, ), +, -, and / are allowed. Must begin with a letter.")
		return
	}
	s.mu.Lock()
	if _, exists := s.dbs[dbName]; exists {
		s.mu.Unlock()
		writeCouchError(w, http.StatusPreconditionFailed, "file_exists", "The database could not be created, the file already exists.")
		return
	}
	s.dbs[dbName] = &couchDBState{name: dbName, created: true, docs: map[string]*couchRevTree{}, local: map[string]core.Document{}, localN: map[string]int{}}
	s.mu.Unlock()
	s.audit(r, dbName, "", "db_create", "success")
	writeCouchJSON(w, http.StatusCreated, map[string]any{"ok": true})
}

// --- document endpoints ---

func docIDFromPath(r *http.Request) (string, *couchError) {
	id := r.PathValue("docid")
	if id == "" {
		return "", couchErrf(http.StatusBadRequest, "bad_request", "document id is required")
	}
	if strings.HasPrefix(id, "_") && !strings.HasPrefix(id, "_design/") && !strings.HasPrefix(id, "_local/") {
		return "", couchErrf(http.StatusBadRequest, "bad_request", "Only reserved document ids may start with underscore.")
	}
	return id, nil
}

func queryNewEdits(r *http.Request, body core.Document) (bool, *couchError) {
	raw := r.URL.Query().Get("new_edits")
	if raw == "" {
		if v, ok := couchDocGet(body, "new_edits"); ok && v.Kind == core.KindBool {
			return v.Bool, nil
		}
		return true, nil
	}
	switch strings.ToLower(raw) {
	case "true", "1":
		return true, nil
	case "false", "0":
		return false, nil
	}
	return true, couchErrf(http.StatusBadRequest, "bad_request", "Invalid new_edits parameter")
}

func requireDBForWrite(s *CouchDBServer, w http.ResponseWriter, r *http.Request, dbName string) bool {
	if !validCouchDBName(dbName) {
		writeCouchError(w, http.StatusBadRequest, "illegal_database_name", "invalid database name")
		return false
	}
	s.mu.Lock()
	if _, exists := s.dbs[dbName]; !exists {
		s.dbs[dbName] = &couchDBState{name: dbName, created: true, docs: map[string]*couchRevTree{}, local: map[string]core.Document{}, localN: map[string]int{}}
	}
	s.mu.Unlock()
	return true
}

func (s *CouchDBServer) handleDocGet(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodHead {
		s.handleDocHead(w, r)
		return
	}
	dbName := r.PathValue("db")
	id, cerr := docIDFromPath(r)
	if cerr != nil {
		s.writeErr(w, cerr)
		return
	}
	if !s.authorize(w, r, dbName, security.ActionFind) {
		return
	}
	includeRevs := parseBoolParam(r.URL.Query().Get("revs"))
	includeConflicts := parseBoolParam(r.URL.Query().Get("conflicts"))
	openRevsRaw := r.URL.Query().Get("open_revs")
	revParam := r.URL.Query().Get("rev")
	if openRevsRaw != "" {
		s.handleOpenRevs(w, r, dbName, id, openRevsRaw, includeRevs, includeConflicts)
		return
	}
	s.mu.Lock()
	db := s.getOrCreateDBLocked(dbName, false)
	if db == nil {
		s.mu.Unlock()
		writeCouchError(w, http.StatusNotFound, "not_found", "Database does not exist.")
		return
	}
	tree, err := s.ensureTreeLocked(r.Context(), db, id)
	if err != nil {
		s.mu.Unlock()
		writeCouchError(w, http.StatusInternalServerError, "internal_server_error", "failed to load document")
		return
	}
	if tree == nil || len(tree.leaves) == 0 {
		s.mu.Unlock()
		writeCouchError(w, http.StatusNotFound, "not_found", "missing")
		return
	}
	var node *couchRevNode
	if revParam != "" {
		node = tree.nodes[revParam]
		if node == nil || !node.hasBody {
			s.mu.Unlock()
			writeCouchError(w, http.StatusNotFound, "not_found", "missing")
			return
		}
	} else {
		node = tree.nodes[tree.winner]
		if node == nil {
			s.mu.Unlock()
			writeCouchError(w, http.StatusNotFound, "not_found", "missing")
			return
		}
		if node.deleted {
			s.mu.Unlock()
			writeCouchError(w, http.StatusNotFound, "not_found", "deleted")
			return
		}
	}
	doc := s.renderCouchDoc(tree, node, includeRevs, includeConflicts)
	etagRev := node.rev
	s.mu.Unlock()
	raw, jerr := couchDocJSON(doc)
	if jerr != nil {
		writeCouchError(w, http.StatusInternalServerError, "internal_server_error", "encode failed")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Server", "mkdocument-couchdb/1.0")
	w.Header().Set("ETag", `"`+etagRev+`"`)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func parseBoolParam(v string) bool {
	s := strings.ToLower(strings.TrimSpace(v))
	return s == "true" || s == "1" || s == "yes"
}

func (s *CouchDBServer) handleDocHead(w http.ResponseWriter, r *http.Request) {
	dbName := r.PathValue("db")
	id, cerr := docIDFromPath(r)
	if cerr != nil {
		s.writeErr(w, cerr)
		return
	}
	if !s.authorize(w, r, dbName, security.ActionFind) {
		return
	}
	s.mu.Lock()
	db := s.dbs[dbName]
	var rev string
	exists := false
	if db != nil {
		if tree, err := s.ensureTreeLocked(r.Context(), db, id); err == nil && tree != nil && tree.winner != "" {
			if n := tree.nodes[tree.winner]; n != nil && !n.deleted {
				exists = true
				rev = tree.winner
			}
		}
	}
	s.mu.Unlock()
	if !exists {
		w.Header().Set("Server", "mkdocument-couchdb/1.0")
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Server", "mkdocument-couchdb/1.0")
	w.Header().Set("ETag", `"`+rev+`"`)
	w.WriteHeader(http.StatusOK)
}

func (s *CouchDBServer) handleOpenRevs(w http.ResponseWriter, r *http.Request, dbName, id, raw string, includeRevs, includeConflicts bool) {
	var requested []string
	if raw == "all" {
		requested = []string{"all"}
	} else {
		var arr []string
		if jerr := json.Unmarshal([]byte(raw), &arr); jerr == nil {
			requested = arr
		} else {
			// Accept extended JSON encoded arrays too.
			if d, err := codec.FromJSON(`{"v":` + raw + `}`); err == nil {
				if v, ok := couchDocGet(d, "v"); ok && v.Kind == core.KindArray {
					for _, item := range v.Array {
						if item.Kind == core.KindString {
							requested = append(requested, item.Str)
						}
					}
				}
			}
		}
	}
	if len(requested) == 0 {
		writeCouchError(w, http.StatusBadRequest, "bad_request", "open_revs must be a JSON array of revs or \"all\"")
		return
	}
	s.mu.Lock()
	db := s.dbs[dbName]
	if db == nil {
		s.mu.Unlock()
		writeCouchError(w, http.StatusNotFound, "not_found", "Database does not exist.")
		return
	}
	tree, err := s.ensureTreeLocked(r.Context(), db, id)
	if err != nil {
		s.mu.Unlock()
		writeCouchError(w, http.StatusInternalServerError, "internal_server_error", "failed to load document")
		return
	}
	if tree == nil {
		s.mu.Unlock()
		writeCouchJSON(w, http.StatusOK, []any{})
		return
	}
	var results []any
	if len(requested) == 1 && requested[0] == "all" {
		allLeaves := make([]string, 0, len(tree.leaves))
		for rev := range tree.leaves {
			allLeaves = append(allLeaves, rev)
		}
		sort.Slice(allLeaves, func(i, j int) bool { return revLess(allLeaves[j], allLeaves[i]) })
		for _, rev := range allLeaves {
			node := tree.nodes[rev]
			if node == nil {
				results = append(results, map[string]string{"missing": rev})
				continue
			}
			doc := s.renderCouchDoc(tree, node, includeRevs, includeConflicts)
			if j, jerr := couchDocJSON(doc); jerr == nil {
				results = append(results, j)
			}
		}
	} else {
		for _, rev := range requested {
			node := tree.nodes[rev]
			if node == nil || !node.hasBody {
				results = append(results, map[string]string{"missing": rev})
				continue
			}
			doc := s.renderCouchDoc(tree, node, includeRevs, includeConflicts)
			if j, jerr := couchDocJSON(doc); jerr == nil {
				results = append(results, j)
			}
		}
	}
	s.mu.Unlock()
	writeCouchJSON(w, http.StatusOK, results)
}

// handleDocPost creates a document via POST /{db}.
func (s *CouchDBServer) handleDocPost(w http.ResponseWriter, r *http.Request) {
	dbName := r.PathValue("db")
	if !s.authorize(w, r, dbName, security.ActionInsert) {
		return
	}
	if !requireDBForWrite(s, w, r, dbName) {
		return
	}
	doc, cerr := s.readJSONBody(w, r)
	if cerr != nil {
		s.writeErr(w, cerr)
		return
	}
	newEdits, qerr := queryNewEdits(r, doc)
	if qerr != nil {
		s.writeErr(w, qerr)
		return
	}
	id := ""
	if v, ok := couchDocGet(doc, "_id"); ok && v.Kind != core.KindNull {
		if v.Kind != core.KindString || v.Str == "" {
			writeCouchError(w, http.StatusBadRequest, "bad_request", "Document id must be a non-empty string")
			return
		}
		id = v.Str
	}
	if id == "" {
		id = newCouchUUID()
	}
	s.writeDocCreate(w, r, dbName, id, doc, newEdits)
}

func (s *CouchDBServer) writeDocCreate(w http.ResponseWriter, r *http.Request, dbName, id string, doc core.Document, newEdits bool) {
	if aerr := validateCouchAttachments(doc); aerr != nil {
		s.writeErr(w, aerr)
		return
	}
	deleted := couchBool(doc, "_deleted")
	if newEdits {
		// POST with new_edits=true is always an insert; an existing doc conflicts.
		s.mu.Lock()
		db := s.getOrCreateDBLocked(dbName, true)
		existing, err := s.ensureTreeLocked(r.Context(), db, id)
		have := existing != nil && len(existing.leaves) > 0
		s.mu.Unlock()
		if err != nil {
			writeCouchError(w, http.StatusInternalServerError, "internal_server_error", "failed to load document")
			return
		}
		if have {
			s.audit(r, dbName, id, "doc_insert", "conflict")
			writeCouchError(w, http.StatusConflict, "conflict", "Document update conflict.")
			return
		}
		body := normalizeCouchDoc(doc, id)
		out, aerr := s.applyLocalEdit(r.Context(), dbName, id, body, deleted, "")
		if aerr != nil {
			s.audit(r, dbName, id, "doc_insert", "failure")
			s.writeErr(w, aerr)
			return
		}
		s.audit(r, dbName, id, "doc_insert", "success")
		w.Header().Set("Location", "/"+dbName+"/"+urlPathEscape(id))
		writeCouchJSON(w, http.StatusCreated, map[string]any{"ok": true, "id": id, "rev": out.rev})
		return
	}
	// new_edits=false upload of a single doc via POST.
	rev := couchString(doc, "_rev")
	if rev == "" {
		writeCouchError(w, http.StatusBadRequest, "bad_request", "_rev is required when new_edits=false")
		return
	}
	anc, aerr := parseCouchRevisions(doc)
	if aerr != nil {
		s.writeErr(w, aerr)
		return
	}
	body := normalizeCouchDoc(doc, id)
	out, cerr := s.applyExplicitEdit(r.Context(), dbName, id, body, deleted, rev, anc)
	if cerr != nil {
		s.audit(r, dbName, id, "doc_insert", "failure")
		s.writeErr(w, cerr)
		return
	}
	s.audit(r, dbName, id, "doc_insert", "success")
	w.Header().Set("Location", "/"+dbName+"/"+urlPathEscape(id))
	writeCouchJSON(w, http.StatusCreated, map[string]any{"ok": true, "id": id, "rev": out.rev})
}

func urlPathEscape(s string) string {
	// Escape only '/' so doc ids containing slashes remain a single segment.
	return strings.ReplaceAll(s, "/", "%2F")
}

func (s *CouchDBServer) handleDocPut(w http.ResponseWriter, r *http.Request) {
	dbName := r.PathValue("db")
	id, cerr := docIDFromPath(r)
	if cerr != nil {
		s.writeErr(w, cerr)
		return
	}
	if !s.authorize(w, r, dbName, security.ActionInsert) {
		return
	}
	if !requireDBForWrite(s, w, r, dbName) {
		return
	}
	doc, rerr := s.readJSONBody(w, r)
	if rerr != nil {
		s.writeErr(w, rerr)
		return
	}
	if bodyID := couchString(doc, "_id"); bodyID != "" && bodyID != id {
		writeCouchError(w, http.StatusBadRequest, "bad_request", "Document id in body does not match URL")
		return
	}
	// CouchDB clients may PUT a new document and echo the same revs via query.
	newEdits, qerr := queryNewEdits(r, doc)
	if qerr != nil {
		s.writeErr(w, qerr)
		return
	}
	if aerr := validateCouchAttachments(doc); aerr != nil {
		s.writeErr(w, aerr)
		return
	}
	deleted := couchBool(doc, "_deleted")
	if !newEdits {
		rev := couchString(doc, "_rev")
		if rev == "" {
			rev = r.URL.Query().Get("rev")
		}
		if rev == "" {
			writeCouchError(w, http.StatusBadRequest, "bad_request", "_rev is required when new_edits=false")
			return
		}
		anc, aerr := parseCouchRevisions(doc)
		if aerr != nil {
			s.writeErr(w, aerr)
			return
		}
		body := normalizeCouchDoc(doc, id)
		out, err := s.applyExplicitEdit(r.Context(), dbName, id, body, deleted, rev, anc)
		if err != nil {
			s.audit(r, dbName, id, "doc_put", "failure")
			s.writeErr(w, err)
			return
		}
		s.audit(r, dbName, id, "doc_put", "success")
		w.Header().Set("ETag", `"`+out.rev+`"`)
		w.Header().Set("Location", "/"+dbName+"/"+urlPathEscape(id))
		writeCouchJSON(w, http.StatusCreated, map[string]any{"ok": true, "id": id, "rev": out.rev})
		return
	}
	rev := couchString(doc, "_rev")
	if rev == "" {
		rev = r.URL.Query().Get("rev")
	}
	if rev != "" {
		if _, _, ok := parseCouchRev(rev); !ok {
			writeCouchError(w, http.StatusBadRequest, "bad_request", "Invalid rev format")
			return
		}
	}
	// A PUT with no _rev creates only when the document does not exist.
	body := normalizeCouchDoc(doc, id)
	if rev == "" {
		s.mu.Lock()
		db := s.getOrCreateDBLocked(dbName, true)
		existing, err := s.ensureTreeLocked(r.Context(), db, id)
		have := existing != nil && len(existing.leaves) > 0
		s.mu.Unlock()
		if err != nil {
			writeCouchError(w, http.StatusInternalServerError, "internal_server_error", "failed to load document")
			return
		}
		if have {
			s.audit(r, dbName, id, "doc_put", "conflict")
			writeCouchError(w, http.StatusConflict, "conflict", "Document update conflict.")
			return
		}
	}
	out, err := s.applyLocalEdit(r.Context(), dbName, id, body, deleted, rev)
	if err != nil {
		s.audit(r, dbName, id, "doc_put", "failure")
		s.writeErr(w, err)
		return
	}
	s.audit(r, dbName, id, "doc_put", "success")
	w.Header().Set("ETag", `"`+out.rev+`"`)
	w.Header().Set("Location", "/"+dbName+"/"+urlPathEscape(id))
	writeCouchJSON(w, http.StatusCreated, map[string]any{"ok": true, "id": id, "rev": out.rev})
}

func (s *CouchDBServer) handleDocDelete(w http.ResponseWriter, r *http.Request) {
	dbName := r.PathValue("db")
	id, cerr := docIDFromPath(r)
	if cerr != nil {
		s.writeErr(w, cerr)
		return
	}
	if !s.authorize(w, r, dbName, security.ActionRemove) {
		return
	}
	rev := r.URL.Query().Get("rev")
	if rev != "" {
		if _, _, ok := parseCouchRev(rev); !ok {
			writeCouchError(w, http.StatusBadRequest, "bad_request", "Invalid rev format")
			return
		}
	}
	// DELETE without rev targets the current winning revision if present.
	if rev == "" {
		s.mu.Lock()
		db := s.dbs[dbName]
		if db != nil {
			if tree, err := s.ensureTreeLocked(r.Context(), db, id); err == nil && tree != nil && tree.winner != "" {
				rev = tree.winner
			}
		}
		s.mu.Unlock()
		if rev == "" {
			s.audit(r, dbName, id, "doc_delete", "not_found")
			writeCouchError(w, http.StatusNotFound, "not_found", "missing")
			return
		}
	}
	out, err := s.applyLocalEdit(r.Context(), dbName, id, normalizeCouchDoc(nil, id), true, rev)
	if err != nil {
		s.audit(r, dbName, id, "doc_delete", "failure")
		s.writeErr(w, err)
		return
	}
	s.audit(r, dbName, id, "doc_delete", "success")
	w.Header().Set("ETag", `"`+out.rev+`"`)
	writeCouchJSON(w, http.StatusOK, map[string]any{"ok": true, "id": id, "rev": out.rev})
}

// --- _bulk_docs / _bulk_get / _revs_diff ---

func (s *CouchDBServer) handleBulkDocs(w http.ResponseWriter, r *http.Request) {
	dbName := r.PathValue("db")
	if !s.authorize(w, r, dbName, security.ActionInsert) {
		return
	}
	if !requireDBForWrite(s, w, r, dbName) {
		return
	}
	body, cerr := s.readJSONBody(w, r)
	if cerr != nil {
		s.writeErr(w, cerr)
		return
	}
	newEdits, qerr := queryNewEdits(r, body)
	if qerr != nil {
		s.writeErr(w, qerr)
		return
	}
	docsV, ok := couchDocGet(body, "docs")
	if !ok || docsV.Kind != core.KindArray {
		writeCouchError(w, http.StatusBadRequest, "bad_request", "Missing JSON list of 'docs'")
		return
	}
	results := make([]any, 0, len(docsV.Array))
	for _, item := range docsV.Array {
		if item.Kind != core.KindDocument {
			results = append(results, map[string]any{"error": "bad_request", "reason": "docs must contain objects"})
			continue
		}
		doc := item.Doc.Clone()
		id := ""
		if v, ok := couchDocGet(doc, "_id"); ok && v.Kind != core.KindNull {
			if v.Kind != core.KindString || v.Str == "" {
				results = append(results, map[string]any{"error": "bad_request", "reason": "Document id must be a non-empty string"})
				continue
			}
			id = v.Str
		}
		if id == "" {
			id = newCouchUUID()
		}
		if aerr := validateCouchAttachments(doc); aerr != nil {
			results = append(results, map[string]any{"id": id, "error": aerr.name, "reason": aerr.reason})
			continue
		}
		deleted := couchBool(doc, "_deleted")
		if newEdits {
			bodyDoc := normalizeCouchDoc(doc, id)
			rev := couchString(doc, "_rev")
			s.mu.Lock()
			db := s.getOrCreateDBLocked(dbName, true)
			existing, _ := s.ensureTreeLocked(r.Context(), db, id)
			have := existing != nil && len(existing.leaves) > 0
			s.mu.Unlock()
			if rev == "" && have {
				results = append(results, map[string]any{"id": id, "error": "conflict", "reason": "Document update conflict."})
				continue
			}
			if rev == "" && !have && !couchBool(doc, "_deleted") {
				// Insert new doc.
			}
			out, aerr := s.applyLocalEdit(r.Context(), dbName, id, bodyDoc, deleted, rev)
			if aerr != nil {
				results = append(results, map[string]any{"id": id, "error": aerr.name, "reason": aerr.reason})
				continue
			}
			results = append(results, map[string]any{"ok": true, "id": id, "rev": out.rev})
			continue
		}
		// new_edits=false explicit revision upload.
		rev := couchString(doc, "_rev")
		if rev == "" {
			results = append(results, map[string]any{"id": id, "error": "bad_request", "reason": "_rev is required when new_edits=false"})
			continue
		}
		anc, aerr := parseCouchRevisions(doc)
		if aerr != nil {
			results = append(results, map[string]any{"id": id, "error": aerr.name, "reason": aerr.reason})
			continue
		}
		bodyDoc := normalizeCouchDoc(doc, id)
		out, cerr := s.applyExplicitEdit(r.Context(), dbName, id, bodyDoc, deleted, rev, anc)
		if cerr != nil {
			results = append(results, map[string]any{"id": id, "error": cerr.name, "reason": cerr.reason})
			continue
		}
		results = append(results, map[string]any{"ok": true, "id": id, "rev": out.rev})
	}
	s.audit(r, dbName, "", "bulk_docs", "success")
	writeCouchJSON(w, http.StatusCreated, results)
}

func (s *CouchDBServer) handleRevsDiff(w http.ResponseWriter, r *http.Request) {
	dbName := r.PathValue("db")
	if !s.authorize(w, r, dbName, security.ActionFind) {
		return
	}
	body, cerr := s.readJSONBody(w, r)
	if cerr != nil {
		s.writeErr(w, cerr)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	db := s.dbs[dbName]
	missingByDoc := map[string][]string{}
	for _, f := range body {
		revsV := f.Value
		if revsV.Kind != core.KindArray {
			continue
		}
		var tree *couchRevTree
		if db != nil {
			tree, _ = s.ensureTreeLocked(r.Context(), db, f.Key)
		}
		missing := []string{}
		for _, item := range revsV.Array {
			if item.Kind != core.KindString {
				continue
			}
			rev := item.Str
			if tree == nil || tree.nodes[rev] == nil {
				missing = append(missing, rev)
			}
		}
		if len(missing) > 0 {
			missingByDoc[f.Key] = missing
		}
	}
	resp := make(map[string]any, len(missingByDoc))
	for id, revs := range missingByDoc {
		arr := make([]string, len(revs))
		copy(arr, revs)
		resp[id] = map[string]any{"missing": arr}
	}
	writeCouchJSON(w, http.StatusOK, resp)
}

func (s *CouchDBServer) handleBulkGet(w http.ResponseWriter, r *http.Request) {
	dbName := r.PathValue("db")
	if !s.authorize(w, r, dbName, security.ActionFind) {
		return
	}
	body, cerr := s.readJSONBody(w, r)
	if cerr != nil {
		s.writeErr(w, cerr)
		return
	}
	docsV, ok := couchDocGet(body, "docs")
	if !ok || docsV.Kind != core.KindArray {
		writeCouchError(w, http.StatusBadRequest, "bad_request", "Missing JSON list of 'docs'")
		return
	}
	includeRevs := parseBoolParam(r.URL.Query().Get("revs")) || couchBool(body, "revs")
	s.mu.Lock()
	db := s.dbs[dbName]
	type bulkGetEntry struct {
		id  string
		doc *couchRevNode
		t   *couchRevTree
		rev string
		err *couchError
	}
	entries := make([]bulkGetEntry, 0, len(docsV.Array))
	for _, item := range docsV.Array {
		if item.Kind != core.KindDocument {
			continue
		}
		id := couchString(item.Doc, "id")
		if id == "" {
			id = couchString(item.Doc, "_id")
		}
		rev := couchString(item.Doc, "rev")
		entry := bulkGetEntry{id: id, rev: rev}
		if id == "" {
			entry.err = couchErrf(http.StatusBadRequest, "bad_request", "missing id")
			entries = append(entries, entry)
			continue
		}
		if db == nil {
			entry.err = couchErrf(http.StatusNotFound, "not_found", "Database does not exist.")
			entries = append(entries, entry)
			continue
		}
		tree, err := s.ensureTreeLocked(r.Context(), db, id)
		if err != nil || tree == nil || len(tree.leaves) == 0 {
			entry.err = couchErrf(http.StatusNotFound, "not_found", "missing")
			entries = append(entries, entry)
			continue
		}
		entry.t = tree
		if rev != "" {
			n := tree.nodes[rev]
			if n == nil || (!n.hasBody && !n.deleted) {
				entry.err = couchErrf(http.StatusNotFound, "not_found", "missing")
				entries = append(entries, entry)
				continue
			}
			entry.doc = n
		} else {
			n := tree.nodes[tree.winner]
			if n == nil {
				entry.err = couchErrf(http.StatusNotFound, "not_found", "missing")
				entries = append(entries, entry)
				continue
			}
			entry.doc = n
		}
		entries = append(entries, entry)
	}
	results := make([]any, 0, len(entries))
	for _, e := range entries {
		if e.err != nil {
			rev := e.rev
			if rev == "" {
				rev = "undefined"
			}
			results = append(results, map[string]any{
				"id": e.id,
				"docs": []any{map[string]any{
					"error": map[string]any{"id": e.id, "rev": rev, "error": e.err.name, "reason": e.err.reason},
				}},
			})
			continue
		}
		doc := s.renderCouchDoc(e.t, e.doc, includeRevs, false)
		raw, jerr := couchDocJSON(doc)
		if jerr != nil {
			results = append(results, map[string]any{"id": e.id, "docs": []any{map[string]any{"error": map[string]any{"id": e.id, "error": "internal_server_error", "reason": "encode failed"}}}})
			continue
		}
		results = append(results, map[string]any{"id": e.id, "docs": []any{map[string]any{"ok": raw}}})
	}
	s.mu.Unlock()
	writeCouchJSON(w, http.StatusOK, map[string]any{"results": results})
}

// --- _changes ---

func parseChangesSince(raw string, current uint64) (uint64, *couchError) {
	if raw == "" {
		return 0, nil
	}
	if raw == "now" {
		return current, nil
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, couchErrf(http.StatusBadRequest, "bad_request", "Invalid since value %q", raw)
	}
	return n, nil
}

func (s *CouchDBServer) buildChangeResult(dbName string, c couchChange, includeDocs, styleAllDocs bool) map[string]any {
	entry := map[string]any{
		"seq":     c.Seq,
		"id":      c.ID,
		"changes": []map[string]string{{"rev": c.Rev}},
	}
	if c.Deleted {
		entry["deleted"] = true
	}
	s.mu.Lock()
	var db *couchDBState
	if d := s.dbs[dbName]; d != nil {
		db = d
	}
	var tree *couchRevTree
	if db != nil {
		tree = db.docs[c.ID]
	}
	if tree != nil {
		if styleAllDocs {
			revs := make([]map[string]string, 0, len(tree.leaves))
			allLeaves := make([]string, 0, len(tree.leaves))
			for rev := range tree.leaves {
				allLeaves = append(allLeaves, rev)
			}
			sort.Slice(allLeaves, func(i, j int) bool { return revLess(allLeaves[j], allLeaves[i]) })
			for _, rev := range allLeaves {
				revs = append(revs, map[string]string{"rev": rev})
			}
			if len(revs) > 0 {
				entry["changes"] = revs
			}
		}
		if includeDocs {
			if n := tree.nodes[tree.winner]; n != nil {
				doc := s.renderCouchDoc(tree, n, false, false)
				if raw, err := couchDocJSON(doc); err == nil {
					entry["doc"] = raw
				}
			}
		}
	}
	s.mu.Unlock()
	return entry
}

func (s *CouchDBServer) handleChanges(w http.ResponseWriter, r *http.Request) {
	dbName := r.PathValue("db")
	if !s.authorize(w, r, dbName, security.ActionFind) {
		return
	}
	s.mu.Lock()
	db := s.dbs[dbName]
	s.mu.Unlock()
	if db == nil {
		writeCouchError(w, http.StatusNotFound, "not_found", "Database does not exist.")
		return
	}
	q := r.URL.Query()
	feed := strings.ToLower(q.Get("feed"))
	if feed == "" {
		feed = "normal"
	}
	if feed != "normal" && feed != "longpoll" && feed != "continuous" {
		writeCouchError(w, http.StatusBadRequest, "bad_request", "Unsupported feed type "+feed)
		return
	}
	includeDocs := parseBoolParam(q.Get("include_docs"))
	styleAllDocs := q.Get("style") == "all_docs"
	limit := 0
	if raw := q.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			writeCouchError(w, http.StatusBadRequest, "bad_request", "Invalid limit")
			return
		}
		limit = n
	}
	timeout := s.longPollTimeout()
	if raw := q.Get("timeout"); raw != "" {
		ms, err := strconv.Atoi(raw)
		if err != nil || ms < 0 {
			writeCouchError(w, http.StatusBadRequest, "bad_request", "Invalid timeout")
			return
		}
		timeout = time.Duration(ms) * time.Millisecond
	}
	var heartbeat time.Duration
	if raw := q.Get("heartbeat"); raw != "" {
		if raw == "true" {
			heartbeat = 10 * time.Second
		} else {
			ms, err := strconv.Atoi(raw)
			if err != nil || ms < 0 {
				writeCouchError(w, http.StatusBadRequest, "bad_request", "Invalid heartbeat")
				return
			}
			heartbeat = time.Duration(ms) * time.Millisecond
		}
	}
	changesSince := func(since uint64) (entries []couchChange, lastSeq uint64, pending uint64) {
		s.mu.Lock()
		defer s.mu.Unlock()
		db := s.dbs[dbName]
		if db == nil {
			return nil, since, 0
		}
		lastSeq = since
		for _, c := range db.changes {
			if c.Seq <= since {
				continue
			}
			entries = append(entries, c)
			lastSeq = c.Seq
		}
		if limit > 0 && len(entries) > limit {
			entries = entries[:limit]
			lastSeq = entries[len(entries)-1].Seq
		}
		for _, c := range db.changes {
			if c.Seq > lastSeq {
				pending++
			}
		}
		return entries, lastSeq, pending
	}
	emitEntry := func(c couchChange) map[string]any {
		entry := s.buildChangeResult(dbName, c, includeDocs, styleAllDocs)
		return entry
	}

	s.mu.Lock()
	currentSeq := uint64(0)
	if db := s.dbs[dbName]; db != nil {
		currentSeq = db.seq
	}
	s.mu.Unlock()
	since, perr := parseChangesSince(q.Get("since"), currentSeq)
	if perr != nil {
		s.writeErr(w, perr)
		return
	}

	switch feed {
	case "normal":
		entries, lastSeq, pending := changesSince(since)
		results := make([]map[string]any, 0, len(entries))
		for _, c := range entries {
			results = append(results, emitEntry(c))
		}
		writeCouchJSON(w, http.StatusOK, map[string]any{
			"results":  results,
			"last_seq": lastSeq,
			"pending":  pending,
		})
	case "longpoll":
		deadline := time.Now().Add(timeout)
		for {
			entries, lastSeq, pending := changesSince(since)
			if len(entries) > 0 || time.Now().After(deadline) || r.Context().Err() != nil {
				results := make([]map[string]any, 0, len(entries))
				for _, c := range entries {
					results = append(results, emitEntry(c))
				}
				writeCouchJSON(w, http.StatusOK, map[string]any{
					"results":  results,
					"last_seq": lastSeq,
					"pending":  pending,
				})
				return
			}
			select {
			case <-r.Context().Done():
				return
			case <-time.After(s.pollInterval()):
			}
		}
	case "continuous":
		flusher, _ := w.(http.Flusher)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Server", "mkdocument-couchdb/1.0")
		w.WriteHeader(http.StatusOK)
		if flusher != nil {
			flusher.Flush()
		}
		deadline := time.Now().Add(timeout)
		cur := since
		lastSend := time.Now()
		enc := json.NewEncoder(w)
		for {
			if r.Context().Err() != nil {
				return
			}
			entries, lastSeq, _ := changesSince(cur)
			for _, c := range entries {
				if err := enc.Encode(emitEntry(c)); err != nil {
					return
				}
				cur = c.Seq
				lastSend = time.Now()
				if flusher != nil {
					flusher.Flush()
				}
			}
			if len(entries) > 0 {
				_ = lastSeq
				continue
			}
			if time.Now().After(deadline) {
				_, _ = io.WriteString(w, fmt.Sprintf("{\"last_seq\":%d}\n", cur))
				if flusher != nil {
					flusher.Flush()
				}
				return
			}
			if heartbeat > 0 && time.Since(lastSend) >= heartbeat {
				_, _ = io.WriteString(w, "\n")
				lastSend = time.Now()
				if flusher != nil {
					flusher.Flush()
				}
			}
			select {
			case <-r.Context().Done():
				return
			case <-time.After(s.pollInterval()):
			}
		}
	}
}

// --- _local checkpoints ---

func (s *CouchDBServer) handleLocalGet(w http.ResponseWriter, r *http.Request) {
	dbName := r.PathValue("db")
	id := r.PathValue("id")
	if !s.authorize(w, r, dbName, security.ActionFind) {
		return
	}
	s.mu.Lock()
	db := s.dbs[dbName]
	var doc core.Document
	if db != nil {
		if stored, ok := db.local[id]; ok {
			doc = stored.Clone()
		}
	}
	s.mu.Unlock()
	if doc == nil {
		writeCouchError(w, http.StatusNotFound, "not_found", "missing")
		return
	}
	raw, err := couchDocJSON(doc)
	if err != nil {
		writeCouchError(w, http.StatusInternalServerError, "internal_server_error", "encode failed")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Server", "mkdocument-couchdb/1.0")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func (s *CouchDBServer) handleLocalPut(w http.ResponseWriter, r *http.Request) {
	dbName := r.PathValue("db")
	id := r.PathValue("id")
	if !s.authorize(w, r, dbName, security.ActionInsert) {
		return
	}
	if !requireDBForWrite(s, w, r, dbName) {
		return
	}
	doc, cerr := s.readJSONBody(w, r)
	if cerr != nil {
		s.writeErr(w, cerr)
		return
	}
	localID := "_local/" + id
	s.mu.Lock()
	db := s.getOrCreateDBLocked(dbName, true)
	existing, exists := db.local[id]
	n := db.localN[id]
	var curRev string
	if exists {
		curRev = couchString(existing, "_rev")
	}
	providedRev := couchString(doc, "_rev")
	if exists && providedRev != "" && providedRev != curRev {
		s.mu.Unlock()
		writeCouchError(w, http.StatusConflict, "conflict", "Document update conflict.")
		return
	}
	n++
	newRev := fmt.Sprintf("0-%d", n)
	stored := normalizeCouchDoc(couchDocRemove(doc, "_id"), localID)
	stored = couchDocRemove(stored, "_rev")
	stored = couchDocSet(stored, "_id", couchStr(localID))
	stored = couchDocSet(stored, "_rev", couchStr(newRev))
	db.local[id] = stored
	db.localN[id] = n
	s.mu.Unlock()
	s.audit(r, dbName, localID, "local_put", "success")
	writeCouchJSON(w, http.StatusCreated, map[string]any{"ok": true, "id": localID, "rev": newRev})
}

func (s *CouchDBServer) handleLocalDelete(w http.ResponseWriter, r *http.Request) {
	dbName := r.PathValue("db")
	id := r.PathValue("id")
	if !s.authorize(w, r, dbName, security.ActionRemove) {
		return
	}
	localID := "_local/" + id
	s.mu.Lock()
	db := s.dbs[dbName]
	if db == nil {
		s.mu.Unlock()
		writeCouchError(w, http.StatusNotFound, "not_found", "missing")
		return
	}
	if _, ok := db.local[id]; !ok {
		s.mu.Unlock()
		writeCouchError(w, http.StatusNotFound, "not_found", "missing")
		return
	}
	delete(db.local, id)
	delete(db.localN, id)
	s.mu.Unlock()
	s.audit(r, dbName, localID, "local_delete", "success")
	writeCouchJSON(w, http.StatusOK, map[string]any{"ok": true, "id": localID})
}

// --- test helper: silence unused imports if any helper becomes dead ---

var (
	_ = subtle.ConstantTimeCompare
	_ = bufio.NewReader
)
