package protocol

import (
	"context"
	"encoding/base64"
	"errors"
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
)

// REST API frontend over the Engine seam (task M12-15).
//
// See docs/REST_API.md. The handler translates JSON documents to/from the same
// wire command documents used by the Mongo frontend (find/insert/update/delete/
// aggregate/index commands) so document validation, policies, transactions and
// query semantics are shared. It supports relaxed/extended JSON via codec,
// bearer-token authentication, ETag/If-Match optimistic concurrency,
// Idempotency-Key retries, cursor-backed pagination and SSE change streams.

// RESTServer serves the HTTP data API.
type RESTServer struct {
	Engine Engine
	// RequireAuth rejects requests without a valid bearer token.
	RequireAuth bool
	// Authenticate validates a bearer token and returns the session principal.
	Authenticate func(ctx context.Context, token string) (Session, error)
	// AllowedOrigins enables CORS for the listed origins. Empty disables CORS.
	AllowedOrigins []string
	// MaxBodyBytes limits request bodies; zero uses 16 MiB.
	MaxBodyBytes int64
	// ChangePollInterval controls how often SSE polls for new events (default 100ms).
	ChangePollInterval time.Duration
	// HeartbeatInterval controls SSE heartbeat comments (default 15s).
	HeartbeatInterval time.Duration
	// Cursors backs paginated queries; created lazily when nil.
	Cursors *CursorRegistry
	// Now overrides time for tests.
	Now func() time.Time

	mu         sync.Mutex
	idem       map[string]restIdempotent
	cursorSrcs map[CursorID]*restCursorSource
	cursors    *CursorRegistry
	initOnce   sync.Once
}

type restIdempotent struct {
	status int
	body   []byte
	etag   string
	at     time.Time
}

// NewRESTServer creates a REST server for engine.
func NewRESTServer(engine Engine) *RESTServer { return &RESTServer{Engine: engine} }

func (s *RESTServer) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *RESTServer) init() {
	s.initOnce.Do(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.idem == nil {
			s.idem = make(map[string]restIdempotent)
		}
		if s.cursorSrcs == nil {
			s.cursorSrcs = make(map[CursorID]*restCursorSource)
		}
		if s.cursors == nil {
			if s.Cursors != nil {
				s.cursors = s.Cursors
			} else {
				s.cursors = NewCursorRegistry(DefaultCursorConfig())
			}
		}
	})
}

func (s *RESTServer) cursorRegistry() *CursorRegistry {
	s.init()
	return s.cursors
}

// Handler returns the HTTP handler serving the /v1 data API.
func (s *RESTServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/db/{db}/collections/{coll}/documents/query", s.handleQuery)
	mux.HandleFunc("POST /v1/db/{db}/collections/{coll}/documents", s.handleInsert)
	mux.HandleFunc("GET /v1/db/{db}/collections/{coll}/documents/{id}", s.handleGet)
	mux.HandleFunc("PATCH /v1/db/{db}/collections/{coll}/documents/{id}", s.handlePatch)
	mux.HandleFunc("PUT /v1/db/{db}/collections/{coll}/documents/{id}", s.handlePut)
	mux.HandleFunc("DELETE /v1/db/{db}/collections/{coll}/documents/{id}", s.handleDelete)
	mux.HandleFunc("POST /v1/db/{db}/collections/{coll}/aggregate", s.handleAggregate)
	mux.HandleFunc("GET /v1/db/{db}/collections/{coll}/changes", s.handleChanges)
	mux.HandleFunc("GET /v1/db/{db}/collections/{coll}/indexes", s.handleListIndexes)
	mux.HandleFunc("POST /v1/db/{db}/collections/{coll}/indexes", s.handleCreateIndex)
	mux.HandleFunc("DELETE /v1/db/{db}/collections/{coll}/indexes/{name}", s.handleDropIndex)
	mux.HandleFunc("GET /v1/db/{db}/collections/{coll}/stats", s.handleStats)
	mux.HandleFunc("GET /v1/db/{db}/collections", s.handleListCollections)
	mux.HandleFunc("POST /v1/db/{db}/collections", s.handleCreateCollection)
	mux.HandleFunc("DELETE /v1/db/{db}/collections/{coll}", s.handleDropCollection)
	mux.HandleFunc("GET /v1/db/{db}/collections/{coll}/schema", s.handleSchema)
	mux.HandleFunc("DELETE /v1/cursors/{cursor}", s.handleKillCursor)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.handleCORS(w, r) {
			return
		}
		sess, authErr := s.authenticate(r)
		if authErr != nil {
			s.writeError(w, authErr)
			return
		}
		ctx := context.WithValue(r.Context(), restSessionKey{}, sess)
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
}

type restSessionKey struct{}

func restSession(ctx context.Context) Session {
	if v, ok := ctx.Value(restSessionKey{}).(Session); ok {
		return v
	}
	return Session{}
}

func (s *RESTServer) handleCORS(w http.ResponseWriter, r *http.Request) bool {
	if len(s.AllowedOrigins) == 0 {
		return false
	}
	origin := r.Header.Get("Origin")
	allowed := ""
	for _, o := range s.AllowedOrigins {
		if o == "*" || o == origin {
			allowed = origin
			if o == "*" {
				allowed = "*"
			}
			break
		}
	}
	if allowed == "" {
		return false
	}
	w.Header().Set("Access-Control-Allow-Origin", allowed)
	w.Header().Set("Vary", "Origin")
	w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Idempotency-Key, If-Match, Last-Event-ID")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return true
	}
	return false
}

func (s *RESTServer) authenticate(r *http.Request) (Session, error) {
	if !s.RequireAuth {
		sess := Session{}
		if h := r.Header.Get("Authorization"); h != "" && s.Authenticate != nil {
			if tok, ok := restBearerToken(h); ok {
				if authSess, err := s.Authenticate(r.Context(), tok); err == nil {
					sess = authSess
				}
			}
		}
		return sess, nil
	}
	h := r.Header.Get("Authorization")
	if h == "" {
		return Session{}, restAuthError("missing bearer token")
	}
	tok, ok := restBearerToken(h)
	if !ok {
		return Session{}, restAuthError("invalid Authorization header")
	}
	if s.Authenticate == nil {
		return Session{}, restAuthError("bearer authentication is not configured")
	}
	sess, err := s.Authenticate(r.Context(), tok)
	if err != nil {
		if ce, ok := core.AsError(err); ok && ce.Kind == core.KindValidation {
			return Session{}, restAuthError("invalid or expired token")
		}
		return Session{}, restAuthError("authentication failed")
	}
	return sess, nil
}

func restBearerToken(h string) (string, bool) {
	const prefix = "bearer "
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return "", false
	}
	tok := strings.TrimSpace(h[len(prefix):])
	return tok, tok != ""
}

func restAuthError(msg string) error {
	return &core.Error{Kind: core.KindValidation, Msg: msg, Details: map[string]string{"reason": "unauthorized"}}
}

func restBadRequest(format string, args ...any) error {
	return core.Newf(core.KindValidation, format, args...).WithDetail("reason", "bad_request")
}

func (s *RESTServer) runEngine(ctx context.Context, db, cmd string, args core.Document) (core.Document, error) {
	if s.Engine == nil {
		return nil, core.Newf(core.KindInternal, "REST engine is not configured")
	}
	if _, ok := restDocGet(args, "$db"); !ok {
		args = append(args, core.Field{Key: "$db", Value: restString(db)})
	}
	raw, err := codec.EncodeBSON(args)
	if err != nil {
		return nil, err
	}
	reply, err := s.Engine.RunCommand(ctx, sessionPtr(restSession(ctx)), db, cmd, WireDoc(raw))
	if err != nil {
		return nil, err
	}
	doc, err := codec.DecodeBSON(reply)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "engine returned invalid BSON reply")
	}
	return doc, nil
}

func sessionPtr(s Session) *Session { return &s }

func (s *RESTServer) readJSONBody(w http.ResponseWriter, r *http.Request) (core.Document, error) {
	maxBody := s.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = core.MaxDocumentBytes
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	data, err := io.ReadAll(r.Body)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return nil, &core.Error{Kind: core.KindValidation, Msg: "request body too large", Details: map[string]string{"reason": "payload_too_large"}}
		}
		return nil, restBadRequest("failed to read request body: %v", err)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return core.Document{}, restBadRequest("request body is empty")
	}
	doc, err := codec.FromJSON(string(data))
	if err != nil {
		return nil, &core.Error{Kind: core.KindValidation, Msg: err.Error(), Details: map[string]string{"reason": "bad_request"}}
	}
	return doc, nil
}

func (s *RESTServer) writeDoc(w http.ResponseWriter, status int, doc core.Document) {
	s.init()
	s.mu.Lock()
	if len(s.idem) > 10000 {
		now := s.now()
		for k, v := range s.idem {
			if now.Sub(v.at) > 24*time.Hour {
				delete(s.idem, k)
			}
		}
	}
	s.mu.Unlock()
	body, err := codec.ToRelaxedJSON(doc)
	if err != nil {
		s.writeError(w, core.Wrap(core.KindInternal, err, "encode JSON response"))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func (s *RESTServer) writeError(w http.ResponseWriter, err error) {
	status, code := restStatusAndCode(err)
	msg := "request failed"
	var details core.Document
	if ce, ok := core.AsError(err); ok {
		if ce.Msg != "" {
			msg = ce.Msg
		}
		if len(ce.Details) > 0 {
			keys := make([]string, 0, len(ce.Details))
			for k := range ce.Details {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				details = append(details, core.Field{Key: k, Value: restString(ce.Details[k])})
			}
		}
	} else if err != nil {
		msg = err.Error()
	}
	errDoc := core.Document{
		{Key: "code", Value: restString(code)},
		{Key: "message", Value: restString(msg)},
	}
	if len(details) > 0 {
		errDoc = append(errDoc, core.Field{Key: "details", Value: core.Value{Kind: core.KindDocument, Doc: details}})
	}
	doc := core.Document{{Key: "error", Value: core.Value{Kind: core.KindDocument, Doc: errDoc}}}
	body, _ := codec.ToRelaxedJSON(doc)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func restStatusAndCode(err error) (int, string) {
	if err == nil {
		return http.StatusOK, "ok"
	}
	ce, ok := core.AsError(err)
	if ok && ce.Details != nil {
		switch ce.Details["reason"] {
		case "bad_request":
			return http.StatusBadRequest, "bad_request"
		case "unauthorized":
			return http.StatusUnauthorized, "unauthorized"
		case "forbidden":
			return http.StatusForbidden, "forbidden"
		case "payload_too_large":
			return http.StatusRequestEntityTooLarge, "payload_too_large"
		case "rate_limited":
			return http.StatusTooManyRequests, "rate_limited"
		}
		switch ce.Details["mongo_code"] {
		case "18", "13":
			return http.StatusUnauthorized, "unauthorized"
		}
	}
	kind := core.KindOf(err)
	switch kind {
	case core.KindDuplicateKey:
		return http.StatusConflict, "duplicate_key"
	case core.KindConflict, core.KindDeadlock, core.KindLockTimeout:
		return http.StatusConflict, "conflict"
	case core.KindNotFound:
		return http.StatusNotFound, "not_found"
	case core.KindValidation:
		return http.StatusUnprocessableEntity, "validation"
	case core.KindTimeout:
		return http.StatusServiceUnavailable, "timeout"
	case core.KindOverloaded:
		return http.StatusServiceUnavailable, "overloaded"
	case core.KindUnsupported:
		return http.StatusBadRequest, "unsupported"
	case core.KindStorageFull:
		return http.StatusServiceUnavailable, "overloaded"
	default:
		return http.StatusInternalServerError, "internal"
	}
}

// idempotent runs fn once per Idempotency-Key and replays the stored response.
func (s *RESTServer) idempotent(w http.ResponseWriter, r *http.Request, status int, body []byte, etag string) bool {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		return false
	}
	cacheKey := r.Method + "|" + r.URL.Path + "|" + key
	s.init()
	s.mu.Lock()
	entry, ok := s.idem[cacheKey]
	s.mu.Unlock()
	if !ok {
		return false
	}
	if etag != "" {
		w.Header().Set("ETag", etag)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(entry.status)
	_, _ = w.Write(entry.body)
	return true
}

func (s *RESTServer) lookupIdempotent(r *http.Request) (restIdempotent, bool) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		return restIdempotent{}, false
	}
	cacheKey := r.Method + "|" + r.URL.Path + "|" + key
	s.init()
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.idem[cacheKey]
	return e, ok
}

func (s *RESTServer) storeIdempotent(r *http.Request, status int, body []byte, etag string) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		return
	}
	cacheKey := r.Method + "|" + r.URL.Path + "|" + key
	s.init()
	s.mu.Lock()
	s.idem[cacheKey] = restIdempotent{status: status, body: append([]byte(nil), body...), etag: etag, at: s.now()}
	s.mu.Unlock()
}

func (s *RESTServer) writeCachedDoc(w http.ResponseWriter, r *http.Request, status int, doc core.Document, etag string) {
	if cached, ok := s.lookupIdempotent(r); ok {
		if cached.etag != "" {
			w.Header().Set("ETag", cached.etag)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(cached.status)
		_, _ = w.Write(cached.body)
		return
	}
	body, err := codec.ToRelaxedJSON(doc)
	if err != nil {
		s.writeError(w, core.Wrap(core.KindInternal, err, "encode JSON response"))
		return
	}
	if etag != "" {
		w.Header().Set("ETag", etag)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
	s.storeIdempotent(r, status, []byte(body), etag)
}

// --- helpers ---

func restString(s string) core.Value { return core.Value{Kind: core.KindString, Str: s} }
func restBool(b bool) core.Value     { return core.Value{Kind: core.KindBool, Bool: b} }
func restInt(v int64) core.Value     { return core.Value{Kind: core.KindInt64, Int64: v} }
func restInt32(v int) core.Value     { return core.Value{Kind: core.KindInt32, Int32: int32(v)} }
func restDoc(d core.Document) core.Value {
	return core.Value{Kind: core.KindDocument, Doc: d}
}
func restArr(vals []core.Value) core.Value {
	return core.Value{Kind: core.KindArray, Array: vals}
}

func restDocGet(doc core.Document, key string) (core.Value, bool) {
	for i := range doc {
		if doc[i].Key == key {
			return doc[i].Value, true
		}
	}
	return core.Value{}, false
}

func restDocSet(doc core.Document, key string, v core.Value) core.Document {
	for i := range doc {
		if doc[i].Key == key {
			doc[i].Value = v
			return doc
		}
	}
	return append(doc, core.Field{Key: key, Value: v})
}

func restDocInt(v core.Value) (int64, bool) {
	switch v.Kind {
	case core.KindInt32:
		return int64(v.Int32), true
	case core.KindInt64:
		return v.Int64, true
	case core.KindDouble:
		if float64(int64(v.Double)) == v.Double {
			return int64(v.Double), true
		}
	}
	return 0, false
}

func restIDFilter(id string) core.Document {
	return core.Document{{Key: "_id", Value: restString(id)}}
}

func restDocVersion(doc core.Document) string {
	for _, key := range []string{"_version", "_ver", "version"} {
		if v, ok := restDocGet(doc, key); ok {
			if n, ok := restDocInt(v); ok {
				return strconv.FormatInt(n, 10)
			}
			if v.Kind == core.KindString {
				return v.Str
			}
		}
	}
	return "0"
}

func restETagFor(doc core.Document) string { return `"` + restDocVersion(doc) + `"` }

func restMatchETag(header, etag string) bool {
	if header == "" {
		return true
	}
	h := strings.TrimSpace(header)
	h = strings.TrimPrefix(h, "W/")
	h = strings.Trim(h, `"`)
	e := strings.Trim(etag, `"`)
	return h == e || h == "*"
}

func restReadConcern(r *http.Request) (core.Document, error) {
	rc := r.URL.Query().Get("readConcern")
	if rc == "" {
		return nil, nil
	}
	switch rc {
	case "local", "majority", "snapshot":
		return core.Document{{Key: "level", Value: restString(rc)}}, nil
	default:
		return nil, restBadRequest("unsupported readConcern %q", rc)
	}
}

func restWriteConcern(r *http.Request) (core.Document, error) {
	wc := r.URL.Query().Get("writeConcern")
	j := r.URL.Query().Get("journal")
	if wc == "" && j == "" {
		return nil, nil
	}
	doc := core.Document{}
	if wc != "" {
		switch wc {
		case "majority":
			doc = append(doc, core.Field{Key: "w", Value: restString("majority")})
		case "w:1", "1":
			doc = append(doc, core.Field{Key: "w", Value: restInt32(1)})
		default:
			if strings.HasPrefix(wc, "w:") {
				n, err := strconv.Atoi(strings.TrimPrefix(wc, "w:"))
				if err != nil || n < 0 {
					return nil, restBadRequest("invalid writeConcern %q", wc)
				}
				doc = append(doc, core.Field{Key: "w", Value: restInt32(n)})
			} else {
				return nil, restBadRequest("invalid writeConcern %q", wc)
			}
		}
	}
	if j != "" {
		b, err := strconv.ParseBool(j)
		if err != nil {
			return nil, restBadRequest("invalid journal value %q", j)
		}
		doc = append(doc, core.Field{Key: "j", Value: restBool(b)})
	}
	return doc, nil
}

func restMaxTimeMS(r *http.Request) (int64, bool, error) {
	raw := r.URL.Query().Get("maxTimeMS")
	if raw == "" {
		return 0, false, nil
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 0 {
		return 0, false, restBadRequest("invalid maxTimeMS %q", raw)
	}
	return n, true, nil
}

func restAttachConcernsAndMaxTime(args core.Document, r *http.Request) (core.Document, error) {
	if rc, err := restReadConcern(r); err != nil {
		return nil, err
	} else if rc != nil {
		args = append(args, core.Field{Key: "readConcern", Value: restDoc(rc)})
	}
	if wc, err := restWriteConcern(r); err != nil {
		return nil, err
	} else if wc != nil {
		args = append(args, core.Field{Key: "writeConcern", Value: restDoc(wc)})
	}
	if ms, ok, err := restMaxTimeMS(r); err != nil {
		return nil, err
	} else if ok {
		args = append(args, core.Field{Key: "maxTimeMS", Value: restInt(ms)})
	}
	return args, nil
}

func restParseLimit(v core.Value, def, max int64) (int64, error) {
	if v.Kind == core.KindNull || v.Kind == 0 && v.Int64 == 0 && v.Double == 0 && v.Str == "" && v.Bool == false && len(v.Array) == 0 && len(v.Doc) == 0 {
		// zero Value is ambiguous; only treat explicit null as absent
	}
	switch v.Kind {
	case core.KindInt32:
		if int64(v.Int32) < 1 || int64(v.Int32) > max {
			return 0, restBadRequest("limit must be between 1 and %d", max)
		}
		return int64(v.Int32), nil
	case core.KindInt64:
		if v.Int64 < 1 || v.Int64 > max {
			return 0, restBadRequest("limit must be between 1 and %d", max)
		}
		return v.Int64, nil
	case core.KindDouble:
		if v.Double < 1 || v.Double > float64(max) || float64(int64(v.Double)) != v.Double {
			return 0, restBadRequest("limit must be between 1 and %d", max)
		}
		return int64(v.Double), nil
	default:
		return 0, restBadRequest("limit must be an integer")
	}
}

// --- query / cursor handling ---

func restExtractBatch(reply core.Document, keys ...string) ([]core.Document, int64, error) {
	var docs []core.Document
	var cursorID int64
	if cv, ok := restDocGet(reply, "cursor"); ok && cv.Kind == core.KindDocument {
		cd := cv.Doc
		if idv, ok := restDocGet(cd, "id"); ok {
			if n, ok := restDocInt(idv); ok {
				cursorID = n
			}
		}
		for _, key := range keys {
			if bv, ok := restDocGet(cd, key); ok && bv.Kind == core.KindArray {
				for _, item := range bv.Array {
					if item.Kind == core.KindDocument {
						docs = append(docs, item.Doc.Clone())
					}
				}
				break
			}
		}
		return docs, cursorID, nil
	}
	for _, key := range keys {
		if bv, ok := restDocGet(reply, key); ok && bv.Kind == core.KindArray {
			for _, item := range bv.Array {
				if item.Kind == core.KindDocument {
					docs = append(docs, item.Doc.Clone())
				}
			}
			break
		}
	}
	return docs, cursorID, nil
}

type restCursorSource struct {
	mu        sync.Mutex
	server    *RESTServer
	db        string
	coll      string
	ns        string
	cursorID  int64
	batchSize int64
	queue     []core.Document
	done      bool
}

func (c *restCursorSource) Next(ctx context.Context) ([]byte, bool, error) {
	c.mu.Lock()
	if len(c.queue) > 0 {
		doc := c.queue[0]
		c.queue = c.queue[1:]
		if len(c.queue) == 0 && c.cursorID == 0 {
			c.done = true
		}
		c.mu.Unlock()
		b, err := codec.ToRelaxedJSON(doc)
		if err != nil {
			return nil, false, err
		}
		return []byte(b), true, nil
	}
	if c.done || c.cursorID == 0 {
		c.done = true
		c.mu.Unlock()
		return nil, false, nil
	}
	curID := c.cursorID
	batchSize := c.batchSize
	ns := c.ns
	db := c.db
	coll := c.coll
	c.mu.Unlock()

	args := core.Document{
		{Key: "getMore", Value: restInt(curID)},
		{Key: "collection", Value: restString(coll)},
	}
	if batchSize > 0 {
		args = append(args, core.Field{Key: "batchSize", Value: restInt(batchSize)})
	}
	if ns != "" {
		args = append(args, core.Field{Key: "ns", Value: restString(ns)})
	}
	reply, err := c.server.runEngine(ctx, db, "getMore", args)
	if err != nil {
		return nil, false, err
	}
	docs, newID, err := restExtractBatch(reply, "nextBatch", "documents")
	if err != nil {
		return nil, false, err
	}
	c.mu.Lock()
	c.cursorID = newID
	c.queue = append(c.queue, docs...)
	if len(c.queue) == 0 && c.cursorID == 0 {
		c.done = true
	}
	if len(c.queue) == 0 {
		c.mu.Unlock()
		return nil, false, nil
	}
	doc := c.queue[0]
	c.queue = c.queue[1:]
	if len(c.queue) == 0 && c.cursorID == 0 {
		c.done = true
	}
	c.mu.Unlock()
	b, err := codec.ToRelaxedJSON(doc)
	if err != nil {
		return nil, false, err
	}
	return []byte(b), true, nil
}

func (c *restCursorSource) Close() error {
	c.mu.Lock()
	c.done = true
	c.queue = nil
	c.mu.Unlock()
	return nil
}

func (s *RESTServer) encodeCursorToken(id CursorID) string {
	return base64.RawURLEncoding.EncodeToString([]byte("c:" + strconv.FormatUint(uint64(id), 10)))
}

func (s *RESTServer) decodeCursorToken(token string) (CursorID, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || !strings.HasPrefix(string(raw), "c:") {
		return 0, restBadRequest("invalid cursor token")
	}
	n, err := strconv.ParseUint(strings.TrimPrefix(string(raw), "c:"), 10, 64)
	if err != nil || n == 0 {
		return 0, restBadRequest("invalid cursor token")
	}
	return CursorID(n), nil
}

func (s *RESTServer) openRestCursor(src *restCursorSource) (CursorID, error) {
	reg := s.cursorRegistry()
	id, err := reg.Open(src)
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	s.cursorSrcs[id] = src
	s.mu.Unlock()
	return id, nil
}

func (s *RESTServer) cursorDone(id CursorID) bool {
	s.mu.Lock()
	src := s.cursorSrcs[id]
	s.mu.Unlock()
	if src == nil {
		return true
	}
	src.mu.Lock()
	defer src.mu.Unlock()
	return src.done
}

func (s *RESTServer) handleQuery(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	coll := r.PathValue("coll")
	body, err := s.readJSONBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	filter := core.Document{}
	if v, ok := restDocGet(body, "filter"); ok {
		if v.Kind != core.KindDocument {
			s.writeError(w, restBadRequest("filter must be an object"))
			return
		}
		filter = v.Doc.Clone()
	}
	limit := int64(100)
	if v, ok := restDocGet(body, "limit"); ok && v.Kind != core.KindNull {
		limit, err = restParseLimit(v, 100, 1000)
		if err != nil {
			s.writeError(w, err)
			return
		}
	}
	// Cursor continuation.
	if v, ok := restDocGet(body, "cursor"); ok && v.Kind != core.KindNull {
		if v.Kind != core.KindString || v.Str == "" {
			s.writeError(w, restBadRequest("cursor must be a non-empty string"))
			return
		}
		id, err := s.decodeCursorToken(v.Str)
		if err != nil {
			s.writeError(w, err)
			return
		}
		batch, err := s.cursorRegistry().GetMoreContext(r.Context(), id, uint32(limit))
		if err != nil {
			s.writeError(w, err)
			return
		}
		docs := make([]core.Document, 0, len(batch))
		for _, raw := range batch {
			d, err := codec.FromJSON(string(raw))
			if err != nil {
				s.writeError(w, core.Wrap(core.KindInternal, err, "decode cursor batch"))
				return
			}
			docs = append(docs, d)
		}
		next := ""
		if !s.cursorDone(id) {
			next = s.encodeCursorToken(id)
		}
		s.writeDoc(w, http.StatusOK, restQueryResponse(docs, next))
		return
	}
	args := core.Document{
		{Key: "find", Value: restString(coll)},
		{Key: "filter", Value: restDoc(filter)},
		{Key: "limit", Value: restInt(limit)},
	}
	for _, key := range []string{"projection", "sort"} {
		if v, ok := restDocGet(body, key); ok && v.Kind != core.KindNull {
			if v.Kind != core.KindDocument {
				s.writeError(w, restBadRequest("%s must be an object", key))
				return
			}
			args = append(args, core.Field{Key: key, Value: v})
		}
	}
	for _, f := range body {
		switch f.Key {
		case "filter", "projection", "sort", "limit", "cursor":
		default:
			s.writeError(w, restBadRequest("unknown query field %q", f.Key))
			return
		}
	}
	args, err = restAttachConcernsAndMaxTime(args, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	reply, err := s.runEngine(r.Context(), db, "find", args)
	if err != nil {
		s.writeError(w, err)
		return
	}
	docs, cursorID, err := restExtractBatch(reply, "firstBatch", "documents")
	if err != nil {
		s.writeError(w, err)
		return
	}
	var overflow []core.Document
	if int64(len(docs)) > limit {
		overflow = docs[limit:]
		docs = docs[:limit]
	}
	next := ""
	if cursorID != 0 || len(overflow) > 0 {
		ns := db + "." + coll
		if cv, ok := restDocGet(reply, "cursor"); ok && cv.Kind == core.KindDocument {
			if nsv, ok := restDocGet(cv.Doc, "ns"); ok && nsv.Kind == core.KindString {
				ns = nsv.Str
			}
		}
		src := &restCursorSource{
			server:    s,
			db:        db,
			coll:      coll,
			ns:        ns,
			cursorID:  cursorID,
			batchSize: limit,
			queue:     overflow,
		}
		id, err := s.openRestCursor(src)
		if err != nil {
			s.writeError(w, err)
			return
		}
		next = s.encodeCursorToken(id)
	}
	s.writeDoc(w, http.StatusOK, restQueryResponse(docs, next))
}

func restQueryResponse(docs []core.Document, next string) core.Document {
	arr := make([]core.Value, len(docs))
	for i, d := range docs {
		arr[i] = restDoc(d)
	}
	resp := core.Document{{Key: "documents", Value: restArr(arr)}}
	if next != "" {
		resp = append(resp, core.Field{Key: "nextCursor", Value: restString(next)})
	} else {
		resp = append(resp, core.Field{Key: "nextCursor", Value: core.Value{Kind: core.KindNull}})
	}
	return resp
}

func (s *RESTServer) handleInsert(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.lookupIdempotent(r); ok {
		s.replayIdempotent(w, r)
		return
	}
	db := r.PathValue("db")
	coll := r.PathValue("coll")
	body, err := s.readJSONBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	var docs []core.Document
	if v, ok := restDocGet(body, "documents"); ok && v.Kind == core.KindArray {
		for _, item := range v.Array {
			if item.Kind != core.KindDocument {
				s.writeError(w, restBadRequest("documents array must contain objects"))
				return
			}
			docs = append(docs, item.Doc.Clone())
		}
	} else {
		docs = []core.Document{body}
	}
	if len(docs) == 0 {
		s.writeError(w, restBadRequest("no documents supplied"))
		return
	}
	vals := make([]core.Value, len(docs))
	for i, d := range docs {
		vals[i] = restDoc(d)
	}
	args := core.Document{
		{Key: "insert", Value: restString(coll)},
		{Key: "documents", Value: restArr(vals)},
		{Key: "ordered", Value: restBool(true)},
	}
	args, err = restAttachConcernsAndMaxTime(args, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	reply, err := s.runEngine(r.Context(), db, "insert", args)
	if err != nil {
		s.writeError(w, err)
		return
	}
	ids := make([]core.Value, len(docs))
	if replyIDs, ok := restDocGet(reply, "insertedIds"); ok && replyIDs.Kind == core.KindArray {
		ids = append([]core.Value(nil), replyIDs.Array...)
	} else {
		for i, d := range docs {
			if v, ok := restDocGet(d, "_id"); ok {
				ids[i] = v
			} else {
				ids[i] = core.Value{Kind: core.KindNull}
			}
		}
	}
	resp := core.Document{
		{Key: "insertedIds", Value: restArr(ids)},
		{Key: "ids", Value: restArr(ids)},
	}
	s.writeCachedDoc(w, r, http.StatusCreated, resp, "")
}

func (s *RESTServer) replayIdempotent(w http.ResponseWriter, r *http.Request) {
	if cached, ok := s.lookupIdempotent(r); ok {
		if cached.etag != "" {
			w.Header().Set("ETag", cached.etag)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(cached.status)
		_, _ = w.Write(cached.body)
		return
	}
	s.writeError(w, core.Newf(core.KindInternal, "idempotent entry vanished"))
}

func restFilterFromGet(r *http.Request, db, coll string) core.Document {
	args := core.Document{
		{Key: "find", Value: restString(coll)},
		{Key: "filter", Value: restDoc(restIDFilter(r.PathValue("id")))},
		{Key: "limit", Value: restInt(1)},
	}
	if p := r.URL.Query().Get("projection"); p != "" {
		if d, err := codec.FromJSON(p); err == nil {
			args = append(args, core.Field{Key: "projection", Value: restDoc(d)})
		}
	}
	if rc, err := restReadConcern(r); err == nil && rc != nil {
		args = append(args, core.Field{Key: "readConcern", Value: restDoc(rc)})
	}
	return args
}

func (s *RESTServer) fetchOne(ctx context.Context, db, coll, id string) (core.Document, bool, error) {
	args := core.Document{
		{Key: "find", Value: restString(coll)},
		{Key: "filter", Value: restDoc(restIDFilter(id))},
		{Key: "limit", Value: restInt(1)},
	}
	reply, err := s.runEngine(ctx, db, "find", args)
	if err != nil {
		return nil, false, err
	}
	docs, _, err := restExtractBatch(reply, "firstBatch", "documents")
	if err != nil {
		return nil, false, err
	}
	if len(docs) == 0 {
		return nil, false, nil
	}
	return docs[0], true, nil
}

func (s *RESTServer) handleGet(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	coll := r.PathValue("coll")
	id := r.PathValue("id")
	if _, err := restReadConcern(r); err != nil {
		s.writeError(w, err)
		return
	}
	args := restFilterFromGet(r, db, coll)
	reply, err := s.runEngine(r.Context(), db, "find", args)
	if err != nil {
		s.writeError(w, err)
		return
	}
	docs, _, err := restExtractBatch(reply, "firstBatch", "documents")
	if err != nil {
		s.writeError(w, err)
		return
	}
	if len(docs) == 0 {
		s.writeError(w, &core.Error{Kind: core.KindNotFound, Msg: "document " + id + " not found"})
		return
	}
	doc := docs[0]
	etag := restETagFor(doc)
	w.Header().Set("ETag", etag)
	s.writeDoc(w, http.StatusOK, core.Document{{Key: "document", Value: restDoc(doc)}})
}

func (s *RESTServer) handlePatch(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.lookupIdempotent(r); ok {
		s.replayIdempotent(w, r)
		return
	}
	db := r.PathValue("db")
	coll := r.PathValue("coll")
	id := r.PathValue("id")
	body, err := s.readJSONBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	updateVal, ok := restDocGet(body, "update")
	if !ok || updateVal.Kind != core.KindDocument {
		s.writeError(w, restBadRequest("update must be an object"))
		return
	}
	current, found, err := s.fetchOne(r.Context(), db, coll, id)
	if err != nil {
		s.writeError(w, err)
		return
	}
	if !found {
		s.writeError(w, &core.Error{Kind: core.KindNotFound, Msg: "document " + id + " not found"})
		return
	}
	etag := restETagFor(current)
	if im := r.Header.Get("If-Match"); im != "" && !restMatchETag(im, etag) {
		s.writeConflictWithDocument(w, current, etag)
		return
	}
	args := core.Document{
		{Key: "update", Value: restString(coll)},
		{Key: "updates", Value: restArr([]core.Value{restDoc(core.Document{
			{Key: "q", Value: restDoc(restIDFilter(id))},
			{Key: "u", Value: updateVal},
			{Key: "multi", Value: restBool(false)},
		})})},
		{Key: "ordered", Value: restBool(true)},
	}
	if im := r.Header.Get("If-Match"); im != "" {
		args = append(args, core.Field{Key: "ifMatchVersion", Value: restString(strings.Trim(etag, `"`))})
	}
	args, err = restAttachConcernsAndMaxTime(args, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	reply, err := s.runEngine(r.Context(), db, "update", args)
	if err != nil {
		s.writeError(w, err)
		return
	}
	modified := int64(0)
	if mv, ok := restDocGet(reply, "modifiedCount"); ok {
		if n, ok := restDocInt(mv); ok {
			modified = n
		}
	}
	doc, found, err := s.fetchOne(r.Context(), db, coll, id)
	if err != nil {
		s.writeError(w, err)
		return
	}
	if !found {
		s.writeError(w, &core.Error{Kind: core.KindNotFound, Msg: "document " + id + " not found after update"})
		return
	}
	resp := core.Document{
		{Key: "document", Value: restDoc(doc)},
		{Key: "modified", Value: restBool(modified > 0)},
	}
	s.writeCachedDoc(w, r, http.StatusOK, resp, restETagFor(doc))
}

func (s *RESTServer) writeConflictWithDocument(w http.ResponseWriter, doc core.Document, etag string) {
	cur := core.Document{}
	// The caller only receives a compact conflict error plus current document.
	_ = cur
	errDoc := core.Document{{Key: "error", Value: restDoc(core.Document{
		{Key: "code", Value: restString("conflict")},
		{Key: "message", Value: restString("If-Match version mismatch")},
	})}}
	errDoc = append(errDoc, core.Field{Key: "document", Value: restDoc(doc)})
	body, _ := codec.ToRelaxedJSON(errDoc)
	if etag != "" {
		w.Header().Set("ETag", etag)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusConflict)
	_, _ = io.WriteString(w, body)
}

func (s *RESTServer) handlePut(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.lookupIdempotent(r); ok {
		s.replayIdempotent(w, r)
		return
	}
	db := r.PathValue("db")
	coll := r.PathValue("coll")
	id := r.PathValue("id")
	body, err := s.readJSONBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	doc := body.Clone()
	if v, ok := restDocGet(doc, "_id"); ok {
		if v.Kind != core.KindString || v.Str != id {
			s.writeError(w, restBadRequest("document _id must match path id"))
			return
		}
	} else {
		doc = append(core.Document{{Key: "_id", Value: restString(id)}}, doc...)
	}
	upsert := false
	if raw := r.URL.Query().Get("upsert"); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			s.writeError(w, restBadRequest("invalid upsert value %q", raw))
			return
		}
		upsert = b
	}
	current, found, err := s.fetchOne(r.Context(), db, coll, id)
	if err != nil {
		s.writeError(w, err)
		return
	}
	if found {
		etag := restETagFor(current)
		if im := r.Header.Get("If-Match"); im != "" && !restMatchETag(im, etag) {
			s.writeConflictWithDocument(w, current, etag)
			return
		}
	} else if r.Header.Get("If-Match") != "" {
		s.writeConflictWithDocument(w, nil, "")
		return
	}
	if !found && !upsert {
		// PUT replaces an existing document; upsert=true creates it.
		args := core.Document{
			{Key: "update", Value: restString(coll)},
			{Key: "updates", Value: restArr([]core.Value{restDoc(core.Document{
				{Key: "q", Value: restDoc(restIDFilter(id))},
				{Key: "u", Value: restDoc(doc)},
				{Key: "upsert", Value: restBool(false)},
				{Key: "multi", Value: restBool(false)},
			})})},
		}
		args, err = restAttachConcernsAndMaxTime(args, r)
		if err != nil {
			s.writeError(w, err)
			return
		}
		if _, err := s.runEngine(r.Context(), db, "update", args); err != nil {
			s.writeError(w, err)
			return
		}
		s.writeError(w, &core.Error{Kind: core.KindNotFound, Msg: "document " + id + " not found"})
		return
	}
	args := core.Document{
		{Key: "update", Value: restString(coll)},
		{Key: "updates", Value: restArr([]core.Value{restDoc(core.Document{
			{Key: "q", Value: restDoc(restIDFilter(id))},
			{Key: "u", Value: restDoc(doc)},
			{Key: "upsert", Value: restBool(upsert)},
			{Key: "multi", Value: restBool(false)},
		})})},
		{Key: "ordered", Value: restBool(true)},
	}
	args, err = restAttachConcernsAndMaxTime(args, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	if _, err := s.runEngine(r.Context(), db, "update", args); err != nil {
		s.writeError(w, err)
		return
	}
	out, _, err := s.fetchOne(r.Context(), db, coll, id)
	if err != nil {
		s.writeError(w, err)
		return
	}
	if len(out) == 0 {
		out = doc
	}
	status := http.StatusOK
	if !found {
		status = http.StatusCreated
	}
	resp := core.Document{{Key: "document", Value: restDoc(out)}}
	s.writeCachedDoc(w, r, status, resp, restETagFor(out))
}

func (s *RESTServer) handleDelete(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.lookupIdempotent(r); ok {
		s.replayIdempotent(w, r)
		return
	}
	db := r.PathValue("db")
	coll := r.PathValue("coll")
	id := r.PathValue("id")
	current, found, err := s.fetchOne(r.Context(), db, coll, id)
	if err != nil {
		s.writeError(w, err)
		return
	}
	if !found {
		s.writeError(w, &core.Error{Kind: core.KindNotFound, Msg: "document " + id + " not found"})
		return
	}
	etag := restETagFor(current)
	if im := r.Header.Get("If-Match"); im != "" && !restMatchETag(im, etag) {
		s.writeConflictWithDocument(w, current, etag)
		return
	}
	args := core.Document{
		{Key: "delete", Value: restString(coll)},
		{Key: "deletes", Value: restArr([]core.Value{restDoc(core.Document{
			{Key: "q", Value: restDoc(restIDFilter(id))},
			{Key: "limit", Value: restInt32(1)},
		})})},
		{Key: "ordered", Value: restBool(true)},
	}
	if im := r.Header.Get("If-Match"); im != "" {
		args = append(args, core.Field{Key: "ifMatchVersion", Value: restString(strings.Trim(etag, `"`))})
	}
	args, err = restAttachConcernsAndMaxTime(args, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	reply, err := s.runEngine(r.Context(), db, "delete", args)
	if err != nil {
		s.writeError(w, err)
		return
	}
	deleted := int64(0)
	if dv, ok := restDocGet(reply, "deletedCount"); ok {
		if n, ok := restDocInt(dv); ok {
			deleted = n
		}
	} else {
		deleted = 1
	}
	resp := core.Document{{Key: "deletedCount", Value: restInt(deleted)}}
	s.writeCachedDoc(w, r, http.StatusOK, resp, "")
}

func (s *RESTServer) handleAggregate(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	coll := r.PathValue("coll")
	body, err := s.readJSONBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	pv, ok := restDocGet(body, "pipeline")
	if !ok || pv.Kind != core.KindArray {
		s.writeError(w, restBadRequest("pipeline must be an array"))
		return
	}
	for _, item := range pv.Array {
		if item.Kind != core.KindDocument {
			s.writeError(w, restBadRequest("pipeline stages must be objects"))
			return
		}
	}
	args := core.Document{
		{Key: "aggregate", Value: restString(coll)},
		{Key: "pipeline", Value: pv},
		{Key: "cursor", Value: restDoc(core.Document{})},
	}
	args, err = restAttachConcernsAndMaxTime(args, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	reply, err := s.runEngine(r.Context(), db, "aggregate", args)
	if err != nil {
		s.writeError(w, err)
		return
	}
	docs, _, err := restExtractBatch(reply, "firstBatch", "documents")
	if err != nil {
		s.writeError(w, err)
		return
	}
	vals := make([]core.Value, len(docs))
	for i, d := range docs {
		vals[i] = restDoc(d)
	}
	s.writeDoc(w, http.StatusOK, core.Document{{Key: "documents", Value: restArr(vals)}})
}

func (s *RESTServer) handleChanges(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	coll := r.PathValue("coll")
	since := r.URL.Query().Get("since")
	if since == "" {
		since = r.Header.Get("Last-Event-ID")
	}
	var filter core.Document
	if raw := r.URL.Query().Get("filter"); raw != "" {
		d, err := codec.FromJSON(raw)
		if err != nil {
			s.writeError(w, restBadRequest("invalid filter: %v", err))
			return
		}
		filter = d
	}
	flusher, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	if flusher != nil {
		flusher.Flush()
	}
	poll := s.ChangePollInterval
	if poll <= 0 {
		poll = 100 * time.Millisecond
	}
	heartbeat := s.HeartbeatInterval
	if heartbeat <= 0 {
		heartbeat = 15 * time.Second
	}
	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	hb := time.NewTicker(heartbeat)
	defer hb.Stop()
	token := since
	for {
		args := core.Document{
			{Key: "changes", Value: restString(coll)},
			{Key: "since", Value: restString(token)},
		}
		if filter != nil {
			args = append(args, core.Field{Key: "filter", Value: restDoc(filter)})
		}
		reply, err := s.runEngine(r.Context(), db, "changes", args)
		if err != nil {
			if r.Context().Err() != nil {
				return
			}
			// If headers are already committed, emit an SSE error event and stop.
			errJSON, _ := codec.ToRelaxedJSON(core.Document{{Key: "error", Value: restString(err.Error())}})
			_, _ = io.WriteString(w, "event: error\ndata: "+errJSON+"\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			return
		}
		events, _, err := restExtractBatch(reply, "events", "documents")
		if err != nil {
			return
		}
		if nv, ok := restDocGet(reply, "nextToken"); ok && nv.Kind == core.KindString && nv.Str != "" {
			token = nv.Str
		}
		for _, ev := range events {
			evToken := token
			if tv, ok := restDocGet(ev, "_id"); ok && tv.Kind == core.KindString && tv.Str != "" {
				evToken = tv.Str
				token = tv.Str
			}
			data, err := codec.ToRelaxedJSON(ev)
			if err != nil {
				continue
			}
			_, _ = io.WriteString(w, "id: "+evToken+"\nevent: change\ndata: "+data+"\n\n")
			if flusher != nil {
				flusher.Flush()
			}
		}
		if dv, ok := restDocGet(reply, "done"); ok && dv.Kind == core.KindBool && dv.Bool {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-hb.C:
			_, _ = io.WriteString(w, ": heartbeat\n\n")
			if flusher != nil {
				flusher.Flush()
			}
		case <-ticker.C:
		}
	}
}

// --- index/collection/admin endpoints ---

func (s *RESTServer) handleListIndexes(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	coll := r.PathValue("coll")
	reply, err := s.runEngine(r.Context(), db, "listIndexes", core.Document{{Key: "listIndexes", Value: restString(coll)}})
	if err != nil {
		s.writeError(w, err)
		return
	}
	docs, _, err := restExtractBatch(reply, "firstBatch", "indexes")
	if err != nil {
		s.writeError(w, err)
		return
	}
	vals := make([]core.Value, len(docs))
	for i, d := range docs {
		vals[i] = restDoc(d)
	}
	s.writeDoc(w, http.StatusOK, core.Document{{Key: "indexes", Value: restArr(vals)}})
}

func (s *RESTServer) handleCreateIndex(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	coll := r.PathValue("coll")
	body, err := s.readJSONBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	if _, ok := restDocGet(body, "keys"); !ok {
		s.writeError(w, restBadRequest("index spec requires keys"))
		return
	}
	if _, ok := restDocGet(body, "name"); !ok {
		s.writeError(w, restBadRequest("index spec requires name"))
		return
	}
	args := core.Document{
		{Key: "createIndexes", Value: restString(coll)},
		{Key: "indexes", Value: restArr([]core.Value{restDoc(body)})},
	}
	reply, err := s.runEngine(r.Context(), db, "createIndexes", args)
	if err != nil {
		s.writeError(w, err)
		return
	}
	name, _ := restDocGet(body, "name")
	resp := core.Document{{Key: "name", Value: name}}
	if v, ok := restDocGet(reply, "ok"); ok {
		resp = append(resp, core.Field{Key: "ok", Value: v})
	}
	s.writeDoc(w, http.StatusCreated, resp)
}

func (s *RESTServer) handleDropIndex(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	coll := r.PathValue("coll")
	name := r.PathValue("name")
	_, err := s.runEngine(r.Context(), db, "dropIndexes", core.Document{
		{Key: "dropIndexes", Value: restString(coll)},
		{Key: "index", Value: restString(name)},
	})
	if err != nil {
		s.writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *RESTServer) handleStats(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	coll := r.PathValue("coll")
	reply, err := s.runEngine(r.Context(), db, "collStats", core.Document{{Key: "collStats", Value: restString(coll)}})
	if err != nil {
		s.writeError(w, err)
		return
	}
	s.writeDoc(w, http.StatusOK, reply)
}

func (s *RESTServer) handleListCollections(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	reply, err := s.runEngine(r.Context(), db, "listCollections", core.Document{{Key: "listCollections", Value: restInt32(1)}})
	if err != nil {
		s.writeError(w, err)
		return
	}
	docs, _, err := restExtractBatch(reply, "firstBatch", "collections")
	if err != nil {
		s.writeError(w, err)
		return
	}
	vals := make([]core.Value, len(docs))
	for i, d := range docs {
		vals[i] = restDoc(d)
	}
	s.writeDoc(w, http.StatusOK, core.Document{{Key: "collections", Value: restArr(vals)}})
}

func (s *RESTServer) handleCreateCollection(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	body, err := s.readJSONBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	nameVal, ok := restDocGet(body, "name")
	if !ok || nameVal.Kind != core.KindString || nameVal.Str == "" {
		s.writeError(w, restBadRequest("collection name is required"))
		return
	}
	args := core.Document{{Key: "create", Value: nameVal}}
	for _, f := range body {
		switch f.Key {
		case "name":
		case "validator", "schemaVersion", "caps", "capped", "size", "max", "timeseries", "expireAfterSeconds", "collation":
			args = append(args, f)
		default:
			s.writeError(w, restBadRequest("unknown collection option %q", f.Key))
			return
		}
	}
	if _, err := s.runEngine(r.Context(), db, "create", args); err != nil {
		s.writeError(w, err)
		return
	}
	s.writeDoc(w, http.StatusCreated, core.Document{{Key: "collection", Value: restString(nameVal.Str)}})
}

func (s *RESTServer) handleDropCollection(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	coll := r.PathValue("coll")
	if _, err := s.runEngine(r.Context(), db, "drop", core.Document{{Key: "drop", Value: restString(coll)}}); err != nil {
		s.writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *RESTServer) handleSchema(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	coll := r.PathValue("coll")
	reply, err := s.runEngine(r.Context(), db, "listCollections", core.Document{
		{Key: "listCollections", Value: restInt32(1)},
		{Key: "filter", Value: restDoc(core.Document{{Key: "name", Value: restString(coll)}})},
	})
	if err != nil {
		s.writeError(w, err)
		return
	}
	docs, _, err := restExtractBatch(reply, "firstBatch", "collections")
	if err != nil {
		s.writeError(w, err)
		return
	}
	if len(docs) == 0 {
		s.writeError(w, &core.Error{Kind: core.KindNotFound, Msg: "collection " + coll + " not found"})
		return
	}
	idxReply, err := s.runEngine(r.Context(), db, "listIndexes", core.Document{{Key: "listIndexes", Value: restString(coll)}})
	if err != nil {
		idxReply = core.Document{}
	}
	indexes, _, _ := restExtractBatch(idxReply, "firstBatch", "indexes")
	idxVals := make([]core.Value, len(indexes))
	for i, d := range indexes {
		idxVals[i] = restDoc(d)
	}
	resp := core.Document{
		{Key: "collection", Value: restDoc(docs[0])},
		{Key: "indexes", Value: restArr(idxVals)},
	}
	s.writeDoc(w, http.StatusOK, resp)
}

func (s *RESTServer) handleKillCursor(w http.ResponseWriter, r *http.Request) {
	token := r.PathValue("cursor")
	id, err := s.decodeCursorToken(token)
	if err != nil {
		s.writeError(w, err)
		return
	}
	if err := s.cursorRegistry().Kill(id); err != nil {
		s.writeError(w, err)
		return
	}
	s.mu.Lock()
	delete(s.cursorSrcs, id)
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

// ServeRESTConnection serves HTTP requests arriving on a single Stream.
func ServeRESTConnection(stream Stream) error {
	return NewRESTServer(nil).ServeRESTConnection(stream)
}

// ServeRESTConnection serves HTTP requests on stream until it closes.
func (s *RESTServer) ServeRESTConnection(stream Stream) error {
	if stream == nil {
		return core.Newf(core.KindValidation, "nil REST stream")
	}
	conn := &restStreamConn{stream: stream, done: make(chan struct{})}
	ln := &restSingleListener{conn: conn, done: conn.done}
	srv := &http.Server{Handler: s.Handler()}
	err := srv.Serve(ln)
	if errors.Is(err, net.ErrClosed) || errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

type restStreamConn struct {
	stream Stream
	done   chan struct{}
	once   sync.Once
}

func (c *restStreamConn) Read(p []byte) (int, error)  { return c.stream.Read(p) }
func (c *restStreamConn) Write(p []byte) (int, error) { return c.stream.Write(p) }
func (c *restStreamConn) Close() error {
	var err error
	c.once.Do(func() {
		close(c.done)
		err = c.stream.Close()
	})
	return err
}
func (c *restStreamConn) LocalAddr() net.Addr                { return restAddr("local") }
func (c *restStreamConn) RemoteAddr() net.Addr               { return restAddr("remote") }
func (c *restStreamConn) SetDeadline(t time.Time) error      { return nil }
func (c *restStreamConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *restStreamConn) SetWriteDeadline(t time.Time) error { return nil }

type restAddr string

func (a restAddr) Network() string { return "stream" }
func (a restAddr) String() string  { return string(a) }

type restSingleListener struct {
	conn    net.Conn
	done    chan struct{}
	mu      sync.Mutex
	claimed bool
	closed  chan struct{}
}

func (l *restSingleListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	if !l.claimed {
		l.claimed = true
		l.mu.Unlock()
		return l.conn, nil
	}
	l.mu.Unlock()
	<-l.done
	return nil, net.ErrClosed
}
func (l *restSingleListener) Close() error {
	select {
	case <-l.done:
	default:
	}
	return nil
}
func (l *restSingleListener) Addr() net.Addr { return restAddr("listener") }
