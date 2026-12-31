package server

import (
	"bytes"
	"context"
	"crypto/sha256"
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

	"github.com/klauspost/compress/zstd"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/edge"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/shard"
)

// Sync HTTP/SSE server (task M11-08).
//
// Wraps edge.SyncServer (Handshake/Bootstrap/Pull/Push/Stream) behind the
// /sync/v1 HTTP API described in docs/OFFLINE_SYNC.md §6:
//
//	POST   /sync/v1/handshake
//	GET    /sync/v1/scopes
//	POST   /sync/v1/scopes
//	GET    /sync/v1/scopes/{scopeId}
//	PUT    /sync/v1/scopes/{scopeId}
//	DELETE /sync/v1/scopes/{scopeId}
//	POST   /sync/v1/scopes/{scopeId}/bootstrap
//	POST   /sync/v1/scopes/{scopeId}/pull
//	POST   /sync/v1/scopes/{scopeId}/push
//	GET    /sync/v1/scopes/{scopeId}/stream    (SSE or long-poll)
//	GET    /sync/v1/scopes/{scopeId}/longpoll  (long-poll fallback)
//
// Per-device authentication is enforced on every endpoint; non-loopback
// requests require TLS; request/response bodies support optional zstd; stable
// error codes come from OFFLINE_SYNC §6.6; sync sessions/batches are audited and
// metered; scopes can be merged across shards via M9-07.

// SyncProtocolVersion is the sync protocol version implemented here.
const SyncProtocolVersion = 1

// SyncDevice is one authenticated device credential.
type SyncDevice struct {
	ClientID  string
	DeviceID  string
	Principal security.Principal
	Revoked   bool
}

// SyncAuthenticator validates per-device sync credentials.
type SyncAuthenticator interface {
	AuthenticateSync(ctx context.Context, r *http.Request) (SyncDevice, error)
}

// SyncAuthFunc adapts a function to SyncAuthenticator.
type SyncAuthFunc func(ctx context.Context, r *http.Request) (SyncDevice, error)

// AuthenticateSync implements SyncAuthenticator.
func (f SyncAuthFunc) AuthenticateSync(ctx context.Context, r *http.Request) (SyncDevice, error) {
	if f == nil {
		return SyncDevice{}, syncErr(edge.ErrUnauthorized, "sync authentication is not configured")
	}
	return f(ctx, r)
}

// SyncTokenLookup resolves a bearer device token.
type SyncTokenLookup func(token string) (SyncDevice, bool, error)

// NewBearerSyncAuthenticator validates Authorization: Bearer <token> (or
// X-Mkdocument-Device-Token) using lookup.
func NewBearerSyncAuthenticator(lookup SyncTokenLookup) SyncAuthenticator {
	return SyncAuthFunc(func(_ context.Context, r *http.Request) (SyncDevice, error) {
		token := BearerToken(r)
		if token == "" {
			return SyncDevice{}, syncErr(edge.ErrUnauthorized, "missing device credential")
		}
		if lookup == nil {
			return SyncDevice{}, syncErr(edge.ErrUnauthorized, "device credential lookup is not configured")
		}
		dev, ok, err := lookup(token)
		if err != nil {
			return SyncDevice{}, err
		}
		if !ok {
			return SyncDevice{}, syncErr(edge.ErrUnauthorized, "invalid device credential")
		}
		if dev.Revoked {
			return SyncDevice{}, syncErr(edge.ErrDeviceRevoked, "device credential has been revoked")
		}
		return dev, nil
	})
}

// BearerToken extracts a device token from the request headers.
func BearerToken(r *http.Request) string {
	if r == nil {
		return ""
	}
	if h := strings.TrimSpace(r.Header.Get("Authorization")); h != "" {
		if v, ok := strings.CutPrefix(h, "Bearer "); ok {
			return strings.TrimSpace(v)
		}
	}
	return strings.TrimSpace(r.Header.Get("X-Mkdocument-Device-Token"))
}

// ShardedSourceProvider supplies per-shard change sources for sharded scope pull
// (M9-07 MergeSync). Each call returns sources positioned from the beginning;
// entries already beyond the scope checkpoint are skipped by MergeSync.
type ShardedSourceProvider interface {
	Sources(ctx context.Context, clientID string, scope edge.Scope) ([]shard.SyncSource, error)
}

// ShardedSourceFunc adapts a function to ShardedSourceProvider.
type ShardedSourceFunc func(ctx context.Context, clientID string, scope edge.Scope) ([]shard.SyncSource, error)

// Sources implements ShardedSourceProvider.
func (f ShardedSourceFunc) Sources(ctx context.Context, clientID string, scope edge.Scope) ([]shard.SyncSource, error) {
	return f(ctx, clientID, scope)
}

// SyncHTTPServerConfig configures a SyncHTTPServer.
type SyncHTTPServerConfig struct {
	Server *edge.SyncServer
	Scopes *edge.ScopeEngine
	Auth   SyncAuthenticator
	Audit  *security.AuditLog
	// Metrics receives sync counters/gauges/histograms (nil disables).
	Metrics core.Metrics
	// RateLimit applies per-device token-bucket admission when non-zero.
	RateLimit *security.RateLimit
	// RateLimiter overrides RateLimit with an injected limiter (kind "sync").
	RateLimiter *security.RateLimiter
	// MaxBodyBytes limits decoded request bodies (default 8 MiB).
	MaxBodyBytes int64
	// MaxStreamsPerScope caps concurrent streams per (client, scope) (default 8).
	MaxStreamsPerScope int
	// MaxTotalStreams caps total concurrent streams (0 = unlimited).
	MaxTotalStreams int
	// HeartbeatInterval is the SSE heartbeat period (default 20s).
	HeartbeatInterval time.Duration
	// LongPollMaxWait caps long-poll wait duration (default 25s).
	LongPollMaxWait time.Duration
	// StreamPollInterval controls sharded stream polling (default 100ms).
	StreamPollInterval time.Duration
	// ShardSources enables sharded pull/stream merge via M9-07.
	ShardSources ShardedSourceProvider
	// ConflictSiblingRetentionSecs is advertised on handshake (default 30d).
	ConflictSiblingRetentionSecs int
	// AllowInsecureNonLoopback disables the TLS requirement for non-loopback
	// clients (explicit opt-out for tests/proxies).
	AllowInsecureNonLoopback bool
	// DisableZstd disables request/response zstd compression.
	DisableZstd bool
	// Now overrides the wall clock.
	Now func() time.Time
}

type syncScopeKey struct {
	client string
	scope  string
}

type syncStreamKey struct {
	client string
	scope  string
}

// SyncHTTPServer implements the /sync/v1 HTTP surface.
type SyncHTTPServer struct {
	cfg     SyncHTTPServerConfig
	server  *edge.SyncServer
	scopes  *edge.ScopeEngine
	auth    SyncAuthenticator
	audit   *security.AuditLog
	metrics core.Metrics
	limiter *security.RateLimiter

	mu         sync.Mutex
	scopeDefs  map[syncScopeKey]edge.Scope
	streams    map[syncStreamKey]int
	totalOpen  int
	mux        *http.ServeMux
	handler    http.Handler
	nowFn      func() time.Time
	maxBody    int64
	heartbeats time.Duration
	longPoll   time.Duration
	pollEvery  time.Duration
	maxStreams int
}

// NewSyncHTTPServer creates a sync HTTP server for cfg.Server.
func NewSyncHTTPServer(cfg SyncHTTPServerConfig) (*SyncHTTPServer, error) {
	if cfg.Server == nil {
		return nil, core.Newf(core.KindValidation, "sync HTTP server requires an edge SyncServer")
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 8 << 20
	}
	if cfg.MaxStreamsPerScope <= 0 {
		cfg.MaxStreamsPerScope = 8
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 20 * time.Second
	}
	if cfg.LongPollMaxWait <= 0 {
		cfg.LongPollMaxWait = 25 * time.Second
	}
	if cfg.StreamPollInterval <= 0 {
		cfg.StreamPollInterval = 100 * time.Millisecond
	}
	if cfg.ConflictSiblingRetentionSecs <= 0 {
		cfg.ConflictSiblingRetentionSecs = core.DefaultSyncConfig().ConflictSiblingRetentionSecs
	}
	s := &SyncHTTPServer{
		cfg:        cfg,
		server:     cfg.Server,
		scopes:     cfg.Scopes,
		auth:       cfg.Auth,
		audit:      cfg.Audit,
		metrics:    cfg.Metrics,
		limiter:    cfg.RateLimiter,
		scopeDefs:  make(map[syncScopeKey]edge.Scope),
		streams:    make(map[syncStreamKey]int),
		nowFn:      cfg.Now,
		maxBody:    cfg.MaxBodyBytes,
		heartbeats: cfg.HeartbeatInterval,
		longPoll:   cfg.LongPollMaxWait,
		pollEvery:  cfg.StreamPollInterval,
		maxStreams: cfg.MaxStreamsPerScope,
	}
	if s.nowFn == nil {
		s.nowFn = time.Now
	}
	if s.limiter == nil && cfg.RateLimit != nil {
		if cfg.RateLimit.OpsPerSec > 0 || cfg.RateLimit.BytesPerSec > 0 || cfg.RateLimit.Burst > 0 || cfg.RateLimit.BytesBurst > 0 {
			s.limiter = security.NewRateLimiter()
			s.limiter.SetLimit("sync", *cfg.RateLimit)
		}
	}
	s.mux = s.buildMux()
	return s, nil
}

// Handler returns the HTTP handler for the sync API.
func (s *SyncHTTPServer) Handler() http.Handler { return s.handler }

// Server returns the wrapped edge sync server.
func (s *SyncHTTPServer) Server() *edge.SyncServer { return s.server }

func (s *SyncHTTPServer) now() time.Time {
	if s.nowFn != nil {
		return s.nowFn()
	}
	return time.Now()
}

func (s *SyncHTTPServer) buildMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /sync/v1/handshake", s.handleHandshake)
	mux.HandleFunc("GET /sync/v1/scopes", s.handleListScopes)
	mux.HandleFunc("POST /sync/v1/scopes", s.handlePutScope)
	mux.HandleFunc("GET /sync/v1/scopes/{scopeId}", s.handleGetScope)
	mux.HandleFunc("PUT /sync/v1/scopes/{scopeId}", s.handlePutScope)
	mux.HandleFunc("DELETE /sync/v1/scopes/{scopeId}", s.handleDeleteScope)
	mux.HandleFunc("POST /sync/v1/scopes/{scopeId}/bootstrap", s.handleBootstrap)
	mux.HandleFunc("POST /sync/v1/scopes/{scopeId}/pull", s.handlePull)
	mux.HandleFunc("POST /sync/v1/scopes/{scopeId}/push", s.handlePush)
	mux.HandleFunc("GET /sync/v1/scopes/{scopeId}/stream", s.handleStream)
	mux.HandleFunc("GET /sync/v1/scopes/{scopeId}/longpoll", s.handleLongPoll)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		_ = s.writeJSON(w, r, http.StatusNotFound, syncErrorEnvelope{
			Error: syncErrorDetail{Code: string(edge.ErrBadRequest), Message: "unknown sync endpoint " + r.URL.Path},
		})
	})
	s.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				_ = s.writeJSON(w, r, http.StatusInternalServerError, syncErrorEnvelope{
					Error: syncErrorDetail{Code: string(edge.ErrInternal), Message: fmt.Sprintf("sync handler panic: %v", rec)},
				})
			}
		}()
		mux.ServeHTTP(w, r)
	})
	return mux
}

// --- errors & transport helpers ---

type syncErrorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Reason  string `json:"reason,omitempty"`
}

type syncErrorEnvelope struct {
	Error syncErrorDetail `json:"error"`
}

func syncErr(code edge.ErrorCode, format string, args ...any) *edge.SyncError {
	return &edge.SyncError{Code: code, Message: fmt.Sprintf(format, args...)}
}

func syncErrWithRetry(code edge.ErrorCode, retryAfter int, format string, args ...any) *edge.SyncError {
	return &edge.SyncError{Code: code, Message: fmt.Sprintf(format, args...), RetryAfterSec: retryAfter}
}

func syncErrorStatus(err error) (status int, code string, msg string, reason string, retryAfter int) {
	if err == nil {
		return http.StatusOK, "", "", "", 0
	}
	var se *edge.SyncError
	if edge.AsSyncError(err, &se) {
		status = http.StatusInternalServerError
		code = string(se.Code)
		msg = se.Message
		retryAfter = se.RetryAfterSec
		switch se.Code {
		case edge.ErrUnauthorized, edge.ErrDeviceRevoked:
			status = http.StatusUnauthorized
		case edge.ErrForbidden:
			status = http.StatusForbidden
		case edge.ErrConflict:
			status = http.StatusConflict
		case edge.ErrPayloadTooLarge:
			status = http.StatusRequestEntityTooLarge
		case edge.ErrSchemaOutdated:
			status = http.StatusUnprocessableEntity
		case edge.ErrResyncRequired:
			status = http.StatusConflict
			reason = se.Message
		case edge.ErrRateLimited:
			status = http.StatusTooManyRequests
		case edge.ErrOverloaded:
			status = http.StatusServiceUnavailable
		case edge.ErrBadRequest:
			status = http.StatusBadRequest
		case edge.ErrInternal:
			status = http.StatusInternalServerError
		}
		if msg == "" {
			msg = string(se.Code)
		}
		return status, code, msg, reason, retryAfter
	}
	var ce *core.Error
	if errors.As(err, &ce) {
		msg = ce.Msg
		if msg == "" {
			msg = err.Error()
		}
		switch ce.Kind {
		case core.KindValidation, core.KindUnsupported:
			return http.StatusBadRequest, string(edge.ErrBadRequest), msg, "", 0
		case core.KindNotFound:
			return http.StatusForbidden, string(edge.ErrForbidden), msg, "", 0
		case core.KindConflict, core.KindDuplicateKey, core.KindDeadlock:
			return http.StatusConflict, string(edge.ErrConflict), msg, "", 0
		case core.KindOverloaded:
			return http.StatusServiceUnavailable, string(edge.ErrOverloaded), msg, "", 1
		case core.KindTimeout:
			return http.StatusServiceUnavailable, string(edge.ErrOverloaded), msg, "", 1
		default:
			return http.StatusInternalServerError, string(edge.ErrInternal), msg, "", 0
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return http.StatusServiceUnavailable, string(edge.ErrOverloaded), err.Error(), "", 1
	}
	return http.StatusInternalServerError, string(edge.ErrInternal), err.Error(), "", 0
}

func (s *SyncHTTPServer) writeSyncError(w http.ResponseWriter, r *http.Request, err error) {
	status, code, msg, reason, retryAfter := syncErrorStatus(err)
	if retryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
	}
	_ = s.writeJSON(w, r, status, syncErrorEnvelope{Error: syncErrorDetail{Code: code, Message: msg, Reason: reason}})
}

func isLoopbackRemote(remote string) bool {
	if remote == "" {
		return true
	}
	host := remote
	if h, _, err := net.SplitHostPort(remote); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func acceptsZstd(r *http.Request) bool {
	if r == nil {
		return false
	}
	for _, h := range r.Header.Values("Accept-Encoding") {
		for _, part := range strings.Split(h, ",") {
			name := strings.TrimSpace(strings.SplitN(part, ";", 2)[0])
			if strings.EqualFold(name, "zstd") {
				return true
			}
		}
	}
	return strings.Contains(strings.ToLower(r.Header.Get("X-Mkdocument-Compression")), "zstd")
}

func rawJSONBytes(b []byte) json.RawMessage {
	if len(b) == 0 {
		return nil
	}
	trimmed := bytes.TrimSpace(b)
	if len(trimmed) == 0 {
		return nil
	}
	if json.Valid(trimmed) {
		return append(json.RawMessage(nil), trimmed...)
	}
	if doc, err := codec.DecodeBSON(b); err == nil {
		if raw, err := codec.ToExtendedJSON(doc); err == nil && json.Valid([]byte(raw)) {
			return json.RawMessage(raw)
		}
	}
	q, _ := json.Marshal(string(b))
	return json.RawMessage(q)
}

func (s *SyncHTTPServer) writeJSON(w http.ResponseWriter, r *http.Request, status int, v any) error {
	body, err := json.Marshal(v)
	if err != nil {
		status = http.StatusInternalServerError
		body = []byte(`{"error":{"code":"internal","message":"encode response"}}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Add("Vary", "Accept-Encoding")
	if !s.cfg.DisableZstd && acceptsZstd(r) && len(body) > 0 {
		var buf bytes.Buffer
		enc, err := zstd.NewWriter(&buf)
		if err == nil {
			_, werr := enc.Write(body)
			cerr := enc.Close()
			if werr == nil && cerr == nil {
				body = buf.Bytes()
				w.Header().Set("Content-Encoding", "zstd")
			}
		}
	} else if !s.cfg.DisableZstd && acceptsZstd(r) {
		// no body to compress
	}
	w.Header().Del("Content-Length")
	w.WriteHeader(status)
	_, err = w.Write(body)
	return err
}

// readBody decodes an optional zstd-compressed request body bounded by
// MaxBodyBytes.
func (s *SyncHTTPServer) readBody(r *http.Request) ([]byte, error) {
	if r.Body == nil {
		return nil, nil
	}
	limit := s.maxBody
	enc := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding")))
	switch enc {
	case "", "identity":
		data, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
		if err != nil {
			return nil, syncErr(edge.ErrBadRequest, "read request body: %v", err)
		}
		if int64(len(data)) > limit {
			return nil, syncErr(edge.ErrPayloadTooLarge, "request body exceeds max %d bytes", limit)
		}
		return data, nil
	case "zstd":
		if s.cfg.DisableZstd {
			return nil, syncErr(edge.ErrBadRequest, "zstd request encoding is disabled")
		}
		dec, err := zstd.NewReader(r.Body)
		if err != nil {
			return nil, syncErr(edge.ErrBadRequest, "invalid zstd request body: %v", err)
		}
		defer dec.Close()
		data, err := io.ReadAll(io.LimitReader(dec, limit+1))
		if err != nil {
			return nil, syncErr(edge.ErrPayloadTooLarge, "decode zstd request body: %v", err)
		}
		if int64(len(data)) > limit {
			return nil, syncErr(edge.ErrPayloadTooLarge, "decoded request body exceeds max %d bytes", limit)
		}
		return data, nil
	default:
		return nil, syncErr(edge.ErrBadRequest, "unsupported Content-Encoding %q", enc)
	}
}

func (s *SyncHTTPServer) decodeBody(r *http.Request, dst any) ([]byte, error) {
	data, err := s.readBody(r)
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return data, nil
	}
	if err := json.Unmarshal(data, dst); err != nil {
		return nil, syncErr(edge.ErrBadRequest, "invalid JSON body: %v", err)
	}
	return data, nil
}

// --- metrics, audit, request wrapper ---

func (s *SyncHTTPServer) metricCounter(name string, value uint64, kv ...string) {
	if s.metrics == nil {
		return
	}
	labels := make([]core.Label, 0, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		labels = append(labels, core.Label{Key: kv[i], Value: kv[i+1]})
	}
	s.metrics.CounterAdd(name, labels, value)
}

func (s *SyncHTTPServer) metricHistogram(name string, value float64, kv ...string) {
	if s.metrics == nil {
		return
	}
	labels := make([]core.Label, 0, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		labels = append(labels, core.Label{Key: kv[i], Value: kv[i+1]})
	}
	s.metrics.HistogramRecord(name, labels, value)
}

func (s *SyncHTTPServer) metricGauge(name string, value int64, kv ...string) {
	if s.metrics == nil {
		return
	}
	labels := make([]core.Label, 0, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		labels = append(labels, core.Label{Key: kv[i], Value: kv[i+1]})
	}
	s.metrics.GaugeSet(name, labels, value)
}

func (s *SyncHTTPServer) auditEvent(device SyncDevice, r *http.Request, action, resource, outcome string, details map[string]any) {
	if s.audit == nil {
		return
	}
	principal := device.Principal.Name
	if principal == "" {
		principal = device.ClientID
	}
	if principal == "" {
		principal = device.DeviceID
	}
	sourceIP := ""
	if r != nil {
		sourceIP = r.RemoteAddr
		if h, _, err := net.SplitHostPort(sourceIP); err == nil {
			sourceIP = h
		}
	}
	_ = s.audit.Append(&security.AuditEntry{
		Principal: principal,
		SourceIP:  sourceIP,
		Action:    action,
		Resource:  resource,
		Outcome:   outcome,
		Details:   details,
	})
}

func (s *SyncHTTPServer) serveEndpoint(w http.ResponseWriter, r *http.Request, endpoint string, fn func(ctx context.Context, device SyncDevice) error) {
	start := s.now()
	outcome := "ok"
	defer func() {
		s.metricCounter("mkdocument_sync_requests_total", 1, "endpoint", endpoint, "outcome", outcome)
		s.metricHistogram("mkdocument_sync_request_duration_seconds", s.now().Sub(start).Seconds(), "endpoint", endpoint)
	}()
	if r.TLS == nil && !s.cfg.AllowInsecureNonLoopback && !isLoopbackRemote(r.RemoteAddr) {
		outcome = "rejected_tls"
		s.auditEvent(SyncDevice{}, r, "sync."+endpoint, r.URL.Path, "rejected", map[string]any{"reason": "tls_required"})
		s.writeSyncError(w, r, syncErr(edge.ErrForbidden, "TLS is required for non-loopback sync connections"))
		return
	}
	if s.auth == nil {
		outcome = "unauthorized"
		s.writeSyncError(w, r, syncErr(edge.ErrUnauthorized, "sync authentication is not configured"))
		return
	}
	device, err := s.auth.AuthenticateSync(r.Context(), r)
	if err != nil {
		outcome = "unauthorized"
		if syncErrIs(err, edge.ErrDeviceRevoked) {
			outcome = "device_revoked"
		}
		s.auditEvent(device, r, "sync."+endpoint, r.URL.Path, "denied", map[string]any{"error": err.Error()})
		s.writeSyncError(w, r, authErrorToSync(err))
		return
	}
	if device.Revoked {
		outcome = "device_revoked"
		s.auditEvent(device, r, "sync."+endpoint, r.URL.Path, "denied", map[string]any{"reason": "device_revoked"})
		s.writeSyncError(w, r, syncErr(edge.ErrDeviceRevoked, "device credential has been revoked"))
		return
	}
	if s.limiter != nil {
		key := device.ClientID
		if key == "" {
			key = device.DeviceID
		}
		if key == "" {
			key = device.Principal.Name
		}
		if key == "" {
			key = r.RemoteAddr
		}
		bytes := r.ContentLength
		if bytes < 0 {
			bytes = 0
		}
		ok, retryAfter := s.limiter.Allow("sync", key, 1, uint64(bytes), s.now().UnixMilli())
		if !ok {
			outcome = "rate_limited"
			if retryAfter <= 0 {
				retryAfter = 1
			}
			s.auditEvent(device, r, "sync."+endpoint, r.URL.Path, "denied", map[string]any{"reason": "rate_limited"})
			s.writeSyncError(w, r, syncErrWithRetry(edge.ErrRateLimited, int(retryAfter), "sync rate limit exceeded"))
			return
		}
	}
	if err := fn(r.Context(), device); err != nil {
		outcome = "error"
		_, code, _, _, _ := syncErrorStatus(err)
		if code == "" {
			code = "internal"
		}
		s.metricCounter("mkdocument_sync_errors_total", 1, "endpoint", endpoint, "code", code)
		s.auditEvent(device, r, "sync."+endpoint, r.URL.Path, "error", map[string]any{"code": code, "error": err.Error()})
		s.writeSyncError(w, r, err)
		return
	}
	s.auditEvent(device, r, "sync."+endpoint, r.URL.Path, "success", map[string]any{"clientId": device.ClientID})
}

func syncErrIs(err error, code edge.ErrorCode) bool {
	var se *edge.SyncError
	return edge.AsSyncError(err, &se) && se.Code == code
}

func authErrorToSync(err error) error {
	if err == nil {
		return nil
	}
	var se *edge.SyncError
	if edge.AsSyncError(err, &se) {
		return se
	}
	return syncErr(edge.ErrUnauthorized, "%s", err.Error())
}

func (s *SyncHTTPServer) deviceClientID(device SyncDevice, requested string) (string, error) {
	clientID := strings.TrimSpace(device.ClientID)
	if clientID == "" {
		clientID = strings.TrimSpace(device.DeviceID)
	}
	requested = strings.TrimSpace(requested)
	if requested == "" {
		if clientID == "" {
			return "", syncErr(edge.ErrBadRequest, "clientId is required")
		}
		return clientID, nil
	}
	if clientID != "" && requested != clientID {
		return "", syncErr(edge.ErrForbidden, "clientId does not match authenticated device")
	}
	if clientID == "" {
		return requested, nil
	}
	return clientID, nil
}

// --- scope resolution & CRUD ---

func syncScopeHash(def edge.Scope) string {
	names := make([]string, 0, len(def.Collections))
	for n := range def.Collections {
		names = append(names, n)
	}
	sort.Strings(names)
	var b strings.Builder
	b.WriteString(def.ID)
	b.WriteString("|")
	for _, n := range names {
		c := def.Collections[n]
		b.WriteString(n)
		b.WriteString(":")
		b.WriteString(c.Filter)
		b.WriteString(":")
		b.WriteString(strings.Join(c.Fields, ","))
		b.WriteString(";")
	}
	sum := sha256.Sum256([]byte(b.String()))
	return "sh_" + hex.EncodeToString(sum[:])[:16]
}

func cloneSyncScope(def edge.Scope) edge.Scope {
	out := edge.Scope{ID: def.ID, Hash: def.Hash, Collections: make(map[string]edge.ScopeCollection, len(def.Collections))}
	for name, c := range def.Collections {
		c.Fields = append([]string(nil), c.Fields...)
		out.Collections[name] = c
	}
	return out
}

func validateScopeDefinition(def edge.Scope) error {
	if strings.TrimSpace(def.ID) == "" {
		return syncErr(edge.ErrBadRequest, "scopeId is required")
	}
	if len(def.ID) > 255 || strings.ContainsAny(def.ID, "/\\\x00") {
		return syncErr(edge.ErrBadRequest, "invalid scopeId %q", def.ID)
	}
	if len(def.Collections) == 0 {
		return syncErr(edge.ErrBadRequest, "scope requires at least one collection")
	}
	if len(def.Collections) > core.DefaultSyncConfig().MaxCollectionsPerScope {
		return syncErr(edge.ErrPayloadTooLarge, "scope collection count %d exceeds limit %d", len(def.Collections), core.DefaultSyncConfig().MaxCollectionsPerScope)
	}
	for name := range def.Collections {
		db, coll, ok := strings.Cut(name, ".")
		if !ok {
			return syncErr(edge.ErrBadRequest, "scope collection %q must be qualified as db.collection", name)
		}
		if err := core.ValidateNamespace(db, coll); err != nil {
			return syncErr(edge.ErrBadRequest, "%v", err)
		}
	}
	return nil
}

// lookupScopeDefinition looks up a stored definition for (device, scopeID).
func (s *SyncHTTPServer) lookupScopeDefinition(device SyncDevice, clientID, scopeID string) (edge.Scope, bool) {
	if s.scopes != nil {
		if def, ok := s.scopes.Get(clientID, scopeID); ok {
			return cloneSyncScope(def), true
		}
		return edge.Scope{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	def, ok := s.scopeDefs[syncScopeKey{client: clientID, scope: scopeID}]
	if !ok {
		return edge.Scope{}, false
	}
	return cloneSyncScope(def), true
}

// resolveScope resolves the scope for pull/push/stream. With a ScopeEngine,
// unknown scopes are rejected; in direct mode, unknown scopes fall back to
// scope-all-namespaces for compatibility with scope-less clients.
func (s *SyncHTTPServer) resolveScope(device SyncDevice, scopeID string) (edge.Scope, string, error) {
	scopeID = strings.TrimSpace(scopeID)
	if scopeID == "" {
		return edge.Scope{}, "", syncErr(edge.ErrBadRequest, "scopeId is required")
	}
	clientID, err := s.deviceClientID(device, "")
	if err != nil {
		return edge.Scope{}, "", err
	}
	if s.scopes != nil {
		def, ok := s.scopes.Get(clientID, scopeID)
		if !ok {
			return edge.Scope{}, "", syncErr(edge.ErrForbidden, "scope %q is not authorized for client", scopeID)
		}
		hash := def.Hash
		if hash == "" {
			hash = syncScopeHash(def)
		}
		def = cloneSyncScope(def)
		def.Hash = hash
		return def, clientID, nil
	}
	if def, ok := s.scopeDefs[syncScopeKey{client: clientID, scope: scopeID}]; ok {
		def = cloneSyncScope(def)
		if def.Hash == "" {
			def.Hash = syncScopeHash(def)
		}
		return def, clientID, nil
	}
	return edge.Scope{ID: scopeID}, clientID, nil
}

func (s *SyncHTTPServer) storeScopeDefinition(ctx context.Context, device SyncDevice, clientID string, def edge.Scope) (edge.Scope, error) {
	if err := validateScopeDefinition(def); err != nil {
		return edge.Scope{}, err
	}
	owner := device.Principal
	if owner.Name == "" {
		owner.Name = clientID
	}
	if s.scopes != nil {
		stored, err := s.scopes.Put(ctx, clientID, owner, def)
		if err != nil {
			return edge.Scope{}, err
		}
		if stored.Hash == "" {
			stored.Hash = syncScopeHash(stored)
		}
		s.mu.Lock()
		s.scopeDefs[syncScopeKey{client: clientID, scope: def.ID}] = cloneSyncScope(stored)
		s.mu.Unlock()
		return cloneSyncScope(stored), nil
	}
	def = cloneSyncScope(def)
	def.Hash = syncScopeHash(def)
	s.mu.Lock()
	s.scopeDefs[syncScopeKey{client: clientID, scope: def.ID}] = cloneSyncScope(def)
	s.mu.Unlock()
	return cloneSyncScope(def), nil
}

func (s *SyncHTTPServer) updateScopeEvalGauge() {
	if s.scopes != nil {
		s.metricGauge("mkdocument_sync_scope_eval_total", int64(s.scopes.Evaluated()))
	}
}

// --- JSON wire DTOs ---

type syncHandshakeRequest struct {
	ProtocolVersion int      `json:"protocolVersion"`
	ClientID        string   `json:"clientId"`
	AppVersion      string   `json:"appVersion"`
	Capabilities    []string `json:"capabilities"`
}

type syncHandshakeResponse struct {
	ProtocolVersion              int    `json:"protocolVersion"`
	MinSupportedClientProtocol   int    `json:"minSupportedClientProtocol"`
	ServerTime                   int64  `json:"serverTime"`
	ClusterID                    string `json:"clusterId"`
	Incarnation                  uint64 `json:"incarnation"`
	AuthzEpoch                   uint64 `json:"authzEpoch"`
	MaxPushOps                   int    `json:"maxPushOps"`
	MaxPushBytes                 int    `json:"maxPushBytes"`
	MaxPullChanges               int    `json:"maxPullChanges"`
	MaxPullBytes                 int    `json:"maxPullBytes"`
	MaxScopesPerClient           int    `json:"maxScopesPerClient"`
	MaxTxnGroupOps               int    `json:"maxTxnGroupOps"`
	TombstoneRetentionSecs       int    `json:"tombstoneRetentionSecs"`
	OplogRetentionSecs           int    `json:"oplogRetentionSecs"`
	IdempotencyRetentionSecs     int    `json:"idempotencyRetentionSecs"`
	ConflictSiblingRetentionSecs int    `json:"conflictSiblingRetentionSecs"`
}

type syncScopeCollectionJSON struct {
	Filter string   `json:"filter,omitempty"`
	Fields []string `json:"fields,omitempty"`
}

type syncScopeBody struct {
	ScopeID     string          `json:"scopeId,omitempty"`
	ID          string          `json:"id,omitempty"`
	Collections json.RawMessage `json:"collections"`
	ClientID    string          `json:"clientId,omitempty"`
	Filter      string          `json:"filter,omitempty"`
	Fields      []string        `json:"fields,omitempty"`
}

type syncScopeResponse struct {
	ScopeID     string                             `json:"scopeId"`
	ScopeHash   string                             `json:"scopeHash,omitempty"`
	Collections map[string]syncScopeCollectionJSON `json:"collections"`
}

type syncScopeListResponse struct {
	Scopes []syncScopeResponse `json:"scopes"`
}

func parseScopeCollections(raw json.RawMessage) (map[string]edge.ScopeCollection, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	switch trimmed[0] {
	case '[':
		var names []string
		if err := json.Unmarshal(trimmed, &names); err != nil {
			return nil, syncErr(edge.ErrBadRequest, "invalid collections array: %v", err)
		}
		out := make(map[string]edge.ScopeCollection, len(names))
		for _, name := range names {
			if strings.TrimSpace(name) == "" {
				return nil, syncErr(edge.ErrBadRequest, "collection name must not be empty")
			}
			out[name] = edge.ScopeCollection{}
		}
		return out, nil
	case '{':
		var m map[string]syncScopeCollectionJSON
		if err := json.Unmarshal(trimmed, &m); err != nil {
			return nil, syncErr(edge.ErrBadRequest, "invalid collections object: %v", err)
		}
		out := make(map[string]edge.ScopeCollection, len(m))
		for name, c := range m {
			out[name] = edge.ScopeCollection{Filter: c.Filter, Fields: append([]string(nil), c.Fields...)}
		}
		return out, nil
	default:
		return nil, syncErr(edge.ErrBadRequest, "collections must be an object or array of names")
	}
}

func scopeToResponse(def edge.Scope) syncScopeResponse {
	resp := syncScopeResponse{ScopeID: def.ID, ScopeHash: def.Hash, Collections: make(map[string]syncScopeCollectionJSON, len(def.Collections))}
	for name, c := range def.Collections {
		resp.Collections[name] = syncScopeCollectionJSON{Filter: c.Filter, Fields: append([]string(nil), c.Fields...)}
	}
	return resp
}

type syncBootstrapRequest struct {
	Collections []string `json:"collections"`
	PageSize    int      `json:"pageSize"`
	PageToken   string   `json:"pageToken"`
}

type syncBootstrapResponse struct {
	Docs       []json.RawMessage `json:"docs"`
	PageToken  string            `json:"pageToken,omitempty"`
	Checkpoint string            `json:"checkpoint,omitempty"`
	HasMore    bool              `json:"hasMore"`
	DocsDone   uint64            `json:"docsDone"`
	DocsTotal  uint64            `json:"docsTotal"`
}

type syncPullRequest struct {
	Since    string `json:"since"`
	Limit    int    `json:"limit"`
	MaxBytes int    `json:"maxBytes"`
	Sharded  bool   `json:"sharded,omitempty"`
}

type syncChangeJSON struct {
	Seq           string          `json:"seq"`
	Op            edge.ChangeOp   `json:"op"`
	NS            string          `json:"ns"`
	ID            string          `json:"id"`
	Version       string          `json:"version,omitempty"`
	BaseVersion   string          `json:"baseVersion,omitempty"`
	Doc           json.RawMessage `json:"doc,omitempty"`
	UpdatedFields json.RawMessage `json:"updatedFields,omitempty"`
	RemovedFields []string        `json:"removedFields,omitempty"`
	Tombstone     bool            `json:"tombstone,omitempty"`
	TxnID         string          `json:"txnId,omitempty"`
	SchemaVersion uint32          `json:"schemaVersion"`
}

type syncChangeBatchJSON struct {
	Changes        []syncChangeJSON `json:"changes"`
	Checkpoint     string           `json:"checkpoint,omitempty"`
	HasMore        bool             `json:"hasMore"`
	ResyncRequired bool             `json:"resyncRequired"`
	ResyncReason   string           `json:"resyncReason,omitempty"`
}

func changeToJSON(c edge.Change) syncChangeJSON {
	out := syncChangeJSON{
		Seq:           c.Seq,
		Op:            c.Op,
		NS:            c.Namespace,
		ID:            c.ID,
		Version:       c.Version,
		BaseVersion:   c.BaseVersion,
		Tombstone:     c.Tombstone,
		TxnID:         c.TxnID,
		SchemaVersion: c.SchemaVersion,
	}
	if len(c.Doc) > 0 {
		out.Doc = rawJSONBytes(c.Doc)
	}
	if len(c.UpdatedFields) > 0 {
		out.UpdatedFields = rawJSONBytes(c.UpdatedFields)
	}
	if len(c.RemovedFields) > 0 {
		out.RemovedFields = append([]string(nil), c.RemovedFields...)
	}
	return out
}

func batchToJSON(b edge.ChangeBatch) syncChangeBatchJSON {
	out := syncChangeBatchJSON{
		Changes:        make([]syncChangeJSON, 0, len(b.Changes)),
		Checkpoint:     b.Checkpoint,
		HasMore:        b.HasMore,
		ResyncRequired: b.ResyncRequired,
		ResyncReason:   b.ResyncReason,
	}
	for _, c := range b.Changes {
		out.Changes = append(out.Changes, changeToJSON(c))
	}
	return out
}

type syncPushOpJSON struct {
	OpID          string          `json:"opId"`
	Op            string          `json:"op"`
	NS            string          `json:"ns"`
	Namespace     string          `json:"namespace"`
	ID            string          `json:"id"`
	BaseVersion   string          `json:"baseVersion"`
	PrevOpID      string          `json:"prevOpId"`
	HLC           uint64          `json:"hlc"`
	Doc           json.RawMessage `json:"doc"`
	UpdatedFields json.RawMessage `json:"updatedFields"`
	RemovedFields []string        `json:"removedFields"`
}

type syncPushRequest struct {
	TxnGroupID string           `json:"txnGroupID"`
	Atomic     bool             `json:"atomic"`
	Ops        []syncPushOpJSON `json:"ops"`
}

type syncConflictJSON struct {
	Type          string          `json:"type"`
	ServerVersion string          `json:"serverVersion,omitempty"`
	ServerDoc     json.RawMessage `json:"serverDoc,omitempty"`
	Reason        string          `json:"reason,omitempty"`
}

type syncOpResultJSON struct {
	OpID     string            `json:"opId"`
	Status   edge.OpStatus     `json:"status"`
	Version  string            `json:"version,omitempty"`
	Reason   string            `json:"reason,omitempty"`
	Conflict *syncConflictJSON `json:"conflict,omitempty"`
}

type syncPushResponse struct {
	Results     []syncOpResultJSON `json:"results"`
	GroupStatus edge.GroupStatus   `json:"groupStatus,omitempty"`
	Checkpoint  string             `json:"checkpoint,omitempty"`
}

func pushResultToJSON(res edge.PushResult) syncPushResponse {
	out := syncPushResponse{
		Results:     make([]syncOpResultJSON, 0, len(res.Results)),
		GroupStatus: res.GroupStatus,
		Checkpoint:  res.Checkpoint,
	}
	for _, r := range res.Results {
		or := syncOpResultJSON{OpID: r.OpID, Status: r.Status, Version: r.Version, Reason: r.Reason}
		if r.Conflict != nil {
			c := &syncConflictJSON{Type: r.Conflict.Type, ServerVersion: r.Conflict.ServerVersion, Reason: r.Conflict.Reason}
			if len(r.Conflict.ServerDoc) > 0 {
				c.ServerDoc = rawJSONBytes(r.Conflict.ServerDoc)
			}
			or.Conflict = c
		}
		out.Results = append(out.Results, or)
	}
	return out
}

// --- handlers ---

func (s *SyncHTTPServer) handleHandshake(w http.ResponseWriter, r *http.Request) {
	s.serveEndpoint(w, r, "handshake", func(ctx context.Context, device SyncDevice) error {
		var req syncHandshakeRequest
		if _, err := s.decodeBody(r, &req); err != nil {
			return err
		}
		clientID, err := s.deviceClientID(device, req.ClientID)
		if err != nil {
			return err
		}
		if req.ProtocolVersion == 0 {
			req.ProtocolVersion = 1
		}
		resp, err := s.server.Handshake(ctx, clientID, edge.HandshakeRequest{
			ProtocolVersion: req.ProtocolVersion,
			ClientID:        clientID,
			AppVersion:      req.AppVersion,
			Capabilities:    req.Capabilities,
		})
		if err != nil {
			return err
		}
		if resp.MinSupportedClientProtocol > req.ProtocolVersion {
			return syncErr(edge.ErrSchemaOutdated, "unsupported sync protocol version %d (server requires >= %d)", req.ProtocolVersion, resp.MinSupportedClientProtocol)
		}
		out := syncHandshakeResponse{
			ProtocolVersion:              resp.ProtocolVersion,
			MinSupportedClientProtocol:   resp.MinSupportedClientProtocol,
			ServerTime:                   resp.ServerTimeMs,
			ClusterID:                    resp.ClusterID,
			Incarnation:                  resp.Incarnation,
			AuthzEpoch:                   resp.AuthzEpoch,
			MaxPushOps:                   resp.MaxPushOps,
			MaxPushBytes:                 resp.MaxPushBytes,
			MaxPullChanges:               resp.MaxPullChanges,
			MaxPullBytes:                 resp.MaxPullBytes,
			MaxScopesPerClient:           resp.MaxScopesPerClient,
			MaxTxnGroupOps:               resp.MaxTxnGroupOps,
			TombstoneRetentionSecs:       resp.TombstoneRetentionSecs,
			OplogRetentionSecs:           resp.OplogRetentionSecs,
			IdempotencyRetentionSecs:     resp.IdempotencyRetentionSecs,
			ConflictSiblingRetentionSecs: s.cfg.ConflictSiblingRetentionSecs,
		}
		s.auditEvent(device, r, "sync.session", clientID, "success", map[string]any{
			"protocolVersion": out.ProtocolVersion, "appVersion": req.AppVersion,
		})
		return s.writeJSON(w, r, http.StatusOK, out)
	})
}

func (s *SyncHTTPServer) handleListScopes(w http.ResponseWriter, r *http.Request) {
	s.serveEndpoint(w, r, "scopes", func(ctx context.Context, device SyncDevice) error {
		clientID, err := s.deviceClientID(device, "")
		if err != nil {
			return err
		}
		var defs []edge.Scope
		if s.scopes != nil {
			defs = s.scopes.List(clientID)
		} else {
			s.mu.Lock()
			for k, def := range s.scopeDefs {
				if k.client == clientID {
					defs = append(defs, cloneSyncScope(def))
				}
			}
			s.mu.Unlock()
			sort.Slice(defs, func(i, j int) bool { return defs[i].ID < defs[j].ID })
		}
		out := syncScopeListResponse{Scopes: make([]syncScopeResponse, 0, len(defs))}
		for _, def := range defs {
			if def.Hash == "" {
				def.Hash = syncScopeHash(def)
			}
			out.Scopes = append(out.Scopes, scopeToResponse(def))
		}
		return s.writeJSON(w, r, http.StatusOK, out)
	})
}

func (s *SyncHTTPServer) handleGetScope(w http.ResponseWriter, r *http.Request) {
	s.serveEndpoint(w, r, "scope.get", func(ctx context.Context, device SyncDevice) error {
		clientID, err := s.deviceClientID(device, "")
		if err != nil {
			return err
		}
		scopeID := r.PathValue("scopeId")
		def, ok := s.lookupScopeDefinition(device, clientID, scopeID)
		if !ok {
			return syncErr(edge.ErrForbidden, "scope %q is not authorized for client", scopeID)
		}
		if def.Hash == "" {
			def.Hash = syncScopeHash(def)
		}
		return s.writeJSON(w, r, http.StatusOK, scopeToResponse(def))
	})
}

func (s *SyncHTTPServer) handlePutScope(w http.ResponseWriter, r *http.Request) {
	s.serveEndpoint(w, r, "scope.put", func(ctx context.Context, device SyncDevice) error {
		var body syncScopeBody
		if _, err := s.decodeBody(r, &body); err != nil {
			return err
		}
		clientID, err := s.deviceClientID(device, body.ClientID)
		if err != nil {
			return err
		}
		scopeID := r.PathValue("scopeId")
		if scopeID == "" {
			scopeID = body.ScopeID
		}
		if scopeID == "" {
			scopeID = body.ID
		}
		collections, err := parseScopeCollections(body.Collections)
		if err != nil {
			return err
		}
		def := edge.Scope{ID: scopeID, Collections: collections}
		stored, err := s.storeScopeDefinition(ctx, device, clientID, def)
		if err != nil {
			return err
		}
		status := http.StatusOK
		if r.Method == http.MethodPost {
			status = http.StatusCreated
		}
		return s.writeJSON(w, r, status, scopeToResponse(stored))
	})
}

func (s *SyncHTTPServer) handleDeleteScope(w http.ResponseWriter, r *http.Request) {
	s.serveEndpoint(w, r, "scope.delete", func(ctx context.Context, device SyncDevice) error {
		clientID, err := s.deviceClientID(device, "")
		if err != nil {
			return err
		}
		scopeID := r.PathValue("scopeId")
		if s.scopes != nil {
			if err := s.scopes.Delete(ctx, clientID, scopeID); err != nil {
				if core.IsKind(err, core.KindNotFound) {
					return syncErr(edge.ErrForbidden, "scope %q is not authorized for client", scopeID)
				}
				return err
			}
		} else {
			s.mu.Lock()
			key := syncScopeKey{client: clientID, scope: scopeID}
			_, ok := s.scopeDefs[key]
			if ok {
				delete(s.scopeDefs, key)
			}
			s.mu.Unlock()
			if !ok {
				return syncErr(edge.ErrForbidden, "scope %q is not authorized for client", scopeID)
			}
		}
		s.mu.Lock()
		delete(s.scopeDefs, syncScopeKey{client: clientID, scope: scopeID})
		s.mu.Unlock()
		return s.writeJSON(w, r, http.StatusOK, map[string]any{"scopeId": scopeID, "deleted": true})
	})
}

func (s *SyncHTTPServer) handleBootstrap(w http.ResponseWriter, r *http.Request) {
	s.serveEndpoint(w, r, "bootstrap", func(ctx context.Context, device SyncDevice) error {
		start := s.now()
		var req syncBootstrapRequest
		if _, err := s.decodeBody(r, &req); err != nil {
			return err
		}
		scope, clientID, err := s.resolveScope(device, r.PathValue("scopeId"))
		if err != nil {
			return err
		}
		if len(req.Collections) > 0 {
			if len(scope.Collections) == 0 {
				scope.Collections = make(map[string]edge.ScopeCollection, len(req.Collections))
				for _, name := range req.Collections {
					scope.Collections[name] = edge.ScopeCollection{}
				}
				if scope.Hash == "" {
					scope.Hash = syncScopeHash(scope)
				}
			} else {
				for _, name := range req.Collections {
					if _, ok := scope.Collections[name]; !ok {
						return syncErr(edge.ErrForbidden, "collection %s is outside scope %s", name, scope.ID)
					}
				}
			}
		}
		page, err := s.server.Bootstrap(ctx, clientID, scope, req.PageToken, req.PageSize)
		if err != nil {
			return err
		}
		resp := syncBootstrapResponse{
			Docs:       make([]json.RawMessage, 0, len(page.Docs)),
			PageToken:  page.PageToken,
			Checkpoint: page.Checkpoint,
			HasMore:    page.HasMore,
			DocsDone:   page.DocsDone,
			DocsTotal:  page.DocsTotal,
		}
		var bytesOut int64
		for _, raw := range page.Docs {
			bytesOut += int64(len(raw))
			resp.Docs = append(resp.Docs, rawJSONBytes(raw))
		}
		s.metricHistogram("mkdocument_sync_bootstrap_duration_seconds", s.now().Sub(start).Seconds(), "scope", scope.ID)
		s.metricCounter("mkdocument_sync_batch_bytes_total", uint64(bytesOut), "endpoint", "bootstrap", "direction", "out")
		s.metricCounter("mkdocument_sync_bootstrap_docs_total", uint64(len(page.Docs)), "scope", scope.ID)
		return s.writeJSON(w, r, http.StatusOK, resp)
	})
}

func checkpointTimestampMS(token string) (int64, bool) {
	if token == "" {
		return 0, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return 0, false
	}
	var cp struct {
		TimeMS int64 `json:"t"`
	}
	if err := json.Unmarshal(raw, &cp); err != nil || cp.TimeMS <= 0 {
		return 0, false
	}
	return cp.TimeMS, true
}

func (s *SyncHTTPServer) recordPullMetrics(scope edge.Scope, batch edge.ChangeBatch, since string, start time.Time, bytesOut int64) {
	s.updateScopeEvalGauge()
	s.metricHistogram("mkdocument_sync_batch_latency_seconds", s.now().Sub(start).Seconds(), "endpoint", "pull", "scope", scope.ID)
	s.metricCounter("mkdocument_sync_batch_bytes_total", uint64(bytesOut), "endpoint", "pull", "direction", "out")
	s.metricCounter("mkdocument_sync_changes_total", uint64(len(batch.Changes)), "scope", scope.ID)
	if batch.ResyncRequired {
		reason := batch.ResyncReason
		if reason == "" {
			reason = "unknown"
		}
		s.metricCounter("mkdocument_sync_resync_total", 1, "reason", reason)
		return
	}
	if tms, ok := checkpointTimestampMS(since); ok {
		lag := float64(s.now().UnixMilli()-tms) / 1000.0
		if lag < 0 {
			lag = 0
		}
		s.metricGauge("mkdocument_sync_lag_seconds", int64(lag), "scope", scope.ID)
	}
}

// normalizeSinceToken accepts either an opaque checkpoint token or a bare
// numeric sequence (SSE Last-Event-ID reconnect) and returns the opaque token
// form understood by the sync service.
func (s *SyncHTTPServer) normalizeSinceToken(ctx context.Context, clientID string, scope edge.Scope, raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	seq, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return raw
	}
	resp, herr := s.server.Handshake(ctx, clientID, edge.HandshakeRequest{ProtocolVersion: SyncProtocolVersion, ClientID: clientID})
	if herr != nil {
		return raw
	}
	hash := scope.Hash
	if hash == "" {
		hash = syncScopeHash(scope)
	}
	tok := struct {
		V           int    `json:"v"`
		Seq         uint64 `json:"seq"`
		ClusterID   string `json:"cid,omitempty"`
		Incarnation uint64 `json:"inc,omitempty"`
		AuthzEpoch  uint64 `json:"authz,omitempty"`
		ScopeHash   string `json:"hash,omitempty"`
		TimeMS      int64  `json:"t,omitempty"`
	}{
		V: 1, Seq: seq, ClusterID: resp.ClusterID, Incarnation: resp.Incarnation,
		AuthzEpoch: resp.AuthzEpoch, ScopeHash: hash, TimeMS: s.now().UnixMilli(),
	}
	data, merr := json.Marshal(tok)
	if merr != nil {
		return raw
	}
	return base64.RawURLEncoding.EncodeToString(data)
}

func (s *SyncHTTPServer) handlePull(w http.ResponseWriter, r *http.Request) {
	s.serveEndpoint(w, r, "pull", func(ctx context.Context, device SyncDevice) error {
		start := s.now()
		var req syncPullRequest
		body, err := s.decodeBody(r, &req)
		if err != nil {
			return err
		}
		s.metricCounter("mkdocument_sync_batch_bytes_total", uint64(len(body)), "endpoint", "pull", "direction", "in")
		scope, clientID, err := s.resolveScope(device, r.PathValue("scopeId"))
		if err != nil {
			return err
		}
		req.Since = s.normalizeSinceToken(ctx, clientID, scope, req.Since)
		sharded := req.Sharded || r.URL.Query().Get("sharded") == "1" || r.URL.Query().Get("sharded") == "true"
		var batch edge.ChangeBatch
		if sharded {
			token := req.Since
			if token == "" {
				token = r.URL.Query().Get("since")
			}
			batch, err = s.PullSharded(ctx, clientID, scope, token, req.Limit, req.MaxBytes)
		} else {
			batch, err = s.server.Pull(ctx, clientID, scope, req.Since, req.Limit, req.MaxBytes)
		}
		if err != nil {
			return err
		}
		out := batchToJSON(batch)
		bodyOut, _ := json.Marshal(out)
		s.recordPullMetrics(scope, batch, req.Since, start, int64(len(bodyOut)))
		return s.writeJSON(w, r, http.StatusOK, out)
	})
}

func (s *SyncHTTPServer) handlePush(w http.ResponseWriter, r *http.Request) {
	s.serveEndpoint(w, r, "push", func(ctx context.Context, device SyncDevice) error {
		start := s.now()
		var req syncPushRequest
		body, err := s.decodeBody(r, &req)
		if err != nil {
			return err
		}
		s.metricCounter("mkdocument_sync_batch_bytes_total", uint64(len(body)), "endpoint", "push", "direction", "in")
		scope, clientID, err := s.resolveScope(device, r.PathValue("scopeId"))
		if err != nil {
			return err
		}
		edgeReq := edge.PushRequest{TxnGroupID: req.TxnGroupID, Atomic: req.Atomic, Ops: make([]edge.PushOp, 0, len(req.Ops))}
		for _, op := range req.Ops {
			ns := op.NS
			if ns == "" {
				ns = op.Namespace
			}
			er := edge.PushOp{
				OpID:        op.OpID,
				Op:          edge.ChangeOp(op.Op),
				Namespace:   ns,
				ID:          op.ID,
				BaseVersion: op.BaseVersion,
				PrevOpID:    op.PrevOpID,
				HLC:         op.HLC,
			}
			if len(op.Doc) > 0 {
				er.Doc = append([]byte(nil), op.Doc...)
			}
			if len(op.UpdatedFields) > 0 {
				er.UpdatedFields = append([]byte(nil), op.UpdatedFields...)
			}
			er.RemovedFields = append([]string(nil), op.RemovedFields...)
			edgeReq.Ops = append(edgeReq.Ops, er)
		}
		res, err := s.server.Push(ctx, clientID, scope, edgeReq)
		if err != nil {
			return err
		}
		out := pushResultToJSON(res)
		conflicts := 0
		rejected := 0
		for _, r := range res.Results {
			switch r.Status {
			case edge.StatusConflict:
				conflicts++
				typ := "conflict"
				if r.Conflict != nil && r.Conflict.Type != "" {
					typ = r.Conflict.Type
				}
				s.metricCounter("mkdocument_sync_conflicts_total", 1, "type", typ, "scope", scope.ID)
			case edge.StatusRejected:
				rejected++
			}
		}
		if conflicts > 0 || rejected > 0 {
			s.metricCounter("mkdocument_sync_rejections_total", uint64(rejected), "scope", scope.ID)
		}
		s.metricHistogram("mkdocument_sync_batch_latency_seconds", s.now().Sub(start).Seconds(), "endpoint", "push", "scope", scope.ID)
		outBytes, _ := json.Marshal(out)
		s.metricCounter("mkdocument_sync_batch_bytes_total", uint64(len(outBytes)), "endpoint", "push", "direction", "out")
		s.auditEvent(device, r, "sync.push", scope.ID, "success", map[string]any{
			"ops": len(req.Ops), "conflicts": conflicts, "rejected": rejected, "groupStatus": string(res.GroupStatus),
		})
		return s.writeJSON(w, r, http.StatusOK, out)
	})
}

// acquireStream reserves a concurrent stream slot.
func (s *SyncHTTPServer) acquireStream(clientID, scopeID string) (func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cfg.MaxTotalStreams > 0 && s.totalOpen >= s.cfg.MaxTotalStreams {
		return nil, syncErrWithRetry(edge.ErrOverloaded, 1, "sync stream connection limit reached")
	}
	key := syncStreamKey{client: clientID, scope: scopeID}
	if s.streams[key] >= s.maxStreams {
		return nil, syncErrWithRetry(edge.ErrOverloaded, 1, "too many concurrent streams for scope %s", scopeID)
	}
	s.streams[key]++
	s.totalOpen++
	s.metricGauge("mkdocument_sync_streams_active", int64(s.totalOpen), "scope", scopeID)
	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			s.streams[key]--
			if s.streams[key] <= 0 {
				delete(s.streams, key)
			}
			if s.totalOpen > 0 {
				s.totalOpen--
			}
			total := s.totalOpen
			s.mu.Unlock()
			s.metricGauge("mkdocument_sync_streams_active", int64(total), "scope", scopeID)
		})
	}, nil
}

func (s *SyncHTTPServer) handleStream(w http.ResponseWriter, r *http.Request) {
	mode := strings.ToLower(r.URL.Query().Get("mode"))
	accept := strings.ToLower(r.Header.Get("Accept"))
	longPoll := mode == "longpoll" || r.URL.Query().Get("longpoll") == "1" ||
		(accept != "" && !strings.Contains(accept, "text/event-stream") && strings.Contains(accept, "application/json"))
	if longPoll {
		s.serveLongPoll(w, r, false)
		return
	}
	s.serveSSE(w, r)
}

func (s *SyncHTTPServer) handleLongPoll(w http.ResponseWriter, r *http.Request) {
	s.serveLongPoll(w, r, true)
}

func (s *SyncHTTPServer) serveSSE(w http.ResponseWriter, r *http.Request) {
	s.serveEndpoint(w, r, "stream", func(ctx context.Context, device SyncDevice) error {
		scope, clientID, err := s.resolveScope(device, r.PathValue("scopeId"))
		if err != nil {
			return err
		}
		sharded := r.URL.Query().Get("sharded") == "1" || r.URL.Query().Get("sharded") == "true"
		release, err := s.acquireStream(clientID, scope.ID)
		if err != nil {
			return err
		}
		defer release()
		since := r.URL.Query().Get("since")
		if since == "" {
			since = r.Header.Get("Last-Event-ID")
		}
		since = s.normalizeSinceToken(ctx, clientID, scope, since)
		flusher, _ := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, ": connected\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		rc := http.NewResponseController(w)
		writeEvent := func(event, id string, data []byte) error {
			_ = rc.SetWriteDeadline(s.now().Add(10 * time.Second))
			var buf bytes.Buffer
			if id != "" {
				buf.WriteString("id: ")
				buf.WriteString(id)
				buf.WriteByte('\n')
			}
			if event != "" {
				buf.WriteString("event: ")
				buf.WriteString(event)
				buf.WriteByte('\n')
			}
			buf.WriteString("data: ")
			buf.Write(data)
			buf.WriteString("\n\n")
			if _, err := w.Write(buf.Bytes()); err != nil {
				return err
			}
			if flusher != nil {
				flusher.Flush()
			}
			return nil
		}
		heartbeat := time.NewTicker(s.heartbeats)
		defer heartbeat.Stop()
		emitBatch := func(batch edge.ChangeBatch, lastSeq *uint64, hasLast *bool) (resync bool, err error) {
			if batch.ResyncRequired {
				payload, _ := json.Marshal(map[string]any{"resyncRequired": true, "resyncReason": batch.ResyncReason})
				if err := writeEvent("resync", "", payload); err != nil {
					return true, err
				}
				return true, nil
			}
			for _, ch := range batch.Changes {
				seqNum, parseErr := strconv.ParseUint(ch.Seq, 10, 64)
				if parseErr == nil {
					if *hasLast && seqNum <= *lastSeq {
						continue
					}
					*lastSeq = seqNum
					*hasLast = true
				}
				payload, err := json.Marshal(changeToJSON(ch))
				if err != nil {
					return false, err
				}
				if err := writeEvent("change", ch.Seq, payload); err != nil {
					return false, err
				}
			}
			return false, nil
		}

		if sharded {
			token := since
			var lastSeq uint64
			hasLast := false
			tick := time.NewTicker(s.pollEvery)
			defer tick.Stop()
			for {
				batch, err := s.PullSharded(ctx, clientID, scope, token, 0, 0)
				if err != nil {
					return err
				}
				if resync, err := emitBatch(batch, &lastSeq, &hasLast); resync || err != nil {
					return err
				}
				if batch.Checkpoint != "" {
					token = batch.Checkpoint
				}
				select {
				case <-ctx.Done():
					return nil
				case <-heartbeat.C:
					_ = rc.SetWriteDeadline(s.now().Add(10 * time.Second))
					if _, err := io.WriteString(w, ": heartbeat\n\n"); err != nil {
						return nil
					}
					if flusher != nil {
						flusher.Flush()
					}
				case <-tick.C:
				}
			}
		}
		streamCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		ch, err := s.server.Stream(streamCtx, clientID, scope, since)
		if err != nil {
			return err
		}
		var lastSeq uint64
		hasLast := false
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-heartbeat.C:
				_ = rc.SetWriteDeadline(s.now().Add(10 * time.Second))
				if _, err := io.WriteString(w, ": heartbeat\n\n"); err != nil {
					return nil
				}
				if flusher != nil {
					flusher.Flush()
				}
			case batch, ok := <-ch:
				if !ok {
					return nil
				}
				if resync, err := emitBatch(batch, &lastSeq, &hasLast); resync || err != nil {
					if err != nil {
						return nil
					}
					return nil
				}
			}
		}
	})
}

func parseWaitDuration(r *http.Request, def, max time.Duration) time.Duration {
	q := r.URL.Query()
	for _, key := range []string{"waitMs", "maxAwaitMs", "wait"} {
		if raw := q.Get(key); raw != "" {
			if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n >= 0 {
				d := time.Duration(n) * time.Millisecond
				if d > max {
					d = max
				}
				return d
			}
		}
	}
	if h := r.Header.Get("X-Mkdocument-LongPoll-MS"); h != "" {
		if n, err := strconv.ParseInt(h, 10, 64); err == nil && n >= 0 {
			d := time.Duration(n) * time.Millisecond
			if d > max {
				d = max
			}
			return d
		}
	}
	return def
}

func (s *SyncHTTPServer) serveLongPoll(w http.ResponseWriter, r *http.Request, force bool) {
	_ = force
	s.serveEndpoint(w, r, "longpoll", func(ctx context.Context, device SyncDevice) error {
		start := s.now()
		scope, clientID, err := s.resolveScope(device, r.PathValue("scopeId"))
		if err != nil {
			return err
		}
		since := r.URL.Query().Get("since")
		if since == "" {
			since = r.Header.Get("Last-Event-ID")
		}
		since = s.normalizeSinceToken(ctx, clientID, scope, since)
		wait := parseWaitDuration(r, s.longPoll, s.longPoll)
		if wait <= 0 {
			wait = s.pollEvery
		}
		sharded := r.URL.Query().Get("sharded") == "1" || r.URL.Query().Get("sharded") == "true"
		waitCtx, cancel := context.WithTimeout(ctx, wait)
		defer cancel()
		var batch edge.ChangeBatch
		if sharded {
			for {
				batch, err = s.PullSharded(waitCtx, clientID, scope, since, 0, 0)
				if err != nil {
					if errors.Is(err, context.DeadlineExceeded) || errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
						batch = edge.ChangeBatch{Checkpoint: since}
						break
					}
					return err
				}
				if batch.Checkpoint != "" {
					since = batch.Checkpoint
				}
				if len(batch.Changes) > 0 || batch.ResyncRequired {
					break
				}
				select {
				case <-waitCtx.Done():
					batch = edge.ChangeBatch{Checkpoint: since}
					goto done
				case <-time.After(s.pollEvery):
				}
			}
		} else {
			ch, err := s.server.Stream(waitCtx, clientID, scope, since)
			if err != nil {
				return err
			}
			select {
			case b, ok := <-ch:
				if ok {
					batch = b
				} else {
					batch = edge.ChangeBatch{Checkpoint: since}
				}
			case <-waitCtx.Done():
				batch = edge.ChangeBatch{Checkpoint: since}
			}
		}
	done:
		out := batchToJSON(batch)
		bodyOut, _ := json.Marshal(out)
		s.recordPullMetrics(scope, batch, since, start, int64(len(bodyOut)))
		return s.writeJSON(w, r, http.StatusOK, out)
	})
}

// --- sharded scope merge (M9-07) ---

type shardedCheckpointToken struct {
	V          int                  `json:"v"`
	ScopeSeq   uint64               `json:"seq"`
	ScopeHash  string               `json:"hash,omitempty"`
	Checkpoint shard.SyncCheckpoint `json:"cp"`
}

func encodeShardedToken(t shardedCheckpointToken) string {
	if t.V == 0 {
		t.V = 1
	}
	if t.Checkpoint.Sequences == nil {
		t.Checkpoint.Sequences = make(map[string]uint64)
	}
	b, _ := json.Marshal(t)
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeShardedToken(raw string, out *shardedCheckpointToken) bool {
	if raw == "" {
		*out = shardedCheckpointToken{V: 1, Checkpoint: shard.SyncCheckpoint{Sequences: make(map[string]uint64)}}
		return true
	}
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return false
	}
	if err := json.Unmarshal(b, out); err != nil || out.V != 1 {
		return false
	}
	if out.Checkpoint.Sequences == nil {
		out.Checkpoint.Sequences = make(map[string]uint64)
	}
	return true
}

type shardedChangeJSON struct {
	Seq           string          `json:"seq"`
	Op            edge.ChangeOp   `json:"op"`
	NS            string          `json:"ns"`
	Namespace     string          `json:"namespace"`
	ID            string          `json:"id"`
	Version       string          `json:"version"`
	BaseVersion   string          `json:"baseVersion"`
	Doc           json.RawMessage `json:"doc"`
	UpdatedFields json.RawMessage `json:"updatedFields"`
	RemovedFields []string        `json:"removedFields"`
	Tombstone     bool            `json:"tombstone"`
	TxnID         string          `json:"txnId"`
	SchemaVersion uint32          `json:"schemaVersion"`
}

func bytesFromRawDoc(raw json.RawMessage) []byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			if dec, derr := base64.StdEncoding.DecodeString(s); derr == nil {
				return dec
			}
			return []byte(s)
		}
	}
	return append([]byte(nil), trimmed...)
}

func decodeShardedEntry(entry shard.SyncEntry) (edge.Change, bool, error) {
	if len(entry.Data) == 0 {
		return edge.Change{}, false, nil
	}
	// Accept both the camelCase wire shape (JSON object doc) and a marshaled
	// edge.Change (base64 []byte fields).
	var sc shardedChangeJSON
	if err := json.Unmarshal(entry.Data, &sc); err == nil && sc.Op != "" && (sc.NS != "" || sc.Namespace != "" || sc.ID != "") {
		ns := sc.NS
		if ns == "" {
			ns = sc.Namespace
		}
		ch := edge.Change{
			Op:            sc.Op,
			Namespace:     ns,
			ID:            sc.ID,
			Version:       sc.Version,
			BaseVersion:   sc.BaseVersion,
			Doc:           bytesFromRawDoc(sc.Doc),
			UpdatedFields: bytesFromRawDoc(sc.UpdatedFields),
			RemovedFields: append([]string(nil), sc.RemovedFields...),
			Tombstone:     sc.Tombstone,
			TxnID:         sc.TxnID,
			SchemaVersion: sc.SchemaVersion,
		}
		return ch, true, nil
	}
	var ch edge.Change
	if err := json.Unmarshal(entry.Data, &ch); err != nil {
		return edge.Change{}, false, fmt.Errorf("decode sharded sync entry: %w", err)
	}
	if ch.Op == "" {
		return edge.Change{}, false, nil
	}
	return ch, true, nil
}

// PullSharded merges per-shard change streams into a single strictly increasing
// per-scope batch using M9-07 ordering (ClusterTime, ShardID, op index), with
// cross-shard transaction groups emitted contiguously.
func (s *SyncHTTPServer) PullSharded(ctx context.Context, clientID string, scope edge.Scope, token string, maxEntries, maxBytes int) (edge.ChangeBatch, error) {
	if s.cfg.ShardSources == nil {
		return edge.ChangeBatch{}, syncErr(edge.ErrBadRequest, "sharded scope sync is not configured")
	}
	var cp shardedCheckpointToken
	if !decodeShardedToken(token, &cp) {
		return edge.ChangeBatch{ResyncRequired: true, ResyncReason: "tombstone_gap"}, nil
	}
	hash := scope.Hash
	if hash == "" {
		hash = syncScopeHash(scope)
	}
	if cp.ScopeHash != "" && cp.ScopeHash != hash {
		return edge.ChangeBatch{ResyncRequired: true, ResyncReason: "scope_changed"}, nil
	}
	cp.ScopeHash = hash
	if maxEntries <= 0 {
		maxEntries = 1000
	}
	if maxBytes <= 0 {
		maxBytes = 2 << 20
	}
	sources, err := s.cfg.ShardSources.Sources(ctx, clientID, scope)
	if err != nil {
		return edge.ChangeBatch{}, err
	}
	changes := make([]edge.Change, 0, 16)
	nextSeq := cp.ScopeSeq
	result, err := shard.MergeSync(sources, cp.Checkpoint, maxEntries, int64(maxBytes), func(group []shard.SyncEntry) error {
		for _, entry := range group {
			ch, ok, derr := decodeShardedEntry(entry)
			if derr != nil {
				return syncErr(edge.ErrInternal, "%v", derr)
			}
			if !ok {
				continue
			}
			nextSeq++
			ch.Seq = strconv.FormatUint(nextSeq, 10)
			if ch.TxnID == "" && entry.TxnID != "" {
				ch.TxnID = entry.TxnID
			}
			if ch.SchemaVersion == 0 {
				ch.SchemaVersion = 1
			}
			changes = append(changes, ch)
		}
		return nil
	})
	if err != nil {
		return edge.ChangeBatch{}, err
	}
	if result.ResyncReason != "" {
		reason := result.ResyncReason
		return edge.ChangeBatch{ResyncRequired: true, ResyncReason: reason}, nil
	}
	cp.Checkpoint = result.Checkpoint
	cp.ScopeSeq = nextSeq
	return edge.ChangeBatch{Changes: changes, Checkpoint: encodeShardedToken(cp)}, nil
}

// ShardedPull is the exported direct-call variant used by tests/embedded
// callers; scope must be resolved by the caller.
func (s *SyncHTTPServer) ShardedPull(ctx context.Context, clientID string, scope edge.Scope, token string, limit int) (edge.ChangeBatch, error) {
	return s.PullSharded(ctx, clientID, scope, token, limit, 0)
}
