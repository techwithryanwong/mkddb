package server

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/edge"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/observe"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/shard"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/txn"
)

type syncTestEnv struct {
	srv      *SyncHTTPServer
	scopeEng *edge.ScopeEngine
	edge     *edge.SyncServer
	audit    *security.AuditLog
	metrics  *observe.MetricsRegistry
	httpSrv  *httptest.Server
	client   *http.Client
	baseURL  string
	token    string
	nowMS    atomic.Int64
}

func newAuthFunc() SyncAuthenticator {
	return SyncAuthFunc(func(_ context.Context, r *http.Request) (SyncDevice, error) {
		tok := BearerToken(r)
		if tok == "" {
			return SyncDevice{}, &edge.SyncError{Code: edge.ErrUnauthorized, Message: "missing device credential"}
		}
		if tok == "revoked" {
			return SyncDevice{ClientID: "client-revoked", DeviceID: "dev-revoked", Principal: security.Principal{Name: "revoked-user"}, Revoked: true}, nil
		}
		if rest, ok := strings.CutPrefix(tok, "token-"); ok && rest != "" {
			return SyncDevice{
				ClientID:  "client-" + rest,
				DeviceID:  "dev-" + rest,
				Principal: security.Principal{Name: "user-" + rest, Roles: []string{"sync"}},
			}, nil
		}
		return SyncDevice{}, &edge.SyncError{Code: edge.ErrUnauthorized, Message: "invalid device credential"}
	})
}

func newSyncTestEnv(t *testing.T, mutate func(*SyncHTTPServerConfig), useTLS bool) *syncTestEnv {
	t.Helper()
	ctx := context.Background()
	scopes, err := edge.OpenScopeEngine(ctx, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	limits := edge.HandshakeResponse{
		ProtocolVersion:            1,
		MinSupportedClientProtocol: 1,
		MaxPushOps:                 3,
		MaxPushBytes:               200,
		MaxPullChanges:             5,
		MaxPullBytes:               2048,
		MaxScopesPerClient:         4,
		MaxTxnGroupOps:             2,
	}
	es, err := edge.NewSyncServer(edge.SyncServerConfig{
		ClusterID:   "cluster-test",
		Incarnation: 2,
		AuthzEpoch:  3,
		Scopes:      scopes,
		Retention:   edge.DefaultSyncRetention(),
		Limits:      limits,
	})
	if err != nil {
		t.Fatal(err)
	}
	audit := security.NewMemoryAuditLog()
	metrics := observe.NewMetricsRegistry()
	cfg := SyncHTTPServerConfig{
		Server:                       es,
		Scopes:                       scopes,
		Auth:                         newAuthFunc(),
		Audit:                        audit,
		Metrics:                      metrics,
		MaxBodyBytes:                 8192,
		HeartbeatInterval:            15 * time.Millisecond,
		LongPollMaxWait:              400 * time.Millisecond,
		StreamPollInterval:           5 * time.Millisecond,
		ConflictSiblingRetentionSecs: 1234,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	srv, err := NewSyncHTTPServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	env := &syncTestEnv{srv: srv, scopeEng: scopes, edge: es, audit: audit, metrics: metrics, token: "token-a"}
	if useTLS {
		env.httpSrv = httptest.NewTLSServer(srv.Handler())
	} else {
		env.httpSrv = httptest.NewServer(srv.Handler())
	}
	env.client = env.httpSrv.Client()
	env.baseURL = env.httpSrv.URL
	t.Cleanup(func() {
		env.httpSrv.Close()
		env.client.CloseIdleConnections()
	})
	return env
}

type syncResp struct {
	status int
	body   []byte
	header http.Header
}

func (e *syncTestEnv) do(t *testing.T, method, path, token string, body any, headers map[string]string) syncResp {
	t.Helper()
	return e.doTLS(t, e.client, method, path, token, body, headers)
}

func (e *syncTestEnv) doTLS(t *testing.T, client *http.Client, method, path, token string, body any, headers map[string]string) syncResp {
	t.Helper()
	var rdr io.Reader
	switch b := body.(type) {
	case nil:
	case []byte:
		rdr = bytes.NewReader(b)
	case string:
		rdr = strings.NewReader(b)
	default:
		raw, err := json.Marshal(b)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, e.baseURL+path, rdr)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if rdr != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return syncResp{status: resp.StatusCode, body: data, header: resp.Header.Clone()}
}

func decodeJSONMap(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("decode JSON: %v\n%s", err, data)
	}
	return out
}

func errCode(t *testing.T, r syncResp) string {
	t.Helper()
	m := decodeJSONMap(t, r.body)
	errObj, _ := m["error"].(map[string]any)
	code, _ := errObj["code"].(string)
	return code
}

func putOrderScope(t *testing.T, e *syncTestEnv, token, scopeID string) map[string]any {
	t.Helper()
	r := e.do(t, http.MethodPut, "/sync/v1/scopes/"+scopeID, token, map[string]any{
		"collections": map[string]any{"db.orders": map[string]any{}},
	}, nil)
	if r.status != http.StatusOK {
		t.Fatalf("put scope status=%d body=%s", r.status, r.body)
	}
	return decodeJSONMap(t, r.body)
}

func TestSyncHTTPSHandshakeScopesAndLimits(t *testing.T) {
	e := newSyncTestEnv(t, nil, true) // httptest HTTPS handlers with fake auth

	// Missing credential -> 401 unauthorized on every endpoint.
	r := e.do(t, http.MethodPost, "/sync/v1/handshake", "", map[string]any{"protocolVersion": 1, "clientId": "client-a"}, nil)
	if r.status != http.StatusUnauthorized || errCode(t, r) != "unauthorized" {
		t.Fatalf("missing auth = %d %s", r.status, r.body)
	}
	r = e.do(t, http.MethodGet, "/sync/v1/scopes", "no-such-token", nil, nil)
	if r.status != http.StatusUnauthorized {
		t.Fatalf("unknown token status = %d", r.status)
	}
	// Revoked device -> 401 device_revoked.
	r = e.do(t, http.MethodPost, "/sync/v1/handshake", "revoked", map[string]any{"protocolVersion": 1, "clientId": "client-revoked"}, nil)
	if r.status != http.StatusUnauthorized || errCode(t, r) != "device_revoked" {
		t.Fatalf("revoked auth = %d %s", r.status, r.body)
	}

	// Handshake response shape/values.
	r = e.do(t, http.MethodPost, "/sync/v1/handshake", e.token, map[string]any{
		"protocolVersion": 1, "clientId": "client-a", "appVersion": "2.4.0", "capabilities": []string{"zstd", "sse"},
	}, nil)
	if r.status != http.StatusOK {
		t.Fatalf("handshake status=%d body=%s", r.status, r.body)
	}
	if ct := r.header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("handshake content-type = %q", ct)
	}
	h := decodeJSONMap(t, r.body)
	checks := map[string]float64{
		"protocolVersion": 1, "minSupportedClientProtocol": 1, "incarnation": 2, "authzEpoch": 3,
		"maxPushOps": 3, "maxPushBytes": 200, "maxPullChanges": 5, "maxPullBytes": 2048,
		"maxScopesPerClient": 4, "maxTxnGroupOps": 2, "conflictSiblingRetentionSecs": 1234,
		"tombstoneRetentionSecs": 2592000, "oplogRetentionSecs": 2592000, "idempotencyRetentionSecs": 2592000,
	}
	for key, want := range checks {
		got, ok := h[key].(float64)
		if !ok || got != want {
			t.Fatalf("handshake %s = %v want %v (%s)", key, h[key], want, r.body)
		}
	}
	if h["clusterId"] != "cluster-test" {
		t.Fatalf("clusterId = %v", h["clusterId"])
	}
	if ts, ok := h["serverTime"].(float64); !ok || ts <= 0 {
		t.Fatalf("serverTime = %v", h["serverTime"])
	}
	// clientId must match authenticated device identity.
	r = e.do(t, http.MethodPost, "/sync/v1/handshake", e.token, map[string]any{"protocolVersion": 1, "clientId": "client-b"}, nil)
	if r.status != http.StatusForbidden || errCode(t, r) != "forbidden" {
		t.Fatalf("mismatched clientId = %d %s", r.status, r.body)
	}
	// Malformed body -> bad_request.
	r = e.do(t, http.MethodPost, "/sync/v1/handshake", e.token, "{bad", nil)
	if r.status != http.StatusBadRequest || errCode(t, r) != "bad_request" {
		t.Fatalf("malformed body = %d %s", r.status, r.body)
	}

	// Scope CRUD.
	def := putOrderScope(t, e, e.token, "s1")
	if def["scopeId"] != "s1" || def["scopeHash"] == "" {
		t.Fatalf("put scope response = %v", def)
	}
	colls, _ := def["collections"].(map[string]any)
	if _, ok := colls["db.orders"]; !ok {
		t.Fatalf("scope collections = %v", def["collections"])
	}
	r = e.do(t, http.MethodPost, "/sync/v1/scopes", e.token, map[string]any{
		"scopeId": "s2", "collections": []string{"db.orders", "db.users"},
	}, nil)
	if r.status != http.StatusCreated && r.status != http.StatusOK {
		t.Fatalf("post scope status = %d %s", r.status, r.body)
	}
	r = e.do(t, http.MethodGet, "/sync/v1/scopes", e.token, nil, nil)
	list := decodeJSONMap(t, r.body)
	scopesArr, _ := list["scopes"].([]any)
	if r.status != http.StatusOK || len(scopesArr) != 2 {
		t.Fatalf("list scopes = %d %s", r.status, r.body)
	}
	r = e.do(t, http.MethodGet, "/sync/v1/scopes/s1", e.token, nil, nil)
	if r.status != http.StatusOK || decodeJSONMap(t, r.body)["scopeId"] != "s1" {
		t.Fatalf("get scope = %d %s", r.status, r.body)
	}
	// Another client cannot see/use this client's scopes.
	r = e.do(t, http.MethodGet, "/sync/v1/scopes/s1", "token-b", nil, nil)
	if r.status != http.StatusForbidden || errCode(t, r) != "forbidden" {
		t.Fatalf("cross-client get scope = %d %s", r.status, r.body)
	}
	r = e.do(t, http.MethodDelete, "/sync/v1/scopes/s2", "token-b", nil, nil)
	if r.status != http.StatusForbidden {
		t.Fatalf("cross-client delete = %d %s", r.status, r.body)
	}
	r = e.do(t, http.MethodDelete, "/sync/v1/scopes/s2", e.token, nil, nil)
	if r.status != http.StatusOK {
		t.Fatalf("delete scope = %d %s", r.status, r.body)
	}
	r = e.do(t, http.MethodGet, "/sync/v1/scopes/s2", e.token, nil, nil)
	if r.status != http.StatusForbidden {
		t.Fatalf("get deleted scope = %d %s", r.status, r.body)
	}
	// Invalid scope definition rejected.
	r = e.do(t, http.MethodPut, "/sync/v1/scopes/bad", e.token, map[string]any{"collections": []string{"unqualified"}}, nil)
	if r.status != http.StatusBadRequest {
		t.Fatalf("invalid scope status = %d %s", r.status, r.body)
	}

	// Audit and metrics were recorded.
	entries, err := e.audit.Search(security.AuditFilter{Principal: "user-a"})
	if err != nil {
		t.Fatal(err)
	}
	foundSession := false
	for _, en := range entries {
		if en.Action == "sync.session" || en.Action == "sync.handshake" {
			foundSession = true
		}
	}
	if !foundSession {
		t.Fatalf("no sync handshake audit entries: %+v", entries)
	}
	if v := e.metrics.CounterValue("mkdocument_sync_requests_total",
		core.Label{Key: "endpoint", Value: "handshake"}, core.Label{Key: "outcome", Value: "ok"}); v < 1 {
		t.Fatalf("handshake request metric = %d", v)
	}
	// Unknown endpoint returns JSON error.
	r = e.do(t, http.MethodGet, "/sync/v1/nope", e.token, nil, nil)
	if r.status != http.StatusNotFound || errCode(t, r) != "bad_request" {
		t.Fatalf("unknown endpoint = %d %s", r.status, r.body)
	}
}

func TestSyncHTTPTransportSecurityCompressionAndRateLimit(t *testing.T) {
	e := newSyncTestEnv(t, nil, false)

	// Non-loopback without TLS is rejected; AllowInsecureNonLoopback opts out.
	body := `{"protocolVersion":1,"clientId":"client-a"}`
	req := httptest.NewRequest(http.MethodPost, "/sync/v1/handshake", strings.NewReader(body))
	req.RemoteAddr = "203.0.113.5:4444"
	req.Header.Set("Authorization", "Bearer token-a")
	rec := httptest.NewRecorder()
	e.srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "TLS") {
		t.Fatalf("non-loopback plaintext status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Loopback plaintext is allowed.
	req = httptest.NewRequest(http.MethodPost, "/sync/v1/handshake", strings.NewReader(body))
	req.RemoteAddr = "127.0.0.1:4444"
	req.Header.Set("Authorization", "Bearer token-a")
	rec = httptest.NewRecorder()
	e.srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("loopback handshake status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Explicit opt-out allows non-loopback.
	e2 := newSyncTestEnv(t, func(c *SyncHTTPServerConfig) { c.AllowInsecureNonLoopback = true }, false)
	req = httptest.NewRequest(http.MethodPost, "/sync/v1/handshake", strings.NewReader(body))
	req.RemoteAddr = "203.0.113.5:4444"
	req.Header.Set("Authorization", "Bearer token-a")
	rec = httptest.NewRecorder()
	e2.srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("insecure opt-out status=%d body=%s", rec.Code, rec.Body.String())
	}

	// zstd request + response.
	var comp bytes.Buffer
	zw, _ := zstd.NewWriter(&comp)
	_, _ = zw.Write([]byte(`{"protocolVersion":1,"clientId":"client-a","capabilities":["zstd"]}`))
	_ = zw.Close()
	r := e.do(t, http.MethodPost, "/sync/v1/handshake", "token-a", comp.Bytes(), map[string]string{
		"Content-Encoding": "zstd", "Accept-Encoding": "zstd",
	})
	if r.status != http.StatusOK {
		t.Fatalf("zstd handshake status=%d body=%s", r.status, r.body)
	}
	if r.header.Get("Content-Encoding") != "zstd" {
		t.Fatalf("response content-encoding = %q", r.header.Get("Content-Encoding"))
	}
	zr, err := zstd.NewReader(bytes.NewReader(r.body))
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := io.ReadAll(zr)
	zr.Close()
	if err != nil {
		t.Fatal(err)
	}
	if decodeJSONMap(t, decoded)["protocolVersion"] != float64(1) {
		t.Fatalf("zstd response = %s", decoded)
	}
	// Unsupported encoding rejected.
	gz := &bytes.Buffer{}
	gw := gzip.NewWriter(gz)
	_, _ = gw.Write([]byte(body))
	_ = gw.Close()
	r = e.do(t, http.MethodPost, "/sync/v1/handshake", "token-a", gz.Bytes(), map[string]string{"Content-Encoding": "gzip"})
	if r.status != http.StatusBadRequest || errCode(t, r) != "bad_request" {
		t.Fatalf("gzip encoding = %d %s", r.status, r.body)
	}
	// Oversized body -> 413 payload_too_large.
	big := []byte(`{"x":"` + strings.Repeat("y", 9000) + `"}`)
	r = e.do(t, http.MethodPost, "/sync/v1/handshake", "token-a", big, nil)
	if r.status != http.StatusRequestEntityTooLarge || errCode(t, r) != "payload_too_large" {
		t.Fatalf("oversized body = %d %s", r.status, r.body)
	}

	// Rate limiting per device: burst 1 then 429 with Retry-After.
	e3 := newSyncTestEnv(t, func(c *SyncHTTPServerConfig) {
		c.RateLimit = &security.RateLimit{OpsPerSec: 1, Burst: 1, BytesPerSec: 0, BytesBurst: 0}
	}, false)
	r = e3.do(t, http.MethodPost, "/sync/v1/handshake", "token-a", map[string]any{"protocolVersion": 1, "clientId": "client-a"}, nil)
	if r.status != http.StatusOK {
		t.Fatalf("rate limit first request = %d %s", r.status, r.body)
	}
	r = e3.do(t, http.MethodPost, "/sync/v1/handshake", "token-a", map[string]any{"protocolVersion": 1, "clientId": "client-a"}, nil)
	if r.status != http.StatusTooManyRequests || errCode(t, r) != "rate_limited" || r.header.Get("Retry-After") == "" {
		t.Fatalf("rate limited response = %d %s headers=%v", r.status, r.body, r.header)
	}
	// Another device still has its own bucket.
	r = e3.do(t, http.MethodPost, "/sync/v1/handshake", "token-b", map[string]any{"protocolVersion": 1, "clientId": "client-b"}, nil)
	if r.status != http.StatusOK {
		t.Fatalf("per-device rate bucket = %d %s", r.status, r.body)
	}
}

type syncPushOpBody struct {
	OpID          string         `json:"opId"`
	Op            string         `json:"op"`
	NS            string         `json:"ns"`
	ID            string         `json:"id"`
	BaseVersion   string         `json:"baseVersion,omitempty"`
	PrevOpID      string         `json:"prevOpId,omitempty"`
	Doc           map[string]any `json:"doc,omitempty"`
	UpdatedFields map[string]any `json:"updatedFields,omitempty"`
	RemovedFields []string       `json:"removedFields,omitempty"`
}

func pushReq(ops ...syncPushOpBody) map[string]any {
	return map[string]any{"ops": ops}
}

func TestSyncHTTPBootstrapPullPushAndAuthz(t *testing.T) {
	e := newSyncTestEnv(t, nil, true)
	putOrderScope(t, e, e.token, "s1")

	// Push two inserts.
	r := e.do(t, http.MethodPost, "/sync/v1/scopes/s1/push", e.token, pushReq(
		syncPushOpBody{OpID: "op1", Op: "insert", NS: "db.orders", ID: "a1", Doc: map[string]any{"_id": "a1", "status": "open", "count": 1}},
	), nil)
	if r.status != http.StatusOK {
		t.Fatalf("push1 = %d %s", r.status, r.body)
	}
	pr := decodeJSONMap(t, r.body)
	results, _ := pr["results"].([]any)
	if len(results) != 1 {
		t.Fatalf("push1 results = %v", pr)
	}
	res0 := results[0].(map[string]any)
	if res0["status"] != "applied" || res0["version"] != "v1" {
		t.Fatalf("push1 result = %v", res0)
	}
	cp1, _ := pr["checkpoint"].(string)
	if cp1 == "" {
		t.Fatalf("push1 checkpoint missing: %v", pr)
	}
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/push", e.token, pushReq(
		syncPushOpBody{OpID: "op2", Op: "insert", NS: "db.orders", ID: "a2", Doc: map[string]any{"_id": "a2", "status": "open", "count": 2}},
	), nil)
	if r.status != http.StatusOK {
		t.Fatalf("push2 = %d %s", r.status, r.body)
	}
	pr2 := decodeJSONMap(t, r.body)
	cp2, _ := pr2["checkpoint"].(string)
	if cp2 == "" {
		t.Fatalf("push2 checkpoint missing: %v", pr2)
	}

	// Bootstrap pages are frozen and resumable; docs ordered by stable id.
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/bootstrap", e.token, map[string]any{
		"collections": []string{"db.orders"}, "pageSize": 1,
	}, nil)
	if r.status != http.StatusOK {
		t.Fatalf("bootstrap p1 = %d %s", r.status, r.body)
	}
	b1 := decodeJSONMap(t, r.body)
	docs1, _ := b1["docs"].([]any)
	if len(docs1) != 1 || b1["hasMore"] != true || b1["pageToken"] == "" || b1["checkpoint"] == "" {
		t.Fatalf("bootstrap page1 = %v", b1)
	}
	if b1["docsTotal"].(float64) != 2 {
		t.Fatalf("bootstrap docsTotal = %v", b1["docsTotal"])
	}
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/bootstrap", e.token, map[string]any{
		"collections": []string{"db.orders"}, "pageSize": 1, "pageToken": b1["pageToken"],
	}, nil)
	if r.status != http.StatusOK {
		t.Fatalf("bootstrap p2 = %d %s", r.status, r.body)
	}
	b2 := decodeJSONMap(t, r.body)
	docs2, _ := b2["docs"].([]any)
	if len(docs2) != 1 || b2["hasMore"] != false {
		t.Fatalf("bootstrap page2 = %v", b2)
	}
	if b2["checkpoint"] != b1["checkpoint"] {
		t.Fatalf("bootstrap checkpoint moved between pages: %v vs %v", b1["checkpoint"], b2["checkpoint"])
	}
	if b2["docsDone"].(float64) != 2 {
		t.Fatalf("bootstrap docsDone = %v", b2["docsDone"])
	}
	seenIDs := map[string]bool{}
	for _, d := range append(docs1, docs2...) {
		doc := d.(map[string]any)
		if id, ok := doc["_id"].(string); ok {
			seenIDs[id] = true
		}
	}
	if !seenIDs["a1"] || !seenIDs["a2"] {
		t.Fatalf("bootstrap docs = %v %v", docs1, docs2)
	}

	// Pull since cp1 returns the second insert with higher seq.
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/pull", e.token, map[string]any{"since": cp1, "limit": 10}, nil)
	if r.status != http.StatusOK {
		t.Fatalf("pull = %d %s", r.status, r.body)
	}
	batch := decodeJSONMap(t, r.body)
	changes, _ := batch["changes"].([]any)
	if len(changes) != 1 {
		t.Fatalf("pull changes = %v", batch)
	}
	ch := changes[0].(map[string]any)
	if ch["op"] != "insert" || ch["ns"] != "db.orders" || ch["id"] != "a2" || ch["doc"] == nil {
		t.Fatalf("pull change = %v", ch)
	}
	seq2, err := strconv.ParseUint(ch["seq"].(string), 10, 64)
	if err != nil {
		t.Fatalf("seq = %v", ch["seq"])
	}
	cpAfterPull, _ := batch["checkpoint"].(string)

	// Update doc a1 (delta) and pull it; self-healing base version etc.
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/push", e.token, pushReq(
		syncPushOpBody{OpID: "op3", Op: "update", NS: "db.orders", ID: "a1", BaseVersion: "v1", UpdatedFields: map[string]any{"status": "shipped"}},
	), nil)
	if r.status != http.StatusOK {
		t.Fatalf("push update = %d %s", r.status, r.body)
	}
	ur := decodeJSONMap(t, r.body)
	ures := ur["results"].([]any)[0].(map[string]any)
	if ures["status"] != "applied" || ures["version"] != "v2" {
		t.Fatalf("update result = %v", ures)
	}
	cpUpdate := ur["checkpoint"].(string)
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/pull", e.token, map[string]any{"since": cpAfterPull, "limit": 10}, nil)
	ub := decodeJSONMap(t, r.body)
	uchanges := ub["changes"].([]any)
	if len(uchanges) != 1 {
		t.Fatalf("update pull = %v", ub)
	}
	uc := uchanges[0].(map[string]any)
	if uc["op"] != "update" || uc["id"] != "a1" || uc["baseVersion"] != "v1" || uc["version"] != "v2" {
		t.Fatalf("update change = %v", uc)
	}
	if uf, ok := uc["updatedFields"].(map[string]any); !ok || uf["status"] != "shipped" {
		t.Fatalf("updatedFields = %v", uc["updatedFields"])
	}
	useq, _ := strconv.ParseUint(uc["seq"].(string), 10, 64)
	if useq <= seq2 {
		t.Fatalf("sequence not strictly increasing: %d <= %d", useq, seq2)
	}
	if schema, ok := uc["schemaVersion"].(float64); !ok || schema < 1 {
		t.Fatalf("schemaVersion missing: %v", uc)
	}

	// Conflict: stale baseVersion returns per-op conflict with serverDoc.
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/push", e.token, pushReq(
		syncPushOpBody{OpID: "op4", Op: "update", NS: "db.orders", ID: "a1", BaseVersion: "v1", UpdatedFields: map[string]any{"status": "lost"}},
	), nil)
	if r.status != http.StatusOK {
		t.Fatalf("conflict push status=%d body=%s", r.status, r.body)
	}
	cr := decodeJSONMap(t, r.body)
	cres := cr["results"].([]any)[0].(map[string]any)
	if cres["status"] != "conflict" {
		t.Fatalf("conflict result = %v", cres)
	}
	conf, _ := cres["conflict"].(map[string]any)
	if conf == nil || conf["type"] != "version_mismatch" || conf["serverVersion"] != "v2" || conf["serverDoc"] == nil {
		t.Fatalf("conflict info = %v", cres)
	}
	if v := e.metrics.CounterValue("mkdocument_sync_conflicts_total",
		core.Label{Key: "type", Value: "version_mismatch"}, core.Label{Key: "scope", Value: "s1"}); v < 1 {
		t.Fatalf("conflict metric = %d", v)
	}
	_ = cpUpdate

	// Idempotent replay returns duplicate with stored result.
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/push", e.token, pushReq(
		syncPushOpBody{OpID: "op2", Op: "insert", NS: "db.orders", ID: "a2", Doc: map[string]any{"_id": "a2"}},
	), nil)
	if r.status != http.StatusOK {
		t.Fatalf("replay push = %d %s", r.status, r.body)
	}
	rr := decodeJSONMap(t, r.body)
	rres := rr["results"].([]any)[0].(map[string]any)
	if rres["status"] != "duplicate" || rres["version"] != "v1" {
		t.Fatalf("duplicate result = %v", rres)
	}

	// Scope authz rejection: unknown scope -> 403 forbidden.
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/missing/pull", e.token, map[string]any{"since": ""}, nil)
	if r.status != http.StatusForbidden || errCode(t, r) != "forbidden" {
		t.Fatalf("missing scope pull = %d %s", r.status, r.body)
	}
	// Push namespace outside scope -> forbidden.
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/push", e.token, pushReq(
		syncPushOpBody{OpID: "opx", Op: "insert", NS: "db.other", ID: "ox", Doc: map[string]any{"_id": "ox"}},
	), nil)
	if r.status != http.StatusForbidden {
		t.Fatalf("out-of-scope push = %d %s", r.status, r.body)
	}

	// Batch/limit errors.
	four := pushReq(
		syncPushOpBody{OpID: "l1", Op: "insert", NS: "db.orders", ID: "l1", Doc: map[string]any{"_id": "l1"}},
		syncPushOpBody{OpID: "l2", Op: "insert", NS: "db.orders", ID: "l2", Doc: map[string]any{"_id": "l2"}},
		syncPushOpBody{OpID: "l3", Op: "insert", NS: "db.orders", ID: "l3", Doc: map[string]any{"_id": "l3"}},
		syncPushOpBody{OpID: "l4", Op: "insert", NS: "db.orders", ID: "l4", Doc: map[string]any{"_id": "l4"}},
	)
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/push", e.token, four, nil)
	if r.status != http.StatusBadRequest || !strings.Contains(string(r.body), "exceeds max") {
		t.Fatalf("push ops limit = %d %s", r.status, r.body)
	}
	// Atomic group limit (MaxTxnGroupOps=2).
	atomicBody := map[string]any{
		"txnGroupID": "tg1", "atomic": true,
		"ops": []syncPushOpBody{
			{OpID: "g1", Op: "insert", NS: "db.orders", ID: "g1", Doc: map[string]any{"_id": "g1"}},
			{OpID: "g2", Op: "insert", NS: "db.orders", ID: "g2", Doc: map[string]any{"_id": "g2"}},
			{OpID: "g3", Op: "insert", NS: "db.orders", ID: "g3", Doc: map[string]any{"_id": "g3"}},
		},
	}
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/push", e.token, atomicBody, nil)
	if r.status != http.StatusBadRequest || errCode(t, r) != "bad_request" {
		t.Fatalf("atomic group limit = %d %s", r.status, r.body)
	}
	// Payload too large (> MaxPushBytes=200).
	bigDoc := map[string]any{"_id": "big", "blob": strings.Repeat("z", 300)}
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/push", e.token, pushReq(
		syncPushOpBody{OpID: "big1", Op: "insert", NS: "db.orders", ID: "big", Doc: bigDoc},
	), nil)
	if r.status != http.StatusRequestEntityTooLarge || errCode(t, r) != "payload_too_large" {
		t.Fatalf("push payload limit = %d %s", r.status, r.body)
	}
	// Empty ops -> bad_request.
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/push", e.token, map[string]any{"ops": []any{}}, nil)
	if r.status != http.StatusBadRequest || errCode(t, r) != "bad_request" {
		t.Fatalf("empty push = %d %s", r.status, r.body)
	}
	// Rate/pull metrics populated.
	if v := e.metrics.CounterValue("mkdocument_sync_batch_bytes_total",
		core.Label{Key: "endpoint", Value: "push"}, core.Label{Key: "direction", Value: "in"}); v < 1 {
		t.Fatalf("push bytes metric = %d", v)
	}
	if v := e.metrics.CounterValue("mkdocument_sync_bootstrap_docs_total",
		core.Label{Key: "scope", Value: "s1"}); v < 1 {
		t.Fatalf("bootstrap docs metric = %d", v)
	}
}

// sseEvent is one parsed Server-Sent Event.
type sseEvent struct {
	id    string
	event string
	data  string
}

func readSSEEvents(resp *http.Response, want int, timeout time.Duration) ([]sseEvent, error) {
	type res struct {
		events []sseEvent
		err    error
	}
	ch := make(chan res, 1)
	go func() {
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 64*1024), 1<<20)
		var events []sseEvent
		var cur sseEvent
		hasField := false
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				if hasField {
					events = append(events, cur)
					cur = sseEvent{}
					hasField = false
					if len(events) >= want {
						ch <- res{events: events}
						return
					}
				}
				continue
			}
			if strings.HasPrefix(line, ":") {
				continue // comment/heartbeat
			}
			switch {
			case strings.HasPrefix(line, "id: "):
				cur.id = strings.TrimPrefix(line, "id: ")
				hasField = true
			case strings.HasPrefix(line, "event: "):
				cur.event = strings.TrimPrefix(line, "event: ")
				hasField = true
			case strings.HasPrefix(line, "data: "):
				cur.data = strings.TrimPrefix(line, "data: ")
				hasField = true
			}
		}
		if len(events) > 0 {
			ch <- res{events: events}
			return
		}
		ch <- res{err: fmt.Errorf("stream closed before %d events: %v", want, scanner.Err())}
	}()
	select {
	case r := <-ch:
		return r.events, r.err
	case <-time.After(timeout):
		return nil, fmt.Errorf("timed out waiting for %d SSE events", want)
	}
}

func readSSEUntil(t *testing.T, resp *http.Response, want int, timeout time.Duration) []sseEvent {
	t.Helper()
	evs, err := readSSEEvents(resp, want, timeout)
	if err != nil {
		t.Fatal(err)
	}
	return evs
}

func TestSyncHTTPSSEOrderingAndReconnect(t *testing.T) {
	e := newSyncTestEnv(t, nil, false)
	putOrderScope(t, e, e.token, "s1")

	// Initial checkpoint before any changes.
	r := e.do(t, http.MethodPost, "/sync/v1/scopes/s1/pull", e.token, map[string]any{"since": ""}, nil)
	if r.status != http.StatusOK {
		t.Fatalf("initial pull = %d %s", r.status, r.body)
	}
	cp0 := decodeJSONMap(t, r.body)["checkpoint"].(string)

	// Open SSE stream.
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, e.baseURL+"/sync/v1/scopes/s1/stream?since="+cp0, nil)
	req.Header.Set("Authorization", "Bearer "+e.token)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := e.client.Do(req)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		cancel()
		t.Fatalf("SSE status=%d ct=%q body=%s", resp.StatusCode, resp.Header.Get("Content-Type"), body)
	}

	type readResult struct {
		events []sseEvent
		err    error
	}
	resCh := make(chan readResult, 1)
	go func() {
		evs, err := readSSEEvents(resp, 2, 3*time.Second)
		resCh <- readResult{events: evs, err: err}
	}()

	// Push two changes while stream is live; expect ordered change events.
	time.Sleep(20 * time.Millisecond)
	for i := 1; i <= 2; i++ {
		r := e.do(t, http.MethodPost, "/sync/v1/scopes/s1/push", e.token, pushReq(
			syncPushOpBody{OpID: fmt.Sprintf("sse-op%d", i), Op: "insert", NS: "db.orders", ID: fmt.Sprintf("s%d", i), Doc: map[string]any{"_id": fmt.Sprintf("s%d", i)}},
		), nil)
		if r.status != http.StatusOK {
			t.Fatalf("push %d = %d %s", i, r.status, r.body)
		}
	}
	var rr readResult
	select {
	case rr = <-resCh:
	case <-time.After(4 * time.Second):
		cancel()
		resp.Body.Close()
		t.Fatal("timed out waiting for SSE events")
	}
	cancel()
	resp.Body.Close()
	if rr.err != nil {
		t.Fatal(rr.err)
	}
	events := rr.events
	if len(events) != 2 {
		t.Fatalf("events = %d want 2", len(events))
	}
	var seqs []uint64
	for _, ev := range events {
		if ev.event != "change" {
			t.Fatalf("event type = %q want change", ev.event)
		}
		var payload map[string]any
		if err := json.Unmarshal([]byte(ev.data), &payload); err != nil {
			t.Fatalf("event data: %v", err)
		}
		if ev.id != payload["seq"] {
			t.Fatalf("event id %q != seq %v", ev.id, payload["seq"])
		}
		n, err := strconv.ParseUint(ev.id, 10, 64)
		if err != nil {
			t.Fatalf("event id not numeric: %q", ev.id)
		}
		seqs = append(seqs, n)
	}
	if len(seqs) != 2 || seqs[0] >= seqs[1] {
		t.Fatalf("SSE seqs not strictly increasing: %v", seqs)
	}

	// Reconnect using the latest checkpoint: only newer events are delivered.
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/pull", e.token, map[string]any{"since": cp0}, nil)
	batch := decodeJSONMap(t, r.body)
	cp2 := batch["checkpoint"].(string)
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/push", e.token, pushReq(
		syncPushOpBody{OpID: "sse-op3", Op: "insert", NS: "db.orders", ID: "s3", Doc: map[string]any{"_id": "s3"}},
	), nil)
	if r.status != http.StatusOK {
		t.Fatalf("push3 = %d %s", r.status, r.body)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	req2, _ := http.NewRequestWithContext(ctx2, http.MethodGet, e.baseURL+"/sync/v1/scopes/s1/stream?since="+cp2, nil)
	req2.Header.Set("Authorization", "Bearer "+e.token)
	req2.Header.Set("Accept", "text/event-stream")
	resp2, err := e.client.Do(req2)
	if err != nil {
		cancel2()
		t.Fatal(err)
	}
	evs2 := readSSEUntil(t, resp2, 1, 3*time.Second)
	cancel2()
	resp2.Body.Close()
	if len(evs2) != 1 || evs2[0].event != "change" {
		t.Fatalf("reconnect events = %+v", evs2)
	}
	n3, _ := strconv.ParseUint(evs2[0].id, 10, 64)
	if n3 <= seqs[1] {
		t.Fatalf("reconnected event seq %d <= previous %d", n3, seqs[1])
	}
	// Reconnect using only the numeric Last-Event-ID event id (spec §6.5).
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/push", e.token, pushReq(
		syncPushOpBody{OpID: "sse-op4", Op: "insert", NS: "db.orders", ID: "s4", Doc: map[string]any{"_id": "s4"}},
	), nil)
	if r.status != http.StatusOK {
		t.Fatalf("push4 = %d %s", r.status, r.body)
	}
	ctx3, cancel3 := context.WithCancel(context.Background())
	req3, _ := http.NewRequestWithContext(ctx3, http.MethodGet, e.baseURL+"/sync/v1/scopes/s1/stream", nil)
	req3.Header.Set("Authorization", "Bearer "+e.token)
	req3.Header.Set("Accept", "text/event-stream")
	req3.Header.Set("Last-Event-ID", evs2[0].id)
	resp3, err := e.client.Do(req3)
	if err != nil {
		cancel3()
		t.Fatal(err)
	}
	evs3 := readSSEUntil(t, resp3, 1, 3*time.Second)
	cancel3()
	resp3.Body.Close()
	if len(evs3) != 1 || evs3[0].event != "change" {
		t.Fatalf("Last-Event-ID reconnect events = %+v", evs3)
	}
	var payload4 map[string]any
	if err := json.Unmarshal([]byte(evs3[0].data), &payload4); err != nil {
		t.Fatalf("Last-Event-ID event data: %v", err)
	}
	if payload4["id"] != "s4" {
		t.Fatalf("Last-Event-ID reconnect payload = %v", payload4)
	}
	n4, _ := strconv.ParseUint(evs3[0].id, 10, 64)
	if n4 <= n3 {
		t.Fatalf("numeric reconnect seq %d <= %d", n4, n3)
	}
	// Metrics for stream recorded.
	if v := e.metrics.CounterValue("mkdocument_sync_requests_total",
		core.Label{Key: "endpoint", Value: "stream"}, core.Label{Key: "outcome", Value: "ok"}); v < 1 {
		t.Fatalf("stream metric = %d", v)
	}
}

func TestSyncHTTPLongPollFallback(t *testing.T) {
	e := newSyncTestEnv(t, nil, false)
	putOrderScope(t, e, e.token, "s1")
	r := e.do(t, http.MethodPost, "/sync/v1/scopes/s1/pull", e.token, map[string]any{"since": ""}, nil)
	cp := decodeJSONMap(t, r.body)["checkpoint"].(string)

	// Push while a long poll is waiting; it returns the change.
	done := make(chan syncResp, 1)
	go func() {
		done <- e.do(t, http.MethodGet, "/sync/v1/scopes/s1/stream?since="+cp+"&longpoll=1&waitMs=1500", e.token, nil, nil)
	}()
	time.Sleep(30 * time.Millisecond)
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/s1/push", e.token, pushReq(
		syncPushOpBody{OpID: "lp1", Op: "insert", NS: "db.orders", ID: "lp1", Doc: map[string]any{"_id": "lp1", "status": "new"}},
	), nil)
	if r.status != http.StatusOK {
		t.Fatalf("longpoll push = %d %s", r.status, r.body)
	}
	var lp syncResp
	select {
	case lp = <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("long poll did not return")
	}
	if lp.status != http.StatusOK {
		t.Fatalf("long poll status=%d body=%s", lp.status, lp.body)
	}
	if ct := lp.header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("long poll content-type = %q", ct)
	}
	batch := decodeJSONMap(t, lp.body)
	changes, _ := batch["changes"].([]any)
	if len(changes) != 1 || changes[0].(map[string]any)["id"] != "lp1" || batch["checkpoint"] == cp {
		t.Fatalf("long poll batch = %v", batch)
	}

	// Long poll timeout with no changes returns an empty batch.
	cp2 := batch["checkpoint"].(string)
	start := time.Now()
	r = e.do(t, http.MethodGet, "/sync/v1/scopes/s1/stream?mode=longpoll&since="+cp2+"&waitMs=60", e.token, nil, nil)
	if r.status != http.StatusOK {
		t.Fatalf("long poll timeout status=%d body=%s", r.status, r.body)
	}
	tb := decodeJSONMap(t, r.body)
	if len(tb["changes"].([]any)) != 0 || tb["resyncRequired"] != false {
		t.Fatalf("timeout batch = %v", tb)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("long poll timeout took too long: %s", time.Since(start))
	}
	// /longpoll alias works too.
	r = e.do(t, http.MethodGet, "/sync/v1/scopes/s1/longpoll?since="+cp2+"&waitMs=30", e.token, nil, nil)
	if r.status != http.StatusOK {
		t.Fatalf("longpoll alias = %d %s", r.status, r.body)
	}

	// Concurrent stream cap: second stream for same scope returns 503.
	e2 := newSyncTestEnv(t, func(c *SyncHTTPServerConfig) { c.MaxStreamsPerScope = 1 }, false)
	putOrderScope(t, e2, e2.token, "s1")
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, e2.baseURL+"/sync/v1/scopes/s1/stream?since=", nil)
	req.Header.Set("Authorization", "Bearer "+e2.token)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := e2.client.Do(req)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	defer func() { cancel(); resp.Body.Close() }()
	req2, _ := http.NewRequest(http.MethodGet, e2.baseURL+"/sync/v1/scopes/s1/stream?since=", nil)
	req2.Header.Set("Authorization", "Bearer "+e2.token)
	req2.Header.Set("Accept", "text/event-stream")
	resp2, err := e2.client.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	body2, _ := io.ReadAll(resp2.Body)
	if resp2.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body2), `"overloaded"`) {
		t.Fatalf("stream cap = %d %s", resp2.StatusCode, body2)
	}
	if resp2.Header.Get("Retry-After") == "" {
		t.Fatal("stream cap missing Retry-After")
	}
}

func shardEntryData(t *testing.T, id string, op edge.ChangeOp) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"op": op, "ns": "db.orders", "id": id,
		"doc": map[string]any{"_id": id, "status": "open"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func makeSliceSource(t *testing.T, shardID string, retained uint64, entries []shard.SyncEntry) shard.SyncSource {
	next := 0
	return shard.SyncSource{
		ShardID:      shardID,
		RetainedFrom: retained,
		Next: func() (shard.SyncEntry, error) {
			if next >= len(entries) {
				return shard.SyncEntry{}, io.EOF
			}
			e := entries[next]
			next++
			return e, nil
		},
	}
}

func TestSyncHTTPShardedScopeMergeAndStream(t *testing.T) {
	provider := ShardedSourceFunc(func(_ context.Context, _ string, _ edge.Scope) ([]shard.SyncSource, error) {
		a := makeSliceSource(t, "a", 1, []shard.SyncEntry{
			{ClusterTime: txn.ClusterTime{Time: 100}, ShardID: "a", Seq: 1, TxnID: "tx1", OpIndex: 0, Data: shardEntryData(t, "a1", edge.OpInsert)},
			{ClusterTime: txn.ClusterTime{Time: 100}, ShardID: "a", Seq: 2, TxnID: "tx1", OpIndex: 1, Data: shardEntryData(t, "a2", edge.OpUpdate)},
			{ClusterTime: txn.ClusterTime{Time: 300}, ShardID: "a", Seq: 3, OpIndex: 0, Data: shardEntryData(t, "a3", edge.OpInsert)},
		})
		b := makeSliceSource(t, "b", 1, []shard.SyncEntry{
			{ClusterTime: txn.ClusterTime{Time: 100}, ShardID: "b", Seq: 1, TxnID: "tx1", OpIndex: 2, Data: shardEntryData(t, "b1", edge.OpInsert)},
			{ClusterTime: txn.ClusterTime{Time: 200}, ShardID: "b", Seq: 2, OpIndex: 0, Data: shardEntryData(t, "b2", edge.OpDelete)},
		})
		return []shard.SyncSource{a, b}, nil
	})
	e := newSyncTestEnv(t, func(c *SyncHTTPServerConfig) { c.ShardSources = provider }, false)
	putOrderScope(t, e, e.token, "sh")

	// Sharded pull merges sources in (ClusterTime, ShardID, opIndex) order with
	// cross-shard transaction entries contiguous and seq strictly increasing.
	r := e.do(t, http.MethodPost, "/sync/v1/scopes/sh/pull", e.token, map[string]any{
		"since": "", "sharded": true, "limit": 100, "maxBytes": 65536,
	}, nil)
	if r.status != http.StatusOK {
		t.Fatalf("sharded pull = %d %s", r.status, r.body)
	}
	batch := decodeJSONMap(t, r.body)
	if batch["resyncRequired"] != false {
		t.Fatalf("sharded pull resync = %v", batch)
	}
	changesAny, _ := batch["changes"].([]any)
	if len(changesAny) != 5 {
		t.Fatalf("sharded changes = %d want 5 (%s)", len(changesAny), r.body)
	}
	var ids []string
	var seqs []uint64
	var txnKeys []string
	for i, ca := range changesAny {
		ch := ca.(map[string]any)
		ids = append(ids, ch["id"].(string))
		n, err := strconv.ParseUint(ch["seq"].(string), 10, 64)
		if err != nil {
			t.Fatalf("sharded seq = %v", ch["seq"])
		}
		seqs = append(seqs, n)
		if i > 0 && n != seqs[i-1]+1 {
			t.Fatalf("sharded seq not contiguous: %v", seqs)
		}
		tid, _ := ch["txnId"].(string)
		txnKeys = append(txnKeys, tid)
		if i < 3 && tid != "tx1" {
			t.Fatalf("change %d txnId = %q want tx1", i, tid)
		}
		if i >= 3 && tid != "" {
			t.Fatalf("change %d unexpected txnId %q", i, tid)
		}
	}
	wantIDs := []string{"a1", "a2", "b1", "b2", "a3"}
	for i := range wantIDs {
		if ids[i] != wantIDs[i] {
			t.Fatalf("sharded order ids = %v want %v", ids, wantIDs)
		}
	}
	if b2 := changesAny[3].(map[string]any); b2["op"] != "delete" {
		t.Fatalf("b2 op = %v", b2["op"])
	}
	cp := batch["checkpoint"].(string)
	if cp == "" {
		t.Fatal("sharded checkpoint missing")
	}
	// Second pull at the checkpoint is empty (no duplicate entries).
	r = e.do(t, http.MethodPost, "/sync/v1/scopes/sh/pull", e.token, map[string]any{
		"since": cp, "sharded": true,
	}, nil)
	b2 := decodeJSONMap(t, r.body)
	if len(b2["changes"].([]any)) != 0 {
		t.Fatalf("second sharded pull changes = %v", b2)
	}

	// Retained gap -> resync tombstone_gap.
	gapProvider := ShardedSourceFunc(func(_ context.Context, _ string, _ edge.Scope) ([]shard.SyncSource, error) {
		a := makeSliceSource(t, "a", 10, []shard.SyncEntry{
			{ClusterTime: txn.ClusterTime{Time: 500}, ShardID: "a", Seq: 10, Data: shardEntryData(t, "z1", edge.OpInsert)},
		})
		return []shard.SyncSource{a}, nil
	})
	eg := newSyncTestEnv(t, func(c *SyncHTTPServerConfig) { c.ShardSources = gapProvider }, false)
	def := putOrderScope(t, eg, eg.token, "sh")
	hash := def["scopeHash"].(string)
	gapToken := encodeShardedToken(shardedCheckpointToken{
		V: 1, ScopeHash: hash,
		Checkpoint: shard.SyncCheckpoint{Watermark: txn.ClusterTime{Time: 100}, Sequences: map[string]uint64{"a": 1}},
	})
	r = eg.do(t, http.MethodPost, "/sync/v1/scopes/sh/pull", eg.token, map[string]any{"since": gapToken, "sharded": true}, nil)
	if r.status != http.StatusOK {
		t.Fatalf("gap pull status = %d %s", r.status, r.body)
	}
	gb := decodeJSONMap(t, r.body)
	if gb["resyncRequired"] != true || gb["resyncReason"] != "tombstone_gap" {
		t.Fatalf("gap resync = %v", gb)
	}

	// Sharded SSE stream emits the merged entries in order with contiguous seq.
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, e.baseURL+"/sync/v1/scopes/sh/stream?sharded=1&since=", nil)
	req.Header.Set("Authorization", "Bearer "+e.token)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := e.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("sharded stream status = %d", resp.StatusCode)
	}
	evs := readSSEUntil(t, resp, 5, 3*time.Second)
	var streamIDs []string
	var streamSeqs []uint64
	for _, ev := range evs {
		if ev.event != "change" {
			t.Fatalf("sharded stream event = %q", ev.event)
		}
		var payload map[string]any
		if err := json.Unmarshal([]byte(ev.data), &payload); err != nil {
			t.Fatal(err)
		}
		n, _ := strconv.ParseUint(ev.id, 10, 64)
		streamSeqs = append(streamSeqs, n)
		streamIDs = append(streamIDs, payload["id"].(string))
	}
	for i := 1; i < len(streamSeqs); i++ {
		if streamSeqs[i] != streamSeqs[i-1]+1 {
			t.Fatalf("sharded stream seq not contiguous: %v", streamSeqs)
		}
	}
	for i := range wantIDs {
		if streamIDs[i] != wantIDs[i] {
			t.Fatalf("sharded stream ids = %v want %v", streamIDs, wantIDs)
		}
	}
}

func TestSyncHTTPShardedDirectPull(t *testing.T) {
	provider := ShardedSourceFunc(func(_ context.Context, _ string, _ edge.Scope) ([]shard.SyncSource, error) {
		return []shard.SyncSource{makeSliceSource(t, "s1", 1, []shard.SyncEntry{
			{ClusterTime: txn.ClusterTime{Time: 1}, ShardID: "s1", Seq: 1, Data: shardEntryData(t, "d1", edge.OpInsert)},
			{ClusterTime: txn.ClusterTime{Time: 2}, ShardID: "s1", Seq: 2, Data: shardEntryData(t, "d2", edge.OpInsert)},
		})}, nil
	})
	e := newSyncTestEnv(t, func(c *SyncHTTPServerConfig) { c.ShardSources = provider }, false)
	scope := edge.Scope{ID: "direct", Collections: map[string]edge.ScopeCollection{"db.orders": {}}}
	batch, err := e.srv.ShardedPull(context.Background(), "client-a", scope, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Changes) != 2 || batch.Changes[0].ID != "d1" || batch.Changes[1].ID != "d2" {
		t.Fatalf("direct sharded pull = %+v", batch.Changes)
	}
	if batch.Changes[0].Seq != "1" || batch.Changes[1].Seq != "2" {
		t.Fatalf("direct seqs = %q %q", batch.Changes[0].Seq, batch.Changes[1].Seq)
	}
	if batch.Checkpoint == "" {
		t.Fatal("direct sharded checkpoint missing")
	}
	// Invalid checkpoint token triggers tombstone_gap resync.
	gap, err := e.srv.ShardedPull(context.Background(), "client-a", scope, "!!!not-base64!!!", 10)
	if err != nil {
		t.Fatal(err)
	}
	if !gap.ResyncRequired || gap.ResyncReason != "tombstone_gap" {
		t.Fatalf("invalid token result = %+v", gap)
	}
}

func TestDeriveSyncListenAddr(t *testing.T) {
	got, err := DeriveSyncListenAddr("127.0.0.1:27017")
	if err != nil || got != "127.0.0.1:27018" {
		t.Fatalf("default companion = %q err=%v", got, err)
	}
	got, err = DeriveSyncListenAddr("127.0.0.1:0")
	if err != nil || got != "127.0.0.1:0" {
		t.Fatalf("ephemeral companion = %q err=%v", got, err)
	}
	got, err = DeriveSyncListenAddr("127.0.0.1:28001")
	if err != nil || got != "127.0.0.1:28002" {
		t.Fatalf("explicit companion = %q err=%v", got, err)
	}
	got, err = DeriveSyncListenAddr("unix:/tmp/mkdocument.sock")
	if err != nil || got != "unix:/tmp/mkdocument.sock.sync" {
		t.Fatalf("unix companion = %q err=%v", got, err)
	}
}

func syncNodePOST(t *testing.T, client *http.Client, url, token string, body any) (int, []byte) {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(http.MethodPost, url, rdr)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if rdr != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, data
}

func syncNodeDo(t *testing.T, client *http.Client, method, url, token string, body any) (int, []byte) {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if rdr != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, data
}

func TestBootstrapSyncHTTPEndpoints(t *testing.T) {
	n := startTestNode(t, nil)
	defer stopTestNode(t, n)
	if n.SyncHTTP == nil || n.Sync == nil || n.Devices == nil || n.SyncAddr() == nil {
		t.Fatal("sync HTTP server was not wired into the running node")
	}
	base := "http://" + n.SyncAddr().String()
	client := &http.Client{Timeout: 5 * time.Second}

	status, body := syncNodePOST(t, client, base+"/sync/v1/handshake", "", map[string]any{
		"protocolVersion": 1, "clientId": "client-e2e",
	})
	if status != http.StatusUnauthorized {
		t.Fatalf("unauthenticated handshake status=%d body=%s", status, body)
	}

	token, err := n.Devices.Register(DeviceRegistration{
		DeviceID: "dev-e2e", ClientID: "client-e2e", Username: "alice", Roles: []string{"sync"},
	})
	if err != nil || token == "" {
		t.Fatalf("register device: token=%q err=%v", token, err)
	}

	status, body = syncNodePOST(t, client, base+"/sync/v1/handshake", token, map[string]any{
		"protocolVersion": 1, "clientId": "client-e2e", "appVersion": "e2e",
	})
	if status != http.StatusOK {
		t.Fatalf("handshake status=%d body=%s", status, body)
	}
	hs := decodeJSONMap(t, body)
	if hs["protocolVersion"] != float64(1) || hs["clusterId"] == "" {
		t.Fatalf("handshake response = %v", hs)
	}

	status, body = syncNodeDo(t, client, http.MethodPut, base+"/sync/v1/scopes/s1", token, map[string]any{
		"collections": map[string]any{"db.orders": map[string]any{}},
	})
	if status != http.StatusOK {
		t.Fatalf("put scope status=%d body=%s", status, body)
	}
	status, body = syncNodeDo(t, client, http.MethodGet, base+"/sync/v1/scopes", token, nil)
	if status != http.StatusOK {
		t.Fatalf("list scopes status=%d body=%s", status, body)
	}
	list := decodeJSONMap(t, body)
	scopes, _ := list["scopes"].([]any)
	if len(scopes) != 1 {
		t.Fatalf("list scopes = %v", list)
	}

	status, body = syncNodePOST(t, client, base+"/sync/v1/scopes/s1/push", token, map[string]any{
		"ops": []map[string]any{{
			"opId": "op-e2e-1", "op": "insert", "ns": "db.orders", "id": "o1",
			"doc": map[string]any{"_id": "o1", "status": "open"},
		}},
	})
	if status != http.StatusOK {
		t.Fatalf("push status=%d body=%s", status, body)
	}
	status, body = syncNodePOST(t, client, base+"/sync/v1/scopes/s1/bootstrap", token, map[string]any{
		"collections": []string{"db.orders"}, "pageSize": 10,
	})
	if status != http.StatusOK {
		t.Fatalf("bootstrap status=%d body=%s", status, body)
	}
	boot := decodeJSONMap(t, body)
	docs, _ := boot["docs"].([]any)
	if len(docs) != 1 {
		t.Fatalf("bootstrap docs = %v", boot)
	}

	if n.Metrics == nil {
		t.Fatal("node metrics registry missing")
	}
	if v := n.Metrics.CounterValue("mkdocument_sync_requests_total",
		core.Label{Key: "endpoint", Value: "handshake"}, core.Label{Key: "outcome", Value: "ok"}); v < 1 {
		t.Fatalf("wired handshake metric = %d", v)
	}
	if n.Audit == nil {
		t.Fatal("audit log missing")
	}
	entries, err := n.Audit.Search(security.AuditFilter{Principal: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, en := range entries {
		if strings.HasPrefix(en.Action, "sync.") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("sync audit entries missing: %+v", entries)
	}

	addr := n.SyncAddr().String()
	stopTestNode(t, n)
	if c, err := net.DialTimeout("tcp", addr, 150*time.Millisecond); err == nil {
		_ = c.Close()
		t.Fatal("sync HTTP listener still accepting after shutdown")
	}
}

func TestBootstrapSyncHTTPTLS(t *testing.T) {
	certPEM, keyPEM, err := security.GenerateSelfSignedCert("localhost", []string{"localhost"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	n := startTestNode(t, func(opts *Options) {
		opts.TLSCert = certPath
		opts.TLSKey = keyPath
	})
	defer stopTestNode(t, n)
	token, err := n.Devices.Register(DeviceRegistration{DeviceID: "dev-tls", ClientID: "client-tls", Username: "bob"})
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13},
		},
	}
	status, body := syncNodePOST(t, client, "https://"+n.SyncAddr().String()+"/sync/v1/handshake", token, map[string]any{
		"protocolVersion": 1, "clientId": "client-tls",
	})
	if status != http.StatusOK {
		t.Fatalf("TLS handshake status=%d body=%s", status, body)
	}
}

func TestBootstrapSyncHTTPPersistsAcrossRestart(t *testing.T) {
	opts := testNodeOptions(t)
	n, err := StartNode(opts)
	if err != nil {
		t.Fatalf("StartNode: %v", err)
	}
	token, err := n.Devices.Register(DeviceRegistration{
		DeviceID: "dev-restart", ClientID: "client-restart", Username: "carol",
	})
	if err != nil {
		stopTestNode(t, n)
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	base := "http://" + n.SyncAddr().String()
	status, body := syncNodeDo(t, client, http.MethodPut, base+"/sync/v1/scopes/s1", token, map[string]any{
		"collections": map[string]any{"db.orders": map[string]any{}},
	})
	if status != http.StatusOK {
		stopTestNode(t, n)
		t.Fatalf("put scope status=%d body=%s", status, body)
	}
	status, body = syncNodePOST(t, client, base+"/sync/v1/scopes/s1/push", token, map[string]any{
		"ops": []map[string]any{{
			"opId": "op-restart-1", "op": "insert", "ns": "db.orders", "id": "r1",
			"doc": map[string]any{"_id": "r1", "status": "open"},
		}},
	})
	if status != http.StatusOK {
		stopTestNode(t, n)
		t.Fatalf("push status=%d body=%s", status, body)
	}
	stopTestNode(t, n)

	opts.validated = true
	opts.Config.Listen = []string{"127.0.0.1:0"}
	n2, err := StartNode(opts)
	if err != nil {
		t.Fatalf("restart StartNode: %v", err)
	}
	defer stopTestNode(t, n2)
	base = "http://" + n2.SyncAddr().String()
	status, body = syncNodePOST(t, client, base+"/sync/v1/handshake", token, map[string]any{
		"protocolVersion": 1, "clientId": "client-restart",
	})
	if status != http.StatusOK {
		t.Fatalf("handshake after restart status=%d body=%s", status, body)
	}
	status, body = syncNodeDo(t, client, http.MethodGet, base+"/sync/v1/scopes", token, nil)
	if status != http.StatusOK {
		t.Fatalf("list scopes after restart status=%d body=%s", status, body)
	}
	list := decodeJSONMap(t, body)
	scopes, _ := list["scopes"].([]any)
	if len(scopes) != 1 {
		t.Fatalf("scopes after restart = %v", list)
	}
	status, body = syncNodePOST(t, client, base+"/sync/v1/scopes/s1/bootstrap", token, map[string]any{
		"collections": []string{"db.orders"}, "pageSize": 10,
	})
	if status != http.StatusOK {
		t.Fatalf("bootstrap after restart status=%d body=%s", status, body)
	}
	boot := decodeJSONMap(t, body)
	docs, _ := boot["docs"].([]any)
	if len(docs) != 1 {
		t.Fatalf("bootstrap docs after restart = %v", boot)
	}
}
