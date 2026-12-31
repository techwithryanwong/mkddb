package observe

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/protocol"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

// fakeAdminService implements AdminService for httptest coverage.
type fakeAdminService struct {
	UnimplementedAdminService

	mu sync.Mutex

	collections []CollectionInfo
	docs        []core.Document
	indexes     []core.Document
	aggregate   []core.Document
	explainDoc  core.Document
	statsDoc    core.Document
	clusterDoc  core.Document
	changeQueue []ChangesResult
	slowEntries []SlowQueryEntry
	audit       []security.AuditEntry
	verifyOK    bool
	users       []UserInfo
	devices     []DeviceInfo
	scopesDoc   core.Document
	recs        []Recommendation

	calls             []string
	lastService       security.Principal
	lastSkip          int64
	lastLimit         int64
	lastAction        string
	lastActionArgs    core.Document
	lastSince         string
	insertErr         error
	auditVerifyCalled bool
}

func newFakeAdminService() *fakeAdminService {
	svc := &fakeAdminService{
		collections: []CollectionInfo{
			{Database: "shop", Name: "orders"},
			{Database: "shop", Name: "users"},
			{Database: "shop", Name: "items"},
		},
		docs: []core.Document{
			{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 1}}, {Key: "name", Value: core.Value{Kind: core.KindString, Str: "a"}}},
			{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 2}}, {Key: "name", Value: core.Value{Kind: core.KindString, Str: "b"}}},
			{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 3}}, {Key: "name", Value: core.Value{Kind: core.KindString, Str: "c"}}},
			{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 4}}, {Key: "name", Value: core.Value{Kind: core.KindString, Str: "d"}}},
			{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 5}}, {Key: "name", Value: core.Value{Kind: core.KindString, Str: "e"}}},
		},
		indexes: []core.Document{
			{{Key: "name", Value: core.Value{Kind: core.KindString, Str: "_id_"}}},
			{{Key: "name", Value: core.Value{Kind: core.KindString, Str: "by_name"}}},
		},
		aggregate: []core.Document{
			{{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "x"}}, {Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: 2}}},
		},
		explainDoc: core.Document{
			{Key: "plan", Value: core.Value{Kind: core.KindString, Str: "COLLSCAN"}},
			{Key: "collection", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		},
		statsDoc: core.Document{
			{Key: "documents", Value: core.Value{Kind: core.KindInt64, Int64: 42}},
			{Key: "collections", Value: core.Value{Kind: core.KindInt32, Int32: 3}},
		},
		clusterDoc: core.Document{
			{Key: "mode", Value: core.Value{Kind: core.KindString, Str: "replicaSet"}},
			{Key: "healthy", Value: core.Value{Kind: core.KindBool, Bool: true}},
		},
		slowEntries: []SlowQueryEntry{
			{ShapeHash: 11, Namespace: "shop.orders", DurationMS: 120, RowsExamined: 10, RowsReturned: 2, PlanSummary: "COLLSCAN"},
			{ShapeHash: 22, Namespace: "shop.users", DurationMS: 50, RowsExamined: 5, RowsReturned: 1, PlanSummary: "IXSCAN"},
			{ShapeHash: 33, Namespace: "shop.items", DurationMS: 30, RowsExamined: 1, RowsReturned: 1, PlanSummary: "IXSCAN"},
		},
		audit: []security.AuditEntry{
			{Seq: 1, TSMs: 1000, Principal: "alice", SourceIP: "127.0.0.1", Action: "admin", Resource: "/api/v1/collections/orders/documents", Outcome: "success"},
			{Seq: 2, TSMs: 2000, Principal: "bob", SourceIP: "127.0.0.1", Action: "admin", Resource: "/api/v1/collections/users/documents", Outcome: "failure"},
		},
		verifyOK: true,
		users: []UserInfo{
			{ID: "admin/alice", Username: "alice", Source: "admin", Roles: []string{"root"}, AuthzEpoch: 3},
			{ID: "admin/bob", Username: "bob", Source: "admin", Roles: []string{"read"}, AuthzEpoch: 3},
			{ID: "admin/carol", Username: "carol", Source: "admin", Roles: []string{"readWrite"}, AuthzEpoch: 4},
		},
		devices: []DeviceInfo{
			{ID: "dev-1", Username: "alice", Source: "admin", Type: "api_key", Revoked: false},
			{ID: "dev-2", Username: "bob", Source: "admin", Type: "api_key", Revoked: true},
		},
		scopesDoc: core.Document{{Key: "active", Value: core.Value{Kind: core.KindInt32, Int32: 2}}},
		recs: []Recommendation{
			{Collection: "shop.orders", Action: "create_index", EstimatedImprovementPct: 60, Rationale: "COLLSCAN on status"},
		},
	}
	return svc
}

func (f *fakeAdminService) record(p security.Principal, call string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastService = p
	f.calls = append(f.calls, call)
}

func (f *fakeAdminService) callsSnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func (f *fakeAdminService) ListCollections(_ context.Context, p security.Principal, db string) ([]CollectionInfo, error) {
	f.record(p, "ListCollections:"+db)
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.collections
	if db != "" {
		out = nil
		for _, c := range f.collections {
			if c.Database == db {
				out = append(out, c)
			}
		}
	}
	return append([]CollectionInfo(nil), out...), nil
}

func (f *fakeAdminService) QueryDocuments(_ context.Context, p security.Principal, coll string, req DocumentQuery) ([]core.Document, error) {
	f.record(p, "QueryDocuments:"+coll)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastSkip, f.lastLimit = req.Skip, req.Limit
	start := int(req.Skip)
	if start > len(f.docs) {
		start = len(f.docs)
	}
	end := len(f.docs)
	if req.Limit > 0 && start+int(req.Limit) < end {
		end = start + int(req.Limit)
	}
	return append([]core.Document(nil), f.docs[start:end]...), nil
}

func (f *fakeAdminService) InsertDocuments(_ context.Context, p security.Principal, coll string, docs []core.Document) (InsertResult, error) {
	f.record(p, "InsertDocuments:"+coll)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.insertErr != nil {
		return InsertResult{}, f.insertErr
	}
	ids := make([]core.Value, len(docs))
	for i, d := range docs {
		if v, ok := adminDocGet(d, "_id"); ok {
			ids[i] = v
		} else {
			ids[i] = core.Value{Kind: core.KindInt32, Int32: int32(100 + i)}
		}
	}
	f.docs = append(f.docs, docs...)
	return InsertResult{InsertedIDs: ids}, nil
}

func (f *fakeAdminService) UpdateDocuments(_ context.Context, p security.Principal, coll string, req DocumentUpdate) (UpdateResult, error) {
	f.record(p, "UpdateDocuments:"+coll)
	res := UpdateResult{MatchedCount: 1, ModifiedCount: 1}
	if req.Upsert {
		id := core.Value{Kind: core.KindInt32, Int32: 99}
		res.UpsertedID = &id
	}
	return res, nil
}

func (f *fakeAdminService) DeleteDocuments(_ context.Context, p security.Principal, coll string, req DocumentDelete) (DeleteResult, error) {
	f.record(p, "DeleteDocuments:"+coll)
	return DeleteResult{DeletedCount: 1}, nil
}

func (f *fakeAdminService) ListIndexes(_ context.Context, p security.Principal, coll string) ([]core.Document, error) {
	f.record(p, "ListIndexes:"+coll)
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]core.Document(nil), f.indexes...), nil
}

func (f *fakeAdminService) CreateIndex(_ context.Context, p security.Principal, coll string, spec core.Document) (core.Document, error) {
	f.record(p, "CreateIndex:"+coll)
	return core.Document{{Key: "ok", Value: core.Value{Kind: core.KindBool, Bool: true}}}, nil
}

func (f *fakeAdminService) DropIndex(_ context.Context, p security.Principal, coll string, name string) error {
	f.record(p, "DropIndex:"+coll+":"+name)
	return nil
}

func (f *fakeAdminService) Aggregate(_ context.Context, p security.Principal, coll string, pipeline []core.Document) ([]core.Document, error) {
	f.record(p, "Aggregate:"+coll)
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]core.Document(nil), f.aggregate...), nil
}

func (f *fakeAdminService) Explain(_ context.Context, p security.Principal, coll string, req ExplainRequest) (core.Document, error) {
	f.record(p, "Explain:"+coll)
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.explainDoc.Clone(), nil
}

func (f *fakeAdminService) Stats(_ context.Context, p security.Principal) (core.Document, error) {
	f.record(p, "Stats")
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.statsDoc.Clone(), nil
}

func (f *fakeAdminService) ClusterStatus(_ context.Context, p security.Principal) (core.Document, error) {
	f.record(p, "ClusterStatus")
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.clusterDoc.Clone(), nil
}

func (f *fakeAdminService) ClusterAction(_ context.Context, p security.Principal, action string, args core.Document) (core.Document, error) {
	f.record(p, "ClusterAction:"+action)
	f.mu.Lock()
	f.lastAction, f.lastActionArgs = action, args.Clone()
	f.mu.Unlock()
	return core.Document{{Key: "action", Value: core.Value{Kind: core.KindString, Str: action}}}, nil
}

func (f *fakeAdminService) Changes(_ context.Context, p security.Principal, req ChangesRequest) (ChangesResult, error) {
	f.record(p, "Changes")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastSince = req.Since
	if len(f.changeQueue) == 0 {
		return ChangesResult{Done: true}, nil
	}
	res := f.changeQueue[0]
	f.changeQueue = f.changeQueue[1:]
	return res, nil
}

func (f *fakeAdminService) Backup(_ context.Context, p security.Principal, opts core.Document) (core.Document, error) {
	f.record(p, "Backup")
	return core.Document{{Key: "status", Value: core.Value{Kind: core.KindString, Str: "completed"}}}, nil
}

func (f *fakeAdminService) Restore(_ context.Context, p security.Principal, opts core.Document) (core.Document, error) {
	f.record(p, "Restore")
	return core.Document{{Key: "status", Value: core.Value{Kind: core.KindString, Str: "completed"}}}, nil
}

func (f *fakeAdminService) Advisor(_ context.Context, p security.Principal) ([]Recommendation, error) {
	f.record(p, "Advisor")
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Recommendation(nil), f.recs...), nil
}

func (f *fakeAdminService) ApplyAdvisor(_ context.Context, p security.Principal, req AdvisorApplyRequest) (core.Document, error) {
	f.record(p, "ApplyAdvisor:"+req.Collection)
	return core.Document{{Key: "ok", Value: core.Value{Kind: core.KindBool, Bool: true}}}, nil
}

func (f *fakeAdminService) Profile(_ context.Context, p security.Principal, req ProfileRequest) ([]SlowQueryEntry, error) {
	f.record(p, "Profile")
	f.mu.Lock()
	defer f.mu.Unlock()
	out := append([]SlowQueryEntry(nil), f.slowEntries...)
	if req.Filter != "" {
		filtered := out[:0]
		for _, e := range out {
			if e.Namespace == req.Filter {
				filtered = append(filtered, e)
			}
		}
		out = filtered
	}
	return out, nil
}

func (f *fakeAdminService) AuditSearch(_ context.Context, p security.Principal, filter security.AuditFilter) ([]security.AuditEntry, error) {
	f.record(p, "AuditSearch")
	f.mu.Lock()
	defer f.mu.Unlock()
	out := []security.AuditEntry{}
	for _, e := range f.audit {
		if filter.Principal != "" && e.Principal != filter.Principal {
			continue
		}
		if filter.Action != "" && e.Action != filter.Action {
			continue
		}
		if filter.Outcome != "" && e.Outcome != filter.Outcome {
			continue
		}
		out = append(out, e)
	}
	return out, nil
}

func (f *fakeAdminService) AuditVerify(_ context.Context, p security.Principal) (bool, error) {
	f.record(p, "AuditVerify")
	f.mu.Lock()
	f.auditVerifyCalled = true
	f.mu.Unlock()
	return f.verifyOK, nil
}

func (f *fakeAdminService) ListUsers(_ context.Context, p security.Principal) ([]UserInfo, error) {
	f.record(p, "ListUsers")
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]UserInfo(nil), f.users...), nil
}

func (f *fakeAdminService) CreateUser(_ context.Context, p security.Principal, req CreateUserRequest) (UserInfo, error) {
	f.record(p, "CreateUser:"+req.Username)
	return UserInfo{ID: req.Source + "/" + req.Username, Username: req.Username, Source: req.Source, Roles: req.Roles, AuthzEpoch: 5}, nil
}

func (f *fakeAdminService) ListDevices(_ context.Context, p security.Principal) ([]DeviceInfo, error) {
	f.record(p, "ListDevices")
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]DeviceInfo(nil), f.devices...), nil
}

func (f *fakeAdminService) RevokeDevice(_ context.Context, p security.Principal, id string) (core.Document, error) {
	f.record(p, "RevokeDevice:"+id)
	return core.Document{{Key: "deviceId", Value: core.Value{Kind: core.KindString, Str: id}}}, nil
}

func (f *fakeAdminService) SyncScopes(_ context.Context, p security.Principal) (core.Document, error) {
	f.record(p, "SyncScopes")
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.scopesDoc.Clone(), nil
}

// --- test fixtures ---

func adminTestAuth() AuthFuncs {
	admin := security.Principal{Name: "alice", Roles: []string{"root"}}
	reader := security.Principal{Name: "bob", Roles: []string{"read"}}
	denied := core.Newf(core.KindValidation, "invalid credentials")
	return AuthFuncs{
		Bearer: func(_ context.Context, token string, _ *http.Request) (security.Principal, error) {
			switch token {
			case "admin-token":
				return admin, nil
			case "read-token":
				return reader, nil
			}
			return security.Principal{}, denied
		},
		Session: func(_ context.Context, token string, _ *http.Request) (security.Principal, error) {
			if token == "sess-token" {
				return admin, nil
			}
			return security.Principal{}, denied
		},
		LoginFn: func(_ context.Context, username, password string, _ *http.Request) (string, security.Principal, error) {
			if username == "alice" && password == "secret" {
				return "sess-token", admin, nil
			}
			return "", security.Principal{}, denied
		},
		LogoutFn: func(_ context.Context, token string, _ *http.Request) error {
			if token == "sess-token" {
				return nil
			}
			return denied
		},
	}
}

type adminTestEnv struct {
	server *AdminServer
	svc    *fakeAdminService
	audit  *security.AuditLog
	cfg    AdminConfig
}

func newAdminTestEnv(t *testing.T, mutate func(*AdminConfig)) *adminTestEnv {
	t.Helper()
	svc := newFakeAdminService()
	audit := security.NewMemoryAuditLog()
	cfg := AdminConfig{
		Service:               svc,
		Auth:                  adminTestAuth(),
		Authorizer:            RoleRegistryAuthorizer(security.NewRoleRegistry()),
		Audit:                 audit,
		AllowInsecureRemote:   true,
		RequireCSRFForCookies: true,
		ChangePollInterval:    5 * time.Millisecond,
		HeartbeatInterval:     20 * time.Millisecond,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	srv := NewAdminServer(cfg)
	return &adminTestEnv{server: srv, svc: svc, audit: audit, cfg: cfg}
}

func adminRequest(t *testing.T, srv http.Handler, method, target, token string, body string) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, reader)
	req.RemoteAddr = "127.0.0.1:12345"
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

func decodeJSONBody(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatalf("response is not JSON (status %d): %v\n%s", rec.Code, err, rec.Body.String())
	}
	return m
}

func errorCodeShape(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	m := decodeJSONBody(t, rec)
	errObj, ok := m["error"].(map[string]any)
	if !ok {
		t.Fatalf("missing error object: %s", rec.Body.String())
	}
	if msg, _ := errObj["message"].(string); msg == "" {
		t.Fatalf("missing error.message: %s", rec.Body.String())
	}
	code, _ := errObj["code"].(string)
	if code == "" {
		t.Fatalf("missing error.code: %s", rec.Body.String())
	}
	return code
}

// --- tests ---

func TestAdminAuthErrorShapeAndCollections(t *testing.T) {
	env := newAdminTestEnv(t, nil)
	h := env.server.Handler()

	rec := adminRequest(t, h, http.MethodGet, "/api/v1/collections", "", "")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d", rec.Code)
	}
	if code := errorCodeShape(t, rec); code != "unauthorized" {
		t.Fatalf("error code = %q", code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content type = %q", ct)
	}

	rec = adminRequest(t, h, http.MethodGet, "/api/v1/collections", "bogus", "")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("invalid token status = %d", rec.Code)
	}
	errorCodeShape(t, rec)

	rec = adminRequest(t, h, http.MethodGet, "/api/v1/collections", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("collections status = %d body=%s", rec.Code, rec.Body.String())
	}
	body := decodeJSONBody(t, rec)
	cols, _ := body["collections"].([]any)
	if len(cols) != 3 {
		t.Fatalf("collections len = %d", len(cols))
	}
	first := cols[0].(map[string]any)
	if first["name"] != "orders" {
		t.Fatalf("first collection = %v", first)
	}
	if _, ok := body["nextCursor"]; !ok {
		t.Fatalf("missing nextCursor: %v", body)
	}
	env.svc.mu.Lock()
	gotPrincipal := env.svc.lastService.Name
	env.svc.mu.Unlock()
	if gotPrincipal != "alice" {
		t.Fatalf("service principal = %q", gotPrincipal)
	}

	// Unknown route yields JSON error shape.
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/nope", "admin-token", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown route status = %d", rec.Code)
	}
	if code := errorCodeShape(t, rec); code != "not_found" {
		t.Fatalf("unknown route code = %q", code)
	}

	// Invalid bearer header form.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/collections", nil)
	req.RemoteAddr = "127.0.0.1:1"
	req.Header.Set("Authorization", "Basic abc")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("bad auth scheme status = %d", rr.Code)
	}
}

func TestAdminRBACDeniesWritesForReader(t *testing.T) {
	env := newAdminTestEnv(t, nil)
	h := env.server.Handler()

	// read role can read documents.
	rec := adminRequest(t, h, http.MethodGet, "/api/v1/collections/orders/documents?limit=2", "read-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("reader GET status = %d body=%s", rec.Code, rec.Body.String())
	}
	// But cannot insert.
	rec = adminRequest(t, h, http.MethodPost, "/api/v1/collections/orders/documents", "read-token", `{"documents":[{"_id":10}]}`)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("reader POST status = %d body=%s", rec.Code, rec.Body.String())
	}
	if code := errorCodeShape(t, rec); code != "forbidden" {
		t.Fatalf("error code = %q", code)
	}
	// Admin-only endpoints forbidden for reader.
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/users", "read-token", "")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("reader users status = %d", rec.Code)
	}
}

func TestAdminDocumentPagination(t *testing.T) {
	env := newAdminTestEnv(t, nil)
	h := env.server.Handler()

	rec := adminRequest(t, h, http.MethodGet, "/api/v1/collections/orders/documents?limit=2", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("page1 status = %d body=%s", rec.Code, rec.Body.String())
	}
	body := decodeJSONBody(t, rec)
	docs := body["documents"].([]any)
	if len(docs) != 2 {
		t.Fatalf("page1 docs = %d", len(docs))
	}
	next, ok := body["nextCursor"].(string)
	if !ok || next == "" {
		t.Fatalf("page1 nextCursor = %v", body["nextCursor"])
	}
	env.svc.mu.Lock()
	firstSkip, firstLimit := env.svc.lastSkip, env.svc.lastLimit
	env.svc.mu.Unlock()
	if firstSkip != 0 || firstLimit != 3 {
		t.Fatalf("first request skip/limit = %d/%d", firstSkip, firstLimit)
	}

	rec = adminRequest(t, h, http.MethodGet, "/api/v1/collections/orders/documents?limit=2&cursor="+url.QueryEscape(next), "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("page2 status = %d body=%s", rec.Code, rec.Body.String())
	}
	body = decodeJSONBody(t, rec)
	docs = body["documents"].([]any)
	if len(docs) != 2 {
		t.Fatalf("page2 docs = %d", len(docs))
	}
	next2, _ := body["nextCursor"].(string)
	if next2 == "" {
		t.Fatalf("page2 missing nextCursor")
	}
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/collections/orders/documents?limit=2&cursor="+url.QueryEscape(next2), "admin-token", "")
	body = decodeJSONBody(t, rec)
	if len(body["documents"].([]any)) != 1 {
		t.Fatalf("page3 docs = %v", body["documents"])
	}
	if body["nextCursor"] != nil {
		t.Fatalf("page3 nextCursor = %v", body["nextCursor"])
	}

	// Pagination also works via POST action=_query.
	rec = adminRequest(t, h, http.MethodPost, "/api/v1/collections/orders/documents", "admin-token",
		`{"action":"_query","filter":{"name":"a"},"limit":2,"cursor":""}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("query action status = %d body=%s", rec.Code, rec.Body.String())
	}
	qb := decodeJSONBody(t, rec)
	if len(qb["documents"].([]any)) != 2 || qb["nextCursor"] == nil {
		t.Fatalf("query action page = %v", qb)
	}

	// Invalid limit/cursor error shapes.
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/collections/orders/documents?limit=abc", "admin-token", "")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad limit status = %d", rec.Code)
	}
	errorCodeShape(t, rec)
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/collections/orders/documents?cursor=!!!", "admin-token", "")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad cursor status = %d", rec.Code)
	}
}

func TestAdminDocumentMutationsAndAudit(t *testing.T) {
	env := newAdminTestEnv(t, nil)
	h := env.server.Handler()

	rec := adminRequest(t, h, http.MethodPost, "/api/v1/collections/orders/documents", "admin-token",
		`{"documents":[{"_id":1,"name":"a"},{"_id":2,"name":"b"}]}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("insert status = %d body=%s", rec.Code, rec.Body.String())
	}
	body := decodeJSONBody(t, rec)
	if body["inserted"].(float64) != 2 {
		t.Fatalf("inserted = %v", body["inserted"])
	}
	ids := body["insertedIds"].([]any)
	if len(ids) != 2 || ids[0].(float64) != 1 || ids[1].(float64) != 2 {
		t.Fatalf("insertedIds = %v", ids)
	}

	rec = adminRequest(t, h, http.MethodPost, "/api/v1/collections/orders/documents", "admin-token", `{"name":"bare"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("bare insert status = %d body=%s", rec.Code, rec.Body.String())
	}

	rec = adminRequest(t, h, http.MethodPost, "/api/v1/collections/orders/documents", "admin-token",
		`{"action":"_update","filter":{"_id":1},"update":{"$set":{"name":"z"}},"upsert":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("update status = %d body=%s", rec.Code, rec.Body.String())
	}
	ub := decodeJSONBody(t, rec)
	if ub["matchedCount"].(float64) != 1 || ub["modifiedCount"].(float64) != 1 || ub["upsertedId"].(float64) != 99 {
		t.Fatalf("update body = %v", ub)
	}

	rec = adminRequest(t, h, http.MethodPost, "/api/v1/collections/orders/documents", "admin-token",
		`{"action":"_delete","filter":{"_id":1}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("delete status = %d body=%s", rec.Code, rec.Body.String())
	}
	if decodeJSONBody(t, rec)["deletedCount"].(float64) != 1 {
		t.Fatalf("delete body = %s", rec.Body.String())
	}

	// Unknown and malformed actions.
	rec = adminRequest(t, h, http.MethodPost, "/api/v1/collections/orders/documents", "admin-token", `{"action":"explode"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown action status = %d", rec.Code)
	}
	rec = adminRequest(t, h, http.MethodPost, "/api/v1/collections/orders/documents", "admin-token", `{"action":"_update","filter":{},"update":null}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("null update status = %d body=%s", rec.Code, rec.Body.String())
	}
	rec = adminRequest(t, h, http.MethodPost, "/api/v1/collections/orders/documents", "admin-token", `{"documents":[]}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("empty insert status = %d", rec.Code)
	}
	rec = adminRequest(t, h, http.MethodPost, "/api/v1/collections/orders/documents", "admin-token", `{not json`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("malformed JSON status = %d", rec.Code)
	}

	// Service failure produces mapped error and a failure audit entry.
	env.svc.mu.Lock()
	env.svc.insertErr = core.Newf(core.KindDuplicateKey, "duplicate _id")
	env.svc.mu.Unlock()
	rec = adminRequest(t, h, http.MethodPost, "/api/v1/collections/orders/documents", "admin-token", `{"documents":[{"_id":1}]}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("duplicate status = %d body=%s", rec.Code, rec.Body.String())
	}
	if code := errorCodeShape(t, rec); code != "duplicate_key" {
		t.Fatalf("duplicate code = %q", code)
	}

	// Every mutating call is audited and no document payload is stored.
	entries, err := env.audit.Search(security.AuditFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) < 6 {
		t.Fatalf("expected audited mutations, got %d", len(entries))
	}
	var successes, failures int
	for _, e := range entries {
		if e.Action != "admin" {
			t.Fatalf("audit action = %q", e.Action)
		}
		if strings.Contains(fmt.Sprint(e.Details), "name") && strings.Contains(fmt.Sprint(e.Details), "bare") {
			t.Fatalf("audit details leaked document payload: %v", e.Details)
		}
		switch e.Outcome {
		case "success":
			successes++
		case "failure":
			failures++
		}
	}
	if successes == 0 || failures == 0 {
		t.Fatalf("audit outcomes successes=%d failures=%d", successes, failures)
	}
}

func TestAdminCookieSessionCSRF(t *testing.T) {
	env := newAdminTestEnv(t, nil)
	srv := httptest.NewTLSServer(env.server.Handler())
	defer srv.Close()
	client := srv.Client()
	jar := &cookieJar{}
	client.Jar = jar

	// Login sets HttpOnly; Secure; SameSite=Strict session cookie and CSRF token.
	loginResp, err := client.Post(srv.URL+"/api/v1/session", "application/json", strings.NewReader(`{"username":"alice","password":"secret"}`))
	if err != nil {
		t.Fatal(err)
	}
	loginBody, _ := io.ReadAll(loginResp.Body)
	loginResp.Body.Close()
	if loginResp.StatusCode != http.StatusOK {
		t.Fatalf("login status = %d body=%s", loginResp.StatusCode, loginBody)
	}
	var loginJSON map[string]any
	if err := json.Unmarshal(loginBody, &loginJSON); err != nil {
		t.Fatal(err)
	}
	csrfToken, _ := loginJSON["csrfToken"].(string)
	if csrfToken == "" {
		t.Fatalf("login response missing csrfToken: %s", loginBody)
	}
	var sessionCookie, csrfCookie *http.Cookie
	for _, c := range loginResp.Cookies() {
		switch c.Name {
		case "mkdocument_admin_session":
			sessionCookie = c
		case "mkdocument_admin_csrf":
			csrfCookie = c
		}
	}
	if sessionCookie == nil || csrfCookie == nil {
		t.Fatalf("missing auth cookies: %v", loginResp.Header.Values("Set-Cookie"))
	}
	if !sessionCookie.HttpOnly || !sessionCookie.Secure || sessionCookie.SameSite != http.SameSiteStrictMode {
		t.Fatalf("session cookie flags = %+v", sessionCookie)
	}
	if !csrfCookie.Secure || csrfCookie.SameSite != http.SameSiteStrictMode {
		t.Fatalf("csrf cookie flags = %+v", csrfCookie)
	}

	// Cookie auth permits reads.
	resp, err := client.Get(srv.URL + "/api/v1/collections")
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("cookie GET status = %d", resp.StatusCode)
	}

	// Cookie-authenticated mutation without CSRF header is rejected.
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/collections/orders/documents", strings.NewReader(`{"documents":[{"_id":1}]}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("cookie POST without CSRF status = %d", resp.StatusCode)
	}

	// With the matching double-submit token the mutation is accepted.
	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/api/v1/collections/orders/documents", strings.NewReader(`{"documents":[{"_id":2}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-CSRF-Token", csrfToken)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("cookie POST with CSRF status = %d body=%s", resp.StatusCode, body)
	}

	// Wrong CSRF token is rejected.
	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/api/v1/collections/orders/documents", strings.NewReader(`{"documents":[{"_id":3}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-CSRF-Token", "wrong-token")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("wrong CSRF status = %d", resp.StatusCode)
	}

	// Bearer-authenticated mutations do not require CSRF.
	rec := adminRequest(t, env.server.Handler(), http.MethodPost, "/api/v1/collections/orders/documents", "admin-token", `{"documents":[{"_id":4}]}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("bearer POST status = %d body=%s", rec.Code, rec.Body.String())
	}

	// Logout clears cookies (with CSRF for cookie-auth delete).
	req, _ = http.NewRequest(http.MethodDelete, srv.URL+"/api/v1/session", nil)
	req.Header.Set("X-CSRF-Token", csrfToken)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("logout status = %d", resp.StatusCode)
	}
	var cleared int
	for _, c := range resp.Cookies() {
		if c.MaxAge < 0 {
			cleared++
		}
	}
	if cleared < 2 {
		t.Fatalf("logout did not clear cookies: %v", resp.Header.Values("Set-Cookie"))
	}

	// Bad credentials.
	resp, err = client.Post(srv.URL+"/api/v1/session", "application/json", strings.NewReader(`{"username":"alice","password":"nope"}`))
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("bad login status = %d", resp.StatusCode)
	}
}

// minimal cookie jar implementing net/http CookieJar for tests.
type cookieJar struct {
	mu      sync.Mutex
	cookies []*http.Cookie
}

func (j *cookieJar) SetCookies(_ *url.URL, cookies []*http.Cookie) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, c := range cookies {
		if c.MaxAge < 0 {
			kept := j.cookies[:0]
			for _, old := range j.cookies {
				if old.Name != c.Name {
					kept = append(kept, old)
				}
			}
			j.cookies = kept
			continue
		}
		replaced := false
		for i, old := range j.cookies {
			if old.Name == c.Name {
				j.cookies[i] = c
				replaced = true
				break
			}
		}
		if !replaced {
			j.cookies = append(j.cookies, c)
		}
	}
}

func (j *cookieJar) Cookies(u *url.URL) []*http.Cookie {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := make([]*http.Cookie, 0, len(j.cookies))
	for _, c := range j.cookies {
		if c.Secure && u.Scheme != "https" {
			continue
		}
		out = append(out, c)
	}
	return out
}

func TestAdminIndexesAggregateExplainStatsMetrics(t *testing.T) {
	metrics := NewMetricsRegistry()
	metrics.RegisterCounter("mkdocument_test_ops_total", "test operations", "kind")
	metrics.CounterAdd("mkdocument_test_ops_total", []core.Label{{Key: "kind", Value: "find"}}, 5)
	env := newAdminTestEnv(t, func(cfg *AdminConfig) { cfg.Metrics = metrics })
	h := env.server.Handler()

	rec := adminRequest(t, h, http.MethodGet, "/api/v1/collections/orders/indexes", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("list indexes status = %d body=%s", rec.Code, rec.Body.String())
	}
	idxs := decodeJSONBody(t, rec)["indexes"].([]any)
	if len(idxs) != 2 {
		t.Fatalf("indexes = %v", idxs)
	}

	rec = adminRequest(t, h, http.MethodPost, "/api/v1/collections/orders/indexes", "admin-token", `{"name":"by_status","key":{"status":1}}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create index status = %d body=%s", rec.Code, rec.Body.String())
	}
	if decodeJSONBody(t, rec)["name"] != "by_status" {
		t.Fatalf("create index body = %s", rec.Body.String())
	}

	rec = adminRequest(t, h, http.MethodDelete, "/api/v1/collections/orders/indexes?name=by_status", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("drop index status = %d body=%s", rec.Code, rec.Body.String())
	}
	if decodeJSONBody(t, rec)["dropped"] != "by_status" {
		t.Fatalf("drop index body = %s", rec.Body.String())
	}

	rec = adminRequest(t, h, http.MethodPost, "/api/v1/collections/orders/aggregate", "admin-token", `{"pipeline":[{"$match":{}},{"$group":{"_id":"$x","n":{"$sum":1}}}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("aggregate status = %d body=%s", rec.Code, rec.Body.String())
	}
	ab := decodeJSONBody(t, rec)
	if len(ab["documents"].([]any)) != 1 {
		t.Fatalf("aggregate body = %s", rec.Body.String())
	}
	rec = adminRequest(t, h, http.MethodPost, "/api/v1/collections/orders/aggregate", "admin-token", `{"pipeline":"bad"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad aggregate status = %d", rec.Code)
	}

	rec = adminRequest(t, h, http.MethodPost, "/api/v1/collections/orders/explain", "admin-token", `{"filter":{"name":"a"}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("explain status = %d body=%s", rec.Code, rec.Body.String())
	}
	eb := decodeJSONBody(t, rec)
	if eb["explain"] == nil {
		t.Fatalf("explain body = %s", rec.Body.String())
	}

	rec = adminRequest(t, h, http.MethodGet, "/api/v1/stats", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("stats status = %d", rec.Code)
	}
	sb := decodeJSONBody(t, rec)
	if sb["documents"].(float64) != 42 {
		t.Fatalf("stats documents = %v", sb["documents"])
	}
	metricsMap, ok := sb["metrics"].(map[string]any)
	if !ok || metricsMap["mkdocument_test_ops_total"] == nil {
		t.Fatalf("stats metrics = %v", sb["metrics"])
	}

	rec = adminRequest(t, h, http.MethodGet, "/api/v1/metrics", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d", rec.Code)
	}
	mtext := rec.Body.String()
	if !strings.Contains(mtext, "# TYPE mkdocument_test_ops_total counter") || !strings.Contains(mtext, "mkdocument_test_ops_total") {
		t.Fatalf("metrics exposition = %s", mtext)
	}
	if !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/plain") {
		t.Fatalf("metrics content-type = %q", rec.Header().Get("Content-Type"))
	}
}

func TestAdminClusterBackupAdvisorProfileAuditUsersDevicesScopes(t *testing.T) {
	env := newAdminTestEnv(t, nil)
	h := env.server.Handler()

	rec := adminRequest(t, h, http.MethodGet, "/api/v1/cluster", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("cluster status = %d body=%s", rec.Code, rec.Body.String())
	}
	if decodeJSONBody(t, rec)["cluster"] == nil {
		t.Fatalf("cluster body = %s", rec.Body.String())
	}

	rec = adminRequest(t, h, http.MethodPost, "/api/v1/cluster/stepdown", "admin-token", `{"seconds":10}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("cluster action status = %d body=%s", rec.Code, rec.Body.String())
	}
	env.svc.mu.Lock()
	if env.svc.lastAction != "stepdown" {
		t.Fatalf("cluster action forwarded = %q", env.svc.lastAction)
	}
	env.svc.mu.Unlock()

	rec = adminRequest(t, h, http.MethodPost, "/api/v1/backup", "admin-token", `{"out":"/tmp/b"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("backup status = %d body=%s", rec.Code, rec.Body.String())
	}
	rec = adminRequest(t, h, http.MethodPost, "/api/v1/restore", "admin-token", `{"from":"/tmp/b"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("restore status = %d body=%s", rec.Code, rec.Body.String())
	}

	rec = adminRequest(t, h, http.MethodGet, "/api/v1/advisor", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("advisor status = %d body=%s", rec.Code, rec.Body.String())
	}
	recs := decodeJSONBody(t, rec)["recommendations"].([]any)
	if len(recs) != 1 || recs[0].(map[string]any)["collection"] != "shop.orders" {
		t.Fatalf("advisor recs = %v", recs)
	}
	rec = adminRequest(t, h, http.MethodPost, "/api/v1/advisor/apply", "admin-token", `{"collection":"shop.orders","spec":{"name":"by_status","key":{"status":1}}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("apply advisor status = %d body=%s", rec.Code, rec.Body.String())
	}

	// Profile pagination and filter.
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/profile?limit=1", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("profile status = %d body=%s", rec.Code, rec.Body.String())
	}
	pb := decodeJSONBody(t, rec)
	if len(pb["entries"].([]any)) != 1 || pb["nextCursor"] == nil {
		t.Fatalf("profile page1 = %s", rec.Body.String())
	}
	firstEntry := pb["entries"].([]any)[0].(map[string]any)
	if firstEntry["namespace"] != "shop.orders" || firstEntry["duration_ms"] == nil {
		t.Fatalf("profile entry = %v", firstEntry)
	}
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/profile?filter=shop.users", "admin-token", "")
	entries := decodeJSONBody(t, rec)["entries"].([]any)
	if len(entries) != 1 || entries[0].(map[string]any)["namespace"] != "shop.users" {
		t.Fatalf("profile filter = %v", entries)
	}

	// Audit search and verify.
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/audit?principal=alice&limit=1", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("audit status = %d body=%s", rec.Code, rec.Body.String())
	}
	ab := decodeJSONBody(t, rec)
	ae := ab["entries"].([]any)
	if len(ae) != 1 {
		t.Fatalf("audit entries = %v", ae)
	}
	entry := ae[0].(map[string]any)
	if entry["seq"].(float64) != 1 || entry["principal"] != "alice" || entry["source_ip"] != "127.0.0.1" {
		t.Fatalf("audit entry shape = %v", entry)
	}
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/audit?bad_filter=1&from_seq=notanumber", "admin-token", "")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad audit range status = %d", rec.Code)
	}

	rec = adminRequest(t, h, http.MethodPost, "/api/v1/audit/verify", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("audit verify status = %d body=%s", rec.Code, rec.Body.String())
	}
	if decodeJSONBody(t, rec)["valid"] != true {
		t.Fatalf("audit verify body = %s", rec.Body.String())
	}
	env.svc.mu.Lock()
	verifyCalled := env.svc.auditVerifyCalled
	env.svc.mu.Unlock()
	if !verifyCalled {
		t.Fatal("audit verify did not call service")
	}

	// Users pagination and creation.
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/users?limit=2", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("users status = %d body=%s", rec.Code, rec.Body.String())
	}
	ub := decodeJSONBody(t, rec)
	if len(ub["users"].([]any)) != 2 || ub["nextCursor"] == nil {
		t.Fatalf("users page = %s", rec.Body.String())
	}
	rec = adminRequest(t, h, http.MethodPost, "/api/v1/users", "admin-token", `{"username":"dave","password":"pw","roles":["readWrite"]}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create user status = %d body=%s", rec.Code, rec.Body.String())
	}
	if decodeJSONBody(t, rec)["user"].(map[string]any)["username"] != "dave" {
		t.Fatalf("create user body = %s", rec.Body.String())
	}
	rec = adminRequest(t, h, http.MethodPost, "/api/v1/users", "admin-token", `{"username":"dave"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("create user missing password status = %d", rec.Code)
	}

	// Devices and revocation.
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/devices", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("devices status = %d body=%s", rec.Code, rec.Body.String())
	}
	if len(decodeJSONBody(t, rec)["devices"].([]any)) != 2 {
		t.Fatalf("devices body = %s", rec.Body.String())
	}
	rec = adminRequest(t, h, http.MethodPost, "/api/v1/devices/dev-1/revoke", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("revoke device status = %d body=%s", rec.Code, rec.Body.String())
	}
	if decodeJSONBody(t, rec)["revoked"] != true {
		t.Fatalf("revoke body = %s", rec.Body.String())
	}

	// Sync scopes.
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/sync/scopes", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("sync scopes status = %d body=%s", rec.Code, rec.Body.String())
	}
	if decodeJSONBody(t, rec)["scopes"] == nil {
		t.Fatalf("sync scopes body = %s", rec.Body.String())
	}
}

func TestAdminChangesSSEAndWebSocket(t *testing.T) {
	env := newAdminTestEnv(t, nil)
	event := core.Document{
		{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "tok1"}},
		{Key: "operationType", Value: core.Value{Kind: core.KindString, Str: "insert"}},
		{Key: "doc", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 7}}}}},
	}
	resetQueue := func() {
		env.svc.mu.Lock()
		env.svc.changeQueue = []ChangesResult{
			{Events: []core.Document{event}, NextToken: "tok1", Done: false},
			{Events: nil, NextToken: "tok1", Done: true},
		}
		env.svc.mu.Unlock()
	}
	resetQueue()
	httpSrv := httptest.NewServer(env.server.Handler())
	defer httpSrv.Close()

	// SSE stream.
	req, _ := http.NewRequest(http.MethodGet, httpSrv.URL+"/api/v1/changes?since=0&collection=orders", nil)
	req.Header.Set("Authorization", "Bearer admin-token")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d body=%s", resp.StatusCode, body)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("SSE content type = %q", ct)
	}
	sse := string(body)
	if !strings.Contains(sse, "id: tok1\nevent: change\ndata: ") || !strings.Contains(sse, `"operationType":"insert"`) {
		t.Fatalf("SSE body = %s", sse)
	}
	env.svc.mu.Lock()
	firstSince := env.svc.lastSince
	env.svc.mu.Unlock()
	if firstSince != "tok1" {
		// lastSince reflects the final poll after resume from the event token.
		t.Fatalf("SSE resume since = %q, want tok1", firstSince)
	}

	// WebSocket upgrade handshake and event frame.
	resetQueue()
	u, _ := url.Parse(httpSrv.URL)
	conn, err := netDial("tcp", u.Host)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	wsReq := "GET /api/v1/changes?since=0 HTTP/1.1\r\n" +
		"Host: " + u.Host + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" +
		"Sec-WebSocket-Version: 13\r\n" +
		"Authorization: Bearer admin-token\r\n\r\n"
	if _, err := conn.Write([]byte(wsReq)); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(conn)
	statusLine, err := br.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(statusLine, "101") {
		t.Fatalf("websocket upgrade status line = %q", statusLine)
	}
	acceptSeen := false
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if line == "\r\n" {
			break
		}
		if strings.HasPrefix(strings.ToLower(line), "sec-websocket-accept:") {
			acceptSeen = true
		}
	}
	if !acceptSeen {
		t.Fatal("Sec-WebSocket-Accept header missing")
	}
	hdr := make([]byte, 2)
	if _, err := io.ReadFull(br, hdr); err != nil {
		t.Fatalf("read websocket frame header: %v", err)
	}
	if hdr[0]&0x80 == 0 || hdr[0]&0x0f != 0x1 {
		t.Fatalf("websocket frame opcode = %x", hdr[0])
	}
	n := int(hdr[1] & 0x7f)
	if n == 126 {
		ext := make([]byte, 2)
		if _, err := io.ReadFull(br, ext); err != nil {
			t.Fatal(err)
		}
		n = int(ext[0])<<8 | int(ext[1])
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(br, payload); err != nil {
		t.Fatalf("read websocket frame payload: %v", err)
	}
	if !strings.Contains(string(payload), `"operationType":"insert"`) {
		t.Fatalf("websocket event payload = %s", payload)
	}
}

func TestAdminCORSAndTLSPolicy(t *testing.T) {
	env := newAdminTestEnv(t, func(cfg *AdminConfig) {
		cfg.AllowedOrigins = []string{"https://admin.example"}
		cfg.AllowInsecureRemote = false
	})
	h := env.server.Handler()

	// Allowed origin preflight.
	req := httptest.NewRequest(http.MethodOptions, "/api/v1/collections", nil)
	req.RemoteAddr = "127.0.0.1:1"
	req.Header.Set("Origin", "https://admin.example")
	req.Header.Set("Access-Control-Request-Method", "GET")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("preflight status = %d", rec.Code)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://admin.example" {
		t.Fatalf("allow-origin = %q", got)
	}
	if !strings.Contains(rec.Header().Get("Access-Control-Allow-Headers"), "X-CSRF-Token") {
		t.Fatalf("allow-headers = %q", rec.Header().Get("Access-Control-Allow-Headers"))
	}

	// Disallowed origin preflight is refused and does not reflect CORS headers.
	req = httptest.NewRequest(http.MethodOptions, "/api/v1/collections", nil)
	req.RemoteAddr = "127.0.0.1:1"
	req.Header.Set("Origin", "https://evil.example")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("disallowed preflight status = %d", rec.Code)
	}
	if rec.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatal("disallowed origin reflected in CORS header")
	}

	// Non-loopback plaintext is rejected unless explicitly insecure.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/collections", nil)
	req.RemoteAddr = "203.0.113.9:5555"
	req.Header.Set("Authorization", "Bearer admin-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("remote plaintext status = %d body=%s", rec.Code, rec.Body.String())
	}
	if code := errorCodeShape(t, rec); code != "tls_required" {
		t.Fatalf("remote plaintext code = %q", code)
	}

	// Insecure remote allowed only with explicit config.
	env2 := newAdminTestEnv(t, func(cfg *AdminConfig) { cfg.AllowInsecureRemote = true })
	req = httptest.NewRequest(http.MethodGet, "/api/v1/collections", nil)
	req.RemoteAddr = "203.0.113.9:5555"
	req.Header.Set("Authorization", "Bearer admin-token")
	rec = httptest.NewRecorder()
	env2.server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("allowed insecure remote status = %d", rec.Code)
	}
}

func TestAdminRateLimit(t *testing.T) {
	limiter := security.NewRateLimiter()
	limiter.SetLimit("admin", security.RateLimit{OpsPerSec: 1, Burst: 1})
	fixed := time.Unix(1000, 0)
	env := newAdminTestEnv(t, func(cfg *AdminConfig) {
		cfg.RateLimiter = limiter
		cfg.Now = func() time.Time { return fixed }
	})
	h := env.server.Handler()
	rec := adminRequest(t, h, http.MethodGet, "/api/v1/collections", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("first request status = %d", rec.Code)
	}
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/collections", "admin-token", "")
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("429 missing Retry-After")
	}
	if code := errorCodeShape(t, rec); code != "rate_limited" {
		t.Fatalf("rate limit code = %q", code)
	}
	// Different principal has an independent bucket.
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/collections", "read-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("other principal status = %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestAdminPprofAuthAndSlowLogFallback(t *testing.T) {
	slow := NewSlowLog(SlowLogConfig{ThresholdMS: 1, Capacity: 8, Level: ProfilerAll, Now: func() time.Time { return time.Unix(100, 0) }})
	slow.Record(SlowQueryEntry{Namespace: "shop.orders", DurationMS: 50, RowsExamined: 10, RowsReturned: 2, PlanSummary: "COLLSCAN"})
	slow.Record(SlowQueryEntry{Namespace: "shop.users", DurationMS: 25, RowsExamined: 3, RowsReturned: 1, PlanSummary: "IXSCAN"})
	env := newAdminTestEnv(t, func(cfg *AdminConfig) {
		cfg.Service = nil
		cfg.SlowLog = slow
		cfg.EnablePprof = true
	})
	h := env.server.Handler()

	rec := adminRequest(t, h, http.MethodGet, "/debug/pprof/", "", "")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("pprof unauth status = %d", rec.Code)
	}
	errorCodeShape(t, rec)
	rec = adminRequest(t, h, http.MethodGet, "/debug/pprof/", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("pprof auth status = %d body=%s", rec.Code, rec.Body.String())
	}
	rec = adminRequest(t, h, http.MethodGet, "/debug/pprof/", "read-token", "")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("pprof reader status = %d", rec.Code)
	}

	// Profile falls back to the SlowLog when no service is configured.
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/profile?limit=1", "admin-token", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("profile fallback status = %d body=%s", rec.Code, rec.Body.String())
	}
	pb := decodeJSONBody(t, rec)
	entries := pb["entries"].([]any)
	if len(entries) != 1 || pb["nextCursor"] == nil {
		t.Fatalf("profile fallback page = %s", rec.Body.String())
	}
	rec = adminRequest(t, h, http.MethodGet, "/api/v1/profile?limit=10&namespace=shop.users", "admin-token", "")
	entries = decodeJSONBody(t, rec)["entries"].([]any)
	if len(entries) != 1 || entries[0].(map[string]any)["namespace"] != "shop.users" {
		t.Fatalf("profile namespace filter = %v", entries)
	}
}

func TestAdminEngineServiceAdapter(t *testing.T) {
	eng := &adminFakeEngine{}
	svc := NewEngineAdminService(eng)
	p := security.Principal{Name: "alice", Roles: []string{"root"}}
	ctx := context.Background()

	cols, err := svc.ListCollections(ctx, p, "")
	if err != nil || len(cols) == 0 {
		t.Fatalf("ListCollections = %v, %v", cols, err)
	}
	docs, err := svc.QueryDocuments(ctx, p, "shop.orders", DocumentQuery{Filter: core.Document{{Key: "status", Value: core.Value{Kind: core.KindString, Str: "open"}}}, Limit: 5})
	if err != nil || len(docs) != 1 {
		t.Fatalf("QueryDocuments = %v, %v", docs, err)
	}
	ins, err := svc.InsertDocuments(ctx, p, "shop.orders", []core.Document{{}})
	if err != nil || len(ins.InsertedIDs) != 1 {
		t.Fatalf("InsertDocuments = %v, %v", ins, err)
	}
	upd, err := svc.UpdateDocuments(ctx, p, "shop.orders", DocumentUpdate{Filter: core.Document{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 1}}}, Update: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "$set", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 1}}}}}}}, Multi: false})
	if err != nil || upd.ModifiedCount != 1 {
		t.Fatalf("UpdateDocuments = %v, %v", upd, err)
	}
	del, err := svc.DeleteDocuments(ctx, p, "shop.orders", DocumentDelete{Filter: core.Document{}})
	if err != nil || del.DeletedCount != 1 {
		t.Fatalf("DeleteDocuments = %v, %v", del, err)
	}
	if _, err := svc.ListIndexes(ctx, p, "shop.orders"); err != nil {
		t.Fatalf("ListIndexes: %v", err)
	}
	if _, err := svc.CreateIndex(ctx, p, "shop.orders", core.Document{{Key: "name", Value: core.Value{Kind: core.KindString, Str: "by_a"}}}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	if err := svc.DropIndex(ctx, p, "shop.orders", "by_a"); err != nil {
		t.Fatalf("DropIndex: %v", err)
	}
	agg, err := svc.Aggregate(ctx, p, "shop.orders", []core.Document{{core.Field{Key: "$match", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}}}})
	if err != nil || len(agg) != 1 {
		t.Fatalf("Aggregate = %v, %v", agg, err)
	}
	exp, err := svc.Explain(ctx, p, "shop.orders", ExplainRequest{Filter: core.Document{{Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 1}}}})
	if err != nil || exp == nil {
		t.Fatalf("Explain = %v, %v", exp, err)
	}
	if _, err := svc.Stats(ctx, p); err != nil {
		t.Fatalf("Stats: %v", err)
	}
	changes, err := svc.Changes(ctx, p, ChangesRequest{Collection: "shop.orders", Since: "0"})
	if err != nil || len(changes.Events) != 1 || changes.NextToken != "n1" {
		t.Fatalf("Changes = %+v, %v", changes, err)
	}
	// Missing M13 hooks report unsupported rather than panicking.
	if _, err := svc.Backup(ctx, p, nil); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("Backup without hook err = %v", err)
	}

	// Verify the expected command surface was exercised.
	eng.mu.Lock()
	defer eng.mu.Unlock()
	want := []string{"find", "insert", "update", "delete", "listIndexes", "createIndexes", "dropIndexes", "aggregate", "changes"}
	seen := map[string]bool{}
	for _, c := range eng.commands {
		seen[c] = true
	}
	for _, w := range want {
		if !seen[w] {
			t.Fatalf("engine command %q not called; got %v", w, eng.commands)
		}
	}
}

type adminFakeEngine struct {
	mu       sync.Mutex
	commands []string
}

func (e *adminFakeEngine) RunCommand(_ context.Context, _ *protocol.Session, db, cmd string, args protocol.WireDoc) (protocol.WireDoc, error) {
	e.mu.Lock()
	e.commands = append(e.commands, cmd)
	e.mu.Unlock()
	doc, err := codecDecodeBson(args)
	if err != nil {
		return nil, err
	}
	ok := func(fields ...core.Field) (protocol.WireDoc, error) {
		d := core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}
		d = append(d, fields...)
		b, err := codecEncodeBson(d)
		return protocol.WireDoc(b), err
	}
	arr := func(vals ...core.Value) core.Value { return core.Value{Kind: core.KindArray, Array: vals} }
	switch cmd {
	case "listDatabases":
		return ok(core.Field{Key: "databases", Value: arr(core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "name", Value: core.Value{Kind: core.KindString, Str: db}}}})})
	case "listCollections":
		return ok(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "firstBatch", Value: arr(core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "name", Value: core.Value{Kind: core.KindString, Str: "orders"}}}})},
		}}})
	case "find":
		return ok(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "firstBatch", Value: arr(core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 1}}}})},
		}}})
	case "insert":
		return ok(core.Field{Key: "insertedIds", Value: arr(core.Value{Kind: core.KindInt32, Int32: 1})})
	case "update":
		return ok(core.Field{Key: "matchedCount", Value: core.Value{Kind: core.KindInt64, Int64: 1}}, core.Field{Key: "modifiedCount", Value: core.Value{Kind: core.KindInt64, Int64: 1}})
	case "delete":
		return ok(core.Field{Key: "deletedCount", Value: core.Value{Kind: core.KindInt64, Int64: 1}})
	case "listIndexes":
		return ok(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "firstBatch", Value: arr(core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "name", Value: core.Value{Kind: core.KindString, Str: "_id_"}}}})},
		}}})
	case "createIndexes", "dropIndexes":
		return ok()
	case "aggregate":
		return ok(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "firstBatch", Value: arr(core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "x"}}}})},
		}}})
	case "explain":
		return ok(core.Field{Key: "plan", Value: core.Value{Kind: core.KindString, Str: "COLLSCAN"}})
	case "serverStatus":
		return ok(core.Field{Key: "uptime", Value: core.Value{Kind: core.KindInt32, Int32: 5}})
	case "changes":
		return ok(core.Field{Key: "events", Value: arr(core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "n1"}}}})}, core.Field{Key: "nextToken", Value: core.Value{Kind: core.KindString, Str: "n1"}})
	}
	// generic ok so unused paths don't fail
	_ = doc
	return ok()
}

// tiny wrappers to avoid importing codec in the test file twice.
func codecEncodeBson(d core.Document) ([]byte, error) {
	return codec.EncodeBSON(d)
}

func codecDecodeBson(b []byte) (core.Document, error) {
	return codec.DecodeBSON(b)
}

// netDial allows overriding the dialer in tests if needed.
var netDial = func(network, addr string) (net.Conn, error) {
	return net.Dial(network, addr)
}
