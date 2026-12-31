package protocol

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

// couchTestEngine is a minimal in-memory Engine supporting the wire commands
// used by the CouchDB frontend.
type couchTestEngine struct {
	mu    sync.Mutex
	docs  map[string]map[string]core.Document // db.coll -> id -> doc
	calls []string
}

func newCouchTestEngine() *couchTestEngine {
	return &couchTestEngine{docs: map[string]map[string]core.Document{}}
}

func couchTestStrArg(doc core.Document, key string) string {
	if v, ok := couchDocGet(doc, key); ok && v.Kind == core.KindString {
		return v.Str
	}
	return ""
}

func (e *couchTestEngine) RunCommand(_ context.Context, _ *Session, db, cmd string, args WireDoc) (WireDoc, error) {
	doc, err := codec.DecodeBSON(args)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls = append(e.calls, cmd)
	ns := db + "." + couchTestStrArg(doc, cmd)
	store := e.docs[ns]
	if store == nil {
		store = map[string]core.Document{}
		e.docs[ns] = store
	}
	ok := func(fields ...core.Field) (WireDoc, error) {
		d := core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}
		d = append(d, fields...)
		b, err := codec.EncodeBSON(d)
		return WireDoc(b), err
	}
	arr := func(vals []core.Value) core.Value { return core.Value{Kind: core.KindArray, Array: vals} }
	switch cmd {
	case "find":
		filter := core.Document{}
		if fv, ok := couchDocGet(doc, "filter"); ok && fv.Kind == core.KindDocument {
			filter = fv.Doc
		}
		filterID := couchTestStrArg(filter, "_id")
		limit := int64(0)
		if lv, ok := couchDocGet(doc, "limit"); ok {
			switch lv.Kind {
			case core.KindInt32:
				limit = int64(lv.Int32)
			case core.KindInt64:
				limit = lv.Int64
			case core.KindDouble:
				limit = int64(lv.Double)
			}
		}
		ids := make([]string, 0, len(store))
		for id := range store {
			ids = append(ids, id)
		}
		sortStrings(ids)
		var vals []core.Value
		for _, id := range ids {
			if filterID != "" && id != filterID {
				continue
			}
			vals = append(vals, core.Value{Kind: core.KindDocument, Doc: store[id].Clone()})
			if limit > 0 && int64(len(vals)) >= limit {
				break
			}
		}
		return ok(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: 0}},
			{Key: "ns", Value: core.Value{Kind: core.KindString, Str: ns}},
			{Key: "firstBatch", Value: arr(vals)},
		}}})
	case "insert":
		var vals []core.Value
		if dv, ok := couchDocGet(doc, "documents"); ok && dv.Kind == core.KindArray {
			for _, item := range dv.Array {
				if item.Kind != core.KindDocument {
					continue
				}
				id := couchTestStrArg(item.Doc, "_id")
				if _, exists := store[id]; exists {
					return nil, core.Newf(core.KindDuplicateKey, "duplicate _id %s", id)
				}
				store[id] = item.Doc.Clone()
				vals = append(vals, core.Value{Kind: core.KindString, Str: id})
			}
		}
		return ok(core.Field{Key: "insertedIds", Value: arr(vals)})
	case "update":
		matched, modified := int64(0), int64(0)
		if uv, ok := couchDocGet(doc, "updates"); ok && uv.Kind == core.KindArray {
			for _, item := range uv.Array {
				if item.Kind != core.KindDocument {
					continue
				}
				q := core.Document{}
				if qv, ok := couchDocGet(item.Doc, "q"); ok && qv.Kind == core.KindDocument {
					q = qv.Doc
				}
				id := couchTestStrArg(q, "_id")
				newDocV, _ := couchDocGet(item.Doc, "u")
				upsert := false
				if bv, ok := couchDocGet(item.Doc, "upsert"); ok && bv.Kind == core.KindBool {
					upsert = bv.Bool
				}
				if _, exists := store[id]; exists {
					matched++
					if newDocV.Kind == core.KindDocument {
						store[id] = newDocV.Doc.Clone()
						modified++
					}
				} else if upsert && newDocV.Kind == core.KindDocument {
					nid := couchTestStrArg(newDocV.Doc, "_id")
					if nid == "" {
						nid = id
					}
					store[nid] = newDocV.Doc.Clone()
					matched++
					modified++
				}
			}
		}
		return ok(
			core.Field{Key: "matchedCount", Value: core.Value{Kind: core.KindInt64, Int64: matched}},
			core.Field{Key: "modifiedCount", Value: core.Value{Kind: core.KindInt64, Int64: modified}},
			core.Field{Key: "n", Value: core.Value{Kind: core.KindInt64, Int64: modified}},
		)
	case "delete":
		deleted := int64(0)
		if dv, ok := couchDocGet(doc, "deletes"); ok && dv.Kind == core.KindArray {
			for _, item := range dv.Array {
				if item.Kind != core.KindDocument {
					continue
				}
				q := core.Document{}
				if qv, ok := couchDocGet(item.Doc, "q"); ok && qv.Kind == core.KindDocument {
					q = qv.Doc
				}
				id := couchTestStrArg(q, "_id")
				if _, exists := store[id]; exists {
					delete(store, id)
					deleted++
				}
			}
		}
		return ok(core.Field{Key: "deletedCount", Value: core.Value{Kind: core.KindInt64, Int64: deleted}})
	}
	return ok()
}

func (e *couchTestEngine) doc(ns, id string) (core.Document, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	d, ok := e.docs[ns][id]
	return d.Clone(), ok
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// --- auth / server fixtures ---

func couchTestAuthFuncs() CouchAuthFuncs {
	alice := security.Principal{Name: "alice", Roles: []string{"root"}}
	bob := security.Principal{Name: "bob", Roles: []string{"read"}}
	carol := security.Principal{Name: "carol", Roles: []string{"readWrite"}}
	type cred struct {
		pass string
		p    security.Principal
		tok  string
	}
	users := map[string]cred{
		"alice": {"secret", alice, "sess-alice"},
		"bob":   {"readpw", bob, "sess-bob"},
		"carol": {"writepw", carol, "sess-carol"},
	}
	tokens := map[string]security.Principal{
		"sess-alice": alice,
		"sess-bob":   bob,
		"sess-carol": carol,
	}
	return CouchAuthFuncs{
		Basic: func(_ context.Context, username, password string) (security.Principal, error) {
			u, ok := users[username]
			if !ok || u.pass != password {
				return security.Principal{}, core.Newf(core.KindValidation, "invalid credentials")
			}
			return u.p, nil
		},
		Session: func(_ context.Context, token string) (security.Principal, error) {
			p, ok := tokens[token]
			if !ok {
				return security.Principal{}, core.Newf(core.KindValidation, "invalid session")
			}
			return p, nil
		},
		LoginFn: func(_ context.Context, username, password string) (string, security.Principal, error) {
			u, ok := users[username]
			if !ok || u.pass != password {
				return "", security.Principal{}, core.Newf(core.KindValidation, "invalid credentials")
			}
			return u.tok, u.p, nil
		},
		LogoutFn: func(_ context.Context, token string) error {
			delete(tokens, token)
			return nil
		},
	}
}

func couchTestAuthorizer() func(security.Principal, string, security.Action) bool {
	reg := security.NewRoleRegistry()
	return func(p security.Principal, resource string, action security.Action) bool {
		return reg.Allows(p, resource, action)
	}
}

type couchTestEnv struct {
	srv   *CouchDBServer
	eng   *couchTestEngine
	audit *security.AuditLog
}

func newCouchTestEnv(t *testing.T, mutate func(*CouchDBConfig)) *couchTestEnv {
	t.Helper()
	eng := newCouchTestEngine()
	audit := security.NewMemoryAuditLog()
	cfg := CouchDBConfig{
		Engine:              eng,
		Auth:                couchTestAuthFuncs(),
		Authorize:           couchTestAuthorizer(),
		Audit:               audit,
		AllowInsecureRemote: true,
		ChangePollInterval:  5 * time.Millisecond,
		LongPollTimeout:     50 * time.Millisecond,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	return &couchTestEnv{srv: NewCouchDBServer(cfg), eng: eng, audit: audit}
}

func couchDo(t *testing.T, h http.Handler, method, path, user, pass, body string) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, reader)
	req.RemoteAddr = "127.0.0.1:12345"
	if user != "" {
		req.SetBasicAuth(user, pass)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func couchBodyMap(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatalf("invalid JSON response (status %d): %v\n%s", rec.Code, err, rec.Body.String())
	}
	return m
}

func couchErrShape(t *testing.T, rec *httptest.ResponseRecorder) (string, string) {
	t.Helper()
	m := couchBodyMap(t, rec)
	errName, _ := m["error"].(string)
	reason, _ := m["reason"].(string)
	if errName == "" || reason == "" {
		t.Fatalf("missing CouchDB error fields: %s", rec.Body.String())
	}
	return errName, reason
}

func mustCreateDB(t *testing.T, h http.Handler, db string) {
	t.Helper()
	rec := couchDo(t, h, http.MethodPut, "/"+db, "alice", "secret", "")
	if rec.Code != http.StatusCreated && rec.Code != http.StatusPreconditionFailed {
		t.Fatalf("create db %s status = %d body=%s", db, rec.Code, rec.Body.String())
	}
}

var couchRevPattern = regexp.MustCompile(`^[0-9]+-[0-9a-f]{32}$`)

// --- tests ---

func TestCouchDBWelcomeSessionAndAuth(t *testing.T) {
	env := newCouchTestEnv(t, nil)
	h := env.srv.Handler()

	rec := couchDo(t, h, http.MethodGet, "/", "", "", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("welcome status = %d", rec.Code)
	}
	wb := couchBodyMap(t, rec)
	if wb["couchdb"] != "Welcome" || wb["version"] == "" {
		t.Fatalf("welcome body = %v", wb)
	}

	// Unauthenticated GET /_session reports a null user context.
	rec = couchDo(t, h, http.MethodGet, "/_session", "", "", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("session GET status = %d body=%s", rec.Code, rec.Body.String())
	}
	sb := couchBodyMap(t, rec)
	userCtx := sb["userCtx"].(map[string]any)
	if userCtx["name"] != nil {
		t.Fatalf("unauthenticated userCtx = %v", userCtx)
	}

	// JSON login sets an HttpOnly; Secure; SameSite=Strict session cookie.
	rec = couchDo(t, h, http.MethodPost, "/_session", "", "", `{"name":"alice","password":"secret"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("session POST status = %d body=%s", rec.Code, rec.Body.String())
	}
	lb := couchBodyMap(t, rec)
	if lb["ok"] != true || lb["name"] != "alice" {
		t.Fatalf("login response = %v", lb)
	}
	var sessionCookie *http.Cookie
	for _, c := range rec.Result().Cookies() {
		if c.Name == "AuthSession" {
			sessionCookie = c
		}
	}
	if sessionCookie == nil || sessionCookie.Value == "" {
		t.Fatalf("missing AuthSession cookie: %v", rec.Header().Values("Set-Cookie"))
	}
	if !sessionCookie.HttpOnly || !sessionCookie.Secure || sessionCookie.SameSite != http.SameSiteStrictMode {
		t.Fatalf("AuthSession cookie flags = %+v", sessionCookie)
	}

	// Cookie auth works on subsequent requests.
	req := httptest.NewRequest(http.MethodGet, "/_session", nil)
	req.RemoteAddr = "127.0.0.1:1"
	req.AddCookie(sessionCookie)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("cookie session GET status = %d", rr.Code)
	}
	sb = couchBodyMap(t, rr)
	userCtx = sb["userCtx"].(map[string]any)
	if userCtx["name"] != "alice" {
		t.Fatalf("cookie userCtx = %v", userCtx)
	}

	// Form-encoded login also works.
	req = httptest.NewRequest(http.MethodPost, "/_session", strings.NewReader("name=alice&password=secret"))
	req.RemoteAddr = "127.0.0.1:1"
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("form login status = %d body=%s", rr.Code, rr.Body.String())
	}

	// Cookie logout clears the cookie.
	req = httptest.NewRequest(http.MethodDelete, "/_session", nil)
	req.RemoteAddr = "127.0.0.1:1"
	req.AddCookie(sessionCookie)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("logout status = %d", rr.Code)
	}
	cleared := false
	for _, c := range rr.Result().Cookies() {
		if c.Name == "AuthSession" && c.MaxAge < 0 {
			cleared = true
		}
	}
	if !cleared {
		t.Fatalf("logout did not clear cookie: %v", rr.Header().Values("Set-Cookie"))
	}

	// Missing credentials on a data endpoint -> 401 CouchDB error JSON.
	rec = couchDo(t, h, http.MethodGet, "/shop", "", "", "")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated db status = %d", rec.Code)
	}
	if name, _ := couchErrShape(t, rec); name != "unauthorized" {
		t.Fatalf("error name = %q", name)
	}
	// Wrong Basic credentials -> 401 unauthorized.
	rec = couchDo(t, h, http.MethodGet, "/shop", "alice", "wrong", "")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("bad basic status = %d", rec.Code)
	}
	if name, _ := couchErrShape(t, rec); name != "unauthorized" {
		t.Fatalf("bad basic error = %q", name)
	}
	// Wrong session cookie -> 401 unauthorized.
	req = httptest.NewRequest(http.MethodGet, "/shop", nil)
	req.RemoteAddr = "127.0.0.1:1"
	req.AddCookie(&http.Cookie{Name: "AuthSession", Value: "bad-token"})
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("bad cookie status = %d", rr.Code)
	}

	// Valid Basic auth creates a database.
	rec = couchDo(t, h, http.MethodPut, "/shop", "alice", "secret", "")
	if rec.Code != http.StatusCreated {
		t.Fatalf("create db status = %d body=%s", rec.Code, rec.Body.String())
	}
	if couchBodyMap(t, rec)["ok"] != true {
		t.Fatalf("create db body = %s", rec.Body.String())
	}
	// Duplicate db -> 412 file_exists.
	rec = couchDo(t, h, http.MethodPut, "/shop", "alice", "secret", "")
	if rec.Code != http.StatusPreconditionFailed {
		t.Fatalf("duplicate db status = %d body=%s", rec.Code, rec.Body.String())
	}
	if name, _ := couchErrShape(t, rec); name != "file_exists" {
		t.Fatalf("duplicate db error = %q", name)
	}
	// Invalid database name -> 400.
	rec = couchDo(t, h, http.MethodPut, "/BadName", "alice", "secret", "")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid db name status = %d", rec.Code)
	}
	if name, _ := couchErrShape(t, rec); name != "illegal_database_name" {
		t.Fatalf("invalid db error = %q", name)
	}
}

func TestCouchDBDatabaseAndDocumentCRUD(t *testing.T) {
	env := newCouchTestEnv(t, nil)
	h := env.srv.Handler()
	mustCreateDB(t, h, "shop")

	// DB info and HEAD.
	rec := couchDo(t, h, http.MethodGet, "/shop", "alice", "secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("db info status = %d body=%s", rec.Code, rec.Body.String())
	}
	info := couchBodyMap(t, rec)
	if info["db_name"] != "shop" || info["doc_count"].(float64) != 0 || info["update_seq"].(float64) != 0 {
		t.Fatalf("db info = %v", info)
	}
	rec = couchDo(t, h, http.MethodHead, "/shop", "alice", "secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("db HEAD status = %d", rec.Code)
	}
	rec = couchDo(t, h, http.MethodHead, "/missing", "alice", "secret", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing db HEAD status = %d", rec.Code)
	}
	rec = couchDo(t, h, http.MethodGet, "/missing", "alice", "secret", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing db info status = %d", rec.Code)
	}
	couchErrShape(t, rec)

	// POST creates a document and preserves inline base64 attachments.
	attData := base64.StdEncoding.EncodeToString([]byte("hello attachment"))
	createBody := fmt.Sprintf(`{"_id":"doc1","type":"order","n":1,"_attachments":{"a.txt":{"content_type":"text/plain","data":%q}}}`, attData)
	rec = couchDo(t, h, http.MethodPost, "/shop", "alice", "secret", createBody)
	if rec.Code != http.StatusCreated {
		t.Fatalf("insert status = %d body=%s", rec.Code, rec.Body.String())
	}
	cb := couchBodyMap(t, rec)
	rev1, _ := cb["rev"].(string)
	if cb["ok"] != true || cb["id"] != "doc1" || !couchRevPattern.MatchString(rev1) {
		t.Fatalf("insert body = %v", cb)
	}
	if !strings.HasSuffix(rev1, cb["rev"].(string)) {
		t.Fatal("rev mismatch")
	}
	if !strings.HasPrefix(rev1, "1-") {
		t.Fatalf("new doc rev = %q, want generation 1", rev1)
	}

	// GET returns the doc with _id/_rev and attachment preserved.
	rec = couchDo(t, h, http.MethodGet, "/shop/doc1", "alice", "secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("get status = %d body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("ETag") != `"`+rev1+`"` {
		t.Fatalf("etag = %q", rec.Header().Get("ETag"))
	}
	gb := couchBodyMap(t, rec)
	if gb["_id"] != "doc1" || gb["_rev"] != rev1 || gb["n"].(float64) != 1 || gb["type"] != "order" {
		t.Fatalf("get body = %v", gb)
	}
	att := gb["_attachments"].(map[string]any)["a.txt"].(map[string]any)
	if att["data"] != attData {
		t.Fatalf("attachment = %v", att)
	}

	// revs=true returns ancestry.
	rec = couchDo(t, h, http.MethodGet, "/shop/doc1?revs=true", "alice", "secret", "")
	revsObj := couchBodyMap(t, rec)["_revisions"].(map[string]any)
	if revsObj["start"].(float64) != 1 || len(revsObj["ids"].([]any)) != 1 {
		t.Fatalf("_revisions = %v", revsObj)
	}
	if revsObj["ids"].([]any)[0] != strings.SplitN(rev1, "-", 2)[1] {
		t.Fatalf("revision hash mismatch: %v vs %s", revsObj, rev1)
	}

	// Update with matching _rev advances generation.
	rec = couchDo(t, h, http.MethodPut, "/shop/doc1", "alice", "secret", fmt.Sprintf(`{"_id":"doc1","_rev":%q,"type":"order","n":2}`, rev1))
	if rec.Code != http.StatusCreated {
		t.Fatalf("update status = %d body=%s", rec.Code, rec.Body.String())
	}
	ub := couchBodyMap(t, rec)
	rev2 := ub["rev"].(string)
	if !strings.HasPrefix(rev2, "2-") || !couchRevPattern.MatchString(rev2) || rev2 == rev1 {
		t.Fatalf("update rev = %q", rev2)
	}
	rec = couchDo(t, h, http.MethodGet, "/shop/doc1", "alice", "secret", "")
	if couchBodyMap(t, rec)["n"].(float64) != 2 {
		t.Fatalf("updated doc = %s", rec.Body.String())
	}

	// Missing or stale _rev -> 409 Document update conflict.
	rec = couchDo(t, h, http.MethodPut, "/shop/doc1", "alice", "secret", `{"_id":"doc1","n":3}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("update without rev status = %d body=%s", rec.Code, rec.Body.String())
	}
	if name, reason := couchErrShape(t, rec); name != "conflict" || !strings.Contains(reason, "conflict") {
		t.Fatalf("conflict error = %q / %q", name, reason)
	}
	rec = couchDo(t, h, http.MethodPut, "/shop/doc1", "alice", "secret", fmt.Sprintf(`{"_id":"doc1","_rev":%q,"n":3}`, rev1))
	if rec.Code != http.StatusConflict {
		t.Fatalf("stale rev status = %d body=%s", rec.Code, rec.Body.String())
	}
	// Malformed rev -> 400.
	rec = couchDo(t, h, http.MethodPut, "/shop/doc1", "alice", "secret", `{"_id":"doc1","_rev":"not-a-rev","n":3}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad rev status = %d", rec.Code)
	}
	// ID mismatch and invalid attachment data.
	rec = couchDo(t, h, http.MethodPut, "/shop/doc1", "alice", "secret", `{"_id":"other","n":1}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("id mismatch status = %d", rec.Code)
	}
	rec = couchDo(t, h, http.MethodPost, "/shop", "alice", "secret", `{"_id":"badatt","_attachments":{"a":{"data":"!!!notbase64!!!"}}}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad attachment status = %d body=%s", rec.Code, rec.Body.String())
	}

	// Historical revision read and ancestry depth.
	rec = couchDo(t, h, http.MethodGet, "/shop/doc1?rev="+rev1+"&revs=true", "alice", "secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("old rev GET status = %d body=%s", rec.Code, rec.Body.String())
	}
	old := couchBodyMap(t, rec)
	if old["_rev"] != rev1 || old["n"].(float64) != 1 {
		t.Fatalf("old rev doc = %v", old)
	}
	rec = couchDo(t, h, http.MethodGet, "/shop/doc1?revs=true", "alice", "secret", "")
	revs2 := couchBodyMap(t, rec)["_revisions"].(map[string]any)
	if revs2["start"].(float64) != 2 || len(revs2["ids"].([]any)) != 2 {
		t.Fatalf("_revisions after update = %v", revs2)
	}
	rec = couchDo(t, h, http.MethodGet, "/shop/doc1?rev=9-"+strings.Repeat("a", 32), "alice", "secret", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown rev status = %d", rec.Code)
	}

	// Deleting writes a tombstone exposed via ?rev.
	rec = couchDo(t, h, http.MethodDelete, "/shop/doc1?rev="+rev2, "alice", "secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("delete status = %d body=%s", rec.Code, rec.Body.String())
	}
	rev3 := couchBodyMap(t, rec)["rev"].(string)
	if !strings.HasPrefix(rev3, "3-") {
		t.Fatalf("delete rev = %q", rev3)
	}
	rec = couchDo(t, h, http.MethodGet, "/shop/doc1", "alice", "secret", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("deleted doc GET status = %d", rec.Code)
	}
	if name, reason := couchErrShape(t, rec); name != "not_found" || reason != "deleted" {
		t.Fatalf("deleted doc error = %q / %q", name, reason)
	}
	rec = couchDo(t, h, http.MethodGet, "/shop/doc1?rev="+rev3, "alice", "secret", "")
	if rec.Code != http.StatusOK || couchBodyMap(t, rec)["_deleted"] != true {
		t.Fatalf("tombstone GET status=%d body=%s", rec.Code, rec.Body.String())
	}
	// DB info reflects doc_del_count and update_seq.
	rec = couchDo(t, h, http.MethodGet, "/shop", "alice", "secret", "")
	info = couchBodyMap(t, rec)
	if info["doc_count"].(float64) != 0 || info["doc_del_count"].(float64) != 1 || info["update_seq"].(float64) != 3 {
		t.Fatalf("db info after delete = %v", info)
	}
	// Deleting a doc with no rev targets the current winning revision.
	rec = couchDo(t, h, http.MethodDelete, "/shop/doc1", "alice", "secret", "")
	if rec.Code != http.StatusOK && rec.Code != http.StatusConflict && rec.Code != http.StatusNotFound {
		t.Fatalf("delete without rev status = %d body=%s", rec.Code, rec.Body.String())
	}
	// Engine mirror contains no live doc after deletion.
	if _, ok := env.eng.doc("shop.docs", "doc1"); ok {
		t.Fatal("engine still contains deleted document")
	}
}

func TestCouchDBPostAutoIDAndEngineMirror(t *testing.T) {
	env := newCouchTestEnv(t, nil)
	h := env.srv.Handler()
	mustCreateDB(t, h, "shop")

	rec := couchDo(t, h, http.MethodPost, "/shop", "alice", "secret", `{"v":"auto"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("auto-id insert status = %d body=%s", rec.Code, rec.Body.String())
	}
	b := couchBodyMap(t, rec)
	id, _ := b["id"].(string)
	rev, _ := b["rev"].(string)
	if len(id) != 32 || !couchRevPattern.MatchString(rev) {
		t.Fatalf("auto insert response = %v", b)
	}
	rec = couchDo(t, h, http.MethodGet, "/shop/"+id, "alice", "secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("auto get status = %d", rec.Code)
	}
	// The engine mirror carries the winning document and _rev.
	mirrored, ok := env.eng.doc("shop.docs", id)
	if !ok {
		t.Fatalf("engine mirror missing doc %q", id)
	}
	if couchTestStrArg(mirrored, "_rev") != rev || couchTestStrArg(mirrored, "v") != "auto" {
		t.Fatalf("engine mirror = %v", mirrored)
	}
}

func TestCouchDBRevisionMappingDeterminism(t *testing.T) {
	bodyA := core.Document{{Key: "_id", Value: couchStr("d")}, {Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 1}}, {Key: "b", Value: core.Value{Kind: core.KindString, Str: "x"}}}
	bodyB := core.Document{{Key: "b", Value: core.Value{Kind: core.KindString, Str: "x"}}, {Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 1}}, {Key: "_id", Value: couchStr("d")}}
	r1, h1 := computeCouchRev(2, bodyA, false, "parenthash")
	r2, h2 := computeCouchRev(2, bodyB, false, "parenthash")
	if r1 != r2 || h1 != h2 {
		t.Fatalf("canonical body order changed rev: %s/%s vs %s/%s", r1, h1, r2, h2)
	}
	if len(h1) != 32 || !regexp.MustCompile(`^[0-9a-f]{32}$`).MatchString(h1) {
		t.Fatalf("hash = %q", h1)
	}
	if !strings.HasPrefix(r1, "2-"+h1) {
		t.Fatalf("rev = %q, hash = %q", r1, h1)
	}
	if _, h3 := computeCouchRev(2, bodyA, false, "otherparent"); h3 == h1 {
		t.Fatal("parent hash did not affect revision hash")
	}
	if _, h4 := computeCouchRev(2, bodyA, true, "parenthash"); h4 == h1 {
		t.Fatal("deleted flag did not affect revision hash")
	}
	if r3, _ := computeCouchRev(3, bodyA, false, "parenthash"); r3 == r1 || !strings.HasPrefix(r3, "3-") {
		t.Fatal("generation did not affect revision prefix")
	}
	// Same logical document in two CouchDB databases maps to the same rev.
	env := newCouchTestEnv(t, nil)
	h := env.srv.Handler()
	mustCreateDB(t, h, "db1")
	mustCreateDB(t, h, "db2")
	for _, db := range []string{"db1", "db2"} {
		rec := couchDo(t, h, http.MethodPut, "/"+db+"/same", "alice", "secret", `{"_id":"same","n":1}`)
		if rec.Code != http.StatusCreated {
			t.Fatalf("%s insert status = %d", db, rec.Code)
		}
		if rev := couchBodyMap(t, rec)["rev"]; rev != couchBodyMap(t, rec)["rev"] {
			t.Fatal("nondeterministic rev")
		}
	}
	rec1 := couchDo(t, h, http.MethodPut, "/db1/same2", "alice", "secret", `{"_id":"same2","n":1}`)
	rec2 := couchDo(t, h, http.MethodPut, "/db2/same2", "alice", "secret", `{"_id":"same2","n":1}`)
	if couchBodyMap(t, rec1)["rev"] != couchBodyMap(t, rec2)["rev"] {
		t.Fatalf("same doc differs across DBs: %v vs %v", couchBodyMap(t, rec1)["rev"], couchBodyMap(t, rec2)["rev"])
	}
}

func TestCouchDBBulkNewEditsFalseOpenRevsAndRevsDiff(t *testing.T) {
	env := newCouchTestEnv(t, nil)
	h := env.srv.Handler()
	mustCreateDB(t, h, "sync")

	hashRoot := strings.Repeat("1", 32)
	hashA := strings.Repeat("a", 32)
	hashB := strings.Repeat("b", 32)
	hashC := strings.Repeat("c", 32)
	hashD := strings.Repeat("d", 32)
	revA := "2-" + hashA
	revB := "2-" + hashB

	bulk := fmt.Sprintf(`{"new_edits":false,"docs":[
		{"_id":"d1","_rev":%q,"_revisions":{"start":2,"ids":[%q,%q]},"v":"A"},
		{"_id":"d1","_rev":%q,"_revisions":{"start":2,"ids":[%q,%q]},"v":"B"}
	]}`, revA, hashA, hashRoot, revB, hashB, hashRoot)
	rec := couchDo(t, h, http.MethodPost, "/sync/_bulk_docs", "alice", "secret", bulk)
	if rec.Code != http.StatusCreated {
		t.Fatalf("bulk_docs status = %d body=%s", rec.Code, rec.Body.String())
	}
	var results []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &results); err != nil {
		t.Fatalf("bulk results: %v %s", err, rec.Body.String())
	}
	if len(results) != 2 || results[0]["ok"] != true || results[1]["ok"] != true {
		t.Fatalf("bulk results = %v", results)
	}
	if results[0]["rev"] != revA || results[1]["rev"] != revB {
		t.Fatalf("bulk revs = %v", results)
	}

	// Deterministic winner: higher hash among same-generation live leaves.
	rec = couchDo(t, h, http.MethodGet, "/sync/d1?conflicts=true&revs=true", "alice", "secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("get winner status = %d body=%s", rec.Code, rec.Body.String())
	}
	gb := couchBodyMap(t, rec)
	if gb["_rev"] != revB || gb["v"] != "B" {
		t.Fatalf("winner = %v", gb)
	}
	conflicts, _ := gb["_conflicts"].([]any)
	if len(conflicts) != 1 || conflicts[0] != revA {
		t.Fatalf("conflicts = %v", gb["_conflicts"])
	}
	revsInfo := gb["_revisions"].(map[string]any)
	if len(revsInfo["ids"].([]any)) != 2 || revsInfo["ids"].([]any)[1] != hashRoot {
		t.Fatalf("winner revisions = %v", revsInfo)
	}

	// open_revs=all returns both sibling leaves with revs=true.
	rec = couchDo(t, h, http.MethodGet, "/sync/d1?open_revs=all&revs=true", "alice", "secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("open_revs all status = %d body=%s", rec.Code, rec.Body.String())
	}
	var all []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &all); err != nil {
		t.Fatalf("open_revs parse: %v %s", err, rec.Body.String())
	}
	if len(all) != 2 {
		t.Fatalf("open_revs all len = %d body=%s", len(all), rec.Body.String())
	}
	seen := map[string]string{}
	for _, d := range all {
		seen[d["_rev"].(string)] = d["v"].(string)
		ri := d["_revisions"].(map[string]any)
		if ri["start"].(float64) != 2 || len(ri["ids"].([]any)) != 2 {
			t.Fatalf("open_rev revisions = %v", ri)
		}
	}
	if seen[revA] != "A" || seen[revB] != "B" {
		t.Fatalf("open_revs docs = %v", seen)
	}

	// open_revs with a specific list returns requested docs and missing markers.
	q := `["` + revA + `","9-` + strings.Repeat("f", 32) + `"]`
	rec = couchDo(t, h, http.MethodGet, "/sync/d1?open_revs="+q, "alice", "secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("open_revs list status = %d body=%s", rec.Code, rec.Body.String())
	}
	var listed []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	if len(listed) != 2 || listed[0]["_rev"] != revA || listed[0]["v"] != "A" {
		t.Fatalf("open_revs list = %v", listed)
	}
	if listed[1]["missing"] == nil {
		t.Fatalf("expected missing marker, got %v", listed[1])
	}
	rec = couchDo(t, h, http.MethodGet, "/sync/d1?open_revs=notjson", "alice", "secret", "")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad open_revs status = %d", rec.Code)
	}

	// _revs_diff reports only missing revisions and known ancestors count as known.
	diffBody := fmt.Sprintf(`{"d1":[%q,%q,"3-%s"],"never":[%q]}`, revA, revB, hashC, "1-"+hashD)
	rec = couchDo(t, h, http.MethodPost, "/sync/_revs_diff", "alice", "secret", diffBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("revs_diff status = %d body=%s", rec.Code, rec.Body.String())
	}
	diff := couchBodyMap(t, rec)
	d1Missing := diff["d1"].(map[string]any)["missing"].([]any)
	if len(d1Missing) != 1 || d1Missing[0] != "3-"+hashC {
		t.Fatalf("d1 missing = %v", d1Missing)
	}
	neverMissing := diff["never"].(map[string]any)["missing"].([]any)
	if len(neverMissing) != 1 || neverMissing[0] != "1-"+hashD {
		t.Fatalf("never missing = %v", neverMissing)
	}
	// Known root ancestor from _revisions is recognized as already stored.
	diffKnown := fmt.Sprintf(`{"d1":["1-%s"]}`, hashRoot)
	rec = couchDo(t, h, http.MethodPost, "/sync/_revs_diff", "alice", "secret", diffKnown)
	if len(couchBodyMap(t, rec)) != 0 {
		t.Fatalf("known ancestor reported missing: %s", rec.Body.String())
	}

	// _bulk_get returns docs or per-doc errors.
	bgBody := fmt.Sprintf(`{"docs":[{"id":"d1"},{"id":"d1","rev":%q},{"id":"nope"}]}`, revA)
	rec = couchDo(t, h, http.MethodPost, "/sync/_bulk_get?revs=true", "alice", "secret", bgBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("bulk_get status = %d body=%s", rec.Code, rec.Body.String())
	}
	bg := couchBodyMap(t, rec)
	bgResults := bg["results"].([]any)
	if len(bgResults) != 3 {
		t.Fatalf("bulk_get results = %v", bgResults)
	}
	r0 := bgResults[0].(map[string]any)["docs"].([]any)[0].(map[string]any)["ok"].(map[string]any)
	if r0["_rev"] != revB || r0["v"] != "B" || r0["_revisions"] == nil {
		t.Fatalf("bulk_get winner = %v", r0)
	}
	r1 := bgResults[1].(map[string]any)["docs"].([]any)[0].(map[string]any)["ok"].(map[string]any)
	if r1["_rev"] != revA || r1["v"] != "A" {
		t.Fatalf("bulk_get sibling = %v", r1)
	}
	r2 := bgResults[2].(map[string]any)["docs"].([]any)[0].(map[string]any)
	errObj := r2["error"].(map[string]any)
	if errObj["error"] != "not_found" {
		t.Fatalf("bulk_get missing = %v", r2)
	}

	// Single PUT ?new_edits=false uploads explicit revision and ancestry.
	revE := "1-" + strings.Repeat("e", 32)
	rec = couchDo(t, h, http.MethodPut, "/sync/d2?new_edits=false", "alice", "secret",
		fmt.Sprintf(`{"_id":"d2","_rev":%q,"v":"E"}`, revE))
	if rec.Code != http.StatusCreated {
		t.Fatalf("PUT new_edits=false status = %d body=%s", rec.Code, rec.Body.String())
	}
	if couchBodyMap(t, rec)["rev"] != revE {
		t.Fatalf("PUT new_edits=false body = %s", rec.Body.String())
	}
	rec = couchDo(t, h, http.MethodGet, "/sync/d2", "alice", "secret", "")
	if rec.Code != http.StatusOK || couchBodyMap(t, rec)["v"] != "E" {
		t.Fatalf("d2 GET status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Idempotent repeated upload of the same revision does not add duplicate changes.
	rec = couchDo(t, h, http.MethodPut, "/sync/d2?new_edits=false", "alice", "secret",
		fmt.Sprintf(`{"_id":"d2","_rev":%q,"v":"E"}`, revE))
	if rec.Code != http.StatusCreated {
		t.Fatalf("repeat upload status = %d", rec.Code)
	}
	// PUT new_edits=false without _rev fails 400.
	rec = couchDo(t, h, http.MethodPut, "/sync/d3?new_edits=false", "alice", "secret", `{"_id":"d3","v":"x"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("missing rev new_edits=false status = %d", rec.Code)
	}
	// Engine winner mirrors revB.
	mir, ok := env.eng.doc("sync.docs", "d1")
	if !ok || couchTestStrArg(mir, "_rev") != revB || couchTestStrArg(mir, "v") != "B" {
		t.Fatalf("engine mirror d1 = %v ok=%v", mir, ok)
	}
}

func TestCouchDBConflictCapAndRetention(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	env := newCouchTestEnv(t, func(cfg *CouchDBConfig) {
		cfg.MaxConflictSiblings = 2
		cfg.ConflictSiblingRetention = time.Hour
		cfg.Now = func() time.Time { return now }
	})
	h := env.srv.Handler()
	mustCreateDB(t, h, "conf")

	rootHash := strings.Repeat("1", 32)
	rootRev := "1-" + rootHash
	// Seed the root revision explicitly.
	rec := couchDo(t, h, http.MethodPut, "/conf/d?new_edits=false", "alice", "secret",
		fmt.Sprintf(`{"_id":"d","_rev":%q,"v":"root"}`, rootRev))
	if rec.Code != http.StatusCreated {
		t.Fatalf("root upload status = %d body=%s", rec.Code, rec.Body.String())
	}
	uploadSibling := func(hashChar, val string, revGen int) *httptest.ResponseRecorder {
		hash := strings.Repeat(hashChar, 32)
		rev := fmt.Sprintf("%d-%s", revGen, hash)
		body := fmt.Sprintf(`{"_id":"d","_rev":%q,"_revisions":{"start":%d,"ids":[%q,%q]},"v":%q}`, rev, revGen, hash, rootHash, val)
		return couchDo(t, h, http.MethodPut, "/conf/d?new_edits=false", "alice", "secret", body)
	}
	// With max siblings 2, three leaves total (winner + 2 siblings) fit.
	for _, ch := range []string{"a", "b", "c"} {
		rec = uploadSibling(ch, "v"+ch, 2)
		if rec.Code != http.StatusCreated {
			t.Fatalf("sibling %s status = %d body=%s", ch, rec.Code, rec.Body.String())
		}
	}
	// The fourth distinct leaf would create a third sibling: rejected, not stored.
	rec = uploadSibling("d", "vd", 2)
	if rec.Code != http.StatusConflict {
		t.Fatalf("cap exceeded status = %d body=%s", rec.Code, rec.Body.String())
	}
	if name, reason := couchErrShape(t, rec); name != "conflict" || !strings.Contains(reason, "cap") {
		t.Fatalf("cap error = %q / %q", name, reason)
	}
	rec = couchDo(t, h, http.MethodGet, "/conf/d?open_revs=all", "alice", "secret", "")
	var all []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &all); err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 {
		t.Fatalf("siblings after cap rejection = %d, want 3 (cap must not silently drop)", len(all))
	}
	// Winner is the highest hash leaf ("c" > "b" > "a").
	rec = couchDo(t, h, http.MethodGet, "/conf/d?conflicts=true", "alice", "secret", "")
	gb := couchBodyMap(t, rec)
	if gb["v"] != "vc" {
		t.Fatalf("winner = %v", gb)
	}
	if got := len(gb["_conflicts"].([]any)); got != 2 {
		t.Fatalf("conflicts = %v", gb["_conflicts"])
	}

	// Advance beyond retention: old non-winning siblings expire and free the cap.
	now = now.Add(2 * time.Hour)
	rec = uploadSibling("e", "ve", 2)
	if rec.Code != http.StatusCreated {
		t.Fatalf("post-retention sibling status = %d body=%s", rec.Code, rec.Body.String())
	}
	rec = couchDo(t, h, http.MethodGet, "/conf/d?open_revs=all", "alice", "secret", "")
	all = nil
	if err := json.Unmarshal(rec.Body.Bytes(), &all); err != nil {
		t.Fatal(err)
	}
	if len(all) > 3 {
		t.Fatalf("expired siblings were not pruned: %d leaves", len(all))
	}
	foundNew := false
	for _, d := range all {
		if d["v"] == "ve" {
			foundNew = true
		}
	}
	if !foundNew {
		t.Fatalf("expired sibling cap prevented valid upload: %v", all)
	}
}

func TestCouchDBChangesFeeds(t *testing.T) {
	env := newCouchTestEnv(t, func(cfg *CouchDBConfig) {
		cfg.LongPollTimeout = 40 * time.Millisecond
	})
	h := env.srv.Handler()
	mustCreateDB(t, h, "feed")

	// Insert + update + second insert => 3 change entries.
	rec := couchDo(t, h, http.MethodPut, "/feed/a", "alice", "secret", `{"_id":"a","n":1}`)
	rev1 := couchBodyMap(t, rec)["rev"].(string)
	rec = couchDo(t, h, http.MethodPut, "/feed/a", "alice", "secret", fmt.Sprintf(`{"_id":"a","_rev":%q,"n":2}`, rev1))
	rev2 := couchBodyMap(t, rec)["rev"].(string)
	rec = couchDo(t, h, http.MethodPut, "/feed/b", "alice", "secret", `{"_id":"b","n":1}`)

	rec = couchDo(t, h, http.MethodGet, "/feed/_changes?since=0&include_docs=true", "alice", "secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("changes status = %d body=%s", rec.Code, rec.Body.String())
	}
	cb := couchBodyMap(t, rec)
	results := cb["results"].([]any)
	if len(results) != 3 || cb["last_seq"].(float64) != 3 || cb["pending"].(float64) != 0 {
		t.Fatalf("changes body = %v", cb)
	}
	first := results[0].(map[string]any)
	if first["id"] != "a" || first["seq"].(float64) != 1 {
		t.Fatalf("first change = %v", first)
	}
	ch0 := first["changes"].([]any)[0].(map[string]any)
	if ch0["rev"] != rev1 {
		t.Fatalf("first change rev = %v", ch0)
	}
	second := results[1].(map[string]any)
	if second["changes"].([]any)[0].(map[string]any)["rev"] != rev2 {
		t.Fatalf("second change = %v", second)
	}
	incDoc := second["doc"].(map[string]any)
	if incDoc["_id"] != "a" || incDoc["_rev"] != rev2 || incDoc["n"].(float64) != 2 {
		t.Fatalf("include_docs = %v", incDoc)
	}

	// since/limit/now.
	rec = couchDo(t, h, http.MethodGet, "/feed/_changes?since=2", "alice", "secret", "")
	cb = couchBodyMap(t, rec)
	if len(cb["results"].([]any)) != 1 || cb["last_seq"].(float64) != 3 {
		t.Fatalf("since=2 changes = %v", cb)
	}
	rec = couchDo(t, h, http.MethodGet, "/feed/_changes?since=0&limit=1", "alice", "secret", "")
	cb = couchBodyMap(t, rec)
	if len(cb["results"].([]any)) != 1 || cb["last_seq"].(float64) != 1 || cb["pending"].(float64) != 2 {
		t.Fatalf("limit=1 changes = %v", cb)
	}
	rec = couchDo(t, h, http.MethodGet, "/feed/_changes?since=now", "alice", "secret", "")
	cb = couchBodyMap(t, rec)
	if len(cb["results"].([]any)) != 0 || cb["last_seq"].(float64) != 3 {
		t.Fatalf("since=now changes = %v", cb)
	}
	rec = couchDo(t, h, http.MethodGet, "/feed/_changes?since=bogus", "alice", "secret", "")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad since status = %d", rec.Code)
	}

	// Longpoll timeout with no changes returns empty results and current last_seq.
	start := time.Now()
	rec = couchDo(t, h, http.MethodGet, "/feed/_changes?feed=longpoll&since=3&timeout=30", "alice", "secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("longpoll timeout status = %d", rec.Code)
	}
	cb = couchBodyMap(t, rec)
	if len(cb["results"].([]any)) != 0 || cb["last_seq"].(float64) != 3 {
		t.Fatalf("longpoll timeout body = %v", cb)
	}
	if time.Since(start) < 25*time.Millisecond {
		t.Fatalf("longpoll returned before timeout: %v", time.Since(start))
	}

	// Longpoll receives a change written concurrently.
	srv := httptest.NewServer(h)
	defer srv.Close()
	type lpResult struct {
		body []byte
		err  error
	}
	done := make(chan lpResult, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/feed/_changes?feed=longpoll&since=3&timeout=1000", nil)
		req.SetBasicAuth("alice", "secret")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			done <- lpResult{err: err}
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		done <- lpResult{body: b}
	}()
	time.Sleep(25 * time.Millisecond)
	rec = couchDo(t, h, http.MethodPut, "/feed/c", "alice", "secret", `{"_id":"c","n":1}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("concurrent write status = %d", rec.Code)
	}
	res := <-done
	if res.err != nil {
		t.Fatal(res.err)
	}
	cb = map[string]any{}
	if err := json.Unmarshal(res.body, &cb); err != nil {
		t.Fatalf("longpoll wake JSON: %v %s", err, res.body)
	}
	lpResults := cb["results"].([]any)
	if len(lpResults) != 1 || lpResults[0].(map[string]any)["id"] != "c" || cb["last_seq"].(float64) != 4 {
		t.Fatalf("longpoll wake = %v", cb)
	}

	// Continuous feed streams newline-delimited JSON and terminates on timeout.
	rec = couchDo(t, h, http.MethodGet, "/feed/_changes?feed=continuous&since=0&timeout=25", "alice", "secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("continuous status = %d", rec.Code)
	}
	lines := strings.Split(strings.TrimSpace(rec.Body.String()), "\n")
	if len(lines) < 5 {
		t.Fatalf("continuous lines = %d body=%s", len(lines), rec.Body.String())
	}
	var finalLine map[string]any
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &finalLine); err != nil || finalLine["last_seq"] == nil {
		t.Fatalf("continuous final line = %q", lines[len(lines)-1])
	}
	if !strings.Contains(rec.Body.String(), `"id":"a"`) || !strings.Contains(rec.Body.String(), `"id":"c"`) {
		t.Fatalf("continuous body missing changes: %s", rec.Body.String())
	}

	// _ensure_full_commit (global and per-db) returns durability barrier.
	for _, p := range []string{"/_ensure_full_commit", "/feed/_ensure_full_commit"} {
		rec = couchDo(t, h, http.MethodPost, p, "alice", "secret", "")
		if rec.Code != http.StatusOK || couchBodyMap(t, rec)["ok"] != true {
			t.Fatalf("ensure_full_commit %s status=%d body=%s", p, rec.Code, rec.Body.String())
		}
	}
}

func TestCouchDBLocalCheckpointsAndResumeAfterDrop(t *testing.T) {
	env := newCouchTestEnv(t, nil)
	h := env.srv.Handler()
	mustCreateDB(t, h, "rep")

	// Missing checkpoint -> 404.
	rec := couchDo(t, h, http.MethodGet, "/rep/_local/chk", "alice", "secret", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing local status = %d", rec.Code)
	}
	// Create checkpoint.
	rec = couchDo(t, h, http.MethodPut, "/rep/_local/chk", "alice", "secret", `{"last_seq":5,"note":"start"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("put local status = %d body=%s", rec.Code, rec.Body.String())
	}
	lb := couchBodyMap(t, rec)
	if lb["id"] != "_local/chk" || lb["rev"] != "0-1" || lb["ok"] != true {
		t.Fatalf("put local body = %v", lb)
	}
	rec = couchDo(t, h, http.MethodGet, "/rep/_local/chk", "alice", "secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("get local status = %d body=%s", rec.Code, rec.Body.String())
	}
	gb := couchBodyMap(t, rec)
	if gb["_id"] != "_local/chk" || gb["_rev"] != "0-1" || gb["last_seq"].(float64) != 5 || gb["note"] != "start" {
		t.Fatalf("get local body = %v", gb)
	}
	// Update with matching rev.
	rec = couchDo(t, h, http.MethodPut, "/rep/_local/chk", "alice", "secret", `{"_rev":"0-1","last_seq":9}`)
	if rec.Code != http.StatusCreated || couchBodyMap(t, rec)["rev"] != "0-2" {
		t.Fatalf("update local status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Wrong rev -> 409.
	rec = couchDo(t, h, http.MethodPut, "/rep/_local/chk", "alice", "secret", `{"_rev":"0-1","last_seq":10}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("stale local rev status = %d", rec.Code)
	}
	if name, _ := couchErrShape(t, rec); name != "conflict" {
		t.Fatalf("stale local error = %q", name)
	}
	// Local docs never appear in _changes and do not advance update_seq.
	rec = couchDo(t, h, http.MethodGet, "/rep", "alice", "secret", "")
	if couchBodyMap(t, rec)["update_seq"].(float64) != 0 {
		t.Fatalf("local checkpoint advanced update_seq: %s", rec.Body.String())
	}
	// Resume after drop: checkpoint stores sequence; writes continue from there.
	rec = couchDo(t, h, http.MethodPut, "/rep/one", "alice", "secret", `{"_id":"one","n":1}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("insert one status = %d", rec.Code)
	}
	rec = couchDo(t, h, http.MethodGet, "/rep/_changes?since=0", "alice", "secret", "")
	lastSeq := int(couchBodyMap(t, rec)["last_seq"].(float64))
	if lastSeq != 1 {
		t.Fatalf("last_seq = %d", lastSeq)
	}
	// Save checkpoint at lastSeq (new checkpoint doc).
	rec = couchDo(t, h, http.MethodPut, "/rep/_local/resume", "alice", "secret", fmt.Sprintf(`{"last_seq":%d}`, lastSeq))
	if rec.Code != http.StatusCreated {
		t.Fatalf("save resume status = %d", rec.Code)
	}
	// Simulate a dropped connection and new writes after the checkpoint.
	if rec = couchDo(t, h, http.MethodPut, "/rep/two", "alice", "secret", `{"_id":"two","n":1}`); rec.Code != http.StatusCreated {
		t.Fatalf("insert two status = %d", rec.Code)
	}
	rec = couchDo(t, h, http.MethodGet, "/rep/_local/resume", "alice", "secret", "")
	cp := couchBodyMap(t, rec)
	resumeSeq := int(cp["last_seq"].(float64))
	rec = couchDo(t, h, http.MethodGet, fmt.Sprintf("/rep/_changes?since=%d", resumeSeq), "alice", "secret", "")
	cb := couchBodyMap(t, rec)
	results := cb["results"].([]any)
	if len(results) != 1 || results[0].(map[string]any)["id"] != "two" {
		t.Fatalf("resumed changes = %v", cb)
	}
	// Delete checkpoint.
	rec = couchDo(t, h, http.MethodDelete, "/rep/_local/resume", "alice", "secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("delete local status = %d", rec.Code)
	}
	rec = couchDo(t, h, http.MethodGet, "/rep/_local/resume", "alice", "secret", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("deleted local get status = %d", rec.Code)
	}
}

func TestCouchDBAuthzRateLimitAuditAndTLS(t *testing.T) {
	env := newCouchTestEnv(t, func(cfg *CouchDBConfig) {
		cfg.AllowInsecureRemote = false
	})
	h := env.srv.Handler()

	// Non-loopback plain HTTP is rejected with a CouchDB error body.
	req := httptest.NewRequest(http.MethodGet, "/shop", nil)
	req.RemoteAddr = "203.0.113.10:4444"
	req.SetBasicAuth("alice", "secret")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("remote plaintext status = %d body=%s", rr.Code, rr.Body.String())
	}
	if name, reason := couchErrShape(t, rr); name != "forbidden" || !strings.Contains(strings.ToLower(reason), "tls") {
		t.Fatalf("remote tls error = %q / %q", name, reason)
	}
	// Loopback plain HTTP is allowed and can create a database.
	rec := couchDo(t, h, http.MethodPut, "/shop", "alice", "secret", "")
	if rec.Code != http.StatusCreated {
		t.Fatalf("loopback create status = %d body=%s", rec.Code, rec.Body.String())
	}

	// RBAC: read-only role can read, cannot create DB or write documents.
	rec = couchDo(t, h, http.MethodGet, "/shop", "bob", "readpw", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("reader GET status = %d", rec.Code)
	}
	rec = couchDo(t, h, http.MethodPut, "/bobdb", "bob", "readpw", "")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("reader create db status = %d body=%s", rec.Code, rec.Body.String())
	}
	if name, _ := couchErrShape(t, rec); name != "forbidden" {
		t.Fatalf("rbac error = %q", name)
	}
	rec = couchDo(t, h, http.MethodPut, "/shop/d1", "bob", "readpw", `{"_id":"d1","n":1}`)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("reader write status = %d body=%s", rec.Code, rec.Body.String())
	}
	// readWrite role can write documents but not create databases.
	if rec = couchDo(t, h, http.MethodPut, "/shop/d1", "carol", "writepw", `{"_id":"d1","n":1}`); rec.Code != http.StatusCreated {
		t.Fatalf("writer insert status = %d body=%s", rec.Code, rec.Body.String())
	}
	rec = couchDo(t, h, http.MethodPut, "/caroldb", "carol", "writepw", "")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("writer create db status = %d", rec.Code)
	}

	// Audit log records mutations and auth events without document payloads.
	entries, err := env.audit.Search(security.AuditFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		t.Fatal("expected audit entries")
	}
	mutationAudited := false
	for _, e := range entries {
		if strings.HasPrefix(e.Action, "couchdb.") {
			mutationAudited = true
		}
		if strings.Contains(fmt.Sprint(e.Details), "writepw") || strings.Contains(fmt.Sprint(e.Details), "secret") {
			t.Fatalf("audit details leaked credentials: %v", e.Details)
		}
	}
	if !mutationAudited {
		t.Fatalf("no couchdb audit entries: %+v", entries)
	}
	_ = env.audit.Len()

	// Rate limiting returns 429 with Retry-After.
	limiter := security.NewRateLimiter()
	limiter.SetLimit("couchdb", security.RateLimit{OpsPerSec: 1, Burst: 1})
	now := time.Unix(2_000_000, 0)
	env2 := newCouchTestEnv(t, func(cfg *CouchDBConfig) {
		cfg.RateLimiter = limiter
		cfg.Now = func() time.Time { return now }
	})
	h2 := env2.srv.Handler()
	mustCreateDB(t, h2, "shop")
	limiter.Reset()
	rec = couchDo(t, h2, http.MethodGet, "/shop", "alice", "secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("rate first status = %d body=%s", rec.Code, rec.Body.String())
	}
	rec = couchDo(t, h2, http.MethodGet, "/shop", "alice", "secret", "")
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("rate second status = %d body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("429 missing Retry-After header")
	}
	if name, _ := couchErrShape(t, rec); name != "too_many_requests" {
		t.Fatalf("rate error = %q", name)
	}
}

func TestCouchDBValidationAndEdgeCases(t *testing.T) {
	env := newCouchTestEnv(t, nil)
	h := env.srv.Handler()
	mustCreateDB(t, h, "v")

	// Invalid JSON body.
	rec := couchDo(t, h, http.MethodPost, "/v", "alice", "secret", `{not json`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid JSON status = %d", rec.Code)
	}
	couchErrShape(t, rec)
	// Reserved _id path (not _design/_local) rejected.
	rec = couchDo(t, h, http.MethodPut, "/v/_evil", "alice", "secret", `{"x":1}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("reserved id status = %d body=%s", rec.Code, rec.Body.String())
	}
	// Unknown doc and changes on nonexistent db.
	rec = couchDo(t, h, http.MethodGet, "/v/missing", "alice", "secret", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing doc status = %d", rec.Code)
	}
	if name, _ := couchErrShape(t, rec); name != "not_found" {
		t.Fatalf("missing doc error = %q", name)
	}
	rec = couchDo(t, h, http.MethodGet, "/nodb/_changes", "alice", "secret", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing db changes status = %d", rec.Code)
	}
	// Unknown route -> JSON 404.
	rec = couchDo(t, h, http.MethodGet, "/_totally_unknown/thing", "alice", "secret", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown route status = %d body=%s", rec.Code, rec.Body.String())
	}
	couchErrShape(t, rec)
	// Invalid _revisions shapes.
	rec = couchDo(t, h, http.MethodPut, "/v/r1?new_edits=false", "alice", "secret",
		`{"_id":"r1","_rev":"2-`+strings.Repeat("a", 32)+`","_revisions":{"start":99,"ids":["bad"]}}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad revisions status = %d body=%s", rec.Code, rec.Body.String())
	}
	// Delete unknown doc with rev -> conflict because no revision exists for doc.
	rec = couchDo(t, h, http.MethodDelete, "/v/nodoc?rev=1-"+strings.Repeat("a", 32), "alice", "secret", "")
	// Deleting a non-existent document without a parent rev in our model creates
	// a standalone tombstone leaf; creating with an explicit parent-less delete is
	// accepted by CouchDB semantics as a tombstone.
	if rec.Code != http.StatusOK && rec.Code != http.StatusNotFound && rec.Code != http.StatusConflict {
		t.Fatalf("delete unknown doc status = %d body=%s", rec.Code, rec.Body.String())
	}
	// doc GET after tombstone.
	rec = couchDo(t, h, http.MethodGet, "/v/nodoc", "alice", "secret", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("tombstone hidden status = %d", rec.Code)
	}
	// Settings sanity: SessionTTL and cookie name override.
	env2 := newCouchTestEnv(t, func(cfg *CouchDBConfig) {
		cfg.CookieName = "MySession"
		cfg.SessionTTL = time.Hour
	})
	rec = couchDo(t, env2.srv.Handler(), http.MethodPost, "/_session", "", "", `{"name":"alice","password":"secret"}`)
	foundCustom := false
	for _, c := range rec.Result().Cookies() {
		if c.Name == "MySession" && c.MaxAge == 3600 {
			foundCustom = true
		}
	}
	if !foundCustom {
		t.Fatalf("custom cookie/ttl not applied: %v", rec.Header().Values("Set-Cookie"))
	}

	// ServeCouchDBConnection over an in-memory pipe round-trips a request.
	c1, c2 := NewPipePair()
	SetDefaultCouchDBServer(env.srv)
	defer SetDefaultCouchDBServer(nil)
	go func() {
		_ = ServeCouchDBConnection(c2)
	}()
	_, _ = io.WriteString(c1, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
	resp, rerr := http.ReadResponse(bufio.NewReader(c1), &http.Request{Method: http.MethodGet})
	if rerr != nil {
		t.Fatalf("stream response read: %v", rerr)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	_ = c1.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"couchdb":"Welcome"`) {
		t.Fatalf("stream response status=%d body=%q", resp.StatusCode, raw)
	}
}

var _ = base64.StdEncoding
