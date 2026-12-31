package adminhttp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"world.local/playground/internal/mkadmin"
)

type fixtureOpts struct {
	noAuth   bool
	readOnly bool
	hash     string
	seed     bool
}

func newLocalFixture(t *testing.T, opts fixtureOpts) (*httptest.Server, *mkadmin.LocalEngine, string) {
	t.Helper()
	root := t.TempDir()
	dbDir := filepath.Join(root, "db")
	le, err := mkadmin.OpenLocal(dbDir, true)
	if err != nil {
		t.Fatalf("open local: %v", err)
	}
	if opts.seed {
		ctx := context.Background()
		if _, err := le.Exec(ctx, `CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(24) NOT NULL, email CHAR(48), age INT)`, nil); err != nil {
			t.Fatalf("create: %v", err)
		}
		if _, err := le.Exec(ctx, `INSERT INTO users (name, email, age) VALUES ('alice', 'a@example.com', 30), ('bob', 'b@example.com', 25)`, nil); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	cfg := Config{
		Mode:         "web",
		Engine:       le,
		AdminUser:    "admin",
		PasswordHash: opts.hash,
		NoAuth:       opts.noAuth,
		ReadOnly:     opts.readOnly,
		DataRoot:     root,
		BackupRoot:   filepath.Join(root, "backups"),
		Version:      "test",
		MaxRows:      100,
	}
	srv := httptest.NewServer(New(cfg))
	t.Cleanup(func() {
		srv.Close()
		_ = le.Close()
	})
	return srv, le, root
}

type testClient struct {
	t    *testing.T
	base string
	hc   *http.Client
	csrf string
}

func newTestClient(t *testing.T, base string) *testClient {
	jar, _ := cookiejar.New(nil)
	return &testClient{t: t, base: base, hc: &http.Client{Jar: jar}}
}

func (c *testClient) request(method, path, contentType string, body []byte, sendCSRF bool) (int, []byte, http.Header) {
	c.t.Helper()
	req, err := http.NewRequest(method, c.base+path, bytes.NewReader(body))
	if err != nil {
		c.t.Fatalf("new request: %v", err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if sendCSRF && c.csrf != "" {
		req.Header.Set("X-CSRF-Token", c.csrf)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		c.t.Fatalf("do request: %v", err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data, resp.Header
}

func (c *testClient) jsonReq(method, path string, payload any) (int, []byte) {
	c.t.Helper()
	var body []byte
	if payload != nil {
		body, _ = json.Marshal(payload)
	}
	status, data, _ := c.request(method, path, "application/json", body, true)
	return status, data
}

func decodeMap(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("decode JSON: %v (body=%s)", err, string(data))
	}
	return m
}

func (c *testClient) establishNoAuth() {
	c.t.Helper()
	status, data, _ := c.request("GET", "/api/v1/me", "", nil, false)
	if status != 200 {
		c.t.Fatalf("me status = %d: %s", status, data)
	}
	m := decodeMap(c.t, data)
	if m["authenticated"] != true {
		c.t.Fatalf("expected auto-auth session: %s", data)
	}
	c.csrf, _ = m["csrf"].(string)
	if c.csrf == "" {
		c.t.Fatalf("missing csrf in me response: %s", data)
	}
}

func (c *testClient) login(user, pass string) int {
	c.t.Helper()
	body, _ := json.Marshal(map[string]string{"username": user, "password": pass})
	status, data, _ := c.request("POST", "/api/v1/login", "application/json", body, false)
	if status == 200 {
		m := decodeMap(c.t, data)
		c.csrf, _ = m["csrf"].(string)
	}
	return status
}

func multipartBody(t *testing.T, fields map[string]string, fileField, filename, content string) (string, []byte) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for k, v := range fields {
		_ = mw.WriteField(k, v)
	}
	if fileField != "" {
		fw, err := mw.CreateFormFile(fileField, filename)
		if err != nil {
			t.Fatalf("form file: %v", err)
		}
		_, _ = fw.Write([]byte(content))
	}
	_ = mw.Close()
	return mw.FormDataContentType(), buf.Bytes()
}

func TestAuthCSRFAndLogout(t *testing.T) {
	hash, err := mkadmin.HashPassword("s3cret")
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	srv, _, _ := newLocalFixture(t, fixtureOpts{hash: hash, seed: true})
	c := newTestClient(t, srv.URL)

	// Health is public, API is protected.
	status, _, _ := c.request("GET", "/api/v1/health", "", nil, false)
	if status != 200 {
		t.Fatalf("health status = %d", status)
	}
	status, _, _ = c.request("GET", "/api/v1/tables", "", nil, false)
	if status != 401 {
		t.Fatalf("unauthenticated tables status = %d, want 401", status)
	}
	status, _, _ = c.request("GET", "/api/v1/me", "", nil, false)
	if status != 200 {
		t.Fatalf("me status = %d", status)
	}
	status, data, _ := c.request("GET", "/api/v1/me", "", nil, false)
	if decodeMap(t, data)["authenticated"] != false {
		t.Fatalf("expected unauthenticated me: %s", data)
	}

	if status := c.login("admin", "wrong"); status != 401 {
		t.Fatalf("wrong password status = %d, want 401", status)
	}
	if status := c.login("admin", "s3cret"); status != 200 {
		t.Fatalf("login status = %d, want 200", status)
	}
	if c.csrf == "" {
		t.Fatal("login did not return csrf")
	}
	status, data, _ = c.request("GET", "/api/v1/tables", "", nil, false)
	if status != 200 {
		t.Fatalf("authenticated tables status = %d: %s", status, data)
	}

	// CSRF required for mutating API calls.
	body, _ := json.Marshal(map[string]any{"sql": "INSERT INTO users (name, age) VALUES ('carol', 41)"})
	if status, _, _ := c.request("POST", "/api/v1/query", "application/json", body, false); status != 403 {
		t.Fatalf("missing csrf status = %d, want 403", status)
	}
	status, data = c.jsonReq("POST", "/api/v1/query", map[string]any{"sql": "INSERT INTO users (name, age) VALUES ('carol', 41)"})
	if status != 200 {
		t.Fatalf("query status = %d: %s", status, data)
	}
	if strings.Contains(string(data), `"error"`) {
		t.Fatalf("unexpected query error: %s", data)
	}

	// Logout clears the session.
	if status, data = c.jsonReq("POST", "/api/v1/logout", map[string]any{}); status != 200 {
		t.Fatalf("logout status = %d: %s", status, data)
	}
	if status, _, _ = c.request("GET", "/api/v1/tables", "", nil, false); status != 401 {
		t.Fatalf("after logout tables status = %d, want 401", status)
	}
}

func TestLocalWorkflowHTTP(t *testing.T) {
	srv, _, _ := newLocalFixture(t, fixtureOpts{noAuth: true, seed: true})
	c := newTestClient(t, srv.URL)
	c.establishNoAuth()

	status, data := c.jsonReq("GET", "/api/v1/overview", nil)
	if status != 200 {
		t.Fatalf("overview status = %d: %s", status, data)
	}
	ov := decodeMap(t, data)
	if ov["engine"] != "local" || ov["table_count"].(float64) != 1 || ov["view_count"].(float64) != 0 {
		t.Fatalf("overview: %v", ov)
	}
	if _, ok := ov["disk"]; !ok {
		t.Fatalf("local overview missing disk: %v", ov)
	}

	status, data = c.jsonReq("GET", "/api/v1/tables", nil)
	if status != 200 {
		t.Fatalf("tables status = %d: %s", status, data)
	}
	tables := decodeMap(t, data)["tables"].([]any)
	if len(tables) != 1 || tables[0].(map[string]any)["name"] != "users" {
		t.Fatalf("tables: %s", data)
	}

	status, data = c.jsonReq("GET", "/api/v1/tables/users/structure", nil)
	if status != 200 {
		t.Fatalf("structure status = %d: %s", status, data)
	}
	st := decodeMap(t, data)
	cols := st["columns"].([]any)
	if len(cols) != 4 || len(st["primary_key"].([]any)) != 1 || st["create_sql"] == "" {
		t.Fatalf("structure: %s", data)
	}

	status, data = c.jsonReq("GET", "/api/v1/tables/users/rows?limit=10&order=id&dir=desc&count=1", nil)
	if status != 200 {
		t.Fatalf("rows status = %d: %s", status, data)
	}
	rowsRes := decodeMap(t, data)
	if len(rowsRes["rows"].([]any)) != 2 || rowsRes["total"].(float64) != 2 {
		t.Fatalf("rows: %s", data)
	}

	// Insert.
	status, data = c.jsonReq("POST", "/api/v1/tables/users/rows", map[string]any{
		"values": map[string]any{"name": "carol", "email": "c@example.com", "age": "41"},
	})
	if status != 200 {
		t.Fatalf("insert status = %d: %s", status, data)
	}
	ins := decodeMap(t, data)
	if ins["rows_affected"].(float64) != 1 || ins["last_insert_id"].(float64) != 3 {
		t.Fatalf("insert: %s", data)
	}
	// Update by PK.
	status, data = c.jsonReq("PATCH", "/api/v1/tables/users/row", map[string]any{
		"where":  map[string]any{"id": 3},
		"values": map[string]any{"age": "42", "email": nil},
	})
	if status != 200 {
		t.Fatalf("update status = %d: %s", status, data)
	}
	if decodeMap(t, data)["rows_affected"].(float64) != 1 {
		t.Fatalf("update: %s", data)
	}
	// Delete by PK.
	status, data = c.jsonReq("DELETE", "/api/v1/tables/users/row", map[string]any{
		"where": map[string]any{"id": 3},
	})
	if status != 200 {
		t.Fatalf("delete status = %d: %s", status, data)
	}
	if decodeMap(t, data)["rows_affected"].(float64) != 1 {
		t.Fatalf("delete: %s", data)
	}
	// Invalid column / missing PK errors are 400.
	if status, _ = c.jsonReq("POST", "/api/v1/tables/users/rows", map[string]any{"values": map[string]any{"nope": "x"}}); status != 400 {
		t.Fatalf("unknown column status = %d, want 400", status)
	}
	if status, _ = c.jsonReq("PATCH", "/api/v1/tables/users/row", map[string]any{"where": map[string]any{}, "values": map[string]any{"age": "1"}}); status != 400 {
		t.Fatalf("missing PK status = %d, want 400", status)
	}

	// Multi-statement query.
	status, data = c.jsonReq("POST", "/api/v1/query", map[string]any{
		"sql": "SELECT COUNT(*) FROM users; UPDATE users SET age = 31 WHERE id = 1",
	})
	if status != 200 {
		t.Fatalf("query status = %d: %s", status, data)
	}
	q := decodeMap(t, data)
	if _, hasErr := q["error"]; hasErr {
		t.Fatalf("unexpected query error: %s", data)
	}
	results := q["results"].([]any)
	if len(results) != 2 || results[0].(map[string]any)["read"] != true || results[1].(map[string]any)["rows_affected"].(float64) != 1 {
		t.Fatalf("query results: %s", data)
	}
	// SQL execution error returns 200 with error field; parse error is 400.
	status, data = c.jsonReq("POST", "/api/v1/query", map[string]any{"sql": "SELECT * FROM missing_table"})
	if status != 200 || !strings.Contains(string(data), `"error"`) {
		t.Fatalf("query error response: status=%d body=%s", status, data)
	}
	status, data = c.jsonReq("POST", "/api/v1/query", map[string]any{"sql": "SELECT FROM WHERE"})
	if status != 400 || !strings.Contains(string(data), `"error"`) {
		t.Fatalf("parse error response: status=%d body=%s", status, data)
	}
	status, _ = c.jsonReq("POST", "/api/v1/query", map[string]any{"sql": "   ;  "})
	if status != 400 {
		t.Fatalf("empty sql status = %d, want 400", status)
	}

	// CSV preview + import.
	ct, body := multipartBody(t, map[string]string{"table": "users", "dry_run": "1"}, "file", "in.csv", "name,email,age\ndave,d@example.com,22\n")
	status, data, _ = c.request("POST", "/api/v1/import/csv", ct, body, true)
	if status != 200 {
		t.Fatalf("import preview status = %d: %s", status, data)
	}
	prev := decodeMap(t, data)
	if len(prev["preview"].([]any)) != 1 || prev["table"] != "users" {
		t.Fatalf("import preview: %s", data)
	}
	ct, body = multipartBody(t, map[string]string{"table": "users"}, "file", "in.csv", "name,email,age\ndave,d@example.com,22\n")
	status, data, _ = c.request("POST", "/api/v1/import/csv", ct, body, true)
	if status != 200 || decodeMap(t, data)["rows_affected"].(float64) != 1 {
		t.Fatalf("import status = %d: %s", status, data)
	}
	ct, body = multipartBody(t, map[string]string{"table": "users"}, "file", "bad.csv", "bogus\ndave\n")
	status, data, _ = c.request("POST", "/api/v1/import/csv", ct, body, true)
	if status != 400 {
		t.Fatalf("bad header status = %d: %s", status, data)
	}

	// Exports.
	status, data, hdr := c.request("GET", "/api/v1/export?format=csv&table=users", "", nil, false)
	if status != 200 || !strings.Contains(hdr.Get("Content-Type"), "text/csv") || !strings.Contains(string(data), "dave") || !strings.Contains(string(data), "id,name,email,age") {
		t.Fatalf("csv export: status=%d type=%s body=%s", status, hdr.Get("Content-Type"), data)
	}
	status, data, _ = c.request("GET", "/api/v1/export?format=json&table=users", "", nil, false)
	if status != 200 {
		t.Fatalf("json export status = %d: %s", status, data)
	}
	var exported []map[string]any
	if err := json.Unmarshal(data, &exported); err != nil || len(exported) != 3 {
		t.Fatalf("json export: err=%v body=%s", err, data)
	}
	status, data, _ = c.request("GET", "/api/v1/export?format=sql", "", nil, false)
	if status != 200 || !strings.Contains(string(data), "CREATE TABLE `users`") || !strings.Contains(string(data), "INSERT INTO `users`") {
		t.Fatalf("sql export: status=%d body=%s", status, data)
	}
	if status, _, _ = c.request("GET", "/api/v1/export?format=bogus&table=users", "", nil, false); status != 400 {
		t.Fatalf("bad export format status = %d", status)
	}

	// Backup / list / restore / compact.
	status, data = c.jsonReq("POST", "/api/v1/backup", map[string]any{})
	if status != 200 {
		t.Fatalf("backup status = %d: %s", status, data)
	}
	bk := decodeMap(t, data)
	bkPath, _ := bk["path"].(string)
	if bkPath == "" {
		t.Fatalf("backup response: %s", data)
	}
	if _, err := os.Stat(filepath.Join(bkPath, "backup.json")); err != nil {
		t.Fatalf("backup manifest: %v", err)
	}
	status, data = c.jsonReq("GET", "/api/v1/backups", nil)
	if status != 200 || len(decodeMap(t, data)["backups"].([]any)) != 1 {
		t.Fatalf("backups list status=%d body=%s", status, data)
	}
	bkName := filepath.Base(bkPath)
	status, data = c.jsonReq("POST", "/api/v1/restore", map[string]any{"from": bkName, "to": "restored"})
	if status != 200 {
		t.Fatalf("restore status = %d: %s", status, data)
	}
	restoredPath := decodeMap(t, data)["path"].(string)
	if _, err := os.Stat(filepath.Join(restoredPath, "catalog.json")); err != nil {
		t.Fatalf("restored db missing: %v", err)
	}
	status, data = c.jsonReq("POST", "/api/v1/compact", map[string]any{})
	if status != 200 {
		t.Fatalf("compact status = %d: %s", status, data)
	}
	// Path traversal is rejected.
	if status, _ = c.jsonReq("POST", "/api/v1/backup", map[string]any{"path": "../escape"}); status != 400 {
		t.Fatalf("backup traversal status = %d, want 400", status)
	}
	if status, _ = c.jsonReq("POST", "/api/v1/restore", map[string]any{"from": "../../etc", "to": "x"}); status != 400 {
		t.Fatalf("restore traversal status = %d, want 400", status)
	}

	// Status / processlist / users.
	status, data = c.jsonReq("GET", "/api/v1/status", nil)
	if status != 200 {
		t.Fatalf("status endpoint = %d: %s", status, data)
	}
	stRes := decodeMap(t, data)
	if stRes["kind"] != "local" || stRes["history_disabled"] != true || len(stRes["tables"].([]any)) != 1 {
		t.Fatalf("status: %s", data)
	}
	status, data = c.jsonReq("GET", "/api/v1/processlist", nil)
	if status != 200 || len(decodeMap(t, data)["columns"].([]any)) != 8 {
		t.Fatalf("processlist status=%d body=%s", status, data)
	}
	status, data = c.jsonReq("GET", "/api/v1/users", nil)
	if status != 200 || len(decodeMap(t, data)["users"].([]any)) == 0 {
		t.Fatalf("users status=%d body=%s", status, data)
	}
	// Shutdown is only for desktop mode.
	if status, _ = c.jsonReq("POST", "/api/v1/shutdown", map[string]any{}); status != 400 {
		t.Fatalf("shutdown without callback status = %d, want 400", status)
	}
}

func TestReadOnlyHTTP(t *testing.T) {
	srv, _, _ := newLocalFixture(t, fixtureOpts{noAuth: true, readOnly: true, seed: true})
	c := newTestClient(t, srv.URL)
	c.establishNoAuth()

	if status, _ := c.jsonReq("POST", "/api/v1/query", map[string]any{"sql": "INSERT INTO users (name) VALUES ('x')"}); status != 403 {
		t.Fatalf("read-only query status = %d, want 403", status)
	}
	if status, _ := c.jsonReq("POST", "/api/v1/tables/users/rows", map[string]any{"values": map[string]any{"name": "x"}}); status != 403 {
		t.Fatalf("read-only insert status = %d, want 403", status)
	}
	if status, _ := c.jsonReq("DELETE", "/api/v1/tables/users/row", map[string]any{"where": map[string]any{"id": 1}}); status != 403 {
		t.Fatalf("read-only delete status = %d, want 403", status)
	}
	ct, body := multipartBody(t, map[string]string{"table": "users"}, "file", "in.csv", "name,email,age\nx,x@example.com,1\n")
	if status, _, _ := c.request("POST", "/api/v1/import/csv", ct, body, true); status != 403 {
		t.Fatalf("read-only import status = %d, want 403", status)
	}
	status, data := c.jsonReq("POST", "/api/v1/query", map[string]any{"sql": "SELECT COUNT(*) FROM users"})
	if status != 200 {
		t.Fatalf("read-only select status=%d body=%s", status, data)
	}
	q := decodeMap(t, data)
	if _, hasErr := q["error"]; hasErr {
		t.Fatalf("read-only select returned error: %s", data)
	}
	results, _ := q["results"].([]any)
	if len(results) != 1 || results[0].(map[string]any)["read"] != true {
		t.Fatalf("read-only select results: %s", data)
	}
}

func TestAuditLog(t *testing.T) {
	root := t.TempDir()
	le, err := mkadmin.OpenLocal(filepath.Join(root, "db"), true)
	if err != nil {
		t.Fatalf("open local: %v", err)
	}
	defer le.Close()
	auditPath := filepath.Join(root, "audit.log")
	cfg := Config{
		Mode:         "web",
		Engine:       le,
		NoAuth:       true,
		DataRoot:     root,
		BackupRoot:   filepath.Join(root, "backups"),
		Version:      "test",
		AuditLogPath: auditPath,
	}
	srv := httptest.NewServer(New(cfg))
	defer srv.Close()
	c := newTestClient(t, srv.URL)
	c.establishNoAuth()
	if status, data := c.jsonReq("POST", "/api/v1/query", map[string]any{"sql": "SELECT 1"}); status != 200 {
		t.Fatalf("query status = %d: %s", status, data)
	}
	if status, _, _ := c.request("GET", "/api/v1/tables", "", nil, false); status != 200 {
		t.Fatalf("tables status = %d", status)
	}
	data, err := os.ReadFile(auditPath)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 1 {
		t.Fatalf("audit lines = %d: %s", len(lines), data)
	}
	var entry map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &entry); err != nil {
		t.Fatalf("audit JSON: %v", err)
	}
	if entry["path"] != "/api/v1/query" || entry["detail"] != "SELECT 1" || entry["ok"] != true || entry["status"].(float64) != 200 {
		t.Fatalf("audit entry: %v", entry)
	}
	if entry["user"] != "local" {
		t.Fatalf("audit user: %v", entry["user"])
	}
}

func TestUnauthenticatedHTMLAndStatic(t *testing.T) {
	hash, _ := mkadmin.HashPassword("pw")
	srv, _, _ := newLocalFixture(t, fixtureOpts{hash: hash})
	c := newTestClient(t, srv.URL)
	status, data, hdr := c.request("GET", "/", "", nil, false)
	if status != 200 || !strings.Contains(hdr.Get("Content-Type"), "text/html") || !strings.Contains(string(data), "mkddb admin") {
		t.Fatalf("index: status=%d type=%s", status, hdr.Get("Content-Type"))
	}
	if status, _, _ = c.request("GET", "/static/app.js", "", nil, false); status != 200 {
		t.Fatalf("app.js status = %d", status)
	}
	if status, _, _ = c.request("GET", "/static/style.css", "", nil, false); status != 200 {
		t.Fatalf("style.css status = %d", status)
	}
}
