package adminhttp

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"world.local/playground/internal/mkadmin"
)

func newFeatureFixture(t *testing.T, mutate func(*Config)) (*httptest.Server, *mkadmin.LocalEngine, string) {
	t.Helper()
	root := t.TempDir()
	dbDir := filepath.Join(root, "db")
	le, err := mkadmin.OpenLocal(dbDir, true)
	if err != nil {
		t.Fatalf("open local: %v", err)
	}
	ctx := context.Background()
	if _, err := le.Exec(ctx, `CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(24) NOT NULL, email CHAR(48), age INT)`, nil); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := le.Exec(ctx, `INSERT INTO users (name, email, age) VALUES ('alice', 'a@example.com', 30), ('bob', 'b@example.com', 25)`, nil); err != nil {
		t.Fatalf("insert: %v", err)
	}
	cfg := Config{
		Mode:           "web",
		Engine:         le,
		NoAuth:         true,
		DataRoot:       root,
		BackupRoot:     filepath.Join(root, "backups"),
		Version:        "test",
		MaxRows:        100,
		MaxUploadBytes: 8 << 20,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	h := New(cfg)
	srv := httptest.NewServer(h)
	t.Cleanup(func() {
		h.Close()
		srv.Close()
		_ = le.Close()
	})
	return srv, le, root
}

func TestMultiUserRolesLockoutAndAccountsHTTP(t *testing.T) {
	store := mkadmin.NewAccountStore("")
	for _, a := range []struct{ user, pw, role string }{
		{"admin", "adminpw", mkadmin.RoleAdmin},
		{"editor", "editorpw", mkadmin.RoleEditor},
		{"viewer", "viewerpw", mkadmin.RoleReadOnly},
	} {
		if _, err := store.Create(a.user, a.pw, a.role); err != nil {
			t.Fatalf("create %s: %v", a.user, err)
		}
	}
	srv, _, _ := newFeatureFixture(t, func(c *Config) {
		c.NoAuth = false
		c.Accounts = store
		c.LoginMaxAttempts = 2
		c.LoginLockout = 400 * time.Millisecond
		c.LoginWindow = time.Minute
	})
	loginAs := func(user, pw string) *testClient {
		c := newTestClient(t, srv.URL)
		if st := c.login(user, pw); st != 200 {
			t.Fatalf("login %s status=%d", user, st)
		}
		return c
	}
	// Viewer (readonly role).
	viewer := loginAs("viewer", "viewerpw")
	status, data := viewer.jsonReq("GET", "/api/v1/me", nil)
	if status != 200 {
		t.Fatalf("viewer me status=%d", status)
	}
	me := decodeMap(t, data)
	if me["role"] != "readonly" || me["can_write"] != false || me["can_admin"] != false {
		t.Fatalf("viewer me: %v", me)
	}
	if status, _ := viewer.jsonReq("POST", "/api/v1/query", map[string]any{"sql": "INSERT INTO users (name) VALUES ('x')"}); status != 403 {
		t.Fatalf("viewer write query status=%d, want 403", status)
	}
	if status, _ := viewer.jsonReq("POST", "/api/v1/tables/users/rows", map[string]any{"values": map[string]any{"name": "x"}}); status != 403 {
		t.Fatalf("viewer insert status=%d, want 403", status)
	}
	if status, _ := viewer.jsonReq("POST", "/api/v1/backup", map[string]any{}); status != 403 {
		t.Fatalf("viewer backup status=%d, want 403", status)
	}
	if status, _ := viewer.jsonReq("GET", "/api/v1/admin/accounts", nil); status != 403 {
		t.Fatalf("viewer accounts status=%d, want 403", status)
	}
	if status, _ := viewer.jsonReq("GET", "/api/v1/audit", nil); status != 403 {
		t.Fatalf("viewer audit status=%d, want 403", status)
	}
	if status, _ := viewer.jsonReq("GET", "/api/v1/tables/users/rows?limit=10", nil); status != 200 {
		t.Fatalf("viewer rows status=%d, want 200", status)
	}
	if status, _ := viewer.jsonReq("POST", "/api/v1/query", map[string]any{"sql": "SELECT COUNT(*) FROM users"}); status != 200 {
		t.Fatalf("viewer select status=%d, want 200", status)
	}
	// Editor can write but not administer.
	editor := loginAs("editor", "editorpw")
	if status, data := editor.jsonReq("POST", "/api/v1/query", map[string]any{"sql": "INSERT INTO users (name) VALUES ('carol')"}); status != 200 || strings.Contains(string(data), `"error"`) {
		t.Fatalf("editor insert status=%d body=%s", status, data)
	}
	if status, _ := editor.jsonReq("POST", "/api/v1/backup", map[string]any{}); status != 403 {
		t.Fatalf("editor backup status=%d, want 403", status)
	}
	if status, _ := editor.jsonReq("GET", "/api/v1/admin/accounts", nil); status != 403 {
		t.Fatalf("editor accounts status=%d, want 403", status)
	}
	// Admin manages accounts.
	admin := loginAs("admin", "adminpw")
	status, data = admin.jsonReq("GET", "/api/v1/admin/accounts", nil)
	if status != 200 {
		t.Fatalf("admin accounts status=%d body=%s", status, data)
	}
	al := decodeMap(t, data)
	if al["multi_user"] != true || len(al["accounts"].([]any)) != 3 {
		t.Fatalf("accounts list: %s", data)
	}
	status, data = admin.jsonReq("POST", "/api/v1/admin/accounts", map[string]any{"username": "temp", "password": "tpw", "role": "editor"})
	if status != 200 {
		t.Fatalf("create account status=%d body=%s", status, data)
	}
	if status, _ := admin.jsonReq("POST", "/api/v1/admin/accounts", map[string]any{"username": "temp", "password": "tpw", "role": "editor"}); status != 409 {
		t.Fatalf("duplicate account status=%d, want 409", status)
	}
	status, data = admin.jsonReq("PUT", "/api/v1/admin/accounts/temp", map[string]any{"role": "admin"})
	if status != 200 {
		t.Fatalf("update account status=%d body=%s", status, data)
	}
	status, data = admin.jsonReq("DELETE", "/api/v1/admin/accounts/temp", nil)
	if status != 200 {
		t.Fatalf("delete account status=%d body=%s", status, data)
	}
	// Cannot delete the signed-in account.
	if status, _ := admin.jsonReq("DELETE", "/api/v1/admin/accounts/admin", nil); status != 400 {
		t.Fatalf("self delete status=%d, want 400", status)
	}
	// Login lockout.
	bad := newTestClient(t, srv.URL)
	if st := bad.login("viewer", "wrong"); st != 401 {
		t.Fatalf("wrong login 1 status=%d", st)
	}
	if st := bad.login("viewer", "wrong"); st != 401 {
		t.Fatalf("wrong login 2 status=%d", st)
	}
	if st := bad.login("viewer", "viewerpw"); st != 429 {
		t.Fatalf("locked login status=%d, want 429", st)
	}
	time.Sleep(500 * time.Millisecond)
	if st := bad.login("viewer", "viewerpw"); st != 200 {
		t.Fatalf("post-lockout login status=%d, want 200", st)
	}
}

func TestAlterTableHTTP(t *testing.T) {
	srv, _, _ := newFeatureFixture(t, nil)
	c := newTestClient(t, srv.URL)
	c.establishNoAuth()
	alter := func(body map[string]any) (int, []byte) {
		return c.jsonReq("POST", "/api/v1/tables/users/alter", body)
	}
	structure := func(table string) map[string]any {
		st, data := c.jsonReq("GET", "/api/v1/tables/"+table+"/structure", nil)
		if st != 200 {
			t.Fatalf("structure %s status=%d body=%s", table, st, data)
		}
		return decodeMap(t, data)
	}
	hasColumn := func(st map[string]any, name string) bool {
		for _, raw := range st["columns"].([]any) {
			if raw.(map[string]any)["name"] == name {
				return true
			}
		}
		return false
	}

	// Fixed-width TEXT/BLOB/JSON/ENUM/SET/geometry types (optional fixed width).
	typeCases := []struct {
		name     string
		spec     map[string]any
		wantType string
	}{
		{"bio", map[string]any{"name": "bio", "type": "TEXT", "length": "64", "nullable": true}, "text(64)"},
		{"body", map[string]any{"name": "body", "type": "TEXT", "nullable": true}, "text"},
		{"tiny", map[string]any{"name": "tiny", "type": "TINYTEXT", "nullable": true}, "tinytext"},
		{"payload", map[string]any{"name": "payload", "type": "BLOB", "length": "32", "nullable": true}, "blob(32)"},
		{"doc", map[string]any{"name": "doc", "type": "JSON", "length": "128", "nullable": true}, "json(128)"},
		{"status", map[string]any{"name": "status", "type": "ENUM", "values": []string{"red", "green"}, "nullable": true}, "enum("},
		{"tags", map[string]any{"name": "tags", "type": "SET", "values": []string{"a", "b"}, "nullable": true}, "set("},
		{"geo", map[string]any{"name": "geo", "type": "POINT", "length": "64", "nullable": true}, "point(64)"},
		{"g2", map[string]any{"name": "g2", "type": "GEOMETRYCOLLECTION", "nullable": true}, "geometrycollection"},
	}
	for _, tc := range typeCases {
		status, data := alter(map[string]any{"action": "add_column", "column": tc.spec})
		if status != 200 {
			t.Fatalf("add %s status=%d body=%s", tc.name, status, data)
		}
	}
	st0 := structure("users")
	colTypes := map[string]string{}
	for _, raw := range st0["columns"].([]any) {
		col := raw.(map[string]any)
		colTypes[col["name"].(string)] = strings.ToLower(col["type"].(string))
	}
	for _, tc := range typeCases {
		if !strings.Contains(colTypes[tc.name], tc.wantType) {
			t.Fatalf("%s type=%q, want substring %q", tc.name, colTypes[tc.name], tc.wantType)
		}
	}
	// Insert and read back a row exercising the new fixed-width types.
	status, data := c.jsonReq("POST", "/api/v1/tables/users/rows", map[string]any{"values": map[string]any{
		"name": "dave", "age": "20", "bio": "hello", "tiny": "x", "payload": "p",
		"doc": `{"a":1}`, "status": "green", "tags": "a,b", "geo": "POINT(1 2)", "g2": "GEOMETRYCOLLECTION EMPTY",
	}})
	if status != 200 {
		t.Fatalf("insert text-family row status=%d body=%s", status, data)
	}
	// Invalid type/width/value specs are rejected.
	for _, spec := range []map[string]any{
		{"action": "add_column", "column": map[string]any{"name": "bad_enum", "type": "ENUM", "nullable": true}},
		{"action": "add_column", "column": map[string]any{"name": "bad_text", "type": "TEXT", "length": "0", "nullable": true}},
		{"action": "add_column", "column": map[string]any{"name": "bad_text2", "type": "TEXT", "length": "MAX", "nullable": true}},
		{"action": "add_column", "column": map[string]any{"name": "bad_set", "type": "SET", "values": []string{}, "nullable": true}},
		{"action": "add_column", "column": map[string]any{"name": "bad_type", "type": "NOTATYPE", "nullable": true}},
	} {
		status, data := alter(spec)
		if status != 400 {
			t.Fatalf("invalid column spec %v: status=%d body=%s", spec["column"], status, data)
		}
	}
	// Add column.
	status, data = alter(map[string]any{"action": "add_column", "column": map[string]any{"name": "note", "type": "CHAR", "length": "16", "nullable": true}})
	if status != 200 {
		t.Fatalf("add column status=%d body=%s", status, data)
	}
	if !hasColumn(structure("users"), "note") {
		t.Fatal("note column not found after add")
	}
	// Duplicate column.
	if status, _ := alter(map[string]any{"action": "add_column", "column": map[string]any{"name": "note", "type": "CHAR", "length": "16"}}); status != 400 {
		t.Fatalf("duplicate add status=%d, want 400", status)
	}
	// Modify column.
	status, data = alter(map[string]any{"action": "modify_column", "column": map[string]any{"name": "age", "type": "BIGINT", "nullable": false, "default": "0"}})
	if status != 200 {
		t.Fatalf("modify column status=%d body=%s", status, data)
	}
	st := structure("users")
	for _, raw := range st["columns"].([]any) {
		col := raw.(map[string]any)
		if col["name"] == "age" {
			if col["type"] != "bigint" || col["nullable"] != false {
				t.Fatalf("modified age column: %v", col)
			}
		}
	}
	// Rename column.
	if status, data := alter(map[string]any{"action": "rename_column", "old_name": "note", "new_name": "memo"}); status != 200 {
		t.Fatalf("rename column status=%d body=%s", status, data)
	}
	if !hasColumn(structure("users"), "memo") {
		t.Fatal("memo column not found after rename")
	}
	// Add index / duplicate / drop.
	if status, data := alter(map[string]any{"action": "add_index", "name": "idx_memo", "columns": []string{"memo"}, "unique": false}); status != 200 {
		t.Fatalf("add index status=%d body=%s", status, data)
	}
	if status, _ := alter(map[string]any{"action": "add_index", "name": "idx_memo", "columns": []string{"memo"}}); status != 400 {
		t.Fatalf("duplicate index status=%d, want 400", status)
	}
	if status, data := alter(map[string]any{"action": "drop_index", "name": "idx_memo"}); status != 200 {
		t.Fatalf("drop index status=%d body=%s", status, data)
	}
	if status, _ := alter(map[string]any{"action": "drop_index", "name": "PRIMARY"}); status != 400 {
		t.Fatalf("drop PRIMARY status=%d, want 400", status)
	}
	// Drop column (a dropped column is validated against the schema).
	if status, data := alter(map[string]any{"action": "drop_column", "name": "memo"}); status != 200 {
		t.Fatalf("drop column status=%d body=%s", status, data)
	}
	if status, _ := alter(map[string]any{"action": "drop_column", "name": "memo"}); status != 400 {
		t.Fatalf("drop missing column status=%d, want 400", status)
	}
	// Truncate and verify rows gone.
	if status, data := alter(map[string]any{"action": "truncate"}); status != 200 {
		t.Fatalf("truncate status=%d body=%s", status, data)
	}
	_, rowsData := c.jsonReq("GET", "/api/v1/tables/users/rows?limit=10&count=1", nil)
	if decodeMap(t, rowsData)["total"].(float64) != 0 {
		t.Fatalf("rows after truncate: %s", rowsData)
	}
	// Unsupported action and invalid type.
	if status, _ := alter(map[string]any{"action": "explode"}); status != 400 {
		t.Fatalf("unknown action status=%d, want 400", status)
	}
	if status, _ := alter(map[string]any{"action": "add_column", "column": map[string]any{"name": "x", "type": "CHAR", "length": "0"}}); status != 400 {
		t.Fatalf("invalid length status=%d, want 400", status)
	}
	// Rename table.
	if status, data := alter(map[string]any{"action": "rename_table", "new_name": "users2"}); status != 200 {
		t.Fatalf("rename table status=%d body=%s", status, data)
	}
	if status, _ := c.jsonReq("GET", "/api/v1/tables/users2/structure", nil); status != 200 {
		t.Fatalf("renamed table structure status=%d", status)
	}
	_, tablesData := c.jsonReq("GET", "/api/v1/tables", nil)
	names := decodeMap(t, tablesData)["tables"].([]any)
	if len(names) != 1 || names[0].(map[string]any)["name"] != "users2" {
		t.Fatalf("tables after rename: %s", tablesData)
	}

	// Read-only servers reject alter.
	roSrv, _, _ := newFeatureFixture(t, func(cfg *Config) { cfg.ReadOnly = true })
	rc := newTestClient(t, roSrv.URL)
	rc.establishNoAuth()
	if status, _ := rc.jsonReq("POST", "/api/v1/tables/users/alter", map[string]any{"action": "truncate"}); status != 403 {
		t.Fatalf("read-only alter status=%d, want 403", status)
	}
}

func TestLiveStreamSlowLogReplicationAndAudit(t *testing.T) {
	root := t.TempDir()
	slowPath := filepath.Join(root, "slow.log")
	slowContent := "# Time: 2026-12-27T10:00:00Z\n" +
		"# Query_time: 0.123456  Lock_time: 0.001000  Rows_sent: 2  Rows_examined: 100\n" +
		"SET timestamp=1700000000;\nSELECT * FROM users WHERE age > 10;\n\n" +
		"# Time: 2026-12-27T10:01:00Z\n" +
		"# Query_time: 0.500000  Lock_time: 0.000000  Rows_sent: 0  Rows_examined: 1000000\n" +
		"SET timestamp=1700000060;\nSELECT COUNT(*) FROM users;\n"
	if err := os.WriteFile(slowPath, []byte(slowContent), 0o644); err != nil {
		t.Fatal(err)
	}
	auditPath := filepath.Join(root, "audit.log")
	srv, _, _ := newFeatureFixture(t, func(c *Config) {
		c.SlowQueryLogPath = slowPath
		c.AuditLogPath = auditPath
		c.AuditLogMaxBytes = 350
	})
	c := newTestClient(t, srv.URL)
	c.establishNoAuth()

	// Slow query log viewer.
	status, data := c.jsonReq("GET", "/api/v1/slowlog?limit=10", nil)
	if status != 200 {
		t.Fatalf("slowlog status=%d body=%s", status, data)
	}
	sl := decodeMap(t, data)
	if sl["enabled"] != true {
		t.Fatalf("slowlog not enabled: %s", data)
	}
	entries := sl["entries"].([]any)
	if len(entries) != 2 {
		t.Fatalf("slowlog entries=%d: %s", len(entries), data)
	}
	first := entries[0].(map[string]any)
	if first["query_time"].(float64) < 0.49 || !strings.Contains(first["sql"].(string), "COUNT(*)") {
		t.Fatalf("slowlog newest entry: %v", first)
	}
	second := entries[1].(map[string]any)
	if second["query_time"].(float64) < 0.12 || second["rows_sent"].(float64) != 2 {
		t.Fatalf("slowlog older entry: %v", second)
	}

	// Replication / binlog endpoint.
	status, data = c.jsonReq("GET", "/api/v1/replication", nil)
	if status != 200 {
		t.Fatalf("replication status=%d body=%s", status, data)
	}
	repl := decodeMap(t, data)
	for _, k := range []string{"master_status", "binary_logs", "binlog_events", "replica_status"} {
		if _, ok := repl[k]; !ok {
			t.Fatalf("replication response missing %q: %s", k, data)
		}
	}

	// SSE live stream first snapshot.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", srv.URL+"/api/v1/status/stream?interval_ms=500", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		t.Fatalf("stream request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("stream status=%d type=%s", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var dataLine string
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			dataLine = strings.TrimPrefix(line, "data: ")
			break
		}
	}
	if dataLine == "" {
		t.Fatal("no SSE data line received")
	}
	var snap map[string]any
	if err := json.Unmarshal([]byte(dataLine), &snap); err != nil {
		t.Fatalf("SSE JSON: %v", err)
	}
	metrics, ok := snap["metrics"].(map[string]any)
	if !ok || len(metrics) == 0 {
		t.Fatalf("SSE metrics missing: %s", dataLine)
	}
	if _, ok := snap["processlist"]; !ok {
		t.Fatalf("SSE processlist missing: %s", dataLine)
	}

	// Audit log writing, rotation, list and manual rotate.
	for i := 0; i < 4; i++ {
		if status, data := c.jsonReq("POST", "/api/v1/query", map[string]any{"sql": "SELECT 1"}); status != 200 {
			t.Fatalf("query %d status=%d body=%s", i, status, data)
		}
	}
	if _, err := os.Stat(auditPath + ".1"); err != nil {
		t.Fatalf("expected rotated audit log .1: %v", err)
	}
	status, data = c.jsonReq("GET", "/api/v1/audit?limit=50", nil)
	if status != 200 {
		t.Fatalf("audit list status=%d body=%s", status, data)
	}
	aud := decodeMap(t, data)
	if aud["enabled"] != true || aud["max_bytes"].(float64) != 350 {
		t.Fatalf("audit meta: %s", data)
	}
	audEntries := aud["entries"].([]any)
	if len(audEntries) == 0 {
		t.Fatalf("no audit entries: %s", data)
	}
	latest := audEntries[0].(map[string]any)
	if latest["path"] != "/api/v1/query" || latest["method"] != "POST" || latest["ok"] != true {
		t.Fatalf("latest audit entry: %v", latest)
	}
	if latest["detail"] != "SELECT 1" {
		t.Fatalf("audit detail: %v", latest["detail"])
	}
	status, data = c.jsonReq("POST", "/api/v1/audit/rotate", map[string]any{})
	if status != 200 {
		t.Fatalf("audit rotate status=%d body=%s", status, data)
	}
	if decodeMap(t, data)["rotated_to"] != auditPath+".1" {
		t.Fatalf("audit rotate response: %s", data)
	}
}
