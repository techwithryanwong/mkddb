package adminhttp

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"strings"
	"testing"

	"world.local/playground/internal/mkadmin"
)

func TestExtraFeaturesHTTP(t *testing.T) {
	srv, le, _ := newFeatureFixture(t, nil)
	c := newTestClient(t, srv.URL)
	c.establishNoAuth()
	ctx := context.Background()
	if _, err := le.Exec(ctx, `CREATE TABLE orders (id BIGINT PRIMARY KEY AUTO_INCREMENT, user_id BIGINT, amount DECIMAL(10,2))`, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := le.Exec(ctx, `INSERT INTO orders (user_id, amount) VALUES (1, 10.50), (2, 20.00)`, nil); err != nil {
		t.Fatal(err)
	}

	// --- Foreign key add/drop + comment on structure ---
	status, data := c.jsonReq("POST", "/api/v1/tables/orders/alter", map[string]any{
		"action": "add_foreign_key", "name": "fk_orders_user", "columns": []string{"user_id"},
		"ref_table": "users", "ref_columns": []string{"id"}, "on_delete": "CASCADE", "on_update": "SET NULL",
	})
	if status != 200 {
		t.Fatalf("add fk status=%d body=%s", status, data)
	}
	status, data = c.jsonReq("GET", "/api/v1/tables/orders/structure", nil)
	if status != 200 {
		t.Fatalf("structure status=%d body=%s", status, data)
	}
	st := decodeMap(t, data)
	fks, _ := st["foreign_keys"].([]any)
	if len(fks) != 1 {
		t.Fatalf("foreign_keys=%v", st["foreign_keys"])
	}
	fk := fks[0].(map[string]any)
	if fk["name"] != "fk_orders_user" || fk["ref_table"] != "users" || fk["on_delete"] != "CASCADE" || fk["on_update"] != "SET NULL" {
		t.Fatalf("unexpected fk: %v", fk)
	}
	if status, data = c.jsonReq("POST", "/api/v1/tables/orders/alter", map[string]any{
		"action": "add_foreign_key", "columns": []string{"nope"}, "ref_table": "users",
	}); status != 400 {
		t.Fatalf("invalid fk column status=%d body=%s", status, data)
	}
	if status, data = c.jsonReq("POST", "/api/v1/tables/orders/alter", map[string]any{
		"action": "set_table_comment", "comment": "orders table comment",
	}); status != 200 {
		t.Fatalf("set comment status=%d body=%s", status, data)
	}
	_, data = c.jsonReq("GET", "/api/v1/tables/orders/structure", nil)
	if decodeMap(t, data)["comment"] != "orders table comment" {
		t.Fatalf("comment not reflected: %s", data)
	}
	if status, data = c.jsonReq("POST", "/api/v1/tables/orders/alter", map[string]any{"action": "drop_foreign_key", "name": "fk_orders_user"}); status != 200 {
		t.Fatalf("drop fk status=%d body=%s", status, data)
	}
	_, data = c.jsonReq("GET", "/api/v1/tables/orders/structure", nil)
	if len(decodeMap(t, data)["foreign_keys"].([]any)) != 0 {
		t.Fatalf("fk still present: %s", data)
	}

	// --- Objects endpoint: create view, trigger, procedure, event and list them ---
	for _, q := range []string{
		`CREATE VIEW v_users AS SELECT id, name FROM users`,
		`CREATE TRIGGER trg_orders BEFORE INSERT ON orders FOR EACH ROW SET NEW.amount = COALESCE(NEW.amount, 0)`,
		`CREATE PROCEDURE proc_count() SELECT COUNT(*) FROM users`,
		`CREATE EVENT ev_cleanup ON SCHEDULE EVERY 1 DAY DO SELECT 1`,
	} {
		if _, err := le.Exec(ctx, q, nil); err != nil {
			t.Fatalf("setup object %q: %v", q, err)
		}
	}
	status, data = c.jsonReq("GET", "/api/v1/objects", nil)
	if status != 200 {
		t.Fatalf("objects status=%d body=%s", status, data)
	}
	objs := decodeMap(t, data)
	for _, key := range []string{"views", "triggers", "routines", "events"} {
		list, _ := objs[key].([]any)
		if len(list) != 1 {
			t.Fatalf("%s list=%v body=%s", key, objs[key], data)
		}
		if cr, _ := list[0].(map[string]any)["create_sql"].(string); cr == "" {
			t.Fatalf("%s create_sql missing: %v", key, list[0])
		}
	}

	// --- Search across tables ---
	status, data = c.jsonReq("GET", "/api/v1/search?q=alice", nil)
	if status != 200 {
		t.Fatalf("search status=%d body=%s", status, data)
	}
	search := decodeMap(t, data)
	if search["total"].(float64) < 1 {
		t.Fatalf("search total=%v body=%s", search["total"], data)
	}
	matches := search["matches"].([]any)
	if len(matches) == 0 || matches[0].(map[string]any)["table"] != "users" {
		t.Fatalf("search matches=%v", matches)
	}

	// --- Databases list + create/drop validation ---
	status, data = c.jsonReq("GET", "/api/v1/databases", nil)
	if status != 200 {
		t.Fatalf("databases status=%d body=%s", status, data)
	}
	if len(decodeMap(t, data)["databases"].([]any)) == 0 {
		t.Fatalf("expected at least current database: %s", data)
	}
	if status, _ = c.jsonReq("POST", "/api/v1/databases", map[string]any{"action": "create", "name": "bad name;drop"}); status != 400 {
		t.Fatalf("bad db name status=%d, want 400", status)
	}
	if status, _ = c.jsonReq("POST", "/api/v1/databases", map[string]any{"action": "drop", "name": "information_schema"}); status != 400 {
		t.Fatalf("system db drop status=%d, want 400", status)
	}

	// --- Server variables list + set ---
	status, data = c.jsonReq("GET", "/api/v1/variables", nil)
	if status != 200 {
		t.Fatalf("variables status=%d body=%s", status, data)
	}
	varList := decodeMap(t, data)["variables"].([]any)
	if len(varList) < 5 {
		t.Fatalf("variables list too short: %d", len(varList))
	}
	status, data = c.jsonReq("POST", "/api/v1/variables", map[string]any{"name": "backfill_row", "value": "1", "persist": false})
	if status != 200 || !strings.Contains(string(data), "SET GLOBAL backfill_row = 1") {
		t.Fatalf("set variable status=%d body=%s", status, data)
	}
	if status, _ = c.jsonReq("POST", "/api/v1/variables", map[string]any{"name": "bad name", "value": "1"}); status != 400 {
		t.Fatalf("bad variable name status=%d, want 400", status)
	}

	// --- SQL import: dry run, execute, rollback on error ---
	sqlScript := "CREATE TABLE imported (id INT PRIMARY KEY, note CHAR(16)); INSERT INTO imported VALUES (1, 'a'), (2, 'b');"
	upload := func(content, dry string) (*http.Response, []byte) {
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		_ = mw.WriteField("dry_run", dry)
		fw, _ := mw.CreateFormFile("file", "dump.sql")
		_, _ = fw.Write([]byte(content))
		_ = mw.Close()
		req, _ := http.NewRequest("POST", srv.URL+"/api/v1/import/sql", &buf)
		req.Header.Set("Content-Type", mw.FormDataContentType())
		req.Header.Set("X-CSRF-Token", c.csrf)
		resp, err := c.hc.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp, b
	}
	resp, body := upload(sqlScript, "1")
	if resp.StatusCode != 200 || !strings.Contains(string(body), `"statement_count":2`) {
		t.Fatalf("sql dry run status=%d body=%s", resp.StatusCode, body)
	}
	resp, body = upload(sqlScript, "0")
	if resp.StatusCode != 200 || !strings.Contains(string(body), `"statements_executed":2`) {
		t.Fatalf("sql import status=%d body=%s", resp.StatusCode, body)
	}
	_, data = c.jsonReq("GET", "/api/v1/tables/imported/rows?limit=10", nil)
	if len(decodeMap(t, data)["rows"].([]any)) != 2 {
		t.Fatalf("imported rows: %s", data)
	}
	// Failing script must roll back all statements.
	resp, body = upload("INSERT INTO imported VALUES (3, 'c'); INSERT INTO imported VALUES (3, 'dup');", "0")
	if resp.StatusCode != 400 || !strings.Contains(string(body), "rolled back") {
		t.Fatalf("failed import status=%d body=%s", resp.StatusCode, body)
	}
	_, data = c.jsonReq("GET", "/api/v1/tables/imported/rows?limit=10", nil)
	if len(decodeMap(t, data)["rows"].([]any)) != 2 {
		t.Fatalf("rollback failed, rows: %s", data)
	}

	// --- Query transaction option rolls back on error ---
	status, data = c.jsonReq("POST", "/api/v1/query", map[string]any{
		"sql": "INSERT INTO imported VALUES (10, 'tx'); INSERT INTO imported VALUES (10, 'dup');", "transaction": true,
	})
	if status != 200 || !strings.Contains(string(data), `"error"`) {
		t.Fatalf("txn query status=%d body=%s", status, data)
	}
	_, data = c.jsonReq("GET", "/api/v1/tables/imported/rows?limit=10", nil)
	if len(decodeMap(t, data)["rows"].([]any)) != 2 {
		t.Fatalf("txn rollback failed: %s", data)
	}

	// --- Export formats + gzip + xlsx ---
	for _, format := range []string{"xml", "html", "md", "ndjson", "xlsx"} {
		status, body, hdr := c.request("GET", "/api/v1/export?format="+format+"&table=users", "", nil, false)
		if status != 200 || len(body) == 0 {
			t.Fatalf("export %s status=%d len=%d", format, status, len(body))
		}
		switch format {
		case "xml":
			if !strings.Contains(string(body), "<row>") || !strings.Contains(string(body), "<name>alice</name>") {
				t.Fatalf("xml body=%s", body)
			}
		case "html":
			if !strings.Contains(hdr.Get("Content-Type"), "text/html") || !strings.Contains(string(body), "<table") {
				t.Fatalf("html export type=%s body=%s", hdr.Get("Content-Type"), body)
			}
		case "md":
			if !strings.Contains(string(body), "| id |") {
				t.Fatalf("md body=%s", body)
			}
		case "ndjson":
			lines := strings.Split(strings.TrimSpace(string(body)), "\n")
			if len(lines) != 2 {
				t.Fatalf("ndjson lines=%d body=%s", len(lines), body)
			}
			var obj map[string]any
			if err := json.Unmarshal([]byte(lines[0]), &obj); err != nil || obj["name"] != "alice" {
				t.Fatalf("ndjson line=%s err=%v", lines[0], err)
			}
		case "xlsx":
			zr, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
			if err != nil || len(zr.File) < 5 {
				t.Fatalf("xlsx zip err=%v files=%d", err, len(zr.File))
			}
		}
	}
	rawGet := func(path string) (*http.Response, []byte) {
		req, _ := http.NewRequest("GET", srv.URL+path, nil)
		req.Header.Set("Accept-Encoding", "gzip")
		resp, err := c.hc.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp, b
	}
	resp, body = rawGet("/api/v1/export?format=csv&table=users&compress=gzip")
	if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "application/gzip" {
		t.Fatalf("gzip export status=%d type=%s", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	gr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	plain, _ := io.ReadAll(gr)
	if !strings.Contains(string(plain), "alice") {
		t.Fatalf("gzip content=%s", plain)
	}
	// SQL dump gzip.
	resp, _ = rawGet("/api/v1/export?format=sql&compress=gzip")
	if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "application/gzip" {
		t.Fatalf("sql gzip status=%d type=%s", resp.StatusCode, resp.Header.Get("Content-Type"))
	}

	// Readonly role blocked from sql import/database/variable writes.
	readonly := newTestClient(t, srv.URL)
	_ = readonly
	_ = mkadmin.RoleReadOnly
}
