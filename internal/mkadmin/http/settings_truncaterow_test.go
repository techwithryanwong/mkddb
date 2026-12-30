package adminhttp

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"world.local/playground/internal/mkadmin"
)

func TestSettingsAndTruncateRowHTTP(t *testing.T) {
	srv, le, _ := newFeatureFixture(t, nil)
	c := newTestClient(t, srv.URL)
	c.establishNoAuth()
	ctx := context.Background()
	qopts := mkadmin.QueryOptions{MaxRows: 100, Timeout: 10 * time.Second}

	// Structure includes backfill fields and slot stats.
	status, data := c.jsonReq("GET", "/api/v1/tables/users/structure", nil)
	if status != 200 {
		t.Fatalf("structure status=%d body=%s", status, data)
	}
	st := decodeMap(t, data)
	if st["has_slot_stats"] != true || st["slots"].(float64) != 2 || st["live_rows"].(float64) != 2 {
		t.Fatalf("structure slot stats: %s", data)
	}
	if st["backfill_row"] != nil || st["backfill_effective"] != false || st["backfill_global"] != false {
		t.Fatalf("structure backfill defaults: %s", data)
	}

	// Per-table backfill override via ALTER action.
	status, data = c.jsonReq("POST", "/api/v1/tables/users/alter", map[string]any{"action": "set_backfill_row", "value": "on"})
	if status != 200 {
		t.Fatalf("set_backfill_row on status=%d body=%s", status, data)
	}
	_, data = c.jsonReq("GET", "/api/v1/tables/users/structure", nil)
	st = decodeMap(t, data)
	if st["backfill_row"] != true || st["backfill_effective"] != true {
		t.Fatalf("structure after override on: %s", data)
	}
	status, data = c.jsonReq("POST", "/api/v1/query", map[string]any{"sql": "SHOW CREATE TABLE users"})
	if status != 200 || !strings.Contains(string(data), "BACKFILL_ROW=1") {
		t.Fatalf("show create after override: status=%d body=%s", status, data)
	}
	if status, _ = c.jsonReq("POST", "/api/v1/tables/users/alter", map[string]any{"action": "set_backfill_row", "value": "inherit"}); status != 200 {
		t.Fatalf("set_backfill_row inherit status=%d", status)
	}
	_, data = c.jsonReq("GET", "/api/v1/tables/users/structure", nil)
	st = decodeMap(t, data)
	if st["backfill_row"] != nil || st["backfill_effective"] != false {
		t.Fatalf("structure after inherit: %s", data)
	}
	if status, _ = c.jsonReq("POST", "/api/v1/tables/users/alter", map[string]any{"action": "set_backfill_row", "value": "bogus"}); status != 400 {
		t.Fatalf("invalid backfill value status=%d, want 400", status)
	}

	// Global settings GET/POST.
	status, data = c.jsonReq("GET", "/api/v1/settings", nil)
	if status != 200 {
		t.Fatalf("get settings status=%d body=%s", status, data)
	}
	got := decodeMap(t, data)
	settings := got["settings"].(map[string]any)
	if settings["backfill_row"] != false || settings["truncaterow_on_compact"] != false {
		t.Fatalf("default global settings: %s", data)
	}
	status, data = c.jsonReq("POST", "/api/v1/settings", map[string]any{
		"backfill_row":           true,
		"truncaterow_on_compact": true,
		"persist":                true,
	})
	if status != 200 {
		t.Fatalf("set settings status=%d body=%s", status, data)
	}
	got = decodeMap(t, data)
	settings = got["settings"].(map[string]any)
	if settings["backfill_row"] != true || settings["truncaterow_on_compact"] != true {
		t.Fatalf("updated global settings: %s", data)
	}
	if _, err := os.Stat(filepath.Join(le.Dir(), "mysqld-auto.json")); err != nil {
		t.Fatalf("persist file missing: %v", err)
	}
	if status, _ = c.jsonReq("POST", "/api/v1/settings", map[string]any{}); status != 400 {
		t.Fatalf("empty settings status=%d, want 400", status)
	}
	// Verify backfill_row actually affects local inserts (fixture users ids 1,2).
	if _, err := le.Exec(ctx, `DELETE FROM users WHERE id = 1`, nil); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := le.Exec(ctx, `INSERT INTO users (name, email, age) VALUES ('carol', 'c@example.com', 40)`, nil); err != nil {
		t.Fatalf("insert: %v", err)
	}
	rs, err := le.Query(ctx, `SELECT id, name FROM users ORDER BY id`, nil, qopts)
	if err != nil {
		t.Fatalf("query users: %v", err)
	}
	if len(rs.Rows) != 2 || rs.Rows[0][0] != int64(1) || rs.Rows[0][1] != "carol" {
		t.Fatalf("backfill reuse rows: %v", rs.Rows)
	}

	// TRUNCATEROW endpoint compacts rows/ids and shrinks the file.
	if _, err := le.Exec(ctx, `CREATE TABLE sparse (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(8))`, nil); err != nil {
		t.Fatalf("create sparse: %v", err)
	}
	if _, err := le.Exec(ctx, `INSERT INTO sparse (id, v) VALUES (2,'a'),(7,'b')`, nil); err != nil {
		t.Fatalf("insert sparse: %v", err)
	}
	before := fileSize(t, filepath.Join(le.Dir(), "sparse.fdb"))
	status, data = c.jsonReq("POST", "/api/v1/tables/sparse/truncaterow", map[string]any{})
	if status != 200 {
		t.Fatalf("truncaterow status=%d body=%s", status, data)
	}
	rep := decodeMap(t, data)
	if rep["changed"] != true || rep["applied"] != true || rep["ids_remapped"].(float64) != 2 ||
		rep["slots_before"].(float64) != 7 || rep["slots_after"].(float64) != 2 {
		t.Fatalf("truncaterow report: %s", data)
	}
	after := fileSize(t, filepath.Join(le.Dir(), "sparse.fdb"))
	if after >= before {
		t.Fatalf("fdb did not shrink: %d -> %d", before, after)
	}
	queries, err := le.Query(ctx, `SELECT id, v FROM sparse ORDER BY id`, nil, qopts)
	if err != nil || len(queries.Rows) != 2 || queries.Rows[0][0] != int64(1) || queries.Rows[1][0] != int64(2) {
		t.Fatalf("compacted sparse rows: %v err=%v", queries, err)
	}
	// Alter action form also works.
	if _, err := le.Exec(ctx, `INSERT INTO sparse (id, v) VALUES (5,'c')`, nil); err != nil {
		t.Fatalf("insert sparse2: %v", err)
	}
	status, data = c.jsonReq("POST", "/api/v1/tables/sparse/alter", map[string]any{"action": "truncaterow"})
	if status != 200 {
		t.Fatalf("alter truncaterow status=%d body=%s", status, data)
	}
	queries, err = le.Query(ctx, `SELECT id, v FROM sparse ORDER BY id`, nil, qopts)
	if err != nil || len(queries.Rows) != 3 || queries.Rows[2][0] != int64(3) {
		t.Fatalf("alter truncaterow rows: %v err=%v", queries, err)
	}

	// Read-only server rejects truncaterow and settings POST.
	roSrv, _, _ := newFeatureFixture(t, func(cfg *Config) { cfg.ReadOnly = true })
	rc := newTestClient(t, roSrv.URL)
	rc.establishNoAuth()
	if status, _ := rc.jsonReq("POST", "/api/v1/tables/users/truncaterow", map[string]any{}); status != 403 {
		t.Fatalf("read-only truncaterow status=%d, want 403", status)
	}
	if status, _ := rc.jsonReq("POST", "/api/v1/settings", map[string]any{"backfill_row": true}); status != 403 {
		t.Fatalf("read-only settings status=%d, want 403", status)
	}
	if status, _ := rc.jsonReq("GET", "/api/v1/settings", nil); status != 200 {
		t.Fatalf("read-only get settings status=%d, want 200", status)
	}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return st.Size()
}
