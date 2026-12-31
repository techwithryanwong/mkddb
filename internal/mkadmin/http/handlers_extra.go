package adminhttp

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"time"

	"world.local/playground/internal/mkadmin"
)

func createSQLFromShow(res *mkadmin.QueryResult) string {
	if res == nil || len(res.Rows) == 0 {
		return ""
	}
	row := res.Rows[0]
	for i, c := range res.Columns {
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(c)), "create ") && i < len(row) {
			return cellStringAny(row[i])
		}
	}
	if len(row) >= 2 {
		return cellStringAny(row[1])
	}
	if len(row) == 1 {
		return cellStringAny(row[0])
	}
	return ""
}

func cellStringAny(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(x)
	}
}

func (s *Server) handleObjects(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	eng := s.cfg.Engine
	out := map[string]any{
		"views":    []map[string]any{},
		"triggers": []map[string]any{},
		"routines": []map[string]any{},
		"events":   []map[string]any{},
		"errors":   map[string]string{},
	}
	errs := out["errors"].(map[string]string)
	// Determine current database, if any, to scope information_schema queries.
	cur := ""
	if res, err := eng.Query(ctx, "SELECT DATABASE()", nil, mkadmin.QueryOptions{MaxRows: 1, Timeout: 5 * time.Second}); err == nil && len(res.Rows) > 0 && len(res.Rows[0]) > 0 {
		cur = cellStringAny(res.Rows[0][0])
	}
	schemaCol := "TABLE_SCHEMA"
	scope := func(col string) string {
		if cur != "" {
			return " WHERE " + col + " = " + mkadmin.QuoteStringLiteral(cur)
		}
		return ""
	}
	// Views.
	if res, err := eng.Query(ctx, "SELECT TABLE_NAME, DEFINER, SECURITY_TYPE FROM information_schema.views"+scope(schemaCol)+" ORDER BY TABLE_NAME", nil, mkadmin.QueryOptions{MaxRows: 5000, Timeout: 30 * time.Second}); err != nil {
		errs["views"] = err.Error()
	} else {
		list := []map[string]any{}
		for _, row := range res.Rows {
			name := cellStringAny(row[0])
			item := map[string]any{"name": name}
			if len(row) > 1 {
				item["definer"] = cellStringAny(row[1])
			}
			if len(row) > 2 {
				item["security"] = cellStringAny(row[2])
			}
			if cr, cerr := eng.Query(ctx, "SHOW CREATE VIEW "+mkadmin.QuoteIdent(name), nil, mkadmin.QueryOptions{MaxRows: 1, Timeout: 10 * time.Second}); cerr == nil {
				item["create_sql"] = createSQLFromShow(cr)
			}
			list = append(list, item)
		}
		out["views"] = list
	}
	// Triggers.
	if res, err := eng.Query(ctx, "SELECT TRIGGER_NAME, EVENT_MANIPULATION, EVENT_OBJECT_TABLE, ACTION_TIMING, ACTION_STATEMENT FROM information_schema.triggers"+scope("TRIGGER_SCHEMA")+" ORDER BY TRIGGER_NAME", nil, mkadmin.QueryOptions{MaxRows: 5000, Timeout: 30 * time.Second}); err != nil {
		errs["triggers"] = err.Error()
	} else {
		list := []map[string]any{}
		for _, row := range res.Rows {
			name := cellStringAny(row[0])
			item := map[string]any{"name": name, "event": cellStringAny(row[1]), "table": cellStringAny(row[2]), "timing": cellStringAny(row[3])}
			if len(row) > 4 {
				item["statement"] = cellStringAny(row[4])
			}
			if cr, cerr := eng.Query(ctx, "SHOW CREATE TRIGGER "+mkadmin.QuoteIdent(name), nil, mkadmin.QueryOptions{MaxRows: 1, Timeout: 10 * time.Second}); cerr == nil {
				item["create_sql"] = createSQLFromShow(cr)
			}
			list = append(list, item)
		}
		out["triggers"] = list
	}
	// Stored routines.
	if res, err := eng.Query(ctx, "SELECT ROUTINE_NAME, ROUTINE_TYPE, DATA_TYPE, DEFINER FROM information_schema.routines"+scope("ROUTINE_SCHEMA")+" ORDER BY ROUTINE_NAME", nil, mkadmin.QueryOptions{MaxRows: 5000, Timeout: 30 * time.Second}); err != nil {
		errs["routines"] = err.Error()
	} else {
		list := []map[string]any{}
		for _, row := range res.Rows {
			name := cellStringAny(row[0])
			typ := strings.ToUpper(cellStringAny(row[1]))
			item := map[string]any{"name": name, "type": typ}
			if len(row) > 2 {
				item["data_type"] = cellStringAny(row[2])
			}
			if len(row) > 3 {
				item["definer"] = cellStringAny(row[3])
			}
			showType := "PROCEDURE"
			if typ == "FUNCTION" {
				showType = "FUNCTION"
			}
			if cr, cerr := eng.Query(ctx, "SHOW CREATE "+showType+" "+mkadmin.QuoteIdent(name), nil, mkadmin.QueryOptions{MaxRows: 1, Timeout: 10 * time.Second}); cerr == nil {
				item["create_sql"] = createSQLFromShow(cr)
			}
			list = append(list, item)
		}
		out["routines"] = list
	}
	// Events.
	if res, err := eng.Query(ctx, "SELECT EVENT_NAME, EVENT_TYPE, INTERVAL_VALUE, INTERVAL_FIELD, STATUS, DEFINER FROM information_schema.events"+scope("EVENT_SCHEMA")+" ORDER BY EVENT_NAME", nil, mkadmin.QueryOptions{MaxRows: 5000, Timeout: 30 * time.Second}); err != nil {
		errs["events"] = err.Error()
	} else {
		list := []map[string]any{}
		for _, row := range res.Rows {
			name := cellStringAny(row[0])
			item := map[string]any{"name": name}
			if len(row) > 1 {
				item["type"] = cellStringAny(row[1])
			}
			if len(row) > 2 {
				item["interval_value"] = cellStringAny(row[2])
			}
			if len(row) > 3 {
				item["interval_field"] = cellStringAny(row[3])
			}
			if len(row) > 4 {
				item["status"] = cellStringAny(row[4])
			}
			if len(row) > 5 {
				item["definer"] = cellStringAny(row[5])
			}
			if cr, cerr := eng.Query(ctx, "SHOW CREATE EVENT "+mkadmin.QuoteIdent(name), nil, mkadmin.QueryOptions{MaxRows: 1, Timeout: 10 * time.Second}); cerr == nil {
				item["create_sql"] = createSQLFromShow(cr)
			}
			list = append(list, item)
		}
		out["events"] = list
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if q == "" {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "q query parameter is required"})
		return
	}
	limit := 100
	if v := r.URL.Query().Get("limit"); v != "" {
		var n int
		if _, err := fmt.Sscanf(v, "%d", &n); err == nil && n > 0 {
			limit = n
		}
	}
	if limit > 500 {
		limit = 500
	}
	tables, err := mkadmin.ListTables(ctx, s.cfg.Engine)
	if err != nil {
		writeServerError(w, err)
		return
	}
	needle := "%" + q + "%"
	matches := []map[string]any{}
	total := 0
	for _, t := range tables {
		if total >= limit {
			break
		}
		st, err := mkadmin.GetTableStructure(ctx, s.cfg.Engine, t.Name)
		if err != nil || len(st.Columns) == 0 {
			continue
		}
		var parts []string
		for _, c := range st.Columns {
			parts = append(parts, "CAST("+mkadmin.QuoteIdent(c.Name)+" AS CHAR) LIKE "+mkadmin.QuoteStringLiteral(needle))
		}
		remaining := limit - total
		if remaining > 50 {
			remaining = 50
		}
		sqlText := "SELECT * FROM " + mkadmin.QuoteIdent(st.Name) + " WHERE " + strings.Join(parts, " OR ")
		res, qerr := s.cfg.Engine.Query(ctx, sqlText, nil, mkadmin.QueryOptions{MaxRows: remaining, Timeout: 15 * time.Second})
		if qerr != nil || len(res.Rows) == 0 {
			continue
		}
		total += len(res.Rows)
		matches = append(matches, map[string]any{
			"table":     st.Name,
			"columns":   res.Columns,
			"rows":      res.Rows,
			"truncated": res.Truncated,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"query": q, "total": total, "matches": matches})
}

var simpleIdentRe = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.$-]{0,63}$`)
var serverVarRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)

func (s *Server) handleDatabases(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if r.Method == http.MethodGet {
		res, err := s.cfg.Engine.Query(ctx, "SHOW DATABASES", nil, mkadmin.QueryOptions{MaxRows: 2000, Timeout: 15 * time.Second})
		if err != nil {
			writeServerError(w, err)
			return
		}
		cur := ""
		if cr, cerr := s.cfg.Engine.Query(ctx, "SELECT DATABASE()", nil, mkadmin.QueryOptions{MaxRows: 1, Timeout: 5 * time.Second}); cerr == nil && len(cr.Rows) > 0 && len(cr.Rows[0]) > 0 {
			cur = cellStringAny(cr.Rows[0][0])
		}
		list := []map[string]any{}
		for _, row := range res.Rows {
			if len(row) == 0 {
				continue
			}
			name := cellStringAny(row[0])
			sys := map[string]bool{"information_schema": true, "performance_schema": true, "mysql": true, "sys": true}[strings.ToLower(name)]
			list = append(list, map[string]any{"name": name, "system": sys, "current": strings.EqualFold(name, cur)})
		}
		writeJSON(w, http.StatusOK, map[string]any{"databases": list, "current": cur})
		return
	}
	if s.writeForbidden(w, r) {
		return
	}
	var body struct {
		Action string `json:"action"`
		Name   string `json:"name"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeServerError(w, err)
		return
	}
	name := strings.TrimSpace(body.Name)
	if !simpleIdentRe.MatchString(name) || strings.ContainsAny(name, "`;\x00") {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "invalid database name"})
		return
	}
	lower := strings.ToLower(name)
	switch strings.ToLower(strings.TrimSpace(body.Action)) {
	case "create":
		sqlText := "CREATE DATABASE " + mkadmin.QuoteIdent(name)
		setAuditDetail(r, sqlText)
		res, err := s.cfg.Engine.Exec(ctx, sqlText, nil)
		if err != nil {
			writeServerError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, res)
	case "drop":
		if map[string]bool{"information_schema": true, "performance_schema": true, "mysql": true, "sys": true}[lower] {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "cannot drop a system database"})
			return
		}
		sqlText := "DROP DATABASE " + mkadmin.QuoteIdent(name)
		setAuditDetail(r, sqlText)
		res, err := s.cfg.Engine.Exec(ctx, sqlText, nil)
		if err != nil {
			writeServerError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, res)
	default:
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "action must be create or drop"})
	}
}

func (s *Server) handleVariables(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if r.Method == http.MethodGet {
		res, err := s.cfg.Engine.Query(ctx, "SHOW VARIABLES", nil, mkadmin.QueryOptions{MaxRows: 5000, Timeout: 20 * time.Second})
		if err != nil {
			writeServerError(w, err)
			return
		}
		vars := make([]map[string]string, 0, len(res.Rows))
		for _, row := range res.Rows {
			if len(row) < 2 {
				continue
			}
			vars = append(vars, map[string]string{"name": cellStringAny(row[0]), "value": cellStringAny(row[1])})
		}
		sort.Slice(vars, func(i, j int) bool { return vars[i]["name"] < vars[j]["name"] })
		writeJSON(w, http.StatusOK, map[string]any{"variables": vars})
		return
	}
	if !s.requireAdmin(w, r) || s.writeForbidden(w, r) {
		return
	}
	var body struct {
		Name    string `json:"name"`
		Value   string `json:"value"`
		Persist bool   `json:"persist"`
		Scope   string `json:"scope"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeServerError(w, err)
		return
	}
	name := strings.TrimSpace(body.Name)
	if !serverVarRe.MatchString(name) {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "invalid variable name"})
		return
	}
	scope := strings.ToUpper(strings.TrimSpace(body.Scope))
	if body.Persist {
		scope = "PERSIST"
	}
	if scope == "" {
		scope = "GLOBAL"
	}
	if scope != "GLOBAL" && scope != "PERSIST" && scope != "SESSION" {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "scope must be GLOBAL, PERSIST, or SESSION"})
		return
	}
	val := strings.TrimSpace(body.Value)
	upper := strings.ToUpper(val)
	var literal string
	switch {
	case regexp.MustCompile(`^-?\d+(\.\d+)?$`).MatchString(val):
		literal = val
	case upper == "ON" || upper == "OFF" || upper == "TRUE" || upper == "FALSE" || upper == "DEFAULT" || upper == "NULL":
		literal = upper
	default:
		literal = mkadmin.QuoteStringLiteral(val)
	}
	sqlText := "SET " + scope + " " + name + " = " + literal
	setAuditDetail(r, sqlText)
	res, err := s.cfg.Engine.Exec(ctx, sqlText, nil)
	if err != nil {
		writeServerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "sql": sqlText, "result": res})
}

func (s *Server) handleImportSQL(w http.ResponseWriter, r *http.Request) {
	if s.writeForbidden(w, r) {
		return
	}
	ctx := r.Context()
	var sqlText string
	var dryRun bool
	ct := strings.ToLower(r.Header.Get("Content-Type"))
	if strings.HasPrefix(ct, "multipart/form-data") {
		r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxUploadBytes+8<<20)
		if err := r.ParseMultipartForm(8 << 20); err != nil {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "invalid multipart form: " + err.Error()})
			return
		}
		dryRun = r.FormValue("dry_run") == "1" || r.FormValue("dry_run") == "true"
		file, _, err := r.FormFile("file")
		if err != nil {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "file field is required: " + err.Error()})
			return
		}
		defer file.Close()
		data, rerr := io.ReadAll(io.LimitReader(file, s.cfg.MaxUploadBytes+1))
		if rerr != nil {
			writeServerError(w, rerr)
			return
		}
		if int64(len(data)) > s.cfg.MaxUploadBytes {
			writeError(w, http.StatusRequestEntityTooLarge, &mkadmin.SQLAdminError{Message: fmt.Sprintf("upload exceeds limit of %d bytes", s.cfg.MaxUploadBytes)})
			return
		}
		sqlText = string(data)
	} else {
		data, rerr := io.ReadAll(io.LimitReader(http.MaxBytesReader(w, r.Body, s.cfg.MaxUploadBytes+1), s.cfg.MaxUploadBytes+1))
		if rerr != nil {
			writeServerError(w, rerr)
			return
		}
		if int64(len(data)) > s.cfg.MaxUploadBytes {
			writeError(w, http.StatusRequestEntityTooLarge, &mkadmin.SQLAdminError{Message: fmt.Sprintf("upload exceeds limit of %d bytes", s.cfg.MaxUploadBytes)})
			return
		}
		var body struct {
			SQL    string `json:"sql"`
			DryRun bool   `json:"dry_run"`
		}
		if err := json.Unmarshal(data, &body); err != nil {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "invalid JSON body: " + err.Error()})
			return
		}
		sqlText = body.SQL
		dryRun = body.DryRun
	}
	stmts := mkadmin.SplitStatements(sqlText)
	if len(stmts) == 0 {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "SQL file contains no statements"})
		return
	}
	if len(stmts) > 5000 {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "too many statements (max 5000)"})
		return
	}
	writeCount := 0
	for i, stmt := range stmts {
		read, err := mkadmin.ClassifySQL(stmt)
		if err != nil {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("statement %d: %v", i+1, err)})
			return
		}
		if !read {
			writeCount++
		}
	}
	if dryRun {
		preview := make([]string, 0, 30)
		for i, stmt := range stmts {
			if i >= 30 {
				break
			}
			if len(stmt) > 500 {
				stmt = stmt[:500] + "…"
			}
			preview = append(preview, stmt)
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"dry_run":          true,
			"statement_count":  len(stmts),
			"read_statements":  len(stmts) - writeCount,
			"write_statements": writeCount,
			"preview":          preview,
		})
		return
	}
	// Detect explicit transaction control in the script; if absent, wrap the
	// whole import in a transaction for all-or-nothing behaviour.
	hasTxnControl := false
	for _, stmt := range stmts {
		up := strings.ToUpper(strings.TrimSpace(stmt))
		if up == "BEGIN" || up == "START TRANSACTION" || up == "COMMIT" || up == "ROLLBACK" {
			hasTxnControl = true
			break
		}
	}
	setAuditDetail(r, fmt.Sprintf("import sql statements=%d bytes=%d", len(stmts), len(sqlText)))
	opts := mkadmin.QueryOptions{MaxRows: s.cfg.MaxRows, Timeout: s.cfg.QueryTimeout}
	run := func(batch []string) ([]*mkadmin.QueryResult, error) {
		if br, ok := s.cfg.Engine.(mkadmin.BatchRunner); ok {
			return br.RunBatch(ctx, batch, opts)
		}
		var res []*mkadmin.QueryResult
		for _, stmt := range batch {
			rr, err := s.cfg.Engine.Run(ctx, stmt, nil, opts)
			if err != nil {
				return res, err
			}
			res = append(res, rr)
		}
		return res, nil
	}
	batch := stmts
	if !hasTxnControl {
		batch = append([]string{"BEGIN"}, stmts...)
		batch = append(batch, "COMMIT")
	}
	start := time.Now()
	results, runErr := run(batch)
	if runErr != nil && !hasTxnControl {
		_, _ = run([]string{"ROLLBACK"})
		// Report the statement number where execution stopped.
		idx := len(results)
		if idx >= len(stmts) {
			idx = len(stmts) - 1
		}
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("statement %d: %v (transaction rolled back)", idx+1, runErr)})
		return
	}
	if runErr != nil {
		writeServerError(w, runErr)
		return
	}
	if !hasTxnControl {
		if len(results) >= 2 {
			results = results[1 : len(results)-1]
		}
	}
	var affected int64
	for _, rr := range results {
		affected += rr.RowsAffected
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"statements_executed": len(stmts),
		"rows_affected":       affected,
		"rolled_back":         false,
		"duration_ms":         float64(time.Since(start).Microseconds()) / 1000.0,
	})
}
