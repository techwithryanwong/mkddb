package adminhttp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkadmin"
)

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	eng := s.cfg.Engine
	resp := map[string]any{
		"version":        s.cfg.Version,
		"engine":         eng.Kind(),
		"label":          eng.Label(),
		"capabilities":   eng.Capabilities(),
		"read_only":      s.cfg.ReadOnly,
		"server_version": mkadmin.ServerVersion(ctx, eng),
	}
	tables, err := mkadmin.ListTables(ctx, eng)
	if err != nil {
		resp["tables_error"] = errorPayload(err)
	}
	viewCount := 0
	for _, t := range tables {
		if strings.EqualFold(t.Type, "VIEW") {
			viewCount++
		}
	}
	resp["table_count"] = len(tables) - viewCount
	resp["view_count"] = viewCount
	if le, ok := eng.(*mkadmin.LocalEngine); ok {
		files, total, err := le.DiskFiles()
		if err == nil {
			resp["disk"] = map[string]any{
				"dir":              le.Dir(),
				"total_bytes":      total,
				"files":            files,
				"history_disabled": le.HistoryDisabled(),
			}
		}
		resp["metrics"] = le.MetricsSnapshot()
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleListTables(w http.ResponseWriter, r *http.Request) {
	tables, err := mkadmin.ListTables(r.Context(), s.cfg.Engine)
	if err != nil {
		writeServerError(w, err)
		return
	}
	if tables == nil {
		tables = []mkadmin.TableInfo{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"tables": tables})
}

func (s *Server) resolveTable(ctx context.Context, name string) (string, error) {
	tables, err := mkadmin.ListTables(ctx, s.cfg.Engine)
	if err != nil {
		return "", err
	}
	info, ok := mkadmin.FindTableInfo(tables, name)
	if !ok {
		return "", &mkadmin.SQLAdminError{Code: 1146, State: "42S02", Message: fmt.Sprintf("table %q does not exist", name)}
	}
	return info.Name, nil
}

func (s *Server) handleStructure(w http.ResponseWriter, r *http.Request) {
	st, err := mkadmin.GetTableStructure(r.Context(), s.cfg.Engine, r.PathValue("name"))
	if err != nil {
		writeServerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleRows(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	canonical, err := s.resolveTable(ctx, r.PathValue("name"))
	if err != nil {
		writeServerError(w, err)
		return
	}
	q := r.URL.Query()
	limit := 100
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "limit must be a positive integer"})
			return
		}
		limit = n
	}
	if limit > 1000 {
		limit = 1000
	}
	offset := 0
	if v := q.Get("offset"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "offset must be a non-negative integer"})
			return
		}
		offset = n
	}
	whereRaw := strings.TrimSpace(q.Get("where"))
	order := strings.TrimSpace(q.Get("order"))
	dir := strings.ToLower(strings.TrimSpace(q.Get("dir")))
	if dir != "desc" {
		dir = "asc"
	}
	var orderClause string
	if order != "" {
		st, err := mkadmin.GetTableStructure(ctx, s.cfg.Engine, canonical)
		if err != nil {
			writeServerError(w, err)
			return
		}
		found := ""
		for _, c := range st.Columns {
			if strings.EqualFold(c.Name, order) {
				found = c.Name
				break
			}
		}
		if found == "" {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("unknown sort column %q", order)})
			return
		}
		orderClause = " ORDER BY " + mkadmin.QuoteIdent(found) + " " + strings.ToUpper(dir)
	}
	whereClause := ""
	if whereRaw != "" {
		whereClause = " WHERE (" + whereRaw + ")"
	}
	base := "SELECT * FROM " + mkadmin.QuoteIdent(canonical) + whereClause
	sqlText := base + orderClause + fmt.Sprintf(" LIMIT %d OFFSET %d", limit+1, offset)
	res, err := s.cfg.Engine.Query(ctx, sqlText, nil, mkadmin.QueryOptions{Timeout: s.cfg.QueryTimeout})
	if err != nil {
		writeServerError(w, err)
		return
	}
	hasMore := false
	rows := res.Rows
	if len(rows) > limit {
		rows = rows[:limit]
		hasMore = true
	}
	resp := map[string]any{
		"columns":     res.Columns,
		"rows":        rows,
		"limit":       limit,
		"offset":      offset,
		"has_more":    hasMore,
		"row_count":   len(rows),
		"duration_ms": res.DurationMs,
	}
	if q.Get("count") == "1" || q.Get("count") == "true" {
		cres, cerr := s.cfg.Engine.Query(ctx, "SELECT COUNT(*) FROM "+mkadmin.QuoteIdent(canonical)+whereClause, nil, mkadmin.QueryOptions{Timeout: s.cfg.QueryTimeout})
		if cerr == nil && len(cres.Rows) == 1 && len(cres.Rows[0]) == 1 {
			resp["total"] = int64Of(cres.Rows[0][0])
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

func int64Of(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case json.Number:
		n, _ := x.Int64()
		return n
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	default:
		return 0
	}
}

func lookupColumn(st *mkadmin.TableStructure, name string) (mkadmin.ColumnInfo, bool) {
	for _, c := range st.Columns {
		if strings.EqualFold(c.Name, name) {
			return c, true
		}
	}
	return mkadmin.ColumnInfo{}, false
}

func sortedMapKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func (s *Server) handleInsertRow(w http.ResponseWriter, r *http.Request) {
	if s.writeForbidden(w, r) {
		return
	}
	ctx := r.Context()
	canonical, err := s.resolveTable(ctx, r.PathValue("name"))
	if err != nil {
		writeServerError(w, err)
		return
	}
	st, err := mkadmin.GetTableStructure(ctx, s.cfg.Engine, canonical)
	if err != nil {
		writeServerError(w, err)
		return
	}
	var body struct {
		Values map[string]any `json:"values"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeServerError(w, err)
		return
	}
	if len(body.Values) == 0 {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "values is required"})
		return
	}
	keys := sortedMapKeys(body.Values)
	cols := make([]string, 0, len(keys))
	args := make([]any, 0, len(keys))
	placeholders := make([]string, 0, len(keys))
	for _, k := range keys {
		ci, ok := lookupColumn(st, k)
		if !ok {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("unknown column %q", k)})
			return
		}
		cols = append(cols, mkadmin.QuoteIdent(ci.Name))
		placeholders = append(placeholders, "?")
		args = append(args, mkadmin.CoerceValue(body.Values[k], ci.DataType))
	}
	sqlText := "INSERT INTO " + mkadmin.QuoteIdent(canonical) + " (" + strings.Join(cols, ", ") + ") VALUES (" + strings.Join(placeholders, ", ") + ")"
	res, err := s.cfg.Engine.Exec(ctx, sqlText, args)
	if err != nil {
		writeServerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleUpdateRow(w http.ResponseWriter, r *http.Request) {
	if s.writeForbidden(w, r) {
		return
	}
	ctx := r.Context()
	canonical, err := s.resolveTable(ctx, r.PathValue("name"))
	if err != nil {
		writeServerError(w, err)
		return
	}
	st, err := mkadmin.GetTableStructure(ctx, s.cfg.Engine, canonical)
	if err != nil {
		writeServerError(w, err)
		return
	}
	if len(st.PrimaryKey) == 0 {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "table has no primary key; use the SQL console for this update"})
		return
	}
	var body struct {
		Where  map[string]any `json:"where"`
		Values map[string]any `json:"values"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeServerError(w, err)
		return
	}
	if len(body.Values) == 0 {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "values is required"})
		return
	}
	// Validate PK values.
	whereVals := map[string]any{}
	for k, v := range body.Where {
		ci, ok := lookupColumn(st, k)
		if !ok {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("unknown column %q", k)})
			return
		}
		whereVals[strings.ToLower(ci.Name)] = mkadmin.CoerceValue(v, ci.DataType)
	}
	for _, pk := range st.PrimaryKey {
		if _, ok := whereVals[strings.ToLower(pk)]; !ok {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("primary key column %q is required", pk)})
			return
		}
	}
	setCols := []string{}
	setArgs := []any{}
	for _, k := range sortedMapKeys(body.Values) {
		ci, ok := lookupColumn(st, k)
		if !ok {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("unknown column %q", k)})
			return
		}
		setCols = append(setCols, mkadmin.QuoteIdent(ci.Name)+" = ?")
		setArgs = append(setArgs, mkadmin.CoerceValue(body.Values[k], ci.DataType))
	}
	whereParts := []string{}
	args := append([]any{}, setArgs...)
	for _, pk := range st.PrimaryKey {
		whereParts = append(whereParts, mkadmin.QuoteIdent(pk)+" = ?")
		args = append(args, whereVals[strings.ToLower(pk)])
	}
	sqlText := "UPDATE " + mkadmin.QuoteIdent(canonical) + " SET " + strings.Join(setCols, ", ") + " WHERE " + strings.Join(whereParts, " AND ")
	res, err := s.cfg.Engine.Exec(ctx, sqlText, args)
	if err != nil {
		writeServerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleDeleteRow(w http.ResponseWriter, r *http.Request) {
	if s.writeForbidden(w, r) {
		return
	}
	ctx := r.Context()
	canonical, err := s.resolveTable(ctx, r.PathValue("name"))
	if err != nil {
		writeServerError(w, err)
		return
	}
	st, err := mkadmin.GetTableStructure(ctx, s.cfg.Engine, canonical)
	if err != nil {
		writeServerError(w, err)
		return
	}
	if len(st.PrimaryKey) == 0 {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "table has no primary key; use the SQL console for this delete"})
		return
	}
	var body struct {
		Where map[string]any `json:"where"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeServerError(w, err)
		return
	}
	whereVals := map[string]any{}
	for k, v := range body.Where {
		ci, ok := lookupColumn(st, k)
		if !ok {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("unknown column %q", k)})
			return
		}
		whereVals[strings.ToLower(ci.Name)] = mkadmin.CoerceValue(v, ci.DataType)
	}
	whereParts := []string{}
	args := []any{}
	for _, pk := range st.PrimaryKey {
		v, ok := whereVals[strings.ToLower(pk)]
		if !ok {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("primary key column %q is required", pk)})
			return
		}
		whereParts = append(whereParts, mkadmin.QuoteIdent(pk)+" = ?")
		args = append(args, v)
	}
	sqlText := "DELETE FROM " + mkadmin.QuoteIdent(canonical) + " WHERE " + strings.Join(whereParts, " AND ")
	res, err := s.cfg.Engine.Exec(ctx, sqlText, args)
	if err != nil {
		writeServerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SQL         string `json:"sql"`
		MaxRows     int    `json:"max_rows"`
		TimeoutMS   int    `json:"timeout_ms"`
		Transaction bool   `json:"transaction"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeServerError(w, err)
		return
	}
	setAuditDetail(r, body.SQL)
	stmts := mkadmin.SplitStatements(body.SQL)
	if len(stmts) == 0 {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "SQL is empty"})
		return
	}
	if len(stmts) > 100 {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "too many statements (max 100)"})
		return
	}
	for i, stmt := range stmts {
		read, err := mkadmin.ClassifySQL(stmt)
		if err != nil {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("statement %d: %v", i+1, err)})
			return
		}
		if !read && (s.cfg.ReadOnly || !roleAllowsWrite(sessionRole(r))) {
			writeError(w, http.StatusForbidden, &mkadmin.SQLAdminError{Message: "read-only: only SELECT/SHOW/DESCRIBE/EXPLAIN statements are allowed"})
			return
		}
	}
	opts := mkadmin.QueryOptions{MaxRows: s.cfg.MaxRows, Timeout: s.cfg.QueryTimeout}
	if body.MaxRows > 0 {
		if body.MaxRows > 100000 {
			body.MaxRows = 100000
		}
		opts.MaxRows = body.MaxRows
	}
	if body.TimeoutMS > 0 {
		ms := body.TimeoutMS
		if ms > 300000 {
			ms = 300000
		}
		opts.Timeout = time.Duration(ms) * time.Millisecond
	}
	ctx := r.Context()
	results := []*mkadmin.QueryResult{}
	var runErr error
	runBatch := func(batch []string) ([]*mkadmin.QueryResult, error) {
		if br, ok := s.cfg.Engine.(mkadmin.BatchRunner); ok {
			return br.RunBatch(ctx, batch, opts)
		}
		var out []*mkadmin.QueryResult
		for _, stmt := range batch {
			res, err := s.cfg.Engine.Run(ctx, stmt, nil, opts)
			if err != nil {
				return out, err
			}
			out = append(out, res)
		}
		return out, nil
	}
	if body.Transaction {
		results, runErr = runBatch(append(append([]string{"BEGIN"}, stmts...), "COMMIT"))
		if runErr != nil {
			_, _ = runBatch([]string{"ROLLBACK"})
			results = nil
		} else if len(results) >= 2 {
			results = results[1 : len(results)-1]
		}
	} else {
		results, runErr = runBatch(stmts)
	}
	resp := map[string]any{"results": results}
	if body.Transaction {
		resp["transaction"] = true
	}
	if runErr != nil {
		resp["error"] = errorPayload(runErr)
	}
	writeJSON(w, http.StatusOK, resp)
}
