package adminhttp

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"world.local/playground/internal/mkadmin"
)

func exportCellString(v any) string {
	switch x := v.(type) {
	case nil:
		return `\N`
	case string:
		return x
	case []byte:
		return string(x)
	case bool:
		if x {
			return "1"
		}
		return "0"
	case fmt.Stringer:
		return x.String()
	default:
		return fmt.Sprint(x)
	}
}

func normalizeHeader(h string) string {
	return strings.TrimSpace(strings.TrimPrefix(h, "\ufeff"))
}

func checkCSVHeader(header []string, st *mkadmin.TableStructure) (unknown []string, missing []string) {
	known := map[string]bool{}
	for _, c := range st.Columns {
		known[strings.ToLower(c.Name)] = true
	}
	present := map[string]bool{}
	for _, h := range header {
		lh := strings.ToLower(normalizeHeader(h))
		if !known[lh] {
			unknown = append(unknown, normalizeHeader(h))
		}
		present[lh] = true
	}
	for _, c := range st.Columns {
		if !c.Nullable && !c.AutoIncrement && c.Default == nil && !present[strings.ToLower(c.Name)] {
			missing = append(missing, c.Name)
		}
	}
	return unknown, missing
}

func (s *Server) handleImportCSV(w http.ResponseWriter, r *http.Request) {
	if s.writeForbidden(w, r) {
		return
	}
	ctx := r.Context()
	r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxUploadBytes+8<<20)
	if err := r.ParseMultipartForm(8 << 20); err != nil {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "invalid multipart form: " + err.Error()})
		return
	}
	tableParam := r.FormValue("table")
	if tableParam == "" {
		tableParam = r.URL.Query().Get("table")
	}
	if tableParam == "" {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "table is required"})
		return
	}
	canonical, err := s.resolveTable(ctx, tableParam)
	if err != nil {
		writeServerError(w, err)
		return
	}
	setAuditDetail(r, "import table="+canonical)
	file, hdr, err := r.FormFile("file")
	if err != nil {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "file field is required: " + err.Error()})
		return
	}
	defer file.Close()
	_ = hdr
	data, err := io.ReadAll(io.LimitReader(file, s.cfg.MaxUploadBytes+1))
	if err != nil {
		writeServerError(w, err)
		return
	}
	if int64(len(data)) > s.cfg.MaxUploadBytes {
		writeError(w, http.StatusRequestEntityTooLarge, &mkadmin.SQLAdminError{Message: fmt.Sprintf("upload exceeds limit of %d bytes", s.cfg.MaxUploadBytes)})
		return
	}
	setAuditDetail(r, fmt.Sprintf("import table=%s bytes=%d", canonical, len(data)))
	st, err := mkadmin.GetTableStructure(ctx, s.cfg.Engine, canonical)
	if err != nil {
		writeServerError(w, err)
		return
	}
	cr := csv.NewReader(bytes.NewReader(data))
	cr.FieldsPerRecord = -1
	header, herr := cr.Read()
	if herr != nil {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "CSV header: " + herr.Error()})
		return
	}
	unknown, missing := checkCSVHeader(header, st)
	if len(unknown) > 0 {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "unknown CSV columns: " + strings.Join(unknown, ", ")})
		return
	}
	if len(missing) > 0 {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "CSV is missing required columns: " + strings.Join(missing, ", ")})
		return
	}
	dryRun := r.FormValue("dry_run") == "1" || r.FormValue("dry_run") == "true"
	if dryRun {
		preview := [][]any{}
		for len(preview) < 20 {
			rec, rerr := cr.Read()
			if rerr == io.EOF || rerr != nil {
				break
			}
			row := make([]any, len(rec))
			for i := range rec {
				row[i] = rec[i]
			}
			preview = append(preview, row)
		}
		cols := make([]string, len(header))
		for i := range header {
			cols[i] = normalizeHeader(header[i])
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"dry_run":          true,
			"table":            canonical,
			"columns":          cols,
			"preview":          preview,
			"unknown_columns":  []string{},
			"missing_required": []string{},
			"csv":              true,
		})
		return
	}
	rows, err := s.cfg.Engine.ImportCSV(ctx, canonical, bytes.NewReader(data))
	if err != nil {
		writeServerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"table":         canonical,
		"rows_affected": rows,
	})
}

func sanitizeFilename(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	out := b.String()
	if out == "" {
		return "export"
	}
	return out
}

func (s *Server) handleExport(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	q := r.URL.Query()
	format := strings.ToLower(q.Get("format"))
	if format == "" {
		format = "csv"
	}
	switch format {
	case "csv", "tsv", "json", "sql":
	default:
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "unsupported export format (use csv, tsv, json, or sql)"})
		return
	}
	eng := s.cfg.Engine
	if format == "sql" {
		s.exportSQL(w, r, ctx, q)
		return
	}
	tableParam := q.Get("table")
	if tableParam == "" {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "table is required"})
		return
	}
	canonical, err := s.resolveTable(ctx, tableParam)
	if err != nil {
		writeServerError(w, err)
		return
	}
	ext := format
	ctype := "text/csv; charset=utf-8"
	switch format {
	case "tsv":
		ctype = "text/tab-separated-values; charset=utf-8"
	case "json":
		ctype = "application/json; charset=utf-8"
	}
	w.Header().Set("Content-Type", ctype)
	w.Header().Set("Content-Disposition", `attachment; filename="`+sanitizeFilename(canonical)+`.`+ext+`"`)
	w.Header().Set("Cache-Control", "no-store")
	sqlText := "SELECT * FROM " + mkadmin.QuoteIdent(canonical)
	switch format {
	case "csv", "tsv":
		var cw *csv.Writer
		if format == "tsv" {
			cw = csv.NewWriter(w)
			cw.Comma = '\t'
		} else {
			cw = csv.NewWriter(w)
		}
		err = eng.Stream(ctx, sqlText, nil, mkadmin.StreamHandler{
			OnColumns: func(cols []string) error {
				return cw.Write(cols)
			},
			OnRow: func(row []any) error {
				rec := make([]string, len(row))
				for i := range row {
					rec[i] = exportCellString(row[i])
				}
				return cw.Write(rec)
			},
		})
		if err == nil {
			cw.Flush()
			err = cw.Error()
		}
	case "json":
		var jsonCols []string
		rowsWritten := 0
		_, _ = w.Write([]byte("[\n"))
		err = eng.Stream(ctx, sqlText, nil, mkadmin.StreamHandler{
			OnColumns: func(cols []string) error {
				jsonCols = append([]string(nil), cols...)
				return nil
			},
			OnRow: func(row []any) error {
				var buf bytes.Buffer
				if rowsWritten > 0 {
					buf.WriteString(",\n")
				}
				buf.WriteByte('{')
				for i, v := range row {
					if i > 0 {
						buf.WriteByte(',')
					}
					name := ""
					if i < len(jsonCols) {
						name = jsonCols[i]
					}
					kb, _ := json.Marshal(name)
					buf.Write(kb)
					buf.WriteByte(':')
					vb, jerr := json.Marshal(v)
					if jerr != nil {
						return jerr
					}
					buf.Write(vb)
				}
				buf.WriteByte('}')
				rowsWritten++
				_, werr := w.Write(buf.Bytes())
				return werr
			},
		})
		if rowsWritten > 0 {
			_, _ = w.Write([]byte("\n"))
		}
		_, _ = w.Write([]byte("]\n"))
		if err != nil {
			return
		}
	}
}

func (s *Server) exportSQL(w http.ResponseWriter, r *http.Request, ctx context.Context, q map[string][]string) {
	eng := s.cfg.Engine
	get := func(k string) string {
		if v := q[k]; len(v) > 0 {
			return strings.TrimSpace(v[0])
		}
		return ""
	}
	tables, err := mkadmin.ListTables(ctx, eng)
	if err != nil {
		writeServerError(w, err)
		return
	}
	var targets []string
	if t := get("table"); t != "" {
		info, ok := mkadmin.FindTableInfo(tables, t)
		if !ok {
			writeError(w, http.StatusNotFound, &mkadmin.SQLAdminError{Code: 1146, State: "42S02", Message: fmt.Sprintf("table %q does not exist", t)})
			return
		}
		targets = []string{info.Name}
	} else if ts := get("tables"); ts != "" {
		for _, part := range strings.Split(ts, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			info, ok := mkadmin.FindTableInfo(tables, part)
			if !ok {
				writeError(w, http.StatusNotFound, &mkadmin.SQLAdminError{Code: 1146, State: "42S02", Message: fmt.Sprintf("table %q does not exist", part)})
				return
			}
			targets = append(targets, info.Name)
		}
	} else {
		for _, t := range tables {
			if strings.EqualFold(t.Type, "VIEW") {
				continue
			}
			targets = append(targets, t.Name)
		}
	}
	if len(targets) == 0 {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "no tables to export"})
		return
	}
	// Fetch DDL before writing headers so errors can be reported as JSON.
	creates := make(map[string]string, len(targets))
	for _, t := range targets {
		ct, err := eng.Query(ctx, "SHOW CREATE TABLE "+mkadmin.QuoteIdent(t), nil, mkadmin.QueryOptions{MaxRows: 1, Timeout: s.cfg.QueryTimeout})
		if err != nil {
			writeServerError(w, err)
			return
		}
		if len(ct.Rows) == 0 || len(ct.Rows[0]) < 2 {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("no DDL for table %s", t)})
			return
		}
		creates[t] = exportCellString(ct.Rows[0][1])
	}
	name := "database"
	if len(targets) == 1 {
		name = targets[0]
	}
	w.Header().Set("Content-Type", "application/sql; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="`+sanitizeFilename(name)+`.sql"`)
	w.Header().Set("Cache-Control", "no-store")
	for _, t := range targets {
		create := strings.TrimSpace(creates[t])
		fmt.Fprintf(w, "DROP TABLE IF EXISTS %s;\n%s", mkadmin.QuoteIdent(t), create)
		if !strings.HasSuffix(create, ";") {
			fmt.Fprint(w, ";")
		}
		fmt.Fprint(w, "\n\n")
		var cols []string
		var batch [][]any
		prefix := ""
		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			var b strings.Builder
			b.WriteString(prefix)
			for i, row := range batch {
				if i > 0 {
					b.WriteByte(',')
				}
				b.WriteByte('(')
				for j, v := range row {
					if j > 0 {
						b.WriteByte(',')
					}
					b.WriteString(mkadmin.SQLValueLiteral(v))
				}
				b.WriteByte(')')
			}
			b.WriteString(";\n")
			batch = batch[:0]
			_, werr := w.Write([]byte(b.String()))
			return werr
		}
		err := eng.Stream(ctx, "SELECT * FROM "+mkadmin.QuoteIdent(t), nil, mkadmin.StreamHandler{
			OnColumns: func(c []string) error {
				cols = c
				quoted := make([]string, len(c))
				for i := range c {
					quoted[i] = mkadmin.QuoteIdent(c[i])
				}
				prefix = "INSERT INTO " + mkadmin.QuoteIdent(t) + " (" + strings.Join(quoted, ", ") + ") VALUES "
				return nil
			},
			OnRow: func(row []any) error {
				batch = append(batch, row)
				if len(batch) >= 100 {
					return flush()
				}
				return nil
			},
		})
		if err != nil {
			return
		}
		if err := flush(); err != nil {
			return
		}
		fmt.Fprint(w, "\n")
		_ = cols
	}
}
