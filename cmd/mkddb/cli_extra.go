package main

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb"
	"world.local/playground/internal/mkddb/query"
)

func isReadKind(kind string) bool {
	switch strings.ToLower(kind) {
	case "select", "with_select", "values", "explain", "explain_other", "show", "describe", "desc", "vexplain":
		return true
	}
	return false
}

func sqlLiteral(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case bool:
		if x {
			return "1"
		}
		return "0"
	case int:
		return strconv.FormatInt(int64(x), 10)
	case int8:
		return strconv.FormatInt(int64(x), 10)
	case int16:
		return strconv.FormatInt(int64(x), 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint:
		return strconv.FormatUint(uint64(x), 10)
	case uint8:
		return strconv.FormatUint(uint64(x), 10)
	case uint16:
		return strconv.FormatUint(uint64(x), 10)
	case uint32:
		return strconv.FormatUint(uint64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "NULL"
		}
		return strconv.FormatFloat(f, 'g', -1, 32)
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return "NULL"
		}
		return strconv.FormatFloat(x, 'g', -1, 64)
	case string:
		return quoteSQLString(x)
	case []byte:
		return quoteSQLString(string(x))
	case time.Time:
		return quoteSQLString(x.Format("2006-01-02 15:04:05"))
	case fmt.Stringer:
		return quoteSQLString(x.String())
	default:
		return quoteSQLString(fmt.Sprint(x))
	}
}

func quoteSQLString(s string) string {
	var b strings.Builder
	b.WriteByte('\'')
	for _, r := range s {
		switch r {
		case '\'':
			b.WriteString(`\'`)
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		case 0:
			b.WriteString(`\0`)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('\'')
	return b.String()
}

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

func exportJSONValue(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case []byte:
		return string(x)
	case bool, string, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return x
	case fmt.Stringer:
		return x.String()
	default:
		return fmt.Sprint(x)
	}
}

func runExport(db *mkddb.DB, table, querySQL, format, file string) error {
	switch format {
	case "csv", "tsv", "json", "sql":
	default:
		return fmt.Errorf("unsupported export format %q (use csv, tsv, json, or sql)", format)
	}
	var out *os.File
	if file == "" || file == "-" {
		out = os.Stdout
	} else {
		f, err := os.OpenFile(file, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()
		out = f
	}
	if querySQL != "" {
		if table != "" {
			return fmt.Errorf("use either --table or --query, not both")
		}
		if format == "sql" {
			return fmt.Errorf("export --query supports csv, tsv, or json (not sql)")
		}
		st, err := query.Parse(querySQL)
		if err != nil {
			return err
		}
		if !isReadKind(st.Kind) {
			return fmt.Errorf("export --query requires a read-only query")
		}
		rs, err := db.QueryParams(querySQL)
		if err != nil {
			return err
		}
		if format == "json" {
			return writeJSONExport(out, rs)
		}
		return writeCSVExport(out, rs, format)
	}
	tables := db.TableNames()
	sort.Strings(tables)
	tableExists := func(name string) bool {
		for _, t := range tables {
			if strings.EqualFold(t, name) {
				return true
			}
		}
		return false
	}
	if format == "sql" {
		if table != "" {
			if !tableExists(table) {
				return fmt.Errorf("table %q does not exist", table)
			}
			tables = []string{table}
		}
		for _, t := range tables {
			escaped := strings.ReplaceAll(t, "`", "``")
			ct, err := db.QueryParams("SHOW CREATE TABLE `" + escaped + "`")
			if err != nil {
				return fmt.Errorf("show create table %s: %w", t, err)
			}
			if len(ct.Rows) == 0 || len(ct.Rows[0]) < 2 {
				return fmt.Errorf("show create table %s returned no DDL", t)
			}
			create := strings.TrimSpace(exportCellString(ct.Rows[0][1]))
			if _, err := fmt.Fprintf(out, "DROP TABLE IF EXISTS `%s`;\n%s", escaped, create); err != nil {
				return err
			}
			if !strings.HasSuffix(strings.TrimSpace(create), ";") {
				if _, err := fmt.Fprint(out, ";"); err != nil {
					return err
				}
			}
			if _, err := fmt.Fprint(out, "\n"); err != nil {
				return err
			}
			rs, err := db.QueryParams("SELECT * FROM `" + escaped + "`")
			if err != nil {
				return fmt.Errorf("select %s: %w", t, err)
			}
			if rs == nil || len(rs.Rows) == 0 {
				continue
			}
			cols := make([]string, len(rs.Columns))
			for i, c := range rs.Columns {
				cols[i] = "`" + strings.ReplaceAll(c, "`", "``") + "`"
			}
			prefix := "INSERT INTO `" + escaped + "` (" + strings.Join(cols, ", ") + ") VALUES "
			for start := 0; start < len(rs.Rows); start += 100 {
				end := start + 100
				if end > len(rs.Rows) {
					end = len(rs.Rows)
				}
				var b strings.Builder
				b.WriteString(prefix)
				for i, row := range rs.Rows[start:end] {
					if i > 0 {
						b.WriteByte(',')
					}
					b.WriteByte('(')
					for j := range rs.Columns {
						if j > 0 {
							b.WriteByte(',')
						}
						var v any
						if j < len(row) {
							v = row[j]
						}
						b.WriteString(sqlLiteral(v))
					}
					b.WriteByte(')')
				}
				b.WriteString(";\n")
				if _, err := out.WriteString(b.String()); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if table == "" {
		return fmt.Errorf("export --format %s requires --table TABLE", format)
	}
	if !tableExists(table) {
		return fmt.Errorf("table %q does not exist", table)
	}
	escaped := strings.ReplaceAll(table, "`", "``")
	rs, err := db.QueryParams("SELECT * FROM `" + escaped + "`")
	if err != nil {
		return err
	}
	if format == "json" {
		return writeJSONExport(out, rs)
	}
	return writeCSVExport(out, rs, format)
}

func writeCSVExport(out *os.File, rs *mkddb.ResultSet, format string) error {
	w := csv.NewWriter(out)
	if format == "tsv" {
		w.Comma = '\t'
	}
	if err := w.Write(rs.Columns); err != nil {
		return err
	}
	rec := make([]string, len(rs.Columns))
	for _, row := range rs.Rows {
		for i := range rs.Columns {
			var v any
			if i < len(row) {
				v = row[i]
			}
			rec[i] = exportCellString(v)
		}
		if err := w.Write(rec); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

func writeJSONExport(out *os.File, rs *mkddb.ResultSet) error {
	if _, err := out.WriteString("[\n"); err != nil {
		return err
	}
	for ri, row := range rs.Rows {
		var b strings.Builder
		b.WriteByte('{')
		for ci, col := range rs.Columns {
			if ci > 0 {
				b.WriteByte(',')
			}
			kb, _ := json.Marshal(col)
			b.Write(kb)
			b.WriteByte(':')
			var v any
			if ci < len(row) {
				v = row[ci]
			}
			vb, err := json.Marshal(exportJSONValue(v))
			if err != nil {
				return err
			}
			b.Write(vb)
		}
		b.WriteByte('}')
		if ri+1 < len(rs.Rows) {
			b.WriteByte(',')
		}
		b.WriteByte('\n')
		if _, err := out.WriteString(b.String()); err != nil {
			return err
		}
	}
	_, err := out.WriteString("]\n")
	return err
}

// splitSQLStatements splits a SQL script into individual statements, respecting
// quotes, backticks and comments.
func splitSQLStatements(sql string) []string {
	var stmts []string
	var cur strings.Builder
	n := len(sql)
	flush := func() {
		s := strings.TrimSpace(cur.String())
		if statementMeaningful(s) {
			stmts = append(stmts, s)
		}
		cur.Reset()
	}
	inSingle, inDouble, inBacktick := false, false, false
	i := 0
	for i < n {
		c := sql[i]
		if inSingle || inDouble {
			cur.WriteByte(c)
			if c == '\\' && i+1 < n {
				i++
				cur.WriteByte(sql[i])
			} else if (inSingle && c == '\'') || (inDouble && c == '"') {
				if i+1 < n && sql[i+1] == c {
					i++
					cur.WriteByte(sql[i])
				} else {
					inSingle, inDouble = false, false
				}
			}
			i++
			continue
		}
		if inBacktick {
			cur.WriteByte(c)
			if c == '`' {
				if i+1 < n && sql[i+1] == '`' {
					i++
					cur.WriteByte(sql[i])
				} else {
					inBacktick = false
				}
			}
			i++
			continue
		}
		if c == '-' && i+1 < n && sql[i+1] == '-' && (i+2 >= n || sql[i+2] == ' ' || sql[i+2] == '\t' || sql[i+2] == '\n' || sql[i+2] == '\r') {
			for i < n && sql[i] != '\n' {
				cur.WriteByte(sql[i])
				i++
			}
			continue
		}
		if c == '#' {
			for i < n && sql[i] != '\n' {
				cur.WriteByte(sql[i])
				i++
			}
			continue
		}
		if c == '/' && i+1 < n && sql[i+1] == '*' {
			cur.WriteString("/*")
			i += 2
			for i < n {
				if sql[i] == '*' && i+1 < n && sql[i+1] == '/' {
					cur.WriteString("*/")
					i += 2
					break
				}
				cur.WriteByte(sql[i])
				i++
			}
			continue
		}
		switch c {
		case '\'':
			inSingle = true
			cur.WriteByte(c)
		case '"':
			inDouble = true
			cur.WriteByte(c)
		case '`':
			inBacktick = true
			cur.WriteByte(c)
		case ';':
			flush()
		default:
			cur.WriteByte(c)
		}
		i++
	}
	flush()
	return stmts
}

// statementMeaningful reports whether s contains anything besides whitespace and comments.
func statementMeaningful(s string) bool {
	i, n := 0, len(s)
	for i < n {
		c := s[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			i++
			continue
		}
		if c == '-' && i+1 < n && s[i+1] == '-' {
			for i < n && s[i] != '\n' {
				i++
			}
			continue
		}
		if c == '#' {
			for i < n && s[i] != '\n' {
				i++
			}
			continue
		}
		if c == '/' && i+1 < n && s[i+1] == '*' {
			i += 2
			for i+1 < n && !(s[i] == '*' && s[i+1] == '/') {
				i++
			}
			if i+1 < n {
				i += 2
			}
			continue
		}
		return true
	}
	return false
}

func runImportSQL(db *mkddb.DB, file string) error {
	return runImportSQLWithOptions(db, file, sqlImportOptions{out: os.Stdout})
}

type sqlImportOptions struct {
	autoOptimize bool
	out          io.Writer
}

var reLoadDataTable = regexp.MustCompile(`(?is)^\s*load\s+data\s+(?:local\s+)?infile\b.*?\binto\s+table\s+([^\s(;]+)`)

func extractLoadDataTable(sql string) string {
	m := reLoadDataTable.FindStringSubmatch(sql)
	if m == nil {
		return ""
	}
	return strings.Trim(m[1], "`'\"")
}

func autoOptimizeMeaningful(report *mkddb.TableWidthReport) bool {
	return report != nil && report.Changed && report.BytesSavedPerRow > 0
}

func autoOptimizeAfterBulkLoad(db *mkddb.DB, table string, out io.Writer) error {
	table = strings.TrimSpace(table)
	if table == "" {
		return nil
	}
	if out == nil {
		out = os.Stdout
	}
	dry, err := db.OptimizeTableWidths(table, mkddb.OptimizeWidthOptions{})
	if err != nil {
		return err
	}
	if !autoOptimizeMeaningful(dry) {
		_, _ = fmt.Fprintf(out, "auto-optimize: table %s unchanged (row width %d bytes)\n", dry.Table, dry.OldRowWidth)
		return nil
	}
	applied, err := db.OptimizeTableWidths(table, mkddb.OptimizeWidthOptions{Apply: true})
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "auto-optimize: rebuilt table %s row width %d -> %d bytes (saved %d bytes/row, estimated %d bytes); data file %d -> %d bytes\n",
		applied.Table, applied.OldRowWidth, applied.NewRowWidth, applied.BytesSavedPerRow,
		applied.EstimatedBytesSaved, applied.DataBytesBefore, applied.DataBytesAfter)
	return nil
}

func runImportSQLWithOptions(db *mkddb.DB, file string, opts sqlImportOptions) error {
	var data []byte
	var err error
	if file == "-" {
		data, err = os.ReadFile("/dev/stdin")
	} else {
		data, err = os.ReadFile(file)
	}
	if err != nil {
		return err
	}
	out := opts.out
	if out == nil {
		out = os.Stdout
	}
	stmts := splitSQLStatements(string(data))
	loadedTables := map[string]bool{}
	for i, stmt := range stmts {
		if handled, _, verr := vacuumTombstonesSQL(db, stmt); handled {
			if verr != nil {
				return fmt.Errorf("statement %d: %w", i+1, verr)
			}
			continue
		}
		st, perr := query.Parse(stmt)
		if perr != nil {
			preview := stmt
			if len(preview) > 120 {
				preview = preview[:120] + "..."
			}
			return fmt.Errorf("statement %d: parse error: %w (near %q)", i+1, perr, preview)
		}
		if isReadKind(st.Kind) {
			if _, err := db.QueryParams(stmt); err != nil {
				return fmt.Errorf("statement %d: %w", i+1, err)
			}
			continue
		}
		if _, err := db.ExecParams(stmt); err != nil {
			return fmt.Errorf("statement %d: %w", i+1, err)
		}
		if opts.autoOptimize && st.Kind == "load" {
			if table := extractLoadDataTable(stmt); table != "" {
				loadedTables[strings.ToLower(table)] = true
			}
		}
	}
	if opts.autoOptimize && len(loadedTables) > 0 {
		tables := make([]string, 0, len(loadedTables))
		for t := range loadedTables {
			tables = append(tables, t)
		}
		sort.Strings(tables)
		for _, t := range tables {
			if err := autoOptimizeAfterBulkLoad(db, t, out); err != nil {
				return fmt.Errorf("auto-optimize %s: %w", t, err)
			}
		}
	}
	fmt.Fprintf(out, "%d statement(s) executed\n", len(stmts))
	return nil
}

type fileInfo struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

type tableStatus struct {
	Name     string           `json:"name"`
	RowWidth int              `json:"row_width"`
	Columns  int              `json:"columns"`
	Files    map[string]int64 `json:"files,omitempty"`
}

type statusReport struct {
	Dir            string        `json:"dir"`
	HistoryEnabled bool          `json:"history_enabled"`
	Tables         []tableStatus `json:"tables"`
	Views          int           `json:"views"`
	TotalBytes     int64         `json:"total_bytes"`
	Files          []fileInfo    `json:"files"`
}

func dirFiles(dir string) ([]fileInfo, int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, 0, err
	}
	var files []fileInfo
	var total int64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		files = append(files, fileInfo{Name: e.Name(), Size: info.Size()})
		total += info.Size()
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })
	return files, total, nil
}

func runStatus(db *mkddb.DB, dir string, historyDisabled bool, jsonOut bool) error {
	files, total, err := dirFiles(dir)
	if err != nil {
		return err
	}
	names := db.TableNames()
	sort.Strings(names)
	rep := statusReport{
		Dir:            dir,
		HistoryEnabled: !historyDisabled,
		Views:          len(db.ViewNames()),
		TotalBytes:     total,
		Files:          files,
	}
	for _, name := range names {
		ts := tableStatus{Name: name, Files: map[string]int64{}}
		if sch, err := db.TableSchema(name); err == nil && sch != nil {
			ts.RowWidth = sch.RowWidth
			ts.Columns = len(sch.Columns)
			fdb, wal, hist := mkddb.TableFilePaths(dir, sch)
			for _, p := range []string{fdb, wal, hist} {
				if st, err := os.Stat(p); err == nil {
					ts.Files[filepath.Ext(p)] += st.Size()
				}
			}
		}
		rep.Tables = append(rep.Tables, ts)
	}
	if jsonOut {
		b, _ := json.MarshalIndent(rep, "", "  ")
		fmt.Println(string(b))
		return nil
	}
	fmt.Printf("mkddb status: %s\n", rep.Dir)
	fmt.Printf("tables: %d  views: %d  history: %s  total: %d bytes\n", len(rep.Tables), rep.Views, enabledWord(rep.HistoryEnabled), total)
	for _, t := range rep.Tables {
		fmt.Printf("  table %-24s row_width=%-4d columns=%-3d fdb=%-12d hist=%-12d wal=%d\n", t.Name, t.RowWidth, t.Columns, t.Files[".fdb"], t.Files[".hist"], t.Files[".wal"])
	}
	for _, f := range files {
		if f.Name == "catalog.json" || f.Name == "version" || strings.HasPrefix(f.Name, "binlog") || strings.HasSuffix(f.Name, ".hist") || strings.HasSuffix(f.Name, ".wal") || strings.HasSuffix(f.Name, ".fdb") {
			fmt.Printf("  %-32s %12d\n", f.Name, f.Size)
		}
	}
	return nil
}

func enabledWord(b bool) string {
	if b {
		return "enabled"
	}
	return "disabled"
}

type doctorIssue struct {
	Table   string `json:"table,omitempty"`
	File    string `json:"file,omitempty"`
	Level   string `json:"level"`
	Message string `json:"message"`
}

type doctorReport struct {
	Dir      string        `json:"dir"`
	OK       bool          `json:"ok"`
	Tables   int           `json:"tables"`
	Issues   []doctorIssue `json:"issues"`
	Warnings int           `json:"warnings"`
}

func runDoctor(db *mkddb.DB, dir string, jsonOut bool) error {
	rep := doctorReport{Dir: dir, Issues: []doctorIssue{}}
	add := func(table, file, level, msg string) {
		rep.Issues = append(rep.Issues, doctorIssue{Table: table, File: file, Level: level, Message: msg})
		if level != "error" {
			rep.Warnings++
		}
	}
	// catalog.json must be valid JSON.
	if data, err := os.ReadFile(filepath.Join(dir, "catalog.json")); err != nil {
		if !os.IsNotExist(err) {
			add("", "catalog.json", "error", "read catalog: "+err.Error())
		} else {
			add("", "catalog.json", "warning", "catalog.json not present (empty database)")
		}
	} else {
		var tmp any
		if err := json.Unmarshal(data, &tmp); err != nil {
			add("", "catalog.json", "error", "invalid catalog JSON: "+err.Error())
		}
	}
	names := db.TableNames()
	sort.Strings(names)
	rep.Tables = len(names)
	for _, name := range names {
		sch, err := db.TableSchema(name)
		if err != nil || sch == nil {
			add(name, "", "error", "schema unavailable: "+fmt.Sprint(err))
			continue
		}
		fdb, wal, hist := mkddb.TableFilePaths(dir, sch)
		st, err := os.Stat(fdb)
		if err != nil {
			add(name, filepath.Base(fdb), "error", "missing data file: "+err.Error())
		} else {
			if st.Size() < mkddb.HeaderSize {
				add(name, filepath.Base(fdb), "error", fmt.Sprintf("data file smaller than header (%d bytes)", st.Size()))
			} else if (st.Size()-mkddb.HeaderSize)%int64(sch.RowWidth) != 0 {
				add(name, filepath.Base(fdb), "error", fmt.Sprintf("size %d violates fixed-row math for row_width %d", st.Size(), sch.RowWidth))
			}
			if f, err := os.Open(fdb); err == nil {
				hdr := make([]byte, 64)
				if _, err := f.ReadAt(hdr, 0); err == nil {
					if string(hdr[0:8]) != "FIXDB01\n" {
						add(name, filepath.Base(fdb), "error", "bad data file magic")
					}
					if int(uint32(hdr[12])|uint32(hdr[13])<<8|uint32(hdr[14])<<16|uint32(hdr[15])<<24) != sch.RowWidth {
						add(name, filepath.Base(fdb), "error", "header row width does not match schema")
					}
				}
				_ = f.Close()
			}
		}
		if st, err := os.Stat(hist); err == nil && st.Size() > 0 {
			if err := checkHistorySidecar(hist, sch); err != nil {
				add(name, filepath.Base(hist), "error", err.Error())
			}
		}
		if st, err := os.Stat(wal); err == nil && st.Size() > 0 {
			add(name, filepath.Base(wal), "warning", fmt.Sprintf("WAL is %d bytes (open recovers it; close/checkpoint empties it)", st.Size()))
		}
	}
	if len(names) == 0 {
		rep.OK = true
	}
	rep.OK = true
	for _, iss := range rep.Issues {
		if iss.Level == "error" {
			rep.OK = false
		}
	}
	if jsonOut {
		b, _ := json.MarshalIndent(rep, "", "  ")
		fmt.Println(string(b))
	} else {
		fmt.Printf("mkddb doctor: %s (%d tables)\n", rep.Dir, rep.Tables)
		if len(rep.Issues) == 0 {
			fmt.Println("  OK: no issues found")
		} else {
			for _, iss := range rep.Issues {
				fmt.Printf("  [%s] %s %s: %s\n", iss.Level, iss.Table, iss.File, iss.Message)
			}
		}
	}
	if !rep.OK {
		return fmt.Errorf("doctor found %d error(s)", len(rep.Issues)-rep.Warnings)
	}
	return nil
}

const histSidecarHeaderSize = 16

// checkHistorySidecar validates .hist magic, format version, and record alignment
// for both v1 (fixed full-row pre-images) and v2 (delta records).
func checkHistorySidecar(path string, sch *mkddb.Schema) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read history: %w", err)
	}
	if len(data) == 0 {
		return nil
	}
	if len(data) < histSidecarHeaderSize {
		return fmt.Errorf("history file smaller than header")
	}
	if string(data[:8]) != "FMVCHIST" {
		return fmt.Errorf("bad history file magic")
	}
	switch data[8] {
	case 0, 1:
		return checkHistoryV1(data, sch)
	case 2:
		return checkHistoryV2(data, sch)
	default:
		return fmt.Errorf("unsupported history format version %d", data[8])
	}
}

func checkHistoryV1(data []byte, sch *mkddb.Schema) error {
	recSize := 16 + sch.RowWidth
	if recSize <= 16 {
		return fmt.Errorf("invalid row_width %d", sch.RowWidth)
	}
	if (len(data)-histSidecarHeaderSize)%recSize != 0 {
		return fmt.Errorf("history size %d not aligned to record size %d", len(data), recSize)
	}
	return nil
}

func checkHistoryV2(data []byte, sch *mkddb.Schema) error {
	maskLen := (len(sch.Columns) + 7) / 8
	nb := sch.NullBitmapBytes
	off := histSidecarHeaderSize
	rec := 0
	for off < len(data) {
		rec++
		// version(8) | slot(8) | colMask | status | null bitmap | non-NULL changed columns
		need := 16 + maskLen + 1 + nb
		if off+need > len(data) {
			return fmt.Errorf("history v2 record %d truncated at offset %d", rec, off)
		}
		mask := data[off+16 : off+16+maskLen]
		if historyMaskHasUnusedBits(mask, len(sch.Columns)) {
			return fmt.Errorf("history v2 record %d has unused column-mask bits", rec)
		}
		nulls := data[off+16+maskLen+1 : off+need]
		p := off + need
		for i, col := range sch.Columns {
			if mask[i/8]&(1<<uint(i%8)) == 0 {
				continue
			}
			if i/8 < len(nulls) && nulls[i/8]&(1<<uint(i%8)) != 0 {
				continue
			}
			p += col.Width
			if p > len(data) {
				return fmt.Errorf("history v2 record %d truncated payload at offset %d", rec, off)
			}
		}
		off = p
	}
	if off != len(data) {
		return fmt.Errorf("history v2 size %d not aligned after last record", len(data))
	}
	return nil
}

func historyMaskHasUnusedBits(mask []byte, ncols int) bool {
	if ncols == 0 || len(mask) == 0 {
		return false
	}
	remain := ncols % 8
	if remain == 0 {
		return false
	}
	return mask[len(mask)-1]>>uint(remain) != 0
}

func runCompact(db *mkddb.DB, dir string, resetBinlog bool) error {
	_, before, _ := dirFiles(dir)
	if err := db.Compact(resetBinlog); err != nil {
		return err
	}
	_, after, _ := dirFiles(dir)
	fmt.Printf("compacted %s: %d -> %d bytes (freed %d bytes)\n", dir, before, after, before-after)
	return nil
}

// pruneBackups removes older backup directories next to outDir, keeping the
// newest keep backups (only directories containing backup.json are considered).
func pruneBackups(outDir string, keep int) (int, error) {
	if keep < 1 {
		return 0, fmt.Errorf("--keep must be >= 1")
	}
	absOut, err := filepath.Abs(outDir)
	if err != nil {
		return 0, err
	}
	parent := filepath.Dir(absOut)
	entries, err := os.ReadDir(parent)
	if err != nil {
		return 0, err
	}
	type cand struct {
		path      string
		createdAt string
		modTime   time.Time
	}
	var cands []cand
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(parent, e.Name())
		data, err := os.ReadFile(filepath.Join(dir, "backup.json"))
		if err != nil {
			continue
		}
		var manifest mkddb.BackupManifest
		if err := json.Unmarshal(data, &manifest); err != nil {
			continue
		}
		info, _ := e.Info()
		var mod time.Time
		if info != nil {
			mod = info.ModTime()
		}
		cands = append(cands, cand{path: dir, createdAt: manifest.CreatedAt, modTime: mod})
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].createdAt != cands[j].createdAt {
			return cands[i].createdAt > cands[j].createdAt
		}
		if !cands[i].modTime.Equal(cands[j].modTime) {
			return cands[i].modTime.After(cands[j].modTime)
		}
		return cands[i].path > cands[j].path
	})
	pruned := 0
	targetClean := filepath.Clean(absOut)
	for i, c := range cands {
		if i < keep {
			continue
		}
		if filepath.Clean(c.path) == targetClean {
			continue
		}
		if err := os.RemoveAll(c.path); err != nil {
			return pruned, err
		}
		pruned++
	}
	return pruned, nil
}

func printCompletion(shell string) error {
	cmds := "serve import export status doctor compact optimize truncaterow vacuum backup restore verify-backup completion version help"
	switch strings.ToLower(strings.TrimSpace(shell)) {
	case "", "bash":
		fmt.Printf(`_mkddb_complete() {
  local cur="${COMP_WORDS[COMP_CWORD]}"
  local cmds="%s"
  if [ "$COMP_CWORD" -eq 1 ]; then
    COMPREPLY=( $(compgen -W "$cmds" -- "$cur") )
  fi
}
complete -F _mkddb_complete mkddb
`, cmds)
	case "zsh":
		fmt.Printf(`#compdef mkddb
_mkddb() {
  local -a cmds
  cmds=(%s)
  if (( CURRENT == 2 )); then
    _describe 'command' cmds
  fi
}
compdef _mkddb mkddb
`, cmds)
	case "fish":
		for _, c := range strings.Fields(cmds) {
			fmt.Printf("complete -c mkddb -f -n '__fish_use_subcommand' -a %s\n", c)
		}
	default:
		return fmt.Errorf("unsupported shell %q (use bash, zsh, or fish)", shell)
	}
	return nil
}
