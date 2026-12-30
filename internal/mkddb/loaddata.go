package mkddb

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

type loadDataOptions struct {
	local       bool
	replace     bool
	ignore      bool
	file        string
	table       string
	fieldTerm   string
	enclose     string
	escape      string
	lineTerm    string
	lineStart   string
	ignoreN     int
	charsetName string
	columns     []string
	setAssigns  []string
}

var reLoadData = regexp.MustCompile(`(?is)^\s*load\s+data\s+(local\s+)?infile\s+'((?:[^'\\]|\\.)*)'\s+(replace\s+|ignore\s+)?into\s+table\s+([^\s(]+)\s*(.*)$`)

func unescapeLoadSpec(s string) string {
	if s == "" {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			switch s[i] {
			case 'n':
				b.WriteByte('\n')
			case 't':
				b.WriteByte('\t')
			case 'r':
				b.WriteByte('\r')
			case '0':
				b.WriteByte(0)
			case 'b':
				b.WriteByte('\b')
			default:
				b.WriteByte(s[i])
			}
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func parseLoadDataOptions(sql string, opts *loadDataOptions) error {
	m := reLoadData.FindStringSubmatch(sql)
	if m == nil {
		return fmt.Errorf("invalid LOAD DATA statement")
	}
	opts.local = strings.TrimSpace(m[1]) != ""
	opts.file = unescapeLoadSpec(m[2])
	verb := strings.ToLower(strings.TrimSpace(m[3]))
	opts.replace = verb == "replace"
	opts.ignore = verb == "ignore"
	opts.table = cleanTableToken(m[4])
	rest := strings.TrimSpace(m[5])
	opts.fieldTerm = "\t"
	opts.lineTerm = "\n"
	opts.escape = "\\"
	// Optional column list at the start.
	if strings.HasPrefix(rest, "(") {
		depth := 0
		end := -1
		for i := 0; i < len(rest); i++ {
			if rest[i] == '(' {
				depth++
			} else if rest[i] == ')' {
				depth--
				if depth == 0 {
					end = i
					break
				}
			}
		}
		if end < 0 {
			return fmt.Errorf("unterminated LOAD DATA column list")
		}
		for _, c := range strings.Split(rest[1:end], ",") {
			cn := cleanTableToken(strings.TrimSpace(c))
			if cn != "" {
				opts.columns = append(opts.columns, cn)
			}
		}
		rest = strings.TrimSpace(rest[end+1:])
	}
	// Parse clause by clause.
	reFields := regexp.MustCompile(`(?is)\b(?:fields|columns)\b`)
	if loc := reFields.FindStringIndex(rest); loc != nil {
		// Clause ends at LINES / IGNORE / SET / EOF.
		tail := rest[loc[1]:]
		end := len(tail)
		for _, kw := range []string{" LINES ", " IGNORE ", " SET "} {
			if i := findTopLevelWordCase(tail, kw); i >= 0 && i < end {
				end = i
			}
		}
		clause := tail[:end]
		if mm := regexp.MustCompile(`(?is)\bterminated\s+by\s+'((?:[^'\\]|\\.)*)'`).FindStringSubmatch(clause); mm != nil {
			opts.fieldTerm = unescapeLoadSpec(mm[1])
		}
		if mm := regexp.MustCompile(`(?is)\b(?:optionally\s+)?enclosed\s+by\s+'((?:[^'\\]|\\.)*)'`).FindStringSubmatch(clause); mm != nil {
			opts.enclose = unescapeLoadSpec(mm[1])
		}
		if mm := regexp.MustCompile(`(?is)\bescaped\s+by\s+'((?:[^'\\]|\\.)*)'`).FindStringSubmatch(clause); mm != nil {
			opts.escape = unescapeLoadSpec(mm[1])
		}
	}
	if mm := regexp.MustCompile(`(?is)\blines\s+terminated\s+by\s+'((?:[^'\\]|\\.)*)'`).FindStringSubmatch(rest); mm != nil {
		opts.lineTerm = unescapeLoadSpec(mm[1])
	}
	if mm := regexp.MustCompile(`(?is)\blines\s+starting\s+by\s+'((?:[^'\\]|\\.)*)'`).FindStringSubmatch(rest); mm != nil {
		opts.lineStart = unescapeLoadSpec(mm[1])
	}
	if mm := regexp.MustCompile(`(?is)\bcharacter\s+set\s+(?:'([^']*)'|"([^"]*)"|([A-Za-z0-9_]+))`).FindStringSubmatch(rest); mm != nil {
		for _, s := range mm[1:] {
			if s != "" {
				opts.charsetName = s
				break
			}
		}
	}
	if mm := regexp.MustCompile(`(?is)\bignore\s+(\d+)\s+(?:lines|rows)\b`).FindStringSubmatch(rest); mm != nil {
		opts.ignoreN, _ = strconv.Atoi(mm[1])
	}
	if idx := regexp.MustCompile(`(?is)\bset\s+`).FindStringIndex(rest); idx != nil {
		setPart := strings.TrimSpace(rest[idx[1]:])
		for _, part := range splitTopLevelCommaSQL(setPart) {
			if strings.TrimSpace(part) != "" {
				opts.setAssigns = append(opts.setAssigns, strings.TrimSpace(part))
			}
		}
	}
	return nil
}

func findTopLevelWordCase(s, word string) int {
	w := strings.ToUpper(word)
	up := strings.ToUpper(s)
	depth := 0
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == '\\' && i+1 < len(s) {
				i++
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}
		if c == '\'' || c == '"' || c == '`' {
			quote = c
			continue
		}
		if c == '(' {
			depth++
			continue
		}
		if c == ')' {
			if depth > 0 {
				depth--
			}
			continue
		}
		if depth == 0 && i+len(w) <= len(up) && up[i:i+len(w)] == w {
			return i
		}
	}
	return -1
}

func splitLoadFields(line string, opts loadDataOptions) []any {
	if opts.lineTerm == "\n" {
		line = strings.TrimSuffix(line, "\r")
	}
	if line == "" {
		return nil
	}
	var rawFields []string
	if opts.enclose != "" && strings.HasPrefix(line, opts.enclose) {
		// Enclosed parsing (handles delimiters and escapes inside quotes).
		i := 0
		for i <= len(line) {
			if i >= len(line) {
				rawFields = append(rawFields, "")
				break
			}
			var b strings.Builder
			if strings.HasPrefix(line[i:], opts.enclose) {
				i += len(opts.enclose)
				for i < len(line) {
					if opts.escape != "" && strings.HasPrefix(line[i:], opts.escape) && i+len(opts.escape) < len(line) {
						b.WriteByte(line[i+len(opts.escape)])
						i += len(opts.escape) + 1
						continue
					}
					if strings.HasPrefix(line[i:], opts.enclose) {
						i += len(opts.enclose)
						break
					}
					b.WriteByte(line[i])
					i++
				}
				rawFields = append(rawFields, b.String())
			} else {
				start := i
				for i < len(line) && !strings.HasPrefix(line[i:], opts.fieldTerm) {
					i++
				}
				rawFields = append(rawFields, line[start:i])
			}
			if strings.HasPrefix(line[i:], opts.fieldTerm) {
				i += len(opts.fieldTerm)
				if i == len(line) {
					rawFields = append(rawFields, "")
					break
				}
			} else {
				break
			}
		}
	} else {
		if opts.fieldTerm == "" {
			rawFields = []string{line}
		} else {
			rawFields = strings.Split(line, opts.fieldTerm)
		}
	}
	out := make([]any, len(rawFields))
	for i, f := range rawFields {
		if f == `\N` && opts.escape == "\\" {
			out[i] = nil
			continue
		}
		// Unescape specified escape sequences.
		if opts.escape != "" {
			f = strings.ReplaceAll(f, opts.escape+"n", "\n")
			f = strings.ReplaceAll(f, opts.escape+"t", "\t")
			f = strings.ReplaceAll(f, opts.escape+"r", "\r")
			f = strings.ReplaceAll(f, opts.escape+opts.escape, opts.escape)
		}
		out[i] = f
	}
	return out
}

// execLoadDataSQLSelf (loadData) loads from a local path or supplied bytes.
func (db *DB) execLoadDataSQLSelf(sql string, params []any, localData []byte) (Result, bool, error) {
	var opts loadDataOptions
	if err := parseLoadDataOptions(sql, &opts); err != nil {
		return Result{}, true, err
	}
	schema, err := db.tableSchemaLocked(opts.table)
	if err != nil {
		return Result{}, true, err
	}
	var data []byte
	if localData != nil {
		data = localData
	} else if opts.local {
		if !db.LocalInfileAllowed() {
			return Result{}, true, &mysqlDiagnosticError{code: 1148, message: "The used command is not allowed with this MySQL version"}
		}
		f, ferr := os.Open(opts.file)
		if ferr != nil {
			return Result{}, true, &mysqlDiagnosticError{code: 29, message: fmt.Sprintf("File '%s' not found (Errcode: 2 - No such file or directory)", opts.file)}
		}
		defer f.Close()
		data, ferr = readAllLimited(f)
		if ferr != nil {
			return Result{}, true, ferr
		}
	} else {
		f, ferr := os.Open(opts.file)
		if ferr != nil {
			return Result{}, true, &mysqlDiagnosticError{code: 29, message: fmt.Sprintf("File '%s' not found (Errcode: 2 - No such file or directory)", opts.file)}
		}
		defer f.Close()
		data, ferr = readAllLimited(f)
		if ferr != nil {
			return Result{}, true, ferr
		}
	}
	if opts.lineTerm == "" {
		opts.lineTerm = "\n"
	}
	if opts.charsetName != "" {
		cs, err := normalizeCharset(opts.charsetName)
		if err != nil {
			return Result{}, true, err
		}
		data = []byte(decodeCharsetBytes(cs, data))
	}
	scan := bufio.NewScanner(bytes.NewReader(data))
	scan.Buffer(make([]byte, 64*1024), 64<<20)
	// Custom split on multi-char line terminator.
	text := string(data)
	lines := strings.Split(text, opts.lineTerm)
	if len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	skip := 0
	if opts.ignoreN > 0 && opts.ignoreN <= len(lines) {
		lines = lines[opts.ignoreN:]
	}
	_ = skip
	colOrder := opts.columns
	if len(colOrder) == 0 {
		for _, c := range schema.Columns {
			if c.GeneratedSQL != "" {
				continue
			}
			colOrder = append(colOrder, c.Name)
		}
	} else {
		for _, c := range colOrder {
			if schema.ColumnIndex(c) < 0 {
				return Result{}, true, fmt.Errorf("Unknown column '%s' in 'field list'", c)
			}
		}
	}
	var rows []map[string]any
	for _, line := range lines {
		if line == "" {
			continue
		}
		if opts.lineStart != "" {
			idx := strings.Index(line, opts.lineStart)
			if idx < 0 {
				continue
			}
			line = line[idx+len(opts.lineStart):]
		}
		fields := splitLoadFields(line, opts)
		if len(fields) > len(colOrder) {
			fields = fields[:len(colOrder)]
		}
		m := map[string]any{}
		for i, c := range colOrder {
			if i < len(fields) {
				m[c] = fields[i]
			}
		}
		for _, assign := range opts.setAssigns {
			eq := findTopLevelAssign(assign)
			if eq < 0 {
				continue
			}
			col := cleanTableToken(strings.TrimSpace(assign[:eq]))
			if schema.ColumnIndex(col) < 0 {
				return Result{}, true, fmt.Errorf("Unknown column '%s' in SET clause", col)
			}
			expr := strings.TrimSpace(strings.TrimLeft(assign[eq+1:], "=:"))
			rel := schemaRowRelation(schema, m)
			env := newEvalCtx(db, params, nil).withRow(&rowCtx{rel: rel, vals: rel.rows[0]})
			v, verr := evalSQLExpr(env, expr)
			if verr != nil {
				return Result{}, true, fmt.Errorf("LOAD DATA SET %s: %w", col, verr)
			}
			m[col] = v
		}
		rows = append(rows, m)
	}
	_ = scan
	if len(rows) == 0 {
		return Result{Message: "0 row(s) affected"}, true, nil
	}
	if opts.ignore && !opts.replace {
		var affected int64
		var skipped int64
		for _, row := range rows {
			r, ierr := db.insertRowMapsLocked(schema, []map[string]any{row}, nil, false, params)
			if ierr != nil {
				var coder interface{ MySQLCode() int }
				if asCode(ierr, &coder) && coder.MySQLCode() == 1062 {
					skipped++
					db.addWarning("Warning", 1062, ierr.Error())
					continue
				}
				return Result{}, true, ierr
			}
			affected += r.RowsAffected
		}
		return Result{RowsAffected: affected, Message: fmt.Sprintf("Records: %d  Deleted: 0  Skipped: %d  Warnings: %d", len(rows), skipped, db.warningCount())}, true, nil
	}
	res, err := db.insertRowMapsLocked(schema, rows, nil, opts.replace, params)
	if err != nil {
		return Result{}, true, err
	}
	return res, true, nil
}

func asCode(err error, target *interface{ MySQLCode() int }) bool {
	if err == nil {
		return false
	}
	if c, ok := err.(interface{ MySQLCode() int }); ok {
		*target = c
		return true
	}
	return false
}

func readAllLimited(f *os.File) ([]byte, error) {
	var buf bytes.Buffer
	_, err := buf.ReadFrom(f)
	return buf.Bytes(), err
}

var _ = query.Statement{}
