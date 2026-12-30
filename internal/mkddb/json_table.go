package mkddb

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

type jtColumn struct {
	name     string
	kind     string
	ordinal  bool
	path     string
	nested   []jtColumn
	nestPath string
}

func splitTopLevelCommaSQL(s string) []string {
	var out []string
	depth := 0
	var quote byte
	var cur strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			cur.WriteByte(c)
			if c == '\\' && i+1 < len(s) {
				i++
				cur.WriteByte(s[i])
				continue
			}
			if c == quote {
				if i+1 < len(s) && s[i+1] == quote {
					i++
					cur.WriteByte(s[i])
					continue
				}
				quote = 0
			}
			continue
		}
		switch c {
		case '\'', '"', '`':
			quote = c
			cur.WriteByte(c)
		case '(':
			depth++
			cur.WriteByte(c)
		case ')':
			if depth > 0 {
				depth--
			}
			cur.WriteByte(c)
		case ',':
			if depth == 0 {
				out = append(out, strings.TrimSpace(cur.String()))
				cur.Reset()
				continue
			}
			cur.WriteByte(c)
		default:
			cur.WriteByte(c)
		}
	}
	if strings.TrimSpace(cur.String()) != "" {
		out = append(out, strings.TrimSpace(cur.String()))
	}
	return out
}

func findTopLevelKeyword(s, kw string) int {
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
		switch c {
		case '\'', '"', '`':
			quote = c
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		default:
			if depth == 0 && i+len(kw) <= len(s) && up[i:i+len(kw)] == kw {
				beforeOK := i == 0 || !(isIdentChar(s[i-1]))
				after := i + len(kw)
				afterOK := after >= len(s) || !isIdentChar(s[after])
				if beforeOK && afterOK {
					return i
				}
			}
		}
	}
	return -1
}

func isIdentChar(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '$'
}

func splitJSONTableBody(raw string) (docRaw, pathRaw, colsRaw string, err error) {
	parts := splitTopLevelCommaSQL(raw)
	if len(parts) < 2 {
		return "", "", "", fmt.Errorf("JSON_TABLE requires json doc and path/COLUMNS")
	}
	docRaw = parts[0]
	rest := strings.Join(parts[1:], ",")
	ci := findTopLevelKeyword(rest, "COLUMNS")
	if ci < 0 {
		return "", "", "", fmt.Errorf("JSON_TABLE requires COLUMNS clause")
	}
	pathRaw = strings.TrimSpace(rest[:ci])
	after := strings.TrimSpace(rest[ci+len("COLUMNS"):])
	if !strings.HasPrefix(after, "(") {
		return "", "", "", fmt.Errorf("JSON_TABLE COLUMNS requires '('")
	}
	depth := 0
	end := -1
	var quote byte
	for i := 0; i < len(after); i++ {
		c := after[i]
		if quote != 0 {
			if c == '\\' && i+1 < len(after) {
				i++
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}
		switch c {
		case '\'', '"', '`':
			quote = c
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				end = i
				i = len(after)
			}
		}
	}
	if end < 0 {
		return "", "", "", fmt.Errorf("unterminated JSON_TABLE COLUMNS")
	}
	colsRaw = after[1:end]
	return docRaw, pathRaw, colsRaw, nil
}

var reJTType = regexp.MustCompile(`(?i)^([A-Za-z]+)(\s*\([^)]*\))?(.*)$`)
var reJTPath = regexp.MustCompile(`(?is)\bPATH\s+('(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*")`)

func unquoteSQLString(lit string) string {
	s := strings.TrimSpace(lit)
	if len(s) >= 2 && (s[0] == '\'' || s[0] == '"') && s[len(s)-1] == s[0] {
		q := s[0]
		inner := s[1 : len(s)-1]
		var b strings.Builder
		for i := 0; i < len(inner); i++ {
			c := inner[i]
			if c == '\\' && i+1 < len(inner) {
				i++
				switch inner[i] {
				case 'n':
					b.WriteByte('\n')
				case 't':
					b.WriteByte('\t')
				case 'r':
					b.WriteByte('\r')
				case '0':
					b.WriteByte(0)
				default:
					b.WriteByte(inner[i])
				}
				continue
			}
			if c == q && i+1 < len(inner) && inner[i+1] == q {
				b.WriteByte(q)
				i++
				continue
			}
			b.WriteByte(c)
		}
		return b.String()
	}
	return s
}

func parseJSONTableColumns(spec string) []jtColumn {
	parts := splitTopLevelCommaSQL(spec)
	var cols []jtColumn
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		up := strings.ToUpper(p)
		if strings.HasPrefix(up, "NESTED") {
			rest := strings.TrimSpace(p[len("NESTED"):])
			if strings.HasPrefix(strings.ToUpper(rest), "PATH ") {
				rest = strings.TrimSpace(rest[len("PATH"):])
			}
			ci := findTopLevelKeyword(rest, "COLUMNS")
			if ci < 0 {
				continue
			}
			nestPathRaw := strings.TrimSpace(rest[:ci])
			after := strings.TrimSpace(rest[ci+len("COLUMNS"):])
			if !strings.HasPrefix(after, "(") {
				continue
			}
			// find matching closing paren
			depth := 0
			end := -1
			var quote byte
			for i := 0; i < len(after); i++ {
				c := after[i]
				if quote != 0 {
					if c == '\\' && i+1 < len(after) {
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
				} else if c == '(' {
					depth++
				} else if c == ')' {
					depth--
					if depth == 0 {
						end = i
						break
					}
				}
			}
			if end < 0 {
				continue
			}
			nestedCols := parseJSONTableColumns(after[1:end])
			cols = append(cols, jtColumn{nestPath: unquoteSQLString(nestPathRaw), nested: nestedCols})
			continue
		}
		nameTok, rest := splitFirstToken(p)
		if nameTok == "" {
			continue
		}
		name := strings.Trim(nameTok, "`")
		if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(rest)), "FOR ORDINALITY") {
			cols = append(cols, jtColumn{name: name, ordinal: true})
			continue
		}
		m := reJTType.FindStringSubmatch(rest)
		if m == nil {
			continue
		}
		kind := strings.ToUpper(m[1])
		remainder := m[3]
		path := "$." + name
		if pm := reJTPath.FindStringSubmatch(rest); pm != nil {
			path = unquoteSQLString(pm[1])
		} else if strings.HasPrefix(strings.TrimSpace(remainder), "PATH") {
			// PATH without a quoted literal (expression path): take next token.
			r := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(remainder), "PATH"))
			path = unquoteSQLString(r)
		}
		cols = append(cols, jtColumn{name: name, kind: kind, path: path})
	}
	return cols
}

func validateJTColumnPaths(cols []jtColumn) error {
	for _, c := range cols {
		if p := strings.TrimSpace(c.path); p != "" {
			if _, err := jsonParsePath(p); err != nil {
				return err
			}
		}
		if p := strings.TrimSpace(c.nestPath); p != "" {
			if _, err := jsonParsePath(p); err != nil {
				return err
			}
		}
		if len(c.nested) > 0 {
			if err := validateJTColumnPaths(c.nested); err != nil {
				return err
			}
		}
	}
	return nil
}

func jsonSelectPathAny(v any, path string) []any {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil
	}
	if path == "$" {
		return []any{v}
	}
	if !strings.HasPrefix(path, "$") {
		return nil
	}
	segs := []string{}
	rest := path[1:]
	for rest != "" {
		switch rest[0] {
		case '.':
			i := 1
			if i < len(rest) && rest[i] == '"' {
				i++
				start := i
				for i < len(rest) && rest[i] != '"' {
					if rest[i] == '\\' {
						i++
					}
					i++
				}
				segs = append(segs, "k:"+unquoteSQLString(`"`+rest[start:i]+`"`))
				if i < len(rest) {
					i++
				}
				rest = rest[i:]
			} else {
				start := i
				for i < len(rest) && rest[i] != '.' && rest[i] != '[' {
					i++
				}
				segs = append(segs, "k:"+rest[start:i])
				rest = rest[i:]
			}
		case '[':
			end := strings.IndexByte(rest, ']')
			if end < 0 {
				return nil
			}
			segs = append(segs, "["+rest[1:end]+"]")
			rest = rest[end+1:]
		default:
			return nil
		}
	}
	current := []any{v}
	for _, seg := range segs {
		var next []any
		if strings.HasPrefix(seg, "k:") {
			key := seg[2:]
			for _, item := range current {
				if m, ok := item.(map[string]any); ok {
					if val, exists := m[key]; exists {
						next = append(next, val)
					}
				}
			}
		} else {
			idxStr := seg[1 : len(seg)-1]
			for _, item := range current {
				if idxStr == "*" {
					switch x := item.(type) {
					case []any:
						next = append(next, x...)
					case map[string]any:
						for _, val := range x {
							next = append(next, val)
						}
					}
					continue
				}
				arr, ok := item.([]any)
				if !ok {
					continue
				}
				idx := 0
				if _, err := fmt.Sscanf(idxStr, "%d", &idx); err != nil {
					continue
				}
				if idx < 0 {
					idx = len(arr) + idx
				}
				if idx >= 0 && idx < len(arr) {
					next = append(next, arr[idx])
				}
			}
		}
		current = next
	}
	return current
}

func convertJTValue(kind string, v any) any {
	if v == nil {
		return nil
	}
	switch kind {
	case "INT", "INTEGER", "TINYINT", "SMALLINT", "MEDIUMINT", "BIGINT", "YEAR":
		if n, ok := intSQL(v); ok {
			return n
		}
		return nil
	case "BOOL", "BOOLEAN":
		if b, ok := v.(bool); ok {
			if b {
				return int64(1)
			}
			return int64(0)
		}
		if n, ok := intSQL(v); ok {
			return n
		}
		return int64(0)
	case "DECIMAL", "DEC", "NUMERIC", "FLOAT", "DOUBLE", "REAL":
		if f, ok := floatSQL(v); ok {
			return f
		}
		return nil
	case "JSON", "JSONB":
		b, _ := json.Marshal(v)
		return string(b)
	default:
		return stringSQL(v)
	}
}

func jsonTableEvaluateCols(item any, ordinal int64, cols []jtColumn) []map[string]any {
	base := map[string]any{}
	var nested []jtColumn
	for _, c := range cols {
		if len(c.nested) > 0 || c.nestPath != "" {
			nested = append(nested, c)
			continue
		}
		if c.ordinal {
			base[c.name] = ordinal
			continue
		}
		vals := jsonSelectPathAny(item, c.path)
		if len(vals) == 0 {
			base[c.name] = nil
		} else {
			base[c.name] = convertJTValue(c.kind, vals[0])
		}
	}
	if len(nested) == 0 {
		return []map[string]any{base}
	}
	var out []map[string]any
	for _, nc := range nested {
		items := jsonSelectPathAny(item, nc.nestPath)
		if len(items) == 0 {
			m := map[string]any{}
			for k, v := range base {
				m[k] = v
			}
			// Nested columns absent -> nil handled by missing map keys.
			out = append(out, m)
			continue
		}
		for idx, child := range items {
			subs := jsonTableEvaluateCols(child, int64(idx+1), nc.nested)
			for _, sub := range subs {
				m := map[string]any{}
				for k, v := range base {
					m[k] = v
				}
				for k, v := range sub {
					m[k] = v
				}
				out = append(out, m)
			}
		}
	}
	if len(out) == 0 {
		out = append(out, base)
	}
	return out
}

func flattenJTCols(cols []jtColumn, out *[]jtColumn) {
	for _, c := range cols {
		if len(c.nested) > 0 || c.nestPath != "" {
			flattenJTCols(c.nested, out)
		} else {
			*out = append(*out, c)
		}
	}
}

func evalRawSelectExpr(ctx *evalCtx, raw string) (any, error) {
	st, err := query.Parse("SELECT " + strings.TrimSpace(raw))
	if err != nil {
		return nil, err
	}
	if st.Kind != "select" || st.Select == nil || len(st.Select.Items) == 0 {
		return nil, fmt.Errorf("invalid scalar expression %q", raw)
	}
	env := ctx.withRow(&rowCtx{rel: &relation{}, vals: nil})
	return evalE(env, st.Select.Items[0].Expr)
}

func (ctx *evalCtx) evalJSONTable(tf *query.TableFunction) (*relation, error) {
	docRaw, pathRaw, colsRaw, err := splitJSONTableBody(tf.RawBody)
	if err != nil {
		return nil, err
	}
	docVal, err := evalRawSelectExpr(ctx, docRaw)
	if err != nil {
		return nil, fmt.Errorf("JSON_TABLE document: %w", err)
	}
	if docVal == nil {
		return &relation{}, nil
	}
	docStr := string(byteSQL(docVal))
	var root any
	if err := json.Unmarshal([]byte(docStr), &root); err != nil {
		return nil, jsonTextError("json_table", 1, docStr)
	}
	path := "$"
	if strings.TrimSpace(pathRaw) != "" {
		pv, err := evalRawSelectExpr(ctx, pathRaw)
		if err != nil {
			return nil, fmt.Errorf("JSON_TABLE path: %w", err)
		}
		if pv != nil {
			path = stringSQL(pv)
		}
	}
	if _, err := jsonParsePath(path); err != nil {
		return nil, err
	}
	cols := parseJSONTableColumns(colsRaw)
	if len(cols) == 0 {
		return nil, fmt.Errorf("JSON_TABLE COLUMNS produced no columns")
	}
	if err := validateJTColumnPaths(cols); err != nil {
		return nil, err
	}
	items := jsonSelectPathAny(root, path)
	if items == nil {
		items = []any{}
	}
	// If path selection returned a non-array scalar, it still represents one row.
	alias := ""
	if tf.HasAlias {
		alias = strings.ToLower(tf.Alias)
	}
	var flat []jtColumn
	flattenJTCols(cols, &flat)
	rel := &relation{cols: make([]relColumn, len(flat))}
	for i, c := range flat {
		rel.cols[i] = relColumn{Name: c.name, Table: alias, OrgTable: alias}
	}
	for i, cn := range tf.ColumnAliases {
		if i < len(rel.cols) {
			rel.cols[i].Name = cn
		}
	}
	for idx, item := range items {
		rowMaps := jsonTableEvaluateCols(item, int64(idx+1), cols)
		for _, m := range rowMaps {
			row := make([]any, len(flat))
			for i, c := range flat {
				row[i] = m[c.name]
			}
			rel.rows = append(rel.rows, row)
		}
	}
	return rel, nil
}
