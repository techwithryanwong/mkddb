package mkddb

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

var reCreateIndex = regexp.MustCompile(`(?is)^\s*create\s+(unique\s+|fulltext\s+|spatial\s+)?index\s+(?:if\s+not\s+exists\s+)?(.+?)\s+on\s+([^\s(]+)\s*\((.+)\)\s*(.*)$`)
var reDropIndex = regexp.MustCompile(`(?is)^\s*drop\s+index\s+(.+?)\s+on\s+([^\s;]+).*$`)

func splitIndexColumns(s string) []string {
	var out []string
	depth := 0
	var cur strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				part := strings.TrimSpace(cur.String())
				if part != "" {
					out = append(out, part)
				}
				cur.Reset()
				continue
			}
		}
		cur.WriteByte(c)
	}
	if p := strings.TrimSpace(cur.String()); p != "" {
		out = append(out, p)
	}
	// Keep only simple column names; strip ASC/DESC and prefix lengths.
	res := make([]string, 0, len(out))
	for _, p := range out {
		tok, _ := splitFirstToken(strings.TrimSpace(p))
		tok = strings.TrimSuffix(tok, ".*")
		// strip prefix length notation col(10)
		if i := strings.IndexByte(tok, '('); i >= 0 {
			tok = tok[:i]
		}
		tok = cleanTableToken(tok)
		if tok != "" {
			res = append(res, tok)
		}
	}
	return res
}

// splitIndexColumnParts parses an index column list preserving prefix lengths
// and functional key-part expressions.
func splitIndexColumnParts(s string) (cols, exprs []string, prefixes []int) {
	var rawParts []string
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
				if p := strings.TrimSpace(cur.String()); p != "" {
					rawParts = append(rawParts, p)
				}
				cur.Reset()
				continue
			}
			cur.WriteByte(c)
		default:
			cur.WriteByte(c)
		}
	}
	if p := strings.TrimSpace(cur.String()); p != "" {
		rawParts = append(rawParts, p)
	}
	for _, part := range rawParts {
		p := strings.TrimSpace(part)
		// Strip trailing ASC/DESC outside parens.
		up := strings.ToUpper(p)
		if strings.HasSuffix(up, " DESC") {
			p = strings.TrimSpace(p[:len(p)-5])
		} else if strings.HasSuffix(up, " ASC") {
			p = strings.TrimSpace(p[:len(p)-4])
		}
		if strings.HasPrefix(p, "(") && strings.HasSuffix(p, ")") {
			inner := strings.TrimSpace(p[1 : len(p)-1])
			cols = append(cols, "")
			exprs = append(exprs, inner)
			prefixes = append(prefixes, 0)
			continue
		}
		prefix := 0
		colPart := p
		if i := strings.LastIndexByte(p, '('); i > 0 && strings.HasSuffix(p, ")") {
			if n, err := strconv.Atoi(strings.TrimSpace(p[i+1 : len(p)-1])); err == nil && n > 0 {
				prefix = n
				colPart = strings.TrimSpace(p[:i])
			}
		}
		cols = append(cols, cleanTableToken(colPart))
		exprs = append(exprs, "")
		prefixes = append(prefixes, prefix)
	}
	return cols, exprs, prefixes
}

func (db *DB) execIndexSQL(kind, sql string) (Result, bool, error) {
	sql = stripSQLComments(sql)
	switch kind {
	case "create_index":
		m := reCreateIndex.FindStringSubmatch(sql)
		if m == nil {
			return Result{}, true, fmt.Errorf("invalid CREATE INDEX statement")
		}
		unique := strings.Contains(strings.ToLower(m[1]), "unique")
		fulltext := strings.Contains(strings.ToLower(m[1]), "fulltext")
		spatial := strings.Contains(strings.ToLower(m[1]), "spatial")
		idxNameTok, rest := splitFirstToken(strings.TrimSpace(m[2]))
		idxName := cleanTableToken(idxNameTok)
		_ = rest
		table := cleanTableToken(m[3])
		cols, exprs, prefixes := splitIndexColumnParts(m[4])
		hasFunctional := false
		for _, e := range exprs {
			if e != "" {
				hasFunctional = true
				break
			}
		}
		hasPrefix := false
		for _, p := range prefixes {
			if p > 0 {
				hasPrefix = true
				break
			}
		}
		if len(cols) == 0 {
			if unique {
				return Result{}, true, fmt.Errorf("unique functional index requires a key expression")
			}
			schema, err := db.tableSchemaLocked(cleanTableToken(m[3]))
			if err != nil {
				return Result{}, true, err
			}
			schema.Indexes = append(schema.Indexes, IndexMeta{Name: idxName})
			rows, err := db.readRowsLocked(schema.Name)
			if err != nil {
				return Result{}, true, err
			}
			if err := recomputeSchema(schema); err != nil {
				return Result{}, true, err
			}
			if err := db.rebuildTableWithSchemaLocked(schema.Name, schema, rows); err != nil {
				return Result{}, true, err
			}
			return Result{Message: "index created"}, true, nil
		}
		schema, err := db.tableSchemaLocked(table)
		if err != nil {
			return Result{}, true, err
		}
		for i, cn := range cols {
			if cn != "" {
				if schema.ColumnIndex(cn) < 0 {
					return Result{}, true, fmt.Errorf("unknown column %q in table %s", cn, schema.Name)
				}
			} else if exprs[i] != "" {
				st, err := query.Parse("SELECT " + exprs[i])
				if err != nil || st.Select == nil || len(st.Select.Items) == 0 {
					return Result{}, true, fmt.Errorf("invalid functional index expression %q", exprs[i])
				}
				if err := validateExprColumns(st.Select.Items[0].Expr, schema); err != nil {
					return Result{}, true, err
				}
			}
		}
		for _, existing := range schema.Indexes {
			if existing.Name == idxName {
				return Result{}, true, fmt.Errorf("duplicate index name %q", idxName)
			}
		}
		schema.Indexes = append(schema.Indexes, IndexMeta{Name: idxName, Columns: cols, Expressions: exprs, PrefixLen: prefixes, Unique: unique, Fulltext: fulltext, Spatial: spatial})
		if unique && !hasFunctional && !hasPrefix {
			if len(cols) == 1 {
				schema.ColumnByName(cols[0]).Unique = true
			} else {
				schema.UniqueGroups = append(schema.UniqueGroups, append([]string(nil), cols...))
			}
		}
		rows, err := db.readRowsLocked(schema.Name)
		if err != nil {
			return Result{}, true, err
		}
		if unique {
			for _, mrow := range rows {
				if err := applyRowGenerationChecks(schema, mrow); err != nil {
					return Result{}, true, err
				}
			}
		}
		if err := recomputeSchema(schema); err != nil {
			return Result{}, true, err
		}
		if err := db.rebuildTableWithSchemaLocked(schema.Name, schema, rows); err != nil {
			return Result{}, true, err
		}
		return Result{Message: fmt.Sprintf("index %s created on %s", idxName, table)}, true, nil
	case "drop_index":
		m := reDropIndex.FindStringSubmatch(sql)
		if m == nil {
			return Result{}, true, fmt.Errorf("invalid DROP INDEX statement")
		}
		idxName := cleanTableToken(m[1])
		table := cleanTableToken(m[2])
		schema, err := db.tableSchemaLocked(table)
		if err != nil {
			return Result{}, true, err
		}
		found := -1
		for i, idx := range schema.Indexes {
			if idx.Name == idxName {
				found = i
				break
			}
		}
		if found < 0 {
			// Check implicit unique column index (named after the column).
			col := schema.ColumnByName(idxName)
			if col != nil && col.Unique {
				rows, err := db.readRowsLocked(schema.Name)
				if err != nil {
					return Result{}, true, err
				}
				col.Unique = false
				if err := recomputeSchema(schema); err != nil {
					return Result{}, true, err
				}
				if err := db.rebuildTableWithSchemaLocked(schema.Name, schema, rows); err != nil {
					return Result{}, true, err
				}
				return Result{Message: "index dropped"}, true, nil
			}
			return Result{}, true, fmt.Errorf("index %q not found on table %s", idxName, table)
		}
		idx := schema.Indexes[found]
		schema.Indexes = append(schema.Indexes[:found], schema.Indexes[found+1:]...)
		if idx.Unique {
			if len(idx.Columns) == 1 {
				col := schema.ColumnByName(idx.Columns[0])
				if col != nil {
					col.Unique = false
				}
			} else {
				var kept [][]string
				for _, g := range schema.UniqueGroups {
					if strings.Join(g, ",") == strings.Join(idx.Columns, ",") {
						continue
					}
					kept = append(kept, g)
				}
				schema.UniqueGroups = kept
			}
		}
		rows, err := db.readRowsLocked(schema.Name)
		if err != nil {
			return Result{}, true, err
		}
		if err := recomputeSchema(schema); err != nil {
			return Result{}, true, err
		}
		if err := db.rebuildTableWithSchemaLocked(schema.Name, schema, rows); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "index dropped"}, true, nil
	}
	return Result{}, false, nil
}

func (db *DB) readRowsLocked(name string) ([]map[string]any, error) {
	s, err := db.tableSchemaLocked(name)
	if err != nil {
		return nil, err
	}
	t := db.tables[s.Name]
	if t == nil {
		return nil, fmt.Errorf("table %q does not exist", name)
	}
	var rows []map[string]any
	err = t.Scan(func(slot uint64, raw []byte) error {
		if raw[0] != StatusLive {
			return nil
		}
		m, err := DecodeRow(s, raw)
		if err != nil {
			return err
		}
		rows = append(rows, m)
		return nil
	})
	return rows, err
}

var _ = query.Statement{}
