package mkddb

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

func stripSQLComments(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		if i+1 < len(s) && s[i] == '/' && s[i+1] == '*' {
			i += 2
			for i+1 < len(s) && !(s[i] == '*' && s[i+1] == '/') {
				i++
			}
			if i+1 < len(s) {
				i += 2
			}
			continue
		}
		if i+2 < len(s) && s[i] == '-' && s[i+1] == '-' && (i+2 >= len(s) || s[i+2] == ' ' || s[i+2] == '\t') {
			for i < len(s) && s[i] != '\n' {
				i++
			}
			continue
		}
		b.WriteByte(s[i])
		i++
	}
	return b.String()
}

func splitAlterTable(raw string) (table string, specs []string, err error) {
	s := strings.TrimSpace(stripSQLComments(raw))
	// Iterate top-level words to find ALTER TABLE.
	pos := 0
	readWord := func() string {
		for pos < len(s) && (s[pos] == ' ' || s[pos] == '\t' || s[pos] == '\n' || s[pos] == '\r') {
			pos++
		}
		start := pos
		for pos < len(s) && (s[pos] >= 'a' && s[pos] <= 'z' || s[pos] >= 'A' && s[pos] <= 'Z' || s[pos] >= '0' && s[pos] <= '9' || s[pos] == '_') {
			pos++
		}
		return s[start:pos]
	}
	readName := func() string {
		for pos < len(s) && (s[pos] == ' ' || s[pos] == '\t' || s[pos] == '\n' || s[pos] == '\r') {
			pos++
		}
		if pos >= len(s) {
			return ""
		}
		if s[pos] == '`' {
			pos++
			var b strings.Builder
			for pos < len(s) {
				if s[pos] == '`' {
					if pos+1 < len(s) && s[pos+1] == '`' {
						b.WriteByte('`')
						pos += 2
						continue
					}
					pos++
					break
				}
				b.WriteByte(s[pos])
				pos++
			}
			return b.String()
		}
		start := pos
		for pos < len(s) && s[pos] != ' ' && s[pos] != '\t' && s[pos] != '\n' && s[pos] != '\r' && s[pos] != ';' {
			pos++
		}
		return strings.Trim(s[start:pos], "`")
	}
	if !strings.EqualFold(readWord(), "ALTER") {
		return "", nil, fmt.Errorf("not an ALTER statement")
	}
	for {
		w := readWord()
		if strings.EqualFold(w, "ONLINE") || strings.EqualFold(w, "OFFLINE") || strings.EqualFold(w, "IGNORE") {
			continue
		}
		if !strings.EqualFold(w, "TABLE") {
			return "", nil, fmt.Errorf("expected TABLE after ALTER")
		}
		break
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(s[pos:])), "if exists") {
		pos += len("if exists")
	}
	table = cleanTableToken(readName())
	if table == "" {
		return "", nil, fmt.Errorf("ALTER TABLE requires a table name")
	}
	rest := strings.TrimSpace(s[pos:])
	rest = strings.TrimSuffix(rest, ";")
	// Split on top-level commas, respecting quotes/parens.
	var cur strings.Builder
	depth := 0
	var quote byte
	for i := 0; i < len(rest); i++ {
		c := rest[i]
		if quote != 0 {
			cur.WriteByte(c)
			if c == '\\' && i+1 < len(rest) {
				i++
				cur.WriteByte(rest[i])
				continue
			}
			if c == quote {
				if i+1 < len(rest) && rest[i+1] == quote {
					i++
					cur.WriteByte(rest[i])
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
				sp := strings.TrimSpace(cur.String())
				if sp != "" {
					specs = append(specs, sp)
				}
				cur.Reset()
				continue
			}
			cur.WriteByte(c)
		default:
			cur.WriteByte(c)
		}
	}
	if strings.TrimSpace(cur.String()) != "" {
		specs = append(specs, strings.TrimSpace(cur.String()))
	}
	if len(specs) > 1 {
		merged := make([]string, 0, len(specs))
		for _, sp := range specs {
			up := strings.ToUpper(strings.TrimSpace(sp))
			if len(merged) > 0 && isPartitionListSpec(merged[len(merged)-1]) && !startsAlterClauseKeyword(up) {
				merged[len(merged)-1] += ", " + sp
				continue
			}
			merged = append(merged, sp)
		}
		specs = merged
	}
	return table, specs, nil
}

func isPartitionListSpec(spec string) bool {
	up := strings.ToUpper(strings.TrimSpace(spec))
	for _, kw := range []string{"DROP PARTITION", "TRUNCATE PARTITION", "REBUILD PARTITION", "OPTIMIZE PARTITION", "REPAIR PARTITION", "ANALYZE PARTITION", "CHECK PARTITION", "REORGANIZE PARTITION"} {
		if strings.HasPrefix(up, kw) {
			return true
		}
	}
	return false
}

func startsAlterClauseKeyword(up string) bool {
	w := up
	if i := strings.IndexAny(w, " \t"); i >= 0 {
		w = w[:i]
	}
	switch w {
	case "ADD", "DROP", "MODIFY", "CHANGE", "ALTER", "RENAME", "TRUNCATE", "COALESCE",
		"REORGANIZE", "REBUILD", "OPTIMIZE", "REPAIR", "REMOVE", "PARTITION", "ANALYZE",
		"CHECK", "EXCHANGE", "CONVERT", "DEFAULT", "CHARACTER", "CHARSET", "COLLATE",
		"ENGINE", "ROW_FORMAT", "TABLESPACE", "COMPRESSION", "ENCRYPTION", "COMMENT",
		"BACKFILL_ROW", "ALGORITHM", "LOCK", "WITH", "WITHOUT", "ENABLE", "DISABLE", "FORCE", "DISCARD",
		"IMPORT", "ORDER", "AUTO_INCREMENT", "UPGRADE":
		return true
	}
	return false
}

var reColumnPos = regexp.MustCompile(`(?is)\s+(FIRST|AFTER\s+[^\s,]+)\s*$`)

func stripColumnPosition(spec string) (clean string, first bool, after string, err error) {
	clean = strings.TrimSpace(spec)
	// Find trailing FIRST/AFTER outside quotes/parens.
	depth := 0
	var quote byte
	cut := -1
	for i := 0; i < len(clean); i++ {
		c := clean[i]
		if quote != 0 {
			if c == '\\' && i+1 < len(clean) {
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
		case ' ':
			if depth == 0 {
				up := strings.ToUpper(strings.TrimSpace(clean[i+1:]))
				if strings.HasPrefix(up, "FIRST") && len(strings.Fields(up)) == 1 {
					cut = i
					first = true
					break
				}
				if strings.HasPrefix(up, "AFTER ") && len(strings.Fields(up)) == 2 {
					cut = i
					after = strings.Fields(up)[1]
					break
				}
			}
		}
		if cut >= 0 {
			break
		}
	}
	if cut >= 0 {
		clean = strings.TrimSpace(clean[:cut])
		if after != "" {
			after = cleanTableToken(after)
		}
	}
	return clean, first, after, nil
}

func parseColumnDefFromSQL(defSQL string) (Column, []string, error) {
	return parseColumnDefFromSQLDefaults(defSQL, columnDefaults{})
}

func parseColumnDefFromSQLDefaults(defSQL string, def columnDefaults) (Column, []string, error) {
	st, err := query.Parse("CREATE TABLE __alter (__dummy INT, " + defSQL + ")")
	if err != nil {
		return Column{}, nil, err
	}
	if st.Kind != "create_table" || st.Create == nil || len(st.Create.Columns) < 2 {
		return Column{}, nil, fmt.Errorf("could not parse column definition %q", defSQL)
	}
	return columnFromDefDefaults(st.Create.Columns[1], def)
}

func columnDefaultsForSchema(s *Schema, realAsFloat bool) columnDefaults {
	cs := s.Charset
	if cs == "" {
		cs = "utf8mb4"
	}
	coll := s.Collation
	if coll == "" {
		coll = defaultCollationForCharset(cs)
	}
	return columnDefaults{Charset: cs, Collation: coll, RealAsFloat: realAsFloat}
}

func appendSchemaCheckSQL(s *Schema, name, sql string) {
	for len(s.CheckNames) < len(s.CheckSQL) {
		s.CheckNames = append(s.CheckNames, "")
	}
	s.CheckSQL = append(s.CheckSQL, sql)
	s.CheckNames = append(s.CheckNames, name)
}

func removeSchemaCheckAt(s *Schema, idx int) {
	if idx < 0 || idx >= len(s.CheckSQL) {
		return
	}
	s.CheckSQL = append(s.CheckSQL[:idx], s.CheckSQL[idx+1:]...)
	if idx < len(s.CheckNames) {
		s.CheckNames = append(s.CheckNames[:idx], s.CheckNames[idx+1:]...)
	}
}

func replaceIdentToken(expr, oldName, newName string) string {
	re := regexp.MustCompile(`(?i)\b` + regexp.QuoteMeta(oldName) + `\b`)
	return re.ReplaceAllString(expr, newName)
}

func schemaContainsWordFold(expr, name string) bool {
	re := regexp.MustCompile(`(?i)\b` + regexp.QuoteMeta(name) + `\b`)
	return re.MatchString(expr)
}

func renameSchemaColumnRefs(s *Schema, oldN, newN string) {
	if s.PrimaryKey == oldN {
		s.PrimaryKey = newN
	}
	for i, c := range s.PrimaryColumns {
		if c == oldN {
			s.PrimaryColumns[i] = newN
		}
	}
	for gi := range s.UniqueGroups {
		for i, c := range s.UniqueGroups[gi] {
			if c == oldN {
				s.UniqueGroups[gi][i] = newN
			}
		}
	}
	for i := range s.Indexes {
		idx := &s.Indexes[i]
		for j, c := range idx.Columns {
			if c == oldN {
				idx.Columns[j] = newN
			}
		}
		for j, e := range idx.Expressions {
			idx.Expressions[j] = replaceIdentToken(e, oldN, newN)
		}
	}
	for i := range s.ForeignKeys {
		fk := &s.ForeignKeys[i]
		for j, c := range fk.Columns {
			if c == oldN {
				fk.Columns[j] = newN
			}
		}
		if strings.EqualFold(fk.RefTable, s.Name) {
			for j, c := range fk.RefColumns {
				if c == oldN {
					fk.RefColumns[j] = newN
				}
			}
		}
	}
	for i, chk := range s.CheckSQL {
		s.CheckSQL[i] = replaceIdentToken(chk, oldN, newN)
	}
	if s.Partition != nil {
		if s.Partition.Column == oldN {
			s.Partition.Column = newN
		}
		if s.Partition.SubColumn == oldN {
			s.Partition.SubColumn = newN
		}
		s.Partition.ExprSQL = replaceIdentToken(s.Partition.ExprSQL, oldN, newN)
		s.Partition.SubExprSQL = replaceIdentToken(s.Partition.SubExprSQL, oldN, newN)
	}
}

func containsFold(xs []string, name string) bool {
	for _, x := range xs {
		if strings.EqualFold(x, name) {
			return true
		}
	}
	return false
}

// removeSchemaColumnRefs strips a dropped column from indexes, unique groups,
// primary keys, checks, and partitions.
func removeSchemaColumnRefs(s *Schema, name string) {
	if s.PrimaryKey == name {
		s.PrimaryKey = ""
	}
	if len(s.PrimaryColumns) > 0 {
		var kept []string
		for _, c := range s.PrimaryColumns {
			if c != name {
				kept = append(kept, c)
			}
		}
		s.PrimaryColumns = kept
		if len(kept) == 1 && s.PrimaryKey == "" {
			s.PrimaryKey = kept[0]
			s.PrimaryColumns = nil
		}
	}
	var keptGroups [][]string
	for _, g := range s.UniqueGroups {
		var ng []string
		for _, c := range g {
			if c != name {
				ng = append(ng, c)
			}
		}
		if len(ng) == 0 {
			continue
		}
		if len(ng) == 1 {
			if c := s.ColumnByName(ng[0]); c != nil {
				c.Unique = true
			}
			continue
		}
		keptGroups = append(keptGroups, ng)
	}
	s.UniqueGroups = keptGroups
	var keptIdx []IndexMeta
	for _, idx := range s.Indexes {
		n := len(idx.Columns)
		if len(idx.Expressions) > n {
			n = len(idx.Expressions)
		}
		var cols, exprs []string
		var prefixes []int
		for i := 0; i < n; i++ {
			col := ""
			if i < len(idx.Columns) {
				col = idx.Columns[i]
			}
			expr := ""
			if i < len(idx.Expressions) {
				expr = idx.Expressions[i]
			}
			pref := 0
			if i < len(idx.PrefixLen) {
				pref = idx.PrefixLen[i]
			}
			if col == name {
				continue
			}
			if expr != "" && schemaContainsWordFold(expr, name) {
				continue
			}
			cols = append(cols, col)
			exprs = append(exprs, expr)
			prefixes = append(prefixes, pref)
		}
		if len(cols) == 0 && len(exprs) == 0 {
			continue
		}
		if idx.Unique && len(cols) == 1 && cols[0] != "" && len(exprs) <= 1 && (len(exprs) == 0 || exprs[0] == "") {
			if c := s.ColumnByName(cols[0]); c != nil {
				c.Unique = true
			}
			continue
		}
		idx.Columns = cols
		idx.Expressions = exprs
		idx.PrefixLen = prefixes
		keptIdx = append(keptIdx, idx)
	}
	s.Indexes = keptIdx
	// Remove check constraints referencing the dropped column.
	for i := len(s.CheckSQL) - 1; i >= 0; i-- {
		if schemaContainsWordFold(s.CheckSQL[i], name) {
			removeSchemaCheckAt(s, i)
		}
	}
	if s.Partition != nil {
		if s.Partition.Column == name {
			s.Partition.Column = ""
		}
		if s.Partition.SubColumn == name {
			s.Partition.SubColumn = ""
		}
	}
}

func fkDropColumnError(col, fkName string) error {
	return &mysqlDiagnosticError{code: 1828, state: "HY000", message: fmt.Sprintf("Cannot drop column '%s': needed in a foreign key constraint '%s'", col, fkName)}
}

func parseAlterCharsetCollation(spec string) (string, string, error) {
	s := strings.TrimSpace(spec)
	consumeKW := func(kw string) bool {
		up := strings.ToUpper(s)
		if strings.HasPrefix(up, kw) && (len(up) == len(kw) || !isAlterIdentChar(up[len(kw)])) {
			s = strings.TrimSpace(s[len(kw):])
			return true
		}
		return false
	}
	consumeKW("CONVERT")
	consumeKW("TO")
	consumeKW("DEFAULT")
	var cs, coll string
	if consumeKW("CHARACTER") {
		if !consumeKW("SET") {
			return "", "", fmt.Errorf("expected SET after CHARACTER")
		}
		s = strings.TrimSpace(strings.TrimPrefix(s, "="))
		tok, rest := splitFirstAlterToken(s)
		if tok == "" {
			return "", "", fmt.Errorf("missing character set")
		}
		norm, err := normalizeCharset(tok)
		if err != nil {
			return "", "", err
		}
		cs = norm
		s = rest
	} else if consumeKW("CHARSET") || consumeKW("COLLATE") {
		wasCollate := strings.HasPrefix(strings.ToUpper(spec), "COLLATE") || strings.Contains(strings.ToUpper(spec), " COLLATE")
		s = strings.TrimSpace(strings.TrimPrefix(s, "="))
		tok, rest := splitFirstAlterToken(s)
		if tok == "" {
			return "", "", fmt.Errorf("missing charset/collation value")
		}
		if wasCollate && !strings.HasPrefix(strings.ToUpper(spec), "CONVERT") && !strings.Contains(strings.ToUpper(spec), " CHARACTER ") && !strings.Contains(strings.ToUpper(spec), " CHARSET") {
			c, err := normalizeCollation(tok)
			if err != nil {
				return "", "", err
			}
			coll = c
			cs = charsetOfCollation(c)
			s = rest
		} else {
			norm, err := normalizeCharset(tok)
			if err != nil {
				return "", "", err
			}
			cs = norm
			s = rest
		}
	}
	if bk := findTopLevelWordAlter(s, "COLLATE"); bk >= 0 {
		rest := strings.TrimSpace(s[bk+len("COLLATE"):])
		rest = strings.TrimSpace(strings.TrimPrefix(rest, "="))
		tok, _ := splitFirstAlterToken(rest)
		if tok != "" {
			c, err := normalizeCollation(tok)
			if err != nil {
				return "", "", err
			}
			if cs != "" && charsetOfCollation(c) != cs {
				return "", "", &mysqlDiagnosticError{code: 1253, state: "42000", message: fmt.Sprintf("COLLATION '%s' is not valid for CHARACTER SET '%s'", c, cs)}
			}
			coll = c
			if cs == "" {
				cs = charsetOfCollation(c)
			}
		}
	}
	if coll != "" && cs == "" {
		cs = charsetOfCollation(coll)
	}
	if cs == "" && coll == "" {
		return "", "", fmt.Errorf("invalid charset/collation specification: %s", spec)
	}
	return cs, coll, nil
}

func isAlterIdentChar(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_'
}

func splitFirstAlterToken(s string) (string, string) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", ""
	}
	if s[0] == '\'' || s[0] == '"' {
		q := s[0]
		i := 1
		for i < len(s) {
			if s[i] == q {
				break
			}
			i++
		}
		if i < len(s) {
			return s[1:i], strings.TrimSpace(s[i+1:])
		}
		return s[1:], ""
	}
	i := 0
	for i < len(s) && isAlterIdentChar(s[i]) {
		i++
	}
	if i == 0 {
		return "", s
	}
	return s[:i], strings.TrimSpace(s[i:])
}

func findTopLevelWordAlter(s, word string) int {
	up := strings.ToUpper(s)
	w := strings.ToUpper(word)
	depth := 0
	for i := 0; i+len(w) <= len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
		if depth != 0 {
			continue
		}
		if up[i:i+len(w)] == w {
			beforeOK := i == 0 || !isAlterIdentChar(s[i-1])
			afterOK := i+len(w) == len(s) || !isAlterIdentChar(s[i+len(w)])
			if beforeOK && afterOK {
				return i
			}
		}
	}
	return -1
}

func addColumnAt(cols []Column, col Column, first bool, after string) ([]Column, error) {
	idx := len(cols)
	if first {
		idx = 0
	} else if after != "" {
		after = strings.ToLower(after)
		found := -1
		for i, c := range cols {
			if c.Name == after {
				found = i
				break
			}
		}
		if found < 0 {
			return nil, fmt.Errorf("unknown column %q in AFTER clause", after)
		}
		idx = found + 1
	}
	out := make([]Column, 0, len(cols)+1)
	out = append(out, cols[:idx]...)
	out = append(out, col)
	out = append(out, cols[idx:]...)
	return out, nil
}

func applyParsedConstraints(s *Schema, ct *query.CreateTable) error {
	setPrimary := func(name string) error {
		ln := strings.ToLower(name)
		c := s.ColumnByName(ln)
		if c == nil {
			return fmt.Errorf("PRIMARY KEY column %q not found", name)
		}
		c.Primary = true
		c.Nullable = false
		return nil
	}
	if ct.PrimaryKey != "" {
		if err := setPrimary(ct.PrimaryKey); err != nil {
			return err
		}
	}
	for _, pn := range ct.PrimaryColumns {
		if err := setPrimary(pn); err != nil {
			return err
		}
	}
	for _, un := range ct.UniqueCols {
		c := s.ColumnByName(un)
		if c == nil {
			return fmt.Errorf("UNIQUE column %q not found", un)
		}
		c.Unique = true
	}
	for _, grp := range ct.UniqueGroups {
		g := make([]string, len(grp))
		for i, cn := range grp {
			g[i] = strings.ToLower(cn)
			if s.ColumnIndex(g[i]) < 0 {
				return fmt.Errorf("UNIQUE column %q not found", cn)
			}
		}
		if len(g) == 1 {
			s.ColumnByName(g[0]).Unique = true
		} else {
			s.UniqueGroups = append(s.UniqueGroups, g)
		}
	}
	for _, chk := range ct.Checks {
		sql, err := exprSQL(chk.Expr)
		if err != nil {
			return err
		}
		appendSchemaCheckSQL(s, chk.Name, sql)
	}
	for _, idx := range ct.Indexes {
		n := len(idx.Columns)
		if len(idx.Expressions) > n {
			n = len(idx.Expressions)
		}
		cols := make([]string, n)
		exprs := make([]string, n)
		prefixes := make([]int, n)
		for i := 0; i < n; i++ {
			if i < len(idx.Columns) && idx.Columns[i] != "" {
				cols[i] = strings.ToLower(idx.Columns[i])
				if s.ColumnIndex(cols[i]) < 0 {
					return fmt.Errorf("index %s column %q not found", idx.Name, idx.Columns[i])
				}
			}
			if i < len(idx.Expressions) {
				exprs[i] = strings.TrimSpace(idx.Expressions[i])
			}
			if i < len(idx.PrefixLen) {
				prefixes[i] = idx.PrefixLen[i]
			}
		}
		nm := strings.ToLower(idx.Name)
		if nm == "" && len(cols) > 0 && cols[0] != "" {
			nm = cols[0]
		}
		if nm == "" {
			nm = "functional_index"
		}
		dup := false
		for _, ex := range s.Indexes {
			if ex.Name == nm {
				dup = true
				break
			}
		}
		if !dup {
			s.Indexes = append(s.Indexes, IndexMeta{Name: nm, Columns: cols, Expressions: exprs, PrefixLen: prefixes, Unique: idx.Unique, Fulltext: idx.Fulltext, Spatial: idx.Spatial})
		}
	}
	for _, fk := range ct.ForeignKeys {
		cols := make([]string, len(fk.Columns))
		for i, cn := range fk.Columns {
			cols[i] = strings.ToLower(cn)
			if s.ColumnIndex(cols[i]) < 0 {
				return fmt.Errorf("FOREIGN KEY column %q not found", cn)
			}
		}
		refCols := make([]string, len(fk.RefColumns))
		for i, cn := range fk.RefColumns {
			refCols[i] = strings.ToLower(cn)
		}
		s.ForeignKeys = append(s.ForeignKeys, ForeignKey{
			Name:       fk.Name,
			Columns:    cols,
			RefTable:   strings.ToLower(fk.RefTable),
			RefColumns: refCols,
			OnDelete:   normalizeFKAction(fk.OnDelete),
			OnUpdate:   normalizeFKAction(fk.OnUpdate),
		})
	}
	return nil
}

var reAlterMetaOption = regexp.MustCompile(`(?i)\b((?:DATA|INDEX)\s+DIRECTORY|ENGINE|ROW_FORMAT|TABLESPACE|COMPRESSION|ENCRYPTION|COMMENT|BACKFILL_ROW)\b\s*(?:=\s*)?('(?:[^'\\]|\\.|'')*'|"(?:[^"\\]|\\.|"")*"|[A-Za-z0-9_.-]+)`)

func unquoteAlterOption(v string) string {
	if len(v) >= 2 && (v[0] == '\'' || v[0] == '"') && v[len(v)-1] == v[0] {
		q := v[0]
		inner := v[1 : len(v)-1]
		inner = strings.ReplaceAll(inner, string([]byte{q, q}), string(q))
		return inner
	}
	return v
}

// applyAlterMetadataOptions parses one or more space-separated table option
// assignments (ENGINE=..., ROW_FORMAT=..., TABLESPACE=..., etc.).
func (db *DB) applyAlterMetadataOptions(s *Schema, spec string) (bool, error) {
	matches := reAlterMetaOption.FindAllStringSubmatch(spec, -1)
	if len(matches) == 0 {
		return false, nil
	}
	changed := false
	for _, m := range matches {
		key := strings.ToUpper(strings.Join(strings.Fields(m[1]), " "))
		val := unquoteAlterOption(m[2])
		switch key {
		case "DATA DIRECTORY":
			if db.sqlModeHas("NO_DIR_IN_CREATE") {
				continue
			}
			if err := validateTableDirectoryPath(val); err != nil {
				return false, err
			}
			if s.DataDirectory != val {
				s.DataDirectory = val
				changed = true
			}
		case "INDEX DIRECTORY":
			if db.sqlModeHas("NO_DIR_IN_CREATE") {
				continue
			}
			if err := validateTableDirectoryPath(val); err != nil {
				return false, err
			}
			if s.IndexDirectory != val {
				s.IndexDirectory = val
				changed = true
			}
		case "ENGINE":
			eng, err := db.resolveStorageEngine(val)
			if err != nil {
				return false, err
			}
			if s.Engine != eng {
				s.Engine = eng
				changed = true
			}
		case "ROW_FORMAT":
			rf, err := normalizeRowFormat(val)
			if err != nil {
				return false, err
			}
			if s.RowFormat != rf {
				s.RowFormat = rf
				changed = true
			}
		case "TABLESPACE":
			ts := strings.Trim(val, "`'\" ")
			if _, ok := db.tablespaceDef(ts); !ok {
				return false, &mysqlDiagnosticError{code: 3118, state: "HY000", message: fmt.Sprintf("Tablespace '%s' does not exist", ts)}
			}
			if s.Tablespace != strings.ToLower(ts) {
				s.Tablespace = strings.ToLower(ts)
				changed = true
			}
		case "COMPRESSION":
			v := strings.ToUpper(strings.Trim(val, "'\"`"))
			if s.Compression != v {
				s.Compression = v
				changed = true
			}
		case "ENCRYPTION":
			v := strings.ToUpper(strings.Trim(val, "'\"`"))
			if s.Encryption != v {
				s.Encryption = v
				changed = true
			}
		case "COMMENT":
			if s.Comment != val {
				s.Comment = val
				changed = true
			}
		case "BACKFILL_ROW":
			bf, err := parseBackfillRowSetting(val)
			if err != nil {
				return false, err
			}
			if !boolPtrEqual(s.BackfillRow, bf) {
				s.BackfillRow = bf
				changed = true
			}
		}
	}
	return changed, nil
}

func alterOptionValue(spec, keyword string) string {
	rest := strings.TrimSpace(spec)
	if len(rest) >= len(keyword) && strings.EqualFold(rest[:len(keyword)], keyword) {
		rest = strings.TrimSpace(rest[len(keyword):])
	}
	rest = strings.TrimSpace(strings.TrimPrefix(rest, "="))
	rest = strings.TrimSpace(strings.TrimSuffix(rest, ";"))
	rest = strings.Trim(rest, "`'\"")
	return rest
}

func (db *DB) execAlterTableSQL(sql string, params []any) (Result, bool, error) {
	table, specs, err := splitAlterTable(sql)
	if err != nil {
		return Result{}, true, err
	}
	oldSchema, err := db.tableSchemaLocked(table)
	if err != nil {
		return Result{}, true, err
	}
	oldT := db.tables[oldSchema.Name]
	if oldT == nil {
		return Result{}, true, fmt.Errorf("table %q does not exist", table)
	}
	rows := []map[string]any{}
	err = oldT.Scan(func(slot uint64, raw []byte) error {
		if raw[0] != StatusLive {
			return nil
		}
		m, err := DecodeRow(oldSchema, raw)
		if err != nil {
			return err
		}
		rows = append(rows, m)
		return nil
	})
	if err != nil {
		return Result{}, true, err
	}
	newSchema := cloneSchema(oldSchema)
	structural := false
	accepted := 0
	forceRebuild := false
	exchangeOther := ""
	exchangePartition := ""
	exchangeValidation := true
	var exchangeOtherRows []map[string]any

	for _, spec := range specs {
		spec = strings.TrimSpace(spec)
		if spec == "" {
			continue
		}
		up := strings.ToUpper(spec)
		firstWord := strings.ToUpper(strings.Fields(spec)[0])
		if i := strings.IndexByte(firstWord, '='); i > 0 {
			firstWord = firstWord[:i]
		}
		switch firstWord {
		case "ADD":
			rest := strings.TrimSpace(spec[len("ADD"):])
			if strings.HasPrefix(strings.ToUpper(rest), "PARTITION ") {
				if newSchema.Partition == nil {
					return Result{}, true, partitionNotPartitionedErr()
				}
				entries := parsePartitionEntries(strings.TrimSpace(rest))
				if len(entries) == 0 {
					return Result{}, true, fmt.Errorf("invalid ADD PARTITION specification")
				}
				if strings.EqualFold(newSchema.Partition.Kind, "RANGE") && len(newSchema.Partition.Parts) > 0 {
					last := newSchema.Partition.Parts[len(newSchema.Partition.Parts)-1]
					if strings.EqualFold(strings.TrimSpace(last.LessThan), "MAXVALUE") {
						return Result{}, true, &mysqlDiagnosticError{code: 1481, state: "HY000", message: "MAXVALUE can only be used in last partition definition"}
					}
				}
				for _, ent := range entries {
					for _, existing := range newSchema.Partition.Parts {
						if existing.Name == ent.Name {
							return Result{}, true, fmt.Errorf("duplicate partition name %s", ent.Name)
						}
					}
					if newSchema.Partition.SubKind != "" && len(ent.SubParts) == 0 && newSchema.Partition.SubPartitions > 0 {
						for j := 0; j < newSchema.Partition.SubPartitions; j++ {
							ent.SubParts = append(ent.SubParts, PartitionEntry{Name: fmt.Sprintf("%ssp%d", ent.Name, j)})
						}
					}
					newSchema.Partition.Parts = append(newSchema.Partition.Parts, ent)
				}
				expandSubPartitions(newSchema.Partition)
				structural = true
				accepted++
				continue
			}
			if strings.HasPrefix(strings.ToUpper(rest), "PARTITIONS") {
				accepted++
				continue
			}
			if strings.HasPrefix(strings.ToUpper(rest), "COLUMN ") {
				rest = strings.TrimSpace(rest[len("COLUMN"):])
			}
			restUp := strings.ToUpper(rest)
			isConstraint := false
			for _, kw := range []string{"PRIMARY", "UNIQUE", "KEY", "INDEX", "FULLTEXT", "SPATIAL", "FOREIGN", "CHECK", "CONSTRAINT"} {
				if restUp == kw || strings.HasPrefix(restUp, kw+" ") || strings.HasPrefix(restUp, kw+"(") {
					isConstraint = true
					break
				}
			}
			if isConstraint {
				st, err := query.Parse("CREATE TABLE __alter (__dummy INT, " + rest + ")")
				if err != nil {
					return Result{}, true, fmt.Errorf("ALTER TABLE ADD: %w", err)
				}
				if st.Kind != "create_table" || st.Create == nil {
					return Result{}, true, fmt.Errorf("invalid ADD constraint")
				}
				if err := applyParsedConstraints(newSchema, st.Create); err != nil {
					return Result{}, true, err
				}
				structural = true
				accepted++
				continue
			}
			// ADD COLUMN (a int, b char) list form.
			if strings.HasPrefix(rest, "(") && strings.HasSuffix(rest, ")") {
				inner := strings.TrimSpace(rest[1 : len(rest)-1])
				st, err := query.Parse("CREATE TABLE __alter (__dummy INT, " + inner + ")")
				if err != nil {
					return Result{}, true, fmt.Errorf("ALTER TABLE ADD COLUMN: %w", err)
				}
				if st.Kind != "create_table" || st.Create == nil {
					return Result{}, true, fmt.Errorf("invalid ADD COLUMN list")
				}
				for _, cd := range st.Create.Columns[1:] {
					col, checks, err := columnFromDefDefaults(cd, columnDefaultsForSchema(oldSchema, db.realAsFloat()))
					if err != nil {
						return Result{}, true, err
					}
					if newSchema.ColumnIndex(col.Name) >= 0 {
						return Result{}, true, fmt.Errorf("duplicate column %q", col.Name)
					}
					newSchema.Columns = append(newSchema.Columns, col)
					for _, ck := range checks {
						appendSchemaCheckSQL(newSchema, "", ck)
					}
				}
				structural = true
				accepted++
				continue
			}
			clean, first, after, err := stripColumnPosition(rest)
			if err != nil {
				return Result{}, true, err
			}
			col, checks, err := parseColumnDefFromSQLDefaults(clean, columnDefaultsForSchema(oldSchema, db.realAsFloat()))
			if err != nil {
				return Result{}, true, fmt.Errorf("ALTER TABLE ADD COLUMN: %w", err)
			}
			if newSchema.ColumnIndex(col.Name) >= 0 {
				return Result{}, true, fmt.Errorf("duplicate column %q", col.Name)
			}
			cols, err := addColumnAt(newSchema.Columns, col, first, after)
			if err != nil {
				return Result{}, true, err
			}
			newSchema.Columns = cols
			for _, ck := range checks {
				appendSchemaCheckSQL(newSchema, "", ck)
			}
			structural = true
			accepted++
		case "DROP":
			rest := strings.TrimSpace(spec[len("DROP"):])
			restUp := strings.ToUpper(rest)
			if strings.HasPrefix(restUp, "PARTITION") {
				if newSchema.Partition == nil {
					return Result{}, true, partitionNotPartitionedErr()
				}
				if strings.EqualFold(newSchema.Partition.Kind, "HASH") {
					return Result{}, true, &mysqlDiagnosticError{code: 1512, state: "HY000", message: "DROP PARTITION can only be used on RANGE/LIST partitions"}
				}
				names := parsePartitionNamesList(rest[len("PARTITION"):])
				if len(names) > 0 {
					dropSet := map[string]bool{}
					for _, n := range names {
						if !partitionNameExists(oldSchema, n) {
							return Result{}, true, &mysqlDiagnosticError{code: 1507, state: "HY000", message: "Error in list of partitions to DROP"}
						}
						dropSet[strings.ToLower(strings.Trim(n, "`"))] = true
					}
					var kept []PartitionEntry
					removed := 0
					for _, pe := range newSchema.Partition.Parts {
						if dropSet[pe.Name] {
							removed++
							continue
						}
						kept = append(kept, pe)
					}
					if removed == 0 {
						return Result{}, true, &mysqlDiagnosticError{code: 1507, state: "HY000", message: "Error in list of partitions to DROP"}
					}
					if len(kept) == 0 {
						return Result{}, true, &mysqlDiagnosticError{code: 1508, state: "HY000", message: "Cannot remove all partitions, use DROP TABLE instead"}
					}
					newSchema.Partition.Parts = kept
					var keptRows []map[string]any
					for _, rmap := range rows {
						vals := rowValuesFromMap(oldSchema, rmap)
						drop := false
						for n := range dropSet {
							if partitionRowMatches(oldSchema, vals, n) {
								drop = true
								break
							}
						}
						if !drop {
							keptRows = append(keptRows, rmap)
						}
					}
					rows = keptRows
					structural = true
				}
				accepted++
				continue
			}
			switch {
			case strings.HasPrefix(restUp, "PRIMARY"):
				found := false
				for i := range newSchema.Columns {
					if newSchema.Columns[i].Primary {
						newSchema.Columns[i].Primary = false
						found = true
					}
				}
				if !found {
					return Result{}, true, fmt.Errorf("ALTER TABLE DROP PRIMARY KEY: no primary key")
				}
				newSchema.PrimaryKey = ""
				newSchema.PrimaryColumns = nil
				structural = true
			case strings.HasPrefix(restUp, "FOREIGN"):
				rest2 := strings.TrimSpace(rest[len("FOREIGN"):])
				if len(rest2) >= 3 && strings.EqualFold(rest2[:3], "KEY") {
					rest2 = strings.TrimSpace(rest2[3:])
				}
				name := cleanTableToken(strings.Fields(rest2)[0])
				found := false
				var kept []ForeignKey
				for _, fk := range newSchema.ForeignKeys {
					if strings.ToLower(fk.Name) == name {
						found = true
						continue
					}
					kept = append(kept, fk)
				}
				if !found {
					return Result{}, true, fmt.Errorf("FOREIGN KEY %q not found", name)
				}
				newSchema.ForeignKeys = kept
				structural = true
			case strings.HasPrefix(restUp, "INDEX") || strings.HasPrefix(restUp, "KEY"):
				restIdx := strings.TrimSpace(rest[strings.Index(rest, " ")+1:])
				idxName := cleanTableToken(strings.Fields(restIdx)[0])
				foundIdx := -1
				for i, idx := range newSchema.Indexes {
					if idx.Name == idxName {
						foundIdx = i
						break
					}
				}
				if foundIdx >= 0 {
					idx := newSchema.Indexes[foundIdx]
					newSchema.Indexes = append(newSchema.Indexes[:foundIdx], newSchema.Indexes[foundIdx+1:]...)
					if idx.Unique {
						if len(idx.Columns) == 1 {
							if c := newSchema.ColumnByName(idx.Columns[0]); c != nil {
								c.Unique = false
							}
						} else {
							var kept [][]string
							for _, g := range newSchema.UniqueGroups {
								if strings.Join(g, ",") == strings.Join(idx.Columns, ",") {
									continue
								}
								kept = append(kept, g)
							}
							newSchema.UniqueGroups = kept
						}
					}
					structural = true
				} else if c := newSchema.ColumnByName(idxName); c != nil && c.Unique {
					c.Unique = false
					structural = true
				} else {
					return Result{}, true, fmt.Errorf("index %q not found", idxName)
				}
			case strings.HasPrefix(restUp, "CHECK") || strings.HasPrefix(restUp, "CONSTRAINT"):
				kw := "CHECK"
				if strings.HasPrefix(restUp, "CONSTRAINT") {
					kw = "CONSTRAINT"
				}
				cname := cleanTableToken(strings.TrimSpace(rest[len(kw):]))
				removed := false
				if kw == "CONSTRAINT" {
					// DROP CONSTRAINT may name an FK constraint.
					for i := 0; i < len(newSchema.ForeignKeys); i++ {
						if strings.EqualFold(newSchema.ForeignKeys[i].Name, cname) {
							newSchema.ForeignKeys = append(newSchema.ForeignKeys[:i], newSchema.ForeignKeys[i+1:]...)
							removed = true
							break
						}
					}
				}
				if !removed {
					for i := 0; i < len(newSchema.CheckSQL); i++ {
						name := ""
						if i < len(newSchema.CheckNames) {
							name = newSchema.CheckNames[i]
						}
						if strings.EqualFold(name, cname) {
							removeSchemaCheckAt(newSchema, i)
							removed = true
							break
						}
					}
				}
				if !removed {
					return Result{}, true, &mysqlDiagnosticError{code: 3820, state: "HY000", message: fmt.Sprintf("Check constraint '%s' is not found in the table.", cname)}
				}
				structural = true
			default:
				if strings.HasPrefix(restUp, "COLUMN ") {
					rest = strings.TrimSpace(rest[len("COLUMN"):])
				}
				fields := strings.Fields(rest)
				if len(fields) == 0 {
					return Result{}, true, fmt.Errorf("DROP COLUMN requires a column name")
				}
				name := cleanTableToken(fields[0])
				idx := newSchema.ColumnIndex(name)
				if idx < 0 {
					return Result{}, true, fmt.Errorf("unknown column %q", name)
				}
				for _, fk := range newSchema.ForeignKeys {
					if containsFold(fk.Columns, name) {
						fkName := fk.Name
						if fkName == "" {
							fkName = newSchema.Name + "_ibfk_1"
						}
						return Result{}, true, fkDropColumnError(name, fkName)
					}
				}
				for _, other := range db.fkCatalogSchemasLocked() {
					if other.Name == newSchema.Name {
						continue
					}
					for _, fk := range other.ForeignKeys {
						if strings.ToLower(fk.RefTable) != newSchema.Name {
							continue
						}
						refCols := fkRefColumns(fk, oldSchema)
						if containsFold(refCols, name) {
							fkName := fk.Name
							if fkName == "" {
								fkName = other.Name + "_ibfk_1"
							}
							return Result{}, true, fkDropColumnError(name, fkName)
						}
					}
				}
				newSchema.Columns = append(newSchema.Columns[:idx], newSchema.Columns[idx+1:]...)
				removeSchemaColumnRefs(newSchema, name)
				for _, m := range rows {
					delete(m, name)
				}
				structural = true
			}
			accepted++
		case "CHANGE", "MODIFY":
			rest := strings.TrimSpace(spec[len(firstWord):])
			if strings.HasPrefix(strings.ToUpper(rest), "COLUMN ") {
				rest = strings.TrimSpace(rest[len("COLUMN"):])
			}
			var oldName string
			var defSQL string
			if firstWord == "CHANGE" {
				fields := strings.Fields(rest)
				if len(fields) < 2 {
					return Result{}, true, fmt.Errorf("CHANGE COLUMN requires old and new definitions")
				}
				oldName = cleanTableToken(fields[0])
				defSQL = strings.TrimSpace(rest[len(fields[0]):])
			} else {
				defSQL = rest
			}
			clean, first, after, err := stripColumnPosition(defSQL)
			if err != nil {
				return Result{}, true, err
			}
			col, checks, err := parseColumnDefFromSQLDefaults(clean, columnDefaultsForSchema(oldSchema, db.realAsFloat()))
			if err != nil {
				return Result{}, true, fmt.Errorf("ALTER TABLE %s: %w", firstWord, err)
			}
			if firstWord == "MODIFY" {
				oldName = col.Name
			}
			idx := newSchema.ColumnIndex(oldName)
			if idx < 0 {
				return Result{}, true, fmt.Errorf("unknown column %q", oldName)
			}
			oldColType := newSchema.Columns[idx].Type
			_ = oldColType
			// Coerce existing values and rename map keys.
			for _, m := range rows {
				if v, ok := m[oldName]; ok {
					converted := coerceAlterValue(col.Type, v)
					delete(m, oldName)
					m[col.Name] = converted
				}
			}
			cols := make([]Column, 0, len(newSchema.Columns))
			cols = append(cols, newSchema.Columns[:idx]...)
			cols = append(cols, newSchema.Columns[idx+1:]...)
			if first || after != "" {
				cols, err = addColumnAt(cols, col, first, after)
				if err != nil {
					return Result{}, true, err
				}
			} else {
				// MODIFY/CHANGE without FIRST/AFTER keeps the original position.
				out := make([]Column, 0, len(cols)+1)
				out = append(out, cols[:idx]...)
				out = append(out, col)
				out = append(out, cols[idx:]...)
				cols = out
			}
			newSchema.Columns = cols
			for _, ck := range checks {
				appendSchemaCheckSQL(newSchema, "", ck)
			}
			structural = true
			accepted++
		case "ALTER":
			rest := strings.TrimSpace(spec[len("ALTER"):])
			restUp := strings.ToUpper(rest)
			if strings.HasPrefix(restUp, "INDEX ") {
				restIdx := strings.TrimSpace(rest[len("INDEX"):])
				flds := strings.Fields(restIdx)
				if len(flds) >= 2 {
					idxName := cleanTableToken(flds[0])
					action := strings.ToUpper(strings.TrimSpace(restIdx[len(flds[0]):]))
					for i := range newSchema.Indexes {
						if strings.EqualFold(newSchema.Indexes[i].Name, idxName) {
							if action == "VISIBLE" {
								newSchema.Indexes[i].Invisible = false
							} else if action == "INVISIBLE" {
								newSchema.Indexes[i].Invisible = true
							}
							structural = true
							break
						}
					}
				}
				accepted++
				continue
			}
			if strings.HasPrefix(restUp, "CHECK ") {
				accepted++
				continue
			}
			if strings.HasPrefix(restUp, "COLUMN ") {
				rest = strings.TrimSpace(rest[len("COLUMN"):])
			}
			fields := strings.Fields(rest)
			if len(fields) < 2 {
				return Result{}, true, fmt.Errorf("invalid ALTER COLUMN specification")
			}
			colName := cleanTableToken(fields[0])
			ci := newSchema.ColumnIndex(colName)
			if ci < 0 {
				return Result{}, true, fmt.Errorf("unknown column %q", colName)
			}
			action := strings.TrimSpace(rest[len(fields[0]):])
			actionUp := strings.ToUpper(action)
			switch {
			case strings.HasPrefix(actionUp, "SET DEFAULT "):
				exprText := strings.TrimSpace(action[len("SET DEFAULT "):])
				st, err := query.Parse("SELECT " + exprText)
				if err != nil {
					return Result{}, true, fmt.Errorf("ALTER COLUMN SET DEFAULT: %w", err)
				}
				if st.Kind != "select" || st.Select == nil || len(st.Select.Items) == 0 {
					return Result{}, true, fmt.Errorf("invalid DEFAULT expression")
				}
				sqlStr, err := exprSQL(st.Select.Items[0].Expr)
				if err != nil {
					return Result{}, true, err
				}
				newSchema.Columns[ci].HasDefault = true
				newSchema.Columns[ci].DefaultSQL = sqlStr
				structural = true
			case actionUp == "DROP DEFAULT":
				newSchema.Columns[ci].HasDefault = false
				newSchema.Columns[ci].DefaultSQL = ""
				structural = true
			case actionUp == "SET NOT NULL":
				newSchema.Columns[ci].Nullable = false
				structural = true
			case actionUp == "DROP NOT NULL":
				newSchema.Columns[ci].Nullable = true
				structural = true
			case strings.HasPrefix(actionUp, "SET VISIBLE"), strings.HasPrefix(actionUp, "SET INVISIBLE"):
				// visibility metadata ignored
			default:
				return Result{}, true, fmt.Errorf("unsupported ALTER COLUMN action %q", action)
			}
			accepted++
		case "RENAME":
			rest := strings.TrimSpace(spec[len("RENAME"):])
			restUp := strings.ToUpper(rest)
			switch {
			case strings.HasPrefix(restUp, "COLUMN "):
				rest2 := strings.TrimSpace(rest[len("COLUMN"):])
				fields := strings.Fields(rest2)
				if len(fields) < 3 || !strings.EqualFold(fields[1], "TO") {
					return Result{}, true, fmt.Errorf("invalid RENAME COLUMN syntax")
				}
				oldN := cleanTableToken(fields[0])
				newN := cleanTableToken(fields[2])
				ci := newSchema.ColumnIndex(oldN)
				if ci < 0 {
					return Result{}, true, fmt.Errorf("unknown column %q", oldN)
				}
				if newSchema.ColumnIndex(newN) >= 0 {
					return Result{}, true, fmt.Errorf("duplicate column %q", newN)
				}
				newSchema.Columns[ci].Name = newN
				for _, m := range rows {
					if v, ok := m[oldN]; ok {
						delete(m, oldN)
						m[newN] = v
					}
				}
				renameSchemaColumnRefs(newSchema, oldN, newN)
				structural = true
			case strings.HasPrefix(restUp, "INDEX ") || strings.HasPrefix(restUp, "KEY "):
				restIdx := strings.TrimSpace(rest[len("INDEX"):])
				flds := strings.Fields(restIdx)
				if len(flds) >= 3 && strings.EqualFold(flds[1], "TO") {
					oldName := cleanTableToken(flds[0])
					newName := cleanTableToken(flds[2])
					foundIdx := -1
					for i, idx := range newSchema.Indexes {
						if strings.EqualFold(idx.Name, oldName) {
							foundIdx = i
							break
						}
					}
					if foundIdx < 0 {
						return Result{}, true, fmt.Errorf("index %q not found", oldName)
					}
					for i, idx := range newSchema.Indexes {
						if i != foundIdx && strings.EqualFold(idx.Name, newName) {
							return Result{}, true, fmt.Errorf("duplicate index name %q", newName)
						}
					}
					newSchema.Indexes[foundIdx].Name = newName
					structural = true
				}
			default:
				target := strings.TrimSpace(rest)
				if strings.HasPrefix(strings.ToUpper(target), "TO ") {
					target = strings.TrimSpace(target[len("TO"):])
				} else if strings.HasPrefix(strings.ToUpper(target), "AS ") {
					target = strings.TrimSpace(target[len("AS "):])
				}
				newName := cleanTableToken(target)
				if newName == "" {
					return Result{}, true, fmt.Errorf("invalid RENAME TABLE target")
				}
				if err := db.renameTableLocked(oldSchema.Name, newName); err != nil {
					return Result{}, true, err
				}
				return Result{Message: fmt.Sprintf("table %s renamed to %s", oldSchema.Name, newName)}, true, nil
			}
			accepted++
		case "TRUNCATE":
			if strings.HasPrefix(up, "TRUNCATE PARTITION") {
				if oldSchema.Partition == nil {
					return Result{}, true, partitionNotPartitionedErr()
				}
				names := parsePartitionNamesList(spec[len("TRUNCATE PARTITION"):])
				for _, n := range names {
					if !partitionNameExists(oldSchema, n) {
						return Result{}, true, partitionUnknownErr(n, oldSchema.Name)
					}
				}
				dropSet := map[string]bool{}
				for _, n := range names {
					dropSet[strings.ToLower(strings.Trim(n, "`"))] = true
				}
				var keptRows []map[string]any
				for _, rmap := range rows {
					vals := rowValuesFromMap(oldSchema, rmap)
					drop := false
					for n := range dropSet {
						if partitionRowMatches(oldSchema, vals, n) {
							drop = true
							break
						}
					}
					if !drop {
						keptRows = append(keptRows, rmap)
					}
				}
				rows = keptRows
				forceRebuild = true
				structural = true
			}
			accepted++
		case "COALESCE":
			if newSchema.Partition == nil {
				return Result{}, true, partitionNotPartitionedErr()
			}
			if !strings.EqualFold(newSchema.Partition.Kind, "HASH") {
				return Result{}, true, &mysqlDiagnosticError{code: 1509, state: "HY000", message: "COALESCE PARTITION can only be used on HASH/KEY partitions"}
			}
			m := regexp.MustCompile(`(?is)^coalesce\s+partition\s+(\d+)`).FindStringSubmatch(spec)
			if m != nil && newSchema.Partition != nil {
				n, _ := strconv.Atoi(m[1])
				if n <= 0 {
					return Result{}, true, &mysqlDiagnosticError{code: 1731, state: "HY000", message: "Not enough partitions"}
				}
				if n >= len(newSchema.Partition.Parts) {
					return Result{}, true, &mysqlDiagnosticError{code: 1508, state: "HY000", message: "Cannot remove all partitions, use DROP TABLE instead"}
				}
				newSchema.Partition.Parts = newSchema.Partition.Parts[:len(newSchema.Partition.Parts)-n]
				structural = true
			}
			forceRebuild = true
			accepted++
		case "REORGANIZE":
			if newSchema.Partition == nil {
				return Result{}, true, partitionNotPartitionedErr()
			}
			m := regexp.MustCompile(`(?is)^reorganize\s+partition\s+(.+?)\s+into\s*\((.*)\)\s*$`).FindStringSubmatch(spec)
			if m == nil {
				return Result{}, true, fmt.Errorf("invalid REORGANIZE PARTITION specification: %s", spec)
			}
			oldNames := parsePartitionNamesList(m[1])
			oldSet := map[string]bool{}
			for _, n := range oldNames {
				oldSet[strings.ToLower(strings.Trim(n, "`"))] = true
			}
			newEntries := parsePartitionEntries(m[2])
			if len(newEntries) == 0 {
				return Result{}, true, fmt.Errorf("invalid REORGANIZE PARTITION definition")
			}
			for i := range newEntries {
				if newSchema.Partition.SubKind != "" && len(newEntries[i].SubParts) == 0 && newSchema.Partition.SubPartitions > 0 {
					for j := 0; j < newSchema.Partition.SubPartitions; j++ {
						newEntries[i].SubParts = append(newEntries[i].SubParts, PartitionEntry{Name: fmt.Sprintf("%ssp%d", newEntries[i].Name, j)})
					}
				}
			}
			var rebuilt []PartitionEntry
			inserted := false
			for _, pe := range newSchema.Partition.Parts {
				if oldSet[pe.Name] {
					if !inserted {
						rebuilt = append(rebuilt, newEntries...)
						inserted = true
					}
					continue
				}
				rebuilt = append(rebuilt, pe)
			}
			if !inserted {
				return Result{}, true, &mysqlDiagnosticError{code: 1507, state: "HY000", message: "Error in list of partitions to REORGANIZE"}
			}
			seen := map[string]bool{}
			for _, pe := range rebuilt {
				if seen[pe.Name] {
					return Result{}, true, fmt.Errorf("duplicate partition name %s", pe.Name)
				}
				seen[pe.Name] = true
			}
			newSchema.Partition.Parts = rebuilt
			expandSubPartitions(newSchema.Partition)
			forceRebuild = true
			structural = true
			accepted++
		case "REBUILD", "OPTIMIZE", "REPAIR":
			if strings.Contains(up, "PARTITION") {
				if newSchema.Partition == nil {
					return Result{}, true, partitionNotPartitionedErr()
				}
				idx := strings.Index(up, "PARTITION")
				names := parsePartitionNamesList(spec[idx+len("PARTITION"):])
				for _, n := range names {
					if !partitionNameExists(oldSchema, n) {
						return Result{}, true, &mysqlDiagnosticError{code: 1507, state: "HY000", message: fmt.Sprintf("Error in list of partitions to %s", firstWord)}
					}
				}
			}
			// Partition maintenance: rewrite/re-encode the fixed-width rows.
			forceRebuild = true
			structural = true
			accepted++
		case "PARTITION":
			if !strings.HasPrefix(up, "PARTITION BY") && !strings.HasPrefix(up, "PARTITION") {
				return Result{}, true, fmt.Errorf("invalid PARTITION specification: %s", spec)
			}
			pm := parsePartitionSQL(spec)
			if pm == nil {
				return Result{}, true, fmt.Errorf("invalid PARTITION BY specification: %s", spec)
			}
			if err := validatePartitionMeta(newSchema, pm); err != nil {
				return Result{}, true, err
			}
			newSchema.Partition = pm
			for _, rmap := range rows {
				vals := rowValuesFromMap(oldSchema, rmap)
				if ok, _ := partitionRowAssigned(newSchema, vals); !ok {
					return Result{}, true, &mysqlDiagnosticError{code: 1526, state: "HY000", message: "Table has no partition for some existing values"}
				}
			}
			structural = true
			accepted++
		case "REMOVE":
			if !strings.HasPrefix(up, "REMOVE PARTITIONING") {
				return Result{}, true, fmt.Errorf("invalid REMOVE specification: %s", spec)
			}
			newSchema.Partition = nil
			structural = true
			accepted++
		case "ANALYZE", "CHECK":
			if strings.Contains(up, " PARTITION") {
				forceRebuild = true
				structural = true
			}
			accepted++
		case "EXCHANGE":
			m := regexp.MustCompile(`(?is)^exchange\s+partition\s+(\S+)\s+with\s+table\s+([^\s;]+)(\s+without\s+validation)?$`).FindStringSubmatch(spec)
			if m == nil {
				return Result{}, true, fmt.Errorf("invalid EXCHANGE PARTITION specification: %s", spec)
			}
			exchangePartition = cleanTableToken(m[1])
			if newSchema.Partition == nil {
				return Result{}, true, partitionNotPartitionedErr()
			}
			if !partitionNameExists(newSchema, exchangePartition) {
				return Result{}, true, partitionUnknownErr(m[1], oldSchema.Name)
			}
			exchangeValidation = strings.TrimSpace(m[3]) == ""
			otherName := cleanTableToken(m[2])
			otherSchema, oerr := db.tableSchemaLocked(otherName)
			if oerr != nil {
				return Result{}, true, oerr
			}
			if len(otherSchema.Columns) != len(oldSchema.Columns) {
				return Result{}, true, &mysqlDiagnosticError{code: 1736, state: "HY000", message: "Tables have different definitions"}
			}
			for i := range otherSchema.Columns {
				a, b := otherSchema.Columns[i], oldSchema.Columns[i]
				if a.Type.Kind != b.Type.Kind || a.Type.Length != b.Type.Length ||
					a.Type.Precision != b.Type.Precision || a.Type.Scale != b.Type.Scale || a.Unsigned != b.Unsigned ||
					a.Type.SubType != b.Type.SubType || strings.Join(a.Type.Values, "\x00") != strings.Join(b.Type.Values, "\x00") ||
					a.Nullable != b.Nullable || a.AutoIncrement != b.AutoIncrement || a.HasDefault != b.HasDefault ||
					a.DefaultSQL != b.DefaultSQL || a.Charset != b.Charset || a.Collation != b.Collation {
					return Result{}, true, &mysqlDiagnosticError{code: 1736, state: "HY000", message: "Tables have different definitions"}
				}
			}
			otherT := db.tableOrNil(otherName)
			if otherT == nil {
				return Result{}, true, fmt.Errorf("table %q does not exist", otherName)
			}
			exchangeOther = otherName
			oerr = otherT.Scan(func(slot uint64, raw []byte) error {
				if raw[0] != StatusLive {
					return nil
				}
				vv, derr := DecodeRow(otherSchema, raw)
				if derr != nil {
					return derr
				}
				exchangeOtherRows = append(exchangeOtherRows, vv)
				return nil
			})
			if oerr != nil {
				return Result{}, true, oerr
			}
			accepted++
		case "CONVERT":
			if !strings.HasPrefix(up, "CONVERT TO ") {
				return Result{}, true, fmt.Errorf("invalid CONVERT TO specification: %s", spec)
			}
			cs, coll, err := parseAlterCharsetCollation(spec)
			if err != nil {
				return Result{}, true, err
			}
			if coll == "" {
				coll = defaultCollationForCharset(cs)
			}
			newSchema.Charset = cs
			newSchema.Collation = coll
			for i := range newSchema.Columns {
				c := &newSchema.Columns[i]
				if c.Type.IsCharacter() {
					c.Charset = cs
					if charsetOfCollation(coll) == cs {
						c.Collation = coll
					} else {
						c.Collation = defaultCollationForCharset(cs)
					}
				}
			}
			structural = true
			accepted++
		case "DEFAULT", "CHARACTER", "CHARSET", "COLLATE":
			if firstWord == "DEFAULT" && !strings.HasPrefix(up, "DEFAULT ") {
				// DEFAULT alone (or other option): tolerate
				accepted++
				continue
			}
			restSpec := spec
			if firstWord == "DEFAULT" {
				restSpec = strings.TrimSpace(spec[len("DEFAULT"):])
			}
			cs, coll, err := parseAlterCharsetCollation(restSpec)
			if err != nil {
				return Result{}, true, err
			}
			if cs != "" {
				newSchema.Charset = cs
			}
			if coll != "" {
				newSchema.Collation = coll
			} else if cs != "" {
				newSchema.Collation = defaultCollationForCharset(cs)
			}
			structural = true
			accepted++
		case "ENGINE", "ROW_FORMAT", "TABLESPACE", "COMPRESSION", "ENCRYPTION", "COMMENT", "BACKFILL_ROW", "DATA", "INDEX":
			changed, oerr := db.applyAlterMetadataOptions(newSchema, spec)
			if oerr != nil {
				return Result{}, true, oerr
			}
			if changed {
				structural = true
				accepted++
			}
		case "ALGORITHM", "LOCK", "WITH", "WITHOUT", "ENABLE", "DISABLE", "FORCE", "DISCARD", "IMPORT",
			"ORDER", "AUTO_INCREMENT", "UPGRADE":
			// Table options, visibility, partition maintenance, and ordering are
			// no-ops on the fixed-width layout.
			accepted++
		default:
			_ = up
			// Parser accepted permissive trailing forms; ignore metadata tokens.
		}
	}
	_ = accepted
	if exchangeOther != "" {
		otherSchema, oerr := db.tableSchemaLocked(exchangeOther)
		if oerr != nil {
			return Result{}, true, oerr
		}
		oldRows := append([]map[string]any(nil), rows...)
		if oldSchema.Partition != nil {
			if otherSchema.Partition != nil {
				return Result{}, true, &mysqlDiagnosticError{code: 1732, state: "HY000", message: fmt.Sprintf("Table to exchange with partition is partitioned: '%s'", otherSchema.Name)}
			}
			var oldInPart, oldOutPart []map[string]any
			for _, rmap := range oldRows {
				vals := rowValuesFromMap(oldSchema, rmap)
				if partitionRowMatches(oldSchema, vals, exchangePartition) {
					oldInPart = append(oldInPart, rmap)
				} else {
					oldOutPart = append(oldOutPart, rmap)
				}
			}
			if exchangeValidation {
				for _, rmap := range exchangeOtherRows {
					vals := rowValuesFromMap(otherSchema, rmap)
					if !partitionRowMatches(oldSchema, vals, exchangePartition) {
						return Result{}, true, &mysqlDiagnosticError{code: 1737, state: "HY000", message: "Found a row that does not match the partition"}
					}
				}
			}
			newOldRows := append(oldOutPart, exchangeOtherRows...)
			if err := db.rebuildTableWithSchemaLocked(oldSchema.Name, oldSchema, newOldRows); err != nil {
				return Result{}, true, err
			}
			if err := db.rebuildTableWithSchemaLocked(otherSchema.Name, otherSchema, oldInPart); err != nil {
				return Result{}, true, err
			}
			return Result{Message: fmt.Sprintf("partition %s exchanged with table %s", exchangePartition, exchangeOther)}, true, nil
		}
		if err := db.rebuildTableWithSchemaLocked(oldSchema.Name, oldSchema, exchangeOtherRows); err != nil {
			return Result{}, true, err
		}
		if err := db.rebuildTableWithSchemaLocked(otherSchema.Name, otherSchema, oldRows); err != nil {
			return Result{}, true, err
		}
		return Result{Message: fmt.Sprintf("partition exchanged with table %s", exchangeOther)}, true, nil
	}
	if !structural {
		return Result{Message: "ALTER TABLE accepted (metadata/no-op specification)"}, true, nil
	}
	if err := validatePartitionMeta(newSchema, newSchema.Partition); err != nil {
		return Result{}, true, err
	}
	if err := recomputeSchema(newSchema); err != nil {
		return Result{}, true, err
	}
	if err := db.validateSchemaDefaults(newSchema); err != nil {
		return Result{}, true, err
	}
	if newSchema.SchemaHash == oldSchema.SchemaHash {
		metaChanged := false
		if oldSchema.Engine != newSchema.Engine {
			oldSchema.Engine = newSchema.Engine
			metaChanged = true
		}
		if oldSchema.RowFormat != newSchema.RowFormat {
			oldSchema.RowFormat = newSchema.RowFormat
			metaChanged = true
		}
		if oldSchema.Tablespace != newSchema.Tablespace {
			oldSchema.Tablespace = newSchema.Tablespace
			metaChanged = true
		}
		if oldSchema.Compression != newSchema.Compression {
			oldSchema.Compression = newSchema.Compression
			metaChanged = true
		}
		if oldSchema.Encryption != newSchema.Encryption {
			oldSchema.Encryption = newSchema.Encryption
			metaChanged = true
		}
		if oldSchema.Comment != newSchema.Comment {
			oldSchema.Comment = newSchema.Comment
			metaChanged = true
		}
		if oldSchema.DataDirectory != newSchema.DataDirectory {
			oldSchema.DataDirectory = newSchema.DataDirectory
			metaChanged = true
		}
		if oldSchema.IndexDirectory != newSchema.IndexDirectory {
			oldSchema.IndexDirectory = newSchema.IndexDirectory
			metaChanged = true
		}
		if !boolPtrEqual(oldSchema.BackfillRow, newSchema.BackfillRow) {
			oldSchema.BackfillRow = cloneBoolPtr(newSchema.BackfillRow)
			metaChanged = true
		}
		if oldSchema.Charset != newSchema.Charset {
			oldSchema.Charset = newSchema.Charset
			metaChanged = true
		}
		if oldSchema.Collation != newSchema.Collation {
			oldSchema.Collation = newSchema.Collation
			metaChanged = true
		}
		if metaChanged {
			db.cat.Tables[oldSchema.Name] = oldSchema
			if t := db.tableOrNil(oldSchema.Name); t != nil {
				t.Schema = oldSchema
			}
			if err := writeCatalog(db.dir, db.cat); err != nil {
				return Result{}, true, err
			}
			db.core.genMu.Lock()
			db.core.schemaGen++
			db.core.genMu.Unlock()
			return Result{Message: fmt.Sprintf("table %s altered", newSchema.Name)}, true, nil
		}
		if forceRebuild {
			if err := db.rebuildTableWithSchemaLocked(oldSchema.Name, oldSchema, rows); err != nil {
				return Result{}, true, err
			}
			return Result{Message: fmt.Sprintf("table %s rebuilt", oldSchema.Name)}, true, nil
		}
		return Result{Message: "ALTER TABLE accepted (no schema change)"}, true, nil
	}
	for _, m := range rows {
		if err := applyRowDefaults(newSchema, m); err != nil {
			return Result{}, true, err
		}
		for ci := range newSchema.Columns {
			c := &newSchema.Columns[ci]
			if v, ok := m[c.Name]; ok {
				m[c.Name] = coerceAlterValue(c.Type, v)
			}
		}
		if err := applyRowGenerationChecks(newSchema, m); err != nil {
			return Result{}, true, err
		}
	}
	if err := db.rebuildTableWithSchemaLocked(oldSchema.Name, newSchema, rows); err != nil {
		return Result{}, true, err
	}
	return Result{Message: fmt.Sprintf("table %s altered", newSchema.Name)}, true, nil
}
