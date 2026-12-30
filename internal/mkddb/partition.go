package mkddb

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// PartitionEntry describes one logical partition definition.
type PartitionEntry struct {
	Name     string           `json:"name"`
	LessThan string           `json:"less_than,omitempty"`
	Values   []string         `json:"values,omitempty"`
	SubParts []PartitionEntry `json:"sub_parts,omitempty"`
}

// PartitionMeta stores logical partition metadata on a schema. Fixed-width
// rows remain in the base table; partition predicates drive EXCHANGE/REBUILD
// and SELECT ... PARTITION(p) filtering.
type PartitionMeta struct {
	Kind          string           `json:"kind"` // RANGE, LIST, HASH
	Column        string           `json:"column,omitempty"`
	ExprSQL       string           `json:"expr_sql,omitempty"`
	Parts         []PartitionEntry `json:"parts,omitempty"`
	ColumnsForm   bool             `json:"columns_form,omitempty"`
	Columns       []string         `json:"columns,omitempty"`
	SubKind       string           `json:"sub_kind,omitempty"`
	SubColumn     string           `json:"sub_column,omitempty"`
	SubExprSQL    string           `json:"sub_expr_sql,omitempty"`
	SubColumns    []string         `json:"sub_columns,omitempty"`
	SubPartitions int              `json:"sub_partitions,omitempty"`
}

func extractBalancedGroup(s string, open int) (string, int, bool) {
	if open < 0 || open >= len(s) || s[open] != '(' {
		return "", open, false
	}
	depth := 0
	var quote byte
	for i := open; i < len(s); i++ {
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
			depth--
			if depth == 0 {
				return strings.TrimSpace(s[open+1 : i]), i, true
			}
		}
	}
	return "", open, false
}

func splitTopLevelCSV(s string) []string {
	var out []string
	depth := 0
	var quote byte
	start := 0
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
		case ',':
			if depth == 0 {
				if p := strings.TrimSpace(s[start:i]); p != "" {
					out = append(out, p)
				}
				start = i + 1
			}
		}
	}
	if p := strings.TrimSpace(s[start:]); p != "" {
		out = append(out, p)
	}
	return out
}

var rePartitionName = regexp.MustCompile("(?is)^\\s*`?([A-Za-z0-9_$]+)`?")
var rePartitionIdent = regexp.MustCompile("^`?[A-Za-z_][A-Za-z0-9_$]*`?$")

func isPartWordChar(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '$'
}

func findPartitionTopWord(s, word string) int {
	up := strings.ToUpper(s)
	w := strings.ToUpper(word)
	for i := 0; i+len(w) <= len(s); i++ {
		if up[i:i+len(w)] != w {
			continue
		}
		if i > 0 && isPartWordChar(s[i-1]) {
			continue
		}
		if i+len(w) < len(s) && isPartWordChar(s[i+len(w)]) {
			continue
		}
		return i
	}
	return -1
}

func parsePartitionClauseFrom(rest string) (kind, exprSQL, column, tail string, ok bool) {
	rest = strings.TrimSpace(rest)
	up := strings.ToUpper(rest)
	if strings.HasPrefix(up, "LINEAR ") {
		rest = strings.TrimSpace(rest[len("LINEAR "):])
		up = strings.ToUpper(rest)
	}
	switch {
	case strings.HasPrefix(up, "RANGE"):
		kind = "RANGE"
		rest = rest[len("RANGE"):]
	case strings.HasPrefix(up, "LIST"):
		kind = "LIST"
		rest = rest[len("LIST"):]
	case strings.HasPrefix(up, "HASH"):
		kind = "HASH"
		rest = rest[len("HASH"):]
	case strings.HasPrefix(up, "KEY"):
		kind = "HASH"
		rest = rest[len("KEY"):]
	default:
		return "", "", "", "", false
	}
	op := strings.IndexByte(rest, '(')
	if op < 0 {
		return "", "", "", "", false
	}
	exprSQL, closeIdx, ok2 := extractBalancedGroup(rest, op)
	if !ok2 {
		return "", "", "", "", false
	}
	exprSQL = strings.TrimSpace(exprSQL)
	column = ""
	if rePartitionIdent.MatchString(exprSQL) {
		column = strings.ToLower(strings.Trim(exprSQL, "`"))
	}
	tail = strings.TrimSpace(rest[closeIdx+1:])
	return kind, exprSQL, column, tail, true
}

// partitionPrefixHasColumns reports whether a RANGE/LIST clause uses the
// COLUMNS form (e.g. RANGE COLUMNS (a, b)).
func partitionPrefixHasColumns(rest string) bool {
	r := strings.ToUpper(strings.TrimSpace(rest))
	if i := strings.IndexByte(r, '('); i >= 0 {
		r = strings.TrimSpace(r[:i])
	}
	if strings.HasPrefix(r, "LINEAR ") {
		r = strings.TrimSpace(r[len("LINEAR "):])
	}
	for _, kind := range []string{"RANGE", "LIST"} {
		if strings.HasPrefix(r, kind) {
			after := strings.TrimSpace(r[len(kind):])
			return after == "COLUMNS"
		}
	}
	return false
}

func parsePartitionValuesInto(rest string, ent *PartitionEntry) {
	idx := findPartitionTopWord(rest, "VALUES")
	if idx < 0 {
		return
	}
	vrest := rest[idx+len("VALUES"):]
	vup := strings.ToUpper(strings.TrimSpace(vrest))
	if strings.HasPrefix(vup, "LESS THAN") {
		after := vrest[len("LESS THAN"):]
		if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(after)), "MAXVALUE") {
			ent.LessThan = "MAXVALUE"
			return
		}
		if op := strings.IndexByte(after, '('); op >= 0 {
			if inner, _, ok := extractBalancedGroup(after, op); ok {
				ent.LessThan = strings.TrimSpace(inner)
			}
		}
		return
	}
	if strings.HasPrefix(vup, "IN") {
		after := vrest[len("IN"):]
		if op := strings.IndexByte(after, '('); op >= 0 {
			if inner, _, ok := extractBalancedGroup(after, op); ok {
				ent.Values = splitTopLevelCSV(inner)
			}
		}
	}
}

func parseSubPartitionDefs(text string) []PartitionEntry {
	s := strings.TrimSpace(text)
	if strings.HasPrefix(s, "(") {
		if inner, _, ok := extractBalancedGroup(s, 0); ok {
			s = inner
		}
	}
	var out []PartitionEntry
	for _, seg := range splitTopLevelCSV(s) {
		t := strings.TrimSpace(seg)
		up := strings.ToUpper(t)
		if !strings.HasPrefix(up, "SUBPARTITION") {
			continue
		}
		t = strings.TrimSpace(t[len("SUBPARTITION"):])
		m := rePartitionName.FindStringSubmatch(t)
		if m == nil {
			continue
		}
		ent := PartitionEntry{Name: strings.ToLower(m[1])}
		parsePartitionValuesInto(strings.TrimSpace(t[len(m[0]):]), &ent)
		out = append(out, ent)
	}
	return out
}

func parseOnePartitionDef(seg string) (PartitionEntry, bool) {
	s := strings.TrimSpace(seg)
	up := strings.ToUpper(s)
	if !strings.HasPrefix(up, "PARTITION") {
		return PartitionEntry{}, false
	}
	if len(s) > len("PARTITION") && isPartWordChar(s[len("PARTITION")]) {
		return PartitionEntry{}, false
	}
	s = strings.TrimSpace(s[len("PARTITION"):])
	m := rePartitionName.FindStringSubmatch(s)
	if m == nil {
		return PartitionEntry{}, false
	}
	ent := PartitionEntry{Name: strings.ToLower(m[1])}
	rest := strings.TrimSpace(s[len(m[0]):])
	parsePartitionValuesInto(rest, &ent)
	if sup := findPartitionTopWord(rest, "SUBPARTITION"); sup >= 0 {
		ent.SubParts = parseSubPartitionDefs(rest[sup:])
	}
	return ent, true
}

var rePartitionWord = regexp.MustCompile(`(?i)\bPARTITION\b`)

func parsePartitionEntries(text string) []PartitionEntry {
	s := strings.TrimSpace(text)
	if s == "" {
		return nil
	}
	if strings.HasPrefix(s, "(") && strings.HasSuffix(s, ")") {
		if inner, _, ok := extractBalancedGroup(s, 0); ok {
			innerT := strings.TrimSpace(inner)
			if innerT != "" && findPartitionTopWord(innerT, "PARTITION") >= 0 {
				s = innerT
			}
		}
	}
	var out []PartitionEntry
	for _, seg := range splitTopLevelCSV(s) {
		if ent, ok := parseOnePartitionDef(seg); ok {
			out = append(out, ent)
		}
	}
	if len(out) == 0 {
		// Fallback: legacy regex scan over concatenated PARTITION clauses.
		locs := rePartitionWord.FindAllStringIndex(s, -1)
		for i, loc := range locs {
			segEnd := len(s)
			if i+1 < len(locs) {
				segEnd = locs[i+1][0]
			}
			seg := "PARTITION " + strings.TrimSpace(s[loc[1]:segEnd])
			if ent, ok := parseOnePartitionDef(seg); ok {
				out = append(out, ent)
			}
		}
	}
	return out
}

func validatePartitionMeta(s *Schema, pm *PartitionMeta) error {
	if pm == nil {
		return nil
	}
	if pm.Column != "" && s.ColumnIndex(pm.Column) < 0 {
		return fmt.Errorf("partition column %q not found", pm.Column)
	}
	if pm.SubColumn != "" && s.ColumnIndex(pm.SubColumn) < 0 {
		return fmt.Errorf("subpartition column %q not found", pm.SubColumn)
	}
	return nil
}

func expandSubPartitions(pm *PartitionMeta) {
	if pm == nil || (pm.SubKind != "HASH" && pm.SubKind != "KEY") {
		return
	}
	if pm.SubPartitions <= 0 {
		return
	}
	for i := range pm.Parts {
		if len(pm.Parts[i].SubParts) == 0 {
			for j := 0; j < pm.SubPartitions; j++ {
				pm.Parts[i].SubParts = append(pm.Parts[i].SubParts, PartitionEntry{Name: fmt.Sprintf("%ssp%d", pm.Parts[i].Name, j)})
			}
		}
	}
}

// parsePartitionSQL parses MySQL RANGE/LIST/HASH partition clauses with optional
// SUBPARTITION BY definitions.
func parsePartitionSQL(raw string) *PartitionMeta {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	up := strings.ToUpper(raw)
	byIdx := strings.Index(up, "PARTITION BY")
	if byIdx < 0 {
		return nil
	}
	rest := strings.TrimSpace(raw[byIdx+len("PARTITION BY"):])
	columnsForm := partitionPrefixHasColumns(rest)
	kind, exprSQL, column, tail, ok := parsePartitionClauseFrom(rest)
	if !ok {
		return nil
	}
	meta := &PartitionMeta{Kind: kind, ExprSQL: exprSQL, Column: column, ColumnsForm: columnsForm}
	if columnsForm {
		for _, p := range splitTopLevelCSV(exprSQL) {
			meta.Columns = append(meta.Columns, cleanPartitionIdent(p))
		}
	}
	count := 0
	if m := regexp.MustCompile(`(?i)^\s*PARTITIONS\s+(\d+)\b`).FindStringSubmatch(tail); m != nil {
		count, _ = strconv.Atoi(m[1])
		tail = strings.TrimSpace(tail[len(m[0]):])
	}
	if sup := findPartitionTopWord(tail, "SUBPARTITION BY"); sup >= 0 {
		subRest := strings.TrimSpace(tail[sup+len("SUBPARTITION BY"):])
		subColumns := partitionPrefixHasColumns(subRest)
		skind, sexpr, scol, stail, sok := parsePartitionClauseFrom(subRest)
		if sok {
			meta.SubKind = skind
			meta.SubExprSQL = sexpr
			meta.SubColumn = scol
			if subColumns {
				for _, p := range splitTopLevelCSV(sexpr) {
					meta.SubColumns = append(meta.SubColumns, cleanPartitionIdent(p))
				}
			}
			tail = stail
		}
	}
	if meta.SubKind != "" {
		if m := regexp.MustCompile(`(?i)^\s*SUBPARTITIONS\s+(\d+)\b`).FindStringSubmatch(tail); m != nil {
			meta.SubPartitions, _ = strconv.Atoi(m[1])
			tail = strings.TrimSpace(tail[len(m[0]):])
		}
	}
	if op := strings.IndexByte(tail, '('); op >= 0 {
		if inner, _, ok := extractBalancedGroup(tail, op); ok {
			meta.Parts = parsePartitionEntries(inner)
		}
	}
	if kind == "HASH" && len(meta.Parts) == 0 && count > 0 {
		for i := 0; i < count; i++ {
			meta.Parts = append(meta.Parts, PartitionEntry{Name: fmt.Sprintf("p%d", i)})
		}
	}
	expandSubPartitions(meta)
	return meta
}

func firstWordOrPrefix(s string, candidates []string) string {
	u := strings.ToUpper(s)
	for _, c := range candidates {
		if strings.HasPrefix(u, c) {
			return c
		}
	}
	return ""
}

// partitionMaxValueType is a sentinel for MAXVALUE inside RANGE COLUMNS
// tuple bounds.
type partitionMaxValueType struct{}

var partitionMaxValue = partitionMaxValueType{}

func parseBoundLiteral(s string) (val any, isMax bool, ok bool) {
	trim := strings.TrimSpace(s)
	if strings.EqualFold(trim, "MAXVALUE") {
		return nil, true, true
	}
	if strings.HasPrefix(trim, "(") && strings.HasSuffix(trim, ")") {
		if inner, closeIdx, okb := extractBalancedGroup(trim, 0); okb && closeIdx == len(trim)-1 {
			trim = strings.TrimSpace(inner)
		}
	}
	if strings.EqualFold(trim, "MAXVALUE") {
		return nil, true, true
	}
	parts := splitTopLevelCSV(trim)
	if len(parts) > 1 {
		vals := make([]any, len(parts))
		for i, p := range parts {
			v, isM, okp := parseBoundLiteral(p)
			if !okp {
				return nil, false, false
			}
			if isM {
				v = partitionMaxValue
			}
			vals[i] = v
		}
		return vals, false, true
	}
	st, err := query.Parse("SELECT " + trim)
	if err != nil || st.Select == nil || len(st.Select.Items) == 0 {
		return nil, false, false
	}
	env := newEvalCtx(nil, nil, nil).withRow(&rowCtx{rel: &relation{}, vals: nil})
	v, err := evalE(env, st.Select.Items[0].Expr)
	if err != nil {
		return nil, false, false
	}
	return v, false, true
}

func partitionKeyValue(schema *Schema, vals []any, column, exprSQL string, columns []string) (any, bool) {
	if len(columns) > 1 {
		out := make([]any, len(columns))
		for i, cn := range columns {
			idx := schema.ColumnIndex(cn)
			if idx < 0 || idx >= len(vals) {
				return nil, false
			}
			out[i] = vals[idx]
		}
		return out, true
	}
	if len(columns) == 1 && column == "" {
		column = columns[0]
	}
	if column != "" {
		idx := schema.ColumnIndex(column)
		if idx < 0 || idx >= len(vals) {
			return nil, false
		}
		return vals[idx], true
	}
	if exprSQL == "" {
		return nil, false
	}
	rowMap := make(map[string]any, len(schema.Columns))
	for i, c := range schema.Columns {
		if i < len(vals) {
			rowMap[c.Name] = vals[i]
		}
	}
	rel := schemaRowRelation(schema, rowMap)
	env := newEvalCtx(nil, nil, nil).withRow(&rowCtx{rel: rel, vals: rel.rows[0]})
	v, err := evalSQLExpr(env, exprSQL)
	if err != nil {
		return nil, false
	}
	return v, true
}

func partitionValueForRow(meta *PartitionMeta, schema *Schema, vals []any) (any, bool) {
	if meta == nil {
		return nil, false
	}
	return partitionKeyValue(schema, vals, meta.Column, meta.ExprSQL, meta.Columns)
}

func partitionEntriesMatch(kind string, entries []PartitionEntry, keyVal any, partName string) bool {
	switch strings.ToUpper(kind) {
	case "RANGE":
		prev := any(nil)
		for i, pe := range entries {
			upper, isMax, ok := parseBoundLiteral(pe.LessThan)
			if strings.TrimSpace(pe.LessThan) == "" || strings.EqualFold(strings.TrimSpace(pe.LessThan), "MAXVALUE") {
				upper, isMax, ok = nil, true, true
			}
			if !ok {
				return pe.Name == partName
			}
			matchesLower := true
			if keyVal != nil && i > 0 && prev != nil {
				cmp, hasNull, err := compareSQL(keyVal, prev)
				if err == nil && !hasNull && cmp < 0 {
					matchesLower = false
				}
			}
			if keyVal == nil {
				matchesLower = i == 0
			}
			matchesUpper := true
			if isMax {
				matchesUpper = true
			} else if keyVal != nil && upper != nil {
				cmp, hasNull, err := compareSQL(keyVal, upper)
				if err == nil && !hasNull && cmp >= 0 {
					matchesUpper = false
				}
			}
			if matchesLower && matchesUpper && pe.Name == partName {
				return true
			}
			prev = upper
		}
		return false
	case "LIST":
		for _, pe := range entries {
			if pe.Name != partName {
				continue
			}
			for _, raw := range pe.Values {
				v, _, ok := parseBoundLiteral(raw)
				if !ok {
					continue
				}
				if keyVal == nil && v == nil {
					return true
				}
				if keyVal == nil || v == nil {
					continue
				}
				cmp, hasNull, err := compareSQL(keyVal, v)
				if err == nil && !hasNull && cmp == 0 {
					return true
				}
			}
			return false
		}
		return false
	case "HASH":
		n := len(entries)
		if n == 0 {
			return true
		}
		idx := -1
		for i, pe := range entries {
			if pe.Name == partName {
				idx = i
				break
			}
		}
		if idx < 0 {
			return false
		}
		var iv int64
		if keyVal != nil {
			var ok bool
			iv, ok = intSQL(keyVal)
			if !ok {
				return true
			}
		}
		if iv < 0 {
			iv = -iv
		}
		return int(iv%int64(n)) == idx
	}
	return true
}

// partitionRowMatches reports whether vals belongs to the named partition or
// subpartition.
// prunePartitionsForSelect derives a static partition-pruning allowlist from
// top-level WHERE conjuncts on a single-column partition key. A nil return
// means no pruning was applied; an empty non-nil slice means no partitions can
// match.
func prunePartitionsForSelect(schema *Schema, where query.Expr, params []any) []string {
	if schema == nil || schema.Partition == nil || len(schema.Partition.Parts) == 0 || where == nil {
		return nil
	}
	meta := schema.Partition
	if len(meta.Columns) > 1 || meta.SubKind != "" {
		return nil
	}
	col := meta.Column
	if col == "" && len(meta.Columns) == 1 {
		col = meta.Columns[0]
	}
	if col == "" || schema.ColumnIndex(col) < 0 {
		return nil
	}
	var acc []string
	hasAcc := false
	applied := false
	for _, conj := range splitAndConjuncts(where) {
		cands, ok := partitionPruneConjunct(meta, col, conj, params)
		if !ok {
			continue
		}
		applied = true
		if !hasAcc {
			acc = cands
			hasAcc = true
			continue
		}
		allowed := map[string]bool{}
		for _, n := range cands {
			allowed[strings.ToLower(n)] = true
		}
		var next []string
		for _, n := range acc {
			if allowed[strings.ToLower(n)] {
				next = append(next, n)
			}
		}
		acc = next
	}
	if !applied {
		return nil
	}
	if acc == nil {
		return []string{}
	}
	return acc
}

func partitionPruneConjunct(meta *PartitionMeta, col string, conj query.Expr, params []any) ([]string, bool) {
	kind := strings.ToUpper(meta.Kind)
	colMatch := func(e query.Expr) bool {
		cr, ok := e.(*query.ColumnRef)
		return ok && strings.EqualFold(cr.Name, col)
	}
	candidatesForValue := func(v any) []string {
		var out []string
		for _, pe := range meta.Parts {
			if partitionEntriesMatch(kind, meta.Parts, v, pe.Name) {
				out = append(out, pe.Name)
			}
		}
		return out
	}
	switch x := conj.(type) {
	case *query.BinaryExpr:
		op := strings.ToUpper(strings.TrimSpace(x.Op))
		if op == "AND" {
			return nil, false
		}
		var constExpr query.Expr
		flip := false
		if colMatch(x.Left) && isConstExpr(x.Right) {
			constExpr = x.Right
		} else if colMatch(x.Right) && isConstExpr(x.Left) {
			constExpr = x.Left
			flip = true
		} else {
			return nil, false
		}
		val, err := evalConst(constExpr, params)
		if err != nil {
			return nil, false
		}
		if flip {
			switch op {
			case "<":
				op = ">"
			case "<=":
				op = ">="
			case ">":
				op = "<"
			case ">=":
				op = "<="
			}
		}
		switch kind {
		case "RANGE":
			return pruneRangeOp(meta.Parts, val, op, candidatesForValue), true
		case "LIST":
			return pruneListOp(meta.Parts, val, op, candidatesForValue), true
		case "HASH":
			if op == "=" || op == "<=>" {
				return candidatesForValue(val), true
			}
		}
		return nil, false
	case *query.InExpr:
		if x.Query != nil || !colMatch(x.X) || len(x.List) == 0 {
			return nil, false
		}
		set := map[string]bool{}
		var out []string
		for _, it := range x.List {
			if !isConstExpr(it) {
				return nil, false
			}
			v, err := evalConst(it, params)
			if err != nil {
				return nil, false
			}
			for _, n := range candidatesForValue(v) {
				if !set[strings.ToLower(n)] {
					set[strings.ToLower(n)] = true
					out = append(out, n)
				}
			}
		}
		return out, true
	case *query.BetweenExpr:
		if x.Not || !colMatch(x.X) || !isConstExpr(x.Low) || !isConstExpr(x.High) {
			return nil, false
		}
		lo, err1 := evalConst(x.Low, params)
		hi, err2 := evalConst(x.High, params)
		if err1 != nil || err2 != nil {
			return nil, false
		}
		switch kind {
		case "RANGE":
			return pruneRangeBetween(meta.Parts, lo, hi), true
		case "LIST":
			return pruneListBetween(meta.Parts, lo, hi), true
		}
		return nil, false
	}
	return nil, false
}

func pruneRangeOp(parts []PartitionEntry, val any, op string, exact func(any) []string) []string {
	switch op {
	case "=", "<=>":
		return exact(val)
	case "<", "<=", ">", ">=":
	default:
		return nil
	}
	var out []string
	var lower any
	for _, pe := range parts {
		upper, isMax, ok := parseBoundLiteral(pe.LessThan)
		if strings.TrimSpace(pe.LessThan) == "" || strings.EqualFold(strings.TrimSpace(pe.LessThan), "MAXVALUE") {
			upper, isMax, ok = nil, true, true
		}
		if !ok {
			return nil // unknown bounds: no pruning
		}
		include := true
		// Interval is [lower, upper).
		switch op {
		case "<":
			if lower != nil {
				if c, _, err := compareSQL(lower, val); err == nil && c >= 0 {
					include = false
				}
			}
		case "<=":
			if lower != nil {
				if c, _, err := compareSQL(lower, val); err == nil && c > 0 {
					include = false
				}
			}
		case ">":
			if !isMax && upper != nil {
				if c, _, err := compareSQL(upper, val); err == nil && c <= 0 {
					include = false
				}
			}
		case ">=":
			if !isMax && upper != nil {
				if c, _, err := compareSQL(upper, val); err == nil && c <= 0 {
					include = false
				}
			}
		}
		if include {
			out = append(out, pe.Name)
		}
		if !isMax {
			lower = upper
		} else {
			lower = nil
		}
	}
	return out
}

func pruneRangeBetween(parts []PartitionEntry, lo, hi any) []string {
	var out []string
	var lower any
	for _, pe := range parts {
		upper, isMax, ok := parseBoundLiteral(pe.LessThan)
		if strings.TrimSpace(pe.LessThan) == "" || strings.EqualFold(strings.TrimSpace(pe.LessThan), "MAXVALUE") {
			upper, isMax, ok = nil, true, true
		}
		if !ok {
			return nil
		}
		exclude := false
		if !isMax && upper != nil {
			if c, _, err := compareSQL(upper, lo); err == nil && c <= 0 {
				exclude = true
			}
		}
		if lower != nil {
			if c, _, err := compareSQL(lower, hi); err == nil && c > 0 {
				exclude = true
			}
		}
		if !exclude {
			out = append(out, pe.Name)
		}
		if !isMax {
			lower = upper
		} else {
			lower = nil
		}
	}
	return out
}

func pruneListOp(parts []PartitionEntry, val any, op string, exact func(any) []string) []string {
	if op == "=" || op == "<=>" {
		return exact(val)
	}
	switch op {
	case "<", "<=", ">", ">=":
	default:
		return nil
	}
	var out []string
	for _, pe := range parts {
		include := true
		anyVal := false
		anyKnown := false
		for _, raw := range pe.Values {
			v, _, ok := parseBoundLiteral(raw)
			if !ok {
				continue
			}
			anyKnown = true
			if val == nil || v == nil {
				continue
			}
			c, _, err := compareSQL(v, val)
			if err != nil {
				continue
			}
			okMatch := false
			switch op {
			case "<":
				okMatch = c < 0
			case "<=":
				okMatch = c <= 0
			case ">":
				okMatch = c > 0
			case ">=":
				okMatch = c >= 0
			}
			if okMatch {
				anyVal = true
				break
			}
		}
		if anyKnown && !anyVal {
			include = false
		}
		if include {
			out = append(out, pe.Name)
		}
	}
	return out
}

func pruneListBetween(parts []PartitionEntry, lo, hi any) []string {
	var out []string
	for _, pe := range parts {
		include := false
		for _, raw := range pe.Values {
			v, _, ok := parseBoundLiteral(raw)
			if !ok {
				include = true
				break
			}
			if lo != nil {
				if c, _, err := compareSQL(v, lo); err != nil || c < 0 {
					continue
				}
			}
			if hi != nil {
				if c, _, err := compareSQL(v, hi); err != nil || c > 0 {
					continue
				}
			}
			include = true
			break
		}
		if include {
			out = append(out, pe.Name)
		}
	}
	return out
}

func partitionRowMatches(schema *Schema, vals []any, partName string) bool {
	meta := schema.Partition
	if meta == nil {
		return true
	}
	if len(meta.Parts) == 0 {
		return true
	}
	partName = strings.ToLower(strings.Trim(partName, "`"))
	keyVal, ok := partitionValueForRow(meta, schema, vals)
	if !ok {
		return true
	}
	if partitionEntriesMatch(meta.Kind, meta.Parts, keyVal, partName) {
		return true
	}
	if meta.SubKind != "" {
		subKey, ok := partitionKeyValue(schema, vals, meta.SubColumn, meta.SubExprSQL, meta.SubColumns)
		if !ok {
			return false
		}
		found := false
		for _, pe := range meta.Parts {
			for _, sp := range pe.SubParts {
				if sp.Name != partName {
					continue
				}
				found = true
				if partitionEntriesMatch(meta.Kind, meta.Parts, keyVal, pe.Name) &&
					partitionEntriesMatch(meta.SubKind, pe.SubParts, subKey, sp.Name) {
					return true
				}
			}
		}
		if found {
			return false
		}
	}
	return false
}

// partitionNames returns declared partition names in order.
func partitionNames(schema *Schema) []string {
	if schema == nil || schema.Partition == nil {
		return nil
	}
	out := make([]string, len(schema.Partition.Parts))
	for i, p := range schema.Partition.Parts {
		out[i] = p.Name
	}
	sort.Strings(out)
	return out
}

func rowValuesFromMap(schema *Schema, m map[string]any) []any {
	vals := make([]any, len(schema.Columns))
	for i, c := range schema.Columns {
		vals[i] = m[c.Name]
	}
	return vals
}

func parsePartitionNamesList(s string) []string {
	trim := strings.TrimSpace(s)
	up := strings.ToUpper(trim)
	if strings.HasPrefix(up, "PARTITIONS") {
		trim = strings.TrimSpace(trim[len("PARTITIONS"):])
	} else if strings.HasPrefix(up, "PARTITION") {
		trim = strings.TrimSpace(trim[len("PARTITION"):])
	}
	if strings.HasPrefix(trim, "(") {
		if inner, _, ok := extractBalancedGroup(trim, 0); ok {
			trim = inner
		}
	}
	var out []string
	for _, p := range splitTopLevelCSV(trim) {
		p = strings.TrimSpace(strings.Trim(p, "`'\""))
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// ---- partition validation and assignment helpers ----

func cleanPartitionIdent(s string) string {
	return strings.ToLower(strings.Trim(strings.TrimSpace(s), "`'\""))
}

func partitionNameExists(schema *Schema, name string) bool {
	if schema == nil || schema.Partition == nil {
		return false
	}
	n := cleanPartitionIdent(name)
	for _, pe := range schema.Partition.Parts {
		if cleanPartitionIdent(pe.Name) == n {
			return true
		}
		for _, sp := range pe.SubParts {
			if cleanPartitionIdent(sp.Name) == n {
				return true
			}
		}
	}
	return false
}

func partitionUnknownErr(name, table string) error {
	return &mysqlDiagnosticError{code: 1735, state: "HY000", message: fmt.Sprintf("Unknown partition '%s' in table '%s'", strings.Trim(strings.TrimSpace(name), "`'\""), table)}
}

func partitionNotPartitionedErr() error {
	return &mysqlDiagnosticError{code: 1505, state: "HY000", message: "Partition management on a not partitioned table is not possible"}
}

func partitionNoPartitionForValueErr(meta *PartitionMeta, keyVal any) error {
	if meta != nil && meta.ColumnsForm {
		return &mysqlDiagnosticError{code: 1526, state: "HY000", message: "Table has no partition for value from column_list"}
	}
	return &mysqlDiagnosticError{code: 1526, state: "HY000", message: fmt.Sprintf("Table has no partition for value %s", partitionValueDisplay(keyVal))}
}

func partitionValueDisplay(v any) string {
	if v == nil {
		return "NULL"
	}
	if s, ok := v.(string); ok {
		return "'" + strings.ReplaceAll(s, "'", "''") + "'"
	}
	if b, ok := v.([]byte); ok {
		return "'" + strings.ReplaceAll(string(b), "'", "''") + "'"
	}
	return valueToText(v).(string)
}

// partitionRowAssigned reports whether a row's partition key maps into one of
// the table's declared partitions.
func partitionRowAssigned(schema *Schema, vals []any) (bool, any) {
	meta := schema.Partition
	if meta == nil || len(meta.Parts) == 0 {
		return true, nil
	}
	keyVal, ok := partitionValueForRow(meta, schema, vals)
	if !ok {
		return true, nil
	}
	switch strings.ToUpper(meta.Kind) {
	case "LIST":
		for _, pe := range meta.Parts {
			for _, raw := range pe.Values {
				v, _, ok := parseBoundLiteral(raw)
				if !ok {
					return true, keyVal
				}
				if keyVal == nil && v == nil {
					return true, keyVal
				}
				if keyVal == nil || v == nil {
					continue
				}
				cmp, hasNull, err := compareSQL(keyVal, v)
				if err == nil && !hasNull && cmp == 0 {
					return true, keyVal
				}
			}
		}
		return false, keyVal
	case "RANGE":
		if keyVal == nil {
			return len(meta.Parts) > 0, keyVal
		}
		for _, pe := range meta.Parts {
			upper, isMax, ok := parseBoundLiteral(pe.LessThan)
			if !ok {
				return true, keyVal
			}
			if isMax {
				return true, keyVal
			}
			if upper == nil {
				continue
			}
			cmp, hasNull, err := compareSQL(keyVal, upper)
			if err == nil && !hasNull && cmp < 0 {
				return true, keyVal
			}
		}
		return false, keyVal
	case "HASH":
		return true, keyVal
	}
	return true, keyVal
}

func validateRowPartitionAssignment(schema *Schema, values map[string]any) error {
	meta := schema.Partition
	if meta == nil || len(meta.Parts) == 0 {
		return nil
	}
	vals := rowValuesFromMap(schema, values)
	ok, keyVal := partitionRowAssigned(schema, vals)
	if ok {
		return nil
	}
	return partitionNoPartitionForValueErr(meta, keyVal)
}

func partitionValidateSelectNames(schema *Schema, table string, names []string) error {
	if len(names) == 0 {
		return nil
	}
	if schema.Partition == nil || len(schema.Partition.Parts) == 0 {
		return &mysqlDiagnosticError{code: 1747, state: "HY000", message: "PARTITION () clause on non partitioned table"}
	}
	for _, n := range names {
		if !partitionNameExists(schema, n) {
			return partitionUnknownErr(n, table)
		}
	}
	return nil
}
