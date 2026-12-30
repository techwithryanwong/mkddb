package mkddb

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"world.local/playground/internal/mkddb/query"
)

func indexHasSpecialParts(idx IndexMeta) bool {
	n := len(idx.Columns)
	if len(idx.Expressions) > n {
		n = len(idx.Expressions)
	}
	if len(idx.PrefixLen) > n {
		n = len(idx.PrefixLen)
	}
	for i := 0; i < n; i++ {
		if i < len(idx.Expressions) && strings.TrimSpace(idx.Expressions[i]) != "" {
			return true
		}
		if i < len(idx.PrefixLen) && idx.PrefixLen[i] > 0 {
			return true
		}
	}
	return false
}

// indexKeySpec is a normalized key-part description for a table index. For
// plain fixed-width column indexes the cache/B-tree path is the original one;
// functional and prefix indexes evaluate their key parts per row into a
// generated, sorted in-memory index cache.
type indexKeySpec struct {
	name      string
	parts     int
	cols      []*Column
	colNames  []string
	exprs     []string
	exprNodes []query.Expr
	prefixes  []int
	special   bool
	unique    bool
	key       string
}

func canonicalExpr(e query.Expr) string {
	if e == nil {
		return "null"
	}
	switch x := e.(type) {
	case *query.Literal:
		return literalSQL(x.Value)
	case *query.Placeholder:
		return "?"
	case *query.ColumnRef:
		return strings.ToLower(x.Name)
	case *query.UnaryExpr:
		return "(" + strings.ToUpper(x.Op) + " " + canonicalExpr(x.X) + ")"
	case *query.BinaryExpr:
		return "(" + canonicalExpr(x.Left) + " " + strings.ToUpper(x.Op) + " " + canonicalExpr(x.Right) + ")"
	case *query.BetweenExpr:
		not := ""
		if x.Not {
			not = " NOT"
		}
		return "(" + canonicalExpr(x.X) + not + " BETWEEN " + canonicalExpr(x.Low) + " AND " + canonicalExpr(x.High) + ")"
	case *query.InExpr:
		if x.Query != nil {
			return ""
		}
		parts := make([]string, len(x.List))
		for i, it := range x.List {
			parts[i] = canonicalExpr(it)
		}
		not := ""
		if x.Not {
			not = " NOT"
		}
		return "(" + canonicalExpr(x.X) + not + " IN (" + strings.Join(parts, ",") + "))"
	case *query.IsNullExpr:
		not := ""
		if x.Not {
			not = " NOT"
		}
		what := x.What
		if what == "" {
			what = "NULL"
		}
		return "(" + canonicalExpr(x.X) + " IS" + not + " " + strings.ToUpper(what) + ")"
	case *query.LikeExpr:
		not := ""
		if x.Not {
			not = " NOT"
		}
		op := x.Op
		if op == "" {
			op = "LIKE"
		}
		return "(" + canonicalExpr(x.X) + not + " " + strings.ToUpper(op) + " " + canonicalExpr(x.Pattern) + ")"
	case *query.CaseExpr:
		var b strings.Builder
		b.WriteString("(CASE ")
		if x.Operand != nil {
			b.WriteString(canonicalExpr(x.Operand) + " ")
		}
		for _, w := range x.Whens {
			b.WriteString("WHEN " + canonicalExpr(w.Cond) + " THEN " + canonicalExpr(w.Value) + " ")
		}
		if x.Else != nil {
			b.WriteString("ELSE " + canonicalExpr(x.Else) + " ")
		}
		b.WriteString("END)")
		return b.String()
	case *query.FuncCall:
		if x.Over != nil {
			return ""
		}
		var b strings.Builder
		b.WriteString(strings.ToLower(x.Name))
		b.WriteString("(")
		if x.Distinct {
			b.WriteString("DISTINCT ")
		}
		if x.Star {
			b.WriteString("*")
		} else {
			parts := make([]string, len(x.Args))
			for i, a := range x.Args {
				parts[i] = canonicalExpr(a)
			}
			b.WriteString(strings.Join(parts, ","))
		}
		if x.Separator != "" {
			b.WriteString(" SEPARATOR " + literalSQL(x.Separator))
		}
		b.WriteString(")")
		return b.String()
	case *query.CastExpr:
		s := "CAST(" + canonicalExpr(x.X) + " AS "
		if x.Type != nil {
			s += strings.ToLower(x.Type.Name)
			if len(x.Type.Args) > 0 {
				aa := make([]string, len(x.Type.Args))
				for i, a := range x.Type.Args {
					aa[i] = strconv.Itoa(a)
				}
				s += "(" + strings.Join(aa, ",") + ")"
			}
			if len(x.Type.StrArgs) > 0 {
				aa := make([]string, len(x.Type.StrArgs))
				for i, a := range x.Type.StrArgs {
					aa[i] = literalSQL(a)
				}
				s += "(" + strings.Join(aa, ",") + ")"
			}
		}
		return s + "))"
	case *query.CollateExpr:
		return "(" + canonicalExpr(x.X) + " COLLATE " + strings.ToLower(x.Collation) + ")"
	case *query.TupleExpr:
		parts := make([]string, len(x.Values))
		for i, v := range x.Values {
			parts[i] = canonicalExpr(v)
		}
		return "(" + strings.Join(parts, ",") + ")"
	case *query.RowExpr:
		parts := make([]string, len(x.Values))
		for i, v := range x.Values {
			parts[i] = canonicalExpr(v)
		}
		return "ROW(" + strings.Join(parts, ",") + ")"
	case *query.ExtractExpr:
		return "EXTRACT(" + strings.ToUpper(x.Unit) + " FROM " + canonicalExpr(x.X) + ")"
	case *query.TrimExpr:
		return "TRIM(" + strings.ToUpper(x.Mode) + " " + canonicalExpr(x.Rem) + " " + canonicalExpr(x.X) + ")"
	case *query.PositionExpr:
		return "POSITION(" + canonicalExpr(x.Substr) + " IN " + canonicalExpr(x.Str) + ")"
	}
	if s, err := exprSQL(e); err == nil {
		return strings.ToLower(strings.Join(strings.Fields(s), ""))
	}
	return ""
}

func canonicalIndexExprSQL(s string) string {
	e, err := parseExprSQL(s)
	if err != nil {
		return strings.ToLower(strings.Join(strings.Fields(s), ""))
	}
	return canonicalExpr(e)
}

func indexKeySpecForMeta(s *Schema, idx IndexMeta) (indexKeySpec, bool) {
	n := len(idx.Columns)
	if len(idx.Expressions) > n {
		n = len(idx.Expressions)
	}
	if len(idx.PrefixLen) > n {
		n = len(idx.PrefixLen)
	}
	if n == 0 {
		return indexKeySpec{}, false
	}
	spec := indexKeySpec{
		name:      idx.Name,
		parts:     n,
		cols:      make([]*Column, n),
		colNames:  make([]string, n),
		exprs:     make([]string, n),
		exprNodes: make([]query.Expr, n),
		prefixes:  make([]int, n),
		special:   indexHasSpecialParts(idx),
		unique:    idx.Unique,
	}
	var keyParts []string
	for i := 0; i < n; i++ {
		if i < len(idx.Columns) && strings.TrimSpace(idx.Columns[i]) != "" {
			cn := strings.ToLower(cleanTableToken(idx.Columns[i]))
			spec.colNames[i] = cn
			if s != nil {
				spec.cols[i] = s.ColumnByName(cn)
			}
		}
		if i < len(idx.Expressions) {
			spec.exprs[i] = strings.TrimSpace(idx.Expressions[i])
			if spec.exprs[i] != "" {
				if e, err := parseExprSQL(spec.exprs[i]); err == nil {
					spec.exprNodes[i] = e
				}
			}
		}
		if i < len(idx.PrefixLen) {
			spec.prefixes[i] = idx.PrefixLen[i]
		}
		switch {
		case spec.exprs[i] != "":
			keyParts = append(keyParts, "e:"+canonicalIndexExprSQL(spec.exprs[i]))
		case spec.prefixes[i] > 0:
			keyParts = append(keyParts, "p:"+spec.colNames[i]+":"+strconv.Itoa(spec.prefixes[i]))
		default:
			keyParts = append(keyParts, "c:"+spec.colNames[i])
		}
	}
	if spec.special {
		spec.key = "@" + strings.Join(keyParts, "|")
	} else {
		cols := make([]*Column, 0, n)
		for _, c := range spec.cols {
			if c != nil {
				cols = append(cols, c)
			}
		}
		spec.key = secondaryIndexCacheKey(cols)
	}
	return spec, true
}

func indexKeyTupleKey(vals []any) string {
	var b strings.Builder
	for i, v := range vals {
		if i > 0 {
			b.WriteByte('|')
		}
		if v == nil {
			b.WriteString("N")
			continue
		}
		b.WriteString(fmt.Sprintf("%T:%v", v, v))
	}
	return b.String()
}

func likePatternLiteralPrefix(pattern string) (string, bool) {
	var b strings.Builder
	for i := 0; i < len(pattern); i++ {
		c := pattern[i]
		switch c {
		case '\\':
			if i+1 < len(pattern) {
				i++
				b.WriteByte(pattern[i])
			}
		case '%', '_':
			return b.String(), true
		default:
			b.WriteByte(c)
		}
	}
	return b.String(), false
}

func prefixTruncate(v any, n int) any {
	if n <= 0 || v == nil {
		return v
	}
	switch x := v.(type) {
	case string:
		if len(x) <= n {
			return x
		}
		// Prefix lengths count characters in MySQL for character columns.
		r := []rune(x)
		if n < len(r) {
			return string(r[:n])
		}
		if n < len(x) {
			// Fall back to byte prefix if fewer runes than bytes requested.
			end := 0
			count := 0
			for end < len(x) && count < n {
				_, size := utf8.DecodeRuneInString(x[end:])
				end += size
				count++
			}
			return x[:end]
		}
		return x
	case []byte:
		if len(x) <= n {
			return x
		}
		return append([]byte(nil), x[:n]...)
	}
	return v
}

// evalSpecKeys computes one key tuple for an index spec.
func (db *DB) evalSpecKeys(schema *Schema, spec *indexKeySpec, values map[string]any) ([]any, error) {
	key := make([]any, spec.parts)
	rel := schemaRowRelation(schema, values)
	env := newEvalCtx(db, nil, nil).withRow(&rowCtx{rel: rel, vals: rel.rows[0]})
	for i := 0; i < spec.parts; i++ {
		var v any
		if i < len(spec.cols) && spec.cols[i] != nil {
			v = values[spec.cols[i].Name]
		} else if i < len(spec.exprs) && strings.TrimSpace(spec.exprs[i]) != "" {
			node := spec.exprNodes[i]
			if node == nil {
				var perr error
				node, perr = parseExprSQL(spec.exprs[i])
				if perr != nil {
					return nil, fmt.Errorf("functional index %s: %w", spec.name, perr)
				}
			}
			ev, err := evalE(env, node)
			if err != nil {
				return nil, fmt.Errorf("functional index %s: %w", spec.name, err)
			}
			v = ev
		}
		if i < len(spec.prefixes) && spec.prefixes[i] > 0 {
			v = prefixTruncate(v, spec.prefixes[i])
		}
		key[i] = v
	}
	return key, nil
}

// evalIndexKeys computes one key tuple for a functional/prefix index.
func (db *DB) evalIndexKeys(schema *Schema, idx IndexMeta, values map[string]any) ([]any, error) {
	spec, ok := indexKeySpecForMeta(schema, idx)
	if !ok {
		return nil, nil
	}
	return db.evalSpecKeys(schema, &spec, values)
}

func condMatchesSeparator(op string) bool {
	return op == "=" || op == ">=" || op == ">" || op == "<=" || op == "<"
}

func matchExprCondition(c query.Expr, target string, pos int) ([]indexCond, bool) {
	if target == "" {
		return nil, false
	}
	switch x := c.(type) {
	case *query.BinaryExpr:
		switch x.Op {
		case "=", ">=", ">", "<=", "<":
		default:
			return nil, false
		}
		if canonicalExpr(x.Left) == target && exprPlanConst(x.Right) {
			return []indexCond{{Pos: pos, Op: x.Op, Key: x.Right}}, true
		}
		if canonicalExpr(x.Right) == target && exprPlanConst(x.Left) {
			return []indexCond{{Pos: pos, Op: flipOp(x.Op), Key: x.Left}}, true
		}
	case *query.BetweenExpr:
		if x.Not || canonicalExpr(x.X) != target || !exprPlanConst(x.Low) || !exprPlanConst(x.High) {
			return nil, false
		}
		return []indexCond{{Pos: pos, Op: ">=", Key: x.Low}, {Pos: pos, Op: "<=", Key: x.High}}, true
	case *query.LikeExpr:
		if x.Not || canonicalExpr(x.X) != target || !exprPlanConst(x.Pattern) {
			return nil, false
		}
		if x.Op != "" && !strings.EqualFold(x.Op, "LIKE") {
			return nil, false
		}
		return []indexCond{{Pos: pos, Op: "like_prefix", Key: x.Pattern}}, true
	}
	return nil, false
}

func matchColumnLikePrefix(c query.Expr, s *Schema, colName string) (bool, query.Expr) {
	like, ok := c.(*query.LikeExpr)
	if !ok || like.Not || (like.Op != "" && !strings.EqualFold(like.Op, "LIKE")) || !exprPlanConst(like.Pattern) {
		return false, nil
	}
	ref, ok := like.X.(*query.ColumnRef)
	if !ok || !strings.EqualFold(ref.Name, colName) {
		return false, nil
	}
	return true, like.Pattern
}

func matchSpecialIndexConds(conjuncts []query.Expr, s *Schema, spec *indexKeySpec) []indexCond {
	var conds []indexCond
	for pos := 0; pos < spec.parts; pos++ {
		var col *Column
		if pos < len(spec.cols) {
			col = spec.cols[pos]
		}
		if col != nil {
			foundEq := false
			for _, c := range conjuncts {
				if ok, op, key := matchColumnOp(c, s, col.Name); ok && op == "=" {
					conds = append(conds, indexCond{Pos: pos, Op: "=", Key: key})
					foundEq = true
					break
				}
			}
			if foundEq {
				continue
			}
			added := false
			for _, c := range conjuncts {
				if b, ok := c.(*query.BetweenExpr); ok && !b.Not {
					if ref, ok := b.X.(*query.ColumnRef); ok && strings.EqualFold(ref.Name, col.Name) && isConstExpr(b.Low) && isConstExpr(b.High) {
						conds = append(conds, indexCond{Pos: pos, Op: ">=", Key: b.Low}, indexCond{Pos: pos, Op: "<=", Key: b.High})
						added = true
					}
				}
				if ok, op, key := matchColumnOp(c, s, col.Name); ok && (op == ">" || op == ">=" || op == "<" || op == "<=") {
					conds = append(conds, indexCond{Pos: pos, Op: op, Key: key})
					added = true
				}
				if ok, pat := matchColumnLikePrefix(c, s, col.Name); ok {
					conds = append(conds, indexCond{Pos: pos, Op: "like_prefix", Key: pat})
					added = true
				}
			}
			if added {
				break
			}
			break
		}
		if pos < len(spec.exprs) && spec.exprs[pos] != "" {
			var target string
			if pos < len(spec.exprNodes) && spec.exprNodes[pos] != nil {
				target = canonicalExpr(spec.exprNodes[pos])
			} else {
				target = canonicalIndexExprSQL(spec.exprs[pos])
			}
			found := false
			for _, c := range conjuncts {
				if got, ok := matchExprCondition(c, target, pos); ok {
					conds = append(conds, got...)
					found = true
					if len(got) > 0 && got[0].Op == "=" {
						break
					}
				}
			}
			if found {
				// A range/like condition on this part stops composite prefix use.
				lastOp := conds[len(conds)-1].Op
				if lastOp != "=" {
					break
				}
				continue
			}
			break
		}
		break
	}
	return conds
}

func estimateSpecialIndexRows(stats *TableStats, spec *indexKeySpec, conds []indexCond, params []any) uint64 {
	if stats == nil {
		return 0
	}
	rowCount := stats.RowCount
	if rowCount == 0 {
		return 0
	}
	frac := 1.0
	eqSeen := map[int]bool{}
	for _, c := range conds {
		if c.Pos < 0 || c.Pos >= spec.parts {
			continue
		}
		if c.Op == "like_prefix" {
			frac *= 0.2
			continue
		}
		var cs ColumnStats
		haveCS := false
		if spec.cols[c.Pos] != nil {
			if v, ok := stats.Columns[strings.ToLower(spec.cols[c.Pos].Name)]; ok {
				cs, haveCS = v, true
			}
		}
		switch c.Op {
		case "=":
			if eqSeen[c.Pos] {
				continue
			}
			eqSeen[c.Pos] = true
			if haveCS {
				matchedMCV := false
				if v, err := evalConst(c.Key, params); err == nil && v != nil {
					v = coerceIndexKeyForColumn(spec.cols[c.Pos], v)
					for _, m := range cs.MCVs {
						if cmp, hasNull, cerr := compareSQL(v, m.Value); cerr == nil && !hasNull && cmp == 0 {
							frac *= float64(m.Count) / float64(rowCount)
							matchedMCV = true
							break
						}
					}
				}
				if !matchedMCV {
					if cs.Distinct == 0 {
						frac *= 0.1
					} else {
						frac /= float64(cs.Distinct)
					}
				}
			} else {
				frac *= 0.1
			}
		case ">", ">=", "<", "<=":
			sel := 0.5
			if haveCS {
				if v, err := evalConst(c.Key, params); err == nil && v != nil {
					if c.Pos < len(spec.cols) && spec.cols[c.Pos] != nil {
						v = coerceIndexKeyForColumn(spec.cols[c.Pos], v)
					}
					sel = rangeSelectivity(cs, v, c.Op, rowCount)
				}
			}
			frac *= sel
		}
	}
	est := uint64(float64(rowCount) * frac)
	if est < 1 {
		est = 1
	}
	if est > rowCount {
		est = rowCount
	}
	return est
}

func likePrefixEntryValue(v any, literal string) bool {
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case []byte:
		s = string(x)
	default:
		return false
	}
	return strings.HasPrefix(strings.ToLower(s), strings.ToLower(literal))
}

func indexKeysEqual(a, b []any) (bool, error) {
	if len(a) != len(b) {
		return false, nil
	}
	for i := range a {
		if a[i] == nil || b[i] == nil {
			return false, nil
		}
		c, hasNull, err := compareSQL(a[i], b[i])
		if err != nil {
			return false, err
		}
		if hasNull || c != 0 {
			return false, nil
		}
	}
	return true, nil
}

// checkSpecialUniqueIndexesLocked enforces unique functional/prefix indexes
// against existing rows and pending batch rows.
func (db *DB) checkSpecialUniqueIndexesLocked(schema *Schema, values map[string]any, ignoreSlot uint64, pending []map[string]any) error {
	for _, idx := range schema.Indexes {
		if !idx.Unique || !indexHasSpecialParts(idx) {
			continue
		}
		newKey, err := db.evalIndexKeys(schema, idx, values)
		if err != nil {
			return err
		}
		allSet := true
		for _, k := range newKey {
			if k == nil {
				allSet = false
				break
			}
		}
		if !allSet {
			continue
		}
		t := db.tableOrNil(schema.Name)
		if t == nil {
			if tt, terr := db.table(schema.Name); terr == nil {
				t = tt
			}
		}
		if t != nil {
			var conflictErr error
			err := t.Scan(func(slot uint64, raw []byte) error {
				if conflictErr != nil || raw[0] != StatusLive || slot == ignoreSlot {
					return nil
				}
				oldVals, err := DecodeRow(schema, raw)
				if err != nil {
					return err
				}
				oldKey, err := db.evalIndexKeys(schema, idx, oldVals)
				if err != nil {
					return err
				}
				eq, err := indexKeysEqual(newKey, oldKey)
				if err != nil {
					return err
				}
				if eq {
					conflictErr = &mysqlDiagnosticError{code: 1062, message: fmt.Sprintf("Duplicate entry '%s' for key '%s'", indexKeyDisplay(newKey), idx.Name)}
				}
				return nil
			})
			if err != nil {
				return err
			}
			if conflictErr != nil {
				return conflictErr
			}
		}
		for _, pv := range pending {
			oldKey, err := db.evalIndexKeys(schema, idx, pv)
			if err != nil {
				return err
			}
			eq, err := indexKeysEqual(newKey, oldKey)
			if err != nil {
				return err
			}
			if eq {
				return &mysqlDiagnosticError{code: 1062, message: fmt.Sprintf("Duplicate entry '%s' for key '%s'", indexKeyDisplay(newKey), idx.Name)}
			}
		}
	}
	return nil
}

func indexKeyDisplay(key []any) string {
	parts := make([]string, len(key))
	for i, v := range key {
		parts[i] = stringSQL(v)
	}
	return strings.Join(parts, "-")
}
