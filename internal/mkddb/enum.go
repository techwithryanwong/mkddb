package mkddb

import (
	"math"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

func isEnumOrSetType(t ColumnType) bool {
	return t.Kind == TypeEnum || t.Kind == TypeSet
}

// enumOrdinal maps a stored ENUM label (or numeric index) to its 1-based index.
// The empty/error member maps to 0.
func enumOrdinal(t ColumnType, v any) (int64, bool) {
	if v == nil {
		return 0, false
	}
	var label string
	switch x := v.(type) {
	case string:
		label = x
	case []byte:
		label = string(x)
	default:
		if n, ok := intSQL(v); ok {
			if n < 0 || n > int64(len(t.Values)) {
				return 0, true
			}
			return n, true
		}
		return 0, false
	}
	if label == "" {
		return 0, true
	}
	for i, lab := range t.Values {
		if strings.EqualFold(lab, label) {
			return int64(i + 1), true
		}
	}
	return 0, true
}

func setBitmaskFromLabels(t ColumnType, s string) uint64 {
	if s == "" {
		return 0
	}
	var mask uint64
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		for i, lab := range t.Values {
			if i < 64 && strings.EqualFold(lab, part) {
				mask |= 1 << uint(i)
				break
			}
		}
	}
	return mask
}

func setLabelsFromBitmask(t ColumnType, mask uint64) string {
	if mask == 0 {
		return ""
	}
	var parts []string
	for i, lab := range t.Values {
		if i < 64 && mask&(1<<uint(i)) != 0 {
			parts = append(parts, lab)
		}
	}
	return strings.Join(parts, ",")
}

func setBitmask(t ColumnType, v any) (uint64, bool) {
	if v == nil {
		return 0, false
	}
	switch x := v.(type) {
	case string:
		return setBitmaskFromLabels(t, x), true
	case []byte:
		return setBitmaskFromLabels(t, string(x)), true
	default:
		if n, ok := intSQL(v); ok {
			if n < 0 {
				return 0, true
			}
			return uint64(n), true
		}
		if u, ok := unsignedSQL(v); ok {
			return u, true
		}
		return 0, false
	}
}

// enumNumericValue returns the numeric-context value of a stored ENUM/SET
// (1-based index for ENUM, bitmask for SET).
func enumNumericValue(t ColumnType, v any) (any, bool) {
	if v == nil {
		return nil, true
	}
	switch t.Kind {
	case TypeEnum:
		if n, ok := enumOrdinal(t, v); ok {
			return n, true
		}
		return nil, false
	case TypeSet:
		if u, ok := setBitmask(t, v); ok {
			if u <= math.MaxInt64 {
				return int64(u), true
			}
			return u, true
		}
		return nil, false
	}
	return v, true
}

// coerceEnumSortKey maps an ENUM/SET label to its MySQL order key.
func coerceEnumSortKey(t ColumnType, v any) any {
	if v == nil || !isEnumOrSetType(t) {
		return v
	}
	if nv, ok := enumNumericValue(t, v); ok {
		return nv
	}
	return v
}

func (ctx *evalCtx) coerceEnumNumeric(e query.Expr, v any) any {
	if ctx == nil || e == nil || v == nil {
		return v
	}
	if t, ok := exprColumnType(ctx, e); ok && isEnumOrSetType(t) {
		if nv, ok2 := enumNumericValue(t, v); ok2 {
			return nv
		}
	}
	return v
}

func coerceEnumNumericSchema(schema *Schema, e query.Expr, v any) any {
	if schema == nil || e == nil || v == nil {
		return v
	}
	if t, ok := schemaExprColumnType(schema, e); ok && isEnumOrSetType(t) {
		if nv, ok2 := enumNumericValue(t, v); ok2 {
			return nv
		}
	}
	return v
}

// coerceEnumComparePair switches an ENUM/SET operand to its numeric value when
// compared against a numeric value; string comparisons stay label-based.
func (ctx *evalCtx) coerceEnumComparePair(le query.Expr, lv any, re query.Expr, rv any) (any, any) {
	if ctx == nil || lv == nil || rv == nil {
		return lv, rv
	}
	if t, ok := exprColumnType(ctx, le); ok && isEnumOrSetType(t) && isNumericValue(rv) {
		if nv, ok2 := enumNumericValue(t, lv); ok2 {
			lv = nv
		}
	}
	if t, ok := exprColumnType(ctx, re); ok && isEnumOrSetType(t) && isNumericValue(lv) {
		if nv, ok2 := enumNumericValue(t, rv); ok2 {
			rv = nv
		}
	}
	return lv, rv
}

func coerceEnumComparePairSchema(schema *Schema, le query.Expr, lv any, re query.Expr, rv any) (any, any) {
	if schema == nil || lv == nil || rv == nil {
		return lv, rv
	}
	if t, ok := schemaExprColumnType(schema, le); ok && isEnumOrSetType(t) && isNumericValue(rv) {
		if nv, ok2 := enumNumericValue(t, lv); ok2 {
			lv = nv
		}
	}
	if t, ok := schemaExprColumnType(schema, re); ok && isEnumOrSetType(t) && isNumericValue(lv) {
		if nv, ok2 := enumNumericValue(t, rv); ok2 {
			rv = nv
		}
	}
	return lv, rv
}

func typeIsNumericKind(t ColumnType) bool {
	switch t.Kind {
	case TypeBool, TypeTinyInt, TypeSmallInt, TypeMediumInt, TypeInt, TypeBigInt,
		TypeFloat, TypeDouble, TypeDecimal, TypeYear:
		return true
	}
	return false
}

func exprIsNumericOperand(schema *Schema, e query.Expr, params []any) bool {
	if schema == nil || e == nil {
		return false
	}
	switch x := e.(type) {
	case *query.Literal:
		if x.Value == nil {
			return false
		}
		if _, ok := x.Value.([]byte); ok {
			return true
		}
		return isNumericValue(normalizeLiteralScalar(x.Value))
	case *query.Placeholder:
		if x.Index < 0 || x.Index >= len(params) {
			return false
		}
		if _, ok := params[x.Index].([]byte); ok {
			return true
		}
		return isNumericValue(normalizeLiteralScalar(params[x.Index]))
	case *query.ColumnRef:
		if t, ok := schemaExprColumnType(schema, x); ok {
			return typeIsNumericKind(t)
		}
	case *query.UnaryExpr:
		if x.Op == "-" || x.Op == "+" {
			return exprIsNumericOperand(schema, x.X, params)
		}
	case *query.BinaryExpr:
		switch x.Op {
		case "+", "-", "*", "/", "%", "DIV", "MOD", "&", "|", "^", "<<", ">>":
			return true
		}
	case *query.CastExpr:
		if x.Type != nil {
			switch strings.ToUpper(strings.TrimSpace(x.Type.Name)) {
			case "SIGNED", "UNSIGNED", "INTEGER", "INT", "BIGINT", "DECIMAL", "DEC", "NUMERIC", "FIXED", "FLOAT", "DOUBLE", "REAL":
				return true
			}
		}
	}
	return false
}

// selectHasEnumOrSetSemantics reports whether a SELECT over a table containing
// ENUM/SET columns performs ordering/aggregation/window work whose results
// depend on index/bitmask ordering rather than label ordering. Fast streaming
// paths that cannot see column types defer to the relational evaluator.
func selectHasEnumOrSetSemantics(db *DB, sel *query.Select) bool {
	if db == nil || sel == nil {
		return false
	}
	if len(sel.OrderBy) == 0 && len(sel.GroupBy) == 0 && len(sel.Window) == 0 && sel.Having == nil && !selHasAggregate(sel) {
		return false
	}
	seen := map[string]bool{}
	var schemaHas func(name string) bool
	schemaHas = func(name string) bool {
		key := strings.ToLower(strings.TrimSpace(name))
		if key == "" {
			return false
		}
		if i := strings.LastIndexByte(key, '.'); i >= 0 {
			key = key[i+1:]
		}
		if v, ok := seen[key]; ok {
			return v
		}
		seen[key] = false
		var s *Schema
		if db.cat != nil {
			s = db.cat.Tables[key]
		}
		if s == nil {
			if t := db.tableOrNil(key); t != nil {
				s = t.Schema
			}
		}
		if s == nil {
			return false
		}
		for _, c := range s.Columns {
			if isEnumOrSetType(c.Type) {
				seen[key] = true
				return true
			}
		}
		return false
	}
	var checkTbl func(te query.TableExpr) bool
	checkTbl = func(te query.TableExpr) bool {
		switch x := te.(type) {
		case *query.TableName:
			return schemaHas(x.Name)
		case *query.JoinedTable:
			return checkTbl(x.Left) || checkTbl(x.Right)
		case *query.DerivedTable:
			return x.Query != nil && selectHasEnumOrSetSemantics(db, x.Query)
		}
		return false
	}
	if sel.From != nil && checkTbl(sel.From) {
		return true
	}
	return sel.Table != "" && schemaHas(sel.Table)
}

// resolveSortExprType resolves the column type behind a sort/group key
// expression, including output aliases.
func resolveSortExprType(src *relation, outCols []relColumn, candidates []*evalCtx, e query.Expr) ColumnType {
	if t, ok := exprColumnTypeForSource(src, e); ok {
		return t
	}
	if cr, ok := e.(*query.ColumnRef); ok {
		for _, c := range outCols {
			if strings.EqualFold(c.Name, cr.Name) && c.HasType {
				return c.Type
			}
		}
	}
	for _, env := range candidates {
		if env == nil {
			continue
		}
		if t, ok := exprColumnType(env, e); ok {
			return t
		}
		if cr, ok := e.(*query.ColumnRef); ok {
			for i, c := range env.row.rel.cols {
				_ = i
				if strings.EqualFold(c.Name, cr.Name) && c.HasType {
					return c.Type
				}
			}
		}
	}
	return ColumnType{}
}
