package mkddb

import (
	"bytes"
	"fmt"
	"math"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

type colResolver func(name string) (any, error)

func evalExpr(e query.Expr, schema *Schema, resolver colResolver, params []any) (any, error) {
	switch x := e.(type) {
	case *query.Literal:
		return x.Value, nil
	case *query.Placeholder:
		if x.Index < 0 || x.Index >= len(params) {
			return nil, fmt.Errorf("missing bind parameter %d (have %d)", x.Index, len(params))
		}
		return params[x.Index], nil
	case *query.ColumnRef:
		if resolver == nil {
			return nil, fmt.Errorf("column reference %q not allowed in constant expression", x.Name)
		}
		return resolver(strings.ToLower(x.Name))
	case *query.UnaryExpr:
		v, err := evalExpr(x.X, schema, resolver, params)
		if err != nil {
			return nil, err
		}
		switch x.Op {
		case "-":
			if v == nil {
				return nil, nil
			}
			v = coerceEnumNumericSchema(schema, x.X, v)
			if i, ok := asInt(v); ok {
				return -i, nil
			}
			if f, ok := asFloat(v); ok {
				return -f, nil
			}
			return nil, fmt.Errorf("unary minus on non-numeric %T", v)
		case "+":
			return v, nil
		case "NOT":
			truth, known, err := truthiness(v)
			if err != nil {
				return nil, err
			}
			if !known {
				return nil, nil
			}
			return !truth, nil
		}
		return nil, fmt.Errorf("unknown unary operator %q", x.Op)
	case *query.BinaryExpr:
		lv, err := evalExpr(x.Left, schema, resolver, params)
		if err != nil {
			return nil, err
		}
		rv, err := evalExpr(x.Right, schema, resolver, params)
		if err != nil {
			return nil, err
		}
		switch x.Op {
		case "AND", "OR":
			lt, lk, err := truthiness(lv)
			if err != nil {
				return nil, err
			}
			rt, rk, err := truthiness(rv)
			if err != nil {
				return nil, err
			}
			if x.Op == "AND" {
				if lk && !lt {
					return false, nil
				}
				if rk && !rt {
					return false, nil
				}
				if lk && rk {
					return lt && rt, nil
				}
				return nil, nil
			}
			if (lk && lt) || (rk && rt) {
				return true, nil
			}
			if lk && rk {
				return false, nil
			}
			return nil, nil
		case "=", "!=", "<", "<=", ">", ">=":
			lv, rv = coerceDatePairSchema(schema, x.Left, lv, x.Right, rv)
			lv, rv = coerceEnumComparePairSchema(schema, x.Left, lv, x.Right, rv)
			cmp, hasNull, err := compareValues(lv, rv)
			if err != nil {
				return nil, err
			}
			if hasNull {
				return nil, nil
			}
			switch x.Op {
			case "=":
				return cmp == 0, nil
			case "!=":
				return cmp != 0, nil
			case "<":
				return cmp < 0, nil
			case "<=":
				return cmp <= 0, nil
			case ">":
				return cmp > 0, nil
			case ">=":
				return cmp >= 0, nil
			}
		case "+", "-", "*", "/", "%":
			lv = coerceEnumNumericSchema(schema, x.Left, lv)
			rv = coerceEnumNumericSchema(schema, x.Right, rv)
			return evalArithmetic(x.Op, lv, rv)
		}
		return nil, fmt.Errorf("unknown binary operator %q", x.Op)
	case *query.BetweenExpr:
		xv, err := evalExpr(x.X, schema, resolver, params)
		if err != nil {
			return nil, err
		}
		lo, err := evalExpr(x.Low, schema, resolver, params)
		if err != nil {
			return nil, err
		}
		hi, err := evalExpr(x.High, schema, resolver, params)
		if err != nil {
			return nil, err
		}
		xv, lo = coerceDatePairSchema(schema, x.X, xv, x.Low, lo)
		xv, hi = coerceDatePairSchema(schema, x.X, xv, x.High, hi)
		xv, lo = coerceEnumComparePairSchema(schema, x.X, xv, x.Low, lo)
		xv, hi = coerceEnumComparePairSchema(schema, x.X, xv, x.High, hi)
		c1, n1, err := compareValues(xv, lo)
		if err != nil {
			return nil, err
		}
		c2, n2, err := compareValues(xv, hi)
		if err != nil {
			return nil, err
		}
		if n1 || n2 {
			return nil, nil
		}
		res := c1 >= 0 && c2 <= 0
		if x.Not {
			return !res, nil
		}
		return res, nil
	case *query.InExpr:
		xv, err := evalExpr(x.X, schema, resolver, params)
		if err != nil {
			return nil, err
		}
		if xv == nil {
			return nil, nil
		}
		matched := false
		sawNull := false
		for _, item := range x.List {
			iv, err := evalExpr(item, schema, resolver, params)
			if err != nil {
				return nil, err
			}
			if iv == nil {
				sawNull = true
				continue
			}
			xvItem, ivItem := coerceDatePairSchema(schema, x.X, xv, item, iv)
			xvItem, ivItem = coerceEnumComparePairSchema(schema, x.X, xvItem, item, ivItem)
			cmp, hasNull, err := compareValues(xvItem, ivItem)
			if err != nil {
				return nil, err
			}
			if !hasNull && cmp == 0 {
				matched = true
				break
			}
		}
		if matched {
			if x.Not {
				return false, nil
			}
			return true, nil
		}
		if sawNull {
			return nil, nil
		}
		if x.Not {
			return true, nil
		}
		return false, nil
	case *query.IsNullExpr:
		xv, err := evalExpr(x.X, schema, resolver, params)
		if err != nil {
			return nil, err
		}
		var res bool
		switch strings.ToUpper(x.What) {
		case "", "NULL", "UNKNOWN":
			res = xv == nil
		case "TRUE":
			t, ok, terr := truthinessSQL(xv)
			if terr != nil {
				return nil, terr
			}
			res = ok && t
		case "FALSE":
			t, ok, terr := truthinessSQL(xv)
			if terr != nil {
				return nil, terr
			}
			res = ok && !t
		default:
			res = xv == nil
		}
		if x.Not {
			res = !res
		}
		return res, nil
	}
	return nil, fmt.Errorf("unsupported expression type %T", e)
}

func truthiness(v any) (bool, bool, error) {
	if v == nil {
		return false, false, nil
	}
	switch x := v.(type) {
	case bool:
		return x, true, nil
	case int64:
		return x != 0, true, nil
	case int:
		return x != 0, true, nil
	case float64:
		return x != 0, true, nil
	default:
		return false, false, fmt.Errorf("value %T is not boolean-compatible", v)
	}
}

func asInt(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	}
	return 0, false
}

func asFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int64:
		return float64(x), true
	case int:
		return float64(x), true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	}
	return 0, false
}

func numericBoth(a, b any) (ia int64, ib int64, fa float64, fb float64, bothInt bool, ok bool) {
	if x, ok1 := a.(int64); ok1 {
		if y, ok2 := b.(int64); ok2 {
			return x, y, float64(x), float64(y), true, true
		}
	}
	if x, ok1 := a.(int); ok1 {
		if y, ok2 := b.(int); ok2 {
			return int64(x), int64(y), float64(x), float64(y), true, true
		}
	}
	af, aok := asFloat(a)
	bf, bok := asFloat(b)
	if aok && bok {
		return 0, 0, af, bf, false, true
	}
	return 0, 0, 0, 0, false, false
}

func compareValues(a, b any) (cmp int, hasNull bool, err error) {
	if a == nil || b == nil {
		return 0, true, nil
	}
	if ia, ib, _, _, bothInt, ok := numericBoth(a, b); ok {
		if bothInt {
			switch {
			case ia < ib:
				return -1, false, nil
			case ia > ib:
				return 1, false, nil
			default:
				return 0, false, nil
			}
		}
		// Called-with bothInt false returns fa, fb in slots 3,4? NumericBoth returns fa,fb as floats.
		_, _, fa, fb, _, _ := numericBoth(a, b)
		switch {
		case fa < fb:
			return -1, false, nil
		case fa > fb:
			return 1, false, nil
		case fa == fb:
			return 0, false, nil
		default:
			return 0, false, fmt.Errorf("NaN comparison unsupported")
		}
	}
	sa, aStr := a.(string)
	sb, bStr := b.(string)
	if aStr && bStr {
		return strings.Compare(strings.ToLower(sa), strings.ToLower(sb)), false, nil
	}
	ba, aBin := a.([]byte)
	bb, bBin := b.([]byte)
	if aBin && bBin {
		return bytes.Compare(ba, bb), false, nil
	}
	if aBin && bStr {
		return bytes.Compare(ba, []byte(sb)), false, nil
	}
	if aStr && bBin {
		return bytes.Compare([]byte(sa), bb), false, nil
	}
	return 0, false, fmt.Errorf("cannot compare %T and %T", a, b)
}

func coerceDatePairSchema(schema *Schema, le query.Expr, lv any, re query.Expr, rv any) (any, any) {
	if schema == nil || lv == nil || rv == nil {
		return lv, rv
	}
	if t, ok := schemaExprColumnType(schema, le); ok {
		if s, ok2 := rv.(string); ok2 {
			if conv, ok3 := coerceToColumnType(t, s); ok3 {
				return lv, conv
			}
		}
	}
	if t, ok := schemaExprColumnType(schema, re); ok {
		if s, ok2 := lv.(string); ok2 {
			if conv, ok3 := coerceToColumnType(t, s); ok3 {
				return conv, rv
			}
		}
	}
	return lv, rv
}

func schemaExprColumnType(schema *Schema, e query.Expr) (ColumnType, bool) {
	cr, ok := e.(*query.ColumnRef)
	if !ok || schema == nil {
		return ColumnType{}, false
	}
	idx := schema.ColumnIndex(cr.Name)
	if idx < 0 {
		return ColumnType{}, false
	}
	return schema.Columns[idx].Type, true
}

func evalArithmetic(op string, lv, rv any) (any, error) {
	if lv == nil || rv == nil {
		return nil, nil
	}
	if x, y, fx, fy, bothInt, ok := numericBoth(lv, rv); ok {
		if op == "%" {
			if !bothInt {
				return nil, fmt.Errorf("%% requires integer operands")
			}
			if y == 0 {
				return nil, fmt.Errorf("division by zero")
			}
			return x % y, nil
		}
		if op == "/" {
			if fy == 0 {
				return nil, fmt.Errorf("division by zero")
			}
			return fx / fy, nil
		}
		if bothInt {
			switch op {
			case "+":
				return x + y, nil
			case "-":
				return x - y, nil
			case "*":
				return x * y, nil
			}
		}
		switch op {
		case "+":
			return fx + fy, nil
		case "-":
			return fx - fy, nil
		case "*":
			return fx * fy, nil
		}
	}
	return nil, fmt.Errorf("arithmetic operator %q requires numeric operands, got %T and %T", op, lv, rv)
}

// evalConst evaluates an expression with no columns (placeholders allowed).
func evalConst(e query.Expr, params []any) (any, error) {
	if exprNeedsGeneral(e) {
		env := &evalCtx{params: params}
		v, err := evalE(env, e)
		if err != nil {
			return nil, err
		}
		return normalizeLiteralScalar(v), nil
	}
	// Check for column refs first via nil resolver (evalExpr errors on ColumnRef).
	v, err := evalExpr(e, nil, nil, params)
	if err != nil {
		return nil, err
	}
	return normalizeLiteralScalar(v), nil
}

func normalizeLiteralScalar(v any) any {
	switch x := v.(type) {
	case int:
		return int64(x)
	case float32:
		return float64(x)
	case bool:
		return x
	case nil:
		return nil
	}
	return v
}

// exprNeedsGeneral reports whether an expression uses operators/functions that
// only the full relational evaluator understands (legacy point/scan kernels
// fall back to it instead of failing).
func exprNeedsGeneral(e query.Expr) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *query.FuncCall, *query.MatchExpr, *query.LikeExpr, *query.CaseExpr, *query.CastExpr,
		*query.CollateExpr, *query.IntervalExpr, *query.ExtractExpr, *query.TrimExpr,
		*query.PositionExpr, *query.MemberOfExpr, *query.VariableExpr, *query.ExistsExpr,
		*query.SubqueryExpr, *query.RowExpr, *query.TupleExpr:
		return true
	case *query.UnaryExpr:
		switch x.Op {
		case "-", "+", "NOT", "!":
		default:
			return true
		}
		return exprNeedsGeneral(x.X)
	case *query.BinaryExpr:
		switch x.Op {
		case "=", "!=", "<>", "<", "<=", ">", ">=", "AND", "OR", "+", "-", "*", "/", "%":
		default:
			return true
		}
		return exprNeedsGeneral(x.Left) || exprNeedsGeneral(x.Right)
	case *query.BetweenExpr:
		return exprNeedsGeneral(x.X) || exprNeedsGeneral(x.Low) || exprNeedsGeneral(x.High)
	case *query.InExpr:
		if x.Query != nil || exprNeedsGeneral(x.X) {
			return true
		}
		for _, it := range x.List {
			if exprNeedsGeneral(it) {
				return true
			}
		}
		return false
	case *query.IsNullExpr:
		return exprNeedsGeneral(x.X)
	}
	return false
}

func generalRowEval(schema *Schema, cols []relColumn, vals []any, e query.Expr, params []any) (any, error) {
	rel := &relation{cols: cols, rows: [][]any{vals}}
	base := &evalCtx{params: params}
	env := base.withRow(&rowCtx{rel: rel, vals: vals})
	return evalE(env, e)
}

func schemaRowColumns(schema *Schema) []relColumn {
	cols := make([]relColumn, len(schema.Columns))
	for i, c := range schema.Columns {
		cols[i] = relColumnFromSchemaCol(c, schema.Name, schema.Name)
	}
	return cols
}

func evalRowExpr(e query.Expr, schema *Schema, raw []byte, params []any) (any, error) {
	resolver := func(name string) (any, error) {
		idx := schema.ColumnIndex(name)
		if idx < 0 {
			return nil, fmt.Errorf("unknown column %q in table %s", name, schema.Name)
		}
		return DecodeColumn(schema, idx, raw)
	}
	if exprNeedsGeneral(e) {
		vals := make([]any, len(schema.Columns))
		for i := range schema.Columns {
			v, err := DecodeColumn(schema, i, raw)
			if err != nil {
				return nil, err
			}
			vals[i] = v
		}
		return generalRowEval(schema, schemaRowColumns(schema), vals, e, params)
	}
	return evalExpr(e, schema, resolver, params)
}

func evalMapExpr(e query.Expr, schema *Schema, values map[string]any, params []any) (any, error) {
	resolver := func(name string) (any, error) {
		if schema.ColumnIndex(name) < 0 {
			return nil, fmt.Errorf("unknown column %q in table %s", name, schema.Name)
		}
		v, ok := values[name]
		if !ok {
			return nil, nil
		}
		return v, nil
	}
	if exprNeedsGeneral(e) {
		vals := make([]any, len(schema.Columns))
		for i, c := range schema.Columns {
			if v, ok := values[strings.ToLower(c.Name)]; ok {
				vals[i] = v
			}
		}
		return generalRowEval(schema, schemaRowColumns(schema), vals, e, params)
	}
	return evalExpr(e, schema, resolver, params)
}

func validateExprColumns(e query.Expr, schema *Schema) error {
	if e == nil {
		return nil
	}
	switch x := e.(type) {
	case *query.Literal, *query.Placeholder:
		return nil
	case *query.ColumnRef:
		if schema.ColumnIndex(x.Name) < 0 {
			return fmt.Errorf("unknown column %q in table %s", x.Name, schema.Name)
		}
		return nil
	case *query.UnaryExpr:
		return validateExprColumns(x.X, schema)
	case *query.BinaryExpr:
		if err := validateExprColumns(x.Left, schema); err != nil {
			return err
		}
		return validateExprColumns(x.Right, schema)
	case *query.BetweenExpr:
		if err := validateExprColumns(x.X, schema); err != nil {
			return err
		}
		if err := validateExprColumns(x.Low, schema); err != nil {
			return err
		}
		return validateExprColumns(x.High, schema)
	case *query.InExpr:
		if err := validateExprColumns(x.X, schema); err != nil {
			return err
		}
		for _, item := range x.List {
			if err := validateExprColumns(item, schema); err != nil {
				return err
			}
		}
		return nil
	case *query.IsNullExpr:
		return validateExprColumns(x.X, schema)
	case *query.FuncCall:
		for _, a := range x.Args {
			if _, star := a.(*query.StarExpr); star {
				continue
			}
			if err := validateExprColumns(a, schema); err != nil {
				return err
			}
		}
		return nil
	case *query.MatchExpr:
		for _, c := range x.Columns {
			if err := validateExprColumns(c, schema); err != nil {
				return err
			}
		}
		return validateExprColumns(x.Against, schema)
	case *query.LikeExpr:
		if err := validateExprColumns(x.X, schema); err != nil {
			return err
		}
		return validateExprColumns(x.Pattern, schema)
	case *query.CaseExpr:
		if err := validateExprColumns(x.Operand, schema); err != nil {
			return err
		}
		for _, w := range x.Whens {
			if err := validateExprColumns(w.Cond, schema); err != nil {
				return err
			}
			if err := validateExprColumns(w.Value, schema); err != nil {
				return err
			}
		}
		return validateExprColumns(x.Else, schema)
	case *query.CastExpr:
		return validateExprColumns(x.X, schema)
	case *query.CollateExpr:
		return validateExprColumns(x.X, schema)
	case *query.IntervalExpr:
		return validateExprColumns(x.Value, schema)
	case *query.TupleExpr:
		for _, v := range x.Values {
			if err := validateExprColumns(v, schema); err != nil {
				return err
			}
		}
		return nil
	case *query.RowExpr:
		for _, v := range x.Values {
			if err := validateExprColumns(v, schema); err != nil {
				return err
			}
		}
		return nil
	case *query.MemberOfExpr:
		if err := validateExprColumns(x.X, schema); err != nil {
			return err
		}
		return validateExprColumns(x.Set, schema)
	case *query.ExtractExpr:
		return validateExprColumns(x.X, schema)
	case *query.TrimExpr:
		if err := validateExprColumns(x.X, schema); err != nil {
			return err
		}
		return validateExprColumns(x.Rem, schema)
	case *query.PositionExpr:
		if err := validateExprColumns(x.Substr, schema); err != nil {
			return err
		}
		return validateExprColumns(x.Str, schema)
	case *query.ExistsExpr, *query.SubqueryExpr, *query.VariableExpr, *query.DefaultExpr, *query.StarExpr:
		return nil
	}
	return fmt.Errorf("unsupported expression %T", e)
}

func roundFloat(x float64) float64 { return math.Round(x*1e6) / 1e6 }
