package mkddb

import (
	"strings"

	"world.local/playground/internal/mkddb/query"
)

var foldableFunctions = map[string]bool{
	"ABS": true, "CEIL": true, "CEILING": true, "FLOOR": true, "ROUND": true, "TRUNCATE": true,
	"SIGN": true, "MOD": true, "POW": true, "POWER": true, "SQRT": true, "EXP": true, "LN": true,
	"LOG": true, "LOG10": true, "LOWER": true, "LCASE": true, "UPPER": true, "UCASE": true,
	"LENGTH": true, "CHAR_LENGTH": true, "CHARACTER_LENGTH": true, "BIT_LENGTH": true,
	"CONCAT": true, "CONCAT_WS": true, "SUBSTRING": true, "SUBSTR": true, "LEFT": true, "RIGHT": true,
	"TRIM": true, "LTRIM": true, "RTRIM": true, "REPLACE": true, "REVERSE": true, "REPEAT": true,
	"SPACE": true, "LPAD": true, "RPAD": true, "INSTR": true, "LOCATE": true, "ASCII": true,
	"ORD": true, "HEX": true, "UNHEX": true, "MD5": true, "SHA1": true, "SHA2": true,
	"COALESCE": true, "IFNULL": true, "NULLIF": true, "GREATEST": true, "LEAST": true, "IF": true,
	"CONVERT": true, "DATE": true, "YEAR": true, "MONTH": true, "DAY": true, "DAYOFMONTH": true,
	"DAYOFWEEK": true, "DAYOFYEAR": true, "QUARTER": true, "WEEK": true, "WEEKDAY": true,
	"DATE_FORMAT": true, "STR_TO_DATE": true, "FROM_UNIXTIME": true, "JSON_VALID": true,
	"JSON_TYPE": true, "JSON_LENGTH": true, "JSON_DEPTH": true, "JSON_QUOTE": true,
	"JSON_UNQUOTE": true, "JSON_KEYS": true, "JSON_CONTAINS": true, "JSON_CONTAINS_PATH": true,
	"JSON_ARRAY": true, "JSON_OBJECT": true, "JSON_SET": true, "JSON_INSERT": true,
	"JSON_REPLACE": true, "JSON_REMOVE": true, "ELT": true, "FIELD": true, "FORMAT": true,
	"BIN": true, "OCT": true, "CONV": true, "INET_ATON": true, "INET_NTOA": true,
	"UNIX_TIMESTAMP": true,
}

func isFoldableScalar(v any) bool {
	switch v.(type) {
	case nil, bool, int64, int, float64, float32, string, []byte:
		return true
	}
	return false
}

func exprHasDecimalLiteral(e query.Expr) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *query.Literal:
		switch x.Value.(type) {
		case float64, float32, Decimal:
			return true
		}
		return false
	case *query.UnaryExpr:
		return exprHasDecimalLiteral(x.X)
	case *query.BinaryExpr:
		return exprHasDecimalLiteral(x.Left) || exprHasDecimalLiteral(x.Right)
	case *query.BetweenExpr:
		return exprHasDecimalLiteral(x.X) || exprHasDecimalLiteral(x.Low) || exprHasDecimalLiteral(x.High)
	case *query.FuncCall:
		for _, a := range x.Args {
			if exprHasDecimalLiteral(a) {
				return true
			}
		}
		return false
	case *query.CaseExpr:
		return exprHasDecimalLiteral(x.Operand) || exprHasDecimalLiteral(x.Else)
	case *query.CastExpr:
		return exprHasDecimalLiteral(x.X)
	case *query.InExpr:
		if exprHasDecimalLiteral(x.X) {
			return true
		}
		for _, it := range x.List {
			if exprHasDecimalLiteral(it) {
				return true
			}
		}
		return false
	case *query.IsNullExpr:
		return exprHasDecimalLiteral(x.X)
	case *query.LikeExpr:
		return exprHasDecimalLiteral(x.X) || exprHasDecimalLiteral(x.Pattern)
	}
	return false
}

func foldExprConstants(e query.Expr) query.Expr {
	if e == nil {
		return nil
	}
	switch x := e.(type) {
	case *query.BinaryExpr:
		x.Left = foldExprConstants(x.Left)
		x.Right = foldExprConstants(x.Right)
		if x.Op == "/" || x.Op == "%" || x.Op == "DIV" || x.Op == "MOD" {
			if be, ok := x.Right.(*query.BinaryExpr); !ok || be == nil {
				// avoid constant division by zero warnings/errors disappearing
				if lit, ok := x.Right.(*query.Literal); ok {
					if f, ok := floatSQL(lit.Value); ok && f == 0 {
						return x
					}
				}
			}
		}
		cmpOp := x.Op == "=" || x.Op == "!=" || x.Op == "<>" || x.Op == "<" || x.Op == "<=" || x.Op == ">" || x.Op == ">=" || x.Op == "<=>"
		if cmpOp && (hasStringLiteral(x.Left) || hasStringLiteral(x.Right)) {
			return x
		}
		arith := x.Op == "+" || x.Op == "-" || x.Op == "*" || x.Op == "/" || x.Op == "%"
		if isConstExpr(e) && !(arith && exprHasDecimalLiteral(e)) {
			mutated := &query.BinaryExpr{Op: x.Op, Left: x.Left, Right: x.Right}
			if v, err := foldEvaluate(mutated); err == nil && isFoldableScalar(v) {
				return &query.Literal{Value: normalizeLiteralScalar(v)}
			}
		}
		return x
	case *query.UnaryExpr:
		x.X = foldExprConstants(x.X)
		if isConstExpr(e) {
			mutated := &query.UnaryExpr{Op: x.Op, X: x.X}
			if v, err := foldEvaluate(mutated); err == nil && isFoldableScalar(v) {
				return &query.Literal{Value: normalizeLiteralScalar(v)}
			}
		}
		return x
	case *query.FuncCall:
		for i := range x.Args {
			x.Args[i] = foldExprConstants(x.Args[i])
		}
		for i := range x.OrderBy {
			if x.OrderBy[i].Expr != nil {
				x.OrderBy[i].Expr = foldExprConstants(x.OrderBy[i].Expr)
			}
		}
		if x.Over == nil && x.Distinct == false && !x.Star && foldableFunctions[strings.ToUpper(x.Name)] && !exprHasDecimalLiteral(e) {
			allConst := true
			for _, a := range x.Args {
				if !isConstExpr(a) {
					allConst = false
					break
				}
			}
			allConst = allConst && !hasStringLiteral(x)
			if allConst && isConstExpr(e) {
				if v, err := foldEvaluate(x); err == nil && isFoldableScalar(v) {
					return &query.Literal{Value: normalizeLiteralScalar(v)}
				}
			}
		}
		return x
	case *query.CaseExpr:
		x.Operand = foldExprConstants(x.Operand)
		for i := range x.Whens {
			x.Whens[i].Cond = foldExprConstants(x.Whens[i].Cond)
			x.Whens[i].Value = foldExprConstants(x.Whens[i].Value)
		}
		x.Else = foldExprConstants(x.Else)
		return x
	case *query.BetweenExpr:
		x.X = foldExprConstants(x.X)
		x.Low = foldExprConstants(x.Low)
		x.High = foldExprConstants(x.High)
		return x
	case *query.InExpr:
		x.X = foldExprConstants(x.X)
		for i := range x.List {
			x.List[i] = foldExprConstants(x.List[i])
		}
		if x.Query != nil {
			foldSelectConstants(x.Query)
		}
		return x
	case *query.IsNullExpr:
		x.X = foldExprConstants(x.X)
		return x
	case *query.LikeExpr:
		x.X = foldExprConstants(x.X)
		x.Pattern = foldExprConstants(x.Pattern)
		x.Escape = foldExprConstants(x.Escape)
		return x
	case *query.CastExpr:
		x.X = foldExprConstants(x.X)
		return x
	case *query.CollateExpr:
		x.X = foldExprConstants(x.X)
		return x
	case *query.SubqueryExpr:
		foldSelectConstants(x.Query)
		return x
	case *query.ExistsExpr:
		foldSelectConstants(x.Query)
		return x
	case *query.TupleExpr:
		for i := range x.Values {
			x.Values[i] = foldExprConstants(x.Values[i])
		}
		return x
	case *query.RowExpr:
		for i := range x.Values {
			x.Values[i] = foldExprConstants(x.Values[i])
		}
		return x
	case *query.ExtractExpr:
		x.X = foldExprConstants(x.X)
		return x
	case *query.TrimExpr:
		x.X = foldExprConstants(x.X)
		x.Rem = foldExprConstants(x.Rem)
		return x
	case *query.PositionExpr:
		x.Substr = foldExprConstants(x.Substr)
		x.Str = foldExprConstants(x.Str)
		return x
	case *query.MemberOfExpr:
		x.X = foldExprConstants(x.X)
		x.Set = foldExprConstants(x.Set)
		return x
	}
	return e
}

func foldEvaluate(e query.Expr) (any, error) {
	env := &evalCtx{rowIndex: -1, userVars: map[string]any{}, ctes: map[string]*relation{}}
	return evalE(env, e)
}

func foldSelectConstants(sel *query.Select) {
	if sel == nil {
		return
	}
	for i := range sel.Items {
		sel.Items[i].Expr = foldExprConstants(sel.Items[i].Expr)
	}
	sel.Where = foldExprConstants(sel.Where)
	sel.Having = foldExprConstants(sel.Having)
	for i := range sel.GroupBy {
		if sel.GroupBy[i].Expr != nil {
			sel.GroupBy[i].Expr = foldExprConstants(sel.GroupBy[i].Expr)
		}
	}
	for i := range sel.OrderBy {
		if sel.OrderBy[i].Expr != nil {
			sel.OrderBy[i].Expr = foldExprConstants(sel.OrderBy[i].Expr)
		}
	}
	for i := range sel.Window {
		if sel.Window[i].Spec != nil {
			for j := range sel.Window[i].Spec.PartitionBy {
				sel.Window[i].Spec.PartitionBy[j] = foldExprConstants(sel.Window[i].Spec.PartitionBy[j])
			}
			for j := range sel.Window[i].Spec.OrderBy {
				if sel.Window[i].Spec.OrderBy[j].Expr != nil {
					sel.Window[i].Spec.OrderBy[j].Expr = foldExprConstants(sel.Window[i].Spec.OrderBy[j].Expr)
				}
			}
		}
	}
	var foldTable func(query.TableExpr)
	foldTable = func(te query.TableExpr) {
		switch x := te.(type) {
		case *query.JoinedTable:
			x.On = foldExprConstants(x.On)
			foldTable(x.Left)
			foldTable(x.Right)
		case *query.DerivedTable:
			foldSelectConstants(x.Query)
		}
	}
	if sel.From != nil {
		foldTable(sel.From)
	}
	if sel.With != nil {
		for i := range sel.With.CTEs {
			foldSelectConstants(sel.With.CTEs[i].Query)
		}
	}
	for i := range sel.Unions {
		foldSelectConstants(sel.Unions[i].Select)
	}
}

func foldStatementConstants(st *query.Statement) {
	if st == nil {
		return
	}
	if st.Select != nil {
		foldSelectConstants(st.Select)
	}
	if st.Explain != nil && st.Explain.Select != nil {
		foldSelectConstants(st.Explain.Select)
	}
	if st.Insert != nil {
		for i := range st.Insert.Rows {
			for j := range st.Insert.Rows[i] {
				st.Insert.Rows[i][j] = foldExprConstants(st.Insert.Rows[i][j])
			}
		}
		if st.Insert.SelectQuery != nil {
			foldSelectConstants(st.Insert.SelectQuery)
		}
	}
	if st.Update != nil {
		for i := range st.Update.Assignments {
			st.Update.Assignments[i].Expr = foldExprConstants(st.Update.Assignments[i].Expr)
		}
		st.Update.Where = foldExprConstants(st.Update.Where)
	}
	if st.Delete != nil {
		st.Delete.Where = foldExprConstants(st.Delete.Where)
	}
	if st.Create != nil && st.Create.AsQuery != nil {
		foldSelectConstants(st.Create.AsQuery)
	}
}

func hasStringLiteral(e query.Expr) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *query.Literal:
		switch x.Value.(type) {
		case string, []byte:
			return true
		}
	case *query.BinaryExpr:
		return hasStringLiteral(x.Left) || hasStringLiteral(x.Right)
	case *query.UnaryExpr:
		return hasStringLiteral(x.X)
	case *query.FuncCall:
		for _, a := range x.Args {
			if hasStringLiteral(a) {
				return true
			}
		}
	case *query.CastExpr:
		return hasStringLiteral(x.X)
	case *query.CollateExpr:
		return true
	}
	return false
}
