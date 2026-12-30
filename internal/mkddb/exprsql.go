package mkddb

import (
	"fmt"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// exprSQL renders a parsed expression back to SQL that query.Parse can parse.
// It is used to persist defaults, generated columns, and CHECK constraints.
func exprSQL(e query.Expr) (string, error) {
	if e == nil {
		return "NULL", nil
	}
	switch x := e.(type) {
	case *query.Literal:
		return literalSQL(x.Value), nil
	case *query.Placeholder:
		return "?", nil
	case *query.ColumnRef:
		return identSQL(x.Qualifiers, x.Name), nil
	case *query.VariableExpr:
		switch x.Kind {
		case "system":
			return "@@" + x.Name, nil
		case "user":
			return "@" + x.Name, nil
		case "bind":
			return ":" + x.Name, nil
		}
		return "", fmt.Errorf("unsupported variable kind %q", x.Kind)
	case *query.DefaultExpr:
		if x.Column != "" {
			return "DEFAULT(" + x.Column + ")", nil
		}
		return "DEFAULT", nil
	case *query.UnaryExpr:
		inner, err := exprSQL(x.X)
		if err != nil {
			return "", err
		}
		switch x.Op {
		case "NOT":
			return "(NOT " + inner + ")", nil
		default:
			return "(" + x.Op + " " + inner + ")", nil
		}
	case *query.BinaryExpr:
		l, err := exprSQL(x.Left)
		if err != nil {
			return "", err
		}
		r, err := exprSQL(x.Right)
		if err != nil {
			return "", err
		}
		return "(" + l + " " + x.Op + " " + r + ")", nil
	case *query.BetweenExpr:
		xv, err := exprSQL(x.X)
		if err != nil {
			return "", err
		}
		lo, err := exprSQL(x.Low)
		if err != nil {
			return "", err
		}
		hi, err := exprSQL(x.High)
		if err != nil {
			return "", err
		}
		not := ""
		if x.Not {
			not = " NOT"
		}
		return "(" + xv + not + " BETWEEN " + lo + " AND " + hi + ")", nil
	case *query.InExpr:
		xv, err := exprSQL(x.X)
		if err != nil {
			return "", err
		}
		if x.Query != nil {
			return "", fmt.Errorf("subquery cannot be serialized in this context")
		}
		var parts []string
		for _, it := range x.List {
			s, err := exprSQL(it)
			if err != nil {
				return "", err
			}
			parts = append(parts, s)
		}
		not := ""
		if x.Not {
			not = " NOT"
		}
		return "(" + xv + not + " IN (" + strings.Join(parts, ",") + "))", nil
	case *query.IsNullExpr:
		xv, err := exprSQL(x.X)
		if err != nil {
			return "", err
		}
		not := ""
		if x.Not {
			not = " NOT"
		}
		what := x.What
		if what == "" {
			what = "NULL"
		}
		return "(" + xv + " IS" + not + " " + what + ")", nil
	case *query.LikeExpr:
		xv, err := exprSQL(x.X)
		if err != nil {
			return "", err
		}
		pv, err := exprSQL(x.Pattern)
		if err != nil {
			return "", err
		}
		not := ""
		if x.Not {
			not = " NOT"
		}
		op := x.Op
		if op == "" {
			op = "LIKE"
		}
		s := "(" + xv + not + " " + op + " " + pv
		if x.Escape != nil {
			ev, err := exprSQL(x.Escape)
			if err != nil {
				return "", err
			}
			s += " ESCAPE " + ev
		}
		return s + ")", nil
	case *query.MemberOfExpr:
		xv, err := exprSQL(x.X)
		if err != nil {
			return "", err
		}
		sv, err := exprSQL(x.Set)
		if err != nil {
			return "", err
		}
		not := ""
		if x.Not {
			not = " NOT"
		}
		return "(" + xv + not + " MEMBER OF (" + sv + "))", nil
	case *query.CaseExpr:
		var b strings.Builder
		b.WriteString("(CASE")
		if x.Operand != nil {
			op, err := exprSQL(x.Operand)
			if err != nil {
				return "", err
			}
			b.WriteString(" " + op)
		}
		for _, w := range x.Whens {
			c, err := exprSQL(w.Cond)
			if err != nil {
				return "", err
			}
			v, err := exprSQL(w.Value)
			if err != nil {
				return "", err
			}
			b.WriteString(" WHEN " + c + " THEN " + v)
		}
		if x.Else != nil {
			ev, err := exprSQL(x.Else)
			if err != nil {
				return "", err
			}
			b.WriteString(" ELSE " + ev)
		}
		b.WriteString(" END)")
		return b.String(), nil
	case *query.FuncCall:
		var b strings.Builder
		if len(x.Qualifiers) > 0 {
			b.WriteString(strings.Join(x.Qualifiers, ".") + ".")
		}
		b.WriteString(x.Name)
		b.WriteByte('(')
		if x.Distinct {
			b.WriteString("DISTINCT ")
		}
		if x.Star {
			b.WriteByte('*')
		} else {
			parts := make([]string, len(x.Args))
			for i, a := range x.Args {
				s, err := exprSQL(a)
				if err != nil {
					return "", err
				}
				parts[i] = s
			}
			b.WriteString(strings.Join(parts, ","))
		}
		if len(x.OrderBy) > 0 {
			parts := make([]string, len(x.OrderBy))
			for i, o := range x.OrderBy {
				e := o.Expr
				if e == nil {
					e = &query.ColumnRef{Name: o.Column}
				}
				s, err := exprSQL(e)
				if err != nil {
					return "", err
				}
				if o.Desc {
					s += " DESC"
				} else {
					s += " ASC"
				}
				parts[i] = s
			}
			b.WriteString(" ORDER BY " + strings.Join(parts, ","))
		}
		if x.Separator != "" {
			b.WriteString(" SEPARATOR " + literalSQL(x.Separator))
		}
		if x.Limit != nil {
			ls, err := exprSQL(x.Limit)
			if err != nil {
				return "", err
			}
			b.WriteString(" LIMIT " + ls)
		}
		b.WriteByte(')')
		if x.Over != nil {
			return "", fmt.Errorf("window function cannot be serialized in this context")
		}
		return b.String(), nil
	case *query.CastExpr:
		xv, err := exprSQL(x.X)
		if err != nil {
			return "", err
		}
		if x.Type == nil {
			return "CONVERT(" + xv + " USING " + x.Charset + ")", nil
		}
		var args []string
		for _, a := range x.Type.Args {
			args = append(args, strconv.Itoa(a))
		}
		tname := x.Type.Name
		if len(args) > 0 {
			tname += "(" + strings.Join(args, ",") + ")"
		}
		if x.Convert {
			return "CONVERT(" + xv + "," + tname + ")", nil
		}
		return "CAST(" + xv + " AS " + tname + ")", nil
	case *query.IntervalExpr:
		v, err := exprSQL(x.Value)
		if err != nil {
			return "", err
		}
		return "INTERVAL " + v + " " + x.Unit, nil
	case *query.CollateExpr:
		xv, err := exprSQL(x.X)
		if err != nil {
			return "", err
		}
		return "(" + xv + " COLLATE " + x.Collation + ")", nil
	case *query.ExtractExpr:
		xv, err := exprSQL(x.X)
		if err != nil {
			return "", err
		}
		return "EXTRACT(" + x.Unit + " FROM " + xv + ")", nil
	case *query.TrimExpr:
		xv, err := exprSQL(x.X)
		if err != nil {
			return "", err
		}
		s := "TRIM("
		if x.Mode != "" {
			s += x.Mode + " "
		}
		if x.HasRem {
			rv, err := exprSQL(x.Rem)
			if err != nil {
				return "", err
			}
			s += rv + " FROM "
		}
		return s + xv + ")", nil
	case *query.PositionExpr:
		sub, err := exprSQL(x.Substr)
		if err != nil {
			return "", err
		}
		str, err := exprSQL(x.Str)
		if err != nil {
			return "", err
		}
		return "POSITION(" + sub + " IN " + str + ")", nil
	case *query.TupleExpr:
		parts := make([]string, len(x.Values))
		for i, v := range x.Values {
			s, err := exprSQL(v)
			if err != nil {
				return "", err
			}
			parts[i] = s
		}
		return "(" + strings.Join(parts, ",") + ")", nil
	case *query.RowExpr:
		parts := make([]string, len(x.Values))
		for i, v := range x.Values {
			s, err := exprSQL(v)
			if err != nil {
				return "", err
			}
			parts[i] = s
		}
		return "ROW(" + strings.Join(parts, ",") + ")", nil
	case *query.MatchExpr:
		var cols []string
		for _, c := range x.Columns {
			s, err := exprSQL(c)
			if err != nil {
				return "", err
			}
			cols = append(cols, s)
		}
		av, err := exprSQL(x.Against)
		if err != nil {
			return "", err
		}
		return "MATCH(" + strings.Join(cols, ",") + ") AGAINST (" + av + " " + x.Modifier + ")", nil
	}
	return "", fmt.Errorf("cannot serialize expression %T", e)
}

func literalSQL(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case bool:
		if x {
			return "TRUE"
		}
		return "FALSE"
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case float32:
		return strconv.FormatFloat(float64(x), 'g', -1, 32)
	case string:
		return "'" + strings.ReplaceAll(strings.ReplaceAll(x, "\\", "\\\\"), "'", "''") + "'"
	case []byte:
		return "_binary '" + strings.ReplaceAll(strings.ReplaceAll(string(x), "\\", "\\\\"), "'", "''") + "'"
	default:
		return fmt.Sprintf("%v", x)
	}
}

func identSQL(qualifiers []string, name string) string {
	parts := make([]string, 0, len(qualifiers)+1)
	parts = append(parts, qualifiers...)
	parts = append(parts, name)
	for i, p := range parts {
		if isSimpleIdentSQL(p) {
			continue
		}
		parts[i] = "`" + strings.ReplaceAll(p, "`", "``") + "`"
	}
	return strings.Join(parts, ".")
}

func isSimpleIdentSQL(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || (i > 0 && c >= '0' && c <= '9') {
			continue
		}
		return false
	}
	return true
}
