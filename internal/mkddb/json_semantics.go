package mkddb

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"world.local/playground/internal/mkddb/query"
)

// jsonDecimal preserves an SQL DECIMAL value inside a JSON document so
// JSON_TYPE reports DECIMAL and the exact decimal text is retained.
type jsonDecimal string

// ---- typed JSON text parsing ----

func jsonNormalizeNumberText(s string) string {
	if v, err := jsonParseText(s); err == nil {
		return jsonMarshalMySQL(v)
	}
	return s
}

func jsonNormalizeParsed(v any) any {
	switch x := v.(type) {
	case json.Number:
		s := x.String()
		if strings.ContainsAny(s, ".eE") {
			f, err := strconv.ParseFloat(s, 64)
			if err != nil {
				return x
			}
			return f
		}
		if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
			return iv
		}
		if uv, err := strconv.ParseUint(s, 10, 64); err == nil {
			return uv
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return f
		}
		return x
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = jsonNormalizeParsed(e)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = jsonNormalizeParsed(e)
		}
		return out
	default:
		return v
	}
}

func jsonParseText(s string) (any, error) {
	dec := json.NewDecoder(strings.NewReader(strings.TrimSpace(s)))
	dec.UseNumber()
	var raw any
	if err := dec.Decode(&raw); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("multiple JSON values")
		}
		return nil, err
	}
	return jsonNormalizeParsed(raw), nil
}

// jsonWriteFloatMySQL formats a JSON DOUBLE like MySQL's my_gcvt output.
func jsonWriteFloatMySQL(f float64) string {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return "null"
	}
	abs := math.Abs(f)
	var s string
	if abs != 0 && (abs < 1e-6 || abs >= 1e15) {
		s = strconv.FormatFloat(f, 'e', -1, 64)
		if i := strings.IndexByte(s, 'e'); i >= 0 {
			mant, exp := s[:i], s[i+1:]
			exp = strings.TrimPrefix(exp, "+")
			for len(exp) > 1 && strings.HasPrefix(exp, "0") {
				exp = exp[1:]
			}
			if strings.TrimPrefix(exp, "-") == "0" {
				exp = "0"
			}
			// MySQL writes very small magnitudes in fixed notation when the
			// exponent is modest (e.g. 1e-7 -> 0.0000001).
			if abs >= 1e-9 && abs < 1e15 {
				s = strconv.FormatFloat(f, 'f', -1, 64)
			} else {
				s = mant + "e" + exp
			}
		}
	} else {
		s = strconv.FormatFloat(f, 'f', -1, 64)
	}
	if !strings.ContainsAny(s, ".eE") {
		s += ".0"
	}
	return s
}

func jsonSQLValueToJSON(v any, decimalLiteral bool) any {
	switch x := v.(type) {
	case nil, bool, string:
		return x
	case []byte:
		return string(x)
	case jsonDecimal:
		return x
	case Decimal:
		return jsonDecimal(x.String())
	case int64, int, int32, int16, int8:
		n, _ := intSQL(x)
		return n
	case uint64, uint32, uint16, uint8:
		n, _ := intSQL(x)
		if u, ok := toUint64Safe(x); ok && (u > math.MaxInt64 || n < 0) {
			return u
		}
		return n
	case float64, float32:
		f, _ := floatSQL(x)
		if decimalLiteral {
			return jsonDecimal(strconv.FormatFloat(f, 'g', -1, 64))
		}
		return f
	default:
		return v
	}
}

func toUint64Safe(v any) (uint64, bool) {
	switch x := v.(type) {
	case uint64:
		return x, true
	case uint32:
		return uint64(x), true
	case uint16:
		return uint64(x), true
	case uint8:
		return uint64(x), true
	}
	return 0, false
}

func jsonDecimalLiteralText(e query.Expr) (string, bool) {
	if e == nil {
		return "", false
	}
	switch x := e.(type) {
	case *query.Literal:
		raw := strings.TrimSpace(x.Raw)
		if raw != "" && !strings.ContainsAny(raw, "eE") && strings.Contains(raw, ".") {
			return raw, true
		}
	case *query.UnaryExpr:
		if x.Op == "-" || x.Op == "+" {
			if inner, ok := jsonDecimalLiteralText(x.X); ok {
				return x.Op + inner, true
			}
		}
	case *query.CollateExpr:
		return jsonDecimalLiteralText(x.X)
	}
	return "", false
}

// jsonExpressionDecimalHint statically detects when a JSON expression value is
// a DECIMAL (SQL decimal literal / CAST DECIMAL), including when selected by
// JSON_EXTRACT from an inline JSON_ARRAY / JSON_OBJECT.
func jsonExpressionDecimalHint(ctx *evalCtx, e query.Expr) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *query.CastExpr:
		if x.Type != nil && strings.EqualFold(strings.TrimSpace(x.Type.Name), "JSON") {
			return jsonExprIsDecimalLiteral(ctx, x.X)
		}
		return jsonExpressionDecimalHint(ctx, x.X)
	case *query.CollateExpr:
		return jsonExpressionDecimalHint(ctx, x.X)
	case *query.FuncCall:
		switch strings.ToUpper(x.Name) {
		case "JSON_EXTRACT", "JSON_UNQUOTE":
			if len(x.Args) < 2 {
				return false
			}
			lit, ok := x.Args[1].(*query.Literal)
			if !ok {
				return false
			}
			path, ok := lit.Value.(string)
			if !ok {
				return false
			}
			steps, err := jsonParsePath(path)
			if err != nil {
				return false
			}
			return jsonExprPathDecimalHint(ctx, x.Args[0], steps)
		case "JSON_ARRAY":
			if len(x.Args) == 1 {
				return jsonExprIsDecimalLiteral(ctx, x.Args[0])
			}
		}
	}
	return false
}

func jsonExprPathDecimalHint(ctx *evalCtx, base query.Expr, steps []jsonPathStep) bool {
	if len(steps) == 0 {
		return jsonExprIsDecimalLiteral(ctx, base)
	}
	fc, ok := base.(*query.FuncCall)
	if !ok {
		return jsonExprIsDecimalLiteral(ctx, base)
	}
	switch strings.ToUpper(fc.Name) {
	case "JSON_ARRAY":
		if steps[0].kind == jpIndex && steps[0].idx >= 0 && steps[0].idx < len(fc.Args) {
			return jsonExprPathDecimalHint(ctx, fc.Args[steps[0].idx], steps[1:])
		}
	case "JSON_OBJECT":
		if steps[0].kind == jpKey {
			for i := 0; i+1 < len(fc.Args); i += 2 {
				if lit, ok := fc.Args[i].(*query.Literal); ok && stringSQL(lit.Value) == steps[0].key {
					return jsonExprPathDecimalHint(ctx, fc.Args[i+1], steps[1:])
				}
			}
		}
	case "JSON_EXTRACT", "JSON_UNQUOTE":
		if len(fc.Args) >= 2 {
			if lit, ok := fc.Args[1].(*query.Literal); ok {
				if p, ok := lit.Value.(string); ok {
					if inner, err := jsonParsePath(p); err == nil {
						return jsonExprPathDecimalHint(ctx, fc.Args[0], append(inner, steps...))
					}
				}
			}
		}
	}
	return jsonExprIsDecimalLiteral(ctx, base)
}

// jsonExprIsDecimalLiteral reports whether an SQL expression has MySQL's
// DECIMAL type (numeric literal with a decimal point, CAST AS DECIMAL, or a
// DECIMAL column).
func jsonExprIsDecimalLiteral(ctx *evalCtx, e query.Expr) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *query.Literal:
		raw := strings.TrimSpace(x.Raw)
		if raw == "" || strings.ContainsAny(raw, "eE") {
			return false
		}
		return strings.Contains(raw, ".")
	case *query.UnaryExpr:
		if x.Op == "-" || x.Op == "+" {
			return jsonExprIsDecimalLiteral(ctx, x.X)
		}
		if strings.EqualFold(strings.TrimSpace(x.Op), "BINARY") {
			return jsonExprIsDecimalLiteral(ctx, x.X)
		}
		return false
	case *query.CastExpr:
		if x.Type != nil {
			base := strings.ToUpper(strings.TrimSpace(x.Type.Name))
			if base == "DECIMAL" || base == "DEC" || base == "NUMERIC" || base == "FIXED" {
				return true
			}
			if base == "JSON" {
				return jsonExprIsDecimalLiteral(ctx, x.X)
			}
		}
		return false
	case *query.CollateExpr:
		return jsonExprIsDecimalLiteral(ctx, x.X)
	case *query.ColumnRef:
		if ctx == nil {
			return false
		}
		for cur := ctx; cur != nil; cur = cur.outer {
			if cur.row == nil || cur.row.rel == nil {
				continue
			}
			idx, amb, found := findColumnInRel(cur.row.rel, x)
			if amb || !found {
				continue
			}
			rc := cur.row.rel.cols[idx]
			if rc.HasType && rc.Type.Kind == TypeDecimal {
				return true
			}
			return false
		}
	}
	return false
}

func (ctx *evalCtx) exprIsJSON(e query.Expr) bool {
	return jsonExprIsJSON(ctx, e)
}

// jsonExprIsJSON reports whether a SQL expression produces a JSON document
// value (JSON column, CAST AS JSON, or a JSON-returning function).
func jsonExprIsJSON(ctx *evalCtx, e query.Expr) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *query.ColumnRef:
		if ctx == nil {
			return false
		}
		for cur := ctx; cur != nil; cur = cur.outer {
			if cur.row == nil || cur.row.rel == nil {
				continue
			}
			idx, amb, found := findColumnInRel(cur.row.rel, x)
			if amb {
				continue
			}
			if found {
				rc := cur.row.rel.cols[idx]
				if rc.HasType {
					return rc.Type.Kind == TypeJSON
				}
				tbl := rc.OrgTable
				if tbl == "" {
					tbl = rc.Table
				}
				if ctx != nil && ctx.db != nil && tbl != "" {
					if s, err := ctx.db.tableSchemaLocked(tbl); err == nil {
						colName := x.Name
						if colName == "" {
							colName = rc.Name
						}
						if col := s.ColumnByName(colName); col != nil && col.Type.Kind == TypeJSON {
							return true
						}
					}
				}
				return false
			}
		}
		return false
	case *query.CastExpr:
		if x.Type != nil && strings.EqualFold(strings.TrimSpace(x.Type.Name), "JSON") {
			return true
		}
		return jsonExprIsJSON(ctx, x.X)
	case *query.CollateExpr:
		return jsonExprIsJSON(ctx, x.X)
	case *query.UnaryExpr:
		return jsonExprIsJSON(ctx, x.X)
	case *query.FuncCall:
		switch strings.ToUpper(x.Name) {
		case "JSON_OBJECT", "JSON_ARRAY", "JSON_EXTRACT", "JSON_SET", "JSON_INSERT",
			"JSON_REPLACE", "JSON_REMOVE", "JSON_MERGE_PATCH", "JSON_MERGE_PRESERVE",
			"JSON_MERGE", "JSON_ARRAY_APPEND", "JSON_ARRAY_INSERT":
			return true
		}
	}
	return false
}

// jsonArgValue converts a function argument SQL value into the JSON DOM value
// MySQL uses, honoring nested JSON expressions and SQL DECIMAL literals.
func jsonArgValue(ctx *evalCtx, fc *query.FuncCall, idx int, v any) any {
	if v == nil {
		return nil
	}
	var argExpr query.Expr
	if fc != nil && idx >= 0 && idx < len(fc.Args) {
		argExpr = fc.Args[idx]
	}
	if argExpr != nil {
		if ce, ok := argExpr.(*query.CastExpr); ok && ce.Type != nil && strings.EqualFold(strings.TrimSpace(ce.Type.Name), "JSON") {
			if s, ok := v.(string); ok {
				if d, err := jsonParseText(s); err == nil {
					return d
				}
			}
		}
		if jsonExprIsJSON(ctx, argExpr) && jsonExprProducesDocument(argExpr) {
			if s, ok := v.(string); ok {
				if d, err := jsonParseText(s); err == nil {
					return d
				}
			}
		}
		if _, isNum := v.(float64); isNum && jsonExprIsDecimalLiteral(ctx, argExpr) {
			if raw, ok := jsonDecimalLiteralText(argExpr); ok {
				return jsonDecimal(raw)
			}
			return jsonSQLValueToJSON(v, true)
		}
	}
	return jsonSQLValueToJSON(v, false)
}

// ---- structural JSON comparison/ordering ----

func jsonNumericValue(v any) bool {
	switch v.(type) {
	case int64, int, int32, int16, int8, uint64, uint32, uint16, uint8, float64, float32, jsonDecimal, Decimal, json.Number:
		return true
	}
	return false
}

func jsonNumberRat(v any) (*big.Rat, bool) {
	r := new(big.Rat)
	switch x := v.(type) {
	case int64:
		return r.SetInt64(x), true
	case int:
		return r.SetInt64(int64(x)), true
	case int32:
		return r.SetInt64(int64(x)), true
	case int16:
		return r.SetInt64(int64(x)), true
	case int8:
		return r.SetInt64(int64(x)), true
	case uint64:
		if x > math.MaxInt64 {
			bi := new(big.Int).SetUint64(x)
			return new(big.Rat).SetInt(bi), true
		}
		return r.SetInt64(int64(x)), true
	case uint32:
		return r.SetInt64(int64(x)), true
	case uint16:
		return r.SetInt64(int64(x)), true
	case uint8:
		return r.SetInt64(int64(x)), true
	case float64:
		s := strconv.FormatFloat(x, 'g', -1, 64)
		return jsonRatFromDecimalString(s)
	case float32:
		return jsonNumberRat(float64(x))
	case jsonDecimal:
		return jsonRatFromDecimalString(string(x))
	case Decimal:
		return jsonRatFromDecimalString(x.String())
	case json.Number:
		return jsonRatFromDecimalString(x.String())
	}
	return nil, false
}

func jsonRatFromDecimalString(s string) (*big.Rat, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, false
	}
	if r, ok := new(big.Rat).SetString(s); ok {
		return r, true
	}
	// big.Rat.SetString handles decimal fractions; handle exponents explicitly.
	exp := 0
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		n, err := strconv.Atoi(s[i+1:])
		if err != nil {
			return nil, false
		}
		exp = n
		s = s[:i]
	}
	neg := false
	if strings.HasPrefix(s, "-") {
		neg = true
		s = s[1:]
	} else if strings.HasPrefix(s, "+") {
		s = s[1:]
	}
	dot := strings.IndexByte(s, '.')
	if dot >= 0 {
		frac := len(s) - dot - 1
		s = s[:dot] + s[dot+1:]
		exp -= frac
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return nil, false
	}
	if neg {
		r.Neg(r)
	}
	pow := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(absInt(exp))), nil)
	if exp >= 0 {
		r.Mul(r, new(big.Rat).SetInt(pow))
	} else {
		r.Quo(r, new(big.Rat).SetInt(pow))
	}
	return r, true
}

func absInt(n int) int {
	if n < 0 {
		return -n
	}
	return n
}

func jsonCompareNumbers(a, b any) int {
	ra, oka := jsonNumberRat(a)
	rb, okb := jsonNumberRat(b)
	if oka && okb {
		return ra.Cmp(rb)
	}
	fa, _ := floatSQL(a)
	fb, _ := floatSQL(b)
	switch {
	case fa < fb:
		return -1
	case fa > fb:
		return 1
	}
	return 0
}

func jsonTypeRank(v any) int {
	if v == nil {
		return 0
	}
	if jsonNumericValue(v) {
		return 1
	}
	switch v.(type) {
	case string:
		return 2
	case map[string]any:
		return 3
	case []any:
		return 4
	case bool:
		return 5
	}
	return 0
}

func jsonCompareValues(a, b any) int {
	ra, rb := jsonTypeRank(a), jsonTypeRank(b)
	if ra != rb {
		if ra < rb {
			return -1
		}
		return 1
	}
	switch ra {
	case 0:
		return 0
	case 1:
		return jsonCompareNumbers(a, b)
	case 2:
		return strings.Compare(stringSQL(a), stringSQL(b))
	case 3:
		am, bm := a.(map[string]any), b.(map[string]any)
		ak, bk := jsonCompareKeys(am), jsonCompareKeys(bm)
		for i := 0; i < len(ak) && i < len(bk); i++ {
			if c := strings.Compare(ak[i], bk[i]); c != 0 {
				return c
			}
			if c := jsonCompareValues(am[ak[i]], bm[bk[i]]); c != 0 {
				return c
			}
		}
		switch {
		case len(ak) < len(bk):
			return -1
		case len(ak) > len(bk):
			return 1
		}
		return 0
	case 4:
		aa, ba := a.([]any), b.([]any)
		n := len(aa)
		if len(ba) < n {
			n = len(ba)
		}
		for i := 0; i < n; i++ {
			if c := jsonCompareValues(aa[i], ba[i]); c != 0 {
				return c
			}
		}
		switch {
		case len(aa) < len(ba):
			return -1
		case len(aa) > len(ba):
			return 1
		}
		return 0
	case 5:
		ab, _ := a.(bool)
		bb, _ := b.(bool)
		switch {
		case ab == bb:
			return 0
		case !ab:
			return -1
		default:
			return 1
		}
	}
	return 0
}

func jsonCompareKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}

func jsonValuesEqual(a, b any) bool {
	return jsonCompareValues(a, b) == 0
}

func jsonValueToComparable(v any, isJSON bool) any {
	if v == nil {
		return nil
	}
	if isJSON {
		switch x := v.(type) {
		case string:
			if d, err := jsonParseText(x); err == nil {
				return d
			}
			return x
		case []byte:
			if d, err := jsonParseText(string(x)); err == nil {
				return d
			}
			return string(x)
		default:
			return v
		}
	}
	return jsonSQLValueToJSON(v, false)
}

func schemaOrderItemIsJSON(s *Schema, item query.OrderItem) bool {
	if s == nil {
		return false
	}
	name := item.Column
	if name == "" {
		if ref, ok := item.Expr.(*query.ColumnRef); ok {
			name = ref.Name
		}
	}
	if name != "" {
		if c := s.ColumnByName(name); c != nil {
			return c.Type.Kind == TypeJSON
		}
	}
	if e := item.Expr; e != nil {
		switch x := e.(type) {
		case *query.CastExpr:
			if x.Type != nil && strings.EqualFold(strings.TrimSpace(x.Type.Name), "JSON") {
				return true
			}
		case *query.FuncCall:
			switch strings.ToUpper(x.Name) {
			case "JSON_OBJECT", "JSON_ARRAY", "JSON_EXTRACT", "JSON_SET", "JSON_INSERT",
				"JSON_REPLACE", "JSON_REMOVE", "JSON_MERGE_PATCH", "JSON_MERGE_PRESERVE",
				"JSON_MERGE", "JSON_ARRAY_APPEND", "JSON_ARRAY_INSERT":
				return true
			}
		}
	}
	return false
}

// jsonCompareSQLValues compares a JSON expression value against another value
// using MySQL's JSON type precedence rules.
func jsonCompareSQLValues(lv, rv any, leftJSON, rightJSON bool) int {
	la := jsonValueToComparable(lv, leftJSON)
	rb := jsonValueToComparable(rv, rightJSON)
	return jsonCompareValues(la, rb)
}

func jsonTypeName(v any) string {
	switch v.(type) {
	case nil:
		return "NULL"
	case bool:
		return "BOOLEAN"
	case int64, int, int32, int16, int8:
		return "INTEGER"
	case uint64, uint32, uint16, uint8:
		return "UNSIGNED INTEGER"
	case float32, float64:
		return "DOUBLE"
	case jsonDecimal, Decimal:
		return "DECIMAL"
	case string:
		return "STRING"
	case []any:
		return "ARRAY"
	case map[string]any:
		return "OBJECT"
	}
	return "UNKNOWN"
}

// ---- JSON_SEARCH ----

func jsonPathKeySegment(key string) string {
	if key != "" {
		ok := true
		for i := 0; i < len(key); i++ {
			c := key[i]
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '$') {
				ok = false
				break
			}
		}
		if ok && !(key[0] >= '0' && key[0] <= '9') {
			return "." + key
		}
	}
	var b strings.Builder
	b.WriteString(`."`)
	for _, r := range key {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}

func jsonSearchWalk(v any, path string, pattern string, escape rune, all bool, out *[]string, stopped *bool) {
	if *stopped {
		return
	}
	switch x := v.(type) {
	case string:
		if likeMatchSQL(pattern, x, escape, false) {
			*out = append(*out, path)
			if !all {
				*stopped = true
			}
		}
	case []any:
		for i, e := range x {
			jsonSearchWalk(e, path+"["+strconv.Itoa(i)+"]", pattern, escape, all, out, stopped)
			if *stopped {
				return
			}
		}
	case map[string]any:
		for _, k := range jsonSortedKeys(x) {
			jsonSearchWalk(x[k], path+jsonPathKeySegment(k), pattern, escape, all, out, stopped)
			if *stopped {
				return
			}
		}
	}
}

func jsonSearchResult(args []any) (any, error) {
	if len(args) < 3 {
		return nil, nil
	}
	if args[0] == nil || args[1] == nil || args[2] == nil {
		return nil, nil
	}
	doc, err := parseJSONDocArg(stringSQL(args[0]), "json_search", 1)
	if err != nil {
		return nil, err
	}
	mode := strings.ToLower(stringSQL(args[1]))
	if mode != "one" && mode != "all" {
		return nil, &mysqlDiagnosticError{code: 3149, state: "22032", message: "The oneOrAll argument to json_search may take only these values: 'one' or 'all'."}
	}
	pattern := stringSQL(args[2])
	escape := '\\'
	if len(args) >= 4 && args[3] != nil {
		es := stringSQL(args[3])
		if es != "" {
			r := []rune(es)[0]
			escape = r
		} else {
			escape = 0
		}
	}
	root := doc
	rootPath := "$"
	if len(args) >= 5 && args[4] != nil {
		rootPath = stringSQL(args[4])
		steps, err := jsonParsePath(rootPath)
		if err != nil {
			return nil, err
		}
		vals := jsonApplyPath(doc, steps)
		if len(vals) == 0 {
			return nil, nil
		}
		root = vals[0]
	}
	var matches []string
	stopped := false
	jsonSearchWalk(root, rootPath, pattern, escape, mode == "all", &matches, &stopped)
	if len(matches) == 0 {
		return nil, nil
	}
	if mode == "one" {
		var b strings.Builder
		jsonWriteString(&b, matches[0])
		return b.String(), nil
	}
	arr := make([]any, len(matches))
	for i, m := range matches {
		arr[i] = m
	}
	return jsonMarshalMySQL(arr), nil
}

// ---- JSON_PRETTY ----

func jsonPrettyWrite(b *strings.Builder, v any, depth int) {
	indent := func(n int) {
		for i := 0; i < n; i++ {
			b.WriteString("  ")
		}
	}
	switch x := v.(type) {
	case []any:
		if len(x) == 0 {
			b.WriteString("[]")
			return
		}
		b.WriteString("[\n")
		for i, e := range x {
			if i > 0 {
				b.WriteString(",\n")
			}
			indent(depth + 1)
			jsonPrettyWrite(b, e, depth+1)
		}
		b.WriteByte('\n')
		indent(depth)
		b.WriteByte(']')
	case map[string]any:
		if len(x) == 0 {
			b.WriteString("{}")
			return
		}
		b.WriteString("{\n")
		keys := jsonSortedKeys(x)
		for i, k := range keys {
			if i > 0 {
				b.WriteString(",\n")
			}
			indent(depth + 1)
			jsonWriteString(b, k)
			b.WriteString(": ")
			jsonPrettyWrite(b, x[k], depth+1)
		}
		b.WriteByte('\n')
		indent(depth)
		b.WriteByte('}')
	default:
		jsonWriteMySQL(b, v)
	}
}

func jsonPrettySQL(doc string) (string, error) {
	v, err := parseJSONDocArg(doc, "json_pretty", 1)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	jsonPrettyWrite(&b, v, 0)
	return b.String(), nil
}

// ---- JSON_STORAGE_SIZE ----

func jsonStorageSizeSQL(doc string) (int64, error) {
	if _, err := parseJSONDocArg(doc, "json_storage_size", 1); err != nil {
		return 0, err
	}
	raw, err := jsonTextToMySQLBinary(doc)
	if err != nil {
		return 0, jsonTextError("json_storage_size", 1, doc)
	}
	return int64(len(raw)), nil
}

// ---- JSON Schema validation ----

func jsonSchemaTypeMatches(schemaType string, v any) bool {
	switch schemaType {
	case "null":
		return v == nil
	case "boolean":
		_, ok := v.(bool)
		return ok
	case "object":
		_, ok := v.(map[string]any)
		return ok
	case "array":
		_, ok := v.([]any)
		return ok
	case "string":
		_, ok := v.(string)
		return ok
	case "integer":
		switch x := v.(type) {
		case int64, int, int32, int16, int8, uint64, uint32, uint16, uint8:
			return true
		case float64:
			return math.Trunc(x) == x
		}
		return false
	case "number":
		return jsonNumericValue(v)
	}
	return false
}

type jsonSchemaFailure struct {
	Keyword   string
	SchemaLoc string
	DocLoc    string
	Detail    string
}

func jsonPtrEscape(seg string) string {
	seg = strings.ReplaceAll(seg, "~", "~0")
	seg = strings.ReplaceAll(seg, "/", "~1")
	return seg
}

func jsonSchemaLoc(base, seg string) string {
	if base == "" {
		base = "#"
	}
	if seg == "" {
		return base
	}
	if base == "#" {
		return "#/" + jsonPtrEscape(seg)
	}
	return base + "/" + jsonPtrEscape(seg)
}

func jsonValidateSchema(schema, v any, schemaLoc, docLoc string) *jsonSchemaFailure {
	sm, ok := schema.(map[string]any)
	if !ok {
		return nil
	}
	fail := func(keyword string) *jsonSchemaFailure {
		return &jsonSchemaFailure{Keyword: keyword, SchemaLoc: schemaLoc, DocLoc: docLoc}
	}
	// type
	if t, ok := sm["type"]; ok {
		matched := false
		switch tt := t.(type) {
		case string:
			matched = jsonSchemaTypeMatches(tt, v)
		case []any:
			for _, x := range tt {
				if s, ok := x.(string); ok && jsonSchemaTypeMatches(s, v) {
					matched = true
					break
				}
			}
		}
		if !matched {
			return fail("type")
		}
	}
	// enum / const
	if en, ok := sm["enum"]; ok {
		if arr, ok := en.([]any); ok {
			found := false
			for _, e := range arr {
				if jsonCompareValues(e, v) == 0 {
					found = true
					break
				}
			}
			if !found {
				return fail("enum")
			}
		}
	}
	if c, ok := sm["const"]; ok {
		if jsonCompareValues(c, v) != 0 {
			return fail("const")
		}
	}
	// arrays
	if arr, ok := v.([]any); ok {
		if items, ok := sm["items"]; ok {
			if itemsSchema, ok := items.(map[string]any); ok {
				itemSchemaLoc := jsonSchemaLoc(schemaLoc, "items")
				for i, it := range arr {
					dl := docLoc
					seg := strconv.Itoa(i)
					if dl == "#" {
						dl = "#/" + seg
					} else {
						dl = dl + "/" + seg
					}
					if f := jsonValidateSchema(itemsSchema, it, itemSchemaLoc, dl); f != nil {
						return f
					}
				}
			}
		}
		if minItems, ok := sm["minItems"].(float64); ok && float64(len(arr)) < minItems {
			return fail("minItems")
		}
		if maxItems, ok := sm["maxItems"].(float64); ok && float64(len(arr)) > maxItems {
			return fail("maxItems")
		}
		if uq, ok := sm["uniqueItems"].(bool); ok && uq {
			for i := 0; i < len(arr); i++ {
				for j := i + 1; j < len(arr); j++ {
					if jsonCompareValues(arr[i], arr[j]) == 0 {
						return fail("uniqueItems")
					}
				}
			}
		}
	}
	// strings
	if s, ok := v.(string); ok {
		if minLen, ok := sm["minLength"].(float64); ok && float64(utf8.RuneCountInString(s)) < minLen {
			return fail("minLength")
		}
		if maxLen, ok := sm["maxLength"].(float64); ok && float64(utf8.RuneCountInString(s)) > maxLen {
			return fail("maxLength")
		}
		if pat, ok := sm["pattern"].(string); ok {
			if re, err := regexp.Compile(pat); err == nil && !re.MatchString(s) {
				return fail("pattern")
			}
		}
	}
	// numbers
	if jsonNumericValue(v) {
		if minV, ok := sm["minimum"]; ok {
			if jsonCompareNumbers(v, minV) < 0 {
				return fail("minimum")
			}
		}
		if maxV, ok := sm["maximum"]; ok {
			if jsonCompareNumbers(v, maxV) > 0 {
				return fail("maximum")
			}
		}
		if minV, ok := sm["exclusiveMinimum"]; ok {
			if jsonCompareNumbers(v, minV) <= 0 {
				return fail("exclusiveMinimum")
			}
		}
		if maxV, ok := sm["exclusiveMaximum"]; ok {
			if jsonCompareNumbers(v, maxV) >= 0 {
				return fail("exclusiveMaximum")
			}
		}
	}
	// objects
	if obj, ok := v.(map[string]any); ok {
		if req, ok := sm["required"].([]any); ok {
			for _, r := range req {
				name, ok := r.(string)
				if !ok {
					continue
				}
				if _, exists := obj[name]; !exists {
					f := fail("required")
					_ = name
					return f
				}
			}
		}
		props, hasProps := sm["properties"].(map[string]any)
		if hasProps {
			propBase := jsonSchemaLoc(schemaLoc, "properties")
			for _, k := range jsonSortedKeys(obj) {
				if ps, ok := props[k].(map[string]any); ok {
					sl := jsonSchemaLoc(propBase, k)
					dl := docLoc
					if dl == "#" {
						dl = "#/" + jsonPtrEscape(k)
					} else {
						dl = dl + "/" + jsonPtrEscape(k)
					}
					if f := jsonValidateSchema(ps, obj[k], sl, dl); f != nil {
						return f
					}
				} else if ap, ok := sm["additionalProperties"].(bool); ok && !ap {
					f := fail("additionalProperties")
					if docLoc == "#" {
						f.DocLoc = "#/" + jsonPtrEscape(k)
					} else {
						f.DocLoc = docLoc + "/" + jsonPtrEscape(k)
					}
					return f
				}
			}
		}
		if ap, ok := sm["additionalProperties"].(bool); ok && !ap {
			for _, k := range jsonSortedKeys(obj) {
				if _, defined := props[k]; defined {
					continue
				}
				f := fail("additionalProperties")
				if docLoc == "#" {
					f.DocLoc = "#/" + jsonPtrEscape(k)
				} else {
					f.DocLoc = docLoc + "/" + jsonPtrEscape(k)
				}
				return f
			}
		}
	}
	// combinators
	if all, ok := sm["allOf"].([]any); ok {
		for i, sub := range all {
			if f := jsonValidateSchema(sub, v, jsonSchemaLoc(schemaLoc, "allOf/"+strconv.Itoa(i)), docLoc); f != nil {
				return f
			}
		}
	}
	if anyList, ok := sm["anyOf"].([]any); ok {
		matched := false
		for _, sub := range anyList {
			if jsonValidateSchema(sub, v, schemaLoc, docLoc) == nil {
				matched = true
				break
			}
		}
		if !matched {
			return fail("anyOf")
		}
	}
	if oneList, ok := sm["oneOf"].([]any); ok {
		count := 0
		for _, sub := range oneList {
			if jsonValidateSchema(sub, v, schemaLoc, docLoc) == nil {
				count++
			}
		}
		if count != 1 {
			return fail("oneOf")
		}
	}
	if notSchema, ok := sm["not"].(map[string]any); ok {
		if jsonValidateSchema(notSchema, v, jsonSchemaLoc(schemaLoc, "not"), docLoc) == nil {
			return fail("not")
		}
	}
	return nil
}

func jsonSchemaValidateReport(schemaDoc, instanceDoc string) (bool, string, error) {
	schema, err := parseJSONDocArg(schemaDoc, "json_schema_valid", 1)
	if err != nil {
		return false, "", err
	}
	instance, err := parseJSONDocArg(instanceDoc, "json_schema_valid", 2)
	if err != nil {
		return false, "", err
	}
	f := jsonValidateSchema(schema, instance, "#", "#")
	if f == nil {
		return true, "", nil
	}
	reason := fmt.Sprintf("The JSON document location '%s' failed requirement '%s' at JSON Schema location '%s'", f.DocLoc, f.Keyword, f.SchemaLoc)
	report := map[string]any{
		"valid":                 false,
		"reason":                reason,
		"schema-location":       f.SchemaLoc,
		"document-location":     f.DocLoc,
		"schema-failed-keyword": f.Keyword,
	}
	return false, jsonMarshalMySQL(report), nil
}

// used by JSON scalar helpers to parse doc args that may be JSON column values
func jsonDocumentText(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return stringSQL(v)
}
