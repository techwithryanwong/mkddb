package mkddb

import (
	"encoding/json"
	"fmt"
	"math"
	"math/bits"
	"runtime"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb/query"
)

// sqlInterval is an internal marker for INTERVAL n UNIT expressions.
type sqlInterval struct {
	n    int64
	unit string
}

// funcIsAggregate reports whether a function name is an aggregate (without OVER).
func funcIsAggregate(name string) bool {
	switch strings.ToUpper(name) {
	case "COUNT", "SUM", "AVG", "MIN", "MAX", "GROUP_CONCAT",
		"STD", "STDDEV", "STDDEV_POP", "STDDEV_SAMP", "VARIANCE", "VAR_POP", "VAR_SAMP",
		"BIT_AND", "BIT_OR", "BIT_XOR", "JSON_ARRAYAGG", "JSON_OBJECTAGG", "ANY_VALUE":
		return true
	}
	if _, ok := udfAggregateNames.Load(strings.ToLower(strings.TrimSpace(name))); ok {
		return true
	}
	return false
}

// exprHasAggregate reports whether e contains an aggregate call belonging to the
// current query level (skipping window functions and subqueries).
func exprHasAggregate(e query.Expr) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *query.UnaryExpr:
		return exprHasAggregate(x.X)
	case *query.BinaryExpr:
		return exprHasAggregate(x.Left) || exprHasAggregate(x.Right)
	case *query.BetweenExpr:
		return exprHasAggregate(x.X) || exprHasAggregate(x.Low) || exprHasAggregate(x.High)
	case *query.InExpr:
		if exprHasAggregate(x.X) {
			return true
		}
		for _, it := range x.List {
			if exprHasAggregate(it) {
				return true
			}
		}
		return false
	case *query.IsNullExpr:
		return exprHasAggregate(x.X)
	case *query.LikeExpr:
		return exprHasAggregate(x.X) || exprHasAggregate(x.Pattern)
	case *query.CaseExpr:
		if exprHasAggregate(x.Operand) || exprHasAggregate(x.Else) {
			return true
		}
		for _, w := range x.Whens {
			if exprHasAggregate(w.Cond) || exprHasAggregate(w.Value) {
				return true
			}
		}
		return false
	case *query.CastExpr:
		return exprHasAggregate(x.X)
	case *query.CollateExpr:
		return exprHasAggregate(x.X)
	case *query.ExtractExpr:
		return exprHasAggregate(x.X)
	case *query.TrimExpr:
		return exprHasAggregate(x.X) || exprHasAggregate(x.Rem)
	case *query.PositionExpr:
		return exprHasAggregate(x.Substr) || exprHasAggregate(x.Str)
	case *query.MatchExpr:
		return exprHasAggregate(x.Against)
	case *query.FuncCall:
		if x.Over != nil {
			// Window calls are computed separately; their arguments may contain
			// aggregates (handled by grouping detection elsewhere).
			for _, a := range x.Args {
				if exprHasAggregate(a) {
					return true
				}
			}
			return false
		}
		if funcIsAggregate(x.Name) {
			return true
		}
		for _, a := range x.Args {
			if exprHasAggregate(a) {
				return true
			}
		}
		return false
	}
	return false
}

func collectWindowFuncs(e query.Expr, out *[]*query.FuncCall) {
	if e == nil {
		return
	}
	switch x := e.(type) {
	case *query.UnaryExpr:
		collectWindowFuncs(x.X, out)
	case *query.BinaryExpr:
		collectWindowFuncs(x.Left, out)
		collectWindowFuncs(x.Right, out)
	case *query.BetweenExpr:
		collectWindowFuncs(x.X, out)
		collectWindowFuncs(x.Low, out)
		collectWindowFuncs(x.High, out)
	case *query.InExpr:
		collectWindowFuncs(x.X, out)
		for _, it := range x.List {
			collectWindowFuncs(it, out)
		}
	case *query.IsNullExpr:
		collectWindowFuncs(x.X, out)
	case *query.LikeExpr:
		collectWindowFuncs(x.X, out)
		collectWindowFuncs(x.Pattern, out)
	case *query.CaseExpr:
		collectWindowFuncs(x.Operand, out)
		for _, w := range x.Whens {
			collectWindowFuncs(w.Cond, out)
			collectWindowFuncs(w.Value, out)
		}
		collectWindowFuncs(x.Else, out)
	case *query.CastExpr:
		collectWindowFuncs(x.X, out)
	case *query.CollateExpr:
		collectWindowFuncs(x.X, out)
	case *query.ExtractExpr:
		collectWindowFuncs(x.X, out)
	case *query.TrimExpr:
		collectWindowFuncs(x.X, out)
		collectWindowFuncs(x.Rem, out)
	case *query.PositionExpr:
		collectWindowFuncs(x.Substr, out)
		collectWindowFuncs(x.Str, out)
	case *query.FuncCall:
		if x.Over != nil {
			*out = append(*out, x)
		}
		for _, a := range x.Args {
			collectWindowFuncs(a, out)
		}
	}
}

func intSQL(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int64:
		return x, true
	case int32:
		return int64(x), true
	case int16:
		return int64(x), true
	case int8:
		return int64(x), true
	case uint64:
		if x <= math.MaxInt64 {
			return int64(x), true
		}
		return math.MaxInt64, true
	case uint32:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint8:
		return int64(x), true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	case Decimal:
		return int64(x.Float64()), true
	case float64:
		return int64(x), true
	case float32:
		return int64(x), true
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return 0, true
		}
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return n, true
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return int64(f), true
		}
		return 0, false
	case []byte:
		u := binaryBytesUint64(x)
		if u > math.MaxInt64 {
			return math.MaxInt64, true
		}
		return int64(u), true
	}
	return 0, false
}

// binaryBytesUint64 interprets a binary string as MySQL does in numeric
// context: its bytes are an unsigned big-endian integer, saturating at
// math.MaxUint64.
func binaryBytesUint64(b []byte) uint64 {
	var v uint64
	for _, c := range b {
		if v > (^uint64(0)-uint64(c))/256 {
			return ^uint64(0)
		}
		v = v*256 + uint64(c)
	}
	return v
}

func floatSQL(v any) (float64, bool) {
	switch x := v.(type) {
	case Decimal:
		return x.Float64(), true
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int64:
		return float64(x), true
	case int:
		return float64(x), true
	case int32:
		return float64(x), true
	case uint64:
		return float64(x), true
	case uint:
		return float64(x), true
	case uint32:
		return float64(x), true
	case uint16:
		return float64(x), true
	case uint8:
		return float64(x), true
	case int16:
		return float64(x), true
	case int8:
		return float64(x), true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return 0, true
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			// MySQL coerces leading numeric prefixes; keep it conservative.
			return 0, false
		}
		return f, true
	case []byte:
		return float64(binaryBytesUint64(x)), true
	}
	return 0, false
}

func stringSQL(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	case bool:
		if x {
			return "1"
		}
		return "0"
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.FormatInt(int64(x), 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case Decimal:
		return x.String()
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case float32:
		return strconv.FormatFloat(float64(x), 'g', -1, 32)
	case time.Time:
		if x.Hour() == 0 && x.Minute() == 0 && x.Second() == 0 && x.Nanosecond() == 0 {
			return x.Format("2006-01-02")
		}
		return x.Format("2006-01-02 15:04:05")
	default:
		return fmt.Sprint(v)
	}
}

func byteSQL(v any) []byte {
	switch x := v.(type) {
	case nil:
		return nil
	case []byte:
		return x
	case string:
		return []byte(x)
	default:
		return []byte(stringSQL(v))
	}
}

func truthinessSQL(v any) (bool, bool, error) {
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
	case int32:
		return x != 0, true, nil
	case uint64:
		return x != 0, true, nil
	case Decimal:
		return x.Scaled != 0, true, nil
	case float64:
		return x != 0, true, nil
	case float32:
		return x != 0, true, nil
	case string:
		if x == "" {
			return false, true, nil
		}
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		if err != nil {
			return false, true, nil
		}
		return f != 0, true, nil
	case []byte:
		return binaryBytesUint64(x) != 0, true, nil
	default:
		return false, false, fmt.Errorf("value %T is not boolean-compatible", v)
	}
}

func truthySQL(v any) (bool, error) {
	t, known, err := truthinessSQL(v)
	if err != nil {
		return false, err
	}
	return known && t, nil
}

func isNumericValue(v any) bool {
	switch v.(type) {
	case int, int64, int32, int16, int8, uint64, uint32, uint16, uint8, float64, float32, Decimal, bool:
		return true
	}
	return false
}

// compareSQL implements MySQL-ish three-valued comparison with the default
// case-insensitive utf8mb4_general_ci collation.
func compareSQL(a, b any) (cmp int, hasNull bool, err error) {
	return compareSQLWithCollation(a, b, "utf8mb4_general_ci")
}

// compareSQLWithCollation compares values under a specific MySQL collation.
func compareSQLWithCollation(a, b any, coll string) (cmp int, hasNull bool, err error) {
	if a == nil || b == nil {
		return 0, true, nil
	}
	if _, ok := a.(partitionMaxValueType); ok {
		if _, ok2 := b.(partitionMaxValueType); ok2 {
			return 0, false, nil
		}
		return 1, false, nil
	}
	if _, ok := b.(partitionMaxValueType); ok {
		return -1, false, nil
	}
	if ta, ok := a.([]any); ok {
		if tb, ok := b.([]any); ok {
			if len(ta) != len(tb) {
				if len(ta) < len(tb) {
					return -1, false, nil
				}
				return 1, false, nil
			}
			for i := range ta {
				c, n, err := compareSQLWithCollation(ta[i], tb[i], coll)
				if err != nil {
					return 0, false, err
				}
				if n {
					return 0, true, nil
				}
				if c != 0 {
					return c, false, nil
				}
			}
			return 0, false, nil
		}
	}
	if da, aok := a.(Decimal); aok {
		if db, bok := b.(Decimal); bok {
			return compareDecimals(da, db), false, nil
		}
		if db, bok := decimalFromAny(b); bok {
			return compareDecimals(da, db), false, nil
		}
	} else if db, bok := b.(Decimal); bok {
		if da, aok := decimalFromAny(a); aok {
			return compareDecimals(da, db), false, nil
		}
	}
	if ia, ib, _, _, bothInt, ok := numericBoth(a, b); ok && bothInt {
		switch {
		case ia < ib:
			return -1, false, nil
		case ia > ib:
			return 1, false, nil
		default:
			return 0, false, nil
		}
	}
	if isNumericValue(a) && isNumericValue(b) {
		fa, _ := floatSQL(a)
		fb, _ := floatSQL(b)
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
	if isNumericValue(a) && !isNumericValue(b) {
		if fb, ok := floatSQL(b); ok {
			fa, _ := floatSQL(a)
			switch {
			case fa < fb:
				return -1, false, nil
			case fa > fb:
				return 1, false, nil
			default:
				return 0, false, nil
			}
		}
	}
	if !isNumericValue(a) && isNumericValue(b) {
		if fa, ok := floatSQL(a); ok {
			fb, _ := floatSQL(b)
			switch {
			case fa < fb:
				return -1, false, nil
			case fa > fb:
				return 1, false, nil
			default:
				return 0, false, nil
			}
		}
	}
	sa, aStr := a.(string)
	sb, bStr := b.(string)
	if aStr && bStr {
		return compareStringsCollated(sa, sb, coll), false, nil
	}
	ba, aBin := a.([]byte)
	bb, bBin := b.([]byte)
	if aBin && bBin {
		return compareBytesCollated(ba, bb, coll), false, nil
	}
	if aBin && bStr {
		return compareBytesCollated(ba, []byte(sb), coll), false, nil
	}
	if aStr && bBin {
		return compareBytesCollated([]byte(sa), bb, coll), false, nil
	}
	return strings.Compare(stringSQL(a), stringSQL(b)), false, nil
}

func tupleOf(v any) ([]any, bool) {
	t, ok := v.([]any)
	return t, ok
}

// exprHasCollationOverride reports whether an expression forces a collation
// via COLLATE or the BINARY operator.
func exprHasCollationOverride(e query.Expr) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *query.CollateExpr:
		return true
	case *query.UnaryExpr:
		if strings.EqualFold(x.Op, "BINARY") {
			return true
		}
		return exprHasCollationOverride(x.X)
	case *query.BinaryExpr:
		return exprHasCollationOverride(x.Left) || exprHasCollationOverride(x.Right)
	case *query.BetweenExpr:
		return exprHasCollationOverride(x.X) || exprHasCollationOverride(x.Low) || exprHasCollationOverride(x.High)
	case *query.InExpr:
		if exprHasCollationOverride(x.X) {
			return true
		}
		for _, it := range x.List {
			if exprHasCollationOverride(it) {
				return true
			}
		}
		return false
	case *query.IsNullExpr:
		return exprHasCollationOverride(x.X)
	case *query.LikeExpr:
		return exprHasCollationOverride(x.X) || exprHasCollationOverride(x.Pattern)
	case *query.CaseExpr:
		if exprHasCollationOverride(x.Operand) || exprHasCollationOverride(x.Else) {
			return true
		}
		for _, w := range x.Whens {
			if exprHasCollationOverride(w.Cond) || exprHasCollationOverride(w.Value) {
				return true
			}
		}
		return false
	case *query.CastExpr:
		return exprHasCollationOverride(x.X)
	case *query.FuncCall:
		for _, a := range x.Args {
			if exprHasCollationOverride(a) {
				return true
			}
		}
		return false
	case *query.TupleExpr:
		for _, v := range x.Values {
			if exprHasCollationOverride(v) {
				return true
			}
		}
		return false
	case *query.RowExpr:
		for _, v := range x.Values {
			if exprHasCollationOverride(v) {
				return true
			}
		}
		return false
	case *query.TrimExpr:
		return exprHasCollationOverride(x.X) || exprHasCollationOverride(x.Rem)
	case *query.PositionExpr:
		return exprHasCollationOverride(x.Substr) || exprHasCollationOverride(x.Str)
	case *query.ExtractExpr:
		return exprHasCollationOverride(x.X)
	case *query.IntervalExpr:
		return exprHasCollationOverride(x.Value)
	}
	return false
}

func selectHasCollationOverride(sel *query.Select) bool {
	if sel == nil {
		return false
	}
	for _, it := range sel.Items {
		if exprHasCollationOverride(it.Expr) {
			return true
		}
	}
	if exprHasCollationOverride(sel.Where) || exprHasCollationOverride(sel.Having) {
		return true
	}
	for _, g := range sel.GroupBy {
		if exprHasCollationOverride(g.Expr) {
			return true
		}
	}
	for _, o := range sel.OrderBy {
		if exprHasCollationOverride(o.Expr) {
			return true
		}
	}
	for _, wd := range sel.Window {
		if wd.Spec != nil {
			for _, e := range wd.Spec.PartitionBy {
				if exprHasCollationOverride(e) {
					return true
				}
			}
			for _, o := range wd.Spec.OrderBy {
				if exprHasCollationOverride(o.Expr) {
					return true
				}
			}
		}
	}
	for _, it := range sel.Items {
		if exprHasCollationOverride(it.Expr) {
			return true
		}
	}
	return false
}

func (db *DB) tableHasNonDefaultCollation(name string) bool {
	if db == nil {
		return false
	}
	name = strings.ToLower(strings.TrimSpace(name))
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		name = name[i+1:]
	}
	// Callers of query evaluation/create already hold db.mu (read or write);
	// avoid re-locking here.
	var s *Schema
	if db.cat != nil {
		s = db.cat.Tables[name]
	}
	if s == nil && db.tables != nil {
		if tbl := db.tables[name]; tbl != nil {
			s = tbl.Schema
		}
	}
	if s == nil {
		return false
	}
	for _, c := range s.Columns {
		if c.Type.Kind == TypeChar || c.Type.Kind == TypeVarchar || c.Type.Kind == TypeBinary || c.Type.Kind == TypeVarBinary {
			if c.Collation != "" && c.Collation != "utf8mb4_general_ci" {
				return true
			}
		}
	}
	return false
}

func (db *DB) selectNeedsGeneralCollation(sel *query.Select) bool {
	if selectHasCollationOverride(sel) {
		return true
	}
	if sel == nil || db == nil {
		return false
	}
	var checkTbl func(te query.TableExpr) bool
	checkTbl = func(te query.TableExpr) bool {
		switch x := te.(type) {
		case *query.TableName:
			return db.tableHasNonDefaultCollation(x.Name)
		case *query.JoinedTable:
			return checkTbl(x.Left) || checkTbl(x.Right)
		case *query.DerivedTable:
			return x.Query != nil && db.selectNeedsGeneralCollation(x.Query)
		}
		return false
	}
	if sel.From != nil && checkTbl(sel.From) {
		return true
	}
	if sel.Table != "" && db.tableHasNonDefaultCollation(sel.Table) {
		return true
	}
	return false
}

// valuesEqualKey is the default utf8mb4_general_ci canonical value key.
func valuesEqualKey(vals []any) string {
	return valuesEqualKeyCollated(vals, nil)
}

func colKeyWriteInt(b *strings.Builder, x int64) {
	var tmp [24]byte
	b.Write(strconv.AppendInt(tmp[:0], x, 10))
	b.WriteByte('|')
}

func colKeyWriteFloat(b *strings.Builder, x float64) {
	var tmp [32]byte
	b.Write(strconv.AppendFloat(tmp[:0], x, 'g', -1, 64))
	b.WriteByte('|')
}

// collation.asciiWeightCache caches the serialized primary weight sequence for
// ASCII bytes under legacy collations, avoiding per-call weight slice
// allocations for the overwhelmingly common ASCII string keys.
func writeScalarKey(b *strings.Builder, v any) {
	switch sv := v.(type) {
	case int64:
		b.WriteByte('I')
		colKeyWriteInt(b, sv)
	case int:
		b.WriteByte('I')
		colKeyWriteInt(b, int64(sv))
	case float64:
		b.WriteByte('F')
		colKeyWriteFloat(b, sv)
	default:
		b.WriteString(valueKeyScalar(v))
	}
}

// valuesEqualKeyCollated builds a canonical grouping/distinct key where each
// value uses its column's collation when it is a string.
func valuesEqualKeyCollated(vals []any, colls []string) string {
	var b strings.Builder
	for i, v := range vals {
		coll := ""
		if i < len(colls) {
			coll = colls[i]
		}
		switch x := v.(type) {
		case nil:
			b.WriteString("N\x00")
		case string:
			collFor := coll
			if collFor == "" {
				collFor = "utf8mb4_general_ci"
			}
			if appendCollationWeightKey(&b, x, collFor) {
				break
			}
			norm := x
			if coll != "" {
				if !isNoPadCollation(coll) {
					norm = strings.TrimRight(norm, " ")
				}
				norm = foldForCollation(norm, coll)
			} else {
				norm = strings.ToLower(norm)
			}
			b.WriteString("S")
			b.WriteString(strconv.Itoa(len(norm)))
			b.WriteByte(':')
			b.WriteString(norm)
			b.WriteByte('|')
		case []byte:
			b.WriteString("B")
			b.WriteString(strconv.Itoa(len(x)))
			b.WriteByte(':')
			b.Write(x)
			b.WriteByte('|')
		default:
			writeScalarKey(&b, v)
		}
	}
	return b.String()
}

func valueKeyScalar(v any) string {
	switch x := v.(type) {
	case int64:
		return "I" + strconv.FormatInt(x, 10) + "|"
	case int:
		return "I" + strconv.FormatInt(int64(x), 10) + "|"
	case float64:
		return "F" + strconv.FormatFloat(x, 'g', -1, 64) + "|"
	case bool:
		if x {
			return "T|"
		}
		return "F|"
	case time.Time:
		return "D" + x.Format(time.RFC3339Nano) + "|"
	default:
		return fmt.Sprintf("%T:%v|", x, x)
	}
}

type likePatternKind uint8

const (
	likeKindDP likePatternKind = iota
	likeKindAny
	likeKindExact
	likeKindPrefix
	likeKindSuffix
	likeKindContains
)

// likePattern is a LIKE pattern pre-folded and classified once (for example
// when compiled into the expression VM) so matching a row never re-lowercases
// the pattern or allocates DP memo maps for literal-substring shapes.
type likePattern struct {
	pattern         string
	literal         string
	escape          rune
	caseInsensitive bool
	kind            likePatternKind
}

func compileLikePattern(pattern string, escape rune, caseInsensitive bool) likePattern {
	lp := likePattern{escape: escape, caseInsensitive: caseInsensitive}
	if caseInsensitive {
		pattern = strings.ToLower(pattern)
	}
	lp.pattern = pattern
	// Escapes and single-character wildcards need the general DP matcher.
	if strings.ContainsRune(pattern, '_') {
		return lp
	}
	if escape != 0 && strings.ContainsRune(pattern, escape) {
		return lp
	}
	if !strings.ContainsRune(pattern, '%') {
		lp.kind = likeKindExact
		lp.literal = pattern
		return lp
	}
	allPercent := true
	for i := 0; i < len(pattern); i++ {
		if pattern[i] != '%' {
			allPercent = false
			break
		}
	}
	if allPercent {
		lp.kind = likeKindAny
		return lp
	}
	starts := pattern[0] == '%'
	ends := pattern[len(pattern)-1] == '%'
	inner := pattern
	if starts {
		inner = inner[1:]
	}
	if ends {
		inner = inner[:len(inner)-1]
	}
	if strings.ContainsRune(inner, '%') {
		return lp
	}
	switch {
	case starts && ends:
		lp.kind = likeKindContains
		lp.literal = inner
	case ends:
		lp.kind = likeKindPrefix
		lp.literal = inner
	case starts:
		lp.kind = likeKindSuffix
		lp.literal = inner
	}
	return lp
}

func (lp *likePattern) match(s string) bool {
	switch lp.kind {
	case likeKindAny:
		return true
	}
	// For ASCII-only patterns and values, case folding is a byte operation, so
	// avoid allocating a lowercased copy of every candidate string.
	if lp.caseInsensitive && isASCIIString(lp.literal) && isASCIIString(s) {
		switch lp.kind {
		case likeKindExact:
			return asciiFoldEqual(s, lp.literal)
		case likeKindPrefix:
			return len(s) >= len(lp.literal) && asciiFoldEqual(s[:len(lp.literal)], lp.literal)
		case likeKindSuffix:
			return len(s) >= len(lp.literal) && asciiFoldEqual(s[len(s)-len(lp.literal):], lp.literal)
		case likeKindContains:
			return asciiFoldIndex(s, lp.literal) >= 0
		}
	}
	if lp.caseInsensitive {
		s = strings.ToLower(s)
	}
	switch lp.kind {
	case likeKindExact:
		return s == lp.literal
	case likeKindPrefix:
		return strings.HasPrefix(s, lp.literal)
	case likeKindSuffix:
		return strings.HasSuffix(s, lp.literal)
	case likeKindContains:
		return strings.Contains(s, lp.literal)
	}
	return likeMatchDP(lp.pattern, s, lp.escape)
}

func isASCIIString(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func asciiFoldByte(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + ('a' - 'A')
	}
	return c
}

func asciiFoldEqual(s, lower string) bool {
	if len(s) != len(lower) {
		return false
	}
	for i := 0; i < len(s); i++ {
		if asciiFoldByte(s[i]) != lower[i] {
			return false
		}
	}
	return true
}

func asciiFoldIndex(s, lower string) int {
	if len(lower) == 0 {
		return 0
	}
	last := len(s) - len(lower)
	for i := 0; i <= last; i++ {
		j := 0
		for ; j < len(lower); j++ {
			if asciiFoldByte(s[i+j]) != lower[j] {
				break
			}
		}
		if j == len(lower) {
			return i
		}
	}
	return -1
}

// likeMatchDP is the general memoized rune matcher for patterns with multiple
// wildcards, escapes, or `_`; both inputs are already case-folded.
func likeMatchDP(pattern, s string, escape rune) bool {
	pr := []rune(pattern)
	sr := []rune(s)
	type state struct{ pi, si int }
	memo := map[state]bool{}
	seen := map[state]bool{}
	var match func(pi, si int) bool
	match = func(pi, si int) bool {
		st := state{pi, si}
		if seen[st] {
			return memo[st]
		}
		seen[st] = true
		var res bool
		switch {
		case pi == len(pr):
			res = si == len(sr)
		case pr[pi] == escape && pi+1 < len(pr):
			res = si < len(sr) && sr[si] == pr[pi+1] && match(pi+2, si+1)
		case pr[pi] == '%' && (pi == 0 || pr[pi-1] != escape):
			res = match(pi+1, si) || (si < len(sr) && match(pi, si+1))
		case pr[pi] == '_' && (pi == 0 || pr[pi-1] != escape):
			res = si < len(sr) && match(pi+1, si+1)
		default:
			res = si < len(sr) && pr[pi] == sr[si] && match(pi+1, si+1)
		}
		memo[st] = res
		return res
	}
	return match(0, 0)
}

func likeMatchSQL(pattern, s string, escape rune, caseInsensitive bool) bool {
	res := likeMatchSQLCore(pattern, escape, caseInsensitive, s)
	noteLikeMatch()
	return res
}

// likeMatchSQLCore is the uninstrumented LIKE matcher used by admin SHOW ...
// LIKE filtering so profiler STATUS queries never pollute like_match_ns.
func likeMatchSQLCore(pattern string, escape rune, caseInsensitive bool, s string) bool {
	lp := compileLikePattern(pattern, escape, caseInsensitive)
	return lp.match(s)
}

func soundex(s string) string {
	code := func(c byte) byte {
		switch c {
		case 'B', 'F', 'P', 'V':
			return '1'
		case 'C', 'G', 'J', 'K', 'Q', 'S', 'X', 'Z':
			return '2'
		case 'D', 'T':
			return '3'
		case 'L':
			return '4'
		case 'M', 'N':
			return '5'
		case 'R':
			return '6'
		}
		return 0
	}
	up := strings.ToUpper(strings.TrimSpace(s))
	var digits []byte
	var first byte
	last := byte(0)
	for i := 0; i < len(up); i++ {
		c := up[i]
		if c < 'A' || c > 'Z' {
			continue
		}
		if first == 0 {
			first = c
			last = code(c)
			continue
		}
		d := code(c)
		if d != 0 && d != last {
			digits = append(digits, d)
		}
		if c != 'H' && c != 'W' {
			last = d
		}
	}
	out := string(first)
	if out == "" {
		return "0000"
	}
	out += string(digits)
	for len(out) < 4 {
		out += "0"
	}
	return out[:4]
}

// evalE evaluates one query.Expr in the given context.
func evalE(ctx *evalCtx, e query.Expr) (any, error) {
	if e == nil {
		return nil, nil
	}
	switch x := e.(type) {
	case *query.Literal:
		return x.Value, nil
	case *query.Placeholder:
		if x.Index < 0 || x.Index >= len(ctx.params) {
			return nil, fmt.Errorf("missing bind parameter %d (have %d)", x.Index+1, len(ctx.params))
		}
		return ctx.params[x.Index], nil
	case *query.ColumnRef:
		return ctx.resolveColumn(x)
	case *query.VariableExpr:
		switch x.Kind {
		case "system":
			if ctx.db != nil {
				name := strings.ToLower(x.Name)
				rawScopeName := strings.TrimSpace(name)
				for _, pf := range []string{"global.", "persist.", "persist_only."} {
					if strings.HasPrefix(rawScopeName, pf) && strings.TrimPrefix(rawScopeName, pf) == "resultset_metadata" {
						return nil, &mysqlDiagnosticError{code: 1238, state: "HY000", message: "Variable 'resultset_metadata' is a SESSION variable"}
					}
				}
				for _, pf := range []string{"session.", "global.", "local."} {
					if strings.HasPrefix(name, pf) {
						name = name[len(pf):]
						break
					}
				}
				if strings.HasPrefix(name, "group_replication_") {
					if v, ok := ctx.db.GroupVariable(name); ok {
						return v, nil
					}
				}
				if v, ok := ctx.db.serverVarValue(name); ok {
					return v, nil
				}
				switch name {
				case "sql_mode":
					return ctx.db.SQLMode(), nil
				case "resultset_metadata":
					if v, ok := ctx.db.sessionVars["resultset_metadata"]; ok && v != "" {
						return v, nil
					}
					return "FULL", nil
				case "collation_connection", "collation_database", "collation_server":
					if v, ok := ctx.db.sessionVars[name]; ok && v != "" {
						return v, nil
					}
					return ctx.db.Collation(), nil
				case "character_set_client", "character_set_connection", "character_set_results", "character_set_database", "character_set_server":
					if v, ok := ctx.db.sessionVars[name]; ok && v != "" {
						return v, nil
					}
					return charsetOfCollation(ctx.db.Collation()), nil
				case "warning_count":
					return ctx.db.warningCount(), nil
				case "error_count":
					return ctx.db.errorCount(), nil
				case "last_insert_id", "identity":
					return ctx.db.lastInsertID, nil
				case "row_count":
					return ctx.db.lastAffected, nil
				default:
					if v, ok := ctx.db.sessionVars[name]; ok && v != "" {
						if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
							return n, nil
						}
						switch strings.ToUpper(v) {
						case "ON", "TRUE":
							return int64(1), nil
						case "OFF", "FALSE":
							return int64(0), nil
						}
						return v, nil
					}
				}
			}
			return systemVarValueSQL(x.Name), nil
		case "user":
			if ctx.userVars != nil {
				return ctx.userVars[strings.ToLower(x.Name)], nil
			}
			return nil, nil
		case "bind":
			if ctx.bindVars != nil {
				v, ok := ctx.bindVars[strings.ToLower(x.Name)]
				if ok {
					return v, nil
				}
			}
			return nil, nil
		}
		return nil, fmt.Errorf("unsupported variable kind %q", x.Kind)
	case *query.DefaultExpr:
		if ctx.defaultLookup != nil {
			return ctx.defaultLookup(x.Column)
		}
		return nil, fmt.Errorf("DEFAULT is not available in this context")
	case *query.UnaryExpr:
		v, err := evalE(ctx, x.X)
		if err != nil {
			return nil, err
		}
		switch x.Op {
		case "-":
			if v == nil {
				return nil, nil
			}
			if f, ok := floatSQL(v); ok {
				if isIntValue(v) {
					n, _ := intSQL(v)
					return -n, nil
				}
				return -f, nil
			}
			return 0, nil
		case "+":
			return v, nil
		case "~":
			if v == nil {
				return nil, nil
			}
			n, _ := intSQL(v)
			return ^n, nil
		case "!":
			t, known, err := truthinessSQL(v)
			if err != nil {
				return nil, err
			}
			if !known {
				return nil, nil
			}
			return !t, nil
		case "NOT":
			t, known, err := truthinessSQL(v)
			if err != nil {
				return nil, err
			}
			if !known {
				return nil, nil
			}
			return !t, nil
		case "BINARY":
			return byteSQL(v), nil
		}
		return nil, fmt.Errorf("unknown unary operator %q", x.Op)
	case *query.BinaryExpr:
		return evalBinaryE(ctx, x)
	case *query.BetweenExpr:
		xv, err := evalE(ctx, x.X)
		if err != nil {
			return nil, err
		}
		lo, err := evalE(ctx, x.Low)
		if err != nil {
			return nil, err
		}
		hi, err := evalE(ctx, x.High)
		if err != nil {
			return nil, err
		}
		xv, lo = coerceDatePair(ctx, x.X, xv, x.Low, lo)
		xv, hi = coerceDatePair(ctx, x.X, xv, x.High, hi)
		xv, lo = ctx.coerceEnumComparePair(x.X, xv, x.Low, lo)
		xv, hi = ctx.coerceEnumComparePair(x.X, xv, x.High, hi)
		coll, cerr := ctx.collationFor(x.X, x.Low, x.High)
		if cerr != nil {
			return nil, cerr
		}
		var c1, c2 int
		var n1, n2 bool
		if ctx.exprIsJSON(x.X) || ctx.exprIsJSON(x.Low) || ctx.exprIsJSON(x.High) {
			if xv == nil || lo == nil || hi == nil {
				return nil, nil
			}
			c1 = jsonCompareSQLValues(xv, lo, ctx.exprIsJSON(x.X), ctx.exprIsJSON(x.Low))
			c2 = jsonCompareSQLValues(xv, hi, ctx.exprIsJSON(x.X), ctx.exprIsJSON(x.High))
		} else {
			c1, n1, err = compareSQLWithCollation(xv, lo, coll)
			if err != nil {
				return nil, err
			}
			c2, n2, err = compareSQLWithCollation(xv, hi, coll)
			if err != nil {
				return nil, err
			}
		}
		if n1 || n2 {
			if x.Not {
				return nil, nil
			}
			return nil, nil
		}
		res := c1 >= 0 && c2 <= 0
		if x.Not {
			return !res, nil
		}
		return res, nil
	case *query.InExpr:
		return evalInE(ctx, x)
	case *query.IsNullExpr:
		xv, err := evalE(ctx, x.X)
		if err != nil {
			return nil, err
		}
		var res bool
		switch strings.ToUpper(x.What) {
		case "", "NULL", "UNKNOWN":
			res = xv == nil
		case "TRUE":
			t, known, err := truthinessSQL(xv)
			if err != nil {
				return nil, err
			}
			res = known && t
		case "FALSE":
			t, known, err := truthinessSQL(xv)
			if err != nil {
				return nil, err
			}
			res = known && !t
		default:
			res = xv == nil
		}
		if x.Not {
			res = !res
		}
		return res, nil
	case *query.LikeExpr:
		xv, err := evalE(ctx, x.X)
		if err != nil {
			return nil, err
		}
		pv, err := evalE(ctx, x.Pattern)
		if err != nil {
			return nil, err
		}
		if xv == nil || pv == nil {
			return nil, nil
		}
		var res bool
		switch strings.ToUpper(x.Op) {
		case "REGEXP":
			coll, cerr := ctx.collationFor(x.X, x.Pattern)
			if cerr != nil {
				return nil, cerr
			}
			v, rerr := sqlRegexpLike(stringSQL(xv), stringSQL(pv), "", coll, regexpValueBinary(xv) || regexpValueBinary(pv))
			if rerr != nil {
				return nil, rerr
			}
			b, _ := v.(bool)
			res = b
		case "SOUNDS LIKE":
			res = soundex(stringSQL(xv)) == soundex(stringSQL(pv))
		default:
			esc := '\\'
			if x.Escape != nil {
				ev, err := evalE(ctx, x.Escape)
				if err != nil {
					return nil, err
				}
				es := stringSQL(ev)
				if es != "" {
					esc = []rune(es)[0]
				}
			}
			coll, cerr := ctx.collationFor(x.X, x.Pattern)
			if cerr != nil {
				return nil, cerr
			}
			res = likeMatchCollated(stringSQL(pv), stringSQL(xv), esc, coll)
		}
		if x.Not {
			res = !res
		}
		return res, nil
	case *query.MemberOfExpr:
		xv, err := evalE(ctx, x.X)
		if err != nil {
			return nil, err
		}
		setv, err := evalE(ctx, x.Set)
		if err != nil {
			return nil, err
		}
		if xv == nil || setv == nil {
			return nil, nil
		}
		var arr []any
		if err := json.Unmarshal([]byte(stringSQL(setv)), &arr); err != nil {
			return nil, fmt.Errorf("MEMBER OF expects JSON array: %w", err)
		}
		res := false
		for _, item := range arr {
			coll, cerr := ctx.collationFor(x.X)
			if cerr != nil {
				return nil, cerr
			}
			if c, n, err := compareSQLWithCollation(xv, jsonNumberAny(item), coll); err == nil && !n && c == 0 {
				res = true
				break
			}
		}
		if x.Not {
			res = !res
		}
		return res, nil
	case *query.CaseExpr:
		var operand any
		var err error
		if x.Operand != nil {
			operand, err = evalE(ctx, x.Operand)
			if err != nil {
				return nil, err
			}
		}
		for _, w := range x.Whens {
			cv, err := evalE(ctx, w.Cond)
			if err != nil {
				return nil, err
			}
			matched := false
			if x.Operand != nil {
				coll, cerr := ctx.collationFor(x.Operand, w.Cond)
				if cerr != nil {
					return nil, cerr
				}
				opv, cvv := ctx.coerceEnumComparePair(x.Operand, operand, w.Cond, cv)
				c, n, err := compareSQLWithCollation(opv, cvv, coll)
				if err != nil {
					return nil, err
				}
				matched = !n && c == 0
			} else {
				t, known, err := truthinessSQL(cv)
				if err != nil {
					return nil, err
				}
				matched = known && t
			}
			if matched {
				return evalE(ctx, w.Value)
			}
		}
		if x.Else != nil {
			return evalE(ctx, x.Else)
		}
		return nil, nil
	case *query.CastExpr:
		return evalCastE(ctx, x)
	case *query.IntervalExpr:
		v, err := evalE(ctx, x.Value)
		if err != nil {
			return nil, err
		}
		unit := strings.ToUpper(x.Unit)
		if iv, ok := parseCompositeInterval(v, unit); ok {
			return iv, nil
		}
		n, _ := intSQL(v)
		return sqlInterval{n: n, unit: unit}, nil
	case *query.CollateExpr:
		if _, err := normalizeCollation(x.Collation); err != nil {
			return nil, err
		}
		return evalE(ctx, x.X)
	case *query.ExistsExpr:
		if handled, res, err := ctx.semiJoinExistsResult(x); handled {
			return res, err
		}
		if handled, res, err := ctx.correlatedExistsResult(x); handled {
			return res, err
		}
		rel, err := ctx.evalSubquery(x.Query)
		if err != nil {
			return nil, err
		}
		return len(rel.rows) > 0, nil
	case *query.SubqueryExpr:
		if handled, res, err := ctx.correlatedScalarResult(x); handled {
			return res, err
		}
		rel, err := ctx.evalSubquery(x.Query)
		if err != nil {
			return nil, err
		}
		if len(rel.cols) == 0 {
			return nil, nil
		}
		if len(rel.rows) == 0 {
			return nil, nil
		}
		if len(rel.rows) > 1 {
			return nil, fmt.Errorf("subquery returns more than 1 row")
		}
		if len(rel.rows[0]) > 1 {
			return nil, fmt.Errorf("operand should contain 1 column")
		}
		return rel.rows[0][0], nil
	case *query.TupleExpr:
		vals := make([]any, len(x.Values))
		for i, v := range x.Values {
			vv, err := evalE(ctx, v)
			if err != nil {
				return nil, err
			}
			vals[i] = vv
		}
		return vals, nil
	case *query.RowExpr:
		vals := make([]any, len(x.Values))
		for i, v := range x.Values {
			vv, err := evalE(ctx, v)
			if err != nil {
				return nil, err
			}
			vals[i] = vv
		}
		return vals, nil
	case *query.ExtractExpr:
		v, err := evalE(ctx, x.X)
		if err != nil {
			return nil, err
		}
		if v == nil {
			return nil, nil
		}
		return extractSQL(strings.ToUpper(x.Unit), v)
	case *query.TrimExpr:
		v, err := evalE(ctx, x.X)
		if err != nil {
			return nil, err
		}
		if v == nil {
			return nil, nil
		}
		rem := " "
		if x.HasRem {
			rv, err := evalE(ctx, x.Rem)
			if err != nil {
				return nil, err
			}
			if rv == nil {
				return nil, nil
			}
			rem = stringSQL(rv)
		}
		s := stringSQL(v)
		switch strings.ToUpper(x.Mode) {
		case "LEADING":
			return strings.TrimLeft(s, rem), nil
		case "TRAILING":
			return strings.TrimRight(s, rem), nil
		default:
			return strings.Trim(s, rem), nil
		}
	case *query.PositionExpr:
		sub, err := evalE(ctx, x.Substr)
		if err != nil {
			return nil, err
		}
		str, err := evalE(ctx, x.Str)
		if err != nil {
			return nil, err
		}
		if sub == nil || str == nil {
			return nil, nil
		}
		i := strings.Index(stringSQL(str), stringSQL(sub))
		if i < 0 {
			return int64(0), nil
		}
		return int64(i + 1), nil
	case *query.MatchExpr:
		return matchExprScore(ctx, x)
	case *query.FuncCall:
		return evalFuncE(ctx, x)
	case *query.StarExpr:
		return nil, fmt.Errorf("'*' is not valid in this expression context")
	}
	return nil, fmt.Errorf("unsupported expression type %T", e)
}

func isIntValue(v any) bool {
	switch v.(type) {
	case int, int64, int32, int16, int8, uint64, uint32, uint16, uint8:
		return true
	}
	return false
}

func jsonNumberAny(v any) any {
	f, ok := v.(float64)
	if !ok {
		return v
	}
	if math.Trunc(f) == f && f >= math.MinInt64 && f <= math.MaxInt64 {
		return int64(f)
	}
	return f
}

func evalBinaryE(ctx *evalCtx, x *query.BinaryExpr) (any, error) {
	if x.Op == ":=" {
		if vr, ok := x.Left.(*query.VariableExpr); ok && vr.Kind == "user" {
			v, err := evalE(ctx, x.Right)
			if err != nil {
				return nil, err
			}
			root := ctx.rootUserVars()
			root[strings.ToLower(vr.Name)] = v
			return v, nil
		}
	}
	// Quantified subquery comparisons: expr op ANY/SOME/ALL (subquery).
	if fc, ok := x.Right.(*query.FuncCall); ok && len(fc.Args) == 1 {
		up := strings.ToUpper(fc.Name)
		if up == "ANY" || up == "SOME" || up == "ALL" {
			if sq, ok := fc.Args[0].(*query.SubqueryExpr); ok {
				return evalQuantifiedCompare(ctx, x.Left, x.Op, up == "ALL", sq.Query)
			}
		}
	}
	if fc, ok := x.Left.(*query.FuncCall); ok && len(fc.Args) == 1 {
		up := strings.ToUpper(fc.Name)
		if up == "ANY" || up == "SOME" || up == "ALL" {
			if sq, ok := fc.Args[0].(*query.SubqueryExpr); ok {
				return evalQuantifiedCompare(ctx, x.Right, flipOp(x.Op), up == "ALL", sq.Query)
			}
		}
	}
	lv, err := evalE(ctx, x.Left)
	if err != nil {
		return nil, err
	}
	rv, err := evalE(ctx, x.Right)
	if err != nil {
		return nil, err
	}
	lv, rv = coerceDatePair(ctx, x.Left, lv, x.Right, rv)
	switch x.Op {
	case "<=>", "=", "!=", "<", "<=", ">", ">=":
		lv, rv = ctx.coerceEnumComparePair(x.Left, lv, x.Right, rv)
	}
	coll, cerr := ctx.collationFor(x.Left, x.Right)
	if cerr != nil {
		return nil, cerr
	}
	leftJSON := ctx.exprIsJSON(x.Left)
	rightJSON := ctx.exprIsJSON(x.Right)
	useJSON := leftJSON || rightJSON
	switch x.Op {
	case "AND":
		lt, lk, err := truthinessSQL(lv)
		if err != nil {
			return nil, err
		}
		if lk && !lt {
			return false, nil
		}
		rt, rk, err := truthinessSQL(rv)
		if err != nil {
			return nil, err
		}
		if rk && !rt {
			return false, nil
		}
		if lk && rk {
			return lt && rt, nil
		}
		return nil, nil
	case "OR":
		lt, lk, err := truthinessSQL(lv)
		if err != nil {
			return nil, err
		}
		if lk && lt {
			return true, nil
		}
		rt, rk, err := truthinessSQL(rv)
		if err != nil {
			return nil, err
		}
		if rk && rt {
			return true, nil
		}
		if lk && rk {
			return false, nil
		}
		return nil, nil
	case "XOR":
		lt, lk, err := truthinessSQL(lv)
		if err != nil {
			return nil, err
		}
		rt, rk, err := truthinessSQL(rv)
		if err != nil {
			return nil, err
		}
		if !lk || !rk {
			return nil, nil
		}
		return lt != rt, nil
	case "<=>":
		if lv == nil && rv == nil {
			return true, nil
		}
		if lv == nil || rv == nil {
			return false, nil
		}
		if useJSON {
			return jsonCompareSQLValues(lv, rv, leftJSON, rightJSON) == 0, nil
		}
		c, n, err := compareSQLWithCollation(lv, rv, coll)
		if err != nil {
			return nil, err
		}
		return !n && c == 0, nil
	case "=", "!=", "<", "<=", ">", ">=":
		var c int
		var n bool
		if useJSON && lv != nil && rv != nil {
			c = jsonCompareSQLValues(lv, rv, leftJSON, rightJSON)
		} else {
			c, n, err = compareSQLWithCollation(lv, rv, coll)
			if err != nil {
				return nil, err
			}
		}
		if n {
			return nil, nil
		}
		switch x.Op {
		case "=":
			return c == 0, nil
		case "!=":
			return c != 0, nil
		case "<":
			return c < 0, nil
		case "<=":
			return c <= 0, nil
		case ">":
			return c > 0, nil
		case ">=":
			return c >= 0, nil
		}
	case "+", "-", "*", "/", "%", "DIV", "MOD":
		return evalArithCtx(ctx, x.Op, lv, rv, x.Left, x.Right)
	case "|", "&", "^", "<<", ">>":
		if lv == nil || rv == nil {
			return nil, nil
		}
		lv = ctx.coerceEnumNumeric(x.Left, lv)
		rv = ctx.coerceEnumNumeric(x.Right, rv)
		a, _ := intSQL(lv)
		b, _ := intSQL(rv)
		switch x.Op {
		case "|":
			return a | b, nil
		case "&":
			return a & b, nil
		case "^":
			return a ^ b, nil
		case "<<":
			return a << uint(b), nil
		case ">>":
			return a >> uint(b), nil
		}
	}
	return nil, fmt.Errorf("unknown binary operator %q", x.Op)
}

func unsignedSQL(v any) (uint64, bool) {
	switch x := v.(type) {
	case uint64:
		return x, true
	case uint:
		return uint64(x), true
	case uint32:
		return uint64(x), true
	case uint16:
		return uint64(x), true
	case uint8:
		return uint64(x), true
	case int64:
		if x >= 0 {
			return uint64(x), true
		}
	case int:
		if x >= 0 {
			return uint64(x), true
		}
	}
	return 0, false
}

func unsignedSubSigned(a, b uint64) any {
	// NO_UNSIGNED_SUBTRACTION: compute the signed difference exactly when it
	// fits in int64, otherwise fall back to float64 (MySQL's DECIMAL fallback).
	if a <= math.MaxInt64 && b <= math.MaxInt64 {
		return int64(a) - int64(b)
	}
	return float64(a) - float64(b)
}

func isApproxFloatValue(v any) bool {
	switch v.(type) {
	case float64, float32:
		return true
	}
	return false
}

func literalDecimalRawScale(e query.Expr) (int, bool) {
	lit, ok := e.(*query.Literal)
	if !ok || lit.Raw == "" {
		return 0, false
	}
	if strings.ContainsAny(lit.Raw, "eE") {
		return 0, false
	}
	idx := strings.IndexByte(lit.Raw, '.')
	if idx < 0 {
		return 0, false
	}
	return len(lit.Raw) - idx - 1, true
}

func (ctx *evalCtx) exprDecimalTypeInfo(e query.Expr) (precision, scale int, ok bool) {
	if e == nil || ctx == nil {
		return 0, 0, false
	}
	switch x := e.(type) {
	case *query.ColumnRef:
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
				return rc.Type.Precision, rc.Type.Scale, true
			}
			return 0, 0, false
		}
		return 0, 0, false
	case *query.CastExpr:
		if x.Type != nil {
			base := strings.ToUpper(strings.TrimSpace(x.Type.Name))
			switch base {
			case "DECIMAL", "DEC", "NUMERIC", "FIXED":
				p, s := 10, 0
				if len(x.Type.Args) >= 1 {
					p = x.Type.Args[0]
				}
				if len(x.Type.Args) >= 2 {
					s = x.Type.Args[1]
				}
				return p, s, true
			}
		}
		return 0, 0, false
	case *query.Literal:
		if s, ok := literalDecimalRawScale(e); ok {
			return 20, s, true
		}
		return 0, 0, false
	case *query.UnaryExpr:
		if x.Op == "-" || x.Op == "+" {
			return ctx.exprDecimalTypeInfo(x.X)
		}
	case *query.BinaryExpr:
		switch x.Op {
		case "+", "-", "*", "/":
			p1, s1, ok1 := ctx.exprDecimalTypeInfo(x.Left)
			p2, s2, ok2 := ctx.exprDecimalTypeInfo(x.Right)
			if !ok1 && !ok2 {
				return 0, 0, false
			}
			scale := 0
			prec := 20
			switch x.Op {
			case "*":
				if ok1 {
					scale += s1
				}
				if ok2 {
					scale += s2
				}
				if ok1 && ok2 && p1 > 0 && p2 > 0 {
					prec = p1 + p2
				}
			case "/":
				scale = s1
				prec = p1
				if prec <= 0 {
					prec = 20
				}
			default:
				if ok1 && s1 > scale {
					scale = s1
				}
				if ok2 && s2 > scale {
					scale = s2
				}
				if ok1 && p1 > prec {
					prec = p1
				}
				if ok2 && p2 > prec {
					prec = p2
				}
			}
			return prec, scale, true
		}
	}
	return 0, 0, false
}

// decimalOperand converts a value in a decimal-typed expression context to an
// exact Decimal, preserving column/literal scale.
func (ctx *evalCtx) decimalOperand(e query.Expr, v any) (Decimal, bool) {
	if v == nil {
		return Decimal{}, false
	}
	p, s, typed := ctx.exprDecimalTypeInfo(e)
	if d, ok := v.(Decimal); ok {
		if typed && d.Scale != s {
			d = decimalQuantize(d, s)
		}
		if typed && p > 0 && d.Precision == 0 {
			d.Precision = p
		}
		return d, true
	}
	if typed {
		d, ok := decimalFromAny(v)
		if !ok {
			return Decimal{}, false
		}
		if s >= 0 && d.Scale != s {
			d = decimalQuantize(d, s)
		}
		if p > 0 {
			d.Precision = p
		}
		return d, true
	}
	return decimalFromAny(v)
}

// decimalOperandTyped reports a Decimal only when the value is already a
// Decimal or the expression is statically DECIMAL-typed (not a literal).
func (ctx *evalCtx) decimalOperandTyped(e query.Expr, v any) (Decimal, bool) {
	if _, ok := v.(Decimal); ok {
		return ctx.decimalOperand(e, v)
	}
	switch e.(type) {
	case *query.ColumnRef, *query.CastExpr, *query.BinaryExpr:
		if _, _, ok := ctx.exprDecimalTypeInfo(e); ok {
			return ctx.decimalOperand(e, v)
		}
	}
	return Decimal{}, false
}

func (ctx *evalCtx) operandIsApprox(e query.Expr, v any) bool {
	if !isApproxFloatValue(v) {
		return false
	}
	if _, ok := literalDecimalRawScale(e); ok {
		return false
	}
	if _, _, ok := ctx.exprDecimalTypeInfo(e); ok {
		return false
	}
	return true
}

func resultOverflowsMul(a, b int64) bool {
	if a == 0 || b == 0 {
		return false
	}
	if a == -1 && b == math.MinInt64 || b == -1 && a == math.MinInt64 {
		return true
	}
	return a*b/b != a
}

func evalArithCtx(ctx *evalCtx, op string, lv, rv any, le, re query.Expr) (any, error) {
	if lv == nil || rv == nil {
		return nil, nil
	}
	lv = ctx.coerceEnumNumeric(le, lv)
	rv = ctx.coerceEnumNumeric(re, rv)
	if op == "/" || op == "%" || op == "MOD" || op == "DIV" {
		if rf, ok := floatSQL(rv); ok && rf == 0 {
			strict := ctx != nil && ctx.db != nil && ctx.db.strictMode() && ctx.db.errorForDivisionByZero()
			if strict {
				return nil, &mysqlDiagnosticError{code: 1365, message: "Division by 0"}
			}
			if ctx != nil && ctx.db != nil {
				ctx.db.addWarning("Warning", 1365, "Division by 0")
			}
			return nil, nil
		}
	}
	if op == "/" {
		if !ctx.operandIsApprox(le, lv) && !ctx.operandIsApprox(re, rv) {
			if da, aok := ctx.decimalOperand(le, lv); aok {
				if dbv, bok := ctx.decimalOperand(re, rv); bok {
					inc := 4
					if ctx != nil && ctx.db != nil {
						inc = ctx.db.divPrecisionIncrement()
					}
					if res, ok := decimalDivision(da, dbv, inc); ok {
						return res, nil
					}
				}
			}
		}
	} else if op == "+" || op == "-" || op == "*" || op == "%" || op == "MOD" || op == "DIV" {
		da, aDec := ctx.decimalOperandTyped(le, lv)
		dbv, bDec := ctx.decimalOperandTyped(re, rv)
		if aDec || bDec {
			if aDec && bDec {
				switch op {
				case "DIV":
					if res, ok := decimalIntDiv(da, dbv); ok {
						return res, nil
					}
				case "%", "MOD":
					if res, ok := decimalMod(da, dbv); ok {
						return res, nil
					}
				default:
					if res, ok := decimalBinaryOp(da, dbv, op); ok {
						return res, nil
					}
				}
			} else {
				// Convert the other operand when one side is decimal.
				if aDec {
					if x, ok := ctx.decimalOperand(re, rv); ok {
						dbv = x
						bDec = true
					}
				}
				if bDec && !aDec {
					if x, ok := ctx.decimalOperand(le, lv); ok {
						da = x
						aDec = true
					}
				}
				if aDec && bDec {
					switch op {
					case "DIV":
						if res, ok := decimalIntDiv(da, dbv); ok {
							return res, nil
						}
					case "%", "MOD":
						if res, ok := decimalMod(da, dbv); ok {
							return res, nil
						}
					default:
						if res, ok := decimalBinaryOp(da, dbv, op); ok {
							return res, nil
						}
					}
				}
			}
		}
	}
	if op == "+" || op == "-" || op == "*" {
		_, lu := lv.(uint64)
		_, ru := rv.(uint64)
		if lu || ru {
			ua, aok := unsignedSQL(lv)
			ub, bok := unsignedSQL(rv)
			if aok && bok {
				var out uint64
				overflow := false
				switch op {
				case "+":
					var carry uint64
					out, carry = bits.Add64(ua, ub, 0)
					overflow = carry != 0
				case "-":
					if ua < ub {
						if ctx != nil && ctx.db != nil && ctx.db.noUnsignedSubtraction() {
							return unsignedSubSigned(ua, ub), nil
						}
						return nil, &mysqlDiagnosticError{code: 1690, message: "BIGINT UNSIGNED value is out of range"}
					}
					out = ua - ub
				case "*":
					hi, lo := bits.Mul64(ua, ub)
					out = lo
					overflow = hi != 0
				}
				if overflow {
					if ctx != nil && ctx.db != nil && !ctx.db.strictMode() {
						ctx.db.addWarning("Warning", 1690, "BIGINT UNSIGNED value is out of range")
					}
					return nil, &mysqlDiagnosticError{code: 1690, message: "BIGINT UNSIGNED value is out of range"}
				}
				if out <= math.MaxInt64 {
					return int64(out), nil
				}
				return out, nil
			}
		}
	}
	res := arithSQL(op, lv, rv)
	// Check signed 64-bit overflow for int results.
	if _, ok := res.(int64); ok && isIntValue(lv) && isIntValue(rv) {
		li, _ := intSQL(lv)
		rj, _ := intSQL(rv)
		switch op {
		case "+":
			if (rj > 0 && li > math.MaxInt64-rj) || (rj < 0 && li < math.MinInt64-rj) {
				return nil, &mysqlDiagnosticError{code: 1690, message: "BIGINT value is out of range"}
			}
		case "-":
			if (rj < 0 && li > math.MaxInt64+rj) || (rj > 0 && li < math.MinInt64+rj) {
				return nil, &mysqlDiagnosticError{code: 1690, message: "BIGINT value is out of range"}
			}
		case "*":
			if rj != 0 && resultOverflowsMul(li, rj) {
				return nil, &mysqlDiagnosticError{code: 1690, message: "BIGINT value is out of range"}
			}
		}
	}
	return res, nil
}

func arithSQL(op string, lv, rv any) any {
	if lv == nil || rv == nil {
		return nil
	}
	if _, aok := lv.(Decimal); aok {
		if _, bok := rv.(Decimal); bok && (op == "+" || op == "-" || op == "*") {
			da, _ := decimalFromAny(lv)
			db, _ := decimalFromAny(rv)
			if res, ok := decimalBinaryOp(da, db, op); ok {
				return res
			}
		}
	}
	li, lok := intSQL(lv)
	ri, rok := intSQL(rv)
	lIsFloatLit := false
	switch lv.(type) {
	case float64, float32, Decimal:
		lIsFloatLit = true
	}
	rIsFloatLit := false
	switch rv.(type) {
	case float64, float32, Decimal:
		rIsFloatLit = true
	}
	lIsInt := isIntValue(lv) || (lok && !lIsFloatLit && !strings.ContainsAny(stringSQL(lv), ".eE") && !isNumericStringFloat(lv))
	rIsInt := isIntValue(rv) || (rok && !rIsFloatLit && !strings.ContainsAny(stringSQL(rv), ".eE") && !isNumericStringFloat(rv))
	if op == "/" {
		lf, _ := floatSQL(lv)
		rf, ok := floatSQL(rv)
		if !ok || rf == 0 {
			return nil
		}
		return lf / rf
	}
	if op == "%" || op == "MOD" {
		if !lok || !rok || ri == 0 {
			return nil
		}
		return li % ri
	}
	if op == "DIV" {
		if !lok || !rok || ri == 0 {
			return nil
		}
		return li / ri
	}
	if lok && rok && lIsInt && rIsInt {
		switch op {
		case "+":
			return li + ri
		case "-":
			return li - ri
		case "*":
			return li * ri
		}
	}
	lf, lok2 := floatSQL(lv)
	rf, rok2 := floatSQL(rv)
	if !lok2 || !rok2 {
		return nil
	}
	switch op {
	case "+":
		return lf + rf
	case "-":
		return lf - rf
	case "*":
		return lf * rf
	}
	return nil
}

func isNumericStringFloat(v any) bool {
	if _, ok := v.(string); ok {
		return true
	}
	if _, ok := v.([]byte); ok {
		return true
	}
	return false
}

func evalInE(ctx *evalCtx, x *query.InExpr) (any, error) {
	xv, err := evalE(ctx, x.X)
	if err != nil {
		return nil, err
	}
	if xv == nil {
		return nil, nil
	}
	if x.Query != nil {
		if handled, res, err := ctx.semiJoinInResult(x, xv); handled {
			return res, err
		}
	}
	candidates := x.List
	if x.Query != nil {
		rel, err := ctx.evalSubquery(x.Query)
		if err != nil {
			return nil, err
		}
		candidates = nil
		for _, row := range rel.rows {
			if len(row) == 0 {
				continue
			}
			if len(row) == 1 {
				candidates = append(candidates, &query.Literal{Value: row[0]})
			} else {
				vals := make([]any, len(row))
				copy(vals, row)
				candidates = append(candidates, &query.Literal{Value: vals})
			}
		}
	}
	matched := false
	sawNull := false
	for _, item := range candidates {
		var iv any
		if x.Query != nil {
			iv, _ = evalE(ctx, item)
		} else {
			iv, err = evalE(ctx, item)
			if err != nil {
				return nil, err
			}
		}
		if iv == nil {
			sawNull = true
			continue
		}
		cmpX, cmpItem := coerceDatePair(ctx, x.X, xv, item, iv)
		cmpX, cmpItem = ctx.coerceEnumComparePair(x.X, cmpX, item, cmpItem)
		coll, cerr := ctx.collationFor(x.X, item)
		if cerr != nil {
			return nil, cerr
		}
		var c int
		var hasNull bool
		if ctx.exprIsJSON(x.X) || ctx.exprIsJSON(item) {
			if x.Query == nil {
				hasNull = false
			} else {
				hasNull = false
			}
			c = jsonCompareSQLValues(cmpX, cmpItem, ctx.exprIsJSON(x.X), ctx.exprIsJSON(item) && x.Query == nil)
		} else {
			c, hasNull, err = compareSQLWithCollation(cmpX, cmpItem, coll)
			if err != nil {
				return nil, err
			}
		}
		if hasNull {
			sawNull = true
			continue
		}
		if c == 0 {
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
}

func evalQuantifiedCompare(ctx *evalCtx, leftExpr query.Expr, op string, all bool, q *query.Select) (any, error) {
	lv, err := evalE(ctx, leftExpr)
	if err != nil {
		return nil, err
	}
	if lv == nil {
		// SQL: comparison with NULL yields NULL unless empty set semantics.
		rel, err := ctx.evalSubquery(q)
		if err != nil {
			return nil, err
		}
		if len(rel.rows) == 0 {
			return all, nil
		}
		return nil, nil
	}
	rel, err := ctx.evalSubquery(q)
	if err != nil {
		return nil, err
	}
	if len(rel.rows) == 0 {
		return all, nil
	}
	sawNull := false
	coll, cerr := ctx.collationFor(leftExpr)
	if cerr != nil {
		return nil, cerr
	}
	for _, row := range rel.rows {
		if len(row) != 1 {
			return nil, fmt.Errorf("operand should contain 1 column")
		}
		cmpLv := lv
		if t, ok := exprColumnType(ctx, leftExpr); ok && isEnumOrSetType(t) && isNumericValue(row[0]) {
			if nv, ok2 := enumNumericValue(t, lv); ok2 {
				cmpLv = nv
			}
		}
		c, hasNull, err := compareSQLWithCollation(cmpLv, row[0], coll)
		if err != nil {
			return nil, err
		}
		if hasNull {
			sawNull = true
			continue
		}
		ok := false
		switch op {
		case "=":
			ok = c == 0
		case "!=":
			ok = c != 0
		case "<":
			ok = c < 0
		case "<=":
			ok = c <= 0
		case ">":
			ok = c > 0
		case ">=":
			ok = c >= 0
		default:
			return nil, fmt.Errorf("unsupported quantified operator %q", op)
		}
		if all && !ok {
			return false, nil
		}
		if !all && ok {
			return true, nil
		}
	}
	if sawNull {
		return nil, nil
	}
	return all, nil
}

func castTruncatedIntegerWarning(ctx *evalCtx, v any) {
	if ctx == nil || ctx.db == nil {
		return
	}
	var raw string
	switch x := v.(type) {
	case string:
		raw = x
	case []byte:
		raw = string(x)
	default:
		return
	}
	s := strings.TrimSpace(raw)
	if s != "" {
		if _, err := strconv.ParseInt(s, 10, 64); err == nil {
			return
		}
		if _, err := strconv.ParseUint(s, 10, 64); err == nil {
			return
		}
	}
	ctx.db.addWarning("Warning", 1292, fmt.Sprintf("Truncated incorrect INTEGER value: '%s'", s))
}

func evalCastE(ctx *evalCtx, x *query.CastExpr) (any, error) {
	v, err := evalE(ctx, x.X)
	if err != nil {
		return nil, err
	}
	if x.Type == nil {
		// CONVERT(expr USING charset)
		if v == nil {
			return nil, nil
		}
		if x.Convert && x.Charset != "" {
			return convertCharsetValue(v, x.Charset)
		}
		if b, ok := v.([]byte); ok {
			return string(b), nil
		}
		return stringSQL(v), nil
	}
	if v == nil {
		return nil, nil
	}
	base := strings.ToUpper(strings.TrimSpace(x.Type.Name))
	switch base {
	case "SIGNED", "SIGNED INTEGER", "INTEGER", "INT", "BIGINT",
		"UNSIGNED", "UNSIGNED INTEGER", "UNSIGNED INT",
		"DECIMAL", "DEC", "NUMERIC", "FIXED", "FLOAT", "DOUBLE", "REAL":
		v = ctx.coerceEnumNumeric(x.X, v)
	}
	switch base {
	case "SIGNED", "SIGNED INTEGER", "INTEGER", "INT", "BIGINT":
		if f, ok := v.(float64); ok {
			return int64(math.Round(f)), nil
		}
		if f, ok := v.(float32); ok {
			return int64(math.Round(float64(f))), nil
		}
		if d, ok := v.(Decimal); ok {
			return decimalRoundPlaces(d, 0).Scaled, nil
		}
		castTruncatedIntegerWarning(ctx, v)
		n, _ := intSQL(v)
		return n, nil
	case "UNSIGNED", "UNSIGNED INTEGER", "UNSIGNED INT":
		castTruncatedIntegerWarning(ctx, v)
		if iv, ok := intSQL(v); ok {
			if iv < 0 {
				return uint64(iv), nil
			}
			return uint64(iv), nil
		}
		if f, ok := floatSQL(v); ok {
			if f < 0 {
				return uint64(int64(math.Round(f))), nil
			}
			return uint64(math.Round(f)), nil
		}
		return uint64(0), nil
	case "DECIMAL", "DEC", "NUMERIC", "FIXED":
		p, s := 10, 0
		if x.Type != nil {
			if len(x.Type.Args) >= 1 {
				p = x.Type.Args[0]
			}
			if len(x.Type.Args) >= 2 {
				s = x.Type.Args[1]
			}
		}
		d, ok := decimalFromAny(v)
		if !ok {
			f, fok := floatSQL(v)
			if !fok {
				return nil, nil
			}
			d, ok = decimalFromAny(f)
			if !ok {
				return nil, nil
			}
		}
		d = decimalQuantize(d, s)
		if p > 0 {
			d.Precision = p
		}
		return d, nil
	case "FLOAT", "DOUBLE", "REAL":
		f, _ := floatSQL(v)
		return f, nil
	case "CHAR", "VARCHAR", "TEXT", "NCHAR", "CHARACTER":
		out := stringSQL(v)
		if x.Charset != "" {
			return convertCharsetValue(out, x.Charset)
		}
		return out, nil
	case "BINARY", "VARBINARY":
		return byteSQL(v), nil
	case "DATE":
		tm, ok := parseTimeSQL(v)
		if !ok {
			return nil, nil
		}
		return tm.Format("2006-01-02"), nil
	case "DATETIME", "TIMESTAMP":
		tm, ok := parseTimeSQL(v)
		if !ok {
			return nil, nil
		}
		return tm.Format("2006-01-02 15:04:05"), nil
	case "TIME":
		tm, ok := parseTimeSQL(v)
		if ok {
			return tm.Format("15:04:05"), nil
		}
		return stringSQL(v), nil
	case "JSON":
		if v == nil {
			return nil, nil
		}
		switch val := v.(type) {
		case string:
			s, err := canonicalJSONText(val)
			if err != nil {
				return nil, jsonTextError("cast_as_json", 1, val)
			}
			return s, nil
		case []byte:
			s, err := canonicalJSONText(string(val))
			if err != nil {
				return nil, jsonTextError("cast_as_json", 1, string(val))
			}
			return s, nil
		default:
			if raw, ok := jsonDecimalLiteralText(x.X); ok {
				return jsonMarshalMySQL(jsonDecimal(raw)), nil
			}
			jv := jsonSQLValueToJSON(val, jsonExprIsDecimalLiteral(ctx, x.X))
			return jsonMarshalMySQL(jv), nil
		}
	}
	return v, nil
}

func parseCompactDateTime(s string) (time.Time, bool) {
	if s == "" {
		return time.Time{}, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return time.Time{}, false
		}
	}
	switch len(s) {
	case 8:
		if tm, err := time.Parse("20060102", s); err == nil {
			return tm, true
		}
	case 6:
		// YYMMDD with MySQL 2-digit year pivot (00-69 -> 2000s, 70-99 -> 1900s).
		if tm, err := time.Parse("060102", s); err == nil {
			return tm, true
		}
	case 12:
		if tm, err := time.Parse("060102150405", s); err == nil {
			return tm, true
		}
	case 14:
		if tm, err := time.Parse("20060102150405", s); err == nil {
			return tm, true
		}
	}
	return time.Time{}, false
}

func parseCompositeInterval(v any, unit string) (sqlInterval, bool) {
	switch unit {
	case "YEAR_MONTH", "DAY_HOUR", "DAY_MINUTE", "DAY_SECOND", "DAY_MICROSECOND",
		"HOUR_MINUTE", "HOUR_SECOND", "HOUR_MICROSECOND",
		"MINUTE_SECOND", "MINUTE_MICROSECOND", "SECOND_MICROSECOND":
	default:
		return sqlInterval{}, false
	}
	raw := strings.TrimSpace(stringSQL(v))
	if raw == "" {
		return sqlInterval{}, false
	}
	sign := int64(1)
	if strings.HasPrefix(raw, "-") {
		sign = -1
		raw = strings.TrimSpace(raw[1:])
	} else if strings.HasPrefix(raw, "+") {
		raw = strings.TrimSpace(raw[1:])
	}
	// Split on non-digit separators, preserving fractional part separately.
	frac := int64(0)
	if dot := strings.LastIndexByte(raw, '.'); dot >= 0 {
		digits := raw[dot+1:]
		raw = raw[:dot]
		if digits != "" {
			for _, c := range digits {
				if c < '0' || c > '9' {
					return sqlInterval{}, false
				}
			}
			if len(digits) > 6 {
				digits = digits[:6]
			}
			for len(digits) < 6 {
				digits += "0"
			}
			for i := 0; i < len(digits); i++ {
				frac = frac*10 + int64(digits[i]-'0')
			}
		}
	}
	fields := strings.FieldsFunc(raw, func(r rune) bool { return r < '0' || r > '9' })
	nums := make([]int64, 0, len(fields))
	for _, f := range strings.FieldsFunc(raw, func(r rune) bool { return r == ' ' || r == ':' || r == '-' || r == '.' || r == ',' }) {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		n, err := strconv.ParseInt(f, 10, 64)
		if err != nil {
			return sqlInterval{}, false
		}
		nums = append(nums, n)
	}
	_ = fields
	if len(nums) == 0 {
		return sqlInterval{}, false
	}
	pad := func(n int) []int64 {
		out := make([]int64, n)
		copy(out, nums)
		return out
	}
	switch unit {
	case "YEAR_MONTH":
		var years, months int64
		if len(nums) >= 2 {
			years, months = nums[0], nums[1]
		} else {
			years = nums[0] / 100
			months = nums[0] % 100
		}
		return sqlInterval{n: sign * (years*12 + months), unit: "MONTH"}, true
	case "DAY_HOUR":
		v := pad(2)
		return sqlInterval{n: sign * (v[0]*86400 + v[1]*3600), unit: "SECOND"}, true
	case "DAY_MINUTE":
		v := pad(3)
		return sqlInterval{n: sign * (v[0]*86400 + v[1]*3600 + v[2]*60), unit: "SECOND"}, true
	case "DAY_SECOND":
		v := pad(4)
		return sqlInterval{n: sign * (v[0]*86400 + v[1]*3600 + v[2]*60 + v[3]), unit: "SECOND"}, true
	case "HOUR_MINUTE":
		v := pad(2)
		return sqlInterval{n: sign * (v[0]*3600 + v[1]*60), unit: "SECOND"}, true
	case "HOUR_SECOND":
		v := pad(3)
		return sqlInterval{n: sign * (v[0]*3600 + v[1]*60 + v[2]), unit: "SECOND"}, true
	case "MINUTE_SECOND":
		v := pad(2)
		return sqlInterval{n: sign * (v[0]*60 + v[1]), unit: "SECOND"}, true
	case "SECOND_MICROSECOND":
		return sqlInterval{n: sign * (nums[0]*1_000_000 + frac), unit: "MICROSECOND"}, true
	case "MINUTE_MICROSECOND":
		v := pad(2)
		return sqlInterval{n: sign * (v[0]*60_000_000 + v[1]*1_000_000 + frac), unit: "MICROSECOND"}, true
	case "HOUR_MICROSECOND":
		v := pad(3)
		return sqlInterval{n: sign * (v[0]*3_600_000_000 + v[1]*60_000_000 + v[2]*1_000_000 + frac), unit: "MICROSECOND"}, true
	case "DAY_MICROSECOND":
		v := pad(4)
		return sqlInterval{n: sign * (v[0]*86_400_000_000 + v[1]*3_600_000_000 + v[2]*60_000_000 + v[3]*1_000_000 + frac), unit: "MICROSECOND"}, true
	}
	return sqlInterval{}, false
}

func parseTimeSQL(v any) (time.Time, bool) {
	switch x := v.(type) {
	case time.Time:
		return x, true
	case string:
		str := strings.TrimSpace(x)
		if us, ok := parseDateTimeFastMicros(str); ok {
			return time.UnixMicro(us).UTC(), true
		}
		layouts := []string{
			time.RFC3339Nano, time.RFC3339,
			"2006-01-02 15:04:05.999999999-07:00", "2006-01-02 15:04:05-07:00",
			"2006-01-02T15:04:05.999999999", "2006-01-02T15:04:05",
			"2006-01-02 15:04:05.999999999", "2006-01-02 15:04:05.999999",
			"2006-01-02 15:04:05", "2006-1-2 15:4:5",
			"2006-01-02", "2006-1-2",
			"15:04:05.999999", "15:04:05",
		}
		for _, layout := range layouts {
			if tm, err := time.Parse(layout, str); err == nil {
				return tm, true
			}
		}
		if tm, ok := parseCompactDateTime(str); ok {
			return tm, true
		}
		return time.Time{}, false
	case []byte:
		return parseTimeSQL(string(x))
	case int64:
		// Distinguish mkddb DATE (days since epoch) from DATETIME (micros).
		if x > 10000000000 || x < -10000000000 {
			return time.UnixMicro(x).UTC(), true
		}
		return time.Unix(x*86400, 0).UTC(), true
	case int:
		return parseTimeSQL(int64(x))
	}
	return time.Time{}, false
}

func extractSQL(unit string, v any) (any, error) {
	tm, ok := parseTimeSQL(v)
	if !ok {
		return nil, nil
	}
	switch unit {
	case "YEAR":
		return int64(tm.Year()), nil
	case "QUARTER":
		return int64((int(tm.Month())-1)/3 + 1), nil
	case "MONTH":
		return int64(tm.Month()), nil
	case "WEEK":
		return int64(mysqlWeekOf(tm, 0)), nil
	case "DAY", "DAYOFMONTH":
		return int64(tm.Day()), nil
	case "HOUR":
		return int64(tm.Hour()), nil
	case "MINUTE":
		return int64(tm.Minute()), nil
	case "SECOND":
		return int64(tm.Second()), nil
	case "MICROSECOND":
		return int64(tm.Nanosecond() / 1000), nil
	case "DAYOFWEEK":
		return int64(tm.Weekday()) + 1, nil
	case "DAYOFYEAR":
		return int64(tm.YearDay()), nil
	case "WEEKDAY":
		return int64((int(tm.Weekday()) + 6) % 7), nil
	case "YEAR_MONTH":
		return int64(tm.Year()*100 + int(tm.Month())), nil
	}
	return nil, nil
}

func systemVarValueSQL(rawName string) any {
	n := strings.ToLower(rawName)
	for _, p := range []string{"session.", "global.", "local.", "persist_only.", "persist."} {
		if strings.HasPrefix(n, p) {
			n = n[len(p):]
			break
		}
	}
	switch n {
	case "version":
		return ServerVersion
	case "version_comment":
		return "mkddb MySQL-compatible wire server"
	case "version_compile_os":
		return runtime.GOOS
	case "version_compile_machine":
		return runtime.GOARCH
	case "protocol_version":
		return "10"
	case "max_allowed_packet":
		return int64(67108864)
	case "autocommit":
		return int64(1)
	case "sql_mode", "init_connect":
		return ""
	case "auto_increment_increment", "auto_increment_offset":
		return int64(1)
	case "group_concat_max_len":
		return int64(1024)
	case "div_precision_increment":
		return int64(4)
	case "character_set_server", "character_set_client", "character_set_connection", "character_set_results", "character_set_database":
		return "utf8mb4"
	case "collation_server", "collation_connection", "collation_database":
		return "utf8mb4_general_ci"
	case "lower_case_table_names":
		return int64(1)
	case "time_zone":
		return "SYSTEM"
	case "system_time_zone":
		return "UTC"
	case "transaction_isolation", "tx_isolation":
		return "REPEATABLE-READ"
	case "transaction_read_only", "read_only":
		return int64(0)
	case "license":
		return "MIT"
	case "default_storage_engine", "default_tmp_storage_engine":
		return "mkddb"
	case "have_ssl", "have_openssl":
		return "DISABLED"
	case "performance_schema":
		return int64(1)
	case "local_infile":
		return int64(0)
	case "sql_auto_is_null", "foreign_key_checks", "unique_checks":
		if n == "sql_auto_is_null" {
			return int64(0)
		}
		return int64(1)
	case "sql_select_limit":
		return "18446744073709551615"
	case "sql_safe_updates":
		return int64(0)
	case "warning_count", "error_count":
		return int64(0)
	case "last_insert_id", "identity":
		return int64(0)
	case "insert_id":
		return int64(0)
	case "row_count":
		return int64(-1)
	case "found_rows":
		return int64(1)
	case "innodb_version":
		return "mkddb-0"
	}
	return nil
}

// evalFuncE dispatches aggregate, window, and scalar functions.
func evalFuncE(ctx *evalCtx, fc *query.FuncCall) (any, error) {
	name := strings.ToUpper(fc.Name)
	if name == "ANY" || name == "SOME" || name == "ALL" {
		return nil, fmt.Errorf("%s is only valid in a comparison", name)
	}
	if fc.Over != nil {
		if ctx.windowResults != nil {
			if vals, ok := ctx.windowResults[fc]; ok && ctx.rowIndex >= 0 && ctx.rowIndex < len(vals) {
				return vals[ctx.rowIndex], nil
			}
		}
		return nil, fmt.Errorf("window function %s used outside window evaluation", name)
	}
	if ctx != nil && ctx.db != nil {
		if rd, ok := ctx.db.routines[cleanTableToken(strings.ToLower(fc.Name))]; ok && rd.Kind == "udf" && rd.Aggregate {
			return ctx.evalAggregateUDF(fc, rd)
		}
	}
	if funcIsAggregate(name) {
		if ctx.streamAgg != nil {
			if v, ok := ctx.streamAgg[fc]; ok {
				return v, nil
			}
		}
		return ctx.evalAggregate(fc)
	}
	if ctx != nil && ctx.db != nil {
		if val, handled, err := ctx.db.evalStoredFunction(fc, ctx); handled {
			return val, err
		}
	}
	// Lazily-evaluated control functions.
	switch name {
	case "SLEEP":
		if len(fc.Args) != 1 {
			return nil, fmt.Errorf("SLEEP requires 1 argument")
		}
		v, err := evalE(ctx, fc.Args[0])
		if err != nil {
			return nil, err
		}
		sec, ok := floatSQL(v)
		if !ok {
			return int64(0), nil
		}
		if sec <= 0 {
			return int64(0), nil
		}
		dur := time.Duration(sec * float64(time.Second))
		if ctx != nil && ctx.budget != nil && ctx.budget.ctx != nil {
			timer := time.NewTimer(dur)
			select {
			case <-timer.C:
				return int64(0), nil
			case <-ctx.budget.ctx.Done():
				timer.Stop()
				return int64(1), nil
			}
		}
		time.Sleep(dur)
		return int64(0), nil
	case "IF":
		if len(fc.Args) != 3 {
			return nil, fmt.Errorf("IF requires 3 arguments")
		}
		cv, err := evalE(ctx, fc.Args[0])
		if err != nil {
			return nil, err
		}
		t, known, err := truthinessSQL(cv)
		if err != nil {
			return nil, err
		}
		if known && t {
			return evalE(ctx, fc.Args[1])
		}
		return evalE(ctx, fc.Args[2])
	case "IFNULL":
		if len(fc.Args) != 2 {
			return nil, fmt.Errorf("IFNULL requires 2 arguments")
		}
		v, err := evalE(ctx, fc.Args[0])
		if err != nil {
			return nil, err
		}
		if v != nil {
			return v, nil
		}
		return evalE(ctx, fc.Args[1])
	case "NULLIF":
		if len(fc.Args) != 2 {
			return nil, fmt.Errorf("NULLIF requires 2 arguments")
		}
		a, err := evalE(ctx, fc.Args[0])
		if err != nil {
			return nil, err
		}
		b, err := evalE(ctx, fc.Args[1])
		if err != nil {
			return nil, err
		}
		a, b = ctx.coerceEnumComparePair(fc.Args[0], a, fc.Args[1], b)
		c, n, err := compareSQL(a, b)
		if err != nil {
			return nil, err
		}
		if !n && c == 0 {
			return nil, nil
		}
		return a, nil
	case "COALESCE":
		for _, a := range fc.Args {
			v, err := evalE(ctx, a)
			if err != nil {
				return nil, err
			}
			if v != nil {
				return v, nil
			}
		}
		return nil, nil
	case "VALUES":
		if len(fc.Args) != 1 {
			return nil, fmt.Errorf("VALUES requires 1 argument")
		}
		cr, ok := fc.Args[0].(*query.ColumnRef)
		if !ok {
			return nil, fmt.Errorf("VALUES expects a column name")
		}
		if ctx.valuesRow != nil {
			return ctx.valuesRow[strings.ToLower(cr.Name)], nil
		}
		return nil, nil
	}
	args := make([]any, len(fc.Args))
	for i, a := range fc.Args {
		v, err := evalE(ctx, a)
		if err != nil {
			return nil, err
		}
		args[i] = v
	}
	return evalScalarFunc(ctx, fc, args)
}

func jsonArrayString(vals []any) string {
	b, _ := json.Marshal(vals)
	return string(b)
}
