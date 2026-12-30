package mkddb

import (
	"fmt"
	"strings"
	"sync"

	"world.local/playground/internal/mkddb/query"
)

// collectNeededForSelect computes, per base-table alias, the set of columns
// referenced anywhere in this query expression. It returns nil when pruning
// must be disabled (wildcards or natural joins, where the full row is needed).
func collectNeededForSelect(sel *query.Select) map[string]map[string]bool {
	if sel == nil || sel.Star || sel.CountStar || sel.From == nil {
		return nil
	}
	aliases := map[string]bool{}
	var collectAliases func(te query.TableExpr) bool
	collectAliases = func(te query.TableExpr) bool {
		switch x := te.(type) {
		case *query.TableName:
			name := strings.ToLower(x.Name)
			if x.HasAlias && x.Alias != "" {
				name = strings.ToLower(x.Alias)
			}
			aliases[name] = true
			return true
		case *query.JoinedTable:
			if x.Natural || strings.Contains(strings.ToUpper(x.JoinType), "NATURAL") {
				return false
			}
			if !collectAliases(x.Left) {
				return false
			}
			if !collectAliases(x.Right) {
				return false
			}
			for _, u := range x.Using {
				_ = u
			}
			return true
		case *query.DerivedTable, *query.TableFunction:
			// Derived/table-function aliases are not base tables; pruning the
			// outer query is still safe for base tables elsewhere in the FROM.
			return true
		default:
			return false
		}
	}
	if !collectAliases(sel.From) {
		return nil
	}
	for _, it := range sel.Items {
		if it.Star {
			return nil
		}
	}
	if len(aliases) == 0 {
		return nil
	}
	sets := map[string]map[string]bool{}
	for a := range aliases {
		sets[a] = map[string]bool{}
	}
	addRef := func(qual, name string) {
		name = strings.ToLower(name)
		if name == "" {
			return
		}
		if qual != "" {
			qual = strings.ToLower(qual)
			if _, ok := sets[qual]; !ok {
				sets[qual] = map[string]bool{}
			}
			sets[qual][name] = true
			return
		}
		for a := range aliases {
			sets[a][name] = true
		}
	}
	var walkExpr func(e query.Expr)
	var walkSelectRefs func(s *query.Select)
	var walkFromRefs func(te query.TableExpr)
	walkOrder := func(items []query.OrderItem) {
		for _, o := range items {
			if o.Expr != nil {
				walkExpr(o.Expr)
			} else if o.Column != "" {
				addRef("", o.Column)
			}
		}
	}
	walkWindow := func(w *query.WindowSpec) {
		if w == nil {
			return
		}
		for _, p := range w.PartitionBy {
			walkExpr(p)
		}
		walkOrder(w.OrderBy)
	}
	walkSelectRefs = func(s *query.Select) {
		if s == nil {
			return
		}
		if s.With != nil {
			for _, cte := range s.With.CTEs {
				walkSelectRefs(cte.Query)
			}
		}
		for _, it := range s.Items {
			walkExpr(it.Expr)
		}
		if len(s.Items) == 0 {
			for _, c := range s.Columns {
				addRef("", c)
			}
		}
		walkExpr(s.Where)
		walkOrder(s.GroupBy)
		walkExpr(s.Having)
		walkOrder(s.OrderBy)
		walkExpr(s.LimitExpr)
		walkExpr(s.OffsetExpr)
		for _, wd := range s.Window {
			walkWindow(wd.Spec)
		}
		for _, u := range s.Unions {
			walkSelectRefs(u.Select)
		}
		if s.From != nil {
			walkFromRefs(s.From)
		}
	}
	walkFromRefs = func(te query.TableExpr) {
		switch x := te.(type) {
		case *query.JoinedTable:
			walkExpr(x.On)
			for _, u := range x.Using {
				for a := range aliases {
					sets[a][strings.ToLower(u)] = true
				}
			}
			walkFromRefs(x.Left)
			walkFromRefs(x.Right)
		case *query.DerivedTable:
			walkSelectRefs(x.Query)
		case *query.TableFunction:
			for _, a := range x.Args {
				walkExpr(a)
			}
		}
	}
	walkExpr = func(e query.Expr) {
		if e == nil {
			return
		}
		switch x := e.(type) {
		case *query.ColumnRef:
			qual := ""
			if len(x.Qualifiers) > 0 {
				qual = x.Qualifiers[len(x.Qualifiers)-1]
			}
			addRef(qual, x.Name)
		case *query.UnaryExpr:
			walkExpr(x.X)
		case *query.BinaryExpr:
			walkExpr(x.Left)
			walkExpr(x.Right)
		case *query.BetweenExpr:
			walkExpr(x.X)
			walkExpr(x.Low)
			walkExpr(x.High)
		case *query.InExpr:
			walkExpr(x.X)
			for _, it := range x.List {
				walkExpr(it)
			}
			if x.Query != nil {
				walkSelectRefs(x.Query)
			}
		case *query.IsNullExpr:
			walkExpr(x.X)
		case *query.LikeExpr:
			walkExpr(x.X)
			walkExpr(x.Pattern)
			walkExpr(x.Escape)
		case *query.MemberOfExpr:
			walkExpr(x.X)
			walkExpr(x.Set)
		case *query.CaseExpr:
			walkExpr(x.Operand)
			for _, w := range x.Whens {
				walkExpr(w.Cond)
				walkExpr(w.Value)
			}
			walkExpr(x.Else)
		case *query.FuncCall:
			for _, a := range x.Args {
				walkExpr(a)
			}
			walkOrder(x.OrderBy)
			walkExpr(x.Limit)
			walkWindow(x.Over)
		case *query.CastExpr:
			walkExpr(x.X)
		case *query.IntervalExpr:
			walkExpr(x.Value)
		case *query.CollateExpr:
			walkExpr(x.X)
		case *query.ExistsExpr:
			walkSelectRefs(x.Query)
		case *query.SubqueryExpr:
			walkSelectRefs(x.Query)
		case *query.TupleExpr:
			for _, v := range x.Values {
				walkExpr(v)
			}
		case *query.RowExpr:
			for _, v := range x.Values {
				walkExpr(v)
			}
		case *query.MatchExpr:
			for _, c := range x.Columns {
				walkExpr(c)
			}
			walkExpr(x.Against)
		case *query.ExtractExpr:
			walkExpr(x.X)
		case *query.TrimExpr:
			walkExpr(x.X)
			walkExpr(x.Rem)
		case *query.PositionExpr:
			walkExpr(x.Substr)
			walkExpr(x.Str)
		}
	}
	for _, it := range sel.Items {
		walkExpr(it.Expr)
	}
	if len(sel.Items) == 0 && len(sel.Columns) > 0 {
		for _, c := range sel.Columns {
			addRef("", c)
		}
	}
	walkExpr(sel.Where)
	walkOrder(sel.GroupBy)
	walkExpr(sel.Having)
	walkOrder(sel.OrderBy)
	walkExpr(sel.LimitExpr)
	walkExpr(sel.OffsetExpr)
	for _, wd := range sel.Window {
		walkWindow(wd.Spec)
	}
	walkFromRefs(sel.From)
	return sets
}

// pruningIndices returns the schema column indices selected by keep, or nil
// to keep every column.
func pruningIndices(s *Schema, keep map[string]bool) []int {
	if keep == nil {
		return nil
	}
	idx := make([]int, 0, len(keep))
	for i, c := range s.Columns {
		if keep[strings.ToLower(c.Name)] {
			idx = append(idx, i)
		}
	}
	return idx
}

// Column decode kinds used by the zero-copy read paths. Numeric and string
// kinds go through the typed DecodeInt64Column/DecodeFloat64Column/
// DecodeStringColumn helpers; uncommon types keep the generic DecodeColumn
// path so storage semantics stay exact.
const (
	columnDecodeGeneric uint8 = iota
	columnDecodeInt
	columnDecodeFloat
	columnDecodeString
)

type columnDecodeSpec struct {
	idx  int
	kind uint8
}

func columnDecodeKind(c *Column) uint8 {
	if c == nil {
		return columnDecodeGeneric
	}
	switch c.Type.Kind {
	case TypeTinyInt, TypeSmallInt, TypeMediumInt, TypeInt, TypeYear:
		return columnDecodeInt
	case TypeBigInt:
		if !c.Unsigned {
			return columnDecodeInt
		}
	case TypeFloat, TypeDouble:
		return columnDecodeFloat
	case TypeChar, TypeVarchar:
		return columnDecodeString
	}
	return columnDecodeGeneric
}

func makeColumnDecodeSpec(s *Schema, colIdx int) columnDecodeSpec {
	spec := columnDecodeSpec{idx: colIdx}
	if s != nil && colIdx >= 0 && colIdx < len(s.Columns) {
		spec.kind = columnDecodeKind(&s.Columns[colIdx])
	}
	return spec
}

// decodeColumnSpec decodes one column using the typed zero-boxing decoder for
// its storage kind. String columns copy into the caller's reusable scratch
// buffer before materializing the result string.
func decodeColumnSpec(s *Schema, spec columnDecodeSpec, raw []byte, strScratch *[]byte) (any, error) {
	switch spec.kind {
	case columnDecodeInt:
		v, isNull, err := DecodeInt64Column(s, spec.idx, raw)
		if err != nil {
			return nil, err
		}
		if isNull {
			return nil, nil
		}
		return v, nil
	case columnDecodeFloat:
		v, isNull, err := DecodeFloat64Column(s, spec.idx, raw)
		if err != nil {
			return nil, err
		}
		if isNull {
			return nil, nil
		}
		return v, nil
	case columnDecodeString:
		var dst []byte
		if strScratch != nil {
			dst = *strScratch
		}
		b, isNull, err := DecodeStringColumn(s, spec.idx, raw, dst)
		if err != nil {
			return nil, err
		}
		if isNull {
			return nil, nil
		}
		if strScratch != nil {
			*strScratch = b[:0]
		}
		return string(b), nil
	}
	return DecodeColumn(s, spec.idx, raw)
}

func decodeColumnSpecsInto(s *Schema, specs []columnDecodeSpec, raw []byte, dst []any, strScratch *[]byte) error {
	for i := range specs {
		v, err := decodeColumnSpec(s, specs[i], raw, strScratch)
		if err != nil {
			return err
		}
		dst[i] = v
	}
	return nil
}

// decodeSliceLease wraps the per-table pooled []any decode buffers so hot read
// paths can reuse scratch slices by column count without per-row allocation.
type decodeSliceLease struct {
	pool *sync.Pool
	buf  *anySliceBuf
}

func acquireDecodeSlice(t *Table, n int) decodeSliceLease {
	pool := t.decodeSlicePool()
	return decodeSliceLease{pool: pool, buf: getDecodeSlice(pool, n)}
}

func (l *decodeSliceLease) values() []any {
	if l == nil || l.buf == nil {
		return nil
	}
	return l.buf.s
}

func (l *decodeSliceLease) release() {
	if l == nil || l.buf == nil {
		return
	}
	putDecodeSlice(l.pool, l.buf)
	l.buf = nil
}

func decodePrunedRow(s *Schema, raw []byte, idx []int) ([]any, error) {
	if idx == nil {
		if len(raw) > 0 && raw[0] == StatusLive {
			return DecodeRowValues(s, raw, nil)
		}
		vals := make([]any, len(s.Columns))
		for i := range s.Columns {
			v, err := DecodeColumn(s, i, raw)
			if err != nil {
				return nil, err
			}
			vals[i] = v
		}
		return vals, nil
	}
	vals := make([]any, len(idx))
	for j, ci := range idx {
		if ci < 0 || ci >= len(s.Columns) {
			return nil, fmt.Errorf("column index %d out of range", ci)
		}
		var v any
		var err error
		switch columnDecodeKind(&s.Columns[ci]) {
		case columnDecodeInt:
			var isNull bool
			v, isNull, err = DecodeInt64Column(s, ci, raw)
			if isNull && err == nil {
				v = nil
			}
		case columnDecodeFloat:
			var isNull bool
			v, isNull, err = DecodeFloat64Column(s, ci, raw)
			if isNull && err == nil {
				v = nil
			}
		default:
			v, err = DecodeColumn(s, ci, raw)
		}
		if err != nil {
			return nil, err
		}
		vals[j] = v
	}
	return vals, nil
}

func (ctx *evalCtx) prunedColumns(s *Schema, alias string) []relColumn {
	keep := ctx.colPrune[alias]
	return schemaRelColumnsFor(s, alias, keep)
}

func schemaRelColumnsFor(s *Schema, alias string, keep map[string]bool) []relColumn {
	idx := pruningIndices(s, keep)
	if idx == nil {
		cols := make([]relColumn, len(s.Columns))
		for i, c := range s.Columns {
			cols[i] = relColumnFromSchemaCol(c, alias, s.Name)
		}
		return cols
	}
	cols := make([]relColumn, len(idx))
	for j, ci := range idx {
		c := s.Columns[ci]
		cols[j] = relColumnFromSchemaCol(c, alias, s.Name)
	}
	return cols
}
