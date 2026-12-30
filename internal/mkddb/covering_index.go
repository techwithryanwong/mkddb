package mkddb

import (
	"context"
	"errors"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// collectExprColumnNames adds every lowercase column name referenced in e to
// out. Subquery expressions are walked conservatively too.
func collectExprColumnNames(e query.Expr, out map[string]bool) {
	if e == nil {
		return
	}
	switch x := e.(type) {
	case *query.ColumnRef:
		if x.Name != "" {
			out[strings.ToLower(strings.Trim(x.Name, "`"))] = true
		}
	case *query.MatchExpr:
		for _, c := range x.Columns {
			collectExprColumnNames(c, out)
		}
		collectExprColumnNames(x.Against, out)
	case *query.SubqueryExpr:
		collectSelectColumnNames(x.Query, out)
	case *query.ExistsExpr:
		collectSelectColumnNames(x.Query, out)
	case *query.InExpr:
		collectExprColumnNames(x.X, out)
		for _, it := range x.List {
			collectExprColumnNames(it, out)
		}
		collectSelectColumnNames(x.Query, out)
	case *query.UnaryExpr:
		collectExprColumnNames(x.X, out)
	case *query.BinaryExpr:
		collectExprColumnNames(x.Left, out)
		collectExprColumnNames(x.Right, out)
	case *query.BetweenExpr:
		collectExprColumnNames(x.X, out)
		collectExprColumnNames(x.Low, out)
		collectExprColumnNames(x.High, out)
	case *query.IsNullExpr:
		collectExprColumnNames(x.X, out)
	case *query.LikeExpr:
		collectExprColumnNames(x.X, out)
		collectExprColumnNames(x.Pattern, out)
		collectExprColumnNames(x.Escape, out)
	case *query.MemberOfExpr:
		collectExprColumnNames(x.X, out)
		collectExprColumnNames(x.Set, out)
	case *query.CaseExpr:
		collectExprColumnNames(x.Operand, out)
		for _, w := range x.Whens {
			collectExprColumnNames(w.Cond, out)
			collectExprColumnNames(w.Value, out)
		}
		collectExprColumnNames(x.Else, out)
	case *query.FuncCall:
		for _, a := range x.Args {
			collectExprColumnNames(a, out)
		}
		for _, o := range x.OrderBy {
			collectExprColumnNames(o.Expr, out)
		}
		collectExprColumnNames(x.Limit, out)
	case *query.CastExpr:
		collectExprColumnNames(x.X, out)
	case *query.CollateExpr:
		collectExprColumnNames(x.X, out)
	case *query.IntervalExpr:
		collectExprColumnNames(x.Value, out)
	case *query.TupleExpr:
		for _, v := range x.Values {
			collectExprColumnNames(v, out)
		}
	case *query.RowExpr:
		for _, v := range x.Values {
			collectExprColumnNames(v, out)
		}
	case *query.ExtractExpr:
		collectExprColumnNames(x.X, out)
	case *query.TrimExpr:
		collectExprColumnNames(x.X, out)
		collectExprColumnNames(x.Rem, out)
	case *query.PositionExpr:
		collectExprColumnNames(x.Substr, out)
		collectExprColumnNames(x.Str, out)
	}
}

func collectSelectColumnNames(sel *query.Select, out map[string]bool) {
	if sel == nil {
		return
	}
	if sel.With != nil {
		for _, cte := range sel.With.CTEs {
			collectSelectColumnNames(cte.Query, out)
		}
	}
	for _, it := range sel.Items {
		collectExprColumnNames(it.Expr, out)
	}
	for _, c := range sel.Columns {
		out[strings.ToLower(strings.Trim(c, "`"))] = true
	}
	collectExprColumnNames(sel.Where, out)
	for _, g := range sel.GroupBy {
		collectExprColumnNames(g.Expr, out)
		if g.Column != "" {
			out[strings.ToLower(strings.Trim(g.Column, "`"))] = true
		}
	}
	collectExprColumnNames(sel.Having, out)
	for _, o := range sel.OrderBy {
		collectExprColumnNames(o.Expr, out)
		if o.Column != "" {
			out[strings.ToLower(strings.Trim(o.Column, "`"))] = true
		}
	}
	collectExprColumnNames(sel.LimitExpr, out)
	collectExprColumnNames(sel.OffsetExpr, out)
	for _, wd := range sel.Window {
		if wd.Spec != nil {
			for _, p := range wd.Spec.PartitionBy {
				collectExprColumnNames(p, out)
			}
			for _, o := range wd.Spec.OrderBy {
				collectExprColumnNames(o.Expr, out)
			}
		}
	}
	for _, u := range sel.Unions {
		collectSelectColumnNames(u.Select, out)
	}
}

// selectReferencedColumns returns all column names referenced anywhere in sel.
func selectReferencedColumns(sel *query.Select) map[string]bool {
	out := map[string]bool{}
	collectSelectColumnNames(sel, out)
	return out
}

// selectOutputColumnNames returns columns referenced by projection/ORDER items
// (used to ensure covered projections reconstruct exact values).
func selectOutputColumnNames(sel *query.Select) map[string]bool {
	out := map[string]bool{}
	if sel == nil {
		return out
	}
	for _, it := range sel.Items {
		collectExprColumnNames(it.Expr, out)
	}
	for _, c := range sel.Columns {
		out[strings.ToLower(strings.Trim(c, "`"))] = true
	}
	return out
}

func planIndexCols(plan *Plan) []*Column {
	if plan == nil {
		return nil
	}
	cols := plan.IndexCols
	if len(cols) == 0 && plan.IndexCol != nil {
		cols = []*Column{plan.IndexCol}
	}
	return cols
}

func indexColumnsCover(cols []*Column, needed map[string]bool) bool {
	if len(cols) == 0 {
		return false
	}
	set := make(map[string]bool, len(cols))
	for _, c := range cols {
		set[strings.ToLower(c.Name)] = true
	}
	for name := range needed {
		if !set[name] {
			return false
		}
	}
	return true
}

// indexColumnsNumericCoverage reports whether every needed column is present
// in cols and is numerically encoded (so tuple-decoded values reconstruct
// exact fixed-width schema values for output/projection).
func indexColumnsNumericCoverage(cols []*Column, needed map[string]bool) bool {
	if len(cols) == 0 {
		return false
	}
	byName := make(map[string]*Column, len(cols))
	for _, c := range cols {
		byName[strings.ToLower(c.Name)] = c
	}
	for name := range needed {
		c := byName[name]
		if c == nil || !columnNumericEncoding(c.Type) {
			return false
		}
	}
	return true
}

// buildCoveringRawRow synthesizes a fixed-width row buffer from decoded index
// tuple values so existing expression kernels can evaluate WHERE/projection
// without reading .fdb slots. Columns not present in the index are marked NULL.
func buildCoveringRawRow(s *Schema, cols []*Column, vals []any, buf []byte) ([]byte, error) {
	if s == nil {
		return nil, errors.New("nil schema")
	}
	if len(buf) != s.RowWidth {
		buf = make([]byte, s.RowWidth)
	} else {
		for i := range buf {
			buf[i] = 0
		}
	}
	buf[0] = StatusLive
	for i := range s.Columns {
		buf[1+i/8] |= 1 << uint(i%8)
	}
	for ci, c := range cols {
		idx := s.ColumnIndex(c.Name)
		if idx < 0 {
			continue
		}
		var v any
		if ci < len(vals) {
			v = vals[ci]
		}
		if v == nil {
			continue
		}
		col := &s.Columns[idx]
		enc, err := EncodeColumnValue(col, v)
		if err != nil {
			return nil, err
		}
		buf[1+idx/8] &^= 1 << uint(idx%8)
		if len(enc) >= col.Width {
			copy(buf[col.Offset:col.Offset+col.Width], enc[:col.Width])
		} else {
			copy(buf[col.Offset:col.Offset+len(enc)], enc)
		}
	}
	return buf, nil
}

// coveringPlanEntries fetches candidate entries in index order from a
// secondary or composite ordered index plan, including delta overlay entries.
// Returns nil,false when the plan cannot be served as a covering scan.
func (db *DB) coveringPlanEntries(plan *Plan, params []any) ([]secondaryIndexEntry, bool, error) {
	if plan == nil || plan.IndexKeySpec != nil && plan.IndexKeySpec.special {
		return nil, false, nil
	}
	cols := planIndexCols(plan)
	if len(cols) == 0 {
		return nil, false, nil
	}
	switch plan.Kind {
	case planSecondaryIndex:
		cache, err := db.secondaryIndexForLocked(plan.Schema.Name, cols)
		if err != nil {
			return nil, true, err
		}
		if cache == nil {
			return nil, false, nil
		}
		entries, err := db.secondaryIndexQueryEntries(cache, cols, plan.IndexConds, params, plan.ReverseIndexScan)
		if err != nil {
			return nil, true, err
		}
		db.noteIndexCandidateSlots(int64(len(entries)))
		return entries, true, nil
	case planCompositeIndex:
		oi, err := db.compositeOrderedIndexForLocked(plan.Schema, plan.CompositeGroup)
		if err != nil {
			return nil, true, err
		}
		if oi == nil {
			return nil, false, nil
		}
		entries, err := oi.rangeEntries(plan.IndexConds, params, plan.ReverseIndexScan)
		if err != nil {
			return nil, true, err
		}
		db.noteIndexCandidateSlots(int64(len(entries)))
		return entries, true, nil
	}
	return nil, false, nil
}

// execCoveringCountCtx counts rows matching a covering secondary-index plan
// purely from index tuples (zero fixed-row reads).
func (db *DB) execCoveringCountCtx(qctx context.Context, plan *Plan, params []any) (*ResultSet, error) {
	cols := planIndexCols(plan)
	entries, ok, err := db.coveringPlanEntries(plan, params)
	if err != nil {
		return nil, err
	}
	if !ok {
		// Caller only invokes this for covering plans; fall back to full scan.
		return nil, errors.New("covering count plan unavailable")
	}
	var count int64
	buf := make([]byte, plan.Schema.RowWidth)
	for i, ent := range entries {
		if i&255 == 0 {
			if qctx != nil {
				if err := qctx.Err(); err != nil {
					return nil, err
				}
			}
		}
		if plan.Where != nil {
			raw, berr := buildCoveringRawRow(plan.Schema, cols, ent.vals, buf)
			if berr != nil {
				return nil, berr
			}
			v, verr := evalRowExpr(plan.Where, plan.Schema, raw, params)
			if verr != nil {
				return nil, verr
			}
			truth, terr := truthyValue(v)
			if terr != nil {
				return nil, terr
			}
			if !truth {
				continue
			}
		}
		count++
	}
	return &ResultSet{
		Columns: []string{"COUNT(*)"},
		Rows:    [][]any{{count}},
		ColMeta: []ColumnMeta{{Name: "COUNT(*)", Type: ColumnType{Kind: TypeBigInt}, HasType: true}},
	}, nil
}

// collectGroupByColumnNames returns base column names referenced by GROUP BY.
func collectGroupByNames(sel *query.Select) map[string]bool {
	out := map[string]bool{}
	if sel == nil {
		return out
	}
	for _, g := range sel.GroupBy {
		e := g.Expr
		if e == nil && g.Column != "" {
			e = &query.ColumnRef{Name: g.Column}
		}
		collectExprColumnNames(e, out)
	}
	return out
}
