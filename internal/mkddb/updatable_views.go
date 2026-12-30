package mkddb

import (
	"fmt"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

type updatableViewInfo struct {
	base       string
	viewCols   []string // view-exposed column names in output order
	baseCols   []string // base column for each view column
	viewByName map[string]string
	where      query.Expr
}

// resolveUpdatableViewLocked checks whether name refers to a simple updatable
// single-table view (no aggregates, DISTINCT, GROUP BY, window, union, limit).
func (db *DB) resolveUpdatableViewLocked(name string) (*updatableViewInfo, bool, error) {
	key := strings.ToLower(strings.TrimSpace(name))
	if i := strings.LastIndexByte(key, '.'); i >= 0 {
		key = key[i+1:]
	}
	v, ok := db.views[key]
	if !ok {
		return nil, false, nil
	}
	st, err := query.Parse(v.QuerySQL)
	if err != nil {
		return nil, true, fmt.Errorf("view %s: %w", key, err)
	}
	if st.Kind != "select" || st.Select == nil {
		return nil, true, fmt.Errorf("The target table %s of the %s is not updatable", key, "")
	}
	sel := st.Select
	if len(sel.GroupBy) > 0 || sel.Having != nil || len(sel.Window) > 0 || len(sel.Unions) > 0 ||
		sel.With != nil || sel.WithRollup || sel.Limit != nil || sel.Offset != nil ||
		sel.LimitExpr != nil || sel.OffsetExpr != nil || sel.Into != nil {
		return nil, true, fmt.Errorf("The target table %s of the view is not updatable", key)
	}
	for _, mod := range sel.Modifiers {
		if strings.EqualFold(mod, "DISTINCT") || strings.EqualFold(mod, "DISTINCTROW") {
			return nil, true, fmt.Errorf("The target table %s of the view is not updatable", key)
		}
	}
	var tn *query.TableName
	if sel.From != nil {
		tn, _ = sel.From.(*query.TableName)
	}
	if tn == nil && sel.Table != "" {
		tn = &query.TableName{Name: sel.Table}
	}
	if tn == nil {
		return nil, true, fmt.Errorf("The target table %s of the view is not updatable", key)
	}
	// Nested views are not supported as updatable targets.
	base := cleanTableToken(tn.Name)
	if _, nested := db.views[base]; nested {
		return nil, true, fmt.Errorf("The target table %s of the view is not updatable", key)
	}
	schema, err := db.tableSchemaLocked(base)
	if err != nil {
		return nil, true, fmt.Errorf("The target table %s of the view is not updatable: %w", key, err)
	}
	alias := base
	if tn.HasAlias && tn.Alias != "" {
		alias = strings.ToLower(tn.Alias)
	}
	info := &updatableViewInfo{base: base, viewByName: map[string]string{}}
	addCol := func(viewName, baseCol string) error {
		if schema.ColumnIndex(baseCol) < 0 {
			return fmt.Errorf("Unknown column '%s' in view %s", baseCol, key)
		}
		vn := strings.ToLower(viewName)
		info.viewCols = append(info.viewCols, vn)
		info.baseCols = append(info.baseCols, baseCol)
		info.viewByName[vn] = baseCol
		return nil
	}
	items := sel.Items
	if len(items) == 0 {
		if sel.Star {
			items = []query.SelectItem{{Star: true}}
		} else {
			for _, c := range sel.Columns {
				items = append(items, query.SelectItem{Expr: &query.ColumnRef{Name: c}})
			}
		}
	}
	for _, it := range items {
		if it.Star {
			for _, c := range schema.Columns {
				if err := addCol(c.Name, c.Name); err != nil {
					return nil, true, err
				}
			}
			continue
		}
		cr, ok := it.Expr.(*query.ColumnRef)
		if !ok {
			return nil, true, fmt.Errorf("The target table %s of the view is not updatable", key)
		}
		bc := strings.ToLower(cr.Name)
		if schema.ColumnIndex(bc) < 0 {
			return nil, true, fmt.Errorf("View %s references unknown column %s", key, cr.Name)
		}
		outName := bc
		if it.HasAlias && it.Alias != "" {
			outName = strings.ToLower(it.Alias)
		}
		if err := addCol(outName, bc); err != nil {
			return nil, true, err
		}
	}
	if len(v.Columns) > 0 {
		if len(v.Columns) > len(info.baseCols) {
			return nil, true, fmt.Errorf("View %s has more column names than columns", key)
		}
		for i, cn := range v.Columns {
			info.viewCols[i] = strings.ToLower(cn)
		}
		// Rebuild name map with explicit view column list.
		info.viewByName = map[string]string{}
		for i := range info.baseCols {
			if i < len(info.viewCols) {
				info.viewByName[info.viewCols[i]] = info.baseCols[i]
			}
		}
	}
	where := sel.Where
	if where != nil {
		where = stripViewQualifiers(where, alias, base).(query.Expr)
	}
	info.where = where
	return info, true, nil
}

// stripViewQualifiers removes view/table alias qualifiers from an expression
// tree so a view WHERE predicate can be merged into a DML statement against
// the base table.
func stripViewQualifiers(e query.Expr, alias, base string) query.Expr {
	if e == nil {
		return nil
	}
	switch x := e.(type) {
	case *query.ColumnRef:
		if len(x.Qualifiers) > 0 {
			q := strings.ToLower(x.Qualifiers[len(x.Qualifiers)-1])
			if q == alias || q == base {
				cp := *x
				cp.Qualifiers = nil
				return &cp
			}
		}
		return x
	case *query.BinaryExpr:
		return &query.BinaryExpr{Op: x.Op, Left: stripViewQualifiers(x.Left, alias, base), Right: stripViewQualifiers(x.Right, alias, base)}
	case *query.UnaryExpr:
		return &query.UnaryExpr{Op: x.Op, X: stripViewQualifiers(x.X, alias, base)}
	case *query.BetweenExpr:
		return &query.BetweenExpr{X: stripViewQualifiers(x.X, alias, base), Low: stripViewQualifiers(x.Low, alias, base), High: stripViewQualifiers(x.High, alias, base), Not: x.Not}
	case *query.InExpr:
		cp := *x
		cp.X = stripViewQualifiers(x.X, alias, base)
		cp.List = make([]query.Expr, len(x.List))
		for i, it := range x.List {
			cp.List[i] = stripViewQualifiers(it, alias, base)
		}
		return &cp
	case *query.IsNullExpr:
		return &query.IsNullExpr{X: stripViewQualifiers(x.X, alias, base), What: x.What, Not: x.Not}
	case *query.LikeExpr:
		return &query.LikeExpr{X: stripViewQualifiers(x.X, alias, base), Pattern: stripViewQualifiers(x.Pattern, alias, base), Escape: stripViewQualifiers(x.Escape, alias, base), Op: x.Op, Not: x.Not}
	case *query.CaseExpr:
		cp := query.CaseExpr{Operand: stripViewQualifiers(x.Operand, alias, base), Else: stripViewQualifiers(x.Else, alias, base)}
		for _, w := range x.Whens {
			cp.Whens = append(cp.Whens, query.CaseWhen{Cond: stripViewQualifiers(w.Cond, alias, base), Value: stripViewQualifiers(w.Value, alias, base)})
		}
		return &cp
	case *query.CastExpr:
		cp := *x
		cp.X = stripViewQualifiers(x.X, alias, base)
		return &cp
	case *query.FuncCall:
		cp := *x
		cp.Args = make([]query.Expr, len(x.Args))
		for i, a := range x.Args {
			cp.Args[i] = stripViewQualifiers(a, alias, base)
		}
		return &cp
	case *query.TupleExpr:
		cp := *x
		cp.Values = make([]query.Expr, len(x.Values))
		for i, v := range x.Values {
			cp.Values[i] = stripViewQualifiers(v, alias, base)
		}
		return &cp
	case *query.RowExpr:
		cp := *x
		cp.Values = make([]query.Expr, len(x.Values))
		for i, v := range x.Values {
			cp.Values[i] = stripViewQualifiers(v, alias, base)
		}
		return &cp
	case *query.CollateExpr:
		cp := *x
		cp.X = stripViewQualifiers(x.X, alias, base)
		return &cp
	case *query.MemberOfExpr:
		cp := *x
		cp.X = stripViewQualifiers(x.X, alias, base)
		cp.Set = stripViewQualifiers(x.Set, alias, base)
		return &cp
	case *query.ExtractExpr:
		cp := *x
		cp.X = stripViewQualifiers(x.X, alias, base)
		return &cp
	case *query.TrimExpr:
		cp := *x
		cp.X = stripViewQualifiers(x.X, alias, base)
		cp.Rem = stripViewQualifiers(x.Rem, alias, base)
		return &cp
	case *query.PositionExpr:
		cp := *x
		cp.Substr = stripViewQualifiers(x.Substr, alias, base)
		cp.Str = stripViewQualifiers(x.Str, alias, base)
		return &cp
	}
	return e
}

// rewriteViewExpr maps view column identifiers back to base columns and strips
// view/table qualifiers.
func (v *updatableViewInfo) rewriteViewExpr(e query.Expr, viewQual string) query.Expr {
	if e == nil {
		return nil
	}
	switch x := e.(type) {
	case *query.ColumnRef:
		cp := *x
		if len(cp.Qualifiers) > 0 {
			q := strings.ToLower(cp.Qualifiers[len(cp.Qualifiers)-1])
			if q == viewQual || q == v.base {
				cp.Qualifiers = nil
			}
		}
		if bc, ok := v.viewByName[strings.ToLower(cp.Name)]; ok {
			cp.Name = bc
		}
		return &cp
	case *query.BinaryExpr:
		return &query.BinaryExpr{Op: x.Op, Left: v.rewriteViewExpr(x.Left, viewQual), Right: v.rewriteViewExpr(x.Right, viewQual)}
	case *query.UnaryExpr:
		return &query.UnaryExpr{Op: x.Op, X: v.rewriteViewExpr(x.X, viewQual)}
	case *query.BetweenExpr:
		return &query.BetweenExpr{X: v.rewriteViewExpr(x.X, viewQual), Low: v.rewriteViewExpr(x.Low, viewQual), High: v.rewriteViewExpr(x.High, viewQual), Not: x.Not}
	case *query.InExpr:
		cp := *x
		cp.X = v.rewriteViewExpr(x.X, viewQual)
		cp.List = make([]query.Expr, len(x.List))
		for i, it := range x.List {
			cp.List[i] = v.rewriteViewExpr(it, viewQual)
		}
		return &cp
	case *query.IsNullExpr:
		return &query.IsNullExpr{X: v.rewriteViewExpr(x.X, viewQual), What: x.What, Not: x.Not}
	case *query.LikeExpr:
		return &query.LikeExpr{X: v.rewriteViewExpr(x.X, viewQual), Pattern: v.rewriteViewExpr(x.Pattern, viewQual), Escape: v.rewriteViewExpr(x.Escape, viewQual), Op: x.Op, Not: x.Not}
	case *query.CaseExpr:
		cp := query.CaseExpr{Operand: v.rewriteViewExpr(x.Operand, viewQual), Else: v.rewriteViewExpr(x.Else, viewQual)}
		for _, w := range x.Whens {
			cp.Whens = append(cp.Whens, query.CaseWhen{Cond: v.rewriteViewExpr(w.Cond, viewQual), Value: v.rewriteViewExpr(w.Value, viewQual)})
		}
		return &cp
	case *query.CastExpr:
		cp := *x
		cp.X = v.rewriteViewExpr(x.X, viewQual)
		return &cp
	case *query.FuncCall:
		cp := *x
		cp.Args = make([]query.Expr, len(x.Args))
		for i, a := range x.Args {
			cp.Args[i] = v.rewriteViewExpr(a, viewQual)
		}
		return &cp
	case *query.TupleExpr:
		cp := *x
		cp.Values = make([]query.Expr, len(x.Values))
		for i, val := range x.Values {
			cp.Values[i] = v.rewriteViewExpr(val, viewQual)
		}
		return &cp
	case *query.RowExpr:
		cp := *x
		cp.Values = make([]query.Expr, len(x.Values))
		for i, val := range x.Values {
			cp.Values[i] = v.rewriteViewExpr(val, viewQual)
		}
		return &cp
	case *query.CollateExpr:
		cp := *x
		cp.X = v.rewriteViewExpr(x.X, viewQual)
		return &cp
	}
	return e
}

func andExpr(a, b query.Expr) query.Expr {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return &query.BinaryExpr{Op: "AND", Left: a, Right: b}
}

func (v *updatableViewInfo) mapColumn(col string) (string, error) {
	cn := strings.ToLower(col)
	if i := strings.LastIndexByte(cn, '.'); i >= 0 {
		cn = cn[i+1:]
	}
	if base, ok := v.viewByName[cn]; ok {
		return base, nil
	}
	return "", fmt.Errorf("Unknown column '%s' in view", col)
}

func (v *updatableViewInfo) mapAssignments(as []query.Assignment) ([]query.Assignment, error) {
	out := make([]query.Assignment, len(as))
	for i, a := range as {
		bc, err := v.mapColumn(a.Column)
		if err != nil {
			return nil, err
		}
		out[i] = query.Assignment{Column: bc, Expr: a.Expr}
	}
	return out, nil
}
