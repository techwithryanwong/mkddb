package mkddb

import (
	"sort"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

func collectAggFuncsForStream(e query.Expr, out *[]*query.FuncCall) bool {
	if e == nil {
		return true
	}
	switch x := e.(type) {
	case *query.FuncCall:
		name := strings.ToUpper(strings.TrimSpace(x.Name))
		if funcIsAggregate(name) {
			if x.Over != nil {
				return false
			}
			switch name {
			case "SUM", "AVG", "COUNT", "MIN", "MAX":
			default:
				return false
			}
			*out = append(*out, x)
			return true
		}
		for _, a := range x.Args {
			if !collectAggFuncsForStream(a, out) {
				return false
			}
		}
	case *query.ExistsExpr, *query.SubqueryExpr:
		return false
	case *query.InExpr:
		if x.Query != nil {
			return false
		}
		if !collectAggFuncsForStream(x.X, out) {
			return false
		}
		for _, it := range x.List {
			if !collectAggFuncsForStream(it, out) {
				return false
			}
		}
	case *query.UnaryExpr:
		return collectAggFuncsForStream(x.X, out)
	case *query.BinaryExpr:
		return collectAggFuncsForStream(x.Left, out) && collectAggFuncsForStream(x.Right, out)
	case *query.BetweenExpr:
		return collectAggFuncsForStream(x.X, out) && collectAggFuncsForStream(x.Low, out) && collectAggFuncsForStream(x.High, out)
	case *query.IsNullExpr:
		return collectAggFuncsForStream(x.X, out)
	case *query.LikeExpr:
		return collectAggFuncsForStream(x.X, out) && collectAggFuncsForStream(x.Pattern, out) && collectAggFuncsForStream(x.Escape, out)
	case *query.CaseExpr:
		if !collectAggFuncsForStream(x.Operand, out) || !collectAggFuncsForStream(x.Else, out) {
			return false
		}
		for _, w := range x.Whens {
			if !collectAggFuncsForStream(w.Cond, out) || !collectAggFuncsForStream(w.Value, out) {
				return false
			}
		}
	case *query.CastExpr:
		return collectAggFuncsForStream(x.X, out)
	case *query.CollateExpr:
		return collectAggFuncsForStream(x.X, out)
	case *query.IntervalExpr:
		return collectAggFuncsForStream(x.Value, out)
	case *query.ExtractExpr:
		return collectAggFuncsForStream(x.X, out)
	case *query.TrimExpr:
		return collectAggFuncsForStream(x.Rem, out) && collectAggFuncsForStream(x.X, out)
	case *query.PositionExpr:
		return collectAggFuncsForStream(x.Substr, out) && collectAggFuncsForStream(x.Str, out)
	case *query.TupleExpr:
		for _, it := range x.Values {
			if !collectAggFuncsForStream(it, out) {
				return false
			}
		}
	case *query.RowExpr:
		for _, it := range x.Values {
			if !collectAggFuncsForStream(it, out) {
				return false
			}
		}
	case *query.MemberOfExpr:
		return collectAggFuncsForStream(x.X, out) && collectAggFuncsForStream(x.Set, out)
	}
	return true
}

type streamGroupEntry struct {
	key     string
	keyVals []any
	repVals []any
	repIdx  int
	states  []*streamAggState
}

// buildGroupsStreaming groups the filtered input using one-pass stream
// aggregate accumulators, avoiding per-row group storage and per-row
// evalAggregate loops for general joins, left joins, CTEs, and expression keys.
func (ctx *evalCtx) buildGroupsStreaming(src *relation, filtered []*rowCtx, sel *query.Select, hasAgg bool) ([]*evalCtx, bool, error) {
	if ctx == nil || sel == nil || len(sel.Window) > 0 || sel.WithRollup {
		return nil, false, nil
	}
	if ctx.db != nil && (ctx.db.selectNeedsGeneralCollation(sel) || selectHasEnumOrSetSemantics(ctx.db, sel)) {
		return nil, false, nil
	}
	var aggFuncs []*query.FuncCall
	for _, it := range sel.Items {
		if it.Star || it.Expr == nil || exprContainsSubquery(it.Expr) {
			return nil, false, nil
		}
		if !collectAggFuncsForStream(it.Expr, &aggFuncs) {
			return nil, false, nil
		}
	}
	if sel.Having != nil {
		if exprContainsSubquery(sel.Having) || !collectAggFuncsForStream(sel.Having, &aggFuncs) {
			return nil, false, nil
		}
	}
	for _, o := range sel.OrderBy {
		e := o.Expr
		if e == nil {
			e = &query.ColumnRef{Name: o.Column}
		}
		if exprContainsSubquery(e) || !collectAggFuncsForStream(e, &aggFuncs) {
			return nil, false, nil
		}
	}
	for _, g := range sel.GroupBy {
		e := g.Expr
		if e == nil && g.Column != "" {
			e = &query.ColumnRef{Name: g.Column}
		}
		if exprContainsSubquery(e) || exprHasAggregate(e) {
			return nil, false, nil
		}
	}
	if len(aggFuncs) == 0 && len(sel.GroupBy) == 0 {
		return nil, false, nil
	}
	if len(aggFuncs) > 1 {
		seen := map[*query.FuncCall]bool{}
		ded := aggFuncs[:0]
		for _, fc := range aggFuncs {
			if seen[fc] {
				continue
			}
			seen[fc] = true
			ded = append(ded, fc)
		}
		aggFuncs = ded
	}

	probeRC := &rowCtx{rel: src}
	if len(filtered) > 0 {
		probeRC = &rowCtx{rel: src, vals: filtered[0].vals, idx: filtered[0].idx}
	} else {
		probeRC = &rowCtx{rel: src, vals: make([]any, len(src.cols))}
	}
	probeEnv := ctx.withRow(probeRC)
	groupExprs := make([]query.Expr, len(sel.GroupBy))
	groupColls := make([]string, len(sel.GroupBy))
	groupTypes := make([]ColumnType, len(sel.GroupBy))
	groupDirect := make([]int, len(sel.GroupBy))
	for i, g := range sel.GroupBy {
		e := resolveGroupByExpr(sel, g, src)
		groupExprs[i] = e
		groupDirect[i] = -1
		if cr, ok := e.(*query.ColumnRef); ok {
			if idx, amb, found := findColumnInRel(src, cr); !amb && found {
				groupDirect[i] = idx
			}
		}
		coll, err := probeEnv.collationFor(e)
		if err != nil {
			return nil, false, nil
		}
		groupColls[i] = coll
		groupTypes[i] = resolveSortExprType(src, nil, []*evalCtx{probeEnv}, e)
	}

	initStates := func() []*streamAggState {
		states := make([]*streamAggState, len(aggFuncs))
		for i, fc := range aggFuncs {
			st, ok := newStreamAggState(fc)
			if !ok {
				return nil
			}
			if ctx.db != nil {
				st.divInc = ctx.db.divPrecisionIncrement()
			}
			if len(fc.Args) == 1 {
				if p, s, dok := probeEnv.exprDecimalTypeInfo(fc.Args[0]); dok {
					st.argDec = true
					st.argPrec = p
					st.argScale = s
				}
			}
			states[i] = st
		}
		return states
	}
	if initStates == nil {
		return nil, false, nil
	}
	groups := map[string]*streamGroupEntry{}
	var groupKeys []string
	rc := &rowCtx{rel: src}
	env := ctx.withRow(rc)
	keyVals := make([]any, len(groupExprs))
	for _, fr := range filtered {
		if err := ctx.checkBudget(); err != nil {
			return nil, true, err
		}
		rc.rel = src
		rc.vals = fr.vals
		rc.idx = fr.idx
		env.aliases = nil
		for i, e := range groupExprs {
			if di := groupDirect[i]; di >= 0 && di < len(fr.vals) {
				keyVals[i] = fr.vals[di]
				continue
			}
			v, err := evalE(env, e)
			if err != nil {
				return nil, true, err
			}
			keyVals[i] = v
		}
		key := valuesEqualKeyCollated(keyVals, groupColls)
		g := groups[key]
		if g == nil {
			g = &streamGroupEntry{
				key: key, keyVals: append([]any(nil), keyVals...),
				repVals: fr.vals, repIdx: fr.idx,
				states: initStates(),
			}
			if g.states == nil {
				return nil, false, nil
			}
			groups[key] = g
			groupKeys = append(groupKeys, key)
		}
		for _, st := range g.states {
			if st != nil {
				if err := st.update(env); err != nil {
					return nil, true, err
				}
			}
		}
	}
	if len(groups) == 0 && hasAgg && len(sel.GroupBy) == 0 {
		g := &streamGroupEntry{states: initStates()}
		if g.states == nil {
			return nil, false, nil
		}
		groups[""] = g
		groupKeys = append(groupKeys, "")
	}
	if len(sel.OrderBy) == 0 {
		// Group-column ordering is only material for queries without an
		// explicit ORDER BY; otherwise the final sort establishes output order.
		sort.SliceStable(groupKeys, func(i, j int) bool {
			a, b := groups[groupKeys[i]], groups[groupKeys[j]]
			for k := range groupColls {
				av, bv := a.keyVals[k], b.keyVals[k]
				if isEnumOrSetType(groupTypes[k]) {
					av = coerceEnumSortKey(groupTypes[k], av)
					bv = coerceEnumSortKey(groupTypes[k], bv)
				}
				cmp, hasNull, err := compareSQLWithCollation(av, bv, groupColls[k])
				if err != nil || hasNull {
					if hasNull {
						if av == nil && bv == nil {
							continue
						}
						return av == nil
					}
					continue
				}
				if cmp != 0 {
					return cmp < 0
				}
			}
			return false
		})
	}
	out := make([]*evalCtx, 0, len(groupKeys))
	for _, k := range groupKeys {
		g := groups[k]
		vals := g.repVals
		if vals == nil {
			vals = make([]any, len(src.cols))
		}
		rcCopy := rowCtx{rel: src, vals: vals, idx: g.repIdx}
		genv := ctx.withRow(&rcCopy)
		if len(aggFuncs) > 0 {
			aggMap := make(map[*query.FuncCall]any, len(aggFuncs))
			for i, fc := range aggFuncs {
				aggMap[fc] = g.states[i].finalize()
			}
			genv.streamAgg = aggMap
		}
		out = append(out, genv)
	}
	if ctx.db != nil && ctx.db.core != nil {
		ctx.db.core.streamGroupsBuilt.Add(1)
	}
	return out, true, nil
}
