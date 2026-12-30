package mkddb

import (
	"sort"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// tryFastJoinAggregateSelect streams an inner equality join between two base
// tables into grouped aggregate accumulators. The right table is loaded into a
// hash map; the left table is scanned row-by-row without materializing joined
// rows, keeping memory proportional to the smaller table plus group count.
func (ctx *evalCtx) tryFastJoinAggregateSelect(sel *query.Select) (*relation, bool, error) {
	if selectHasEnumOrSetSemantics(ctx.db, sel) {
		return nil, false, nil
	}
	if sel == nil || sel.With != nil || len(sel.Unions) > 0 || sel.Into != nil ||
		sel.Star || sel.CountStar || sel.WithRollup || len(sel.Window) > 0 ||
		selectIsDistinct(sel) || len(sel.Items) == 0 || !selHasAggregate(sel) {
		return nil, false, nil
	}
	j, ok := sel.From.(*query.JoinedTable)
	if !ok || j.Natural || strings.Contains(strings.ToUpper(j.JoinType), "NATURAL") {
		return nil, false, nil
	}
	jt := strings.ToUpper(strings.TrimSpace(j.JoinType))
	if jt == "LEFT JOIN" || jt == "LEFT OUTER JOIN" || jt == "RIGHT JOIN" || jt == "RIGHT OUTER JOIN" || jt == "LEFT" || jt == "RIGHT" || jt == "FULL JOIN" {
		return nil, false, nil
	}
	if j.On == nil || len(j.Using) > 0 {
		return nil, false, nil
	}
	ltn, lok := j.Left.(*query.TableName)
	rtn, rok := j.Right.(*query.TableName)
	if !lok || !rok || len(ltn.ColumnAliases) > 0 || len(rtn.ColumnAliases) > 0 {
		return nil, false, nil
	}
	var winFuncs []*query.FuncCall
	for _, it := range sel.Items {
		if it.Star {
			return nil, false, nil
		}
		collectWindowFuncs(it.Expr, &winFuncs)
	}
	for _, o := range sel.OrderBy {
		if o.Expr != nil {
			collectWindowFuncs(o.Expr, &winFuncs)
		}
	}
	collectWindowFuncs(sel.Having, &winFuncs)
	if len(winFuncs) > 0 {
		return nil, false, nil
	}
	if ctx.db == nil {
		return nil, false, nil
	}
	// Resolve both base tables and reject CTEs/views/dual.
	resolve := func(tn *query.TableName) (*Table, string, bool) {
		name := strings.ToLower(tn.Name)
		alias := name
		if tn.HasAlias && tn.Alias != "" {
			alias = strings.ToLower(tn.Alias)
		}
		if name == "dual" {
			return nil, "", false
		}
		if _, exists := ctx.ctes[name]; exists {
			return nil, "", false
		}
		if _, exists := ctx.db.views[name]; exists {
			return nil, "", false
		}
		t, err := ctx.db.table(name)
		if err != nil {
			return nil, "", false
		}
		return t, alias, true
	}
	lt, lalias, ok1 := resolve(ltn)
	rt, ralias, ok2 := resolve(rtn)
	if !ok1 || !ok2 {
		return nil, false, nil
	}
	lkeep, ok := ctx.colPrune[lalias]
	if !ok || lkeep == nil {
		return nil, false, nil
	}
	rkeep, ok := ctx.colPrune[ralias]
	if !ok || rkeep == nil {
		return nil, false, nil
	}
	ls, rs := lt.Schema, rt.Schema

	// Build pruned column relations and resolve group columns against the join.
	lrel := &relation{cols: schemaRelColumnsFor(ls, lalias, lkeep)}
	rrel := &relation{cols: schemaRelColumnsFor(rs, ralias, rkeep)}
	combinedCols := append(append([]relColumn(nil), lrel.cols...), rrel.cols...)
	combinedRel := &relation{cols: combinedCols}

	groupNames := map[string]bool{}
	type gSpec struct {
		name string
		idx  int
	}
	var groupCols []gSpec
	for _, g := range sel.GroupBy {
		var ref *query.ColumnRef
		if e, ok := g.Expr.(*query.ColumnRef); ok {
			ref = e
		} else if g.Expr == nil && g.Column != "" {
			ref = &query.ColumnRef{Name: g.Column}
		} else {
			return nil, false, nil
		}
		ci, amb, found := findColumnInRel(combinedRel, ref)
		if amb || !found {
			return nil, false, nil
		}
		cn := strings.ToLower(ref.Name)
		if groupNames[cn] {
			continue
		}
		groupNames[cn] = true
		groupCols = append(groupCols, gSpec{name: cn, idx: ci})
	}

	aliasNames := map[string]bool{}
	for _, it := range sel.Items {
		if it.HasAlias && it.Alias != "" {
			aliasNames[strings.ToLower(it.Alias)] = true
		} else {
			aliasNames[strings.ToLower(exprDisplayName(it.Expr))] = true
		}
	}
	w := aggFastWalker{allowedCols: groupNames, aggIdx: map[*query.FuncCall]bool{}}
	w.allowedCols = map[string]bool{}
	for k := range groupNames {
		w.allowedCols[k] = true
	}
	for _, it := range sel.Items {
		w.visit(it.Expr, false)
	}
	if w.ineligible {
		return nil, false, nil
	}
	// ORDER BY may reference select aliases in addition to grouped columns.
	w.hasAlias = true
	w.aliasOnly = aliasNames
	for _, o := range sel.OrderBy {
		if o.Expr != nil {
			w.visit(o.Expr, false)
		} else if o.Column != "" {
			w.visit(&query.ColumnRef{Name: o.Column}, false)
		}
	}
	hw := w
	hw.hasAlias = true
	hw.aliasOnly = aliasNames
	hw.visit(sel.Having, false)
	if w.ineligible || hw.ineligible || len(hw.aggs) == 0 {
		return nil, false, nil
	}
	aggFuncs := hw.aggs

	// Validate that the ON condition has at least one equality key before we
	// mutate predicate-pushdown state (falling back leaves evalSelectCore to
	// perform pushdown itself).
	if buildJoinHashPlan(ctx, j, nil, lrel, &relation{cols: rrel.cols}) == nil {
		return nil, false, nil
	}
	ctx.setupSelectWherePushdown(sel.From, sel.Where)
	ctx.pushJoinOnPredicates(j)
	leftPush := map[query.Expr]bool{}
	rightPush := map[query.Expr]bool{}
	for _, e := range ctx.pushedFor(lalias) {
		leftPush[e] = true
	}
	for _, e := range ctx.pushedFor(ralias) {
		rightPush[e] = true
	}
	// Predicates pushed to a materialized leaf are already applied; only keep
	// them for evaluation when the corresponding side is probed on demand.
	var residualProbe, residualHash []query.Expr
	for _, conj := range splitAndConjuncts(sel.Where) {
		if leftPush[conj] && rightPush[conj] {
			continue
		}
		if !leftPush[conj] {
			residualProbe = append(residualProbe, conj)
		}
		if !leftPush[conj] && !rightPush[conj] {
			residualHash = append(residualHash, conj)
		}
	}
	whereProbe := combineConjunctExprs(residualProbe)
	whereHash := combineConjunctExprs(residualHash)
	leftMeta := &rightTableMeta{t: lt, s: ls, alias: lalias, rel: lrel, keep: lkeep, idx: pruningIndices(ls, lkeep), pushed: ctx.pushedFor(lalias)}
	rightMeta := &rightTableMeta{t: rt, s: rs, alias: ralias, rel: rrel, keep: rkeep, idx: pruningIndices(rs, rkeep), pushed: ctx.pushedFor(ralias)}
	leftRel, lerr := ctx.materializeMetaBase(leftMeta)
	if lerr != nil {
		return nil, true, lerr
	}

	specs, err := expandSelectItems(combinedRel, sel)
	if err != nil {
		return nil, false, nil
	}
	outCols := make([]relColumn, len(specs))
	for i, sp := range specs {
		outCols[i] = relColumn{Name: sp.name}
		applyOutputColumnType(ctx, &outCols[i], combinedRel, sp)
	}
	initStates := func() []*streamAggState {
		states := make([]*streamAggState, len(aggFuncs))
		for i, fc := range aggFuncs {
			st, _ := newStreamAggState(fc)
			st.divInc = ctx.db.divPrecisionIncrement()
			if len(fc.Args) == 1 {
				if arg, ok := exprColumnTypeForSource(combinedRel, fc.Args[0]); ok && arg.Kind == TypeDecimal {
					st.argDec, st.argPrec, st.argScale = true, arg.Precision, arg.Scale
				}
			}
			states[i] = st
		}
		return states
	}
	groups := map[string]*streamAggGroup{}
	groupOrder := []string{}
	ensureGroup := func(keyVals []any) *streamAggGroup {
		k := valuesEqualKey(keyVals)
		g, ok := groups[k]
		if !ok {
			g = &streamAggGroup{keyVals: append([]any(nil), keyVals...), states: initStates()}
			groups[k] = g
			groupOrder = append(groupOrder, k)
		}
		return g
	}
	if len(sel.GroupBy) == 0 {
		ensureGroup(nil)
	}
	// Reusable join-row evaluation state to avoid per-row allocations.
	combinedVals := make([]any, len(combinedCols))
	rc := &rowCtx{rel: combinedRel, vals: combinedVals}
	env := ctx.withRow(rc)
	where := whereProbe
	joinMethod := "hash_join"
	gkeyBuf := make([]any, len(groupCols))

	// Try the optimizer-selected index nested-loop path first: probe the right
	// index per left row and stream matching tuples straight into accumulators.
	var probe *indexJoinProbe
	if j.PlanMethod == "index_nested_loop" {
		var perr error
		probe, perr = buildIndexJoinProbe(ctx, j, nil, leftRel, rightMeta)
		if perr != nil {
			return nil, true, perr
		}
	}
	// Evaluate residual ON/filter predicates on the combined joined row.
	acceptJoined := func(lrow, rrow []any) (bool, error) {
		copy(combinedVals[:len(lrel.cols)], lrow)
		copy(combinedVals[len(lrel.cols):], rrow)
		rc.vals = combinedVals
		rc.idx = -1
		if probe != nil {
			for _, re := range probe.residual {
				v, herr := evalE(env, re)
				if herr != nil {
					return false, herr
				}
				okv, terr := truthySQL(v)
				if terr != nil {
					return false, terr
				}
				if !okv {
					return false, nil
				}
			}
		}
		if where != nil {
			wv, werr := evalE(env, where)
			if werr != nil {
				return false, werr
			}
			okv, terr := truthySQL(wv)
			if terr != nil {
				return false, terr
			}
			if !okv {
				return false, nil
			}
		}
		var gkey []any
		if len(groupCols) > 0 {
			for gi, gc := range groupCols {
				gkeyBuf[gi] = combinedVals[gc.idx]
			}
			gkey = gkeyBuf
		}
		g := ensureGroup(gkey)
		for _, st := range g.states {
			if uerr := st.update(env); uerr != nil {
				return false, uerr
			}
		}
		return true, nil
	}

	if probe != nil {
		joinMethod = "index_nested_loop"
		var bits uint64
		for _, lrow := range leftRel.rows {
			bits++
			if bits&255 == 0 {
				if err := ctx.checkBudgetNow(); err != nil {
					return nil, true, err
				}
			}
			perr := probe.probe(ctx, lrow, func(slot uint64, rvals []any) error {
				_, herr := acceptJoined(lrow, rvals)
				return herr
			})
			if perr != nil {
				return nil, true, perr
			}
		}
	} else {
		where = whereHash
		rightRel, rerr := ctx.materializeMetaBase(rightMeta)
		if rerr != nil {
			return nil, true, rerr
		}
		rrel = rightRel
		combinedRel.cols = append(append([]relColumn(nil), lrel.cols...), rrel.cols...)
		hp := buildJoinHashPlan(ctx, j, nil, lrel, rrel)
		if hp == nil {
			return nil, false, nil
		}
		keyVals := make([]any, len(hp.keys))
		var keyRC *rowCtx
		var keyEnv *evalCtx
		if joinPlanHasExprKeys(hp.keys) {
			keyRC = &rowCtx{rel: lrel, vals: nil, idx: -1}
			keyEnv = ctx.withRow(keyRC)
		}
		var bits uint64
		for _, lrow := range leftRel.rows {
			bits++
			if bits&255 == 0 {
				if err := ctx.checkBudgetNow(); err != nil {
					return nil, true, err
				}
			}
			null := false
			for k, kp := range hp.keys {
				var v any
				if keyEnv != nil {
					var err error
					v, err = kp.evalLeft(keyEnv, lrel, lrow, keyRC)
					if err != nil {
						return nil, true, err
					}
				} else if kp.l < len(lrow) {
					v = lrow[kp.l]
				}
				if v == nil {
					null = true
					break
				}
				keyVals[k] = kp.normalize(v)
			}
			if null {
				continue
			}
			key, ok := joinHashKey(keyVals)
			if !ok {
				continue
			}
			if !hp.mayMatch(key, keyVals) {
				continue
			}
			cands := hp.rightMap[key]
			for _, ri := range cands {
				if ri >= len(rrel.rows) {
					continue
				}
				rrow := rrel.rows[ri]
				eq, eqerr := joinKeysEqual(ctx, lrow, rrow, lrel, rrel, hp.keys)
				if eqerr != nil {
					return nil, true, eqerr
				}
				if !eq {
					continue
				}
				// Evaluate residual ON predicates (if any) on the joined row.
				copy(combinedVals[:len(lrel.cols)], lrow)
				copy(combinedVals[len(lrel.cols):], rrow)
				rc.vals = combinedVals
				rc.idx = -1
				resOK := true
				for _, re := range hp.residual {
					v, herr := evalE(env, re)
					if herr != nil {
						return nil, true, herr
					}
					okv, terr := truthySQL(v)
					if terr != nil {
						return nil, true, terr
					}
					if !okv {
						resOK = false
						break
					}
				}
				if !resOK {
					continue
				}
				if where != nil {
					wv, werr := evalE(env, where)
					if werr != nil {
						return nil, true, werr
					}
					okv, terr := truthySQL(wv)
					if terr != nil {
						return nil, true, terr
					}
					if !okv {
						continue
					}
				}
				var gkey []any
				if len(groupCols) > 0 {
					for gi, gc := range groupCols {
						gkeyBuf[gi] = combinedVals[gc.idx]
					}
					gkey = gkeyBuf
				}
				g := ensureGroup(gkey)
				for _, st := range g.states {
					if uerr := st.update(env); uerr != nil {
						return nil, true, uerr
					}
				}
			}
		}
		if ctx.db != nil && ctx.db.core != nil {
			ctx.db.core.joinHashJoins.Add(1)
		}
		_ = acceptJoined
	}
	if ctx.db != nil && ctx.db.core != nil && joinMethod == "index_nested_loop" {
		ctx.db.core.joinIndexLoops.Add(1)
	}
	_ = lerr

	results := make([]topKEntry, 0, len(groups))
	var seq int64
	for _, key := range groupOrder {
		g := groups[key]
		finalVals := make([]any, len(combinedCols))
		for gi, gc := range groupCols {
			finalVals[gc.idx] = g.keyVals[gi]
		}
		fenv := ctx.withRow(&rowCtx{rel: combinedRel, vals: finalVals})
		aggMap := make(map[*query.FuncCall]any, len(aggFuncs))
		for i, st := range g.states {
			aggMap[aggFuncs[i]] = st.finalize()
		}
		fenv.streamAgg = aggMap
		outVals := make([]any, len(specs))
		for i, sp := range specs {
			v, err := evalE(fenv, sp.expr)
			if err != nil {
				return nil, true, err
			}
			outVals[i] = v
		}
		aliases := make(map[string]any, len(specs))
		for i, sp := range specs {
			aliases[strings.ToLower(sp.name)] = outVals[i]
		}
		fenv.aliases = aliases
		if sel.Having != nil {
			hv, err := evalE(fenv, sel.Having)
			if err != nil {
				return nil, true, err
			}
			okv, err := truthySQL(hv)
			if err != nil {
				return nil, true, err
			}
			if !okv {
				continue
			}
		}
		keys := make([]any, len(sel.OrderBy))
		for k, o := range sel.OrderBy {
			keyExpr := o.Expr
			if keyExpr == nil {
				keyExpr = &query.ColumnRef{Name: o.Column}
			}
			kv, err := evalE(fenv, keyExpr)
			if err != nil {
				return nil, true, err
			}
			keys[k] = kv
		}
		results = append(results, topKEntry{vals: outVals, keys: keys, seq: seq})
		seq++
	}
	if len(sel.OrderBy) > 0 {
		ctx.db.noteSortRows(int64(len(results)))
		sort.SliceStable(results, func(i, j int) bool {
			return topKCompare(results[i], results[j], sel.OrderBy) < 0
		})
	}
	ctx.db.noteGroupRows(int64(len(groupOrder)))
	ctx.db.noteJoinMethod(joinMethod, int64(len(results)))
	offset, limit, err := ctx.evalLimitOffset(sel, nil)
	if err != nil {
		return nil, true, err
	}
	if offset > 0 {
		if offset >= int64(len(results)) {
			results = nil
		} else {
			results = results[offset:]
		}
	}
	if limit >= 0 && limit < int64(len(results)) {
		results = results[:limit]
	}
	rows := make([][]any, len(results))
	for i, r := range results {
		rows[i] = r.vals
	}
	return &relation{cols: outCols, rows: rows}, true, nil
}
