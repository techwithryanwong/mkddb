package mkddb

import (
	"sort"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// tryFastMultiJoinAggregateSelect streams an N-way inner equi-join (N >= 3)
// directly into grouped aggregate accumulators. Each join step probes a hash
// map built from one base table using the partial joined row, so no combined
// []any relation is ever materialized. This covers multi-table GROUP BY shapes
// such as post_hashtags -> posts -> users -> hashtags (Q0493).
func (ctx *evalCtx) tryFastMultiJoinAggregateSelect(sel *query.Select) (*relation, bool, error) {
	if selectHasEnumOrSetSemantics(ctx.db, sel) {
		return nil, false, nil
	}
	if sel == nil || sel.With != nil || len(sel.Unions) > 0 || sel.Into != nil ||
		sel.Star || sel.CountStar || sel.WithRollup || len(sel.Window) > 0 ||
		selectIsDistinct(sel) || len(sel.Items) == 0 || !selHasAggregate(sel) || ctx.db == nil {
		return nil, false, nil
	}
	for _, it := range sel.Items {
		if it.Star {
			return nil, false, nil
		}
		if containsWindowFunc(it.Expr) {
			return nil, false, nil
		}
	}
	for _, o := range sel.OrderBy {
		if o.Expr != nil && containsWindowFunc(o.Expr) {
			return nil, false, nil
		}
	}
	if containsWindowFunc(sel.Having) {
		return nil, false, nil
	}

	// Flatten a left-deep inner join tree into its base leaf and join stages.
	type joinStage struct {
		node  *query.JoinedTable
		right *query.TableName
	}
	var stages []joinStage
	cur := sel.From
	for cur != nil {
		j, ok := cur.(*query.JoinedTable)
		if !ok {
			break
		}
		if j.Natural || strings.Contains(strings.ToUpper(j.JoinType), "NATURAL") {
			return nil, false, nil
		}
		jt := strings.ToUpper(strings.TrimSpace(j.JoinType))
		if jt == "LEFT JOIN" || jt == "LEFT OUTER JOIN" || jt == "RIGHT JOIN" ||
			jt == "RIGHT OUTER JOIN" || jt == "LEFT" || jt == "RIGHT" || jt == "FULL JOIN" {
			return nil, false, nil
		}
		if j.On == nil || len(j.Using) > 0 || exprContainsSubquery(j.On) {
			return nil, false, nil
		}
		rtn, ok := j.Right.(*query.TableName)
		if !ok || len(rtn.ColumnAliases) > 0 {
			return nil, false, nil
		}
		stages = append(stages, joinStage{node: j, right: rtn})
		cur = j.Left
	}
	if len(stages) < 2 {
		return nil, false, nil
	}
	baseTN, ok := cur.(*query.TableName)
	if !ok || len(baseTN.ColumnAliases) > 0 {
		return nil, false, nil
	}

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

	type leafInfo struct {
		t     *Table
		alias string
		keep  map[string]bool
		cols  []relColumn
	}
	makeLeaf := func(tn *query.TableName) (leafInfo, bool) {
		t, alias, ok := resolve(tn)
		if !ok {
			return leafInfo{}, false
		}
		keep, ok := ctx.colPrune[alias]
		if !ok || keep == nil {
			return leafInfo{}, false
		}
		return leafInfo{t: t, alias: alias, keep: keep, cols: schemaRelColumnsFor(t.Schema, alias, keep)}, true
	}
	base, ok := makeLeaf(baseTN)
	if !ok {
		return nil, false, nil
	}
	leaves := make([]leafInfo, 0, len(stages)+1)
	leaves = append(leaves, base)
	orderedStages := make([]joinStage, 0, len(stages))
	for i := len(stages) - 1; i >= 0; i-- {
		lf, lok := makeLeaf(stages[i].right)
		if !lok {
			return nil, false, nil
		}
		leaves = append(leaves, lf)
		orderedStages = append(orderedStages, stages[i])
	}
	combinedCols := make([]relColumn, 0, len(base.cols)+len(stages)*4)
	for _, lf := range leaves {
		combinedCols = append(combinedCols, lf.cols...)
	}
	combinedRel := &relation{cols: combinedCols}

	// GROUP BY must be plain column references into the combined join row.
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
	w.hasAlias = true
	w.aliasOnly = aliasNames
	for _, it := range sel.Items {
		w.visit(it.Expr, false)
	}
	hw := w
	for _, o := range sel.OrderBy {
		if o.Expr != nil {
			hw.visit(o.Expr, false)
		} else if o.Column != "" {
			hw.visit(&query.ColumnRef{Name: o.Column}, false)
		}
	}
	hw.visit(sel.Having, false)
	if w.ineligible || hw.ineligible || len(hw.aggs) == 0 {
		return nil, false, nil
	}
	aggFuncs := hw.aggs
	for _, conj := range splitAndConjuncts(sel.Where) {
		if exprContainsSubquery(conj) {
			return nil, false, nil
		}
	}

	// Validate that every stage has at least one equi-key before mutating
	// pushdown state; otherwise leave evalSelectCore to handle the join.
	stageOffsets := make([]int, len(orderedStages))
	offset := len(base.cols)
	for i := range orderedStages {
		stageOffsets[i] = offset
		leftMeta := &relation{cols: combinedCols[:offset]}
		rightMeta := &relation{cols: leaves[i+1].cols}
		if buildJoinHashPlan(ctx, orderedStages[i].node, nil, leftMeta, rightMeta) == nil {
			return nil, false, nil
		}
		offset += len(rightMeta.cols)
	}

	ctx.setupSelectWherePushdown(sel.From, sel.Where)
	makeMeta := func(lf *leafInfo) *rightTableMeta {
		return &rightTableMeta{
			t: lf.t, s: lf.t.Schema, alias: lf.alias, rel: &relation{cols: lf.cols},
			keep: lf.keep, idx: pruningIndices(lf.t.Schema, lf.keep), pushed: ctx.pushedFor(lf.alias),
		}
	}
	baseRel, err := ctx.materializeMetaBase(makeMeta(&base))
	if err != nil {
		return nil, true, err
	}
	if len(baseRel.cols) != len(base.cols) {
		return nil, false, nil
	}
	stageRels := make([]*relation, len(orderedStages))
	stagePlans := make([]*joinHashPlan, len(orderedStages))
	for i := range orderedStages {
		rel, rerr := ctx.materializeMetaBase(makeMeta(&leaves[i+1]))
		if rerr != nil {
			return nil, true, rerr
		}
		if len(rel.cols) != len(leaves[i+1].cols) {
			return nil, false, nil
		}
		stageRels[i] = rel
		leftMeta := &relation{cols: combinedCols[:stageOffsets[i]]}
		stagePlans[i] = buildJoinHashPlan(ctx, orderedStages[i].node, nil, leftMeta, rel)
		if stagePlans[i] == nil {
			return nil, false, nil
		}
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
	var groupOrder []string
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

	combinedVals := make([]any, len(combinedCols))
	rc := &rowCtx{rel: combinedRel, vals: combinedVals, idx: -1}
	env := ctx.withRow(rc)
	where := sel.Where
	gkeyBuf := make([]any, len(groupCols))
	var produced int64

	var streamStage func(stageIdx int) error
	streamStage = func(stageIdx int) error {
		if stageIdx == len(stagePlans) {
			if where != nil {
				wv, werr := evalE(env, where)
				if werr != nil {
					return werr
				}
				okv, terr := truthySQL(wv)
				if terr != nil {
					return terr
				}
				if !okv {
					return nil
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
					return uerr
				}
			}
			produced++
			return nil
		}
		hp := stagePlans[stageIdx]
		rightRel := stageRels[stageIdx]
		leftOff := stageOffsets[stageIdx]
		leftRel := &relation{cols: combinedCols[:leftOff]}
		var keyRC *rowCtx
		var keyEnv *evalCtx
		if joinPlanHasExprKeys(hp.keys) {
			keyRC = &rowCtx{rel: leftRel, vals: combinedVals[:leftOff], idx: -1}
			keyEnv = ctx.withRow(keyRC)
		}
		keyVals := make([]any, len(hp.keys))
		null := false
		for k, kp := range hp.keys {
			var v any
			if keyEnv != nil {
				var err error
				v, err = kp.evalLeft(keyEnv, leftRel, combinedVals[:leftOff], keyRC)
				if err != nil {
					return err
				}
			} else if kp.l < leftOff {
				v = combinedVals[kp.l]
			}
			if v == nil {
				null = true
				break
			}
			keyVals[k] = kp.normalize(v)
		}
		if null {
			return nil
		}
		key, ok := joinHashKey(keyVals)
		if !ok || !hp.mayMatch(key, keyVals) {
			return nil
		}
		for _, ri := range hp.rightMap[key] {
			if ri >= len(rightRel.rows) {
				continue
			}
			copy(combinedVals[leftOff:], rightRel.rows[ri])
			resOK := true
			for _, re := range hp.residual {
				v, herr := evalE(env, re)
				if herr != nil {
					return herr
				}
				okv, terr := truthySQL(v)
				if terr != nil {
					return terr
				}
				if !okv {
					resOK = false
					break
				}
			}
			if !resOK {
				continue
			}
			if err := streamStage(stageIdx + 1); err != nil {
				return err
			}
		}
		return nil
	}

	for _, lrow := range baseRel.rows {
		if produced&255 == 0 {
			if err := ctx.checkBudgetNow(); err != nil {
				return nil, true, err
			}
		}
		copy(combinedVals[:len(baseRel.cols)], lrow)
		if err := streamStage(0); err != nil {
			return nil, true, err
		}
	}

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
	ctx.db.noteJoinMethod("hash_join", produced)
	limOff, lim, err := ctx.evalLimitOffset(sel, nil)
	if err != nil {
		return nil, true, err
	}
	if limOff > 0 {
		if limOff >= int64(len(results)) {
			results = nil
		} else {
			results = results[limOff:]
		}
	}
	if lim >= 0 && int64(len(results)) > lim {
		results = results[:lim]
	}
	rows := make([][]any, len(results))
	for i, r := range results {
		rows[i] = r.vals
	}
	return &relation{cols: outCols, rows: rows}, true, nil
}

func containsWindowFunc(e query.Expr) bool {
	var funcs []*query.FuncCall
	collectWindowFuncs(e, &funcs)
	return len(funcs) > 0
}
