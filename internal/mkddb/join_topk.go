package mkddb

import (
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// tryFastJoinTopKSelect streams a two-table inner/left join into a bounded
// top-K heap so ORDER BY ... LIMIT queries never materialize the joined
// relation or the full projected result.
func (ctx *evalCtx) tryFastJoinTopKSelect(sel *query.Select) (*relation, bool, error) {
	if ctx == nil || ctx.db == nil || sel == nil {
		return nil, false, nil
	}
	if sel.With != nil || len(sel.Unions) > 0 || sel.Into != nil || sel.Star ||
		sel.CountStar || len(sel.Items) == 0 || len(sel.Items) == 1 && sel.Items[0].Star ||
		len(sel.GroupBy) > 0 || sel.Having != nil || len(sel.Window) > 0 || sel.Lock != "" ||
		selectIsDistinct(sel) || selHasAggregate(sel) || len(sel.OrderBy) == 0 ||
		(sel.Limit == nil && sel.LimitExpr == nil) {
		return nil, false, nil
	}
	if selectHasEnumOrSetSemantics(ctx.db, sel) || ctx.db.selectNeedsGeneralCollation(sel) || ctx.db.padCharToFullLength() {
		return nil, false, nil
	}
	if !ctx.rawFilterAllowed {
		return nil, false, nil
	}
	for _, it := range sel.Items {
		if it.Star || it.Expr == nil || exprContainsSubquery(it.Expr) || exprHasVolatile(it.Expr) {
			return nil, false, nil
		}
	}
	if sel.Where != nil && (exprContainsSubquery(sel.Where) || exprHasVolatile(sel.Where)) {
		return nil, false, nil
	}
	for _, o := range sel.OrderBy {
		e := o.Expr
		if e == nil {
			e = &query.ColumnRef{Name: o.Column}
		}
		if exprContainsSubquery(e) || exprHasVolatile(e) {
			return nil, false, nil
		}
	}
	j, ok := sel.From.(*query.JoinedTable)
	if !ok || j.Natural {
		return nil, false, nil
	}
	jt := strings.ToUpper(strings.TrimSpace(j.JoinType))
	if strings.Contains(jt, "RIGHT") || strings.Contains(jt, "FULL") || strings.Contains(jt, "NATURAL") || j.Natural {
		return nil, false, nil
	}
	isLeft := strings.Contains(jt, "LEFT")
	if j.Natural || len(j.Using) > 0 {
		// USING/NATURAL pairs are supported below; only NATURAL was rejected
		// above. Keep USING joins for inner/left semantics.
	}
	if j.On != nil && (exprContainsSubquery(j.On) || exprHasVolatile(j.On)) {
		return nil, false, nil
	}
	ltn, lok := j.Left.(*query.TableName)
	rtn, rok := j.Right.(*query.TableName)
	if !lok || !rok || len(ltn.Partitions) > 0 || len(rtn.Partitions) > 0 ||
		len(ltn.ColumnAliases) > 0 || len(rtn.ColumnAliases) > 0 ||
		len(ltn.Hints) > 0 || len(rtn.Hints) > 0 {
		return nil, false, nil
	}
	resolve := func(tn *query.TableName) (*Table, string, *Schema, bool) {
		name := strings.ToLower(tn.Name)
		if len(tn.Qualifiers) > 0 {
			q := strings.ToLower(tn.Qualifiers[len(tn.Qualifiers)-1])
			if q == "information_schema" || q == "performance_schema" || q == "mysql" || q == "sys" || q == "mysql_innodb_cluster_metadata" {
				return nil, "", nil, false
			}
		}
		if name == "dual" {
			return nil, "", nil, false
		}
		if _, exists := ctx.ctes[name]; exists {
			return nil, "", nil, false
		}
		if _, exists := ctx.db.views[name]; exists {
			return nil, "", nil, false
		}
		alias := name
		if tn.HasAlias && tn.Alias != "" {
			alias = strings.ToLower(strings.Trim(tn.Alias, "`"))
		}
		t := ctx.db.tableOrNil(name)
		if t == nil || t.Schema == nil || t.Schema.Partition != nil {
			return nil, "", nil, false
		}
		return t, alias, t.Schema, true
	}
	lt, lalias, ls, ok1 := resolve(ltn)
	_, ralias, _, ok2 := resolve(rtn)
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
	offset, limit, err := ctx.evalLimitOffset(sel, nil)
	if err != nil {
		return nil, false, err
	}
	if limit < 0 || offset < 0 || offset+limit > 100000 {
		return nil, false, nil
	}

	leftCols := schemaRelColumnsFor(ls, lalias, lkeep)
	rightMeta, err := ctx.baseTableMeta(rtn)
	if err != nil || rightMeta == nil {
		return nil, false, err
	}
	// Join USING pairs by name across the pruned relations.
	var pairs []joinKeyPair
	if len(j.Using) > 0 {
		for _, n := range j.Using {
			ln := strings.ToLower(n)
			li, ri := -1, -1
			for i, c := range leftCols {
				if strings.ToLower(c.Name) == ln {
					li = i
					break
				}
			}
			for i, c := range rightMeta.rel.cols {
				if strings.ToLower(c.Name) == ln {
					ri = i
					break
				}
			}
			if li < 0 || ri < 0 {
				return nil, false, nil
			}
			pairs = append(pairs, joinKeyPair{l: li, r: ri})
		}
	}
	if buildJoinHashPlan(ctx, j, pairs, &relation{cols: leftCols}, &relation{cols: rightMeta.rel.cols}) == nil {
		return nil, false, nil
	}
	ctx.setupSelectWherePushdown(sel.From, sel.Where)
	ctx.pushJoinOnPredicates(j)
	rightMeta.pushed = ctx.pushedFor(ralias)
	leftMeta := &rightTableMeta{t: lt, s: ls, alias: lalias, rel: &relation{cols: leftCols}, keep: lkeep, idx: pruningIndices(ls, lkeep), pushed: ctx.pushedFor(lalias)}
	leftRelFull, err := ctx.materializeMetaBase(leftMeta)
	if err != nil {
		return nil, true, err
	}
	leftRel := &relation{cols: leftCols, rows: leftRelFull.rows, origins: leftRelFull.origins}
	outCols := make([]relColumn, 0, len(leftCols)+len(rightMeta.rel.cols))
	outCols = append(outCols, leftCols...)
	outCols = append(outCols, rightMeta.rel.cols...)
	for _, p := range pairs {
		if p.r >= 0 && p.r < len(rightMeta.rel.cols) && p.l >= 0 && p.l < len(leftCols) {
			outCols[len(leftCols)+p.r].HideWildcard = true
		}
	}
	combinedRel := &relation{cols: outCols}
	specs, err := expandSelectItems(combinedRel, sel)
	if err != nil {
		return nil, false, nil
	}
	resCols := make([]relColumn, len(specs))
	for i, sp := range specs {
		resCols[i] = relColumn{Name: sp.name}
		if sp.directIdx >= 0 && sp.directRel != nil {
			sc := sp.directRel.cols[sp.directIdx]
			resCols[i].HasType = sc.HasType
			resCols[i].Type = sc.Type
			resCols[i].Collation = sc.Collation
			resCols[i].Unsigned = sc.Unsigned
			resCols[i].Nullable = sc.Nullable
		} else if sp.expr != nil {
			if t, ok := exprColumnTypeForSource(combinedRel, sp.expr); ok {
				resCols[i].HasType = true
				resCols[i].Type = t
			}
		}
	}
	scratch := make([]any, len(outCols))
	rc := &rowCtx{rel: combinedRel, vals: scratch}
	env := ctx.withRow(rc)
	aliasBuf := make(map[string]any, len(specs))
	topH := &topKHeap{orderBy: sel.OrderBy, limit: int(offset + limit)}
	var seq int64
	var ops uint64
	var joinCand int64

	projectAndAdd := func() error {
		env.aliases = nil
		vals := make([]any, len(specs))
		for i, sp := range specs {
			v, err := evalE(env, sp.expr)
			if err != nil {
				return err
			}
			vals[i] = v
		}
		for i, sp := range specs {
			aliasBuf[strings.ToLower(sp.name)] = vals[i]
		}
		env.aliases = aliasBuf
		keys := make([]any, len(sel.OrderBy))
		jsons := make([]bool, len(sel.OrderBy))
		for k, o := range sel.OrderBy {
			keyExpr := o.Expr
			if keyExpr == nil {
				keyExpr = &query.ColumnRef{Name: o.Column}
			}
			v, err := evalE(env, keyExpr)
			if err != nil {
				return err
			}
			keys[k] = v
			jsons[k] = env.exprIsJSON(keyExpr)
		}
		topH.add(topKEntry{vals: vals, keys: keys, seq: seq, jsons: jsons})
		seq++
		return nil
	}

	var probe *indexJoinProbe
	if j.PlanMethod == "index_nested_loop" {
		var perr error
		probe, perr = buildIndexJoinProbe(ctx, j, pairs, leftRel, rightMeta)
		if perr != nil {
			return nil, true, perr
		}
	}
	// Evaluate candidate right row against pair/residual ON and WHERE then
	// project. matched reflects ON matching (before WHERE) for LEFT JOIN.
	processRight := func(lrow, rrow []any, residual []query.Expr, checkPairs bool) (bool, error) {
		joinCand++
		clear(scratch)
		copy(scratch[:len(leftCols)], lrow)
		copy(scratch[len(leftCols):], rrow)
		rc.vals = scratch
		rc.idx = -1
		if checkPairs && len(pairs) > 0 {
			for _, p := range pairs {
				if p.l >= len(lrow) || p.r >= len(rrow) {
					return false, nil
				}
				cmp, hasNull, cerr := compareSQL(lrow[p.l], rrow[p.r])
				if cerr != nil {
					return false, cerr
				}
				if hasNull || cmp != 0 {
					return false, nil
				}
			}
		}
		env.aliases = nil
		for _, re := range residual {
			v, err := evalE(env, re)
			if err != nil {
				return false, err
			}
			okv, err := truthySQL(v)
			if err != nil {
				return false, err
			}
			if !okv {
				return false, nil
			}
		}
		if sel.Where != nil {
			env.aliases = nil
			v, err := evalE(env, sel.Where)
			if err != nil {
				return false, err
			}
			okv, err := truthySQL(v)
			if err != nil {
				return false, err
			}
			if !okv {
				return true, nil
			}
		}
		return true, projectAndAdd()
	}
	emitUnmatched := func(lrow []any) error {
		clear(scratch)
		copy(scratch[:len(leftCols)], lrow)
		rc.vals = scratch
		rc.idx = -1
		env.aliases = nil
		if sel.Where != nil {
			v, err := evalE(env, sel.Where)
			if err != nil {
				return err
			}
			okv, err := truthySQL(v)
			if err != nil {
				return err
			}
			if !okv {
				return nil
			}
		}
		return projectAndAdd()
	}
	joinMethod := "hash_join"
	if probe != nil {
		joinMethod = "index_nested_loop"
		for _, lrow := range leftRel.rows {
			ops++
			if ops&255 == 0 {
				if err := ctx.checkBudgetNow(); err != nil {
					return nil, true, err
				}
			}
			matchedOn := false
			perr := probe.probe(ctx, lrow, func(slot uint64, rvals []any) error {
				ok, cerr := processRight(lrow, rvals, probe.residual, len(pairs) > 0)
				if ok {
					matchedOn = true
				}
				return cerr
			})
			if perr != nil {
				return nil, true, perr
			}
			if !matchedOn && isLeft {
				if err := emitUnmatched(lrow); err != nil {
					return nil, true, err
				}
			}
		}
		if ctx.db.core != nil {
			ctx.db.core.joinIndexLoops.Add(1)
		}
	} else {
		rightRows, rerr := ctx.materializeMetaBase(rightMeta)
		if rerr != nil {
			return nil, true, rerr
		}
		if len(rightRows.cols) != len(rightMeta.rel.cols) {
			return nil, false, nil
		}
		hp := buildJoinHashPlan(ctx, j, pairs, leftRel, rightRows)
		if hp == nil {
			return nil, false, nil
		}
		keyVals := make([]any, len(hp.keys))
		var keyRC *rowCtx
		var keyEnv *evalCtx
		if joinPlanHasExprKeys(hp.keys) {
			keyRC = &rowCtx{rel: leftRel, vals: nil, idx: -1}
			keyEnv = ctx.withRow(keyRC)
		}
		for _, lrow := range leftRel.rows {
			ops++
			if ops&255 == 0 {
				if err := ctx.checkBudgetNow(); err != nil {
					return nil, true, err
				}
			}
			matchedOn := false
			null := false
			for k, kp := range hp.keys {
				var v any
				if keyEnv != nil {
					var err error
					v, err = kp.evalLeft(keyEnv, leftRel, lrow, keyRC)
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
			if !null {
				if key, ok := joinHashKey(keyVals); ok && hp.mayMatch(key, keyVals) {
					for _, ri := range hp.rightMap[key] {
						if ri >= len(rightRows.rows) {
							continue
						}
						rrow := rightRows.rows[ri]
						eq, eqerr := joinKeysEqual(ctx, lrow, rrow, leftRel, rightRows, hp.keys)
						if eqerr != nil {
							return nil, true, eqerr
						}
						if !eq {
							continue
						}
						ok, cerr := processRight(lrow, rrow, hp.residual, false)
						if cerr != nil {
							return nil, true, cerr
						}
						if ok {
							matchedOn = true
						}
					}
				}
			}
			if !matchedOn && isLeft {
				if err := emitUnmatched(lrow); err != nil {
					return nil, true, err
				}
			}
		}
		if ctx.db.core != nil {
			ctx.db.core.joinHashJoins.Add(1)
		}
	}
	if ctx.db.core != nil {
		ctx.db.core.topKStreamed.Add(1)
		if joinCand > 0 {
			ctx.db.core.joinCandidates.Add(joinCand)
		}
	}
	ctx.db.noteJoinMethod(joinMethod, seq)
	sorted := topH.sorted()
	startIdx := int(offset)
	if startIdx > len(sorted) {
		startIdx = len(sorted)
	}
	endIdx := len(sorted)
	if startIdx+int(limit) < endIdx {
		endIdx = startIdx + int(limit)
	}
	rows := make([][]any, endIdx-startIdx)
	for i := startIdx; i < endIdx; i++ {
		rows[i-startIdx] = sorted[i].vals
	}
	result := &relation{cols: resCols, rows: rows}
	return result, true, nil
}
