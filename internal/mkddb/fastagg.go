package mkddb

import (
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync"

	"world.local/playground/internal/mkddb/query"
)

type streamAggState struct {
	fc             *query.FuncCall
	name           string
	count          int64
	sumF           float64
	sumI           int64
	sumDec         Decimal
	hasDec         bool
	hasApprox      bool
	allInt         bool
	allDecimalable bool
	argDec         bool
	argPrec        int
	argScale       int
	divInc         int
	have           bool
	best           any
	seenKey        map[string]bool
}

func newStreamAggState(fc *query.FuncCall) (*streamAggState, bool) {
	name := strings.ToUpper(fc.Name)
	switch name {
	case "COUNT", "SUM", "AVG", "MIN", "MAX":
	default:
		return nil, false
	}
	if fc.Over != nil {
		return nil, false
	}
	return &streamAggState{fc: fc, name: name, allInt: true, allDecimalable: true, divInc: 4}, true
}

func (st *streamAggState) update(env *evalCtx) error {
	fc := st.fc
	if fc.Star || len(fc.Args) == 0 {
		return st.accumulate(nil)
	}
	vals := make([]any, len(fc.Args))
	for i, a := range fc.Args {
		v, err := evalE(env, a)
		if err != nil {
			return err
		}
		vals[i] = v
	}
	return st.accumulate(vals)
}

// accumulate updates the accumulator from already-evaluated argument values.
func (st *streamAggState) accumulate(vals []any) error {
	fc := st.fc
	switch st.name {
	case "COUNT":
		if fc.Star {
			st.count++
			return nil
		}
		if len(fc.Args) == 0 || len(vals) == 0 {
			return nil
		}
		for _, v := range vals {
			if v == nil {
				return nil
			}
		}
		if fc.Distinct {
			if st.seenKey == nil {
				st.seenKey = map[string]bool{}
			}
			k := valuesEqualKey(vals)
			if st.seenKey[k] {
				return nil
			}
			st.seenKey[k] = true
		}
		st.count++
		return nil
	case "SUM", "AVG":
		if len(fc.Args) != 1 {
			return fmt.Errorf("%s requires 1 argument", st.name)
		}
		if len(vals) == 0 || vals[0] == nil {
			return nil
		}
		v := vals[0]
		if st.argDec {
			if _, isd := v.(Decimal); !isd {
				if d, ok := decimalFromAny(v); ok {
					d = decimalQuantize(d, st.argScale)
					if st.argPrec > 0 {
						d.Precision = st.argPrec
					}
					v = d
				}
			}
		}
		if d, isDec := v.(Decimal); isDec {
			if fc.Distinct {
				if st.seenKey == nil {
					st.seenKey = map[string]bool{}
				}
				k := valuesEqualKey([]any{v})
				if st.seenKey[k] {
					return nil
				}
				st.seenKey[k] = true
			}
			st.hasDec = true
			st.allInt = false
			if nd, ok := decimalBinaryOp(st.sumDec, d, "+"); ok {
				st.sumDec = nd
			} else {
				st.allDecimalable = false
			}
			st.sumF += d.Float64()
			st.count++
			return nil
		}
		f, ok := floatSQL(v)
		if !ok {
			return nil
		}
		if fc.Distinct {
			if st.seenKey == nil {
				st.seenKey = map[string]bool{}
			}
			k := valuesEqualKey([]any{v})
			if st.seenKey[k] {
				return nil
			}
			st.seenKey[k] = true
		}
		if isApproxFloatValue(v) {
			st.hasApprox = true
			st.allInt = false
			st.allDecimalable = false
			st.sumF += f
			st.count++
			return nil
		}
		st.sumF += f
		if i, ok := intSQL(v); ok && isIntValue(v) {
			st.sumI += i
			if d, ok2 := decimalFromAny(v); ok2 {
				if nd, ok3 := decimalBinaryOp(st.sumDec, d, "+"); ok3 {
					st.sumDec = nd
				} else {
					st.allDecimalable = false
				}
			} else {
				st.allDecimalable = false
			}
		} else {
			st.allInt = false
			if d, ok2 := decimalFromAny(v); ok2 {
				if nd, ok3 := decimalBinaryOp(st.sumDec, d, "+"); ok3 {
					st.sumDec = nd
				} else {
					st.allDecimalable = false
				}
			} else {
				st.allDecimalable = false
			}
		}
		st.count++
		return nil
	case "MIN", "MAX":
		if len(fc.Args) != 1 {
			return fmt.Errorf("%s requires 1 argument", st.name)
		}
		if len(vals) == 0 || vals[0] == nil {
			return nil
		}
		v := vals[0]
		if !st.have {
			st.best = v
			st.have = true
			return nil
		}
		c, hasNull, err := compareSQL(v, st.best)
		if err != nil {
			return err
		}
		if !hasNull && ((st.name == "MIN" && c < 0) || (st.name == "MAX" && c > 0)) {
			st.best = v
		}
		return nil
	}
	return nil
}

func (st *streamAggState) finalize() any {
	switch st.name {
	case "COUNT":
		return st.count
	case "SUM":
		if st.count == 0 {
			return nil
		}
		if st.hasDec && st.allDecimalable {
			return st.sumDec
		}
		if st.hasApprox {
			return st.sumF
		}
		if st.allInt {
			return st.sumI
		}
		return st.sumF
	case "AVG":
		if st.count == 0 {
			return nil
		}
		if st.hasApprox || !st.allDecimalable || (!st.hasDec && !st.allInt) {
			return st.sumF / float64(st.count)
		}
		den := Decimal{Scaled: st.count, Scale: 0, Precision: 20}
		if res, ok := decimalDivision(st.sumDec, den, st.divInc); ok {
			return res
		}
		return st.sumF / float64(st.count)
	case "MIN", "MAX":
		if !st.have {
			return nil
		}
		return st.best
	}
	return nil
}

func (st *streamAggState) merge(other *streamAggState) {
	if other == nil {
		return
	}
	switch st.name {
	case "COUNT":
		st.count += other.count
	case "SUM", "AVG":
		st.count += other.count
		st.sumF += other.sumF
		st.sumI += other.sumI
		if other.hasDec {
			st.hasDec = true
			if nd, ok := decimalBinaryOp(st.sumDec, other.sumDec, "+"); ok {
				st.sumDec = nd
			} else {
				st.allDecimalable = false
			}
		} else if other.allInt {
			if d, ok := decimalFromAny(other.sumI); ok {
				if nd, ok2 := decimalBinaryOp(st.sumDec, d, "+"); ok2 {
					st.sumDec = nd
				}
			}
		}
		if !other.allDecimalable || other.hasApprox {
			st.allDecimalable = false
		}
		if !other.allInt {
			st.allInt = false
		}
		if other.hasApprox {
			st.hasApprox = true
		}
	case "MIN", "MAX":
		if other.have {
			if !st.have {
				st.best = other.best
				st.have = true
			} else {
				c, hasNull, err := compareSQL(other.best, st.best)
				if err == nil && !hasNull && ((st.name == "MIN" && c < 0) || (st.name == "MAX" && c > 0)) {
					st.best = other.best
				}
			}
		}
	}
	if other.seenKey != nil {
		if st.seenKey == nil {
			st.seenKey = map[string]bool{}
		}
		for k := range other.seenKey {
			st.seenKey[k] = true
		}
	}
}

type aggFastWalker struct {
	allowedCols map[string]bool // non-aggregate columns legal in this clause
	aliasOnly   map[string]bool // select aliases legal in HAVING/ORDER BY
	hasAlias    bool
	aggs        []*query.FuncCall
	aggIdx      map[*query.FuncCall]bool
	ineligible  bool
	subquery    bool
}

func (w *aggFastWalker) addAgg(fc *query.FuncCall) bool {
	if fc.Over != nil {
		w.ineligible = true
		return false
	}
	if _, ok := newStreamAggState(fc); !ok {
		w.ineligible = true
		return false
	}
	if !w.aggIdx[fc] {
		w.aggIdx[fc] = true
		w.aggs = append(w.aggs, fc)
	}
	return true
}

func (w *aggFastWalker) visit(e query.Expr, insideAgg bool) {
	if e == nil || w.ineligible {
		return
	}
	switch x := e.(type) {
	case *query.ColumnRef:
		if insideAgg {
			return
		}
		name := strings.ToLower(x.Name)
		if !w.allowedCols[name] && !(w.hasAlias && w.aliasOnly[name]) {
			w.ineligible = true
		}
	case *query.UnaryExpr:
		w.visit(x.X, insideAgg)
	case *query.BinaryExpr:
		w.visit(x.Left, insideAgg)
		w.visit(x.Right, insideAgg)
	case *query.BetweenExpr:
		w.visit(x.X, insideAgg)
		w.visit(x.Low, insideAgg)
		w.visit(x.High, insideAgg)
	case *query.InExpr:
		if x.Query != nil {
			w.ineligible = true
			return
		}
		w.visit(x.X, insideAgg)
		for _, it := range x.List {
			w.visit(it, insideAgg)
		}
	case *query.IsNullExpr:
		w.visit(x.X, insideAgg)
	case *query.LikeExpr:
		w.visit(x.X, insideAgg)
		w.visit(x.Pattern, insideAgg)
		w.visit(x.Escape, insideAgg)
	case *query.MemberOfExpr:
		w.visit(x.X, insideAgg)
		w.visit(x.Set, insideAgg)
	case *query.CaseExpr:
		w.visit(x.Operand, insideAgg)
		for _, wh := range x.Whens {
			w.visit(wh.Cond, insideAgg)
			w.visit(wh.Value, insideAgg)
		}
		w.visit(x.Else, insideAgg)
	case *query.FuncCall:
		if len(x.Qualifiers) > 0 {
			w.ineligible = true
			return
		}
		if x.Over != nil {
			w.ineligible = true
			return
		}
		if funcIsAggregate(x.Name) {
			if insideAgg {
				w.ineligible = true
				return
			}
			if !w.addAgg(x) {
				return
			}
			if x.Distinct && len(x.Args) > 1 && strings.EqualFold(x.Name, "SUM") {
				w.ineligible = true
				return
			}
			for _, a := range x.Args {
				w.visit(a, true)
			}
			for _, o := range x.OrderBy {
				if o.Expr != nil {
					w.visit(o.Expr, true)
				}
			}
			w.visit(x.Limit, true)
			return
		}
		for _, a := range x.Args {
			w.visit(a, insideAgg)
		}
		for _, o := range x.OrderBy {
			if o.Expr != nil {
				w.visit(o.Expr, insideAgg)
			}
		}
		w.visit(x.Limit, insideAgg)
	case *query.CastExpr:
		w.visit(x.X, insideAgg)
	case *query.IntervalExpr:
		w.visit(x.Value, insideAgg)
	case *query.CollateExpr:
		w.visit(x.X, insideAgg)
	case *query.ExistsExpr, *query.SubqueryExpr:
		w.ineligible = true
	case *query.TupleExpr:
		for _, v := range x.Values {
			w.visit(v, insideAgg)
		}
	case *query.RowExpr:
		for _, v := range x.Values {
			w.visit(v, insideAgg)
		}
	case *query.MatchExpr:
		for _, c := range x.Columns {
			w.visit(c, insideAgg)
		}
		w.visit(x.Against, insideAgg)
	case *query.ExtractExpr:
		w.visit(x.X, insideAgg)
	case *query.TrimExpr:
		w.visit(x.X, insideAgg)
		w.visit(x.Rem, insideAgg)
	case *query.PositionExpr:
		w.visit(x.Substr, insideAgg)
		w.visit(x.Str, insideAgg)
	}
}

type streamAggGroup struct {
	keyVals []any
	states  []*streamAggState
}

// tryFastAggregateSelect streams a single-table scan into incremental
// COUNT/SUM/AVG/MIN/MAX accumulators, avoiding per-row materialization.
func (ctx *evalCtx) tryFastAggregateSelect(sel *query.Select) (*relation, bool, error) {
	if selectHasEnumOrSetSemantics(ctx.db, sel) {
		return nil, false, nil
	}
	if sel == nil || sel.With != nil || len(sel.Unions) > 0 || sel.Into != nil ||
		sel.Star || sel.CountStar || sel.WithRollup || len(sel.Window) > 0 ||
		selectIsDistinct(sel) || len(sel.Items) == 0 || sel.Having != nil && false {
		return nil, false, nil
	}
	if sel.Having != nil && len(sel.GroupBy) > 0 {
		// allowed below if structurally simple
	}
	tn, ok := sel.From.(*query.TableName)
	if !ok || len(tn.ColumnAliases) > 0 {
		return nil, false, nil
	}
	if !selHasAggregate(sel) {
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
	name := strings.ToLower(tn.Name)
	alias := name
	if tn.HasAlias && tn.Alias != "" {
		alias = strings.ToLower(tn.Alias)
	}
	if name == "dual" || ctx.db == nil {
		return nil, false, nil
	}
	if _, ok := ctx.ctes[name]; ok {
		return nil, false, nil
	}
	if _, ok := ctx.db.views[name]; ok {
		return nil, false, nil
	}
	t, err := ctx.db.table(name)
	if err != nil {
		return nil, false, nil
	}
	s := t.Schema
	keep, ok := ctx.colPrune[alias]
	if !ok || keep == nil {
		return nil, false, nil
	}
	// Grouping expressions must be plain base columns.
	type groupColSpec struct {
		name   string
		relIdx int
	}
	var groupCols []groupColSpec
	groupNames := map[string]bool{}
	if len(sel.GroupBy) > 0 {
		for _, g := range sel.GroupBy {
			var ref *query.ColumnRef
			if e, ok := g.Expr.(*query.ColumnRef); ok {
				ref = e
			} else if g.Expr == nil && g.Column != "" {
				ref = &query.ColumnRef{Name: g.Column}
			} else {
				return nil, false, nil
			}
			cn := strings.ToLower(ref.Name)
			ci := s.ColumnIndex(cn)
			if ci < 0 {
				return nil, false, nil
			}
			if groupNames[cn] {
				continue
			}
			groupNames[cn] = true
			_ = ci
			groupCols = append(groupCols, groupColSpec{name: cn})
		}
	}
	if len(sel.GroupBy) > 0 && len(groupCols) == 0 {
		return nil, false, nil
	}

	// Collect select aliases for HAVING/ORDER BY resolution.
	aliasNames := map[string]bool{}
	for _, it := range sel.Items {
		if it.HasAlias && it.Alias != "" {
			aliasNames[strings.ToLower(it.Alias)] = true
		} else {
			aliasNames[strings.ToLower(exprDisplayName(it.Expr))] = true
		}
	}
	// Validate expressions with an aggregate walker.
	baseWalk := aggFastWalker{allowedCols: map[string]bool{}, aggIdx: map[*query.FuncCall]bool{}}
	for k := range groupNames {
		baseWalk.allowedCols[k] = true
	}
	w := baseWalk
	w.aggs = nil
	if len(sel.GroupBy) == 0 {
		w.allowedCols = map[string]bool{}
	}
	for _, it := range sel.Items {
		w.visit(it.Expr, false)
	}
	if w.ineligible {
		return nil, false, nil
	}
	// SELECT aliases are legal in ORDER BY as well as HAVING.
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

	// Build pruned scan relation and locate group column indices inside it.
	idx := pruningIndices(s, keep)
	scanRel := &relation{cols: schemaRelColumnsFor(s, alias, keep)}
	for gi := range groupCols {
		relIdx := -1
		for j, c := range scanRel.cols {
			if strings.EqualFold(c.Name, groupCols[gi].name) {
				relIdx = j
				break
			}
		}
		if relIdx < 0 {
			return nil, false, nil
		}
		groupCols[gi].relIdx = relIdx
	}
	specs, err := expandSelectItems(scanRel, sel)
	if err != nil {
		return nil, false, nil
	}
	outCols := make([]relColumn, len(specs))
	for i, sp := range specs {
		outCols[i] = relColumn{Name: sp.name}
		applyOutputColumnType(ctx, &outCols[i], scanRel, sp)
	}

	initStates := func() []*streamAggState {
		states := make([]*streamAggState, len(aggFuncs))
		for i, fc := range aggFuncs {
			st, _ := newStreamAggState(fc)
			if ctx != nil && ctx.db != nil {
				st.divInc = ctx.db.divPrecisionIncrement()
			}
			if len(fc.Args) == 1 {
				if cr, ok := fc.Args[0].(*query.ColumnRef); ok {
					if ci := s.ColumnIndex(cr.Name); ci >= 0 && s.Columns[ci].Type.Kind == TypeDecimal {
						st.argDec = true
						st.argPrec = s.Columns[ci].Type.Precision
						st.argScale = s.Columns[ci].Type.Scale
					}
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
	where := sel.Where

	// Direct-value accumulation kernel: simple group columns plus single-column
	// aggregates and a compiled fast WHERE skip per-row evalCtx/GC allocation.
	useDirect := true
	needCols := make([]int, 0, len(groupCols)+len(aggFuncs))
	colPos := map[int]int{}
	addNeedCol := func(relIdx int) int {
		si := idx[relIdx]
		if p, ok := colPos[si]; ok {
			return p
		}
		p := len(needCols)
		needCols = append(needCols, si)
		colPos[si] = p
		return p
	}
	directGroupSlot := make([]int, len(groupCols))
	for gi, gc := range groupCols {
		directGroupSlot[gi] = addNeedCol(gc.relIdx)
	}
	directAggSlot := make([]int, len(aggFuncs))
	for ai, fc := range aggFuncs {
		directAggSlot[ai] = -1
		if fc.Star || len(fc.Args) == 0 {
			if fc.Name == "" || strings.EqualFold(fc.Name, "COUNT") {
				continue
			}
			useDirect = false
			break
		}
		if len(fc.Args) != 1 {
			useDirect = false
			break
		}
		ref, ok := fc.Args[0].(*query.ColumnRef)
		if !ok {
			useDirect = false
			break
		}
		ri, amb, found := findColumnInRel(scanRel, ref)
		if !found || amb {
			useDirect = false
			break
		}
		directAggSlot[ai] = addNeedCol(ri)
	}
	var fastWhere fastPred
	if where != nil {
		fw, ok, err := compileFastPredicate(where, s, ctx.params)
		if err != nil || !ok {
			useDirect = false
		} else {
			fastWhere = fw
		}
	}
	var process func(slot uint64, raw []byte) error
	if useDirect {
		rowVals := make([]any, len(needCols))
		var budgetN uint64
		keyBuf := make([]byte, 0, 64)
		keyVals := make([]any, len(groupCols))
		argBuf := make([]any, 1)
		process = func(slot uint64, raw []byte) error {
			budgetN++
			if budgetN&255 == 0 {
				if err := ctx.checkBudgetNow(); err != nil {
					return err
				}
			}
			if where != nil {
				v, err := fastWhere(raw)
				if err != nil {
					return err
				}
				if v != 1 {
					ctx.db.noteRowsRawFiltered()
					return nil
				}
			}
			if ctx.db != nil && ctx.db.core != nil {
				ctx.db.core.rowsDecoded.Add(1)
			}
			for j, si := range needCols {
				v, err := DecodeColumn(s, si, raw)
				if err != nil {
					return err
				}
				rowVals[j] = v
			}
			for gi := range groupCols {
				keyVals[gi] = rowVals[directGroupSlot[gi]]
			}
			keyBuf = appendPartitionKey(keyBuf[:0], keyVals)
			var g *streamAggGroup
			if len(groupCols) == 0 {
				g = groups[""]
			} else if gg, ok := groups[string(keyBuf)]; ok {
				g = gg
			} else {
				k := string(keyBuf)
				g = &streamAggGroup{keyVals: append([]any(nil), keyVals...), states: initStates()}
				groups[k] = g
				groupOrder = append(groupOrder, k)
			}
			for ai, st := range g.states {
				if slotIdx := directAggSlot[ai]; slotIdx >= 0 {
					argBuf[0] = rowVals[slotIdx]
					if err := st.accumulate(argBuf); err != nil {
						return err
					}
				} else if err := st.accumulate(nil); err != nil {
					return err
				}
			}
			return nil
		}
	} else {
		var budgetN uint64
		process = func(slot uint64, raw []byte) error {
			budgetN++
			if budgetN&255 == 0 {
				if err := ctx.checkBudgetNow(); err != nil {
					return err
				}
			}
			vals, err := decodePrunedRow(s, raw, idx)
			if err != nil {
				return err
			}
			rc := &rowCtx{rel: scanRel, vals: vals}
			env := ctx.withRow(rc)
			if where != nil {
				wv, err := evalE(env, where)
				if err != nil {
					return err
				}
				okv, err := truthySQL(wv)
				if err != nil {
					return err
				}
				if !okv {
					return nil
				}
			}
			var keyVals []any
			if len(groupCols) > 0 {
				keyVals = make([]any, len(groupCols))
				for gi, gc := range groupCols {
					keyVals[gi] = vals[gc.relIdx]
				}
			}
			g := ensureGroup(keyVals)
			for _, st := range g.states {
				if err := st.update(env); err != nil {
					return err
				}
			}
			return nil
		}
	}
	scanned := false
	if useDirect && where == nil {
		slots := t.SlotCount()
		workers := runtime.GOMAXPROCS(0)
		if workers > 8 {
			workers = 8
		}
		if workers > 1 && slots >= 8192 {
			scanned = true
			chunk := (slots + uint64(workers) - 1) / uint64(workers)
			localGroups := make([]map[string]*streamAggGroup, workers)
			localOrders := make([][]string, workers)
			errs := make([]error, workers)
			var wg sync.WaitGroup
			for w := 0; w < workers; w++ {
				start := uint64(w) * chunk
				end := start + chunk
				if start >= slots {
					continue
				}
				wg.Add(1)
				go func(w int, start, end uint64) {
					defer wg.Done()
					groupsLocal := map[string]*streamAggGroup{}
					var orderLocal []string
					rowVals := make([]any, len(needCols))
					keyBuf := make([]byte, 0, 64)
					keyVals := make([]any, len(groupCols))
					argBuf := make([]any, 1)
					var n uint64
					errs[w] = t.ScanRange(start, end, func(slot uint64, raw []byte) error {
						n++
						if n&511 == 0 {
							if err := ctx.checkBudgetNow(); err != nil {
								return err
							}
						}
						if raw[0] != StatusLive {
							return nil
						}
						for j, si := range needCols {
							v, err := DecodeColumn(s, si, raw)
							if err != nil {
								return err
							}
							rowVals[j] = v
						}
						for gi := range groupCols {
							keyVals[gi] = rowVals[directGroupSlot[gi]]
						}
						keyBuf = appendPartitionKey(keyBuf[:0], keyVals)
						var g *streamAggGroup
						if len(groupCols) == 0 {
							g = groupsLocal[""]
							if g == nil {
								g = &streamAggGroup{keyVals: append([]any(nil), keyVals...), states: initStates()}
								groupsLocal[""] = g
								orderLocal = append(orderLocal, "")
							}
						} else if gg, ok := groupsLocal[string(keyBuf)]; ok {
							g = gg
						} else {
							k := string(keyBuf)
							g = &streamAggGroup{keyVals: append([]any(nil), keyVals...), states: initStates()}
							groupsLocal[k] = g
							orderLocal = append(orderLocal, k)
						}
						for ai, st := range g.states {
							if slotIdx := directAggSlot[ai]; slotIdx >= 0 {
								argBuf[0] = rowVals[slotIdx]
								if err := st.accumulate(argBuf); err != nil {
									return err
								}
							} else if err := st.accumulate(nil); err != nil {
								return err
							}
						}
						return nil
					})
					localGroups[w] = groupsLocal
					localOrders[w] = orderLocal
				}(w, start, end)
			}
			wg.Wait()
			for _, e := range errs {
				if e != nil {
					return nil, true, e
				}
			}
			for w := 0; w < workers; w++ {
				for _, k := range localOrders[w] {
					lg := localGroups[w][k]
					if lg == nil {
						continue
					}
					if gg, ok := groups[k]; ok {
						for i := range gg.states {
							gg.states[i].merge(lg.states[i])
						}
					} else {
						groups[k] = lg
						groupOrder = append(groupOrder, k)
					}
				}
			}
		}
	}
	if !scanned {
		if where != nil {
			if plan := ctx.db.tableAccessPlan(tn.Name, where, nil, ctx.params); plan != nil {
				usingCovering := false
				if idxCols := planIndexCols(plan); indexColumnsCover(idxCols, keep) {
					// Covered aggregates require exact numeric group/output
					// columns; COUNT and COUNT(expr) are always numeric.
					safe := true
					for _, gc := range groupCols {
						col := s.ColumnByName(gc.name)
						if col == nil || !columnNumericEncoding(col.Type) {
							safe = false
							break
						}
					}
					if safe {
						for _, fc := range aggFuncs {
							if fc.Star {
								continue
							}
							up := strings.ToUpper(fc.Name)
							if up == "COUNT" {
								continue
							}
							if len(fc.Args) != 1 {
								safe = false
								break
							}
							ref, ok := fc.Args[0].(*query.ColumnRef)
							if !ok {
								safe = false
								break
							}
							col := s.ColumnByName(ref.Name)
							if col == nil || !columnNumericEncoding(col.Type) {
								safe = false
								break
							}
						}
					}
					if safe {
						entries, ok, cerr := ctx.db.coveringPlanEntries(plan, ctx.params)
						if cerr != nil {
							return nil, true, cerr
						}
						if ok {
							buf := make([]byte, s.RowWidth)
							for _, ent := range entries {
								raw, berr := buildCoveringRawRow(s, idxCols, ent.vals, buf)
								if berr != nil {
									return nil, true, berr
								}
								if perr := process(ent.slot, raw); perr != nil {
									return nil, true, perr
								}
							}
							usingCovering = true
						}
					}
				}
				if !usingCovering {
					if err := ctx.db.scanPlanRows(plan, ctx.params, process); err != nil {
						return nil, true, err
					}
				}
			} else {
				if err := t.Scan(func(slot uint64, raw []byte) error {
					if raw[0] != StatusLive {
						return nil
					}
					return process(slot, raw)
				}); err != nil {
					return nil, true, err
				}
			}
		} else {
			if err := t.Scan(func(slot uint64, raw []byte) error {
				if raw[0] != StatusLive {
					return nil
				}
				return process(slot, raw)
			}); err != nil {
				return nil, true, err
			}
		}
	}

	results := make([]topKEntry, 0, len(groups))
	var seq int64
	for _, key := range groupOrder {
		g := groups[key]
		finalVals := make([]any, len(scanRel.cols))
		for gi, gc := range groupCols {
			finalVals[gc.relIdx] = g.keyVals[gi]
		}
		rc := &rowCtx{rel: scanRel, vals: finalVals}
		env := ctx.withRow(rc)
		aggMap := make(map[*query.FuncCall]any, len(aggFuncs))
		for i, st := range g.states {
			aggMap[aggFuncs[i]] = st.finalize()
		}
		env.streamAgg = aggMap
		outVals := make([]any, len(specs))
		for i, sp := range specs {
			var v any
			if sp.directIdx >= 0 && sp.directRel == scanRel && sp.directIdx < len(finalVals) {
				v = finalVals[sp.directIdx]
			} else {
				v, err = evalE(env, sp.expr)
				if err != nil {
					return nil, true, err
				}
			}
			outVals[i] = v
		}
		aliases := make(map[string]any, len(specs))
		for i, sp := range specs {
			aliases[strings.ToLower(sp.name)] = outVals[i]
		}
		env.aliases = aliases
		if sel.Having != nil {
			hv, err := evalE(env, sel.Having)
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
			kv, err := evalE(env, keyExpr)
			if err != nil {
				return nil, true, err
			}
			keys[k] = kv
		}
		results = append(results, topKEntry{vals: outVals, keys: keys, seq: seq})
		seq++
	}
	topKApplied := false
	if len(sel.OrderBy) > 0 {
		offset, limit, err := ctx.evalLimitOffset(sel, nil)
		if err != nil {
			return nil, true, err
		}
		if limit >= 0 && offset >= 0 && offset <= 100000 && limit <= 100000 && offset+limit <= 100000 {
			h := &topKHeap{orderBy: sel.OrderBy, limit: int(offset + limit)}
			for _, e := range results {
				h.add(e)
			}
			sorted := h.sorted()
			start := int(offset)
			if start > len(sorted) {
				start = len(sorted)
			}
			end := start + int(limit)
			if end > len(sorted) {
				end = len(sorted)
			}
			results = sorted[start:end]
			topKApplied = true
		} else {
			ctx.db.noteSortRows(int64(len(results)))
			sort.SliceStable(results, func(i, j int) bool {
				return topKCompare(results[i], results[j], sel.OrderBy) < 0
			})
		}
	}
	ctx.db.noteGroupRows(int64(len(groupOrder)))
	if !topKApplied {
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
	}
	rows := make([][]any, len(results))
	for i, r := range results {
		rows[i] = r.vals
	}
	return &relation{cols: outCols, rows: rows}, true, nil
}
