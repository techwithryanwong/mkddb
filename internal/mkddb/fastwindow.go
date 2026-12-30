package mkddb

import (
	"errors"
	"fmt"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"

	"world.local/playground/internal/mkddb/query"
)

const maxFastWindowTargets = 512

// windowOrderCompare matches window.go's sort comparator: NULLs first, then
// ASC/DESC per order item.
func windowOrderCompare(a, b []any, orderBy []query.OrderItem) int {
	for k, o := range orderBy {
		var av, bv any
		if k < len(a) {
			av = a[k]
		}
		if k < len(b) {
			bv = b[k]
		}
		cmp, hasNull, err := compareSQL(av, bv)
		if err != nil {
			continue
		}
		if hasNull {
			if av == nil && bv == nil {
				continue
			}
			if av == nil {
				if o.Desc {
					return 1
				}
				return -1
			}
			if o.Desc {
				return -1
			}
			return 1
		}
		if cmp == 0 {
			continue
		}
		if o.Desc {
			if cmp > 0 {
				return -1
			}
			return 1
		}
		if cmp < 0 {
			return -1
		}
		return 1
	}
	return 0
}

func appendPartitionKey(dst []byte, vals []any) []byte {
	for _, v := range vals {
		switch x := v.(type) {
		case nil:
			dst = append(dst, 'N')
		case string:
			dst = append(dst, 'S')
			dst = strconv.AppendInt(dst, int64(len(x)), 10)
			dst = append(dst, ':')
			dst = append(dst, x...)
		case []byte:
			dst = append(dst, 'S')
			dst = strconv.AppendInt(dst, int64(len(x)), 10)
			dst = append(dst, ':')
			dst = append(dst, x...)
		case int64:
			dst = append(dst, 'I')
			dst = strconv.AppendInt(dst, x, 10)
		case int:
			dst = append(dst, 'I')
			dst = strconv.AppendInt(dst, int64(x), 10)
		case float64:
			dst = append(dst, 'F')
			dst = strconv.AppendFloat(dst, x, 'g', -1, 64)
		case bool:
			if x {
				dst = append(dst, 'T')
			} else {
				dst = append(dst, 'F')
			}
		default:
			dst = append(dst, 'O')
		}
		dst = append(dst, '|')
	}
	return dst
}

func exprContainsSubquery(e query.Expr) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *query.ExistsExpr, *query.SubqueryExpr:
		return true
	case *query.InExpr:
		if x.Query != nil || exprContainsSubquery(x.X) {
			return true
		}
		for _, it := range x.List {
			if exprContainsSubquery(it) {
				return true
			}
		}
	case *query.UnaryExpr:
		return exprContainsSubquery(x.X)
	case *query.BinaryExpr:
		return exprContainsSubquery(x.Left) || exprContainsSubquery(x.Right)
	case *query.BetweenExpr:
		return exprContainsSubquery(x.X) || exprContainsSubquery(x.Low) || exprContainsSubquery(x.High)
	case *query.IsNullExpr:
		return exprContainsSubquery(x.X)
	case *query.LikeExpr:
		return exprContainsSubquery(x.X) || exprContainsSubquery(x.Pattern)
	case *query.CaseExpr:
		if exprContainsSubquery(x.Operand) || exprContainsSubquery(x.Else) {
			return true
		}
		for _, w := range x.Whens {
			if exprContainsSubquery(w.Cond) || exprContainsSubquery(w.Value) {
				return true
			}
		}
	case *query.FuncCall:
		for _, a := range x.Args {
			if exprContainsSubquery(a) {
				return true
			}
		}
	}
	return false
}

// tryFastWindowSelect streams a single-table window query when all window
// functions are ROW_NUMBER/RANK over the same partition/order columns and the
// query has no outer ORDER BY. Only the first offset+limit candidate rows are
// retained; ranks are counted against those candidates in one table scan.
func (ctx *evalCtx) tryFastWindowSelect(sel *query.Select) (*relation, bool, error) {
	if selectHasEnumOrSetSemantics(ctx.db, sel) {
		return nil, false, nil
	}
	if sel == nil || sel.With != nil || len(sel.Unions) > 0 || sel.Into != nil ||
		sel.Star || sel.CountStar || sel.WithRollup || len(sel.GroupBy) > 0 || sel.Having != nil ||
		selectIsDistinct(sel) || len(sel.Items) == 0 ||
		sel.Limit == nil && sel.LimitExpr == nil {
		return nil, false, nil
	}
	tn, ok := sel.From.(*query.TableName)
	if !ok || len(tn.ColumnAliases) > 0 {
		return nil, false, nil
	}
	if ctx.db == nil {
		return nil, false, nil
	}
	name := strings.ToLower(tn.Name)
	alias := name
	if tn.HasAlias && tn.Alias != "" {
		alias = strings.ToLower(tn.Alias)
	}
	if name == "dual" {
		return nil, false, nil
	}
	if _, exists := ctx.ctes[name]; exists {
		return nil, false, nil
	}
	if _, exists := ctx.db.views[name]; exists {
		return nil, false, nil
	}
	if selHasAggregate(sel) {
		return nil, false, nil
	}
	var winFuncs []*query.FuncCall
	for _, it := range sel.Items {
		if it.Star {
			return nil, false, nil
		}
		if exprContainsSubquery(it.Expr) {
			return nil, false, nil
		}
		collectWindowFuncs(it.Expr, &winFuncs)
	}
	winFuncs = dedupeWindowFuncs(winFuncs)
	if len(winFuncs) == 0 {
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
	idx := pruningIndices(s, keep)
	scanRel := &relation{cols: schemaRelColumnsFor(s, alias, keep)}
	if len(scanRel.cols) == 0 || len(idx) != len(scanRel.cols) {
		return nil, false, nil
	}

	defs := map[string]*query.WindowSpec{}
	for _, wd := range sel.Window {
		defs[strings.ToLower(wd.Name)] = wd.Spec
	}
	winNames := make([]string, len(winFuncs))
	extended := len(sel.OrderBy) > 0
	for i, fc := range winFuncs {
		wn := strings.ToUpper(fc.Name)
		switch wn {
		case "ROW_NUMBER", "RANK", "DENSE_RANK":
		case "LAG", "LEAD", "NTILE":
			extended = true
		default:
			return nil, false, nil
		}
		winNames[i] = wn
		spec, err := resolveWindowSpec(fc.Over, defs)
		if err != nil {
			return nil, false, nil
		}
		if spec.Unit != "" || len(spec.Frame) > 0 {
			return nil, false, nil
		}
	}
	if extended {
		return ctx.tryFastWindowExtended(sel, t, s, keep, idx, scanRel, winFuncs, winNames, defs)
	}
	var partIdx, orderIdx []int
	var orderBy []query.OrderItem
	for i, fc := range winFuncs {
		spec, err := resolveWindowSpec(fc.Over, defs)
		if err != nil {
			return nil, false, nil
		}
		pi := make([]int, len(spec.PartitionBy))
		for j, pe := range spec.PartitionBy {
			ref, ok := pe.(*query.ColumnRef)
			if !ok {
				return nil, false, nil
			}
			ri, amb, found := findColumnInRel(scanRel, ref)
			if !found || amb {
				return nil, false, nil
			}
			pi[j] = ri
		}
		oi := make([]int, len(spec.OrderBy))
		for j, oe := range spec.OrderBy {
			if oe.Expr == nil {
				oe.Expr = &query.ColumnRef{Name: oe.Column}
			}
			ref, ok := oe.Expr.(*query.ColumnRef)
			if !ok {
				return nil, false, nil
			}
			ri, amb, found := findColumnInRel(scanRel, ref)
			if !found || amb {
				return nil, false, nil
			}
			oi[j] = ri
		}
		if i == 0 {
			partIdx = pi
			orderIdx = oi
			orderBy = append([]query.OrderItem(nil), spec.OrderBy...)
			for j := range orderBy {
				if orderBy[j].Expr == nil {
					orderBy[j].Expr = &query.ColumnRef{Name: orderBy[j].Column}
				}
			}
		} else {
			if len(pi) != len(partIdx) || len(oi) != len(orderIdx) || len(spec.OrderBy) != len(orderBy) {
				return nil, false, nil
			}
			for j := range pi {
				if pi[j] != partIdx[j] {
					return nil, false, nil
				}
			}
			for j := range oi {
				if oi[j] != orderIdx[j] || spec.OrderBy[j].Desc != orderBy[j].Desc {
					return nil, false, nil
				}
			}
		}
	}

	offset, limit, err := ctx.evalLimitOffset(sel, nil)
	if err != nil {
		return nil, false, err
	}
	if offset < 0 || limit < 0 || limit == 0 && offset == 0 {
		if limit < 0 {
			return nil, false, nil
		}
	}
	capK := offset + limit
	if limit == 0 {
		specs, serr := expandSelectItems(scanRel, sel)
		if serr != nil {
			return nil, false, nil
		}
		cols := make([]relColumn, len(specs))
		for i, sp := range specs {
			cols[i] = relColumn{Name: sp.name}
			applyOutputColumnType(ctx, &cols[i], scanRel, sp)
		}
		return &relation{cols: cols, rows: nil}, true, nil
	}
	if capK <= 0 || capK > maxFastWindowTargets {
		return nil, false, nil
	}
	var fastWhere fastPred
	if sel.Where != nil {
		fw, ok, err := compileFastPredicate(sel.Where, s, ctx.params)
		if err != nil || !ok {
			return nil, false, nil
		}
		fastWhere = fw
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
	partSchema := make([]int, len(partIdx))
	for i, ri := range partIdx {
		partSchema[i] = idx[ri]
	}
	orderSchema := make([]int, len(orderIdx))
	for i, ri := range orderIdx {
		orderSchema[i] = idx[ri]
	}

	type targetRec struct {
		vals         []any
		partKey      string
		orderKeys    []any
		rowNumBefore int64
		rankBefore   int64
		denseBefore  int64
		slot         uint64
	}
	var targets []targetRec
	var targetsByPart map[string][]int
	pairwiseDone := false
	buildPartIndex := func() {
		if pairwiseDone {
			return
		}
		pairwiseDone = true
		targetsByPart = make(map[string][]int, len(targets))
		for j := range targets {
			targetsByPart[targets[j].partKey] = append(targetsByPart[targets[j].partKey], j)
		}
		for j := 0; j < len(targets); j++ {
			for i := 0; i < len(targets); i++ {
				if i == j || targets[i].partKey != targets[j].partKey {
					continue
				}
				cmp := windowOrderCompare(targets[i].orderKeys, targets[j].orderKeys, orderBy)
				if cmp < 0 {
					targets[j].rowNumBefore++
					targets[j].rankBefore++
				} else if cmp == 0 && i < j {
					// Stable order: an earlier scan row with equal keys ranks first.
					targets[j].rowNumBefore++
				}
			}
		}
		// Dense rank: count distinct order-key groups strictly before each target.
		for j := 0; j < len(targets); j++ {
			seen := map[string]bool{}
			for i := 0; i < len(targets); i++ {
				if i == j || targets[i].partKey != targets[j].partKey {
					continue
				}
				if windowOrderCompare(targets[i].orderKeys, targets[j].orderKeys, orderBy) < 0 {
					key := fmt.Sprintf("%v", targets[i].orderKeys)
					if !seen[key] {
						seen[key] = true
						targets[j].denseBefore++
					}
				}
			}
		}
	}
	rowMatches := func(raw []byte) (bool, error) {
		if raw[0] != StatusLive {
			return false, nil
		}
		if sel.Where != nil {
			v, err := fastWhere(raw)
			if err != nil {
				return false, err
			}
			if v != 1 {
				return false, nil
			}
		}
		return true, nil
	}
	hasDense := false
	for _, wn := range winNames {
		if wn == "DENSE_RANK" {
			hasDense = true
		}
	}
	workers := runtime.GOMAXPROCS(0)
	if workers > 8 {
		workers = 8
	}
	slots := t.SlotCount()
	var accessPlan *Plan
	if sel.Where != nil && ctx.db != nil {
		accessPlan = ctx.db.tableAccessPlan(name, sel.Where, nil, ctx.params)
	}
	parallel := workers > 1 && slots >= 4096 && accessPlan == nil && !hasDense
	if parallel {
		if ctx.db != nil && ctx.db.core != nil {
			ctx.db.core.parallelWindows.Add(1)
		}
		chunk := (slots + uint64(workers) - 1) / uint64(workers)
		type chunkResult struct {
			targets []targetRec
			err     error
		}
		results := make([]chunkResult, workers)
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			startSlot := uint64(w) * chunk
			endSlot := startSlot + chunk
			if endSlot > slots {
				endSlot = slots
			}
			if startSlot >= endSlot {
				continue
			}
			wg.Add(1)
			go func(w int, startSlot, endSlot uint64) {
				defer wg.Done()
				var local []targetRec
				var pkeyBuf []byte
				err := t.ScanRange(startSlot, endSlot, func(slot uint64, raw []byte) error {
					ok, err := rowMatches(raw)
					if err != nil {
						return err
					}
					if !ok {
						return nil
					}
					if len(local) >= int(capK) {
						return errStopScan
					}
					vals, err := decodePrunedRow(s, raw, idx)
					if err != nil {
						return err
					}
					pv := make([]any, len(partIdx))
					for i, ri := range partIdx {
						pv[i] = vals[ri]
					}
					ov := make([]any, len(orderIdx))
					for i, ri := range orderIdx {
						ov[i] = vals[ri]
					}
					pkeyBuf = appendPartitionKey(pkeyBuf[:0], pv)
					local = append(local, targetRec{vals: vals, partKey: string(pkeyBuf), orderKeys: ov, slot: slot})
					return nil
				})
				if err != nil && !errors.Is(err, errStopScan) {
					results[w].err = err
					return
				}
				results[w].targets = local
			}(w, startSlot, endSlot)
		}
		wg.Wait()
		for w := 0; w < workers; w++ {
			if results[w].err != nil {
				return nil, true, results[w].err
			}
			if len(targets) >= int(capK) {
				break
			}
			need := int(capK) - len(targets)
			add := results[w].targets
			if len(add) > need {
				add = add[:need]
			}
			targets = append(targets, add...)
		}
		buildPartIndex()
		if len(targets) == int(capK) {
			// Second parallel pass counts non-target rows (slot > last target)
			// against the merged target set, then merges per-worker counts.
			cutoff := targets[len(targets)-1].slot
			perWorker := make([][]int64, workers)
			errs := make([]error, workers)
			var wg2 sync.WaitGroup
			for w := 0; w < workers; w++ {
				startSlot := uint64(w) * chunk
				endSlot := startSlot + chunk
				if endSlot > slots {
					endSlot = slots
				}
				if startSlot <= cutoff {
					startSlot = cutoff + 1
				}
				if startSlot >= endSlot {
					continue
				}
				wg2.Add(1)
				go func(w int, startSlot, endSlot uint64) {
					defer wg2.Done()
					counts := make([]int64, 2*len(targets))
					partVals := make([]any, len(partSchema))
					orderVals := make([]any, len(orderSchema))
					var pbuf []byte
					errs[w] = t.ScanRange(startSlot, endSlot, func(slot uint64, raw []byte) error {
						ok, err := rowMatches(raw)
						if err != nil {
							return err
						}
						if !ok {
							return nil
						}
						for i, si := range partSchema {
							v, err := DecodeColumn(s, si, raw)
							if err != nil {
								return err
							}
							partVals[i] = v
						}
						pbuf = appendPartitionKey(pbuf[:0], partVals)
						cands := targetsByPart[string(pbuf)]
						if len(cands) == 0 {
							return nil
						}
						for i, si := range orderSchema {
							v, err := DecodeColumn(s, si, raw)
							if err != nil {
								return err
							}
							orderVals[i] = v
						}
						for _, ti := range cands {
							cmp := windowOrderCompare(orderVals, targets[ti].orderKeys, orderBy)
							if cmp < 0 {
								counts[2*ti]++
								counts[2*ti+1]++
							}
						}
						return nil
					})
					if errs[w] == nil {
						perWorker[w] = counts
					}
				}(w, startSlot, endSlot)
			}
			wg2.Wait()
			for _, e := range errs {
				if e != nil {
					return nil, true, e
				}
			}
			for w := 0; w < workers; w++ {
				counts := perWorker[w]
				if counts == nil {
					continue
				}
				for ti := range targets {
					targets[ti].rowNumBefore += counts[2*ti]
					targets[ti].rankBefore += counts[2*ti+1]
				}
			}
		}
	} else {
		partBuf := make([]any, len(partSchema))
		orderBuf := make([]any, len(orderSchema))
		var pkeyBuf []byte
		var budgetN uint64
		var denseSeen []map[string]bool
		runRow := func(slot uint64, raw []byte) error {
			budgetN++
			if budgetN&255 == 0 {
				if err := ctx.checkBudgetNow(); err != nil {
					return err
				}
			}
			ok, err := rowMatches(raw)
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			if len(targets) < int(capK) {
				vals, err := decodePrunedRow(s, raw, idx)
				if err != nil {
					return err
				}
				pv := make([]any, len(partIdx))
				for i, ri := range partIdx {
					pv[i] = vals[ri]
				}
				ov := make([]any, len(orderIdx))
				for i, ri := range orderIdx {
					ov[i] = vals[ri]
				}
				pkeyBuf = appendPartitionKey(pkeyBuf[:0], pv)
				targets = append(targets, targetRec{vals: vals, partKey: string(pkeyBuf), orderKeys: ov, slot: slot})
				if len(targets) == int(capK) {
					buildPartIndex()
					denseSeen = make([]map[string]bool, len(targets))
					for ti := range denseSeen {
						denseSeen[ti] = map[string]bool{}
					}
				}
				return nil
			}
			if !pairwiseDone {
				buildPartIndex()
				if denseSeen == nil {
					denseSeen = make([]map[string]bool, len(targets))
					for ti := range denseSeen {
						denseSeen[ti] = map[string]bool{}
					}
				}
			}
			for i, si := range partSchema {
				v, err := DecodeColumn(s, si, raw)
				if err != nil {
					return err
				}
				partBuf[i] = v
			}
			pkeyBuf = appendPartitionKey(pkeyBuf[:0], partBuf)
			cands := targetsByPart[string(pkeyBuf)]
			if len(cands) == 0 {
				return nil
			}
			for i, si := range orderSchema {
				v, err := DecodeColumn(s, si, raw)
				if err != nil {
					return err
				}
				orderBuf[i] = v
			}
			for _, ti := range cands {
				cmp := windowOrderCompare(orderBuf, targets[ti].orderKeys, orderBy)
				if cmp < 0 {
					targets[ti].rowNumBefore++
					targets[ti].rankBefore++
					if hasDense {
						key := fmt.Sprintf("%v", orderBuf)
						if !denseSeen[ti][key] {
							denseSeen[ti][key] = true
							targets[ti].denseBefore++
						}
					}
				}
			}
			return nil
		}
		var iscanErr error
		if accessPlan != nil {
			// Preserve stable slot order for window tie-breaking when using an
			// index access path.
			type wCand struct {
				slot uint64
				raw  []byte
			}
			var cands []wCand
			iscanErr = ctx.db.scanPlanRows(accessPlan, ctx.params, func(slot uint64, raw []byte) error {
				cp := make([]byte, len(raw))
				copy(cp, raw)
				cands = append(cands, wCand{slot: slot, raw: cp})
				return nil
			})
			if iscanErr == nil {
				sort.Slice(cands, func(i, j int) bool { return cands[i].slot < cands[j].slot })
				for _, c := range cands {
					if rerr := runRow(c.slot, c.raw); rerr != nil {
						iscanErr = rerr
						break
					}
				}
			}
		} else {
			iscanErr = t.Scan(runRow)
		}
		if iscanErr != nil {
			return nil, true, iscanErr
		}
		if !pairwiseDone {
			buildPartIndex()
		}
	}
	start := int(offset)
	if start > len(targets) {
		start = len(targets)
	}
	end := start + int(limit)
	if end > len(targets) {
		end = len(targets)
	}
	rows := make([][]any, 0, end-start)
	for _, tgt := range targets[start:end] {
		rc := &rowCtx{rel: scanRel, vals: tgt.vals}
		env := ctx.withRow(rc)
		env.rowIndex = 0
		wr := make(map[*query.FuncCall][]any, len(winFuncs))
		for wi, wf := range winFuncs {
			var val int64
			switch winNames[wi] {
			case "ROW_NUMBER":
				val = tgt.rowNumBefore + 1
			case "DENSE_RANK":
				val = tgt.denseBefore + 1
			default:
				val = tgt.rankBefore + 1
			}
			wr[wf] = []any{val}
		}
		env.windowResults = wr
		out := make([]any, len(specs))
		for i, sp := range specs {
			if sp.directIdx >= 0 && sp.directRel == scanRel && sp.directIdx < len(tgt.vals) {
				out[i] = tgt.vals[sp.directIdx]
				continue
			}
			v, err := evalE(env, sp.expr)
			if err != nil {
				return nil, true, err
			}
			out[i] = v
		}
		rows = append(rows, out)
	}
	return &relation{cols: outCols, rows: rows}, true, nil
}

// sliceTopKEntries applies ORDER BY/OFFSET/LIMIT to already-projected entries.
// It preserves scan order for ties via the entry sequence number.
func sliceTopKEntries(entries []topKEntry, orderBy []query.OrderItem, offset, limit int64) [][]any {
	if limit == 0 || len(entries) == 0 {
		return nil
	}
	if offset < 0 {
		offset = 0
	}
	var ordered []topKEntry
	if len(orderBy) > 0 {
		if limit >= 0 && offset+limit <= 100000 {
			h := &topKHeap{orderBy: orderBy, limit: int(offset + limit)}
			for _, e := range entries {
				h.add(e)
			}
			ordered = h.sorted()
		} else {
			ordered = append([]topKEntry(nil), entries...)
			sort.SliceStable(ordered, func(i, j int) bool {
				return topKCompare(ordered[i], ordered[j], orderBy) < 0
			})
		}
	} else {
		ordered = entries
	}
	start := int(offset)
	if start > len(ordered) {
		start = len(ordered)
	}
	end := len(ordered)
	if limit >= 0 && int64(end) > offset+limit {
		end = int(offset + limit)
	}
	rows := make([][]any, 0, end-start)
	for _, e := range ordered[start:end] {
		rows = append(rows, e.vals)
	}
	return rows
}

// tryFastWindowExtended handles window queries involving LAG/LEAD/NTILE or an
// outer ORDER BY / OFFSET tail. It materializes the filtered candidate rows so
// full window semantics (neighbors for LAG/LEAD, bucket sizes for NTILE and
// stable tie ordering) stay exact, then applies top-K pruning on the projected
// rows. This is still substantially cheaper than the general relational
// engine for the common single-table partition/rank shape.
func (ctx *evalCtx) tryFastWindowExtended(sel *query.Select, t *Table, s *Schema, keep map[string]bool, idx []int, scanRel *relation, winFuncs []*query.FuncCall, winNames []string, defs map[string]*query.WindowSpec) (*relation, bool, error) {
	offset, limit, err := ctx.evalLimitOffset(sel, nil)
	if err != nil {
		return nil, false, err
	}
	if offset < 0 || limit < 0 {
		return nil, false, nil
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
	var fastWhere fastPred
	if sel.Where != nil {
		fw, ok, ferr := compileFastPredicate(sel.Where, s, ctx.params)
		if ferr != nil || !ok {
			return nil, false, nil
		}
		fastWhere = fw
	}

	type rowHit struct {
		slot uint64
		vals []any
	}
	var hits []rowHit
	visit := func(slot uint64, raw []byte) error {
		if raw[0] != StatusLive {
			return nil
		}
		if sel.Where != nil {
			v, err := fastWhere(raw)
			if err != nil {
				return err
			}
			if v != 1 {
				return nil
			}
		}
		vals, err := decodePrunedRow(s, raw, idx)
		if err != nil {
			return err
		}
		hits = append(hits, rowHit{slot: slot, vals: vals})
		return nil
	}
	var accessPlan *Plan
	if sel.Where != nil && ctx.db != nil {
		accessPlan = ctx.db.tableAccessPlan(strings.ToLower(s.Name), sel.Where, nil, ctx.params)
	}
	var budgetN uint64
	if accessPlan != nil {
		err = ctx.db.scanPlanRows(accessPlan, ctx.params, func(slot uint64, raw []byte) error {
			budgetN++
			if budgetN&255 == 0 {
				if err := ctx.checkBudgetNow(); err != nil {
					return err
				}
			}
			return visit(slot, raw)
		})
		if err != nil {
			return nil, true, err
		}
		sort.Slice(hits, func(i, j int) bool { return hits[i].slot < hits[j].slot })
	} else {
		err = t.Scan(func(slot uint64, raw []byte) error {
			budgetN++
			if budgetN&255 == 0 {
				if err := ctx.checkBudgetNow(); err != nil {
					return err
				}
			}
			return visit(slot, raw)
		})
		if err != nil {
			return nil, true, err
		}
	}
	if len(hits) == 0 {
		return &relation{cols: outCols, rows: nil}, true, nil
	}
	rcs := make([]rowCtx, len(hits))
	envPool := make([]evalCtx, len(hits))
	cands := make([]*evalCtx, len(hits))
	for i := range hits {
		rcs[i] = rowCtx{rel: scanRel, vals: hits[i].vals, idx: int(hits[i].slot)}
		envPool[i] = *ctx.withRow(&rcs[i])
		envPool[i].rowIndex = i
		cands[i] = &envPool[i]
	}
	results, err := computeWindowResults(cands, winFuncs, defs)
	if err != nil {
		return nil, true, err
	}
	for _, env := range cands {
		env.windowResults = results
	}
	orderExprs := make([]query.Expr, len(sel.OrderBy))
	for k, o := range sel.OrderBy {
		e := o.Expr
		if e == nil {
			e = &query.ColumnRef{Name: o.Column}
		}
		orderExprs[k] = e
	}
	entries := make([]topKEntry, 0, len(cands))
	for i, env := range cands {
		out := make([]any, len(specs))
		aliases := make(map[string]any, len(specs))
		for j, sp := range specs {
			var v any
			if sp.directIdx >= 0 && sp.directRel == scanRel && sp.directIdx < len(hits[i].vals) {
				v = hits[i].vals[sp.directIdx]
			} else {
				var verr error
				v, verr = evalE(env, sp.expr)
				if verr != nil {
					return nil, true, verr
				}
			}
			out[j] = v
			aliases[strings.ToLower(sp.name)] = v
		}
		env.aliases = aliases
		keys := make([]any, len(sel.OrderBy))
		for k, oe := range orderExprs {
			v, verr := evalE(env, oe)
			if verr != nil {
				return nil, true, verr
			}
			keys[k] = v
		}
		entries = append(entries, topKEntry{vals: out, keys: keys, seq: int64(i)})
	}
	rows := sliceTopKEntries(entries, sel.OrderBy, offset, limit)
	if ctx.db != nil && ctx.db.core != nil && len(sel.OrderBy) > 0 {
		ctx.db.core.topKStreamed.Add(1)
	}
	_ = winNames
	return &relation{cols: outCols, rows: rows}, true, nil
}
