package mkddb

import (
	"errors"
	"runtime"
	"sort"
	"strings"
	"sync"

	"world.local/playground/internal/mkddb/query"
)

type topKEntry struct {
	vals  []any
	keys  []any
	seq   int64
	jsons []bool
	raw   []byte
}

// topKCompare returns -1 if a sorts before b, 1 if after, 0 if equal.
func topKCompare(a, b topKEntry, orderBy []query.OrderItem) int {
	for k, o := range orderBy {
		var ak, bk any
		if k < len(a.keys) {
			ak = a.keys[k]
		}
		if k < len(b.keys) {
			bk = b.keys[k]
		}
		var cmp int
		var hasNull bool
		var err error
		isJSON := (k < len(a.jsons) && a.jsons[k]) || (k < len(b.jsons) && b.jsons[k])
		if isJSON {
			if ak == nil || bk == nil {
				hasNull = true
			} else {
				cmp = jsonCompareSQLValues(ak, bk, true, true)
			}
		} else {
			cmp, hasNull, err = compareSQL(ak, bk)
		}
		if err != nil {
			continue
		}
		if hasNull {
			if ak == nil && bk == nil {
				continue
			}
			if ak == nil {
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
	if a.seq < b.seq {
		return -1
	}
	if a.seq > b.seq {
		return 1
	}
	return 0
}

type topKHeap struct {
	entries []topKEntry
	orderBy []query.OrderItem
	limit   int
}

func (h *topKHeap) Len() int { return len(h.entries) }
func (h *topKHeap) Less(i, j int) bool {
	// Max-heap by "worst first"; root is the worst retained row.
	return topKCompare(h.entries[i], h.entries[j], h.orderBy) > 0
}
func (h *topKHeap) Swap(i, j int) { h.entries[i], h.entries[j] = h.entries[j], h.entries[i] }
func (h *topKHeap) Push(x any)    { h.entries = append(h.entries, x.(topKEntry)) }
func (h *topKHeap) Pop() any {
	n := len(h.entries)
	e := h.entries[n-1]
	h.entries = h.entries[:n-1]
	return e
}

func (h *topKHeap) add(e topKEntry) {
	noteTopKSortRows(1)
	if h.limit <= 0 {
		return
	}
	if len(h.entries) < h.limit {
		heapPush(h, e)
		return
	}
	if topKCompare(e, h.entries[0], h.orderBy) < 0 {
		h.entries[0] = e
		heapFix(h, 0)
	}
}

func (h *topKHeap) sorted() []topKEntry {
	// The caller owns h.entries after scanning; sort a copy/alias in place.
	out := append([]topKEntry(nil), h.entries...)
	sort.SliceStable(out, func(i, j int) bool {
		return topKCompare(out[i], out[j], h.orderBy) < 0
	})
	return out
}

// Tiny local heap helpers avoid pulling container/heap into hot call sites.
func heapPush(h *topKHeap, e topKEntry) {
	h.entries = append(h.entries, e)
	i := len(h.entries) - 1
	for i > 0 {
		p := (i - 1) / 2
		if !h.Less(i, p) {
			break
		}
		h.Swap(i, p)
		i = p
	}
}

func heapFix(h *topKHeap, i int) {
	n := len(h.entries)
	for {
		l, r := 2*i+1, 2*i+2
		worst := i
		if l < n && h.Less(l, worst) {
			worst = l
		}
		if r < n && h.Less(r, worst) {
			worst = r
		}
		if worst == i {
			return
		}
		h.Swap(i, worst)
		i = worst
	}
}

// tryFastTopKSelect handles single-table SELECT ... ORDER BY ... LIMIT
// queries that the legacy planner does not cover (expressions/aliases/etc.).
func (ctx *evalCtx) tryFastTopKSelect(sel *query.Select) (*relation, bool, error) {
	if selectHasEnumOrSetSemantics(ctx.db, sel) {
		return nil, false, nil
	}
	if sel == nil || sel.With != nil || len(sel.Unions) > 0 ||
		sel.Star || sel.CountStar || sel.GroupBy != nil || len(sel.GroupBy) > 0 || sel.Having != nil ||
		len(sel.OrderBy) == 0 || selectIsDistinct(sel) || sel.Into != nil {
		return nil, false, nil
	}
	if sel.Limit == nil && sel.LimitExpr == nil {
		return nil, false, nil
	}
	tn, ok := sel.From.(*query.TableName)
	if !ok || len(tn.ColumnAliases) > 0 || len(sel.Items) == 0 {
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
	if selHasAggregate(sel) {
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
	if len(winFuncs) > 0 {
		return nil, false, nil
	}
	// Reject subqueries in expressions for the streaming path.
	var hasSubq func(query.Expr) bool
	hasSubq = func(e query.Expr) bool {
		switch x := e.(type) {
		case *query.ExistsExpr, *query.SubqueryExpr:
			return true
		case *query.InExpr:
			if x.Query != nil {
				return true
			}
			if hasSubq(x.X) {
				return true
			}
			for _, it := range x.List {
				if hasSubq(it) {
					return true
				}
			}
		case *query.BinaryExpr:
			return hasSubq(x.Left) || hasSubq(x.Right)
		case *query.UnaryExpr:
			return hasSubq(x.X)
		case *query.FuncCall:
			for _, a := range x.Args {
				if hasSubq(a) {
					return true
				}
			}
		}
		return false
	}
	for _, it := range sel.Items {
		if hasSubq(it.Expr) {
			return nil, false, nil
		}
	}
	for _, o := range sel.OrderBy {
		if o.Expr != nil && hasSubq(o.Expr) {
			return nil, false, nil
		}
	}
	if sel.Where != nil && hasSubq(sel.Where) {
		return nil, false, nil
	}
	t, err := ctx.db.table(name)
	if err != nil {
		return nil, false, nil
	}
	keep, ok := ctx.colPrune[alias]
	if !ok || keep == nil {
		return nil, false, nil
	}
	offset, limit, err := ctx.evalLimitOffset(sel, nil)
	if err != nil || limit < 0 {
		return nil, false, nil
	}
	if offset < 0 {
		return nil, false, nil
	}
	if offset > int64(^uint(0)>>1) || limit > int64(^uint(0)>>1)-offset {
		return nil, false, nil
	}
	capK := int(offset + limit)
	s := t.Schema
	idx := pruningIndices(s, keep)
	scanRel := &relation{cols: schemaRelColumnsFor(s, alias, keep)}
	specs, err := expandSelectItems(scanRel, sel)
	if err != nil {
		return nil, false, nil
	}
	outCols := make([]relColumn, len(specs))
	for i, sp := range specs {
		outCols[i] = relColumn{Name: sp.name}
		applyOutputColumnType(ctx, &outCols[i], scanRel, sp)
	}
	h := &topKHeap{orderBy: sel.OrderBy, limit: capK}
	var budgetN uint64
	where := sel.Where
	var matcher *rawPredMatcher
	if where != nil && ctx.rawPredAllowed {
		m, ok, merr := compileRawPredMatcher(ctx.db, where, s, alias, ctx.params)
		if merr != nil {
			return nil, true, merr
		}
		if ok {
			matcher = m
		}
	}
	buildEntry := func(slot uint64, raw []byte) (topKEntry, bool, error) {
		if matcher != nil {
			pass, merr := matcher.match(raw)
			if merr != nil {
				return topKEntry{}, false, merr
			}
			if !pass {
				return topKEntry{}, false, nil
			}
		}
		vals, err := decodePrunedRow(s, raw, idx)
		if err != nil {
			return topKEntry{}, false, err
		}
		rc := &rowCtx{rel: scanRel, vals: vals}
		env := ctx.withRow(rc)
		if where != nil && matcher == nil {
			wv, err := evalE(env, where)
			if err != nil {
				return topKEntry{}, false, err
			}
			okv, err := truthySQL(wv)
			if err != nil {
				return topKEntry{}, false, err
			}
			if !okv {
				return topKEntry{}, false, nil
			}
		}
		out := make([]any, len(specs))
		aliases := make(map[string]any, len(specs))
		for i, sp := range specs {
			var v any
			if sp.directIdx >= 0 && sp.directRel == scanRel && sp.directIdx < len(vals) {
				v = vals[sp.directIdx]
			} else {
				v, err = evalE(env, sp.expr)
				if err != nil {
					return topKEntry{}, false, err
				}
			}
			out[i] = v
			aliases[strings.ToLower(sp.name)] = v
		}
		env.aliases = aliases
		keys := make([]any, len(sel.OrderBy))
		for k, o := range sel.OrderBy {
			keyExpr := o.Expr
			if keyExpr == nil {
				keyExpr = &query.ColumnRef{Name: o.Column}
			}
			v, err := evalE(env, keyExpr)
			if err != nil {
				return topKEntry{}, false, err
			}
			keys[k] = v
		}
		return topKEntry{vals: out, keys: keys, seq: int64(slot)}, true, nil
	}
	process := func(slot uint64, raw []byte) error {
		budgetN++
		if budgetN&255 == 0 {
			if err := ctx.checkBudgetNow(); err != nil {
				return err
			}
		}
		e, keep, err := buildEntry(slot, raw)
		if err != nil {
			return err
		}
		if keep {
			h.add(e)
		}
		return nil
	}
	var accessPlan *Plan
	if ctx.db != nil {
		accessPlan = ctx.db.tableAccessPlan(name, where, sel.OrderBy, ctx.params)
	}
	coveringOK := false
	var coveringEntries []secondaryIndexEntry
	if accessPlan != nil {
		idxCols := planIndexCols(accessPlan)
		outCols := selectOutputColumnNames(sel)
		if indexColumnsCover(idxCols, keep) && indexColumnsNumericCoverage(idxCols, outCols) {
			entries, ok, cerr := ctx.db.coveringPlanEntries(accessPlan, ctx.params)
			if cerr != nil {
				return nil, true, cerr
			}
			if ok {
				coveringOK = true
				coveringEntries = entries
			}
		}
	}
	// Index-ordered top-K streams rows directly in ORDER BY order and stops
	// once OFFSET+LIMIT rows are collected, avoiding both heap maintenance and
	// a final sort.
	if accessPlan != nil && accessPlan.IndexOrder {
		var ordered []topKEntry
		limitN := int(offset + limit)
		scanEntry := func(slot uint64, raw []byte) error {
			budgetN++
			if budgetN&255 == 0 {
				if err := ctx.checkBudgetNow(); err != nil {
					return err
				}
			}
			e, kp, berr := buildEntry(slot, raw)
			if berr != nil {
				return berr
			}
			if !kp {
				return nil
			}
			ordered = append(ordered, e)
			if limitN > 0 && len(ordered) >= limitN {
				return errStopScan
			}
			return nil
		}
		var err error
		if coveringOK {
			idxCols := planIndexCols(accessPlan)
			buf := make([]byte, s.RowWidth)
			for _, ent := range coveringEntries {
				raw, berr := buildCoveringRawRow(s, idxCols, ent.vals, buf)
				if berr != nil {
					err = berr
					break
				}
				if serr := scanEntry(ent.slot, raw); serr != nil {
					err = serr
					break
				}
			}
			if errors.Is(err, errStopScan) {
				err = nil
			}
		} else {
			err = ctx.db.scanPlanRows(accessPlan, ctx.params, scanEntry)
			if errors.Is(err, errStopScan) {
				err = nil
			}
		}
		if err != nil {
			return nil, true, err
		}
		start := int(offset)
		if start > len(ordered) {
			start = len(ordered)
		}
		end := start + int(limit)
		if end > len(ordered) {
			end = len(ordered)
		}
		rows := make([][]any, 0, end-start)
		for _, e := range ordered[start:end] {
			rows = append(rows, e.vals)
		}
		return &relation{cols: outCols, rows: rows}, true, nil
	}
	if where == nil {
		slots := t.SlotCount()
		workers := runtime.GOMAXPROCS(0)
		if workers > 8 {
			workers = 8
		}
		if workers > 1 && slots >= 8192 {
			chunk := (slots + uint64(workers) - 1) / uint64(workers)
			localHeaps := make([]*topKHeap, workers)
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
					lh := &topKHeap{orderBy: sel.OrderBy, limit: capK}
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
						e, keep, err := buildEntry(slot, raw)
						if err != nil {
							return err
						}
						if keep {
							lh.add(e)
						}
						return nil
					})
					localHeaps[w] = lh
				}(w, start, end)
			}
			wg.Wait()
			for _, e := range errs {
				if e != nil {
					return nil, true, e
				}
			}
			for _, lh := range localHeaps {
				if lh == nil {
					continue
				}
				for _, e := range lh.entries {
					h.add(e)
				}
			}
			goto scanned
		}
	}
	if where != nil || accessPlan != nil {
		if accessPlan != nil {
			if coveringOK {
				idxCols := planIndexCols(accessPlan)
				buf := make([]byte, s.RowWidth)
				for _, ent := range coveringEntries {
					raw, berr := buildCoveringRawRow(s, idxCols, ent.vals, buf)
					if berr != nil {
						return nil, true, berr
					}
					if perr := process(ent.slot, raw); perr != nil {
						return nil, true, perr
					}
				}
			} else if err := ctx.db.scanPlanRows(accessPlan, ctx.params, process); err != nil {
				return nil, true, err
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
scanned:
	sorted := h.sorted()
	start := int(offset)
	if start > len(sorted) {
		start = len(sorted)
	}
	end := start + int(limit)
	if end > len(sorted) {
		end = len(sorted)
	}
	rows := make([][]any, 0, end-start)
	for _, e := range sorted[start:end] {
		rows = append(rows, e.vals)
	}
	return &relation{cols: outCols, rows: rows}, true, nil
}
