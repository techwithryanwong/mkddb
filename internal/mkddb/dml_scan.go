package mkddb

import (
	"errors"
	"sort"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// evalDMLTableSource narrows a single-table UPDATE/DELETE source using the same
// point/range/secondary-index plans as SELECT. When no index plan applies it
// streams allocated slots and appends only rows matching WHERE (and optional
// ORDER BY/LIMIT top-K) instead of materializing the full relation.
func (ctx *evalCtx) evalDMLTableSource(tn *query.TableName, where query.Expr) (*relation, error) {
	return ctx.evalDMLTableSourceOpts(tn, where, nil, nil)
}

func (ctx *evalCtx) evalDMLTableSourceOpts(tn *query.TableName, where query.Expr, orderBy []query.OrderItem, limitExpr query.Expr) (*relation, error) {
	if rel, handled, err := ctx.evalRowidInSource(tn, where); handled || err != nil {
		return rel, err
	}
	if rel, used, err := ctx.evalFilteredTableSource(tn, where); used || err != nil {
		return rel, err
	}
	if rel, used, err := ctx.evalStreamingTableSource(tn, where, orderBy, limitExpr); used || err != nil {
		return rel, err
	}
	return ctx.evalTableExpr(tn)
}

// secondaryIndexCacheReady reports whether a valid maintained cache already
// exists for cols. DML scans use it to avoid triggering a synchronous base
// B-tree rebuild/persist inside a write statement after a delta threshold
// dropped the cache; falling back to a raw full scan is faster for these
// statement-sized tables.
func (db *DB) secondaryIndexCacheReady(table string, cols []*Column) bool {
	if db == nil || db.core == nil || len(cols) == 0 {
		return false
	}
	t := db.tableOrNil(table)
	if t == nil || t.Schema == nil {
		return false
	}
	key := secondaryIndexCacheKey(cols)
	tname := strings.ToLower(table)
	db.secIdxMu.Lock()
	var c *secondaryIndexCache
	if m := db.secIdx[tname]; m != nil {
		c = m[key]
	}
	if c != nil {
		c.mu.Lock()
		ok := !c.closed && c.spec == nil && c.schemaHash == t.Schema.SchemaHash &&
			c.colsKey == key && c.writeSeq == t.WriteSeq()
		c.mu.Unlock()
		db.secIdxMu.Unlock()
		return ok
	}
	// Not in memory yet: a valid persisted B+tree sidecar whose data version
	// and slot count still match the table can be mmap'd cheaply. Without a
	// valid sidecar, return false so callers fall back to a raw scan instead of
	// synchronously rebuilding a base tree inside a write statement.
	if db.canPersistSecondaryIndex(t) && t.Schema != nil {
		path := secondaryBTreePath(db.dir, tname, cols)
		loaded := db.tryLoadPersistedSecondaryCacheLocked(tname, cols, t, t.Schema, db.tableGenValue(tname), key, path)
		if loaded != nil {
			if db.secIdx == nil {
				db.secIdx = map[string]map[string]*secondaryIndexCache{}
			}
			if db.secIdx[tname] == nil {
				db.secIdx[tname] = map[string]*secondaryIndexCache{}
			}
			loaded.stateVersion = db.cacheStateVersion()
			if old := db.secIdx[tname][key]; old != nil && old != loaded {
				db.closeSecondaryIndexCache(old)
			}
			db.secIdx[tname][key] = loaded
			db.secIdxMu.Unlock()
			return true
		}
	}
	db.secIdxMu.Unlock()
	return false
}

func (db *DB) dmlPlanCacheReady(plan *Plan, s *Schema) bool {
	if plan == nil || s == nil {
		return true
	}
	switch plan.Kind {
	case planSecondaryIndex:
		if plan.IndexKeySpec != nil || len(plan.IndexCols) == 0 {
			return true
		}
		return db.secondaryIndexCacheReady(s.Name, plan.IndexCols)
	case planCompositeIndex:
		if len(plan.CompositeGroup) == 0 {
			return true
		}
		cols := compositeGroupColumns(s, plan.CompositeGroup)
		if len(cols) == 0 {
			return true
		}
		return db.secondaryIndexCacheReady(s.Name, cols)
	}
	return true
}

func dmlTableAlias(tn *query.TableName) string {
	name := strings.ToLower(tn.Name)
	if tn.HasAlias && tn.Alias != "" {
		return strings.ToLower(strings.Trim(tn.Alias, "`"))
	}
	return name
}

func (ctx *evalCtx) relationFromSlots(schema *Schema, alias string, slots []uint64) (*relation, error) {
	t := ctx.db.tableOrNil(schema.Name)
	if t == nil {
		return nil, nil
	}
	rel := &relation{
		cols:    schemaRelColumnsFor(schema, alias, nil),
		rows:    make([][]any, 0, len(slots)),
		origins: make([][]rowOrigin, 0, len(slots)),
	}
	for _, slot := range slots {
		raw, err := ctx.db.readVisibleRow(t, slot)
		if err != nil {
			return nil, err
		}
		if raw[0] != StatusLive {
			continue
		}
		vals, err := decodePrunedRow(schema, raw, nil)
		if err != nil {
			return nil, err
		}
		rel.rows = append(rel.rows, vals)
		rel.origins = append(rel.origins, []rowOrigin{{Alias: alias, Table: schema.Name, Slot: slot}})
	}
	return rel, nil
}

// evalStreamingTableSource scans a base table in slot order (or through a
// planner access path) and keeps only rows satisfying WHERE. It optionally
// trims to a top-K set for ORDER BY ... LIMIT DML.
func (ctx *evalCtx) evalStreamingTableSource(tn *query.TableName, where query.Expr, orderBy []query.OrderItem, limitExpr query.Expr) (*relation, bool, error) {
	if ctx == nil || ctx.db == nil || tn == nil || tn.Name == "" {
		return nil, false, nil
	}
	name := strings.ToLower(tn.Name)
	if name == "dual" || len(tn.ColumnAliases) > 0 || len(tn.Partitions) > 0 || ctx.db.currentSchemaIsVirtual() {
		return nil, false, nil
	}
	if _, ok := ctx.ctes[name]; ok {
		return nil, false, nil
	}
	if len(tn.Qualifiers) > 0 {
		q := strings.ToLower(tn.Qualifiers[len(tn.Qualifiers)-1])
		if q == "information_schema" || q == "performance_schema" || q == "mysql" || q == "sys" || q == "mysql_innodb_cluster_metadata" {
			return nil, false, nil
		}
	}
	if ctx.db.views != nil {
		if _, ok := ctx.db.views[name]; ok {
			return nil, false, nil
		}
	}
	t := ctx.db.tableOrNil(name)
	if t == nil || t.Schema == nil {
		return nil, false, nil
	}
	if t.Schema.Partition != nil {
		return nil, false, nil
	}
	s := t.Schema
	alias := dmlTableAlias(tn)
	rel := &relation{cols: schemaRelColumnsFor(s, alias, nil)}

	var fastWhere fastPred
	fastOK := where == nil
	var whereVM *exprVM
	if where != nil {
		if fw, ok, ferr := compileFastPredicate(where, s, ctx.params); ferr != nil {
			return nil, true, ferr
		} else if ok {
			fastOK, fastWhere = true, fw
		} else if vm, vok := compileExprVM(where, s, ctx.params); vok {
			whereVM = vm
		}
	}

	limit := int64(-1)
	if limitExpr != nil {
		if lv, lerr := evalE(ctx, limitExpr); lerr == nil {
			if n, ok := intSQL(lv); ok && n >= 0 {
				limit = n
			}
		}
	}
	if limit == 0 {
		ctx.db.noteStreamedDML(0)
		return rel, true, nil
	}
	// Normalize ORDER BY items so the planner/spec can resolve ColumnRef forms.
	normOrder := make([]query.OrderItem, len(orderBy))
	plannableOrder := len(orderBy) > 0
	for i, o := range orderBy {
		normOrder[i] = o
		name := orderItemColumnName(o)
		normOrder[i].Column = name
		if name == "" || s.ColumnIndex(name) < 0 {
			plannableOrder = false
		}
	}
	pkOrdered := orderByLeadingRowidPK(normOrder, s)
	useTopK := len(normOrder) > 0 && limit >= 0 && !pkOrdered
	var topH *topKHeap
	if useTopK {
		topH = &topKHeap{orderBy: orderBy, limit: int(limit)}
	}
	rowCtxRel := &relation{cols: rel.cols}
	var topRC *rowCtx
	var topEnv *evalCtx
	var topColIdx []int
	if useTopK {
		topRC = &rowCtx{rel: rowCtxRel}
		topEnv = ctx.withRow(topRC)
		topColIdx = make([]int, len(orderBy))
		for i, o := range orderBy {
			topColIdx[i] = -1
			if o.Expr != nil {
				if ref, ok := o.Expr.(*query.ColumnRef); ok && len(ref.Qualifiers) == 0 {
					if ci := s.ColumnIndex(ref.Name); ci >= 0 {
						topColIdx[i] = ci
					}
				}
				continue
			}
			name := o.Column
			if dot := strings.LastIndexByte(name, '.'); dot >= 0 {
				name = name[dot+1:]
			}
			if ci := s.ColumnIndex(name); ci >= 0 {
				topColIdx[i] = ci
			}
		}
	}
	var seq int64
	var originsBySeq map[int64][]rowOrigin
	if useTopK {
		originsBySeq = map[int64][]rowOrigin{}
	}
	matchCount := int64(0)
	var stopEarly bool
	process := func(slot uint64, raw []byte) error {
		if err := ctx.checkBudget(); err != nil {
			return err
		}
		if raw[0] != StatusLive {
			return nil
		}
		var vals []any
		if where != nil {
			if fastOK {
				v, ferr := fastWhere(raw)
				if ferr != nil {
					return ferr
				}
				if v != 1 {
					return nil
				}
			} else if whereVM != nil {
				v, verr := whereVM.Eval(raw)
				if verr != nil {
					return verr
				}
				ok, terr := truthyValue(v)
				if terr != nil {
					return terr
				}
				if !ok {
					return nil
				}
			} else {
				var derr error
				vals, derr = decodePrunedRow(s, raw, nil)
				if derr != nil {
					return derr
				}
				env := ctx.withRow(&rowCtx{rel: rel, vals: vals})
				v, verr := evalE(env, where)
				if verr != nil {
					return verr
				}
				ok, terr := truthyValue(v)
				if terr != nil {
					return terr
				}
				if !ok {
					return nil
				}
			}
		}
		if vals == nil {
			var derr error
			vals, derr = decodePrunedRow(s, raw, nil)
			if derr != nil {
				return derr
			}
		}
		orig := []rowOrigin{{Alias: alias, Table: s.Name, Slot: slot}}
		if useTopK {
			topRC.vals = vals
			topRC.idx = -1
			keys := make([]any, len(orderBy))
			for k, o := range orderBy {
				if ci := topColIdx[k]; ci >= 0 && ci < len(vals) {
					keys[k] = vals[ci]
					continue
				}
				keyExpr := o.Expr
				if keyExpr == nil {
					keyExpr = &query.ColumnRef{Name: o.Column}
				}
				kv, kerr := evalE(topEnv, keyExpr)
				if kerr != nil {
					return kerr
				}
				keys[k] = kv
			}
			entry := topKEntry{vals: vals, keys: keys, seq: seq}
			originsBySeq[seq] = orig
			seq++
			topH.add(entry)
			matchCount++
			return nil
		}
		rel.rows = append(rel.rows, vals)
		rel.origins = append(rel.origins, orig)
		matchCount++
		if limit >= 0 && int64(len(rel.rows)) >= limit {
			stopEarly = true
			return errStopScan
		}
		return nil
	}
	fake := &query.Select{Table: tn.Name, Star: true, Where: where, PreferPKOrderLimit: pkOrdered}
	if plannableOrder {
		fake.OrderBy = normOrder
	}
	if limit >= 0 {
		lv := limit
		fake.Limit = &lv
	}
	plan, perr := ctx.db.planSelectParams(fake, ctx.params)
	if perr == nil && !ctx.db.dmlPlanCacheReady(plan, s) {
		plan = nil
	}
	if pkOrdered && perr == nil && plan != nil {
		switch plan.Kind {
		case planSecondaryIndex, planCompositeIndex, planFulltext, planSpatial:
			// A secondary/fulltext/spatial scan does not yield primary-key order;
			// stream the table in slot (= id) order instead so LIMIT can stop.
			plan = nil
		}
	}
	var err error
	if perr == nil && plan != nil && plan.Kind != planFullScan {
		err = ctx.db.scanPlanRows(plan, ctx.params, process)
		if errors.Is(err, errStopScan) {
			err = nil
		}
	} else {
		err = ctx.db.scanVisibleTable(t, process)
		if errors.Is(err, errStopScan) {
			err = nil
		}
	}
	if err != nil {
		return nil, true, err
	}
	if useTopK {
		sorted := topH.sorted()
		rel.rows = make([][]any, 0, len(sorted))
		rel.origins = make([][]rowOrigin, 0, len(sorted))
		for _, e := range sorted {
			rel.rows = append(rel.rows, e.vals)
			rel.origins = append(rel.origins, originsBySeq[e.seq])
		}
	} else if len(orderBy) == 0 && stopEarly {
		// rows are already trimmed to first `limit` matches in scan order
	}
	if where != nil {
		rel.whereApplied = true
	}
	ctx.db.noteStreamedDML(int64(len(rel.rows)))
	ctx.db.noteRelationRows(int64(len(rel.rows)))
	return rel, true, nil
}

// evalRowidInSource resolves a top-level `pk IN (const list)` or
// `pk IN (uncorrelated SELECT ...)` predicate to direct slot reads. The caller
// still applies the full WHERE predicate on the returned candidate rows.
func (ctx *evalCtx) evalRowidInSource(tn *query.TableName, where query.Expr) (*relation, bool, error) {
	if ctx == nil || ctx.db == nil || tn == nil || where == nil {
		return nil, false, nil
	}
	name := strings.ToLower(tn.Name)
	if name == "dual" || len(tn.ColumnAliases) > 0 || len(tn.Partitions) > 0 || ctx.db.currentSchemaIsVirtual() {
		return nil, false, nil
	}
	if _, ok := ctx.ctes[name]; ok {
		return nil, false, nil
	}
	if ctx.db.views != nil {
		if _, ok := ctx.db.views[name]; ok {
			return nil, false, nil
		}
	}
	t, err := ctx.db.table(name)
	if err != nil {
		return nil, false, nil
	}
	s := t.Schema
	if s == nil || s.PKMode != "rowid" || s.PrimaryKey == "" {
		return nil, false, nil
	}
	alias := dmlTableAlias(tn)
	var in *query.InExpr
	for _, conj := range splitAndConjuncts(where) {
		ie, ok := conj.(*query.InExpr)
		if !ok || ie.Not {
			continue
		}
		ref, ok := ie.X.(*query.ColumnRef)
		if !ok || !strings.EqualFold(ref.Name, s.PrimaryKey) {
			continue
		}
		if in != nil {
			return nil, false, nil
		}
		in = ie
	}
	if in == nil {
		return nil, false, nil
	}
	var ids []int64
	if in.Query != nil {
		subRel, serr := ctx.evalIndependentSubquery(in.Query)
		if serr != nil || subRel == nil || len(subRel.cols) != 1 {
			return nil, false, nil
		}
		for _, row := range subRel.rows {
			if len(row) < 1 || row[0] == nil {
				continue
			}
			id, ok := asInt(row[0])
			if !ok {
				return nil, false, nil
			}
			if id >= 1 {
				ids = append(ids, id)
			}
		}
	} else {
		for _, item := range in.List {
			v, e := evalConst(item, ctx.params)
			if e != nil {
				return nil, false, nil
			}
			if v == nil {
				continue
			}
			id, ok := asInt(v)
			if !ok {
				return nil, false, nil
			}
			if id >= 1 {
				ids = append(ids, id)
			}
		}
	}
	slotSet := map[uint64]struct{}{}
	slots := make([]uint64, 0, len(ids))
	for _, id := range ids {
		slot := uint64(id - 1)
		if slot >= t.SlotCount() {
			continue
		}
		if _, dup := slotSet[slot]; dup {
			continue
		}
		slotSet[slot] = struct{}{}
		slots = append(slots, slot)
	}
	sort.Slice(slots, func(i, j int) bool { return slots[i] < slots[j] })
	rel, rerr := ctx.relationFromSlots(s, alias, slots)
	if rerr != nil {
		return nil, true, rerr
	}
	return rel, true, nil
}
