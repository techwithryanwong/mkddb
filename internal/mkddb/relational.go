package mkddb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"world.local/playground/internal/mkddb/query"
)

// relColumn is one output/input column of an in-memory relation.
type relColumn struct {
	Name         string
	Table        string
	OrgTable     string
	HideWildcard bool
	HasType      bool
	Type         ColumnType
	Collation    string
	Unsigned     bool
	Nullable     bool
	Primary      bool
	Unique       bool
}

func relColumnFromSchemaCol(c Column, table, orgTable string) relColumn {
	rc := relColumn{Name: c.Name, Table: table, OrgTable: orgTable, HasType: true, Type: c.Type, Collation: c.Collation, Unsigned: c.Unsigned, Nullable: c.Nullable, Primary: c.Primary, Unique: c.Unique}
	if rc.Collation == "" {
		switch c.Type.Kind {
		case TypeBinary, TypeVarBinary, TypeBlob, TypeGeometry:
			rc.Collation = "binary"
		case TypeChar, TypeVarchar, TypeText, TypeEnum, TypeSet:
			rc.Collation = "utf8mb4_general_ci"
		case TypeJSON:
			rc.Collation = "utf8mb4_bin"
		}
	}
	return rc
}

func tableExprHasPartitions(te query.TableExpr) bool {
	switch x := te.(type) {
	case *query.TableName:
		return len(x.Partitions) > 0
	case *query.JoinedTable:
		return tableExprHasPartitions(x.Left) || tableExprHasPartitions(x.Right)
	}
	return false
}

// rowOrigin identifies the base table slot a joined/derived row came from.
type rowOrigin struct {
	Alias string
	Table string
	Slot  uint64
}

// relation is a materialized result of a query expression.
type relation struct {
	cols         []relColumn
	rows         [][]any
	origins      [][]rowOrigin
	whereApplied bool
	rawFiltered  bool
}

func (r *relation) toResultSet() *ResultSet {
	names := make([]string, len(r.cols))
	meta := make([]ColumnMeta, len(r.cols))
	for i, c := range r.cols {
		names[i] = c.Name
		meta[i] = ColumnMeta{
			Table: c.Table, OrgTable: c.OrgTable, Name: c.Name, OrgName: c.Name,
			Type: c.Type, HasType: c.HasType, Unsigned: c.Unsigned, Collation: c.Collation,
			Nullable: c.Nullable, Primary: c.Primary, Unique: c.Unique,
		}
	}
	rows := r.rows
	if rows == nil {
		rows = [][]any{}
	}
	return &ResultSet{Columns: names, Rows: rows, ColMeta: meta}
}

type rowCtx struct {
	rel  *relation
	vals []any
	idx  int
}

// evalCtx is the expression/query evaluation environment.
type evalCtx struct {
	db               *DB
	params           []any
	ctes             map[string]*relation
	outer            *evalCtx
	row              *rowCtx
	group            []*rowCtx
	grouped          bool
	rollupNull       map[string]bool
	rowIndex         int
	windowResults    map[*query.FuncCall][]any
	partitionPrune   map[string][]string
	aliases          map[string]any
	userVars         map[string]any
	bindVars         map[string]any
	valuesRow        map[string]any
	defaultLookup    func(string) (any, error)
	queryNow         time.Time
	viewsAllowed     bool
	viewStack        map[string]bool
	colPrune         map[string]map[string]bool
	pushedWhere      map[string][]query.Expr
	streamAgg        map[*query.FuncCall]any
	wantOrigins      bool
	budget           *queryBudget
	semiJoinCaches   map[query.Expr]*semiJoinCache
	correlatedCaches map[query.Expr]*correlatedCache
	outerRowHint     int
	traceEligible    bool
	mutationTables   map[string]bool
	rawFilterAllowed bool
	rawPredAllowed   bool
	scalarSubType    *sync.Map

	// Statement-stable scalar subquery hoisting/CSE caches. These maps are
	// shared by row-level context copies so repeated assignments and rows reuse
	// one evaluation per structurally identical uncorrelated subquery.
	hoistedScalar      map[*query.SubqueryExpr]*hoistedScalarEntry
	hoistedScalarByKey map[string]*hoistedScalarEntry
}

type exprTypeCacheEntry struct {
	typ ColumnType
	ok  bool
}

func newEvalCtx(db *DB, params []any, outer *evalCtx) *evalCtx {
	c := &evalCtx{
		db:            db,
		params:        params,
		outer:         outer,
		rowIndex:      -1,
		wantOrigins:   true,
		outerRowHint:  -1,
		scalarSubType: &sync.Map{},
	}
	if outer != nil {
		c.ctes = cloneCTEMap(outer.ctes)
		c.userVars = outer.rootUserVars()
		c.bindVars = outer.bindVars
		c.queryNow = outer.queryNow
	} else {
		c.ctes = map[string]*relation{}
		if db != nil && db.userVars != nil {
			c.userVars = db.userVars
		} else {
			c.userVars = map[string]any{}
		}
	}
	return c
}

func newEvalCtxWithContext(db *DB, params []any, outer *evalCtx, ctx context.Context) *evalCtx {
	c := newEvalCtx(db, params, outer)
	if ctx != nil {
		c.budget = &queryBudget{ctx: ctx}
	}
	return c
}

func cloneCTEMap(in map[string]*relation) map[string]*relation {
	out := make(map[string]*relation, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// childForQuery makes a nested query context that inherits outer CTEs but keeps
// its own WITH scope, aliases, and row state.
func (ctx *evalCtx) childForQuery() *evalCtx {
	cp := *ctx
	cp.ctes = cloneCTEMap(ctx.ctes)
	cp.scalarSubType = &sync.Map{}
	cp.row = nil
	cp.group = nil
	cp.grouped = false
	cp.rowIndex = -1
	cp.windowResults = nil
	cp.aliases = nil
	cp.valuesRow = nil
	cp.pushedWhere = nil
	return &cp
}

func (ctx *evalCtx) withRow(rc *rowCtx) *evalCtx {
	cp := *ctx
	if cp.scalarSubType == nil {
		cp.scalarSubType = &sync.Map{}
	}
	cp.row = rc
	cp.group = nil
	cp.grouped = false
	cp.rowIndex = -1
	cp.windowResults = nil
	cp.aliases = nil
	return &cp
}

func (ctx *evalCtx) rootUserVars() map[string]any {
	if ctx.userVars != nil {
		return ctx.userVars
	}
	if ctx.outer != nil {
		m := ctx.outer.rootUserVars()
		ctx.userVars = m
		return m
	}
	ctx.userVars = map[string]any{}
	return ctx.userVars
}

func (ctx *evalCtx) sessionLocation() *time.Location {
	if ctx != nil && ctx.db != nil {
		return ctx.db.SessionLocation()
	}
	return time.UTC
}

func (ctx *evalCtx) nowTime() time.Time {
	if !ctx.queryNow.IsZero() {
		return ctx.queryNow
	}
	if ctx.outer != nil {
		return ctx.outer.nowTime()
	}
	return time.Now()
}

// resolveColumn resolves a column reference through current and outer scopes.
func (ctx *evalCtx) resolveColumn(ref *query.ColumnRef) (any, error) {
	// Explicit select aliases take precedence in HAVING/ORDER contexts.
	if ctx.aliases != nil && len(ref.Qualifiers) == 0 {
		if v, ok := ctx.aliases[strings.ToLower(ref.Name)]; ok {
			return v, nil
		}
	}
	for cur := ctx; cur != nil; cur = cur.outer {
		if cur.row == nil || cur.row.rel == nil {
			continue
		}
		idx, amb, found := findColumnInRel(cur.row.rel, ref)
		if amb {
			return nil, fmt.Errorf("column reference %q is ambiguous", ref.Name)
		}
		if found {
			if cur.rollupNull != nil && strings.ToLower(cur.row.rel.cols[idx].Name) != "" &&
				cur.rollupNull[strings.ToLower(cur.row.rel.cols[idx].Name)] {
				return nil, nil
			}
			if idx >= len(cur.row.vals) {
				return nil, nil
			}
			return cur.row.vals[idx], nil
		}
	}
	if len(ref.Qualifiers) > 0 {
		return nil, fmt.Errorf("unknown column %s.%s", ref.Qualifiers[len(ref.Qualifiers)-1], ref.Name)
	}
	return nil, fmt.Errorf("unknown column %q", ref.Name)
}

func findColumnInRel(rel *relation, ref *query.ColumnRef) (idx int, ambiguous bool, found bool) {
	// Relation columns and qualifiers are overwhelmingly already lower-case.
	// Compare case-insensitively without allocating lower-case copies on every
	// column; EqualFold is only reached when the exact comparison misses.
	name := ref.Name
	qual := ""
	if len(ref.Qualifiers) > 0 {
		qual = ref.Qualifiers[len(ref.Qualifiers)-1]
	}
	match := -1
	for i := range rel.cols {
		c := &rel.cols[i]
		if c.Name != name && !strings.EqualFold(c.Name, name) {
			continue
		}
		if qual != "" {
			if c.Table != qual && !strings.EqualFold(c.Table, qual) {
				continue
			}
		} else if c.HideWildcard {
			continue
		}
		if match >= 0 {
			return 0, true, false
		}
		match = i
	}
	if match >= 0 {
		return match, false, true
	}
	return -1, false, false
}

// exprColumnType returns the fixed-width column type behind an expression, if known.
func exprColumnType(ctx *evalCtx, e query.Expr) (ColumnType, bool) {
	switch x := e.(type) {
	case *query.ColumnRef:
		for cur := ctx; cur != nil; cur = cur.outer {
			if cur.row == nil || cur.row.rel == nil {
				continue
			}
			idx, amb, found := findColumnInRel(cur.row.rel, x)
			if amb {
				return ColumnType{}, false
			}
			if found {
				col := cur.row.rel.cols[idx]
				if col.HasType {
					return col.Type, true
				}
				return ColumnType{}, false
			}
		}
	case *query.SubqueryExpr:
		if ctx != nil {
			if ctx.scalarSubType != nil {
				if v, ok := ctx.scalarSubType.Load(x); ok {
					ent := v.(exprTypeCacheEntry)
					return ent.typ, ent.ok
				}
			}
			var ent exprTypeCacheEntry
			if ctx.db != nil && x.Query != nil {
				if table, ok := x.Query.From.(*query.TableName); ok && ctx.ctes[cleanTableToken(table.Name)] == nil {
					ent.typ, ent.ok = ctx.db.scalarSubqueryColumnType(x)
				}
			}
			if ctx.scalarSubType != nil {
				ctx.scalarSubType.Store(x, ent)
			}
			return ent.typ, ent.ok
		}
	case *query.FuncCall:
		if x.Star {
			return ColumnType{}, false
		}
		switch strings.ToUpper(x.Name) {
		case "MIN", "MAX":
			if x.Over != nil || len(x.Args) != 1 {
				return ColumnType{}, false
			}
			return exprColumnType(ctx, x.Args[0])
		case "COUNT", "CHAR_LENGTH", "CHARACTER_LENGTH", "LENGTH", "TIMESTAMPDIFF":
			return ColumnType{Kind: TypeBigInt}, true
		}
		if x.Over != nil && len(x.Args) >= 1 {
			switch strings.ToUpper(x.Name) {
			case "LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE":
				return exprColumnType(ctx, x.Args[0])
			}
			return ColumnType{}, false
		}
		if len(x.Args) != 1 {
			return ColumnType{}, false
		}
		return ColumnType{}, false
	}
	return ColumnType{}, false
}

// coerceDatePair converts string date literals when compared with DATE/DATETIME columns.
func coerceDatePair(ctx *evalCtx, le query.Expr, lv any, re query.Expr, rv any) (any, any) {
	if lv == nil || rv == nil {
		return lv, rv
	}
	if t, ok := exprColumnType(ctx, le); ok {
		if s, ok2 := rv.(string); ok2 {
			if conv, ok3 := coerceToColumnType(t, s); ok3 {
				return lv, conv
			}
		}
	}
	if t, ok := exprColumnType(ctx, re); ok {
		if s, ok2 := lv.(string); ok2 {
			if conv, ok3 := coerceToColumnType(t, s); ok3 {
				return conv, rv
			}
		}
	}
	return lv, rv
}

func coerceToColumnType(t ColumnType, s string) (any, bool) {
	switch t.Kind {
	case TypeDate:
		tm, ok := parseTimeSQL(s)
		if !ok {
			return nil, false
		}
		return tm.UTC().Unix() / 86400, true
	case TypeDateTime:
		tm, ok := parseTimeSQL(s)
		if !ok {
			return nil, false
		}
		return tm.UTC().UnixMicro(), true
	}
	return nil, false
}

// ---- Query entry points ----

func canUseLegacySelect(sel *query.Select) bool {
	if sel == nil || sel.Unsupported != "" || sel.With != nil || len(sel.Unions) > 0 || len(sel.Hints) > 0 {
		return false
	}
	if sel.Where != nil && exprContainsSubquery(sel.Where) {
		return false
	}
	if len(sel.GroupBy) > 0 || sel.Having != nil || len(sel.Window) > 0 || sel.NoFrom || sel.From == nil {
		return false
	}
	tn, ok := sel.From.(*query.TableName)
	if !ok {
		return false
	}
	if len(tn.Partitions) > 0 {
		return false
	}
	if sel.Table == "" {
		return false
	}
	for _, m := range sel.Modifiers {
		if m == "DISTINCT" || m == "DISTINCTROW" {
			return false
		}
	}
	return true
}

func (db *DB) execQuerySelect(sel *query.Select, params []any) (*ResultSet, error) {
	return db.execQuerySelectCtx(context.Background(), sel, params)
}

func (db *DB) execQuerySelectCtx(qctx context.Context, sel *query.Select, params []any) (*ResultSet, error) {
	if db != nil && db.core != nil {
		db.core.readDepth.Add(1)
		defer db.core.readDepth.Add(-1)
	}
	if sel != nil && sel.Into != nil {
		return db.execSelectInto(qctx, sel, params)
	}
	// Cost-based exhaustive join ordering is applied once at the top of the
	// general/wire query path so every downstream plan (legacy, fast join
	// aggregate, relational, streaming) observes the same chosen order.
	if sel != nil && selectAllowsJoinReorder(sel) && !sel.FromPreordered {
		if newFrom, jp, ok := db.optimizeSelectJoin(sel, params); ok {
			cp := *sel
			cp.From = newFrom
			cp.FromPreordered = true
			sel = &cp
			db.recordOptimizerTracePlan(sel, jp, params)
		}
	}
	if canUseLegacySelect(sel) && !db.selectNeedsGeneralCollation(sel) && db.activeTxCount() == 0 && !db.padCharToFullLength() && !db.currentSchemaIsVirtual() {
		if _, isView := db.views[strings.ToLower(sel.Table)]; isView {
			// Views are evaluated by the relational engine.
		} else {
			if spec, handled, zerr := db.planZeroCopySelect(sel, params); zerr != nil {
				return nil, zerr
			} else if handled {
				return db.execZeroCopySelectCtx(qctx, spec, params)
			}
			plan, err := db.planSelectParams(sel, params)
			if err != nil {
				return nil, err
			}
			return db.execSelectCtx(qctx, plan, params)
		}
	}
	ctx := newEvalCtxWithContext(db, params, nil, qctx)
	ctx.traceEligible = true
	rel, err := ctx.evalQuerySelect(sel)
	if err != nil {
		return nil, mapQueryTimeoutError(err)
	}
	return rel.toResultSet(), nil
}

// scanPlanRowsWithRaw is the zero-copy counterpart of scanPlanRows for
// point/range/index candidate slots: each live row is passed directly from the
// table mmap via WithRawRow instead of copying a full fixed-width row first.
func (db *DB) scanPlanRowsWithRaw(plan *Plan, params []any, fn func(slot uint64, raw []byte) error) error {
	if plan == nil || plan.Table == nil {
		return nil
	}
	var readRows int64
	err := db.scanPlanRowsWithRawCore(plan, params, fn, &readRows)
	if db.core != nil && readRows > 0 {
		db.core.noteTableIO(plan.Table.Schema.Name, "read", readRows, 0)
	}
	return err
}

func (db *DB) scanPlanRowsWithRawCore(plan *Plan, params []any, fn func(slot uint64, raw []byte) error, readRows *int64) error {
	if plan == nil || plan.Table == nil {
		return nil
	}
	if plan.Kind != planFullScan && db.activeTxCount() != 0 {
		return db.scanPlanRows(plan, params, fn)
	}
	if db.core != nil && db.core.readDepth.Load() > 0 {
		inner := fn
		fn = func(slot uint64, raw []byte) error {
			db.core.noteRowsScanned(1)
			return inner(slot, raw)
		}
	}
	if err := db.serializableScanGapLock(plan, params); err != nil {
		return err
	}
	t := plan.Table
	liveRaw := func(slot uint64) error {
		(*readRows)++
		return t.WithRawRow(slot, func(raw []byte) error {
			if raw[0] != StatusLive {
				return nil
			}
			return fn(slot, raw)
		})
	}
	switch plan.Kind {
	case planPointRowid:
		v, err := evalConst(plan.PKExpr, params)
		if err != nil {
			return err
		}
		id, ok := asInt(v)
		if !ok || id < 1 {
			return nil
		}
		slot := uint64(id - 1)
		if slot >= t.SlotCount() {
			return nil
		}
		if err := liveRaw(slot); err != nil && !errors.Is(err, errStopScan) {
			return err
		}
		return nil
	case planPointIndex:
		v, err := evalConst(plan.PKExpr, params)
		if err != nil {
			return err
		}
		key, err := keyBytesForColumn(plan.IndexCol, v)
		if err != nil {
			return err
		}
		idx := db.indexesForTable(plan.Schema.Name)[plan.IndexCol.Name]
		if idx == nil {
			return fmt.Errorf("missing index for %s.%s", plan.Schema.Name, plan.IndexCol.Name)
		}
		slot, found := idx.Find(key)
		if !found || slot >= t.SlotCount() {
			return nil
		}
		if err := liveRaw(slot); err != nil && !errors.Is(err, errStopScan) {
			return err
		}
		return nil
	case planRowidList:
		slots := make([]uint64, 0, len(plan.PKListExprs))
		for _, expr := range plan.PKListExprs {
			v, err := evalConst(expr, params)
			if err != nil {
				return err
			}
			if v == nil {
				continue
			}
			id, ok := asInt(v)
			if !ok || id < 1 {
				continue
			}
			slot := uint64(id - 1)
			if slot >= t.SlotCount() {
				continue
			}
			slots = append(slots, slot)
		}
		sort.Slice(slots, func(i, j int) bool { return slots[i] < slots[j] })
		prev := uint64(0)
		havePrev := false
		for _, slot := range slots {
			if havePrev && slot == prev {
				continue
			}
			prev, havePrev = slot, true
			if err := liveRaw(slot); err != nil {
				if errors.Is(err, errStopScan) {
					return nil
				}
				return err
			}
		}
		return nil
	case planRangeRowid:
		slotCount := t.SlotCount()
		var start uint64
		var end int64 = int64(slotCount) - 1
		for _, cond := range plan.RangeConds {
			v, err := evalConst(cond.Key, params)
			if err != nil {
				return err
			}
			id, ok := asInt(v)
			if !ok {
				return fmt.Errorf("range bound on rowid primary key must be integer")
			}
			switch cond.Op {
			case "=":
				if id < 1 {
					return nil
				}
				start = uint64(id - 1)
				end = int64(id - 1)
			case ">=":
				if id > 1 {
					s := uint64(id - 1)
					if s > start {
						start = s
					}
				}
			case ">":
				if id >= 1 {
					s := uint64(id)
					if s > start {
						start = s
					}
				}
			case "<=":
				if id <= 0 {
					return nil
				}
				if int64(id-1) < end {
					end = int64(id - 1)
				}
			case "<":
				if id <= 1 {
					return nil
				}
				if int64(id-2) < end {
					end = int64(id - 2)
				}
			}
		}
		if end < 0 || start > uint64(end) || start >= slotCount {
			return nil
		}
		if uint64(end) >= slotCount {
			end = int64(slotCount) - 1
		}
		for slot := start; slot <= uint64(end); slot++ {
			if err := liveRaw(slot); err != nil {
				if errors.Is(err, errStopScan) {
					return nil
				}
				return err
			}
		}
		return nil
	case planSecondaryIndex:
		slots, err := db.secondaryIndexSlots(plan, params)
		if err != nil {
			return err
		}
		db.noteIndexCandidateSlots(int64(len(slots)))
		for _, slot := range slots {
			if err := liveRaw(slot); err != nil {
				if errors.Is(err, errStopScan) {
					return nil
				}
				return err
			}
		}
		return nil
	case planCompositeIndex:
		oi, err := db.compositeOrderedIndexForLocked(plan.Schema, plan.CompositeGroup)
		if err != nil {
			return err
		}
		if oi == nil {
			return nil
		}
		if len(plan.CompositeInExprs) > 0 {
			slots, err := oi.inSlots(plan, params)
			if err != nil {
				return err
			}
			db.noteIndexCandidateSlots(int64(len(slots)))
			for _, slot := range slots {
				if err := liveRaw(slot); err != nil {
					if errors.Is(err, errStopScan) {
						return nil
					}
					return err
				}
			}
			return nil
		}
		entries, err := oi.rangeEntries(plan.IndexConds, params, plan.ReverseIndexScan)
		if err != nil {
			return err
		}
		db.noteIndexCandidateSlots(int64(len(entries)))
		for _, ent := range entries {
			if err := liveRaw(ent.slot); err != nil {
				if errors.Is(err, errStopScan) {
					return nil
				}
				return err
			}
		}
		return nil
	case planFullScan:
		err := db.scanVisibleTable(t, func(slot uint64, raw []byte) error {
			if raw[0] != StatusLive {
				return nil
			}
			return fn(slot, raw)
		})
		if errors.Is(err, errStopScan) {
			return nil
		}
		return err
	}
	return db.scanPlanRows(plan, params, fn)
}

type zeroCopyRowStore struct {
	cols      int
	blockRows int
	cur       []any
	curUsed   int
	rows      [][]any
}

func (st *zeroCopyRowStore) newRow() []any {
	if st.cols <= 0 {
		row := []any{}
		st.rows = append(st.rows, row)
		return row
	}
	if st.cur == nil || st.curUsed >= st.blockRows {
		br := st.blockRows
		if br <= 0 {
			br = 16
		}
		st.cur = make([]any, br*st.cols)
		st.curUsed = 0
	}
	row := st.cur[st.curUsed*st.cols : (st.curUsed+1)*st.cols]
	st.curUsed++
	st.rows = append(st.rows, row)
	return row
}

type zeroCopyTopK struct {
	h        topKHeap
	cols     int
	nkeys    int
	jsons    []bool
	valsBack []any
	keysBack []any
}

func newZeroCopyTopK(orderBy []query.OrderItem, limit, cols, nkeys int, jsons []bool) *zeroCopyTopK {
	z := &zeroCopyTopK{cols: cols, nkeys: nkeys, jsons: jsons}
	z.h.orderBy = orderBy
	z.h.limit = limit
	if limit > 0 && nkeys > 0 {
		z.keysBack = make([]any, limit*nkeys)
	}
	return z
}

func decodeZeroCopyOrder(s *Schema, specs []columnDecodeSpec, raw []byte, dst []any, strScratch *[]byte) error {
	for i := range specs {
		v, err := decodeColumnSpec(s, specs[i], raw, strScratch)
		if err != nil {
			return err
		}
		if v != nil && specs[i].idx >= 0 && specs[i].idx < len(s.Columns) {
			v = coerceEnumSortKey(s.Columns[specs[i].idx].Type, v)
		}
		dst[i] = v
	}
	return nil
}

func (z *zeroCopyTopK) consider(s *Schema, spec *zeroCopySelectSpec, raw []byte, seq int64, scratchKeys []any, strScratch *[]byte) error {
	if z.h.limit <= 0 {
		return nil
	}
	rawCopy := append([]byte(nil), raw...)
	if len(z.h.entries) < z.h.limit {
		slot := len(z.h.entries)
		keys := z.keysBack[slot*z.nkeys : (slot+1)*z.nkeys]
		if err := decodeZeroCopyOrder(s, spec.order, raw, keys, strScratch); err != nil {
			return err
		}
		// Projection columns are decoded only for rows that survive the final
		// top-K selection; keeping raw bytes avoids string allocations for
		// candidates that are later evicted.
		heapPush(&z.h, topKEntry{keys: keys, seq: seq, jsons: z.jsons, raw: rawCopy})
		return nil
	}
	if err := decodeZeroCopyOrder(s, spec.order, raw, scratchKeys, strScratch); err != nil {
		return err
	}
	cand := topKEntry{keys: scratchKeys, seq: seq, jsons: z.jsons}
	if topKCompare(cand, z.h.entries[0], z.h.orderBy) >= 0 {
		return nil
	}
	root := &z.h.entries[0]
	root.raw = rawCopy
	copy(root.keys, scratchKeys)
	root.seq = seq
	heapFix(&z.h, 0)
	return nil
}

func (db *DB) execZeroCopySelectCtx(qctx context.Context, spec *zeroCopySelectSpec, params []any) (*ResultSet, error) {
	defer spec.release()
	plan := spec.plan
	s := spec.schema
	t := spec.table
	offset, limit := spec.offset, spec.limit
	fastWhere, fastOK, err := compileFastPredicate(plan.Where, s, params)
	if err != nil {
		return nil, err
	}
	var whereVM *exprVM
	if !fastOK && plan.Where != nil {
		if vm, ok := compileExprVM(plan.Where, s, params); ok {
			whereVM = vm
		}
	}
	streamCutoff := (len(plan.OrderBy) == 0 || spec.indexOrder) && spec.hasLimit
	capHint := 0
	if spec.useTopK || streamCutoff {
		if offset+limit > int64(^uint(0)>>1) {
			capHint = 0
		} else {
			capHint = int(offset + limit)
		}
	} else if plan.Kind == planPointRowid || plan.Kind == planPointIndex {
		capHint = 1
	} else if plan.Kind == planRowidList {
		capHint = len(plan.PKListExprs)
	}
	store := zeroCopyRowStore{cols: len(spec.proj), blockRows: 16}
	if capHint > 0 && capHint < store.blockRows {
		store.blockRows = capHint
	}
	useSort := len(spec.order) > 0 && !spec.indexOrder && !spec.useTopK
	var keyStore zeroCopyRowStore
	var sortEntries []topKEntry
	if useSort {
		keyStore = zeroCopyRowStore{cols: len(spec.order), blockRows: 16}
		if capHint > 0 {
			sortEntries = make([]topKEntry, 0, capHint)
		}
	}
	var top *zeroCopyTopK
	var keysLease decodeSliceLease
	if spec.useTopK {
		top = newZeroCopyTopK(plan.OrderBy, int(offset+limit), len(spec.proj), len(spec.order), spec.orderJSON)
		keysLease = acquireDecodeSlice(t, len(spec.order))
		defer keysLease.release()
	}
	strBuf := t.getRowBuf(t.Schema.RowWidth)
	defer t.putRowBuf(strBuf)
	strScratch := strBuf.b[:0]
	var scanN uint64
	var seq int64
	err = db.scanPlanRowsWithRaw(plan, params, func(slot uint64, raw []byte) error {
		scanN++
		if scanN&255 == 0 {
			if err := qctx.Err(); err != nil {
				return err
			}
		}
		if raw[0] != StatusLive {
			return nil
		}
		if plan.Where != nil {
			pass := false
			if fastOK {
				v, werr := fastWhere(raw)
				if werr != nil {
					return werr
				}
				pass = v == 1
			} else {
				var v any
				var verr error
				if whereVM != nil {
					v, verr = whereVM.Eval(raw)
				} else {
					v, verr = evalRowExpr(plan.Where, s, raw, params)
				}
				if verr != nil {
					return verr
				}
				ok, terr := truthyValue(v)
				if terr != nil {
					return terr
				}
				pass = ok
			}
			if !pass {
				db.noteRowsRawFiltered()
				return nil
			}
		}
		if db.core != nil {
			db.core.rowsDecoded.Add(1)
		}
		if spec.useTopK {
			noteTopKSortRows(1)
			if err := top.consider(s, spec, raw, seq, keysLease.values(), &strScratch); err != nil {
				return err
			}
			seq++
			return nil
		}
		row := store.newRow()
		if err := decodeColumnSpecsInto(s, spec.proj, raw, row, &strScratch); err != nil {
			return err
		}
		if useSort {
			keyRow := keyStore.newRow()
			if err := decodeZeroCopyOrder(s, spec.order, raw, keyRow, &strScratch); err != nil {
				return err
			}
			sortEntries = append(sortEntries, topKEntry{vals: row, keys: keyRow, seq: seq, jsons: spec.orderJSON})
			seq++
		}
		if streamCutoff && int64(len(store.rows)) >= offset+limit {
			return errStopScan
		}
		return nil
	})
	if err != nil && !errors.Is(err, errStopScan) {
		return nil, err
	}
	if spec.useTopK {
		sorted := top.h.sorted()
		start := int(offset)
		if start > len(sorted) {
			start = len(sorted)
		}
		end := len(sorted)
		if spec.hasLimit {
			if e := start + int(limit); e < end {
				end = e
			}
		}
		out := make([][]any, 0, end-start)
		for _, e := range sorted[start:end] {
			vals := make([]any, len(spec.proj))
			if err := decodeColumnSpecsInto(s, spec.proj, e.raw, vals, &strScratch); err != nil {
				return nil, err
			}
			out = append(out, vals)
		}
		return &ResultSet{Columns: plan.Columns, Rows: out, ColMeta: schemaResultMeta(s, plan.Columns)}, nil
	}
	if useSort {
		sort.SliceStable(sortEntries, func(i, j int) bool {
			for k, o := range plan.OrderBy {
				var cmp int
				var hasNull bool
				var serr error
				if k < len(spec.orderJSON) && spec.orderJSON[k] {
					if sortEntries[i].keys[k] == nil || sortEntries[j].keys[k] == nil {
						hasNull = true
					} else {
						cmp = jsonCompareSQLValues(sortEntries[i].keys[k], sortEntries[j].keys[k], true, true)
					}
				} else {
					cmp, hasNull, serr = compareValues(sortEntries[i].keys[k], sortEntries[j].keys[k])
				}
				if serr != nil {
					return false
				}
				if hasNull {
					if sortEntries[i].keys[k] == nil && sortEntries[j].keys[k] == nil {
						continue
					}
					if sortEntries[i].keys[k] == nil {
						return !o.Desc
					}
					return o.Desc
				}
				if cmp == 0 {
					continue
				}
				if o.Desc {
					return cmp > 0
				}
				return cmp < 0
			}
			return false
		})
		sortedRows := make([][]any, len(sortEntries))
		for i, e := range sortEntries {
			sortedRows[i] = e.vals
		}
		store.rows = sortedRows
	}
	rows := store.rows
	if offset > 0 {
		if offset >= int64(len(rows)) {
			rows = nil
		} else {
			rows = rows[offset:]
		}
	}
	if spec.hasLimit && limit < int64(len(rows)) {
		rows = rows[:limit]
	}
	if rows == nil {
		rows = [][]any{}
	}
	return &ResultSet{Columns: plan.Columns, Rows: rows, ColMeta: schemaResultMeta(s, plan.Columns)}, nil
}

func (ctx *evalCtx) evalSubquery(q *query.Select) (*relation, error) {
	child := &evalCtx{
		db:       ctx.db,
		params:   ctx.params,
		ctes:     cloneCTEMap(ctx.ctes),
		outer:    ctx,
		rowIndex: -1,
		userVars: ctx.rootUserVars(),
		bindVars: ctx.bindVars,
		queryNow: ctx.nowTime(),
		budget:   ctx.budget,
	}
	return child.evalQuerySelect(q)
}

func (ctx *evalCtx) evalQuerySelect(sel *query.Select) (*relation, error) {
	if sel == nil {
		return nil, fmt.Errorf("nil query")
	}
	hints := parseOptimizerHints(sel.Hints)
	restoreVars, herr := ctx.applyQueryHints(hints)
	if herr != nil {
		return nil, herr
	}
	defer restoreVars()
	restoreTimeout, terr := ctx.withQueryTimeoutHints(hints)
	if terr != nil {
		return nil, terr
	}
	defer restoreTimeout()
	if err := ctx.enforceOnlyFullGroupBy(sel); err != nil {
		return nil, err
	}
	work := ctx.childForQuery()
	forceGeneral := work.db != nil && (work.db.selectNeedsGeneralCollation(sel) || work.db.activeTxCount() > 0 || work.db.padCharToFullLength() || tableExprHasPartitions(sel.From) || len(sel.Hints) > 0 || work.db.currentSchemaIsVirtual()) || work.outer != nil
	work.colPrune = collectNeededForSelect(sel)
	work.rawFilterAllowed = work.db != nil && !work.db.selectNeedsGeneralCollation(sel) && !selectHasEnumOrSetSemantics(work.db, sel) && !work.db.padCharToFullLength()
	// Raw WHERE predicates are row-local: collation, PAD_CHAR_TO_FULL_LENGTH and
	// ENUM/SET compatibility are validated per predicate when the matcher is
	// compiled, so they no longer force the whole scan off the raw path.
	work.rawPredAllowed = work.db != nil && !work.db.currentSchemaIsVirtual()
	if !forceGeneral && sel.With != nil {
		if rel, handled, ferr := work.tryFastCTEDateAggSelect(sel); ferr != nil {
			return nil, ferr
		} else if handled {
			return rel, nil
		}
		if rel, handled, ferr := work.tryFastCTETopKSelect(sel); ferr != nil {
			return nil, ferr
		} else if handled {
			return rel, nil
		}
		if rel, handled, ferr := work.tryFastCTEWindowSelect(sel); ferr != nil {
			return nil, ferr
		} else if handled {
			return rel, nil
		}
	}
	if sel.With != nil {
		if err := work.evalWithClause(sel.With); err != nil {
			return nil, err
		}
	}
	work.semiJoinCaches = nil
	work.correlatedCaches = nil
	work.partitionPrune = nil
	if work.db != nil && sel.Where != nil {
		tblName := ""
		if sel.From != nil {
			if tn, ok := sel.From.(*query.TableName); ok && len(tn.Partitions) == 0 && len(tn.Qualifiers) == 0 {
				tblName = strings.ToLower(cleanTableToken(tn.Name))
			}
		} else if sel.Table != "" {
			tblName = strings.ToLower(cleanTableToken(sel.Table))
		}
		if tblName != "" {
			if tbl := work.db.tableOrNil(tblName); tbl != nil && tbl.Schema != nil && tbl.Schema.Partition != nil {
				if allowed := prunePartitionsForSelect(tbl.Schema, sel.Where, work.params); allowed != nil {
					work.partitionPrune = map[string][]string{strings.ToLower(tbl.Schema.Name): allowed}
				}
			}
		}
	}
	work.prepareSemiJoinCaches(sel, hints)
	work.wantOrigins = sel.Lock != ""
	// VALUES statement.
	if sel.SelectsValues() || (len(sel.Values) > 0 && len(sel.Items) == 0 && sel.From == nil) {
		rel, err := work.evalValuesSelect(sel)
		if err != nil {
			return nil, err
		}
		if len(sel.Unions) > 0 {
			rel, err = work.combineUnions(sel, rel)
			if err != nil {
				return nil, err
			}
		}
		if len(sel.OrderBy) > 0 || sel.LimitExpr != nil || sel.Limit != nil || sel.OffsetExpr != nil || sel.Offset != nil {
			rel, err = work.applyOutputTail(sel, rel)
			if err != nil {
				return nil, err
			}
		}
		return rel, nil
	}
	if !forceGeneral {
		if rel, handled, ferr := work.tryVectorAggregateSelect(sel); ferr != nil {
			return nil, ferr
		} else if handled {
			return rel, nil
		}
		if rel, handled, ferr := work.tryFastAggregateSelect(sel); ferr != nil {
			return nil, ferr
		} else if handled {
			return rel, nil
		}
		if rel, handled, ferr := work.tryFastJoinAggregateSelect(sel); ferr != nil {
			return nil, ferr
		} else if handled {
			return rel, nil
		}
		if rel, handled, ferr := work.tryFastMultiJoinAggregateSelect(sel); ferr != nil {
			return nil, ferr
		} else if handled {
			return rel, nil
		}
		if rel, handled, ferr := work.tryFastJoinTopKSelect(sel); ferr != nil {
			return nil, ferr
		} else if handled {
			return rel, nil
		}
		if rel, handled, ferr := work.tryFastWindowSelect(sel); ferr != nil {
			return nil, ferr
		} else if handled {
			return rel, nil
		}
		if rel, handled, ferr := work.tryFastTopKSelect(sel); ferr != nil {
			return nil, ferr
		} else if handled {
			return rel, nil
		}
	}
	hasUnions := len(sel.Unions) > 0
	base, err := work.evalSelectCore(sel, hasUnions)
	if err != nil {
		return nil, err
	}
	if hasUnions {
		combined, err := work.combineUnions(sel, base)
		if err != nil {
			return nil, err
		}
		combined, err = work.applyOutputTail(sel, combined)
		if err != nil {
			return nil, err
		}
		return combined, nil
	}
	return base, nil
}

func (ctx *evalCtx) evalWithClause(w *query.WithClause) error {
	for _, cte := range w.CTEs {
		name := strings.ToLower(cte.Name)
		var rel *relation
		var err error
		if w.Recursive && queryReferencesTable(cte.Query, name) {
			rel, err = ctx.evalRecursiveCTE(cte, name)
		} else {
			rel, err = ctx.childForQuery().evalQuerySelect(cte.Query)
		}
		if err != nil {
			return fmt.Errorf("CTE %s: %w", cte.Name, err)
		}
		if len(cte.Columns) > 0 {
			if len(cte.Columns) != len(rel.cols) {
				return fmt.Errorf("CTE %s: column count %d does not match definition %d", cte.Name, len(rel.cols), len(cte.Columns))
			}
			for i, cn := range cte.Columns {
				rel.cols[i].Name = cn
			}
		}
		// Copy so aliasing later in FROM does not mutate the CTE.
		rel = cloneRelation(rel)
		if !(w.Recursive && queryReferencesTable(cte.Query, name)) {
			ctx.db.noteCTERows(int64(len(rel.rows)))
		}
		ctx.ctes[name] = rel
	}
	return nil
}

func (ctx *evalCtx) evalRecursiveCTE(cte query.CTE, name string) (*relation, error) {
	q := cte.Query
	if q == nil {
		return nil, fmt.Errorf("nil query")
	}
	anchorSel := *q
	anchorSel.Unions = nil
	anchorSel.OrderBy = nil
	anchorSel.Limit = nil
	anchorSel.Offset = nil
	anchorSel.LimitExpr = nil
	anchorSel.OffsetExpr = nil
	anchor, err := ctx.childForQuery().evalQuerySelect(&anchorSel)
	if err != nil {
		return nil, err
	}
	acc := cloneRelation(anchor)
	if len(cte.Columns) > 0 {
		if len(cte.Columns) != len(acc.cols) {
			return nil, fmt.Errorf("CTE %s: column count %d does not match definition %d", cte.Name, len(acc.cols), len(cte.Columns))
		}
		for i, cn := range cte.Columns {
			acc.cols[i].Name = cn
		}
	}
	seen := map[string]bool{}
	for _, row := range acc.rows {
		seen[valuesEqualKey(row)] = true
	}
	working := cloneRelation(acc)
	for iteration := 0; iteration < 1000; iteration++ {
		ctx.ctes[name] = &relation{cols: append([]relColumn(nil), acc.cols...), rows: working.rows}
		var nextRows [][]any
		for _, part := range q.Unions {
			if part.Select == nil {
				continue
			}
			next, err := ctx.childForQuery().evalQuerySelect(part.Select)
			if err != nil {
				return nil, err
			}
			if len(next.cols) != len(acc.cols) {
				return nil, fmt.Errorf("recursive CTE column count mismatch")
			}
			for _, row := range next.rows {
				key := valuesEqualKey(row)
				if !part.All {
					if seen[key] {
						continue
					}
					seen[key] = true
				}
				nextRows = append(nextRows, row)
				acc.rows = append(acc.rows, row)
				if len(acc.rows) > 100000 {
					return nil, fmt.Errorf("recursive CTE exceeded row limit")
				}
			}
		}
		if len(nextRows) == 0 {
			break
		}
		ctx.db.noteCTERows(int64(len(nextRows)))
		working = &relation{cols: append([]relColumn(nil), acc.cols...), rows: nextRows}
	}
	ctx.ctes[name] = acc
	return acc, nil
}

func queryReferencesTable(sel *query.Select, name string) bool {
	if sel == nil {
		return false
	}
	var walkExpr func(query.Expr)
	var found bool
	walkTable := func(te query.TableExpr) {}
	walkExpr = func(e query.Expr) {
		if e == nil || found {
			return
		}
		switch x := e.(type) {
		case *query.ColumnRef:
		case *query.SubqueryExpr:
			if queryReferencesTable(x.Query, name) {
				found = true
			}
		case *query.ExistsExpr:
			if queryReferencesTable(x.Query, name) {
				found = true
			}
		case *query.InExpr:
			if x.Query != nil && queryReferencesTable(x.Query, name) {
				found = true
			}
			walkExpr(x.X)
			for _, it := range x.List {
				walkExpr(it)
			}
		case *query.UnaryExpr:
			walkExpr(x.X)
		case *query.BinaryExpr:
			walkExpr(x.Left)
			walkExpr(x.Right)
		case *query.BetweenExpr:
			walkExpr(x.X)
			walkExpr(x.Low)
			walkExpr(x.High)
		case *query.IsNullExpr:
			walkExpr(x.X)
		case *query.LikeExpr:
			walkExpr(x.X)
			walkExpr(x.Pattern)
		case *query.FuncCall:
			for _, a := range x.Args {
				walkExpr(a)
			}
		case *query.CaseExpr:
			walkExpr(x.Operand)
			for _, w := range x.Whens {
				walkExpr(w.Cond)
				walkExpr(w.Value)
			}
			walkExpr(x.Else)
		case *query.CastExpr:
			walkExpr(x.X)
		case *query.TupleExpr:
			for _, v := range x.Values {
				walkExpr(v)
			}
		case *query.RowExpr:
			for _, v := range x.Values {
				walkExpr(v)
			}
		}
	}
	walkTable = func(te query.TableExpr) {
		switch x := te.(type) {
		case *query.TableName:
			if strings.EqualFold(x.Name, name) {
				found = true
			}
		case *query.DerivedTable:
			if queryReferencesTable(x.Query, name) {
				found = true
			}
		case *query.JoinedTable:
			walkTable(x.Left)
			walkTable(x.Right)
			walkExpr(x.On)
		}
	}
	walkTable(sel.From)
	for i := range sel.Items {
		walkExpr(sel.Items[i].Expr)
	}
	walkExpr(sel.Where)
	walkExpr(sel.Having)
	for _, o := range sel.OrderBy {
		walkExpr(o.Expr)
	}
	for _, u := range sel.Unions {
		if queryReferencesTable(u.Select, name) {
			found = true
		}
	}
	return found
}

func cloneRelation(r *relation) *relation {
	if r == nil {
		return nil
	}
	out := &relation{
		cols: append([]relColumn(nil), r.cols...),
		rows: make([][]any, len(r.rows)),
	}
	for i, row := range r.rows {
		out.rows[i] = append([]any(nil), row...)
	}
	return out
}

func (ctx *evalCtx) evalValuesSelect(sel *query.Select) (*relation, error) {
	if len(sel.Values) == 0 {
		return &relation{}, nil
	}
	ncols := len(sel.Values[0])
	cols := make([]relColumn, ncols)
	for i := range cols {
		cols[i] = relColumn{Name: fmt.Sprintf("column_%d", i)}
	}
	env := ctx.withRow(&rowCtx{rel: &relation{cols: cols}, vals: nil})
	rows := make([][]any, 0, len(sel.Values))
	for _, r := range sel.Values {
		if len(r) != ncols {
			return nil, fmt.Errorf("VALUES row has %d columns, expected %d", len(r), ncols)
		}
		row := make([]any, ncols)
		for i, e := range r {
			v, err := evalE(env, e)
			if err != nil {
				return nil, err
			}
			row[i] = v
		}
		rows = append(rows, row)
	}
	return &relation{cols: cols, rows: rows}, nil
}

// expandSelectItems turns select list items (including * / t.*) into concrete specs.
type selectSpec struct {
	name      string
	expr      query.Expr
	directIdx int // >=0 for wildcard / direct column expansion
	directRel *relation
}

func expandSelectItems(src *relation, sel *query.Select) ([]selectSpec, error) {
	items := sel.Items
	if len(items) == 0 {
		if sel.Star {
			items = []query.SelectItem{{Star: true}}
		} else if sel.CountStar {
			items = []query.SelectItem{{Expr: &query.FuncCall{Name: "COUNT", Star: true}}}
		} else {
			for _, c := range sel.Columns {
				items = append(items, query.SelectItem{Expr: &query.ColumnRef{Name: c}})
			}
		}
	}
	var specs []selectSpec
	for _, it := range items {
		if it.Star {
			if src == nil {
				return nil, fmt.Errorf("SELECT * requires a FROM source")
			}
			qual := ""
			if len(it.Qualifiers) > 0 {
				qual = strings.ToLower(it.Qualifiers[len(it.Qualifiers)-1])
			}
			matched := 0
			for i, c := range src.cols {
				if c.HideWildcard {
					continue
				}
				if qual != "" && strings.ToLower(c.Table) != qual {
					continue
				}
				matched++
				specs = append(specs, selectSpec{name: c.Name, directIdx: i, directRel: src})
			}
			if qual != "" && matched == 0 {
				return nil, fmt.Errorf("unknown table %q in wildcard expansion", qual)
			}
			continue
		}
		if it.Expr == nil {
			return nil, fmt.Errorf("empty select expression")
		}
		name := it.Alias
		if !it.HasAlias {
			name = exprDisplayName(it.Expr)
		}
		specs = append(specs, selectSpec{name: name, expr: it.Expr, directIdx: -1})
	}
	if len(specs) == 0 {
		return nil, fmt.Errorf("select list produced no columns")
	}
	return specs, nil
}

func exprDisplayName(e query.Expr) string {
	switch x := e.(type) {
	case *query.ColumnRef:
		return x.Name
	case *query.VariableExpr:
		if x.Kind == "system" {
			return "@@" + x.Name
		}
		return "@" + x.Name
	case *query.FuncCall:
		var args []string
		if x.Star {
			args = []string{"*"}
		} else {
			for _, a := range x.Args {
				args = append(args, exprDisplayName(a))
			}
		}
		prefix := ""
		if x.Distinct {
			prefix = "DISTINCT "
		}
		return strings.ToUpper(x.Name) + "(" + prefix + strings.Join(args, ",") + ")"
	case *query.Literal:
		if x.Value == nil {
			return "NULL"
		}
		return fmt.Sprint(x.Value)
	case *query.Placeholder:
		return "?"
	case *query.SubqueryExpr:
		return "subquery"
	case *query.ExistsExpr:
		return "exists"
	default:
		return "expr"
	}
}

func (ctx *evalCtx) evalSelectCore(sel *query.Select, skipTail bool) (*relation, error) {
	if sel.Into != nil {
		return nil, fmt.Errorf("SELECT INTO is not supported")
	}
	// Build source relation.
	fromExpr := sel.From
	if ctx.db != nil && selectAllowsJoinReorder(sel) && !sel.FromPreordered {
		if nf, _, ok := ctx.db.optimizeSelectJoin(sel, ctx.params); ok {
			fromExpr = nf
		}
	}
	if fromExpr != nil && sel.Where != nil {
		ctx.setupSelectWherePushdown(fromExpr, sel.Where)
	}
	var src *relation
	var err error
	if len(sel.Values) > 0 && len(sel.Items) == 0 && sel.From == nil {
		src, err = ctx.evalValuesSelect(sel)
		if err != nil {
			return nil, err
		}
	} else if sel.From != nil {
		if tn, ok := sel.From.(*query.TableName); ok && sel.Where != nil {
			if rel, used, ferr := ctx.evalFilteredTableSourceMode(tn, sel.Where, true); ferr != nil {
				return nil, ferr
			} else if used {
				src = rel
			} else {
				src, err = ctx.evalTableExpr(fromExpr)
				if err != nil {
					return nil, err
				}
			}
		} else {
			src, err = ctx.evalTableExpr(fromExpr)
			if err != nil {
				return nil, err
			}
		}
	} else if sel.Table != "" {
		tn := &query.TableName{Name: sel.Table}
		if sel.Where != nil {
			if rel, used, ferr := ctx.evalFilteredTableSourceMode(tn, sel.Where, true); ferr != nil {
				return nil, ferr
			} else if used {
				src = rel
			} else {
				src, err = ctx.evalTableExpr(tn)
				if err != nil {
					return nil, err
				}
			}
		} else {
			src, err = ctx.evalTableExpr(tn)
			if err != nil {
				return nil, err
			}
		}
	} else {
		src = &relation{cols: nil, rows: [][]any{{}}}
	}

	ctx.outerRowHint = len(src.rows)
	ctx.precomputeCorrelatedAggregates()
	// WHERE filter: reuse a single rowCtx/evalCtx and only retain surviving rows.
	var activeRows [][]any
	activeIdx := make([]int, 0)
	if sel.Where != nil && !src.whereApplied {
		rc := rowCtx{}
		env := ctx.withRow(&rc)
		activeRows = make([][]any, 0, len(src.rows))
		for i, row := range src.rows {
			if err := ctx.checkBudget(); err != nil {
				return nil, err
			}
			rc.rel = src
			rc.vals = row
			rc.idx = i
			v, err := evalE(env, sel.Where)
			if err != nil {
				return nil, err
			}
			ok, err := truthySQL(v)
			if err != nil {
				return nil, err
			}
			if ok {
				activeRows = append(activeRows, row)
				activeIdx = append(activeIdx, i)
			}
		}
	} else {
		activeRows = src.rows
		activeIdx = make([]int, len(src.rows))
		for i := range activeIdx {
			activeIdx[i] = i
		}
	}

	hasAgg := selHasAggregate(sel)
	grouped := len(sel.GroupBy) > 0 || hasAgg
	var winFuncs []*query.FuncCall
	for i := range sel.Items {
		collectWindowFuncs(sel.Items[i].Expr, &winFuncs)
	}
	for _, o := range sel.OrderBy {
		collectWindowFuncs(o.Expr, &winFuncs)
	}
	collectWindowFuncs(sel.Having, &winFuncs)
	winFuncs = dedupeWindowFuncs(winFuncs)

	var lockedRows []*rowCtx
	if sel.Lock != "" && ctx.db != nil && src != nil && len(src.origins) > 0 {
		lockPool := make([]rowCtx, len(activeRows))
		lockRefs := make([]*rowCtx, len(activeRows))
		for i := range activeRows {
			lockPool[i] = rowCtx{rel: src, vals: activeRows[i], idx: activeIdx[i]}
			lockRefs[i] = &lockPool[i]
		}
		locked, lerr := ctx.db.lockSelectRows(src, lockRefs, sel.Lock, !isPointPredicate(sel.Where))
		if lerr != nil {
			return nil, lerr
		}
		lockedRows = locked
		activeRows = make([][]any, len(lockedRows))
		activeIdx = make([]int, len(lockedRows))
		for i, rc := range lockedRows {
			activeRows[i] = rc.vals
			activeIdx[i] = rc.idx
		}
	}
	ctx.outerRowHint = len(activeRows)

	needCandidates := grouped || len(winFuncs) > 0 || len(lockedRows) > 0
	var candidates []*evalCtx
	if needCandidates {
		var filtered []*rowCtx
		if len(lockedRows) > 0 && !grouped && len(winFuncs) == 0 {
			filtered = lockedRows
		} else {
			rcPool := make([]rowCtx, len(activeRows))
			filtered = make([]*rowCtx, len(activeRows))
			for i := range activeRows {
				rcPool[i] = rowCtx{rel: src, vals: activeRows[i], idx: activeIdx[i]}
				filtered[i] = &rcPool[i]
			}
		}
		if grouped {
			ctx.db.noteGroupRows(int64(len(filtered)))
			if len(winFuncs) == 0 {
				if scands, ok, serr := ctx.buildGroupsStreaming(src, filtered, sel, hasAgg); serr != nil {
					return nil, serr
				} else if ok {
					candidates = scands
				}
			}
			if candidates == nil {
				candidates, err = ctx.buildGroups(src, filtered, sel, hasAgg)
				if err != nil {
					return nil, err
				}
			}
		} else {
			envPool := make([]evalCtx, len(filtered))
			candidates = make([]*evalCtx, len(filtered))
			for i, rc := range filtered {
				envPool[i] = *ctx.withRow(rc)
				envPool[i].rowIndex = i
				candidates[i] = &envPool[i]
			}
		}
		for i, env := range candidates {
			env.rowIndex = i
		}
		if len(winFuncs) > 0 && len(candidates) > 0 {
			defs := map[string]*query.WindowSpec{}
			for _, wd := range sel.Window {
				defs[strings.ToLower(wd.Name)] = wd.Spec
			}
			results, err := computeWindowResults(candidates, winFuncs, defs)
			if err != nil {
				return nil, err
			}
			for _, env := range candidates {
				env.windowResults = results
			}
		}
	}

	// Projection specs from source metadata.
	specs, err := expandSelectItems(src, sel)
	if err != nil {
		return nil, err
	}
	specKeys := make([]string, len(specs))
	hasSpecKeys := false
	for i, sp := range specs {
		if sp.directIdx < 0 && sp.expr != nil {
			if k, kerr := exprSQL(sp.expr); kerr == nil {
				low := strings.ToLower(k)
				if !strings.Contains(low, "rand(") && !strings.Contains(low, "uuid(") && !strings.Contains(low, "sleep(") {
					specKeys[i] = k
					hasSpecKeys = true
				}
			}
		}
	}
	probeEnv := ctx
	if len(candidates) > 0 {
		probeEnv = candidates[0]
	} else if src != nil {
		if len(activeRows) > 0 {
			probeEnv = ctx.withRow(&rowCtx{rel: src, vals: activeRows[0]})
		} else {
			probeEnv = ctx.withRow(&rowCtx{rel: src, vals: make([]any, len(src.cols))})
		}
	}
	probeCandidates := candidates
	if len(probeCandidates) == 0 && probeEnv != ctx {
		probeCandidates = []*evalCtx{probeEnv}
	}
	outCols := make([]relColumn, len(specs))
	for i, sp := range specs {
		outCols[i] = relColumn{Name: sp.name}
		if sp.directIdx >= 0 && sp.directRel != nil {
			srcCol := sp.directRel.cols[sp.directIdx]
			outCols[i].HasType = srcCol.HasType
			outCols[i].Type = srcCol.Type
			outCols[i].Collation = srcCol.Collation
			outCols[i].Unsigned = srcCol.Unsigned
			outCols[i].Nullable = srcCol.Nullable
			outCols[i].Primary = srcCol.Primary
			outCols[i].Unique = srcCol.Unique
		} else if sp.expr != nil {
			if t, ok := exprTypeForOutput(ctx, probeCandidates, src, sp.expr); ok {
				outCols[i].HasType = true
				outCols[i].Type = t
				_, outCols[i].Nullable = sp.expr.(*query.SubqueryExpr)
			}
			if cr, ok := sp.expr.(*query.ColumnRef); ok && len(probeCandidates) > 0 {
				if coll, _, err := probeCandidates[0].exprCollationInfo(cr); err == nil {
					outCols[i].Collation = coll
				}
			} else if ce, ok := sp.expr.(*query.CollateExpr); ok {
				if coll, err := normalizeCollation(ce.Collation); err == nil {
					outCols[i].Collation = coll
				}
			}
		}
	}

	itemColls := make([]string, len(specs))
	for i, sp := range specs {
		if sp.directIdx >= 0 && sp.directRel != nil {
			itemColls[i] = columnCollation(sp.directRel.cols[sp.directIdx])
		} else if sp.expr != nil {
			if c, err := probeEnv.collationFor(sp.expr); err == nil {
				itemColls[i] = c
			} else {
				return nil, err
			}
		}
	}

	type projected struct {
		vals  []any
		keys  []any
		colls []string
		jsons []bool
	}
	var proj []projected
	distinct := selectIsDistinct(sel)
	tailLimitApplied := false
	if !skipTail && !distinct && len(sel.OrderBy) == 0 && sel.Having == nil {
		offset, limit, lerr := ctx.evalLimitOffset(sel, nil)
		if lerr != nil {
			return nil, lerr
		}
		if offset > 0 {
			if offset >= int64(len(activeRows)) {
				activeRows = nil
				activeIdx = nil
				if candidates != nil {
					candidates = nil
				}
			} else if candidates == nil {
				activeRows = activeRows[offset:]
				activeIdx = activeIdx[offset:]
			} else {
				candidates = candidates[offset:]
			}
		}
		if candidates != nil {
			if limit >= 0 && limit < int64(len(candidates)) {
				candidates = candidates[:limit]
			}
		} else if limit >= 0 && limit < int64(len(activeRows)) {
			activeRows = activeRows[:limit]
			activeIdx = activeIdx[:limit]
		}
		tailLimitApplied = true
	}

	// ORDER BY ... LIMIT uses one bounded top-K heap after filtering instead of
	// materializing and sorting the full projected result.
	topKPath := false
	var topH *topKHeap
	var topOffset, topLimit int64
	if !skipTail && !distinct && sel.Having == nil && len(winFuncs) == 0 && len(sel.OrderBy) > 0 &&
		(sel.Limit != nil || sel.LimitExpr != nil) && ctx.rawFilterAllowed {
		offset, limit, lerr := ctx.evalLimitOffset(sel, nil)
		if lerr != nil {
			return nil, lerr
		}
		if limit >= 0 && offset >= 0 && offset+limit <= 100000 {
			topKPath = true
			topOffset, topLimit = offset, limit
			topH = &topKHeap{orderBy: sel.OrderBy, limit: int(offset + limit)}
		}
	}

	orderTypes := make([]ColumnType, len(sel.OrderBy))
	orderColls := make([]string, len(sel.OrderBy))
	orderJSONs := make([]bool, len(sel.OrderBy))
	if len(sel.OrderBy) > 0 {
		probeEnvForOrder := probeEnv
		if probeEnvForOrder == nil {
			probeEnvForOrder = ctx
		}
		for k, o := range sel.OrderBy {
			keyExpr := o.Expr
			if keyExpr == nil {
				keyExpr = &query.ColumnRef{Name: o.Column}
			}
			orderTypes[k] = resolveSortExprType(src, outCols, probeCandidates, keyExpr)
			orderJSONs[k] = probeEnvForOrder.exprIsJSON(keyExpr)
			if c, cerr := probeEnvForOrder.collationFor(keyExpr); cerr == nil {
				orderColls[k] = c
			}
		}
		if topKPath {
			// topKCompare uses the default utf8mb4_general_ci comparison and
			// does not apply ENUM/SET sort coercion; keep the generic sort path
			// for expressions relying on other collations/types.
			for k := range sel.OrderBy {
				if isEnumOrSetType(orderTypes[k]) {
					topKPath = false
					break
				}
				c := strings.ToLower(orderColls[k])
				if c != "" && c != "utf8mb4_general_ci" {
					topKPath = false
					break
				}
			}
		}
	}

	reuseRC := rowCtx{rel: src}
	var reuseEnv *evalCtx
	if candidates == nil {
		reuseEnv = ctx.withRow(&reuseRC)
	}
	aliasBuf := make(map[string]any, len(specs))
	// Direct-resolve simple ORDER BY column references against the source
	// relation so per-row ordering keys avoid repeated column lookups.
	orderDirect := make([]int, len(sel.OrderBy))
	for k := range orderDirect {
		orderDirect[k] = -1
	}
	if len(sel.OrderBy) > 0 && src != nil {
		aliasNames := map[string]bool{}
		for _, sp := range specs {
			aliasNames[strings.ToLower(sp.name)] = true
		}
		for k, o := range sel.OrderBy {
			keyExpr := o.Expr
			if keyExpr == nil {
				keyExpr = &query.ColumnRef{Name: o.Column}
			}
			cr, ok := keyExpr.(*query.ColumnRef)
			if !ok {
				continue
			}
			if len(cr.Qualifiers) == 0 && aliasNames[strings.ToLower(cr.Name)] {
				continue
			}
			if idx, amb, found := findColumnInRel(src, cr); !amb && found {
				orderDirect[k] = idx
			}
		}
	}
	var seq int64
	processRow := func(env *evalCtx) error {
		if err := ctx.checkBudget(); err != nil {
			return err
		}
		env.aliases = nil
		vals := make([]any, len(specs))
		var computed map[string]any
		if hasSpecKeys {
			computed = map[string]any{}
		}
		for i, sp := range specs {
			var v any
			if sp.directIdx >= 0 && sp.directRel == src && env.row != nil && sp.directIdx < len(env.row.vals) {
				v = env.row.vals[sp.directIdx]
			} else {
				key := specKeys[i]
				if key != "" {
					if cached, ok := computed[key]; ok {
						vals[i] = cached
						continue
					}
				}
				var err error
				v, err = evalE(env, sp.expr)
				if err != nil {
					return err
				}
				if key != "" {
					computed[key] = v
				}
			}
			vals[i] = v
		}
		aliases := aliasBuf
		for i, sp := range specs {
			aliases[strings.ToLower(sp.name)] = vals[i]
		}
		env.aliases = aliases
		if sel.Having != nil {
			hv, err := evalE(env, sel.Having)
			if err != nil {
				return err
			}
			ok, err := truthySQL(hv)
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
		}
		if len(sel.OrderBy) > 0 {
			keys := make([]any, len(sel.OrderBy))
			for k, o := range sel.OrderBy {
				var v any
				var err error
				if di := orderDirect[k]; di >= 0 && env.row != nil && di < len(env.row.vals) {
					v = env.row.vals[di]
				} else {
					keyExpr := o.Expr
					if keyExpr == nil {
						keyExpr = &query.ColumnRef{Name: o.Column}
					}
					v, err = evalE(env, keyExpr)
					if err != nil {
						return err
					}
				}
				if isEnumOrSetType(orderTypes[k]) {
					v = coerceEnumSortKey(orderTypes[k], v)
				}
				keys[k] = v
			}
			if topKPath {
				topH.add(topKEntry{vals: vals, keys: keys, seq: seq, jsons: orderJSONs})
				seq++
				return nil
			}
			proj = append(proj, projected{vals: vals, keys: keys, colls: orderColls, jsons: orderJSONs})
			return nil
		}
		proj = append(proj, projected{vals: vals})
		return nil
	}
	if candidates != nil {
		for _, env := range candidates {
			if err := processRow(env); err != nil {
				return nil, err
			}
		}
	} else {
		for i, row := range activeRows {
			reuseRC.rel = src
			reuseRC.vals = row
			reuseRC.idx = activeIdx[i]
			reuseEnv.rowIndex = i
			if err := processRow(reuseEnv); err != nil {
				return nil, err
			}
		}
	}

	if topKPath {
		sorted := topH.sorted()
		startIdx := int(topOffset)
		if startIdx > len(sorted) {
			startIdx = len(sorted)
		}
		endIdx := len(sorted)
		if topLimit >= 0 && startIdx+int(topLimit) < endIdx {
			endIdx = startIdx + int(topLimit)
		}
		rows := make([][]any, endIdx-startIdx)
		for i := startIdx; i < endIdx; i++ {
			rows[i-startIdx] = sorted[i].vals
		}
		if ctx.db != nil && ctx.db.core != nil {
			ctx.db.core.topKStreamed.Add(1)
		}
		return &relation{cols: outCols, rows: rows}, nil
	}

	if distinct {
		seen := map[string]bool{}
		out := make([]projected, 0, len(proj))
		for _, p := range proj {
			k := valuesEqualKeyCollated(p.vals, itemColls)
			if seen[k] {
				continue
			}
			seen[k] = true
			out = append(out, p)
		}
		proj = out
	}

	if !skipTail && len(sel.OrderBy) > 0 {
		ctx.db.noteSortRows(int64(len(proj)))
		didSpill := false
		if ctx.db != nil && ctx.db.queryMemoryBudget > 0 && len(proj) > 0 {
			var est int64
			for _, e := range proj {
				est += approxRowBytes(e.vals) + approxRowBytes(e.keys) + 32
			}
			if est > ctx.db.queryMemoryBudget {
				vals := make([][]any, len(proj))
				keys := make([][]any, len(proj))
				for i, e := range proj {
					vals[i] = e.vals
					keys[i] = e.keys
				}
				colls := make([]string, len(sel.OrderBy))
				descs := make([]bool, len(sel.OrderBy))
				if len(proj) > 0 {
					copy(colls, proj[0].colls)
				}
				for k, o := range sel.OrderBy {
					descs[k] = o.Desc
				}
				sorted, err := ctx.db.externalSortRowsOrder(vals, keys, colls, descs, ctx.db.queryMemoryBudget)
				if err != nil {
					return nil, err
				}
				proj = make([]projected, len(sorted))
				for i := range sorted {
					proj[i] = projected{vals: sorted[i]}
				}
				didSpill = true
			}
		}
		if !didSpill {
			sort.SliceStable(proj, func(i, j int) bool {
				for k, o := range sel.OrderBy {
					var cmp int
					var hasNull bool
					if proj[i].jsons[k] || proj[j].jsons[k] {
						if proj[i].keys[k] == nil || proj[j].keys[k] == nil {
							hasNull = true
						} else {
							cmp = jsonCompareSQLValues(proj[i].keys[k], proj[j].keys[k], proj[i].jsons[k], proj[j].jsons[k])
						}
					} else {
						var err error
						cmp, hasNull, err = compareSQLWithCollation(proj[i].keys[k], proj[j].keys[k], proj[i].colls[k])
						if err != nil {
							return false
						}
					}
					if hasNull {
						if proj[i].keys[k] == nil && proj[j].keys[k] == nil {
							continue
						}
						if proj[i].keys[k] == nil {
							return !o.Desc
						}
						return o.Desc
					}
					if cmp == 0 {
						continue
					}
					if o.Desc {
						return cmp > 0
					}
					return cmp < 0
				}
				return false
			})
		}
	}

	// LIMIT/OFFSET.
	if !skipTail && !tailLimitApplied {
		offset, limit, err := ctx.evalLimitOffset(sel, nil)
		if err != nil {
			return nil, err
		}
		if offset > 0 {
			if offset >= int64(len(proj)) {
				proj = nil
			} else {
				proj = proj[offset:]
			}
		}
		if limit >= 0 && limit < int64(len(proj)) {
			proj = proj[:limit]
		}
	}

	out := &relation{cols: outCols, rows: make([][]any, len(proj))}
	for i, p := range proj {
		out.rows[i] = p.vals
	}
	return out, nil
}

func exprTypeForOutput(ctx *evalCtx, candidates []*evalCtx, src *relation, e query.Expr) (ColumnType, bool) {
	if _, ok := e.(*query.SubqueryExpr); ok {
		return exprColumnType(ctx, e)
	}
	if t, ok := averageColumnType(ctx.db, src, e); ok {
		return t, true
	}
	if t, ok := exprColumnTypeForSource(src, e); ok {
		return t, true
	}
	for _, env := range candidates {
		if t, ok := exprColumnType(env, e); ok {
			return t, true
		}
	}
	return ColumnType{}, false
}

func exprColumnTypeForSource(src *relation, e query.Expr) (ColumnType, bool) {
	if src == nil {
		return ColumnType{}, false
	}
	switch x := e.(type) {
	case *query.ColumnRef:
		idx, amb, found := findColumnInRel(src, x)
		if amb || !found {
			return ColumnType{}, false
		}
		c := src.cols[idx]
		if c.HasType {
			return c.Type, true
		}
	case *query.FuncCall:
		if x.Star {
			return ColumnType{}, false
		}
		switch strings.ToUpper(x.Name) {
		case "MIN", "MAX":
			if x.Over != nil || len(x.Args) != 1 {
				return ColumnType{}, false
			}
			return exprColumnTypeForSource(src, x.Args[0])
		case "COUNT", "CHAR_LENGTH", "CHARACTER_LENGTH", "LENGTH", "TIMESTAMPDIFF":
			return ColumnType{Kind: TypeBigInt}, true
		}
		if x.Over != nil && len(x.Args) >= 1 {
			switch strings.ToUpper(x.Name) {
			case "LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE":
				return exprColumnTypeForSource(src, x.Args[0])
			}
		}
	}
	return ColumnType{}, false
}

func applyOutputColumnType(ctx *evalCtx, dst *relColumn, src *relation, sp selectSpec) {
	if sp.directIdx >= 0 && sp.directRel != nil && sp.directIdx < len(sp.directRel.cols) {
		sc := sp.directRel.cols[sp.directIdx]
		dst.HasType = sc.HasType
		dst.Type = sc.Type
		dst.Collation = sc.Collation
		dst.Unsigned = sc.Unsigned
		return
	}
	if sp.expr != nil && src != nil {
		if t, ok := exprTypeForOutput(ctx, nil, src, sp.expr); ok {
			dst.HasType = true
			dst.Type = t
		}
	}
}

func selHasAggregate(sel *query.Select) bool {
	for _, it := range sel.Items {
		if exprHasAggregate(it.Expr) {
			return true
		}
	}
	if exprHasAggregate(sel.Having) {
		return true
	}
	for _, o := range sel.OrderBy {
		if exprHasAggregate(o.Expr) {
			return true
		}
	}
	return false
}

func selectIsDistinct(sel *query.Select) bool {
	for _, m := range sel.Modifiers {
		if strings.EqualFold(m, "DISTINCT") || strings.EqualFold(m, "DISTINCTROW") {
			return true
		}
	}
	return false
}

func selectAliasExpr(sel *query.Select, name string) (query.Expr, bool) {
	if sel == nil || name == "" {
		return nil, false
	}
	for _, it := range sel.Items {
		if it.Star || it.Expr == nil || !it.HasAlias || it.Alias == "" {
			continue
		}
		if strings.EqualFold(it.Alias, name) {
			return it.Expr, true
		}
	}
	return nil, false
}

func resolveGroupByExpr(sel *query.Select, g query.OrderItem, src *relation) query.Expr {
	e := g.Expr
	if e == nil && g.Column != "" {
		e = &query.ColumnRef{Name: g.Column}
	}
	ref, ok := e.(*query.ColumnRef)
	if !ok || len(ref.Qualifiers) > 0 {
		return e
	}
	if src != nil {
		if _, _, found := findColumnInRel(src, ref); found {
			return e
		}
	}
	if aliasExpr, ok := selectAliasExpr(sel, ref.Name); ok {
		return aliasExpr
	}
	return e
}

func (ctx *evalCtx) buildGroups(src *relation, filtered []*rowCtx, sel *query.Select, hasAgg bool) ([]*evalCtx, error) {
	type group struct {
		key     string
		keyVals []any
		rows    []*rowCtx
	}
	groupExprs := make([]query.Expr, len(sel.GroupBy))
	groupCols := make([]string, len(sel.GroupBy))
	probeEnv := ctx
	if len(filtered) > 0 {
		probeEnv = ctx.withRow(filtered[0])
	} else if src != nil {
		probeEnv = ctx.withRow(&rowCtx{rel: src, vals: make([]any, len(src.cols))})
	}
	groupColls := make([]string, len(sel.GroupBy))
	groupTypes := make([]ColumnType, len(sel.GroupBy))
	for i, g := range sel.GroupBy {
		e := resolveGroupByExpr(sel, g, src)
		groupExprs[i] = e
		if cr, ok := e.(*query.ColumnRef); ok {
			groupCols[i] = strings.ToLower(cr.Name)
		} else if g.Column != "" {
			groupCols[i] = strings.ToLower(g.Column)
		}
		if c, err := probeEnv.collationFor(e); err == nil {
			groupColls[i] = c
		}
		if t, ok := exprColumnTypeForSource(src, e); ok {
			groupTypes[i] = t
		} else if t, ok := exprColumnType(probeEnv, e); ok {
			groupTypes[i] = t
		}
	}
	groups := map[string]*group{}
	var leafKeys []string
	for _, rc := range filtered {
		env := ctx.withRow(rc)
		keyVals := make([]any, len(groupExprs))
		for i, e := range groupExprs {
			v, err := evalE(env, e)
			if err != nil {
				return nil, err
			}
			keyVals[i] = v
		}
		k := valuesEqualKeyCollated(keyVals, groupColls)
		g, ok := groups[k]
		if !ok {
			g = &group{key: k, keyVals: keyVals, rows: []*rowCtx{rc}}
			groups[k] = g
			leafKeys = append(leafKeys, k)
			continue
		}
		g.rows = append(g.rows, rc)
	}
	if len(groups) == 0 && hasAgg && len(sel.GroupBy) == 0 {
		groups[""] = &group{key: ""}
		leafKeys = append(leafKeys, "")
	}
	// Order leaf groups by group key values (NULLs first) instead of the
	// encoded key string.
	sort.SliceStable(leafKeys, func(i, j int) bool {
		a, b := groups[leafKeys[i]], groups[leafKeys[j]]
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
	makeEnv := func(rows []*rowCtx, mask map[string]bool) *evalCtx {
		env := *ctx
		env.group = rows
		env.grouped = true
		env.rowIndex = -1
		env.windowResults = nil
		env.aliases = nil
		env.rollupNull = mask
		if len(rows) > 0 {
			env.row = rows[0]
		} else {
			env.row = &rowCtx{rel: src, vals: nil}
		}
		return &env
	}
	out := make([]*evalCtx, 0, len(leafKeys)+len(sel.GroupBy))
	leaves := make([]*group, 0, len(leafKeys))
	for _, k := range leafKeys {
		g := groups[k]
		leaves = append(leaves, g)
		out = append(out, makeEnv(g.rows, nil))
	}
	if sel.WithRollup && len(sel.GroupBy) > 0 {
		n := len(sel.GroupBy)
		for level := n - 1; level >= 0; level-- {
			mask := map[string]bool{}
			for i := level; i < n; i++ {
				if groupCols[i] != "" {
					mask[groupCols[i]] = true
				}
			}
			type rgroup struct {
				rows []*rowCtx
				key  []any
			}
			rgroups := map[string]*rgroup{}
			var rorder []string
			for _, leaf := range leaves {
				pk := valuesEqualKeyCollated(leaf.keyVals[:level], groupColls[:level])
				rg, ok := rgroups[pk]
				if !ok {
					rg = &rgroup{key: append([]any(nil), leaf.keyVals[:level]...)}
					rgroups[pk] = rg
					rorder = append(rorder, pk)
				}
				rg.rows = append(rg.rows, leaf.rows...)
			}
			if len(rgroups) == 0 {
				// Empty input still yields one grand-total row for WITH ROLLUP.
				if level == 0 {
					rgroups[""] = &rgroup{}
					rorder = append(rorder, "")
				}
			}
			sort.SliceStable(rorder, func(i, j int) bool {
				a, b := rgroups[rorder[i]], rgroups[rorder[j]]
				for k := 0; k < level; k++ {
					cmp, hasNull, err := compareSQLWithCollation(a.key[k], b.key[k], groupColls[k])
					if err != nil || hasNull {
						if hasNull {
							if a.key[k] == nil && b.key[k] == nil {
								continue
							}
							return a.key[k] == nil
						}
						continue
					}
					if cmp != 0 {
						return cmp < 0
					}
				}
				return false
			})
			for _, k := range rorder {
				out = append(out, makeEnv(rgroups[k].rows, mask))
			}
		}
	}
	return out, nil
}

func (ctx *evalCtx) evalLimitOffset(sel *query.Select, envs []*evalCtx) (offset, limit int64, err error) {
	limit = -1
	limitExpr := sel.LimitExpr
	offsetExpr := sel.OffsetExpr
	if limitExpr == nil && sel.Limit != nil {
		limit = *sel.Limit
	}
	if offsetExpr == nil && sel.Offset != nil {
		offset = *sel.Offset
	}
	evalCtxBase := ctx
	if len(envs) > 0 && envs[0] != nil {
		evalCtxBase = envs[0]
	}
	if limitExpr != nil {
		v, err := evalE(evalCtxBase, limitExpr)
		if err != nil {
			return 0, 0, err
		}
		n, ok := intSQL(v)
		if !ok || n < 0 {
			return 0, 0, fmt.Errorf("invalid LIMIT value")
		}
		limit = n
	}
	if offsetExpr != nil {
		v, err := evalE(evalCtxBase, offsetExpr)
		if err != nil {
			return 0, 0, err
		}
		n, ok := intSQL(v)
		if !ok || n < 0 {
			return 0, 0, fmt.Errorf("invalid OFFSET value")
		}
		offset = n
	}
	return offset, limit, nil
}

// ---- FROM evaluation ----

func (ctx *evalCtx) evalTableExpr(te query.TableExpr) (*relation, error) {
	switch x := te.(type) {
	case *query.TableName:
		return ctx.evalTableName(x)
	case *query.DerivedTable:
		return ctx.evalDerived(x)
	case *query.JoinedTable:
		return ctx.evalJoin(x)
	case *query.TableFunction:
		name := strings.ToUpper(x.Name)
		if name == "JSON_TABLE" {
			return ctx.evalJSONTable(x)
		}
		return nil, fmt.Errorf("unsupported table function %s", x.Name)
	default:
		return nil, fmt.Errorf("unsupported table expression %T", te)
	}
}

// evalBaseTableRawFilteredFast is the zero-copy single-table version of the
// raw-predicate scan used by the relational executor. Candidate point/range
// slots are read directly from mmap through WithRawRow; only surviving rows are
// decoded with typed column decoders.
func (ctx *evalCtx) evalBaseTableRawFilteredFast(t *Table, s *Schema, alias string, keep map[string]bool, idx []int, where query.Expr, plan *Plan) (*relation, bool, error) {
	if ctx == nil || ctx.db == nil || t == nil || s == nil || where == nil {
		return nil, false, nil
	}
	if !ctx.rawPredAllowed || ctx.db.activeTxCount() != 0 || ctx.db.padCharToFullLength() {
		return nil, false, nil
	}
	matcher, ok, err := compileRawPredMatcher(ctx.db, where, s, alias, ctx.params)
	if err != nil {
		return nil, true, err
	}
	if !ok || matcher == nil {
		return nil, false, nil
	}
	rel := &relation{cols: schemaRelColumnsFor(s, alias, keep)}
	rel.rawFiltered = true
	var ops uint64
	process := func(slot uint64, raw []byte) error {
		ops++
		if ops&255 == 0 {
			if err := ctx.checkBudgetNow(); err != nil {
				return err
			}
		}
		if raw[0] != StatusLive {
			return nil
		}
		pass, merr := matcher.match(raw)
		if merr != nil {
			return merr
		}
		if !pass {
			return nil
		}
		if ctx.db.core != nil {
			ctx.db.core.rowsDecoded.Add(1)
		}
		vals, derr := decodePrunedRow(s, raw, idx)
		if derr != nil {
			return derr
		}
		rel.rows = append(rel.rows, vals)
		if ctx.wantOrigins {
			rel.origins = append(rel.origins, []rowOrigin{{Alias: alias, Table: s.Name, Slot: slot}})
		}
		return nil
	}
	if plan != nil && plan.Kind != planFullScan {
		if err := ctx.db.scanPlanRowsWithRaw(plan, ctx.params, process); err != nil {
			return nil, true, err
		}
	} else {
		if err := ctx.db.scanVisibleTable(t, process); err != nil {
			return nil, true, err
		}
	}
	for i := range rel.cols {
		rel.cols[i].Table = alias
		if rel.cols[i].OrgTable == "" {
			rel.cols[i].OrgTable = strings.ToLower(s.Name)
		}
	}
	return rel, true, nil
}

// evalFilteredTableSource uses the planner's PK/unique-index/range plan to
// scan only candidate slots for a single base-table source. The full WHERE is
// still applied by evalSelectCore; this only narrows the scanned slots.
func (ctx *evalCtx) evalFilteredTableSource(tn *query.TableName, where query.Expr) (*relation, bool, error) {
	return ctx.evalFilteredTableSourceMode(tn, where, false)
}

// Fixed rowid slots remain valid across transaction versions. Secondary and
// unique index entries instead reflect the current row and can miss an older
// visible key. Require integer bounds so deriving a slot cannot round a SQL
// comparison operand.
func rowidPlanPreservesVisibility(p *Plan, params []any) bool {
	if p == nil {
		return false
	}
	integer := func(e query.Expr) bool {
		v, err := evalConst(e, params)
		_, ok := v.(int64)
		return err == nil && ok
	}
	switch p.Kind {
	case planPointRowid:
		return integer(p.PKExpr)
	case planRowidList:
		if len(p.PKListExprs) == 0 {
			return false
		}
		for _, e := range p.PKListExprs {
			if !integer(e) {
				return false
			}
		}
		return true
	case planRangeRowid:
		for _, cond := range p.RangeConds {
			if !integer(cond.Key) {
				return false
			}
		}
		slots := p.Table.SlotCount()
		bound, ok := estimateRowidRangeSlots(p, params)
		return ok && bound <= slots*2/5
	}
	return false
}

func (ctx *evalCtx) evalFilteredTableSourceMode(tn *query.TableName, where query.Expr, markWhereApplied bool) (*relation, bool, error) {
	name := strings.ToLower(tn.Name)
	alias := name
	if tn.HasAlias && tn.Alias != "" {
		alias = strings.ToLower(tn.Alias)
	}
	if name == "dual" || len(tn.ColumnAliases) > 0 || ctx.db == nil || ctx.db.currentSchemaIsVirtual() {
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
	if len(tn.Partitions) > 0 {
		return nil, false, nil
	}
	if _, ok := ctx.db.views[name]; ok {
		return nil, false, nil
	}
	t, err := ctx.db.table(name)
	if err != nil {
		return nil, false, nil
	}
	if t.Schema != nil && t.Schema.Partition != nil {
		return nil, false, nil
	}
	s := t.Schema
	keep := ctx.colPrune[alias]
	idx := pruningIndices(s, keep)
	var plan *Plan
	activeTx := ctx.db.activeTxCount() != 0
	if !activeTx || (s.PKMode == "rowid" && ctx.outer == nil && exprOnlyBaseTable(where, s, alias)) {
		fake := &query.Select{Table: tn.Name, Star: true, Where: where}
		if p, perr := ctx.db.planSelectParams(fake, ctx.params); perr == nil {
			if (!activeTx || rowidPlanPreservesVisibility(p, ctx.params)) &&
				(ctx.mutationTables == nil || ctx.db.dmlPlanCacheReady(p, s)) {
				plan = p
			}
		}
	}
	hasPartitionPrune := false
	if ctx.partitionPrune != nil {
		_, hasPartitionPrune = ctx.partitionPrune[strings.ToLower(s.Name)]
	}
	if !hasPartitionPrune && len(keep) > 0 && len(tn.ColumnAliases) == 0 && (where == nil || !exprContainsSubquery(where)) {
		if crel, used, cerr := ctx.materializeCoveringBase(t, s, alias, keep, where); cerr != nil {
			return nil, true, cerr
		} else if used {
			if markWhereApplied {
				crel.whereApplied = true
			}
			return crel, true, nil
		}
	}
	if !hasPartitionPrune {
		if rel, used, rerr := ctx.evalBaseTableRawFilteredFast(t, s, alias, keep, idx, where, plan); rerr != nil {
			return nil, true, rerr
		} else if used {
			if markWhereApplied {
				rel.whereApplied = true
			}
			return rel, true, nil
		}
		if rel, used, rerr := ctx.evalBaseTableRawFiltered(t, s, alias, keep, idx, where, plan); rerr != nil {
			return nil, true, rerr
		} else if used {
			if markWhereApplied {
				rel.whereApplied = true
			}
			return rel, true, nil
		}
	}
	if plan == nil || plan.Kind == planFullScan {
		return nil, false, nil
	}
	rel := &relation{cols: schemaRelColumnsFor(s, alias, keep)}
	padChar := ctx.db.padCharToFullLength()
	err = ctx.db.scanPlanRowsWithRaw(plan, ctx.params, func(slot uint64, raw []byte) error {
		if err := ctx.checkBudget(); err != nil {
			return err
		}
		var vals []any
		var derr error
		if padChar {
			vals, derr = ctx.db.decodePrunedRow(s, raw, idx)
		} else {
			if ctx.db.core != nil {
				ctx.db.core.rowsDecoded.Add(1)
			}
			vals, derr = decodePrunedRow(s, raw, idx)
		}
		if derr != nil {
			return derr
		}
		rel.rows = append(rel.rows, vals)
		if ctx.wantOrigins {
			rel.origins = append(rel.origins, []rowOrigin{{Alias: alias, Table: s.Name, Slot: slot}})
		}
		return nil
	})
	if err != nil {
		return nil, true, err
	}
	for i := range rel.cols {
		rel.cols[i].Table = alias
		if rel.cols[i].OrgTable == "" {
			rel.cols[i].OrgTable = name
		}
	}
	return rel, true, nil
}

func (ctx *evalCtx) evalTableName(tn *query.TableName) (*relation, error) {
	name := strings.ToLower(tn.Name)
	alias := name
	if tn.HasAlias && tn.Alias != "" {
		alias = strings.ToLower(tn.Alias)
	}
	if name == "dual" && !tn.HasAlias {
		return &relation{cols: nil, rows: [][]any{{}}}, nil
	}
	var rel *relation
	if cte, ok := ctx.ctes[name]; ok {
		rel = cloneRelation(cte)
	} else if ctx.db != nil {
		if len(tn.Qualifiers) == 0 && ctx.db.currentSchemaIsVirtual() {
			vrel, vok, verr := ctx.db.virtualSchemaRelation(ctx.db.currentDatabase, name, alias)
			if verr != nil {
				return nil, verr
			}
			if vok {
				rel = vrel
			}
		}
		if len(tn.Qualifiers) > 0 {
			q := strings.ToLower(tn.Qualifiers[len(tn.Qualifiers)-1])
			if q == "information_schema" || q == "performance_schema" || q == "mysql_innodb_cluster_metadata" || q == "mysql" || q == "sys" {
				vrel, vok, verr := ctx.db.virtualSchemaRelation(q, name, alias)
				if verr != nil {
					return nil, verr
				}
				if vok {
					rel = vrel
				}
			}
		}
		if rel != nil {
			// virtual schema table resolved
		} else if viewRel, ok, err := ctx.db.viewRelationCtx(name, ctx); err != nil {
			return nil, err
		} else if ok {
			rel = cloneRelation(viewRel)
		} else {
			t, err := ctx.db.table(name)
			if err != nil {
				return nil, err
			}
			s := t.Schema
			if len(tn.Partitions) > 0 {
				if err := partitionValidateSelectNames(s, s.Name, tn.Partitions); err != nil {
					return nil, err
				}
			}
			var keep map[string]bool
			if len(tn.ColumnAliases) == 0 && len(tn.Partitions) == 0 {
				keep = ctx.colPrune[alias]
			}
			var pruneList []string
			hasPrune := false
			if ctx.partitionPrune != nil {
				if pl, ok := ctx.partitionPrune[strings.ToLower(s.Name)]; ok {
					hasPrune = true
					pruneList = pl
				}
			}
			idx := pruningIndices(s, keep)
			pushed := ctx.pushedFor(alias)
			scanDone := false
			if len(keep) > 0 && len(tn.Partitions) == 0 && !hasPrune && len(tn.ColumnAliases) == 0 {
				var coverWhere query.Expr
				if len(pushed) > 0 {
					coverWhere = combineConjunctExprs(pushed)
				}
				if coverWhere == nil || !exprContainsSubquery(coverWhere) {
					if crel, used, cerr := ctx.materializeCoveringBase(t, s, alias, keep, coverWhere); cerr != nil {
						return nil, cerr
					} else if used {
						if len(pushed) > 0 {
							crel.rawFiltered = true
						}
						rel = crel
						scanDone = true
					}
				}
			}
			if !scanDone && len(pushed) > 0 {
				combined := combineConjunctExprs(pushed)
				if frel, used, ferr := ctx.evalFilteredTableSource(tn, combined); ferr != nil {
					return nil, ferr
				} else if used {
					if !frel.rawFiltered {
						if err := filterRelationByPushed(ctx, frel, pushed); err != nil {
							return nil, err
						}
					}
					rel = frel
					scanDone = true
				}
			}
			if !scanDone {
				rel = &relation{cols: schemaRelColumnsFor(s, alias, keep)}
				var pushFast fastPred
				pushFastOK := false
				var matcher *rawPredMatcher
				matcherOK := false
				if len(pushed) > 0 {
					combined := combineConjunctExprs(pushed)
					if ctx.rawPredAllowed && !hasPrune && len(tn.Partitions) == 0 {
						m, ok, merr := compileRawPredMatcher(ctx.db, combined, s, alias, ctx.params)
						if merr != nil {
							return nil, merr
						}
						if ok {
							matcher, matcherOK = m, true
						}
					}
					if !matcherOK {
						fw, ok, ferr := compileFastPredicate(combined, s, ctx.params)
						if ferr != nil {
							return nil, ferr
						}
						if ok {
							pushFast, pushFastOK = fw, true
						}
					}
				}
				err = ctx.db.scanVisibleTable(t, func(slot uint64, raw []byte) error {
					if err := ctx.checkBudget(); err != nil {
						return err
					}
					if raw[0] != StatusLive {
						return nil
					}
					if matcherOK {
						pass, merr := matcher.match(raw)
						if merr != nil {
							return merr
						}
						if !pass {
							return nil
						}
					}
					vals, err := decodePrunedRow(s, raw, idx)
					if err != nil {
						return err
					}
					if hasPrune {
						matched := false
						for _, pname := range pruneList {
							if partitionRowMatches(s, vals, pname) {
								matched = true
								break
							}
						}
						if !matched {
							return nil
						}
					}
					if len(tn.Partitions) > 0 {
						matched := false
						for _, pname := range tn.Partitions {
							if partitionRowMatches(s, vals, pname) {
								matched = true
								break
							}
						}
						if !matched {
							return nil
						}
					}
					if len(pushed) > 0 && !matcherOK {
						ok, perr := ctx.evalPushConjuncts(pushed, rel, vals, raw, pushFast, pushFastOK)
						if perr != nil {
							return perr
						}
						if !ok {
							return nil
						}
					}
					rel.rows = append(rel.rows, vals)
					if ctx.wantOrigins {
						rel.origins = append(rel.origins, []rowOrigin{{Alias: alias, Table: s.Name, Slot: slot}})
					}
					return nil
				})
				if err != nil {
					return nil, err
				}
			}
		}
	} else {
		return nil, fmt.Errorf("table %q does not exist", tn.Name)
	}
	// Alias qualifier for CTE/view/table.
	for i := range rel.cols {
		rel.cols[i].Table = alias
		if rel.cols[i].OrgTable == "" {
			rel.cols[i].OrgTable = name
		}
	}
	if len(tn.ColumnAliases) > 0 {
		if len(tn.ColumnAliases) > len(rel.cols) {
			return nil, fmt.Errorf("table alias %s has too many column aliases", alias)
		}
		for i, cn := range tn.ColumnAliases {
			rel.cols[i].Name = cn
		}
	}
	if ctx.db != nil {
		ctx.db.noteRelationRows(int64(len(rel.rows)))
	}
	return rel, nil
}

func (ctx *evalCtx) evalDerived(dt *query.DerivedTable) (*relation, error) {
	alias := ""
	if dt.HasAlias {
		alias = strings.ToLower(strings.Trim(dt.Alias, "`"))
	}
	query := dt.Query
	if pushed := ctx.pushedFor(alias); len(pushed) > 0 {
		if rewritten, ok := ctx.rewriteDerivedWithPushed(dt, pushed); ok {
			query = rewritten
		}
	}
	child := ctx.childForQuery()
	if dt.Lateral {
		child.outer = ctx
	} else {
		child.outer = ctx.outer
	}
	rel, err := child.evalQuerySelect(query)
	if err != nil {
		return nil, err
	}
	for i := range rel.cols {
		rel.cols[i].Table = alias
		if rel.cols[i].OrgTable == "" {
			rel.cols[i].OrgTable = alias
		}
	}
	if len(dt.ColumnAliases) > 0 {
		if len(dt.ColumnAliases) > len(rel.cols) {
			return nil, fmt.Errorf("derived table has too many column aliases")
		}
		for i, cn := range dt.ColumnAliases {
			rel.cols[i].Name = cn
		}
	}
	return rel, nil
}

func containsLateral(te query.TableExpr) bool {
	switch x := te.(type) {
	case *query.DerivedTable:
		return x.Lateral
	case *query.JoinedTable:
		return containsLateral(x.Left) || containsLateral(x.Right)
	}
	return false
}

func (ctx *evalCtx) evalJoin(j *query.JoinedTable) (*relation, error) {
	ctx.pushJoinOnPredicates(j)
	left, err := ctx.evalTableExpr(j.Left)
	if err != nil {
		return nil, err
	}
	jt := strings.ToUpper(j.JoinType)
	isLeft := strings.Contains(jt, "LEFT")
	isRight := strings.Contains(jt, "RIGHT")
	natural := j.Natural || strings.HasPrefix(jt, "NATURAL")
	lateralRight := containsLateral(j.Right)
	var fixedRight *relation
	var rightMeta *rightTableMeta
	if !lateralRight {
		if tn, ok := j.Right.(*query.TableName); ok {
			rightMeta, err = ctx.baseTableMeta(tn)
			if err != nil {
				return nil, err
			}
			if rightMeta != nil {
				rightMeta.pushed = ctx.pushedFor(rightMeta.alias)
			}
			// For inner/left joins a selective left input that produced no rows
			// cannot yield output; skip materializing/probing the right side.
			if ctx.mutationTables != nil && rightMeta != nil && len(left.rows) == 0 &&
				!isRight && !strings.Contains(jt, "FULL") {
				cols := make([]relColumn, 0, len(left.cols)+len(rightMeta.rel.cols))
				cols = append(cols, left.cols...)
				cols = append(cols, rightMeta.rel.cols...)
				return &relation{cols: cols}, nil
			}
		}
		if rightMeta == nil {
			fixedRight, err = ctx.evalTableExpr(j.Right)
			if err != nil {
				return nil, err
			}
		}
	}
	rightColsNow := func() []relColumn {
		if fixedRight != nil {
			return fixedRight.cols
		}
		if rightMeta != nil {
			return rightMeta.rel.cols
		}
		return nil
	}

	var pairs []joinKeyPair
	if natural || len(j.Using) > 0 {
		rcCols := rightColsNow()
		var names []string
		if len(j.Using) > 0 {
			for _, n := range j.Using {
				names = append(names, strings.ToLower(n))
			}
		} else if rcCols != nil {
			seen := map[string]bool{}
			for _, lc := range left.cols {
				ln := strings.ToLower(lc.Name)
				if lc.HideWildcard || seen[ln] {
					continue
				}
				for _, rc := range rcCols {
					if strings.ToLower(rc.Name) == ln && !rc.HideWildcard {
						names = append(names, ln)
						seen[ln] = true
						break
					}
				}
			}
		}
		for _, n := range names {
			li, ri := -1, -2
			for i, lc := range left.cols {
				if strings.ToLower(lc.Name) == n {
					li = i
					break
				}
			}
			if rcCols != nil {
				for i, rc := range rcCols {
					if strings.ToLower(rc.Name) == n {
						ri = i
						break
					}
				}
			}
			if li < 0 || (rcCols != nil && ri < 0) {
				return nil, fmt.Errorf("unknown column %q in join USING", n)
			}
			pairs = append(pairs, joinKeyPair{l: li, r: ri})
		}
	}
	if j.PlanMethod == "" && rightMeta != nil && !isRight && !lateralRight {
		// Non-reordered shapes (e.g. outer joins) use the same selectivity
		// heuristic as before so index lookups remain available.
		rightRows := int64(rightMeta.t.SlotCount())
		if st, ok := ctx.db.stats[strings.ToLower(rightMeta.s.Name)]; ok && st != nil && st.RowCount > 0 {
			rightRows = int64(st.RowCount)
		}
		leftRows := int64(len(left.rows))
		if !(rightRows >= 64 || leftRows*2 <= rightRows) {
			goto afterIndexProbeDecision
		}
		// Fall through to probe attempt below.
	}
	if rightMeta != nil && !isRight && !lateralRight &&
		(j.PlanMethod == "index_nested_loop" || j.PlanMethod == "") {
		probe, perr := buildIndexJoinProbe(ctx, j, pairs, left, rightMeta)
		if perr != nil {
			return nil, perr
		}
		if probe != nil {
			if len(rightMeta.pushed) > 0 {
				probe.residual = append(probe.residual, rightMeta.pushed...)
			}
			return ctx.execIndexJoinProbe(j, probe, pairs, left, rightMeta, isLeft)
		}
	}
afterIndexProbeDecision:
	if fixedRight == nil && rightMeta != nil {
		fixedRight, err = ctx.materializeMetaBase(rightMeta)
		if err != nil {
			return nil, err
		}
	}
	indexJoinUsed := false

	makeOutCols := func(right *relation) ([]relColumn, map[int]int) {
		out := make([]relColumn, 0, len(left.cols)+len(right.cols))
		out = append(out, left.cols...)
		out = append(out, right.cols...)
		rightHidden := map[int]int{}
		if len(pairs) > 0 {
			for _, p := range pairs {
				if p.r >= 0 && p.r < len(right.cols) && p.l >= 0 && p.l < len(left.cols) {
					out[len(left.cols)+p.r].HideWildcard = true
					rightHidden[p.r] = p.l
				}
			}
		}
		return out, rightHidden
	}

	combine := func(lv []any, rv []any, rightLen int) []any {
		vals := make([]any, len(left.cols)+rightLen)
		copy(vals, lv)
		copy(vals[len(left.cols):], rv)
		if isRight && lv == nil && len(pairs) > 0 {
			for _, p := range pairs {
				if p.r >= 0 && p.r < len(rv) && p.l >= 0 && p.l < len(left.cols) {
					vals[p.l] = rv[p.r]
				}
			}
		}
		return vals
	}

	matchCond := func(env *evalCtx, lrow, rrow []any, right *relation) (bool, error) {
		if len(pairs) > 0 {
			for _, p := range pairs {
				ri := p.r
				if ri < 0 {
					// Lateral right: match USING columns by name.
					name := strings.ToLower(left.cols[p.l].Name)
					for i, c := range right.cols {
						if strings.ToLower(c.Name) == name {
							ri = i
							break
						}
					}
					if ri < 0 {
						return false, nil
					}
				}
				if p.l >= len(lrow) || ri >= len(rrow) {
					return false, nil
				}
				c, n, err := compareSQL(lrow[p.l], rrow[ri])
				if err != nil {
					return false, err
				}
				if n || c != 0 {
					return false, nil
				}
			}
			return true, nil
		}
		if j.On != nil {
			v, err := evalE(env, j.On)
			if err != nil {
				return false, err
			}
			return truthySQL(v)
		}
		return true, nil
	}

	var out *relation
	if fixedRight != nil {
		cols, _ := makeOutCols(fixedRight)
		out = &relation{cols: cols}
	}
	combineInto := func(dst []any, lv []any, rv []any, rightLen int) {
		copy(dst[:len(left.cols)], lv)
		clear(dst[len(left.cols) : len(left.cols)+rightLen])
		copy(dst[len(left.cols):], rv)
	}
	var spilledRightPath string
	spilledRightCount := 0
	if fixedRight != nil && !lateralRight && ctx.db != nil && ctx.db.queryMemoryBudget > 0 &&
		len(fixedRight.rows) > 0 && approxRelationBytes(fixedRight) > ctx.db.queryMemoryBudget {
		path, serr := ctx.db.spillRowsToFile(fixedRight.rows)
		if serr != nil {
			return nil, serr
		}
		spilledRightPath = path
		spilledRightCount = len(fixedRight.rows)
		fixedRight.rows = nil
		defer os.Remove(path)
	}
	matchedRightFixed := make([]bool, 0)
	if fixedRight != nil {
		n := len(fixedRight.rows)
		if spilledRightCount > 0 {
			n = spilledRightCount
		}
		matchedRightFixed = make([]bool, n)
	}
	var hp *joinHashPlan
	if spilledRightPath == "" && fixedRight != nil && !lateralRight {
		hp = buildJoinHashPlanFor(ctx, j, pairs, left, fixedRight)
		if hp != nil && !indexJoinUsed && ctx.db != nil && ctx.db.core != nil {
			ctx.db.core.joinHashJoins.Add(1)
		}
	}
	var scratch []any
	var scratchRC *rowCtx
	var scratchEnv *evalCtx
	ensureScratch := func() {
		if scratchRC != nil && scratch != nil {
			return
		}
		scratch = make([]any, len(out.cols))
		scratchRC = &rowCtx{rel: out, vals: scratch}
		scratchEnv = ctx.withRow(scratchRC)
	}
	var joinCandidatesExamined int64
	for li, lrow := range left.rows {
		if err := ctx.checkBudget(); err != nil {
			return nil, err
		}
		var lorig []rowOrigin
		if li < len(left.origins) {
			lorig = left.origins[li]
		}
		var right *relation
		if lateralRight {
			lctx := ctx.withRow(&rowCtx{rel: left, vals: lrow})
			right, err = lctx.evalTableExpr(j.Right)
			if err != nil {
				return nil, err
			}
			if out == nil {
				cols, _ := makeOutCols(right)
				out = &relation{cols: cols}
			} else if len(out.cols) != len(left.cols)+len(right.cols) {
				return nil, fmt.Errorf("lateral join right column count changed")
			}
		} else {
			right = fixedRight
		}
		matchedLeft := false
		processCandidate := func(ri int, rrow []any, useHash bool) error {
			joinCandidatesExamined++
			if useHash && hp != nil {
				eq, eqerr := joinKeysEqual(ctx, lrow, rrow, left, right, hp.keys)
				if eqerr != nil {
					return eqerr
				}
				if !eq {
					return nil
				}
			}
			if out == nil || scratchRC == nil {
				ensureScratch()
			}
			scratchRC.rel = out
			scratchRC.vals = scratch
			scratchRC.idx = -1
			combineInto(scratch, lrow, rrow, len(right.cols))
			if useHash {
				for _, re := range hp.residual {
					v, err := evalE(scratchEnv, re)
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
			} else {
				ok, err := matchCond(scratchEnv, lrow, rrow, right)
				if err != nil {
					return err
				}
				if !ok {
					return nil
				}
			}
			matchedLeft = true
			if fixedRight != nil && ri < len(matchedRightFixed) {
				matchedRightFixed[ri] = true
			}
			combined := make([]any, len(scratch))
			copy(combined, scratch)
			out.rows = append(out.rows, combined)
			if ctx.wantOrigins {
				orig := append([]rowOrigin(nil), lorig...)
				if ri < len(right.origins) {
					orig = append(orig, right.origins[ri]...)
				}
				out.origins = append(out.origins, orig)
			}
			return nil
		}
		if spilledRightPath != "" {
			if err := ctx.db.iterateSpilledRows(spilledRightPath, func(ri int, rrow []any) error {
				if len(pairs) > 0 {
					for _, p := range pairs {
						if p.l >= len(lrow) || p.r >= len(rrow) {
							return nil
						}
						cmp, n, cerr := compareSQL(lrow[p.l], rrow[p.r])
						if cerr != nil {
							return cerr
						}
						if n || cmp != 0 {
							return nil
						}
					}
				}
				return processCandidate(ri, rrow, false)
			}); err != nil {
				return nil, err
			}
		} else if hp != nil && !lateralRight {
			keyVals := make([]any, len(hp.keys))
			var keyRC *rowCtx
			var keyEnv *evalCtx
			if joinPlanHasExprKeys(hp.keys) {
				keyRC = &rowCtx{rel: left, vals: nil, idx: -1}
				keyEnv = ctx.withRow(keyRC)
			}
			null := false
			for k, kp := range hp.keys {
				var v any
				if keyEnv != nil {
					var err error
					v, err = kp.evalLeft(keyEnv, left, lrow, keyRC)
					if err != nil {
						return nil, err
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
				if key, ok := joinHashKey(keyVals); ok {
					if hp.mayMatch(key, keyVals) {
						for _, ri := range hp.rightMap[key] {
							if ri >= len(right.rows) {
								continue
							}
							if err := processCandidate(ri, right.rows[ri], true); err != nil {
								return nil, err
							}
						}
					}
				}
			}
		} else {
			for ri, rrow := range right.rows {
				if err := processCandidate(ri, rrow, false); err != nil {
					return nil, err
				}
			}
		}
		if !matchedLeft && isLeft && !isRight {
			rvals := make([]any, len(right.cols))
			out.rows = append(out.rows, combine(lrow, rvals, len(right.cols)))
			if ctx.wantOrigins {
				out.origins = append(out.origins, append([]rowOrigin(nil), lorig...))
			}
		}
	}
	if ctx.db != nil && ctx.db.core != nil && joinCandidatesExamined > 0 {
		ctx.db.core.joinCandidates.Add(joinCandidatesExamined)
	}
	if fixedRight != nil && isRight {
		emitUnmatched := func(ri int, rrow []any) {
			out.rows = append(out.rows, combine(nil, rrow, len(fixedRight.cols)))
			if ctx.wantOrigins {
				var orig []rowOrigin
				if ri < len(fixedRight.origins) {
					orig = append(orig, fixedRight.origins[ri]...)
				}
				out.origins = append(out.origins, orig)
			}
		}
		if spilledRightPath != "" {
			if err := ctx.db.iterateSpilledRows(spilledRightPath, func(ri int, rrow []any) error {
				if ri < len(matchedRightFixed) && matchedRightFixed[ri] {
					return nil
				}
				emitUnmatched(ri, rrow)
				return nil
			}); err != nil {
				return nil, err
			}
		} else {
			for ri, rrow := range fixedRight.rows {
				if ri < len(matchedRightFixed) && matchedRightFixed[ri] {
					continue
				}
				emitUnmatched(ri, rrow)
			}
		}
	}
	if out == nil {
		out = &relation{cols: append([]relColumn(nil), left.cols...)}
	}
	method := "nested_loop"
	if hp != nil && !lateralRight {
		method = "hash_join"
	} else if indexJoinUsed {
		method = "index_nested_loop"
	}
	ctx.db.noteJoinMethod(method, int64(len(out.rows)))
	return out, nil
}

// ---- aggregates ----

func (ctx *evalCtx) evalAggregate(fc *query.FuncCall) (any, error) {
	name := strings.ToUpper(fc.Name)
	if name == "ANY_VALUE" {
		if len(fc.Args) != 1 {
			return nil, fmt.Errorf("ANY_VALUE requires 1 argument")
		}
		child := *ctx
		if len(ctx.group) > 0 {
			child.row = ctx.group[0]
		}
		child.group = nil
		child.grouped = false
		return evalE(&child, fc.Args[0])
	}
	if !ctx.grouped {
		return nil, fmt.Errorf("aggregate %s used outside aggregate context", name)
	}
	evalForRow := func(r *rowCtx, e query.Expr) (any, error) {
		cp := *ctx
		cp.row = r
		cp.group = nil
		cp.grouped = false
		cp.windowResults = nil
		cp.aliases = nil
		return evalE(&cp, e)
	}
	argColls := make([]string, len(fc.Args))
	argTypes := make([]ColumnType, len(fc.Args))
	for i, a := range fc.Args {
		if c, err := ctx.collationFor(a); err == nil {
			argColls[i] = c
		}
		if t, ok := exprColumnType(ctx, a); ok {
			argTypes[i] = t
		}
	}
	switch name {
	case "COUNT":
		if fc.Star {
			return int64(len(ctx.group)), nil
		}
		if len(fc.Args) == 0 {
			return int64(0), nil
		}
		seen := map[string]bool{}
		var cnt int64
		for _, r := range ctx.group {
			if fc.Distinct {
				vals := make([]any, 0, len(fc.Args))
				hasNull := false
				for _, a := range fc.Args {
					v, err := evalForRow(r, a)
					if err != nil {
						return nil, err
					}
					if v == nil {
						hasNull = true
					}
					vals = append(vals, v)
				}
				if hasNull {
					continue
				}
				k := valuesEqualKeyCollated(vals, argColls)
				if seen[k] {
					continue
				}
				seen[k] = true
				cnt++
				continue
			}
			allNonNull := true
			for _, a := range fc.Args {
				v, err := evalForRow(r, a)
				if err != nil {
					return nil, err
				}
				if v == nil {
					allNonNull = false
					break
				}
			}
			if allNonNull {
				cnt++
			}
		}
		return cnt, nil
	case "SUM", "AVG":
		if len(fc.Args) != 1 {
			return nil, fmt.Errorf("%s requires 1 argument", name)
		}
		var sumF float64
		var sumI int64
		var sumDec Decimal
		hasDec := false
		hasApprox := false
		allInt := true
		allDecimalable := true
		count := int64(0)
		seen := map[string]bool{}
		addDec := func(d Decimal) {
			if nd, ok := decimalBinaryOp(sumDec, d, "+"); ok {
				sumDec = nd
			} else {
				allDecimalable = false
			}
		}
		for _, r := range ctx.group {
			v, err := evalForRow(r, fc.Args[0])
			if err != nil {
				return nil, err
			}
			if v == nil {
				continue
			}
			if fc.Distinct {
				k := valuesEqualKeyCollated([]any{v}, argColls)
				if seen[k] {
					continue
				}
				seen[k] = true
			}
			if isEnumOrSetType(argTypes[0]) {
				if nv, ok := enumNumericValue(argTypes[0], v); ok {
					v = nv
				}
			}
			if d, isDec := ctx.decimalOperandTyped(fc.Args[0], v); isDec {
				hasDec = true
				allInt = false
				sumF += d.Float64()
				addDec(d)
				count++
				continue
			}
			f, ok := floatSQL(v)
			if !ok {
				continue
			}
			if isApproxFloatValue(v) && ctx.operandIsApprox(fc.Args[0], v) {
				hasApprox = true
				allInt = false
				allDecimalable = false
				sumF += f
				count++
				continue
			}
			sumF += f
			if i, ok := intSQL(v); ok && isIntValue(v) {
				sumI += i
				if d, ok2 := decimalFromAny(v); ok2 {
					addDec(d)
				} else {
					allDecimalable = false
				}
			} else {
				allInt = false
				if d, ok2 := ctx.decimalOperand(fc.Args[0], v); ok2 {
					addDec(d)
				} else {
					allDecimalable = false
				}
			}
			count++
		}
		if count == 0 {
			return nil, nil
		}
		if name == "AVG" {
			if hasApprox || !allDecimalable || (!hasDec && !allInt) {
				return sumF / float64(count), nil
			}
			inc := 4
			if ctx != nil && ctx.db != nil {
				inc = ctx.db.divPrecisionIncrement()
			}
			den := Decimal{Scaled: count, Scale: 0, Precision: 20}
			if res, ok := decimalDivision(sumDec, den, inc); ok {
				return res, nil
			}
			return sumF / float64(count), nil
		}
		if hasDec && allDecimalable {
			return sumDec, nil
		}
		if hasApprox {
			return sumF, nil
		}
		if allInt {
			return sumI, nil
		}
		return sumF, nil
	case "MIN", "MAX":
		if len(fc.Args) != 1 {
			return nil, fmt.Errorf("%s requires 1 argument", name)
		}
		var best any
		have := false
		for _, r := range ctx.group {
			v, err := evalForRow(r, fc.Args[0])
			if err != nil {
				return nil, err
			}
			if v == nil {
				continue
			}
			if !have {
				best = v
				have = true
				continue
			}
			c, n, err := compareSQLWithCollation(v, best, argColls[0])
			if err != nil {
				return nil, err
			}
			if !n && ((name == "MIN" && c < 0) || (name == "MAX" && c > 0)) {
				best = v
			}
		}
		if !have {
			return nil, nil
		}
		return best, nil
	case "GROUP_CONCAT":
		sep := fc.Separator
		if sep == "" {
			sep = ","
		}
		type item struct {
			s    string
			keys []any
		}
		var items []item
		seen := map[string]bool{}
		for _, r := range ctx.group {
			parts := make([]string, 0, len(fc.Args))
			allNull := true
			valsForDistinct := make([]any, 0, len(fc.Args))
			for _, a := range fc.Args {
				v, err := evalForRow(r, a)
				if err != nil {
					return nil, err
				}
				if v == nil {
					parts = append(parts, "")
					continue
				}
				allNull = false
				parts = append(parts, stringSQL(v))
				valsForDistinct = append(valsForDistinct, v)
			}
			if allNull {
				continue
			}
			if fc.Distinct {
				k := valuesEqualKeyCollated(valsForDistinct, argColls)
				if seen[k] {
					continue
				}
				seen[k] = true
			}
			var keys []any
			if len(fc.OrderBy) > 0 {
				keys = make([]any, len(fc.OrderBy))
				for i, o := range fc.OrderBy {
					e := o.Expr
					if e == nil {
						e = &query.ColumnRef{Name: o.Column}
					}
					v, err := evalForRow(r, e)
					if err != nil {
						return nil, err
					}
					keys[i] = v
				}
			}
			items = append(items, item{s: strings.Join(parts, ""), keys: keys})
		}
		if len(items) == 0 {
			return nil, nil
		}
		if len(fc.OrderBy) > 0 {
			sort.SliceStable(items, func(i, j int) bool {
				for k, o := range fc.OrderBy {
					cmp, n, err := compareSQL(items[i].keys[k], items[j].keys[k])
					if err != nil {
						return false
					}
					if n {
						if items[i].keys[k] == nil && items[j].keys[k] == nil {
							continue
						}
						if items[i].keys[k] == nil {
							return !o.Desc
						}
						return o.Desc
					}
					if cmp != 0 {
						if o.Desc {
							return cmp > 0
						}
						return cmp < 0
					}
				}
				return false
			})
		}
		if fc.Limit != nil {
			lv, err := evalE(ctx, fc.Limit)
			if err == nil {
				if n, ok := intSQL(lv); ok && n >= 0 && int(n) < len(items) {
					items = items[:n]
				}
			}
		}
		strs := make([]string, len(items))
		for i, it := range items {
			strs[i] = it.s
		}
		return strings.Join(strs, sep), nil
	case "STD", "STDDEV", "STDDEV_POP", "STDDEV_SAMP", "VARIANCE", "VAR_POP", "VAR_SAMP":
		if len(fc.Args) != 1 {
			return nil, fmt.Errorf("%s requires 1 argument", name)
		}
		var sum, sumSq float64
		var n int64
		for _, r := range ctx.group {
			v, err := evalForRow(r, fc.Args[0])
			if err != nil {
				return nil, err
			}
			if v == nil {
				continue
			}
			f, ok := floatSQL(v)
			if !ok {
				continue
			}
			sum += f
			sumSq += f * f
			n++
		}
		if n == 0 {
			return nil, nil
		}
		if n == 1 && (name == "STDDEV_SAMP" || name == "VAR_SAMP") {
			return nil, nil
		}
		mean := sum / float64(n)
		variance := sumSq/float64(n) - mean*mean
		if name == "STDDEV_SAMP" || name == "VAR_SAMP" {
			variance = (sumSq - float64(n)*mean*mean) / float64(n-1)
		}
		if variance < 0 && variance > -1e-9 {
			variance = 0
		}
		if strings.HasPrefix(name, "STD") {
			return sqrtFloat(variance), nil
		}
		return variance, nil
	case "BIT_AND", "BIT_OR", "BIT_XOR":
		var acc uint64
		switch name {
		case "BIT_AND":
			acc = ^uint64(0)
		}
		seen := map[string]bool{}
		cnt := 0
		for _, r := range ctx.group {
			if len(fc.Args) != 1 {
				return nil, fmt.Errorf("%s requires 1 argument", name)
			}
			v, err := evalForRow(r, fc.Args[0])
			if err != nil {
				return nil, err
			}
			if v == nil {
				continue
			}
			if fc.Distinct {
				k := valuesEqualKeyCollated([]any{v}, argColls)
				if seen[k] {
					continue
				}
				seen[k] = true
			}
			n, _ := intSQL(v)
			u := uint64(n)
			switch name {
			case "BIT_AND":
				acc &= u
			case "BIT_OR":
				acc |= u
			case "BIT_XOR":
				acc ^= u
			}
			cnt++
		}
		if cnt == 0 && name != "BIT_AND" {
			return uint64(0), nil
		}
		if name == "BIT_AND" && cnt == 0 {
			return uint64(^uint64(0)), nil
		}
		return int64(acc), nil
	case "JSON_ARRAYAGG":
		if len(fc.Args) != 1 {
			return nil, fmt.Errorf("JSON_ARRAYAGG requires 1 argument")
		}
		var arr []any
		for _, r := range ctx.group {
			v, err := evalForRow(r, fc.Args[0])
			if err != nil {
				return nil, err
			}
			arr = append(arr, jsonArgValue(ctx, fc, 0, v))
		}
		return jsonMarshalMySQL(arr), nil
	case "JSON_OBJECTAGG":
		if len(fc.Args) != 2 {
			return nil, fmt.Errorf("JSON_OBJECTAGG requires 2 arguments")
		}
		obj := map[string]any{}
		for _, r := range ctx.group {
			k, err := evalForRow(r, fc.Args[0])
			if err != nil {
				return nil, err
			}
			if k == nil {
				return nil, &mysqlDiagnosticError{code: 3158, state: "22032", message: "JSON documents may not contain NULL member names."}
			}
			v, err := evalForRow(r, fc.Args[1])
			if err != nil {
				return nil, err
			}
			obj[stringSQL(k)] = jsonArgValue(ctx, fc, 1, v)
		}
		return jsonMarshalMySQL(obj), nil
	}
	return nil, fmt.Errorf("unsupported aggregate %s", name)
}

func sqrtFloat(f float64) float64 {
	if f <= 0 {
		return 0
	}
	x := f
	for i := 0; i < 40; i++ {
		x = 0.5 * (x + f/x)
	}
	return x
}

// ---- set operations & ORDER/LIMIT for combined output ----

func (ctx *evalCtx) combineUnions(sel *query.Select, base *relation) (*relation, error) {
	cur := cloneRelation(base)
	for _, part := range sel.Unions {
		next, err := ctx.childForQuery().evalQuerySelect(part.Select)
		if err != nil {
			return nil, err
		}
		if len(next.cols) != len(cur.cols) {
			return nil, fmt.Errorf("set operation column count mismatch: %d vs %d", len(cur.cols), len(next.cols))
		}
		op := strings.ToUpper(part.Op)
		switch op {
		case "UNION":
			if part.All {
				cur.rows = append(cur.rows, next.rows...)
			} else {
				seen := map[string]bool{}
				out := make([][]any, 0, len(cur.rows)+len(next.rows))
				for _, row := range append(append([][]any{}, cur.rows...), next.rows...) {
					k := valuesEqualKey(row)
					if seen[k] {
						continue
					}
					seen[k] = true
					out = append(out, row)
				}
				cur.rows = out
			}
		case "INTERSECT":
			counts := map[string]int{}
			for _, row := range next.rows {
				counts[valuesEqualKey(row)]++
			}
			var out [][]any
			seen := map[string]int{}
			for _, row := range cur.rows {
				k := valuesEqualKey(row)
				if counts[k] <= 0 {
					continue
				}
				if !part.All {
					if seen[k] > 0 {
						continue
					}
					seen[k] = 1
					out = append(out, row)
				} else {
					if seen[k] < counts[k] {
						seen[k]++
						out = append(out, row)
					}
				}
			}
			cur.rows = out
		case "EXCEPT":
			counts := map[string]int{}
			for _, row := range next.rows {
				counts[valuesEqualKey(row)]++
			}
			var out [][]any
			seen := map[string]bool{}
			for _, row := range cur.rows {
				k := valuesEqualKey(row)
				if counts[k] > 0 {
					if part.All {
						counts[k]--
					}
					continue
				}
				if !part.All {
					if seen[k] {
						continue
					}
					seen[k] = true
				}
				out = append(out, row)
			}
			cur.rows = out
		default:
			return nil, fmt.Errorf("unsupported set operation %s", part.Op)
		}
	}
	return cur, nil
}

func (ctx *evalCtx) applyOutputTail(sel *query.Select, rel *relation) (*relation, error) {
	if len(sel.OrderBy) == 0 && sel.LimitExpr == nil && sel.Limit == nil && sel.OffsetExpr == nil && sel.Offset == nil {
		return rel, nil
	}
	// Wrap a synthetic table whose columns are the output columns. Rows are
	// shared with the caller; only the row order and slice header change.
	outRel := &relation{cols: make([]relColumn, len(rel.cols)), rows: rel.rows}
	for i, c := range rel.cols {
		outRel.cols[i] = relColumn{Name: c.Name, HasType: c.HasType, Type: c.Type, Collation: c.Collation, Unsigned: c.Unsigned}
	}
	var env0 *evalCtx
	if len(outRel.rows) > 0 {
		rc := &rowCtx{rel: outRel, vals: outRel.rows[0]}
		env0 = ctx.withRow(rc)
		env0.aliases = make(map[string]any, len(outRel.cols))
		for j, c := range outRel.cols {
			env0.aliases[strings.ToLower(c.Name)] = outRel.rows[0][j]
		}
	}
	offset, limit, err := ctx.evalLimitOffset(sel, []*evalCtx{env0})
	if err != nil {
		return nil, err
	}
	if len(sel.OrderBy) > 0 {
		// Decorate once per row: sort keys are computed a single time instead
		// of being re-evaluated on every O(N log N) comparison.
		orderExprs := make([]query.Expr, len(sel.OrderBy))
		for k, o := range sel.OrderBy {
			e := o.Expr
			if e == nil {
				e = &query.ColumnRef{Name: o.Column}
			}
			orderExprs[k] = e
		}
		rc := &rowCtx{rel: outRel}
		env := ctx.withRow(rc)
		env.aliases = make(map[string]any, len(outRel.cols))
		jsonKeys := make([]bool, len(orderExprs))
		if len(outRel.rows) > 0 {
			for k, e := range orderExprs {
				jsonKeys[k] = env.exprIsJSON(e)
			}
		}
		entries := make([]topKEntry, len(outRel.rows))
		keyErrs := make([]bool, len(outRel.rows))
		anyKeyErr := false
		for i, row := range outRel.rows {
			rc.vals = row
			for j, c := range outRel.cols {
				env.aliases[strings.ToLower(c.Name)] = row[j]
			}
			keys := make([]any, len(orderExprs))
			for k, e := range orderExprs {
				v, eerr := evalE(env, e)
				if eerr != nil {
					keyErrs[i] = true
					anyKeyErr = true
					break
				}
				keys[k] = v
			}
			entries[i] = topKEntry{vals: row, keys: keys, seq: int64(i), jsons: jsonKeys}
		}
		useHeap := !anyKeyErr && limit >= 0 && offset >= 0 && offset <= 100000 && limit <= 100000 && offset+limit <= 100000
		if useHeap {
			h := &topKHeap{orderBy: sel.OrderBy, limit: int(offset + limit)}
			for _, e := range entries {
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
			newRows := make([][]any, 0, end-start)
			for _, e := range sorted[start:end] {
				newRows = append(newRows, e.vals)
			}
			outRel.rows = newRows
		} else {
			sort.SliceStable(entries, func(i, j int) bool {
				if keyErrs[i] || keyErrs[j] {
					return false
				}
				for k, o := range sel.OrderBy {
					vi, vj := entries[i].keys[k], entries[j].keys[k]
					var cmp int
					var hasNull bool
					if jsonKeys[k] {
						if vi == nil || vj == nil {
							hasNull = true
						} else {
							cmp = jsonCompareSQLValues(vi, vj, true, true)
						}
					} else {
						var err error
						cmp, hasNull, err = compareSQL(vi, vj)
						if err != nil {
							return false
						}
					}
					if hasNull {
						if vi == nil && vj == nil {
							continue
						}
						return vi == nil
					}
					if cmp != 0 {
						if o.Desc {
							return cmp > 0
						}
						return cmp < 0
					}
				}
				return false
			})
			newRows := make([][]any, len(entries))
			for i, e := range entries {
				newRows[i] = e.vals
			}
			outRel.rows = newRows
		}
	}
	if offset > 0 {
		if offset >= int64(len(outRel.rows)) {
			outRel.rows = nil
		} else {
			outRel.rows = outRel.rows[offset:]
		}
	}
	if limit >= 0 && limit < int64(len(outRel.rows)) {
		outRel.rows = outRel.rows[:limit]
	}
	return outRel, nil
}
