package mkddb

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"

	"world.local/playground/internal/mkddb/query"
)

type planKind int

const (
	planFullScan planKind = iota
	planPointRowid
	planPointIndex
	planRangeRowid
	planRowidList
	planSecondaryIndex
	planCompositeIndex
	planFulltext
	planSpatial
)

// Plan is the execution plan for a SELECT.
type Plan struct {
	Kind                 planKind
	Table                *Table
	Schema               *Schema
	Select               *query.Select
	Where                query.Expr
	Columns              []string
	OrderBy              []query.OrderItem
	Limit                *int64
	Offset               *int64
	PKExpr               query.Expr // key expression for point/range lookups
	IndexCol             *Column
	IndexCols            []*Column
	CompositeGroup       []string
	CompositeInExprs     []query.Expr // IN-list probes on the leading composite key column
	CompositeInTailConds []indexCond
	IndexKeySpec         *indexKeySpec // functional/prefix index key spec
	IndexConds           []indexCond
	RangeConds           []rangeCond
	PKListExprs          []query.Expr
	EstimatedRows        uint64
	StatsUsed            bool
	Covering             bool
	IndexOrder           bool
	ReverseIndexScan     bool

	// FULLTEXT inverted-index scan.
	FTCol      *Column
	FTExpr     query.Expr
	FTModifier string

	// SPATIAL bounding-box index scan.
	SpatialCol      *Column
	SpatialKind     string // within, contains, intersects, distance
	SpatialGeom     query.Expr
	SpatialDistExpr query.Expr
	SpatialDistOp   string
}

type rangeCond struct {
	Op  string // >=, >, <=, <, =
	Key query.Expr
}

// planSelect validates and plans a SELECT statement without bind parameters
// (used by tests and EXPLAIN without parameter context).
func (db *DB) planSelect(sel *query.Select) (*Plan, error) {
	return db.planSelectParams(sel, nil)
}

// planSelectParams plans a SELECT using bind parameters to evaluate constant
// condition keys for MCV/histogram selectivity estimates.
func (db *DB) planSelectParamsRaw(sel *query.Select, params []any) (*Plan, error) {
	if sel.Unsupported != "" {
		return nil, fmt.Errorf("unsupported in v0 executor: %s", sel.Unsupported)
	}
	t, err := db.table(sel.Table)
	if err != nil {
		return nil, err
	}
	s := t.Schema
	if sel.Where != nil {
		if err := validateExprColumns(sel.Where, s); err != nil {
			return nil, err
		}
	}
	if sel.CountStar && sel.Star {
		return nil, fmt.Errorf("invalid SELECT projection")
	}
	if !sel.Star {
		for _, c := range sel.Columns {
			if s.ColumnIndex(c) < 0 {
				return nil, fmt.Errorf("unknown column %q in table %s", c, s.Name)
			}
		}
	}
	for _, o := range sel.OrderBy {
		if s.ColumnIndex(o.Column) < 0 {
			return nil, fmt.Errorf("unknown ORDER BY column %q in table %s", o.Column, s.Name)
		}
		if sel.CountStar {
			return nil, fmt.Errorf("ORDER BY with COUNT(*) is unsupported in v0")
		}
	}
	p := &Plan{
		Kind:    planFullScan,
		Table:   t,
		Schema:  s,
		Select:  sel,
		Where:   sel.Where,
		OrderBy: sel.OrderBy,
		Limit:   sel.Limit,
		Offset:  sel.Offset,
	}
	if sel.Star {
		p.Columns = make([]string, len(s.Columns))
		for i, c := range s.Columns {
			p.Columns[i] = c.Name
		}
	} else if !sel.CountStar {
		p.Columns = append([]string(nil), sel.Columns...)
	} else {
		p.Columns = []string{"COUNT(*)"}
	}

	conjuncts := flattenAnd(sel.Where)
	if len(conjuncts) > 0 {
		// 0a. FULLTEXT inverted-index scan for MATCH(...) AGAINST(...).
		for _, conj := range conjuncts {
			if m, ok := extractMatchExpr(conj); ok && m.Against != nil && exprPlanConst(m.Against) {
				for _, idx := range s.Indexes {
					if !idx.Fulltext || len(idx.Columns) == 0 {
						continue
					}
					col := s.ColumnByName(idx.Columns[0])
					if col == nil || !matchExprIncludesColumn(m, col) {
						continue
					}
					p.Kind = planFulltext
					p.IndexCol = col
					p.IndexCols = []*Column{col}
					p.FTCol = col
					p.FTExpr = m.Against
					p.FTModifier = m.Modifier
					return p, nil
				}
			}
		}
		// 0b. SPATIAL bounding-box index scan for spatial predicates.
		for _, conj := range conjuncts {
			if info, ok := matchSpatialConjunct(conj, s); ok {
				p.Kind = planSpatial
				p.IndexCol = info.col
				p.IndexCols = []*Column{info.col}
				p.SpatialCol = info.col
				p.SpatialKind = info.kind
				p.SpatialGeom = info.geom
				p.SpatialDistExpr = info.distExpr
				p.SpatialDistOp = info.distOp
				return p, nil
			}
		}
		// 1. Point lookup on integer PK/rowid alias.
		if s.PKMode == "rowid" && s.PrimaryKey != "" {
			for _, c := range conjuncts {
				if ok, op, key := matchColumnOp(c, s, s.PrimaryKey); ok && op == "=" {
					p.Kind = planPointRowid
					p.PKExpr = key
					return p, nil
				}
			}
		}
		// 1b. Rowid PK IN (literal list) -> direct slot set.
		if s.PKMode == "rowid" && s.PrimaryKey != "" {
			for _, c := range conjuncts {
				in, ok := c.(*query.InExpr)
				if !ok || in.Not || in.Query != nil || len(in.List) == 0 {
					continue
				}
				ref, ok := in.X.(*query.ColumnRef)
				if !ok || !strings.EqualFold(ref.Name, s.PrimaryKey) {
					continue
				}
				allConst := true
				for _, item := range in.List {
					if !isConstExpr(item) {
						allConst = false
						break
					}
				}
				if allConst {
					p.Kind = planRowidList
					p.PKListExprs = append([]query.Expr(nil), in.List...)
					if orderByLeadingRowidPK(sel.OrderBy, s) {
						p.IndexOrder = true
					}
					return p, nil
				}
			}
		}
		// 2. Point lookup on a non-rowid unique/PK hash index.
		idxMap := db.indexesForTable(s.Name)
		for _, col := range indexedColumns(s) {
			if _, has := idxMap[col.Name]; !has {
				continue
			}
			for _, c := range conjuncts {
				if ok, op, key := matchColumnOp(c, s, col.Name); ok && op == "=" {
					p.Kind = planPointIndex
					p.IndexCol = col
					p.PKExpr = key
					return p, nil
				}
			}
		}
		// 3. Range scan on integer PK/rowid alias.
		if s.PKMode == "rowid" && s.PrimaryKey != "" {
			var conds []rangeCond
			for _, c := range conjuncts {
				if b, ok := c.(*query.BetweenExpr); ok && !b.Not {
					if ref, ok := b.X.(*query.ColumnRef); ok && strings.EqualFold(ref.Name, s.PrimaryKey) && isConstExpr(b.Low) && isConstExpr(b.High) {
						conds = append(conds, rangeCond{Op: ">=", Key: b.Low}, rangeCond{Op: "<=", Key: b.High})
					}
				}
				if ok, op, key := matchColumnOp(c, s, s.PrimaryKey); ok {
					if op == "=" || op == ">" || op == ">=" || op == "<" || op == "<=" {
						conds = append(conds, rangeCond{Op: op, Key: key})
					}
				}
			}
			if len(conds) > 0 {
				p.Kind = planRangeRowid
				p.RangeConds = conds
				if orderByLeadingRowidPK(sel.OrderBy, s) {
					p.IndexOrder = true
				}
				return p, nil
			}
		}
		// 3b. Bounded primary-key order scan for rowid-PK tables:
		// WHERE ... ORDER BY <pk> [ASC] LIMIT N. Slot order equals primary-key
		// order for rowid tables, so streaming allocated slots and stopping
		// after N matches gives a bounded access path even without ANALYZE
		// statistics and avoids an unbounded secondary-index scan + sort.
		if sel.PreferPKOrderLimit && sel.Limit != nil && orderByLeadingRowidPK(sel.OrderBy, s) {
			p.Kind = planFullScan
			p.IndexOrder = true
			return p, nil
		}
		// 4. Ordered lazy secondary indexes (single-column and composite),
		// plus leading-prefix composite PRIMARY KEY / UNIQUE ordered indexes.
		stats := db.stats[s.Name]
		type idxCandidate struct {
			cols    []*Column
			spec    *indexKeySpec
			conds   []indexCond
			inExprs []query.Expr
			inTail  []indexCond
			est     uint64
			kind    planKind
			group   []string
		}
		var best *idxCandidate
		hints := tableIndexHints(sel)
		for _, group := range compositeUniqueGroups(s) {
			cols := compositeGroupColumns(s, group)
			if len(cols) != len(group) {
				continue
			}
			conds := matchSecondaryIndexConds(conjuncts, s, cols)
			var inExprs []query.Expr
			var inTail []indexCond
			if len(conds) == 0 {
				if xs, ok := matchLeadingInExpr(conjuncts, cols[0].Name); ok {
					inExprs = xs
					inTail = matchCompositeTailEqConds(conjuncts, s, cols)
				} else {
					continue
				}
			}
			if stats == nil {
				p.Kind = planCompositeIndex
				p.IndexCol = cols[0]
				p.IndexCols = cols
				p.CompositeGroup = append([]string(nil), group...)
				p.IndexConds = conds
				p.CompositeInExprs = inExprs
				p.CompositeInTailConds = inTail
				db.finishSecondaryPlan(p, sel)
				return p, nil
			}
			var est uint64
			if len(conds) > 0 {
				est = estimateIndexRowsParams(stats, cols, conds, params)
			} else {
				est = estimateInListRows(stats, cols[0].Name, len(inExprs))
			}
			if best == nil || est < best.est {
				best = &idxCandidate{cols: cols, conds: conds, inExprs: inExprs, inTail: inTail, est: est, kind: planCompositeIndex, group: append([]string(nil), group...)}
			}
		}
		for _, cols := range secondaryIndexes(s) {
			if !indexAllowedByHints(s, cols, hints) {
				continue
			}
			conds := matchSecondaryIndexConds(conjuncts, s, cols)
			if len(conds) == 0 {
				continue
			}
			if stats == nil {
				// Legacy behavior without ANALYZE statistics: first matching
				// metadata index wins.
				p.Kind = planSecondaryIndex
				p.IndexCol = cols[0]
				p.IndexCols = cols
				p.IndexConds = conds
				db.finishSecondaryPlan(p, sel)
				return p, nil
			}
			est := estimateIndexRowsParams(stats, cols, conds, params)
			if best == nil || est < best.est {
				best = &idxCandidate{cols: cols, conds: conds, est: est, kind: planSecondaryIndex}
			}
		}
		for _, idx := range s.Indexes {
			if idx.Fulltext || idx.Spatial || !indexHasSpecialParts(idx) {
				continue
			}
			spec, ok := indexKeySpecForMeta(s, idx)
			if !ok || !spec.special {
				continue
			}
			conds := matchSpecialIndexConds(conjuncts, s, &spec)
			if len(conds) == 0 {
				continue
			}
			if stats == nil {
				p.Kind = planSecondaryIndex
				p.IndexKeySpec = &spec
				p.IndexConds = conds
				db.finishSecondaryPlan(p, sel)
				return p, nil
			}
			est := estimateSpecialIndexRows(stats, &spec, conds, params)
			if best == nil || est < best.est {
				best = &idxCandidate{spec: &spec, conds: conds, est: est, kind: planSecondaryIndex}
			}
		}
		if best != nil {
			rowCount := stats.RowCount
			threshold := rowCount * 2 / 5
			if threshold < 1 && rowCount > 0 {
				threshold = 1
			}
			if best.est <= threshold || rowCount == 0 {
				if best.kind == planCompositeIndex {
					p.Kind = planCompositeIndex
					p.IndexCol = best.cols[0]
					p.IndexCols = best.cols
					p.CompositeGroup = best.group
					p.CompositeInExprs = best.inExprs
					p.CompositeInTailConds = best.inTail
				} else {
					p.Kind = planSecondaryIndex
					if best.spec != nil {
						p.IndexKeySpec = best.spec
					} else {
						p.IndexCol = best.cols[0]
						p.IndexCols = best.cols
					}
				}
				p.IndexConds = best.conds
				p.EstimatedRows = best.est
				p.StatsUsed = true
				db.finishSecondaryPlan(p, sel)
				return p, nil
			}
			// Estimated index access reads too much of the table: keep the full
			// scan plan but expose the cost decision in EXPLAIN.
			p.EstimatedRows = rowCount
			p.StatsUsed = true
		}
	}
	// Index-based ORDER BY: when no condition index was selected, use a
	// secondary index whose leading columns match ORDER BY to avoid a sort (and
	// to stream top-N ordered rows directly).
	if len(sel.OrderBy) > 0 {
		hints := tableIndexHints(sel)
		for _, group := range compositeUniqueGroups(s) {
			cols := compositeGroupColumns(s, group)
			if len(cols) != len(group) {
				continue
			}
			if ok, rev := indexOrderMatch(cols, sel.OrderBy); ok {
				p.Kind = planCompositeIndex
				p.IndexCol = cols[0]
				p.IndexCols = cols
				p.CompositeGroup = append([]string(nil), group...)
				p.IndexConds = nil
				p.IndexOrder = true
				p.ReverseIndexScan = rev
				return p, nil
			}
		}
		for _, cols := range secondaryIndexes(s) {
			if !indexAllowedByHints(s, cols, hints) {
				continue
			}
			if ok, rev := indexOrderMatch(cols, sel.OrderBy); ok {
				p.Kind = planSecondaryIndex
				p.IndexCol = cols[0]
				p.IndexCols = cols
				p.IndexConds = nil
				p.IndexOrder = true
				p.ReverseIndexScan = rev
				db.setCoveringPlan(p, sel)
				return p, nil
			}
		}
	}
	if p.Kind == planFullScan && orderByLeadingRowidPK(sel.OrderBy, s) {
		// A forward full slot scan on a rowid-PK table already yields rows in
		// primary-key order; let streaming consumers skip the sort.
		p.IndexOrder = true
	}
	return p, nil
}

// orderItemColumnName extracts the bare column name from an ORDER BY item,
// handling both legacy Column and parsed ColumnRef forms (optionally qualified).
func orderItemColumnName(o query.OrderItem) string {
	name := o.Column
	if name == "" {
		if ref, ok := o.Expr.(*query.ColumnRef); ok {
			name = ref.Name
		}
	}
	name = strings.TrimSpace(name)
	if dot := strings.LastIndexByte(name, '.'); dot >= 0 {
		name = name[dot+1:]
	}
	name = strings.Trim(name, "`")
	return name
}

// orderByLeadingRowidPK reports whether the leading ORDER BY key is the rowid
// primary key in ascending order. Because rowid IDs are unique and slot order
// equals ID order, a forward slot scan already returns rows in this order.
func orderByLeadingRowidPK(orderBy []query.OrderItem, s *Schema) bool {
	if s == nil || s.PKMode != "rowid" || s.PrimaryKey == "" || len(orderBy) == 0 {
		return false
	}
	first := orderBy[0]
	if first.Desc {
		return false
	}
	return strings.EqualFold(orderItemColumnName(first), s.PrimaryKey)
}

// indexOrderMatch reports whether an index over cols yields rows ordered by
// orderBy (leading prefix match, all directions equal). Descending order
// requires walking the index backwards.
func indexOrderMatch(cols []*Column, orderBy []query.OrderItem) (bool, bool) {
	if len(orderBy) == 0 || len(cols) < len(orderBy) {
		return false, false
	}
	allAsc, allDesc := true, true
	for i, o := range orderBy {
		name := o.Column
		if name == "" {
			if ref, ok := o.Expr.(*query.ColumnRef); ok {
				name = ref.Name
			}
		}
		if !strings.EqualFold(name, cols[i].Name) {
			return false, false
		}
		if o.Desc {
			allAsc = false
		} else {
			allDesc = false
		}
	}
	if allAsc {
		return true, false
	}
	if allDesc {
		return true, true
	}
	return false, false
}

func (db *DB) finishSecondaryPlan(p *Plan, sel *query.Select) {
	if ok, rev := indexOrderMatch(p.IndexCols, sel.OrderBy); ok {
		p.IndexOrder = true
		p.ReverseIndexScan = rev
	}
	db.setCoveringPlan(p, sel)
}

// tableAccessPlan returns a non-full-scan access plan for a single base table
// (point, rowid list, range, secondary/covering index, or index-ordered scan).
// It returns nil when only a full scan applies, when planning fails, or when a
// secondary-index candidate estimate exceeds the planner's 40% threshold.
// Fast kernels call this shared helper so their default loops can iterate only
// candidate slots instead of every allocated slot.
func (db *DB) tableAccessPlan(table string, where query.Expr, orderBy []query.OrderItem, params []any) *Plan {
	if db == nil || table == "" {
		return nil
	}
	norm := make([]query.OrderItem, len(orderBy))
	for i, o := range orderBy {
		norm[i] = o
		if norm[i].Column == "" && o.Expr != nil {
			if ref, ok := o.Expr.(*query.ColumnRef); ok {
				norm[i].Column = ref.Name
			}
		}
	}
	fake := &query.Select{Table: table, Star: true, Where: where, OrderBy: norm}
	p, err := db.planSelectParams(fake, params)
	if err != nil || p == nil || p.Kind == planFullScan {
		return nil
	}
	// Defensive estimate gate: the planner already applies this threshold for
	// condition-based index plans; keep it explicit for fast kernels.
	if p.Kind == planSecondaryIndex && p.StatsUsed {
		rowCount := uint64(0)
		if st := db.stats[strings.ToLower(table)]; st != nil {
			rowCount = st.RowCount
		}
		if rowCount > 0 {
			threshold := rowCount * 2 / 5
			if threshold < 1 {
				threshold = 1
			}
			if p.EstimatedRows > threshold {
				return nil
			}
		}
	}
	if p.Kind == planRangeRowid && p.Table != nil {
		slots := p.Table.SlotCount()
		if slots > 0 {
			if est, ok := estimateRowidRangeSlots(p, params); ok && est*5 > slots*2 {
				return nil
			}
		}
	}
	return p
}

func matchLeadingInExpr(conjuncts []query.Expr, colName string) ([]query.Expr, bool) {
	for _, c := range conjuncts {
		in, ok := c.(*query.InExpr)
		if !ok || in.Not || in.Query != nil || len(in.List) == 0 {
			continue
		}
		ref, ok := in.X.(*query.ColumnRef)
		if !ok || !strings.EqualFold(ref.Name, colName) {
			continue
		}
		allConst := true
		for _, item := range in.List {
			if !isConstExpr(item) {
				allConst = false
				break
			}
		}
		if allConst {
			return in.List, true
		}
	}
	return nil, false
}

func matchCompositeTailEqConds(conjuncts []query.Expr, s *Schema, cols []*Column) []indexCond {
	if len(cols) <= 1 {
		return nil
	}
	var out []indexCond
	for pos := 1; pos < len(cols); pos++ {
		col := cols[pos]
		var found *indexCond
		for _, c := range conjuncts {
			if ok, op, key := matchColumnOp(c, s, col.Name); ok && op == "=" {
				ic := indexCond{Pos: pos, Op: "=", Key: key}
				found = &ic
				break
			}
		}
		if found == nil {
			break
		}
		out = append(out, *found)
	}
	return out
}

func estimateInListRows(stats *TableStats, colName string, listLen int) uint64 {
	if stats == nil || listLen <= 0 {
		return 0
	}
	cs, ok := stats.Columns[colName]
	if !ok {
		cs, ok = stats.Columns[strings.ToLower(colName)]
	}
	ndv := uint64(1)
	if ok && cs.Distinct > 1 {
		ndv = cs.Distinct
	}
	est := stats.RowCount * uint64(listLen) / ndv
	if est == 0 && stats.RowCount > 0 {
		est = 1
	}
	if est > stats.RowCount {
		est = stats.RowCount
	}
	return est
}

func estimateRowidRangeSlots(p *Plan, params []any) (uint64, bool) {
	slots := p.Table.SlotCount()
	lo, hi := uint64(0), slots
	sawBound := false
	for _, c := range p.RangeConds {
		v, err := evalConst(c.Key, params)
		if err != nil || v == nil {
			return 0, false
		}
		var iv int64
		switch x := v.(type) {
		case int64:
			iv = x
		case int32:
			iv = int64(x)
		case int:
			iv = int64(x)
		case uint64:
			iv = int64(x)
		case float64:
			iv = int64(x)
		case string:
			n, perr := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
			if perr != nil {
				return 0, false
			}
			iv = n
		default:
			return 0, false
		}
		if iv < 1 {
			iv = 1
		}
		slot := uint64(iv - 1)
		switch c.Op {
		case "=":
			lo, hi = slot, slot+1
			sawBound = true
		case ">=":
			if slot > lo {
				lo = slot
			}
			sawBound = true
		case ">":
			if slot+1 > lo {
				lo = slot + 1
			}
			sawBound = true
		case "<=":
			if slot+1 < hi {
				hi = slot + 1
			}
			sawBound = true
		case "<":
			if slot < hi {
				hi = slot
			}
			sawBound = true
		}
	}
	if !sawBound || hi <= lo {
		return 0, false
	}
	if hi > slots {
		hi = slots
	}
	if lo >= hi {
		return 0, false
	}
	return hi - lo, true
}

// setCoveringPlan marks a secondary-index plan as covering when the projection
// uses only indexed columns and every WHERE conjunct is a simple comparison on
// one of those columns, so rows can be answered from index tuples alone.
func (db *DB) setCoveringPlan(p *Plan, sel *query.Select) {
	if p.Kind != planSecondaryIndex || sel.Star || len(p.IndexCols) == 0 {
		return
	}
	indexed := map[string]*Column{}
	for _, c := range p.IndexCols {
		indexed[strings.ToLower(c.Name)] = c
	}
	if sel.CountStar {
		if len(sel.OrderBy) > 0 {
			return
		}
	} else {
		// Projected/ORDER values recovered from tuples must be exact; numeric
		// key columns are exact. String key columns are lowercased by the
		// index encoding and may be used in WHERE predicates (comparisons are
		// collation/case-insensitive) but cannot be projected exactly.
		numericIndexed := func(name string) bool {
			c := indexed[strings.ToLower(name)]
			return c != nil && columnNumericEncoding(c.Type)
		}
		for _, col := range p.Columns {
			if !numericIndexed(col) {
				return
			}
		}
		for _, o := range sel.OrderBy {
			name := o.Column
			if name == "" {
				if ref, ok := o.Expr.(*query.ColumnRef); ok {
					name = ref.Name
				}
			}
			if p.IndexOrder {
				// Index-order traversal only needs the ORDER BY column to be
				// part of the index; no sort keys are reconstructed.
				if indexed[strings.ToLower(name)] == nil {
					return
				}
			} else if !numericIndexed(name) {
				return
			}
		}
	}
	for _, conj := range flattenAnd(sel.Where) {
		switch x := conj.(type) {
		case *query.BinaryExpr:
			ref, ok := x.Left.(*query.ColumnRef)
			if !ok || indexed[strings.ToLower(ref.Name)] == nil || !isConstExpr(x.Right) {
				return
			}
			switch x.Op {
			case "=", "!=", "<", "<=", ">", ">=":
			default:
				return
			}
		case *query.BetweenExpr:
			ref, ok := x.X.(*query.ColumnRef)
			if !ok || x.Not || indexed[strings.ToLower(ref.Name)] == nil || !isConstExpr(x.Low) || !isConstExpr(x.High) {
				return
			}
		case *query.IsNullExpr:
			ref, ok := x.X.(*query.ColumnRef)
			if !ok || indexed[strings.ToLower(ref.Name)] == nil {
				return
			}
		default:
			return
		}
	}
	p.Covering = true
}

func enumRangeIndexSafe(col *Column, keys ...query.Expr) bool {
	if !isEnumOrSetType(col.Type) {
		return true
	}
	for _, key := range keys {
		if key == nil {
			return false
		}
		v, err := evalConst(key, nil)
		if err != nil || v == nil {
			return false
		}
		switch v.(type) {
		case string, []byte:
			return false
		}
		if !isNumericValue(normalizeLiteralScalar(v)) {
			return false
		}
	}
	return true
}

func matchSecondaryIndexConds(conjuncts []query.Expr, s *Schema, cols []*Column) []indexCond {
	var conds []indexCond
	for pos, col := range cols {
		foundEq := false
		for _, c := range conjuncts {
			if ok, op, key := matchColumnOp(c, s, col.Name); ok && op == "=" {
				conds = append(conds, indexCond{Pos: pos, Op: "=", Key: key})
				foundEq = true
				break
			}
		}
		if foundEq {
			continue
		}
		added := false
		for _, c := range conjuncts {
			if b, ok := c.(*query.BetweenExpr); ok && !b.Not {
				if ref, ok := b.X.(*query.ColumnRef); ok && strings.EqualFold(ref.Name, col.Name) && isConstExpr(b.Low) && isConstExpr(b.High) && enumRangeIndexSafe(col, b.Low, b.High) {
					conds = append(conds, indexCond{Pos: pos, Op: ">=", Key: b.Low}, indexCond{Pos: pos, Op: "<=", Key: b.High})
					added = true
				}
			}
			if ok, op, key := matchColumnOp(c, s, col.Name); ok && (op == ">" || op == ">=" || op == "<" || op == "<=") && enumRangeIndexSafe(col, key) {
				conds = append(conds, indexCond{Pos: pos, Op: op, Key: key})
				added = true
			}
		}
		_ = added
		// Conditions after the first non-equality column cannot be used for a
		// lexicographic prefix range.
		break
	}
	return conds
}

func estimateIndexRows(stats *TableStats, cols []*Column, conds []indexCond) uint64 {
	return estimateIndexRowsParams(stats, cols, conds, nil)
}

// rangeSelectivity estimates the fraction of rows satisfying a range predicate
// on v using the column histogram (with linear interpolation inside the
// boundary bucket for numeric columns).
func rangeSelectivity(cs ColumnStats, v any, op string, rowCount uint64) float64 {
	if len(cs.Histogram) == 0 || rowCount == 0 {
		return 0.5
	}
	matchesWhole := func(bound any) bool {
		c := cmpSecondaryValue(bound, v)
		switch op {
		case ">=":
			return c >= 0
		case ">":
			return c > 0
		case "<=":
			return c <= 0
		case "<":
			return c < 0
		}
		return false
	}
	var total float64
	for _, b := range cs.Histogram {
		switch op {
		case ">=", ">":
			if matchesWhole(b.Lo) {
				total += float64(b.Count)
			} else if !matchesWhole(b.Hi) {
				continue
			} else {
				loF, ok1 := floatSQL(b.Lo)
				hiF, ok2 := floatSQL(b.Hi)
				vF, ok3 := floatSQL(v)
				if ok1 && ok2 && ok3 && hiF > loF {
					frac := (hiF - vF) / (hiF - loF)
					if frac < 0 {
						frac = 0
					}
					if frac > 1 {
						frac = 1
					}
					total += float64(b.Count) * frac
				} else {
					total += float64(b.Count) * 0.5
				}
			}
		case "<=", "<":
			if matchesWhole(b.Hi) {
				total += float64(b.Count)
			} else if !matchesWhole(b.Lo) {
				continue
			} else {
				loF, ok1 := floatSQL(b.Lo)
				hiF, ok2 := floatSQL(b.Hi)
				vF, ok3 := floatSQL(v)
				if ok1 && ok2 && ok3 && hiF > loF {
					frac := (vF - loF) / (hiF - loF)
					if frac < 0 {
						frac = 0
					}
					if frac > 1 {
						frac = 1
					}
					total += float64(b.Count) * frac
				} else {
					total += float64(b.Count) * 0.5
				}
			}
		}
	}
	sel := total / float64(rowCount)
	if sel < 0 {
		sel = 0
	}
	if sel > 1 {
		sel = 1
	}
	return sel
}

func estimateIndexRowsParams(stats *TableStats, cols []*Column, conds []indexCond, params []any) uint64 {
	if stats == nil {
		return 0
	}
	rowCount := stats.RowCount
	if rowCount == 0 {
		return 0
	}
	frac := 1.0
	eqSeen := map[int]bool{}
	for _, c := range conds {
		if c.Pos < 0 || c.Pos >= len(cols) {
			continue
		}
		cs := stats.Columns[strings.ToLower(cols[c.Pos].Name)]
		switch c.Op {
		case "=":
			if eqSeen[c.Pos] {
				continue
			}
			eqSeen[c.Pos] = true
			matchedMCV := false
			if v, err := evalConst(c.Key, params); err == nil && v != nil {
				v = coerceIndexKeyForColumn(cols[c.Pos], v)
				for _, m := range cs.MCVs {
					if cmp, hasNull, cerr := compareSQL(v, m.Value); cerr == nil && !hasNull && cmp == 0 {
						frac *= float64(m.Count) / float64(rowCount)
						matchedMCV = true
						break
					}
				}
			}
			if !matchedMCV {
				if cs.Distinct == 0 {
					frac *= 0.1
				} else {
					frac /= float64(cs.Distinct)
				}
			}
		case ">", ">=", "<", "<=":
			sel := 0.5
			if v, err := evalConst(c.Key, params); err == nil && v != nil {
				v = coerceIndexKeyForColumn(cols[c.Pos], v)
				sel = rangeSelectivity(cs, v, c.Op, rowCount)
			}
			frac *= sel
		}
	}
	est := uint64(math.Round(float64(rowCount) * frac))
	if est < 1 {
		est = 1
	}
	if est > rowCount {
		est = rowCount
	}
	return est
}

func flattenAnd(e query.Expr) []query.Expr {
	if e == nil {
		return nil
	}
	if b, ok := e.(*query.BinaryExpr); ok && b.Op == "AND" {
		out := flattenAnd(b.Left)
		out = append(out, flattenAnd(b.Right)...)
		return out
	}
	return []query.Expr{e}
}

// matchColumnOp matches `col op const` or `const op col` with op flipped.
func matchColumnOp(e query.Expr, s *Schema, colName string) (bool, string, query.Expr) {
	b, ok := e.(*query.BinaryExpr)
	if !ok {
		return false, "", nil
	}
	ops := map[string]bool{"=": true, "!=": true, "<": true, "<=": true, ">": true, ">=": true}
	if !ops[b.Op] {
		return false, "", nil
	}
	if ref, ok := b.Left.(*query.ColumnRef); ok && strings.EqualFold(ref.Name, colName) && isConstExpr(b.Right) {
		return true, b.Op, b.Right
	}
	if ref, ok := b.Right.(*query.ColumnRef); ok && strings.EqualFold(ref.Name, colName) && isConstExpr(b.Left) {
		return true, flipOp(b.Op), b.Left
	}
	return false, "", nil
}

func flipOp(op string) string {
	switch op {
	case ">":
		return "<"
	case ">=":
		return "<="
	case "<":
		return ">"
	case "<=":
		return ">="
	default:
		return op
	}
}

func isConstExpr(e query.Expr) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *query.Literal, *query.Placeholder:
		return true
	case *query.UnaryExpr:
		return isConstExpr(x.X)
	case *query.BinaryExpr:
		return isConstExpr(x.Left) && isConstExpr(x.Right)
	case *query.BetweenExpr:
		return isConstExpr(x.X) && isConstExpr(x.Low) && isConstExpr(x.High)
	case *query.InExpr:
		if !isConstExpr(x.X) {
			return false
		}
		for _, it := range x.List {
			if !isConstExpr(it) {
				return false
			}
		}
		return true
	case *query.IsNullExpr:
		return isConstExpr(x.X)
	}
	return false
}

// zeroCopySelectSpec is the pre-resolved decode/ordering metadata for the
// zero-copy single-table read fast path. It is built by planZeroCopySelect so
// the execution loop performs no per-row schema lookups or allocation of
// intermediate decode slices.
type zeroCopySelectSpec struct {
	plan         *Plan
	table        *Table
	schema       *Schema
	proj         []columnDecodeSpec
	order        []columnDecodeSpec
	orderJSON    []bool
	projScratch  []columnDecodeSpec
	orderScratch []columnDecodeSpec
	jsonScratch  []bool
	offset       int64
	limit        int64
	hasLimit     bool
	indexOrder   bool
	useTopK      bool
}

var zeroCopySpecPool sync.Pool

func acquireZeroCopySpec() *zeroCopySelectSpec {
	if v := zeroCopySpecPool.Get(); v != nil {
		s := v.(*zeroCopySelectSpec)
		s.plan, s.table, s.schema = nil, nil, nil
		s.proj = s.projScratch[:0]
		s.order = s.orderScratch[:0]
		s.orderJSON = s.jsonScratch[:0]
		s.offset, s.limit, s.hasLimit, s.indexOrder, s.useTopK = 0, 0, false, false, false
		return s
	}
	return &zeroCopySelectSpec{}
}

func (s *zeroCopySelectSpec) release() {
	if s == nil {
		return
	}
	s.plan, s.table, s.schema = nil, nil, nil
	s.projScratch = s.proj[:0]
	s.orderScratch = s.order[:0]
	s.jsonScratch = s.orderJSON[:0]
	s.proj, s.order, s.orderJSON = nil, nil, nil
	if cap(s.projScratch) > 64 {
		s.projScratch = nil
	}
	if cap(s.orderScratch) > 64 {
		s.orderScratch = nil
	}
	if cap(s.jsonScratch) > 64 {
		s.jsonScratch = nil
	}
	zeroCopySpecPool.Put(s)
}

// planZeroCopySelect recognizes simple direct-column single-table SELECTs
// whose access path can run through WithRawRow + typed column decoders. It
// returns handled=false (without error) for shapes that should stay on the
// legacy executor, so all expression/covering/fulltext behavior is preserved.
func (db *DB) planZeroCopySelect(sel *query.Select, params []any) (*zeroCopySelectSpec, bool, error) {
	if db == nil || sel == nil || sel.Unsupported != "" || sel.Into != nil || sel.With != nil ||
		len(sel.Unions) > 0 || len(sel.Hints) > 0 || sel.CountStar || sel.Star && len(sel.Columns) != 0 ||
		len(sel.GroupBy) > 0 || sel.Having != nil || len(sel.Window) > 0 || len(sel.Values) > 0 ||
		sel.NoFrom || sel.Lock != "" {
		return nil, false, nil
	}
	for _, m := range sel.Modifiers {
		if m != "ALL" {
			return nil, false, nil
		}
	}
	if !sel.Star && len(sel.Columns) == 0 {
		return nil, false, nil
	}
	tn, ok := sel.From.(*query.TableName)
	if !ok || sel.Table == "" || !strings.EqualFold(tn.Name, sel.Table) ||
		len(tn.Qualifiers) > 0 || tn.HasAlias || len(tn.ColumnAliases) > 0 ||
		len(tn.Partitions) > 0 || tn.IndexHints || tn.VindexHints {
		return nil, false, nil
	}
	if sel.Where != nil && exprContainsSubquery(sel.Where) {
		return nil, false, nil
	}
	plan, err := db.planSelectParams(sel, params)
	if err != nil {
		return nil, false, err
	}
	if plan == nil || plan.Table == nil || plan.Schema == nil {
		return nil, false, nil
	}
	switch plan.Kind {
	case planFullScan, planPointRowid, planPointIndex, planRangeRowid, planRowidList, planSecondaryIndex, planCompositeIndex:
	default:
		return nil, false, nil
	}
	if plan.Kind == planSecondaryIndex && plan.Covering {
		return nil, false, nil
	}
	s := plan.Schema
	if len(plan.Columns) == 0 {
		return nil, false, nil
	}
	for _, name := range plan.Columns {
		if s.ColumnIndex(name) < 0 {
			return nil, false, nil
		}
	}
	for _, o := range plan.OrderBy {
		name := o.Column
		if name == "" {
			ref, rok := o.Expr.(*query.ColumnRef)
			if !rok {
				return nil, false, nil
			}
			name = ref.Name
		}
		if s.ColumnIndex(name) < 0 {
			return nil, false, nil
		}
	}
	offset := int64(0)
	if plan.Offset != nil {
		offset = *plan.Offset
	}
	limit := int64(-1)
	hasLimit := plan.Limit != nil
	if hasLimit {
		limit = *plan.Limit
	}
	if offset < 0 || limit < -1 || (hasLimit && limit < 0) {
		return nil, false, nil
	}
	maxInt := int64(^uint(0) >> 1)
	if offset > maxInt {
		return nil, false, nil
	}
	if hasLimit && limit > maxInt-offset {
		return nil, false, nil
	}
	useTopK := !plan.IndexOrder && len(plan.OrderBy) > 0 && hasLimit
	if useTopK {
		if offset+limit > 1<<20 {
			return nil, false, nil
		}
	}
	// IndexOrder is only set when the chosen scan physically yields rows in
	// ORDER BY order (secondary/composite index walk or rowid-PK ascending slot
	// scan), so the zero-copy path can stream directly without a sort.
	spec := acquireZeroCopySpec()
	spec.plan, spec.table, spec.schema = plan, plan.Table, s
	spec.offset, spec.limit, spec.hasLimit = offset, limit, hasLimit
	spec.indexOrder, spec.useTopK = plan.IndexOrder, useTopK
	if cap(spec.proj) < len(plan.Columns) {
		spec.proj = make([]columnDecodeSpec, len(plan.Columns))
	} else {
		spec.proj = spec.proj[:len(plan.Columns)]
	}
	for i, name := range plan.Columns {
		spec.proj[i] = makeColumnDecodeSpec(s, s.ColumnIndex(name))
	}
	if len(plan.OrderBy) > 0 {
		if cap(spec.order) < len(plan.OrderBy) {
			spec.order = make([]columnDecodeSpec, len(plan.OrderBy))
		} else {
			spec.order = spec.order[:len(plan.OrderBy)]
		}
		if cap(spec.orderJSON) < len(plan.OrderBy) {
			spec.orderJSON = make([]bool, len(plan.OrderBy))
		} else {
			spec.orderJSON = spec.orderJSON[:len(plan.OrderBy)]
		}
		for i, o := range plan.OrderBy {
			name := o.Column
			if name == "" {
				ref, _ := o.Expr.(*query.ColumnRef)
				name = ref.Name
			}
			ci := s.ColumnIndex(name)
			spec.order[i] = makeColumnDecodeSpec(s, ci)
			spec.orderJSON[i] = schemaOrderItemIsJSON(s, o) || s.Columns[ci].Type.Kind == TypeJSON
		}
	}
	return spec, true, nil
}

// Explain renders the plan and the direct offset math.
func (p *Plan) Explain(params []any) string {
	switch p.Kind {
	case planPointRowid:
		prefix := fmt.Sprintf("PointLookup(table=%s, primary_key=%s", p.Schema.Name, p.Schema.PrimaryKey)
		if k, err := evalConst(p.PKExpr, params); err == nil {
			if id, ok := asInt(k); ok {
				if id >= 1 {
					slot := uint64(id - 1)
					return fmt.Sprintf("%s, id=%d, slot=%d, %s, row_width=%d, reads=1 direct row read no scan)", prefix, id, slot, FormatOffsetFormula(slot, p.Schema.RowWidth), p.Schema.RowWidth)
				}
				return fmt.Sprintf("%s, id=%d invalid (<1))", prefix, id)
			}
		}
		return fmt.Sprintf("%s, slot=id-1, offset = %d + (id-1) * %d, reads=1 direct row read no scan)", prefix, HeaderSize, p.Schema.RowWidth)
	case planPointIndex:
		return fmt.Sprintf("IndexPointLookup(table=%s, unique_column=%s, key_bytes=%d, index=hash open addressing: key->rowid, then offset = %d + slot * %d, reads=1 row)", p.Schema.Name, p.IndexCol.Name, p.IndexCol.Width, HeaderSize, p.Schema.RowWidth)
	case planRangeRowid:
		return fmt.Sprintf("RangeScan(table=%s, primary_key=%s, conditions=%d, slots contiguous from evaluated id bounds; offset = %d + id-1 times %d, reads only matching slots)", p.Schema.Name, p.Schema.PrimaryKey, len(p.RangeConds), HeaderSize, p.Schema.RowWidth)
	case planRowidList:
		return fmt.Sprintf("RowidListScan(table=%s, primary_key=%s, items=%d, reads only the listed slots)", p.Schema.Name, p.Schema.PrimaryKey, len(p.PKListExprs))
	case planCompositeIndex:
		extra := ""
		if p.StatsUsed {
			extra = fmt.Sprintf(", estimated_rows=%d, stats=true", p.EstimatedRows)
		}
		names := make([]string, len(p.IndexCols))
		for i, c := range p.IndexCols {
			names[i] = c.Name
		}
		if p.IndexOrder {
			if p.ReverseIndexScan {
				extra += ", index_order=DESC"
			} else {
				extra += ", index_order=ASC"
			}
		}
		if len(p.CompositeInExprs) > 0 {
			extra += fmt.Sprintf(", in_list=%d", len(p.CompositeInExprs))
		}
		return fmt.Sprintf("CompositeIndexRangeScan(table=%s, composite_key=%s, index_columns=%s, conditions=%d, persisted ordered B+tree composite prefix scan%s)",
			p.Schema.Name, compositeGroupKey(p.CompositeGroup), strings.Join(names, ","), len(p.IndexConds), extra)
	case planFulltext:
		return fmt.Sprintf("FulltextIndexScan(table=%s, column=%s, index=FULLTEXT inverted token index, modifier=%s)", p.Schema.Name, p.FTCol.Name, p.FTModifier)
	case planSpatial:
		return fmt.Sprintf("SpatialIndexScan(table=%s, column=%s, index=SPATIAL bounding-box index, predicate=%s)", p.Schema.Name, p.SpatialCol.Name, p.SpatialKind)
	case planSecondaryIndex:
		extra := ""
		if p.StatsUsed {
			extra = fmt.Sprintf(", estimated_rows=%d, stats=true", p.EstimatedRows)
		}
		conds := len(p.IndexConds)
		if conds == 0 {
			conds = len(p.RangeConds)
		}
		if p.IndexKeySpec != nil && p.IndexKeySpec.special {
			spec := p.IndexKeySpec
			names := make([]string, spec.parts)
			for i := 0; i < spec.parts; i++ {
				nm := ""
				if i < len(spec.cols) && spec.cols[i] != nil {
					nm = spec.cols[i].Name
					if i < len(spec.prefixes) && spec.prefixes[i] > 0 {
						nm += fmt.Sprintf("(%d)", spec.prefixes[i])
					}
				} else if i < len(spec.exprs) && spec.exprs[i] != "" {
					nm = "(" + spec.exprs[i] + ")"
				}
				names[i] = nm
			}
			kind := "functional/prefix secondary index cache over computed keys"
			return fmt.Sprintf("IndexRangeScan(table=%s, index_name=%s, index_columns=%s, conditions=%d, %s%s)", p.Schema.Name, spec.name, strings.Join(names, ","), conds, kind, extra)
		}
		cols := p.IndexCols
		if len(cols) == 0 && p.IndexCol != nil {
			cols = []*Column{p.IndexCol}
		}
		names := make([]string, len(cols))
		for i, c := range cols {
			names[i] = c.Name
		}
		if p.Covering {
			extra += ", covering=true"
		}
		if p.IndexOrder {
			if p.ReverseIndexScan {
				extra += ", index_order=DESC"
			} else {
				extra += ", index_order=ASC"
			}
		}
		kind := "persisted B+tree secondary index over fixed-width slot values"
		if len(cols) > 1 {
			kind = "persisted B+tree composite secondary index over fixed-width slot values"
		}
		return fmt.Sprintf("IndexRangeScan(table=%s, index_columns=%s, conditions=%d, %s%s)", p.Schema.Name, strings.Join(names, ","), conds, kind, extra)
	default:
		extra := ""
		if p.StatsUsed {
			extra = fmt.Sprintf(", estimated_rows=%d, stats=true", p.EstimatedRows)
		}
		return fmt.Sprintf("FullScan(table=%s, slots_by_file_length=(size-%d)/row_width=%d, row_width=%d%s)", p.Schema.Name, HeaderSize, p.Schema.RowWidth, p.Schema.RowWidth, extra)
	}
}

// exprPlanConst reports whether an expression contains no column or variable
// references, so it can be evaluated from literals/placeholders/functions at
// execution time for index candidate narrowing.
func exprPlanConst(e query.Expr) bool {
	if e == nil {
		return true
	}
	switch x := e.(type) {
	case *query.Literal, *query.Placeholder:
		return true
	case *query.ColumnRef, *query.VariableExpr, *query.StarExpr:
		return false
	case *query.UnaryExpr:
		return exprPlanConst(x.X)
	case *query.BinaryExpr:
		return exprPlanConst(x.Left) && exprPlanConst(x.Right)
	case *query.BetweenExpr:
		return exprPlanConst(x.X) && exprPlanConst(x.Low) && exprPlanConst(x.High)
	case *query.InExpr:
		if x.Query != nil || !exprPlanConst(x.X) {
			return false
		}
		for _, it := range x.List {
			if !exprPlanConst(it) {
				return false
			}
		}
		return true
	case *query.IsNullExpr:
		return exprPlanConst(x.X)
	case *query.LikeExpr:
		return exprPlanConst(x.X) && exprPlanConst(x.Pattern)
	case *query.FuncCall:
		for _, a := range x.Args {
			if !exprPlanConst(a) {
				return false
			}
		}
		return true
	case *query.CaseExpr:
		if !exprPlanConst(x.Operand) || !exprPlanConst(x.Else) {
			return false
		}
		for _, w := range x.Whens {
			if !exprPlanConst(w.Cond) || !exprPlanConst(w.Value) {
				return false
			}
		}
		return true
	}
	return false
}

func extractMatchExpr(conj query.Expr) (*query.MatchExpr, bool) {
	switch x := conj.(type) {
	case *query.MatchExpr:
		return x, true
	case *query.BinaryExpr:
		if m, ok := x.Left.(*query.MatchExpr); ok && exprPlanConst(x.Right) {
			return m, true
		}
		if m, ok := x.Right.(*query.MatchExpr); ok && exprPlanConst(x.Left) {
			return m, true
		}
	}
	return nil, false
}

func matchExprIncludesColumn(m *query.MatchExpr, col *Column) bool {
	for _, ce := range m.Columns {
		if ref, ok := ce.(*query.ColumnRef); ok && strings.EqualFold(ref.Name, col.Name) {
			return true
		}
	}
	return false
}

type spatialPlanInfo struct {
	col      *Column
	kind     string
	geom     query.Expr
	distExpr query.Expr
	distOp   string
}

func matchSpatialConjunct(conj query.Expr, s *Schema) (spatialPlanInfo, bool) {
	spatialCol := func() *Column {
		for _, idx := range s.Indexes {
			if idx.Spatial && len(idx.Columns) > 0 {
				if c := s.ColumnByName(idx.Columns[0]); c != nil {
					return c
				}
				return nil
			}
		}
		return nil
	}
	col := spatialCol()
	if col == nil {
		return spatialPlanInfo{}, false
	}
	info, ok := matchSpatialExpr(conj, col)
	if ok {
		return info, true
	}
	// Support `ST_Within(...) = 1` / `> 0` truthiness wrappers.
	if be, isBin := conj.(*query.BinaryExpr); isBin && exprPlanConst(be.Right) {
		if info, ok := matchSpatialExpr(be.Left, col); ok && info.kind != "distance" {
			return info, true
		}
	}
	return spatialPlanInfo{}, false
}

func matchSpatialExpr(e query.Expr, col *Column) (spatialPlanInfo, bool) {
	switch x := e.(type) {
	case *query.FuncCall:
		name := strings.ToUpper(x.Name)
		if len(x.Args) != 2 {
			return spatialPlanInfo{}, false
		}
		if name == "ST_WITHIN" || name == "ST_CONTAINS" || name == "ST_INTERSECTS" {
			for argIdx, a := range x.Args {
				ref, ok := a.(*query.ColumnRef)
				if !ok || !strings.EqualFold(ref.Name, col.Name) {
					continue
				}
				other := x.Args[1-argIdx]
				if !exprPlanConst(other) {
					return spatialPlanInfo{}, false
				}
				kind := strings.ToLower(strings.TrimPrefix(name, "ST_"))
				return spatialPlanInfo{col: col, kind: kind, geom: other}, true
			}
		}
		return spatialPlanInfo{}, false
	case *query.BinaryExpr:
		op := x.Op
		switch op {
		case "<", "<=", "=", ">", ">=":
		default:
			return spatialPlanInfo{}, false
		}
		var fc *query.FuncCall
		var bound query.Expr
		flipped := false
		if f, ok := x.Left.(*query.FuncCall); ok {
			fc, bound = f, x.Right
		} else if f, ok := x.Right.(*query.FuncCall); ok {
			fc, bound = f, x.Left
			flipped = true
		}
		if fc == nil || strings.ToUpper(fc.Name) != "ST_DISTANCE" || len(fc.Args) != 2 || !exprPlanConst(bound) {
			return spatialPlanInfo{}, false
		}
		if flipped {
			op = flipOp(op)
		}
		for argIdx, a := range fc.Args {
			ref, ok := a.(*query.ColumnRef)
			if !ok || !strings.EqualFold(ref.Name, col.Name) {
				continue
			}
			other := fc.Args[1-argIdx]
			if !exprPlanConst(other) {
				return spatialPlanInfo{}, false
			}
			return spatialPlanInfo{col: col, kind: "distance", geom: other, distExpr: bound, distOp: op}, true
		}
	}
	return spatialPlanInfo{}, false
}
