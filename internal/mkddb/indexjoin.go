package mkddb

import (
	"sort"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// rightTableMeta describes a base table on the right side of a join without
// materializing its rows, so the planner can decide on an index nested-loop
// join before scanning the table.
type rightTableMeta struct {
	t      *Table
	s      *Schema
	alias  string
	rel    *relation
	keep   map[string]bool
	idx    []int
	pushed []query.Expr
}

func (ctx *evalCtx) baseTableMeta(tn *query.TableName) (*rightTableMeta, error) {
	if ctx.db == nil || tn == nil {
		return nil, nil
	}
	name := strings.ToLower(tn.Name)
	if name == "dual" {
		return nil, nil
	}
	if _, isCTE := ctx.ctes[name]; isCTE {
		return nil, nil
	}
	if _, isView := ctx.db.views[name]; isView {
		return nil, nil
	}
	t, err := ctx.db.table(name)
	if err != nil {
		return nil, nil
	}
	alias := name
	if tn.HasAlias && tn.Alias != "" {
		alias = strings.ToLower(tn.Alias)
	}
	var keep map[string]bool
	if len(tn.ColumnAliases) == 0 {
		keep = ctx.colPrune[alias]
	}
	idx := pruningIndices(t.Schema, keep)
	rel := &relation{cols: schemaRelColumnsFor(t.Schema, alias, keep)}
	for i := range rel.cols {
		rel.cols[i].Table = alias
		if rel.cols[i].OrgTable == "" {
			rel.cols[i].OrgTable = name
		}
	}
	if len(tn.ColumnAliases) > 0 {
		if len(tn.ColumnAliases) > len(rel.cols) {
			return nil, nil
		}
		// Column aliases alter output names; index join mapping keeps original
		// schema positions via idx, so they are safe.
		for i, cn := range tn.ColumnAliases {
			rel.cols[i].Name = cn
		}
	}
	return &rightTableMeta{t: t, s: t.Schema, alias: alias, rel: rel, keep: keep, idx: idx}, nil
}

func (ctx *evalCtx) materializeBaseAll(meta *rightTableMeta) (*relation, error) {
	if meta == nil {
		return nil, nil
	}
	rel := &relation{cols: meta.rel.cols}
	combined := query.Expr(nil)
	var matcher *rawPredMatcher
	matcherOK := false
	var pushFast fastPred
	pushFastOK := false
	if len(meta.pushed) > 0 {
		combined = combineConjunctExprs(meta.pushed)
		if ctx.rawPredAllowed {
			m, ok, merr := compileRawPredMatcher(ctx.db, combined, meta.s, meta.alias, ctx.params)
			if merr != nil {
				return nil, merr
			}
			if ok {
				matcher, matcherOK = m, true
			}
		}
		if !matcherOK {
			fw, ok, ferr := compileFastPredicate(combined, meta.s, ctx.params)
			if ferr != nil {
				return nil, ferr
			}
			if ok {
				pushFast, pushFastOK = fw, true
			}
		}
	}
	appendRaw := func(slot uint64, raw []byte) error {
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
		vals, derr := ctx.db.decodePrunedRow(meta.s, raw, meta.idx)
		if derr != nil {
			return derr
		}
		if len(meta.pushed) > 0 && !matcherOK {
			ok, perr := ctx.evalPushConjuncts(meta.pushed, rel, vals, raw, pushFast, pushFastOK)
			if perr != nil {
				return perr
			}
			if !ok {
				return nil
			}
		}
		rel.rows = append(rel.rows, vals)
		if ctx.wantOrigins {
			rel.origins = append(rel.origins, []rowOrigin{{Alias: meta.alias, Table: meta.s.Name, Slot: slot}})
		}
		return nil
	}
	if len(meta.pushed) > 0 && ctx.db != nil {
		fake := &query.Select{Table: meta.s.Name, Star: true, Where: combined}
		if plan, perr := ctx.db.planSelectParams(fake, ctx.params); perr == nil && plan.Kind != planFullScan {
			type entry struct {
				slot uint64
				raw  []byte
			}
			var entries []entry
			serr := ctx.db.scanPlanRows(plan, ctx.params, func(slot uint64, raw []byte) error {
				if err := ctx.checkBudget(); err != nil {
					return err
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
				entries = append(entries, entry{slot: slot, raw: append([]byte(nil), raw...)})
				return nil
			})
			if serr != nil {
				return nil, serr
			}
			sort.Slice(entries, func(i, j int) bool { return entries[i].slot < entries[j].slot })
			for _, e := range entries {
				if err := appendRaw(e.slot, e.raw); err != nil {
					return nil, err
				}
			}
			ctx.db.noteRelationRows(int64(len(rel.rows)))
			return rel, nil
		}
	}
	err := ctx.db.scanVisibleTable(meta.t, func(slot uint64, raw []byte) error {
		if err := ctx.checkBudget(); err != nil {
			return err
		}
		return appendRaw(slot, raw)
	})
	if err != nil {
		return nil, err
	}
	ctx.db.noteRelationRows(int64(len(rel.rows)))
	return rel, nil
}

func (ctx *evalCtx) materializeBaseSlots(meta *rightTableMeta, slots []uint64) (*relation, error) {
	rel := &relation{cols: meta.rel.cols}
	var matcher *rawPredMatcher
	matcherOK := false
	var pushFast fastPred
	pushFastOK := false
	if len(meta.pushed) > 0 {
		combined := combineConjunctExprs(meta.pushed)
		if ctx.rawPredAllowed {
			m, ok, merr := compileRawPredMatcher(ctx.db, combined, meta.s, meta.alias, ctx.params)
			if merr != nil {
				return nil, merr
			}
			if ok {
				matcher, matcherOK = m, true
			}
		}
		if !matcherOK {
			fw, ok, ferr := compileFastPredicate(combined, meta.s, ctx.params)
			if ferr != nil {
				return nil, ferr
			}
			if ok {
				pushFast, pushFastOK = fw, true
			}
		}
	}
	for _, slot := range slots {
		ctx.db.noteRowsScanned(1)
		raw, err := ctx.db.readVisibleRow(meta.t, slot)
		if err != nil {
			return nil, err
		}
		if raw[0] != StatusLive {
			continue
		}
		if matcherOK {
			pass, merr := matcher.match(raw)
			if merr != nil {
				return nil, merr
			}
			if !pass {
				continue
			}
		}
		vals, err := ctx.db.decodePrunedRow(meta.s, raw, meta.idx)
		if err != nil {
			return nil, err
		}
		if len(meta.pushed) > 0 && !matcherOK {
			ok, perr := ctx.evalPushConjuncts(meta.pushed, rel, vals, raw, pushFast, pushFastOK)
			if perr != nil {
				return nil, perr
			}
			if !ok {
				continue
			}
		}
		rel.rows = append(rel.rows, vals)
		if ctx.wantOrigins {
			rel.origins = append(rel.origins, []rowOrigin{{Alias: meta.alias, Table: meta.s.Name, Slot: slot}})
		}
	}
	ctx.db.noteRelationRows(int64(len(rel.rows)))
	return rel, nil
}

func (meta *rightTableMeta) schemaColumnNames(relIdxs []int) []string {
	names := make([]string, len(relIdxs))
	for i, ri := range relIdxs {
		schemaIdx := ri
		if meta.idx != nil {
			if ri >= len(meta.idx) {
				return nil
			}
			schemaIdx = meta.idx[ri]
		}
		if schemaIdx < 0 || schemaIdx >= len(meta.s.Columns) {
			return nil
		}
		names[i] = strings.ToLower(meta.s.Columns[schemaIdx].Name)
	}
	return names
}

// lookupIndexJoinSlots performs an equality lookup on the right table using a
// rowid PK, unique hash index, or secondary index whose leading columns match
// colNames in order.
func (db *DB) lookupIndexJoinSlots(t *Table, colNames []string, keyVals []any) ([]uint64, error) {
	if len(colNames) == 0 || len(colNames) != len(keyVals) {
		return nil, nil
	}
	s := t.Schema
	for i, v := range keyVals {
		if v == nil {
			return nil, nil
		}
		keyVals[i] = coerceIndexKeyForColumn(s.ColumnByName(colNames[i]), v)
	}
	// Rowid primary key direct lookup.
	if len(colNames) == 1 && s.PKMode == "rowid" && strings.EqualFold(s.PrimaryKey, colNames[0]) {
		id, ok := intSQL(keyVals[0])
		if !ok || id < 1 {
			return nil, nil
		}
		slot := uint64(id - 1)
		if slot >= t.SlotCount() {
			return nil, nil
		}
		raw, err := t.ReadRow(slot)
		if err != nil {
			return nil, err
		}
		if raw[0] != StatusLive {
			return nil, nil
		}
		return []uint64{slot}, nil
	}
	// Single-column unique/PK hash index.
	if len(colNames) == 1 {
		if col := s.ColumnByName(colNames[0]); col != nil {
			if idxMap := db.indexesForTable(s.Name); idxMap != nil {
				if idx := idxMap[col.Name]; idx != nil {
					key, err := keyBytesForColumn(col, keyVals[0])
					if err != nil {
						return nil, err
					}
					if slot, ok := idx.Find(key); ok {
						return []uint64{slot}, nil
					}
					return nil, nil
				}
			}
		}
	}
	// Ordered composite PK/UNIQUE leading-prefix equality lookup.
	for _, group := range compositeUniqueGroups(s) {
		if len(group) < len(colNames) {
			continue
		}
		match := true
		for i, name := range colNames {
			if !strings.EqualFold(group[i], name) {
				match = false
				break
			}
		}
		if !match {
			continue
		}
		oi, err := db.compositeOrderedIndexForLocked(s, group)
		if err != nil {
			return nil, err
		}
		if oi == nil {
			continue
		}
		return oi.prefixSlots(keyVals)
	}
	// Secondary index leading-prefix equality lookup.
	for _, cols := range secondaryIndexes(s) {
		if len(cols) < len(colNames) {
			continue
		}
		match := true
		for i, name := range colNames {
			if !strings.EqualFold(cols[i].Name, name) {
				match = false
				break
			}
		}
		if !match {
			continue
		}
		cache, err := db.secondaryIndexForLocked(s.Name, cols)
		if err != nil {
			return nil, err
		}
		if cache == nil {
			return nil, nil
		}
		conds, ok := secondaryIndexEqualityConds(keyVals)
		if !ok {
			return nil, nil
		}
		entries, err := db.secondaryIndexQueryEntries(cache, cols, conds, nil, false)
		if err != nil {
			return nil, err
		}
		slots := make([]uint64, 0, len(entries))
		for _, entry := range entries {
			slots = append(slots, entry.slot)
		}
		return slots, nil
	}
	if spec, ok := specialJoinIndexSpec(s, colNames); ok {
		cache, err := db.specialIndexCacheLocked(s.Name, &spec)
		if err != nil {
			return nil, err
		}
		if cache == nil {
			return nil, nil
		}
		vals := make([]any, len(keyVals))
		for i := range keyVals {
			if i < len(spec.prefixes) && spec.prefixes[i] > 0 {
				vals[i] = prefixTruncate(keyVals[i], spec.prefixes[i])
			} else {
				vals[i] = keyVals[i]
			}
		}
		slots := make([]uint64, 0)
		for _, entry := range cache.entries {
			ok := true
			for i := range vals {
				if i >= len(entry.vals) || !condMatchesValueTyped(entry.vals[i], vals[i], "=", specColAt(&spec, i)) {
					ok = false
					break
				}
			}
			if ok {
				slots = append(slots, entry.slot)
			}
		}
		return slots, nil
	}
	return nil, nil
}

func specialJoinIndexSpec(s *Schema, colNames []string) (indexKeySpec, bool) {
	if s == nil || len(colNames) == 0 {
		return indexKeySpec{}, false
	}
	for _, idx := range s.Indexes {
		if idx.Fulltext || idx.Spatial || !indexHasSpecialParts(idx) {
			continue
		}
		spec, ok := indexKeySpecForMeta(s, idx)
		if !ok || !spec.special || len(colNames) > spec.parts {
			continue
		}
		match := true
		for i, name := range colNames {
			if i >= len(spec.cols) || spec.cols[i] == nil || !strings.EqualFold(spec.cols[i].Name, name) {
				match = false
				break
			}
		}
		if match {
			return spec, true
		}
	}
	return indexKeySpec{}, false
}

func (db *DB) indexJoinAvailable(t *Table, colNames []string) bool {
	s := t.Schema
	if len(colNames) == 1 && s.PKMode == "rowid" && strings.EqualFold(s.PrimaryKey, colNames[0]) {
		return true
	}
	if len(colNames) == 1 {
		if col := s.ColumnByName(colNames[0]); col != nil {
			if idxMap := db.indexesForTable(s.Name); idxMap != nil && idxMap[col.Name] != nil {
				return true
			}
		}
	}
	for _, group := range compositeUniqueGroups(s) {
		if len(group) < len(colNames) {
			continue
		}
		match := true
		for i, name := range colNames {
			if !strings.EqualFold(group[i], name) {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	for _, cols := range secondaryIndexes(s) {
		if len(cols) < len(colNames) {
			continue
		}
		match := true
		for i, name := range colNames {
			if !strings.EqualFold(cols[i].Name, name) {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	if _, ok := specialJoinIndexSpec(s, colNames); ok {
		return true
	}
	return false
}

// tryIndexJoinMaterialize chooses an index nested-loop join when a right-side
// equality key matches an index and the cost comparison favors lookups over a
// full right scan + hash build. It returns the materialized right-side subset
// (candidate rows in slot order), or used=false to fall back to the normal path.
func (ctx *evalCtx) tryIndexJoinMaterialize(j *query.JoinedTable, pairs []joinKeyPair, left *relation, meta *rightTableMeta) (bool, *relation, error) {
	if ctx.db == nil || len(left.rows) == 0 || meta == nil {
		return false, nil, nil
	}
	// If the pushed right-side predicate already narrows the table to a small
	// candidate set (point/unique/rowid list or a selective index range), a
	// full hash join over that small right relation is cheaper than probing the
	// join-key index once per left row.
	if len(meta.pushed) > 0 {
		fake := &query.Select{Table: meta.s.Name, Star: true, Where: combineConjunctExprs(meta.pushed)}
		if plan, perr := ctx.db.planSelectParams(fake, ctx.params); perr == nil {
			rightSlots := meta.t.SlotCount()
			tiny := plan.Kind == planPointRowid || plan.Kind == planPointIndex || plan.Kind == planRowidList
			if plan.StatsUsed && plan.EstimatedRows > 0 && plan.EstimatedRows*4 < rightSlots {
				tiny = true
			}
			if tiny {
				return false, nil, nil
			}
		}
	}
	var keys []joinKeyPair
	if len(pairs) > 0 {
		keys = pairs
	} else if j.On != nil {
		for _, conj := range flattenAnd(j.On) {
			be, ok := conj.(*query.BinaryExpr)
			if !ok || be.Op != "=" {
				continue
			}
			lref, lok := be.Left.(*query.ColumnRef)
			rref, rok := be.Right.(*query.ColumnRef)
			if !lok || !rok {
				continue
			}
			s1, i1, ok1 := resolveJoinColumnRef(left, meta.rel, lref)
			s2, i2, ok2 := resolveJoinColumnRef(left, meta.rel, rref)
			if ok1 && ok2 && s1 != s2 {
				if s1 == 0 {
					keys = append(keys, joinKeyPair{l: i1, r: i2})
				} else {
					keys = append(keys, joinKeyPair{l: i2, r: i1})
				}
			}
		}
	}
	if len(keys) == 0 {
		return false, nil, nil
	}
	rightIdxs := make([]int, len(keys))
	for i, kp := range keys {
		if kp.r < 0 || kp.r >= len(meta.rel.cols) || kp.l < 0 || kp.l >= len(left.cols) {
			return false, nil, nil
		}
		rightIdxs[i] = kp.r
	}
	schemaCols := meta.schemaColumnNames(rightIdxs)
	if len(schemaCols) != len(keys) {
		return false, nil, nil
	}
	if !ctx.db.indexJoinAvailable(meta.t, schemaCols) {
		return false, nil, nil
	}
	// Cost comparison: index nested loop wins when the left side is selective
	// relative to the right table (or right stats indicate a large relation).
	rightRows := int64(meta.t.SlotCount())
	if st, ok := ctx.db.stats[strings.ToLower(meta.s.Name)]; ok && st != nil && st.RowCount > 0 {
		rightRows = int64(st.RowCount)
	}
	leftRows := int64(len(left.rows))
	useIndex := rightRows >= 64 || leftRows*2 <= rightRows
	if !useIndex {
		return false, nil, nil
	}
	candidateSet := map[uint64]struct{}{}
	for _, lrow := range left.rows {
		vals := make([]any, len(keys))
		null := false
		for i, kp := range keys {
			if kp.l >= len(lrow) || lrow[kp.l] == nil {
				null = true
				break
			}
			vals[i] = lrow[kp.l]
		}
		if null {
			continue
		}
		slots, err := ctx.db.lookupIndexJoinSlots(meta.t, schemaCols, vals)
		if err != nil {
			return false, nil, err
		}
		for _, s := range slots {
			candidateSet[s] = struct{}{}
		}
	}
	if len(candidateSet) == 0 || uint64(len(candidateSet)) >= meta.t.SlotCount() {
		// No candidates (empty matches) still benefits from skipping the scan;
		// if every slot matched, fall back to the normal full scan/hash join.
		if len(candidateSet) == 0 {
			if ctx.wantOrigins {
				return true, &relation{cols: meta.rel.cols}, nil
			}
			// No candidate rows -> inner join yields nothing; left join needs
			// only null-extended left rows. Let normal path handle left join if
			// not inner to keep logic simple.
			if strings.Contains(strings.ToUpper(j.JoinType), "LEFT") {
				return false, nil, nil
			}
			slots := []uint64(nil)
			rel, err := ctx.materializeBaseSlots(meta, slots)
			return true, rel, err
		}
		return false, nil, nil
	}
	slots := make([]uint64, 0, len(candidateSet))
	for s := range candidateSet {
		slots = append(slots, s)
	}
	sort.Slice(slots, func(i, j int) bool { return slots[i] < slots[j] })
	rel, err := ctx.materializeBaseSlots(meta, slots)
	if err != nil {
		return false, nil, err
	}
	if ctx.db.core != nil {
		ctx.db.core.joinIndexLoops.Add(1)
	}
	return true, rel, nil
}

// JoinOptimizerStats returns cumulative join-strategy counters: index nested
// loop joins chosen and hash joins executed.
func (db *DB) JoinOptimizerStats() (indexLoops, hashJoins int64) {
	return db.core.joinIndexLoops.Load(), db.core.joinHashJoins.Load()
}
