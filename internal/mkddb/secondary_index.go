package mkddb

import (
	"bytes"
	"sort"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

type indexCond struct {
	Pos int
	Op  string // =, >=, >, <=, <
	Key query.Expr
}

type secondaryIndexEntry struct {
	vals []any
	slot uint64
}

// secondaryIndexes returns column tuples for non-unique metadata indexes
// (single-column and composite). Unique/PK columns use the HashIndex instead.
func secondaryIndexes(s *Schema) [][]*Column {
	seen := map[string]bool{}
	var out [][]*Column
	for _, idx := range s.Indexes {
		if idx.Unique || idx.Fulltext || idx.Spatial || len(idx.Columns) == 0 || indexHasSpecialParts(idx) {
			continue
		}
		cols := make([]*Column, 0, len(idx.Columns))
		valid := true
		names := make([]string, 0, len(idx.Columns))
		for _, rawName := range idx.Columns {
			name := strings.ToLower(rawName)
			col := s.ColumnByName(name)
			if col == nil {
				valid = false
				break
			}
			cols = append(cols, col)
			names = append(names, name)
		}
		if !valid {
			continue
		}
		key := strings.Join(names, ",")
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, cols)
	}
	return out
}

func cmpSecondaryValue(a, b any) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}
	c, hasNull, err := compareSQL(a, b)
	if err != nil || hasNull {
		return strings.Compare(normSecondaryString(a), normSecondaryString(b))
	}
	return c
}

func normSecondaryString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return ""
	}
}

func cmpSecondaryValueTyped(a, b any, c *Column) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}
	if c != nil {
		a = coerceIndexKeyForColumn(c, a)
		b = coerceIndexKeyForColumn(c, b)
	}
	if c != nil && isEnumOrSetType(c.Type) {
		na, oka := enumNumericValue(c.Type, a)
		nb, okb := enumNumericValue(c.Type, b)
		if oka && okb {
			if cmp, hasNull, err := compareSQL(na, nb); err == nil && !hasNull {
				return cmp
			}
		}
	}
	return cmpSecondaryValue(a, b)
}

// coerceIndexKeyForColumn normalizes a constant key used by an index lookup to
// the same internal representation as the stored column value. DATE/DATETIME
// columns are stored as int64 days/microseconds while SQL literals arrive as
// strings; comparing those directly silently rejects every candidate.
func coerceIndexKeyForColumn(c *Column, v any) any {
	if c == nil || v == nil {
		return v
	}
	if c.Type.Kind != TypeDate && c.Type.Kind != TypeDateTime {
		return v
	}
	switch x := v.(type) {
	case string:
		if conv, ok := coerceToColumnType(c.Type, x); ok {
			return conv
		}
	case []byte:
		if conv, ok := coerceToColumnType(c.Type, string(x)); ok {
			return conv
		}
	}
	return v
}

func cmpSecondaryTupleTyped(a, b []any, cols []*Column) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		var col *Column
		if i < len(cols) {
			col = cols[i]
		}
		if c := cmpSecondaryValueTyped(a[i], b[i], col); c != 0 {
			return c
		}
	}
	return 0
}

func cmpSecondaryTuple(a, b []any) int {
	return cmpSecondaryTupleTyped(a, b, nil)
}

func condMatchesValueTyped(v, key any, op string, c *Column) bool {
	cmp := cmpSecondaryValueTyped(v, key, c)
	switch op {
	case "=":
		vNULL := v == nil
		kNULL := key == nil
		return !vNULL && !kNULL && cmp == 0
	case ">=":
		return v != nil && key != nil && cmp >= 0
	case ">":
		return v != nil && key != nil && cmp > 0
	case "<=":
		return v != nil && key != nil && cmp <= 0
	case "<":
		return v != nil && key != nil && cmp < 0
	}
	return true
}

func cmpEncodedBound(c *Column, a, b []byte) int {
	if c != nil && isEnumOrSetType(c.Type) {
		return bytes.Compare(a, b)
	}
	return cmpSecondaryValue(a, b)
}

func specColAt(spec *indexKeySpec, pos int) *Column {
	if spec == nil || pos < 0 || pos >= len(spec.cols) {
		return nil
	}
	return spec.cols[pos]
}

func secondaryIndexCacheKey(cols []*Column) string {
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = strings.ToLower(c.Name)
	}
	return strings.Join(names, ",")
}

// secondaryIndexForLocked returns (or builds on first use) a persisted base
// B+tree with an incremental delta overlay for a non-unique metadata index.
// Write-sequence validation catches missed maintenance or rollback and falls
// back to a full rebuild; oversized deltas force a one-time compaction rebuild.
func (db *DB) secondaryIndexForLocked(table string, cols []*Column) (*secondaryIndexCache, error) {
	if db.isTempTable(table) {
		return nil, nil
	}
	t := db.tableOrNil(table)
	if t == nil || len(cols) == 0 {
		return nil, nil
	}
	s := t.Schema
	ci := make([]int, len(cols))
	for i, col := range cols {
		ci[i] = s.ColumnIndex(col.Name)
		if ci[i] < 0 {
			return nil, nil
		}
	}
	key := secondaryIndexCacheKey(cols)
	gen := db.tableGenValue(table)
	targetVersion := db.cacheStateVersion()
	db.secIdxMu.Lock()
	defer db.secIdxMu.Unlock()
	if db.secIdx == nil {
		db.secIdx = map[string]map[string]*secondaryIndexCache{}
	}
	storeFresh := func(c *secondaryIndexCache) *secondaryIndexCache {
		if db.secIdx[table] == nil {
			db.secIdx[table] = map[string]*secondaryIndexCache{}
		}
		c.liveTable = t
		if t.snapshotBase != nil {
			c.liveTable = t.snapshotBase
		}
		if old := db.secIdx[table][key]; old != nil {
			db.closeSecondaryIndexCache(old)
		}
		db.secIdx[table][key] = c
		return c
	}
	if db.snapshotPinned {
		pinKey := table + "\x00" + key
		if c := db.pinSecCache[pinKey]; c != nil {
			return c, nil
		}
		base := t.snapshotBase
		if c := db.secIdx[table][key]; c != nil && c.spec == nil {
			c.mu.Lock()
			valid := c.schemaHash == s.SchemaHash && c.colsKey == key && db.pinnedSecondaryCacheCurrent(c, base, table)
			if valid {
				c.tableName, c.liveTable = table, base
			}
			c.mu.Unlock()
			if valid {
				return c, nil
			}
		}
		if base != nil && base.applyMu.TryLock() {
			defer base.applyMu.Unlock()
			if db.versionSnapshot() == targetVersion && db.activeTxCount() == 0 {

				path := secondaryBTreePath(db.dir, table, cols)
				cache := db.tryLoadPersistedSecondaryCacheLocked(table, cols, base, s, gen, key, path)
				if cache == nil {
					var err error
					cache, err = db.buildSecondaryIndexCacheLocked(table, cols, base, s, ci, gen, key)
					if err != nil {
						return nil, err
					}
				}
				cache.stateVersion = targetVersion
				return storeFresh(cache), nil
			}
		}
		return db.pinnedSecondaryCacheLocked(table, cols)
	}

	if m := db.secIdx[table]; m != nil {
		if c := m[key]; c != nil && c.spec == nil {
			curSeq := t.WriteSeq()
			c.mu.Lock()
			valid := !c.closed && c.schemaHash == s.SchemaHash && c.colsKey == key && c.writeSeq == curSeq
			if valid {
				c.tableName, c.liveTable = table, t
			}
			c.mu.Unlock()
			if valid {
				return c, nil
			}
			db.closeSecondaryIndexCache(c)
			delete(m, key)
		}
	}
	path := secondaryBTreePath(db.dir, table, cols)
	if loaded := db.tryLoadPersistedSecondaryCacheLocked(table, cols, t, s, gen, key, path); loaded != nil {
		loaded.stateVersion = targetVersion
		return storeFresh(loaded), nil
	}
	cache, err := db.buildSecondaryIndexCacheLocked(table, cols, t, s, ci, gen, key)
	if err != nil {
		return nil, err
	}
	cache.stateVersion = targetVersion
	return storeFresh(cache), nil
}

func (db *DB) storePinnedSecondaryCache(key string, c *secondaryIndexCache) *secondaryIndexCache {
	if db.pinSecCache == nil {
		db.pinSecCache = make(map[string]*secondaryIndexCache)
	}
	c.snapshotLocal = true
	db.pinSecCache[key] = c
	return c
}

// pinnedSecondaryCacheLocked builds a private tree from snapshot-visible rows.
// db.secIdxMu protects both the shared map and this snapshot's private map.
func (db *DB) pinnedSecondaryCacheLocked(table string, cols []*Column) (*secondaryIndexCache, error) {
	key := secondaryIndexCacheKey(cols)
	pinKey := table + "\x00" + key
	if c := db.pinSecCache[pinKey]; c != nil {
		return c, nil
	}
	t := db.tableOrNil(table)
	if t == nil {
		return nil, nil
	}
	s := t.Schema
	ci := make([]int, len(cols))
	for i, col := range cols {
		ci[i] = s.ColumnIndex(col.Name)
		if ci[i] < 0 {
			return nil, nil
		}
	}
	c, err := db.buildSecondaryIndexCacheLocked(table, cols, t, s, ci, db.tableGenValue(table), key)
	if err != nil {
		return nil, err
	}
	return db.storePinnedSecondaryCache(pinKey, c), nil
}

// c.mu protects the cached sequence and the last statement's generation.
func (db *DB) pinnedSecondaryCacheCurrent(c *secondaryIndexCache, t *Table, table string) bool {
	if c.closed || t == nil || c.stateVersion > db.pinnedVersion || c.writeSeq != t.WriteSeq() ||
		db.activeTxCount() != 0 || db.versionSnapshot() != db.pinnedVersion {
		return false
	}
	// Simple writes bump the table generation after all their index changes.
	// A statement that has only just taken applyMu can still serve the prior
	// complete cache while it prepares its rows.
	if !c.maintenance || db.tableGenValue(table) != c.maintenanceGen {
		return true
	}
	if !t.applyMu.TryLock() {
		return false
	}
	defer t.applyMu.Unlock()
	return c.writeSeq == t.WriteSeq() && db.activeTxCount() == 0 && db.versionSnapshot() == db.pinnedVersion
}

// Validate again under the read lock: a join or a batched probe may still hold
// a shared cache handle acquired before a concurrent writer advanced it.
func (db *DB) lockSecondaryIndexRead(c *secondaryIndexCache) (*secondaryIndexCache, error) {
	c.mu.RLock()
	if !db.snapshotPinned || c.snapshotLocal {
		if c.closed {
			c.mu.RUnlock()
			return nil, nil
		}
		return c, nil
	}
	t, table, cols := c.liveTable, c.tableName, c.cols
	if db.pinnedSecondaryCacheCurrent(c, t, table) {
		return c, nil
	}
	c.mu.RUnlock()
	db.secIdxMu.Lock()
	local, err := db.pinnedSecondaryCacheLocked(table, cols)
	db.secIdxMu.Unlock()
	if err != nil || local == nil {
		return nil, err
	}
	local.mu.RLock()
	return local, nil
}

// specialIndexCacheLocked builds (or reuses) the generation-invalidated sorted
// cache for a functional or prefix index. Keys are evaluated per row from the
// indexed expressions / truncated column values; there is no fixed-width
// B-tree sidecar for computed keys.
func (db *DB) specialIndexCacheLocked(table string, spec *indexKeySpec) (*secondaryIndexCache, error) {
	if db == nil || spec == nil || !spec.special {
		return nil, nil
	}
	if db.isTempTable(table) {
		return nil, nil
	}
	t := db.tableOrNil(table)
	if t == nil {
		return nil, nil
	}
	s := t.Schema
	gen := db.tableGenValue(table)
	db.secIdxMu.Lock()
	defer db.secIdxMu.Unlock()
	if db.secIdx == nil {
		db.secIdx = map[string]map[string]*secondaryIndexCache{}
	}
	if m := db.secIdx[table]; m != nil {
		if c := m[spec.key]; c != nil && c.gen == gen && c.spec != nil {
			return c, nil
		}
	}
	cache := &secondaryIndexCache{gen: gen, spec: spec}
	err := t.Scan(func(slot uint64, raw []byte) error {
		if raw[0] != StatusLive {
			return nil
		}
		vals, err := DecodeRow(s, raw)
		if err != nil {
			return err
		}
		key, err := db.evalSpecKeys(s, spec, vals)
		if err != nil {
			return err
		}
		cache.entries = append(cache.entries, secondaryIndexEntry{vals: key, slot: slot})
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.SliceStable(cache.entries, func(i, j int) bool {
		c := cmpSecondaryTupleTyped(cache.entries[i].vals, cache.entries[j].vals, spec.cols)
		if c != 0 {
			return c < 0
		}
		return cache.entries[i].slot < cache.entries[j].slot
	})
	if db.secIdx[table] == nil {
		db.secIdx[table] = map[string]*secondaryIndexCache{}
	}
	db.secIdx[table][spec.key] = cache
	return cache, nil
}

func (db *DB) secondaryIndexForMetaLocked(table string, spec *indexKeySpec) (*secondaryIndexCache, error) {
	if spec == nil {
		return nil, nil
	}
	if spec.special {
		return db.specialIndexCacheLocked(table, spec)
	}
	return db.secondaryIndexForLocked(table, spec.cols)
}

func (db *DB) specialIndexSlots(plan *Plan, spec *indexKeySpec, params []any) ([]uint64, error) {
	cache, err := db.specialIndexCacheLocked(plan.Schema.Name, spec)
	if err != nil || cache == nil || len(cache.entries) == 0 {
		return nil, err
	}
	conds := plan.IndexConds
	if len(conds) == 0 {
		slots := make([]uint64, 0, len(cache.entries))
		for _, e := range cache.entries {
			slots = append(slots, e.slot)
		}
		if plan.ReverseIndexScan {
			for i, j := 0, len(slots)-1; i < j; i, j = i+1, j-1 {
				slots[i], slots[j] = slots[j], slots[i]
			}
		}
		return slots, nil
	}
	evalKeys := make([]any, len(conds))
	likeLits := make([]string, len(conds))
	for i, c := range conds {
		v, err := evalConst(c.Key, params)
		if err != nil {
			return nil, err
		}
		if c.Op == "like_prefix" {
			likeLits[i], _ = likePatternLiteralPrefix(stringSQL(v))
			evalKeys[i] = v
			continue
		}
		if v == nil {
			return nil, nil
		}
		if c.Pos >= 0 && c.Pos < len(spec.prefixes) && spec.prefixes[c.Pos] > 0 {
			v = prefixTruncate(v, spec.prefixes[c.Pos])
		}
		if c.Pos >= 0 && c.Pos < len(spec.cols) && spec.cols[c.Pos] != nil {
			v = coerceIndexKeyForColumn(spec.cols[c.Pos], v)
		}
		evalKeys[i] = v
	}
	slots := make([]uint64, 0, len(cache.entries)/8+1)
	for _, entry := range cache.entries {
		match := true
		for i, c := range conds {
			if c.Pos < 0 || c.Pos >= len(entry.vals) {
				match = false
				break
			}
			if c.Op == "like_prefix" {
				if evalKeys[i] == nil || !likePrefixEntryValue(entry.vals[c.Pos], likeLits[i]) {
					match = false
					break
				}
				continue
			}
			op := c.Op
			if c.Pos < len(spec.prefixes) && spec.prefixes[c.Pos] > 0 {
				// Prefix-truncated ordering can only prove a relaxed bound;
				// the residual WHERE predicate performs the exact comparison.
				if op == ">" {
					op = ">="
				} else if op == "<" {
					op = "<="
				}
			}
			if !condMatchesValueTyped(entry.vals[c.Pos], evalKeys[i], op, specColAt(spec, c.Pos)) {
				match = false
				break
			}
		}
		if match {
			slots = append(slots, entry.slot)
		}
	}
	if plan.ReverseIndexScan {
		for i, j := 0, len(slots)-1; i < j; i, j = i+1, j-1 {
			slots[i], slots[j] = slots[j], slots[i]
		}
	}
	return slots, nil
}

func condMatchesValue(v, key any, op string) bool {
	cmp := cmpSecondaryValue(v, key)
	switch op {
	case "=":
		vNULL := v == nil
		kNULL := key == nil
		return !vNULL && !kNULL && cmp == 0
	case ">=":
		return v != nil && key != nil && cmp >= 0
	case ">":
		return v != nil && key != nil && cmp > 0
	case "<=":
		return v != nil && key != nil && cmp <= 0
	case "<":
		return v != nil && key != nil && cmp < 0
	}
	return true
}

// buildIndexTupleBounds computes fixed-width low/high tuple bounds for a
// leading equality/range condition prefix, plus the evaluated condition keys.
func buildIndexTupleBounds(cols []*Column, conds []indexCond, params []any) (low, high []byte, keys []any, ok bool, err error) {
	keyLen := indexTupleKeyLen(cols)
	low = make([]byte, keyLen)
	high = make([]byte, keyLen)
	for i := range high {
		high[i] = 0xff
	}
	keys = make([]any, len(conds))
	type rangeBound struct {
		enc  []byte
		op   string
		have bool
	}
	lower := make([]rangeBound, len(cols))
	upper := make([]rangeBound, len(cols))
	eqEnc := make([][]byte, len(cols))
	colOff := make([]int, len(cols))
	off := 0
	for i, c := range cols {
		colOff[i] = off
		off += columnKeyLen(c)
	}
	for i, cond := range conds {
		v, e := evalConst(cond.Key, params)
		if e != nil {
			return nil, nil, nil, false, e
		}
		if v == nil {
			return nil, nil, nil, false, nil
		}
		if cond.Pos >= 0 && cond.Pos < len(cols) {
			v = coerceIndexKeyForColumn(cols[cond.Pos], v)
		}
		keys[i] = v
		if cond.Pos < 0 || cond.Pos >= len(cols) {
			continue
		}
		enc := encodeIndexValue(cols[cond.Pos], v)
		switch cond.Op {
		case "=":
			eqEnc[cond.Pos] = enc
		case ">", ">=":
			if !lower[cond.Pos].have || cmpEncodedBound(cols[cond.Pos], enc, lower[cond.Pos].enc) > 0 {
				lower[cond.Pos] = rangeBound{enc: enc, op: cond.Op, have: true}
			}
		case "<", "<=":
			if !upper[cond.Pos].have || cmpEncodedBound(cols[cond.Pos], enc, upper[cond.Pos].enc) < 0 {
				upper[cond.Pos] = rangeBound{enc: enc, op: cond.Op, have: true}
			}
		}
	}
	for p, c := range cols {
		n := columnKeyLen(c)
		if eqEnc[p] != nil {
			copy(low[colOff[p]:colOff[p]+n], eqEnc[p])
			copy(high[colOff[p]:colOff[p]+n], eqEnc[p])
			continue
		}
		if lower[p].have {
			copy(low[colOff[p]:colOff[p]+n], lower[p].enc)
		}
		if upper[p].have {
			copy(high[colOff[p]:colOff[p]+n], upper[p].enc)
		}
		if lower[p].have || upper[p].have {
			break
		}
	}
	return low, high, keys, true, nil
}

// secondaryIndexScanBounds prepares a seek window and the exact residual
// checks for constraints that cannot all be represented by the window.
func secondaryIndexScanBounds(cols []*Column, conds []indexCond, params []any) (low, high []byte, matches func([]byte) bool, err error) {
	low, high, keys, ok, err := buildIndexTupleBounds(cols, conds, params)
	if err != nil || !ok {
		return nil, nil, nil, err
	}
	colOff := make([]int, len(cols))
	off := 0
	for i, col := range cols {
		colOff[i] = off
		off += columnKeyLen(col)
	}
	condEnc := make([][]byte, len(conds))
	for i, cd := range conds {
		if cd.Pos < 0 || cd.Pos >= len(cols) {
			return nil, nil, nil, nil
		}
		condEnc[i] = encodeIndexValue(cols[cd.Pos], keys[i])
	}
	return low, high, func(tuple []byte) bool {
		return tupleIndexCondMatches(tuple, cols, conds, condEnc, colOff)
	}, nil
}

// inSlots probes the ordered composite index once for the entire leading IN
// list. Prepare all leaf offsets before reading leaf records, then match the
// delta overlay once across all probes.
func (oi *CompositeOrderedIndex) inSlots(plan *Plan, params []any) ([]uint64, error) {
	type probe struct {
		low, high []byte
		matches   func([]byte) bool
	}
	prefixLen := columnKeyLen(oi.cols[0])
	probes := make([]probe, 0, len(plan.CompositeInExprs))
	byPrefix := make(map[string]int, len(plan.CompositeInExprs))
	conds := make([]indexCond, 1+len(plan.CompositeInTailConds))
	copy(conds[1:], plan.CompositeInTailConds)
	for _, expr := range plan.CompositeInExprs {
		v, err := evalConst(expr, params)
		if err != nil || v == nil {
			continue
		}
		conds[0] = indexCond{Pos: 0, Op: "=", Key: &query.Literal{Value: v}}
		low, high, matches, err := secondaryIndexScanBounds(oi.cols, conds, params)
		if err != nil {
			return nil, err
		}
		if matches == nil {
			continue
		}
		prefix := string(low[:prefixLen])
		if _, seen := byPrefix[prefix]; !seen {
			byPrefix[prefix] = len(probes)
			probes = append(probes, probe{low, high, matches})
		}
	}
	if len(probes) == 0 {
		return nil, nil
	}

	c, err := oi.db.lockSecondaryIndexRead(oi.cache)
	if err != nil || c == nil {
		return nil, err
	}
	defer c.mu.RUnlock()
	var slots []uint64
	var ordered []btreeEntry
	add := func(tuple []byte, slot uint64) {
		if plan.IndexOrder {
			ordered = append(ordered, btreeEntry{tuple: append([]byte(nil), tuple...), slot: slot})
		} else {
			slots = append(slots, slot)
		}
	}
	matchAny := func(tuple []byte, slot uint64) {
		if i, ok := byPrefix[string(tuple[:prefixLen])]; ok && probes[i].matches(tuple) {
			add(tuple, slot)
		}
	}
	if tree := c.tree; tree != nil {
		const batchSize = 128
		var leaves [batchSize]uint32
		target := make([]byte, tree.recSize)
		for start := 0; start < len(probes); start += batchSize {
			batch := probes[start:min(start+batchSize, len(probes))]
			for i, p := range batch {
				copy(target, p.low)
				leaves[i] = tree.seekLeafPage(target)
			}
			tree.prefetchLeaves(leaves[:len(batch)], len(batch) > 1)
			for i, p := range batch {
				copy(target, p.low)
				err := tree.rangeIterFrom(leaves[i], p.low, p.high, target, func(tuple []byte, slot uint64) error {
					if _, changed := c.deltaBySlot[slot]; !changed && p.matches(tuple) {
						add(tuple, slot)
					}
					return nil
				})
				if err != nil {
					return nil, err
				}
			}
		}
	} else {
		for _, entry := range c.entries {
			if _, changed := c.deltaBySlot[entry.slot]; !changed {
				matchAny(encodeIndexTuple(oi.cols, entry.vals), entry.slot)
			}
		}
	}
	for slot, pending := range c.deltaBySlot {
		if d := pending.last; d.insert {
			matchAny(d.encodedTuple(oi.cols), slot)
		}
	}
	if plan.IndexOrder {
		sort.Slice(ordered, func(i, j int) bool {
			cmp := bytes.Compare(ordered[i].tuple, ordered[j].tuple)
			if cmp == 0 {
				return ordered[i].slot < ordered[j].slot
			}
			if plan.ReverseIndexScan {
				return cmp > 0
			}
			return cmp < 0
		})
		slots = make([]uint64, len(ordered))
		for i, e := range ordered {
			slots[i] = e.slot
		}
	} else {
		sortSlots(slots)
	}
	return slots, nil
}

func (db *DB) secondaryIndexSlots(plan *Plan, params []any) ([]uint64, error) {
	if plan.IndexKeySpec != nil && plan.IndexKeySpec.special {
		return db.specialIndexSlots(plan, plan.IndexKeySpec, params)
	}
	cols := plan.IndexCols
	if len(cols) == 0 && plan.IndexCol != nil {
		cols = []*Column{plan.IndexCol}
	}
	conds := plan.IndexConds
	if len(conds) == 0 && plan.IndexCol != nil && len(plan.RangeConds) > 0 {
		for _, rc := range plan.RangeConds {
			conds = append(conds, indexCond{Pos: 0, Op: rc.Op, Key: rc.Key})
		}
	}
	cache, err := db.secondaryIndexForLocked(plan.Schema.Name, cols)
	if err != nil || cache == nil {
		return nil, err
	}
	entries, err := db.secondaryIndexQueryEntries(cache, cols, conds, params, plan.ReverseIndexScan)
	if err != nil {
		return nil, err
	}
	slots := make([]uint64, 0, len(entries))
	for _, e := range entries {
		slots = append(slots, e.slot)
	}
	return slots, nil
}
