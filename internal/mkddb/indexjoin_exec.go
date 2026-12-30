package mkddb

import (
	"sort"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

func (meta *rightTableMeta) schemaColName(relIdx int) (string, bool) {
	if meta == nil || meta.s == nil {
		return "", false
	}
	schemaIdx := relIdx
	if meta.idx != nil {
		if relIdx < 0 || relIdx >= len(meta.idx) {
			return "", false
		}
		schemaIdx = meta.idx[relIdx]
	}
	if schemaIdx < 0 || schemaIdx >= len(meta.s.Columns) {
		return "", false
	}
	return strings.ToLower(meta.s.Columns[schemaIdx].Name), true
}

func (meta *rightTableMeta) relColIndexBySchema(name string) int {
	if meta == nil {
		return -1
	}
	ln := strings.ToLower(name)
	for i := range meta.rel.cols {
		if sn, ok := meta.schemaColName(i); ok && sn == ln {
			return i
		}
	}
	return -1
}

// materializeCoveringMeta reads a base-table relation entirely from an index
// whose tuple covers every needed column, applying pushed predicates on the
// decoded tuples instead of reading fixed-width table rows.
func (ctx *evalCtx) materializeCoveringMeta(meta *rightTableMeta, pushed []query.Expr, markRawFiltered bool) (*relation, bool, error) {
	if ctx == nil || ctx.db == nil || meta == nil || meta.s == nil || meta.t == nil || len(meta.keep) == 0 {
		return nil, false, nil
	}
	choice := chooseCoveringIndex(ctx.db, meta.s.Name, meta.s, meta.keep, pushed, ctx.params)
	if choice == nil {
		return nil, false, nil
	}
	colPos := make(map[string]int, len(choice.cols))
	for i, c := range choice.cols {
		colPos[strings.ToLower(c.Name)] = i
	}
	rel := &relation{cols: meta.rel.cols}
	relPos := make([]int, len(meta.rel.cols))
	for j := range meta.rel.cols {
		sn, ok := meta.schemaColName(j)
		if !ok {
			return nil, false, nil
		}
		p, ok := colPos[sn]
		if !ok {
			return nil, false, nil
		}
		relPos[j] = p
	}
	// If pushed predicates reference columns not present in the pruned
	// relation, fall back to the regular row path (which has the same
	// projection, but this guards malformed external callers).
	if len(pushed) > 0 {
		neededWhere := map[string]bool{}
		for _, c := range pushed {
			collectExprColumnNames(c, neededWhere)
		}
		for name := range neededWhere {
			found := false
			for j := range meta.rel.cols {
				sn, _ := meta.schemaColName(j)
				if sn == name {
					found = true
					break
				}
			}
			if !found {
				return nil, false, nil
			}
		}
	}
	cache, err := ctx.db.secondaryIndexForLocked(meta.s.Name, choice.cols)
	if err != nil {
		return nil, true, err
	}
	if cache == nil {
		return nil, false, nil
	}
	entries, err := ctx.db.secondaryIndexQueryEntries(cache, choice.cols, choice.conds, ctx.params, false)
	if err != nil {
		return nil, true, err
	}
	ctx.db.noteIndexCandidateSlots(int64(len(entries)))
	var rc *rowCtx
	var env *evalCtx
	if len(pushed) > 0 {
		rc = &rowCtx{rel: rel, idx: -1}
		env = ctx.withRow(rc)
	}
	vals := make([]any, len(meta.rel.cols))
	for ei := range entries {
		ent := &entries[ei]
		for j, pos := range relPos {
			if pos >= 0 && pos < len(ent.vals) {
				vals[j] = ent.vals[pos]
			} else {
				vals[j] = nil
			}
		}
		if len(pushed) > 0 {
			rc.vals = vals
			ok := true
			for _, conj := range pushed {
				v, eerr := evalE(env, conj)
				if eerr != nil {
					return nil, true, eerr
				}
				truth, terr := truthySQL(v)
				if terr != nil {
					return nil, true, terr
				}
				if !truth {
					ok = false
					break
				}
			}
			if !ok {
				if markRawFiltered {
					ctx.db.noteRowsRawFiltered()
				}
				continue
			}
		}
		row := make([]any, len(vals))
		copy(row, vals)
		rel.rows = append(rel.rows, row)
		if ctx.wantOrigins {
			rel.origins = append(rel.origins, []rowOrigin{{Alias: meta.alias, Table: meta.s.Name, Slot: ent.slot}})
		}
	}
	ctx.db.noteRelationRows(int64(len(rel.rows)))
	return rel, true, nil
}

// materializeCoveringBase is the base-table variant used by evalTableName and
// evalFilteredTableSourceMode.
func (ctx *evalCtx) materializeCoveringBase(t *Table, s *Schema, alias string, keep map[string]bool, where query.Expr) (*relation, bool, error) {
	if ctx == nil || ctx.db == nil || t == nil || s == nil || len(keep) == 0 {
		return nil, false, nil
	}
	idx := pruningIndices(s, keep)
	if idx == nil {
		// keep may contain all columns; still coverable if all are in an index.
		idx = make([]int, 0, len(s.Columns))
		for i := range s.Columns {
			if keep[strings.ToLower(s.Columns[i].Name)] {
				idx = append(idx, i)
			}
		}
	}
	rel := &relation{cols: schemaRelColumnsFor(s, alias, keep)}
	for i := range rel.cols {
		rel.cols[i].Table = alias
		if rel.cols[i].OrgTable == "" {
			rel.cols[i].OrgTable = strings.ToLower(s.Name)
		}
	}
	meta := &rightTableMeta{t: t, s: s, alias: alias, rel: rel, keep: keep, idx: idx}
	var pushed []query.Expr
	if where != nil {
		pushed = flattenAnd(where)
	}
	return ctx.materializeCoveringMeta(meta, pushed, false)
}

// indexJoinProbe is a prepared equality-lookup plan for the right side of an
// index nested-loop join. Index handles are resolved once; each probe only
// encodes the left key and reads matching index tuples/rows.
type indexJoinProbe struct {
	meta *rightTableMeta
	kind joinIndexKind
	keys []joinKeyPair // l = left column index, r = right relation column index
	// residual ON conjuncts not consumed by the probe equality keys.
	residual []query.Expr

	hashCol   *Column
	hashIdx   *HashIndex
	rowidCol  *Column
	cols      []*Column // ordered/composite index columns
	group     []string
	prefixLen int
	cache     *secondaryIndexCache
	keyConds  []indexCond
	keyLits   []*query.Literal

	cover    bool
	coverPos []int // per right relation col -> index column position (or -1)

	// Reusable probe scratch buffers to avoid per-row/per-probe allocations.
	colOffsets   []int
	colLens      []int
	keyLen       int
	lowBuf       []byte
	highBuf      []byte
	lowTarget    []byte
	rawBuf       []byte
	valsBuf      []any
	keyValsBuf   []any
	slotScratch  []uint64
	tupleScratch []byte
}

func (t *Table) readRowIntoBuffer(buf []byte, slot uint64) ([]byte, error) {
	if t.snapshotBase != nil {
		b := t.snapshotBase
		b.mu.RLock()
		defer b.mu.RUnlock()
		if slot >= b.slotCount {
			return nil, nil
		}
		w := b.Schema.RowWidth
		if len(buf) < w {
			buf = make([]byte, w)
		} else {
			buf = buf[:w]
		}
		off := b.SlotOffset(slot)
		if b.Inst.Hook != nil {
			b.Inst.Hook(off, w)
		}
		if b.mmapOK && int(off)+w <= b.mmapLen {
			copy(buf, b.mmap[int(off):int(off)+w])
		} else if _, err := b.dataFile.ReadAt(buf, off); err != nil {
			return nil, err
		}
		if old := b.snapshotOldRowLocked(slot, buf, t.snapshotVersion); old != nil && len(old) == w && &old[0] != &buf[0] {
			copy(buf, old)
		}
		return buf, nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if slot >= t.slotCount {
		return nil, nil
	}
	w := t.Schema.RowWidth
	if len(buf) < w {
		buf = make([]byte, w)
	} else {
		buf = buf[:w]
	}
	off := t.SlotOffset(slot)
	if t.Inst.Hook != nil {
		t.Inst.Hook(off, w)
	}
	if t.mmapOK && int(off)+w <= t.mmapLen {
		if t.perfCore != nil {
			t.perfCore.noteBufRead(true)
		}
		copy(buf, t.mmap[int(off):int(off)+w])
		return buf, nil
	}
	if _, err := t.dataFile.ReadAt(buf, off); err != nil {
		return nil, err
	}
	if t.perfCore != nil {
		t.perfCore.noteBufRead(false)
	}
	return buf, nil
}

func decodePrunedRowBuf(s *Schema, raw []byte, idx []int, buf []any) ([]any, error) {
	n := len(s.Columns)
	if idx != nil {
		n = len(idx)
	}
	if len(buf) != n {
		buf = make([]any, n)
	}
	if idx == nil {
		for i := range s.Columns {
			v, err := DecodeColumn(s, i, raw)
			if err != nil {
				return nil, err
			}
			buf[i] = v
		}
		return buf, nil
	}
	for j, ci := range idx {
		v, err := DecodeColumn(s, ci, raw)
		if err != nil {
			return nil, err
		}
		buf[j] = v
	}
	return buf, nil
}

type probeCandidate struct {
	kind    joinIndexKind
	keys    []joinKeyPair
	cols    []*Column
	group   []string
	hashCol *Column
	hashIdx *HashIndex
	rowid   bool
	cover   bool
	score   float64
	prefix  int
}

func buildIndexJoinProbe(ctx *evalCtx, j *query.JoinedTable, pairs []joinKeyPair, left *relation, meta *rightTableMeta) (*indexJoinProbe, error) {
	if ctx == nil || ctx.db == nil || meta == nil || meta.s == nil || meta.t == nil || len(left.rows) == 0 {
		return nil, nil
	}
	// Extract candidate equality keys from USING pairs or simple ON
	// column=column conjuncts, preserving the source ON conjunct for residual
	// construction.
	var allKeys []joinKeyPair
	var keyConj []query.Expr
	if len(pairs) > 0 {
		allKeys = append(allKeys, pairs...)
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
			if !ok1 || !ok2 || s1 == s2 {
				continue
			}
			var kp joinKeyPair
			if s1 == 0 {
				kp = joinKeyPair{l: i1, r: i2}
			} else {
				kp = joinKeyPair{l: i2, r: i1}
			}
			allKeys = append(allKeys, kp)
			keyConj = append(keyConj, conj)
		}
	}
	filterKeys := func() ([]joinKeyPair, []query.Expr) {
		ks := allKeys[:0:0]
		cs := keyConj[:0:0]
		for i, kp := range allKeys {
			if kp.l < 0 || kp.l >= len(left.cols) || kp.r < 0 || kp.r >= len(meta.rel.cols) {
				continue
			}
			ks = append(ks, kp)
			if i < len(keyConj) {
				cs = append(cs, keyConj[i])
			}
		}
		return ks, cs
	}
	allKeys, keyConj = filterKeys()
	if len(allKeys) == 0 {
		return nil, nil
	}
	// Resolve schema column names for each right relation key index.
	rightSchemaName := make([]string, len(allKeys))
	for i, kp := range allKeys {
		sn, ok := meta.schemaColName(kp.r)
		if !ok {
			return nil, nil
		}
		rightSchemaName[i] = sn
	}
	keyBySchema := map[string]int{}
	for i, sn := range rightSchemaName {
		if _, exists := keyBySchema[sn]; !exists {
			keyBySchema[sn] = i
		}
	}
	makeCover := func(cols []*Column) (bool, []int) {
		if !joinIndexCovers(meta.keep, cols) {
			return false, nil
		}
		pos := make(map[string]int, len(cols))
		for i, c := range cols {
			pos[strings.ToLower(c.Name)] = i
		}
		cp := make([]int, len(meta.rel.cols))
		for j := range meta.rel.cols {
			sn, ok := meta.schemaColName(j)
			if !ok {
				return false, nil
			}
			p, ok := pos[sn]
			if !ok {
				return false, nil
			}
			cp[j] = p
		}
		return true, cp
	}
	var best *probeCandidate
	consider := func(c probeCandidate) {
		overhead, _ := indexProbeCosts(c.kind, c.cover)
		c.score = overhead
		if c.cover {
			c.score *= 0.6
		}
		if c.kind == joinIndexRowid || c.kind == joinIndexUnique {
			c.score *= 0.5
		}
		if best == nil || c.score < best.score || (c.score == best.score && c.prefix > best.prefix) {
			cp := c
			best = &cp
		}
	}
	// Direct rowid PK probe.
	if meta.s.PKMode == "rowid" && meta.s.PrimaryKey != "" {
		sn, _ := meta.schemaColName(0)
		_ = sn
		if ki, ok := keyBySchema[strings.ToLower(meta.s.PrimaryKey)]; ok {
			kp := allKeys[ki]
			col := meta.s.ColumnByName(meta.s.PrimaryKey)
			if col != nil {
				cover, cp := makeCover([]*Column{col})
				consider(probeCandidate{kind: joinIndexRowid, keys: []joinKeyPair{kp}, cols: []*Column{col}, rowid: true, cover: cover, prefix: 1})
				_ = cp
			}
		}
	}
	// Single-column unique/PK hash indexes.
	if idxMap := ctx.db.indexesForTable(meta.s.Name); idxMap != nil {
		for i, kp := range allKeys {
			col := meta.s.ColumnByName(rightSchemaName[i])
			if col == nil {
				continue
			}
			idx := idxMap[col.Name]
			if idx == nil {
				continue
			}
			cover, _ := makeCover([]*Column{col})
			consider(probeCandidate{kind: joinIndexUnique, keys: []joinKeyPair{kp}, cols: []*Column{col}, hashCol: col, hashIdx: idx, cover: cover, prefix: 1})
		}
	}
	// Composite unique/PK ordered indexes: use the longest available leading
	// prefix of columns present in the join equality keys.
	for _, group := range compositeUniqueGroups(meta.s) {
		cols := compositeGroupColumns(meta.s, group)
		if len(cols) == 0 {
			continue
		}
		var ks []joinKeyPair
		for _, col := range cols {
			ki, ok := keyBySchema[strings.ToLower(col.Name)]
			if !ok {
				break
			}
			ks = append(ks, allKeys[ki])
		}
		if len(ks) == 0 {
			continue
		}
		cover, cp := makeCover(cols)
		_ = cp
		consider(probeCandidate{kind: joinIndexComposite, keys: ks, cols: cols, group: group, cover: cover, prefix: len(ks)})
	}
	// Secondary indexes: longest leading prefix of join keys.
	for _, cols := range secondaryIndexes(meta.s) {
		if len(cols) == 0 {
			continue
		}
		var ks []joinKeyPair
		for _, col := range cols {
			ki, ok := keyBySchema[strings.ToLower(col.Name)]
			if !ok {
				break
			}
			ks = append(ks, allKeys[ki])
		}
		if len(ks) == 0 {
			continue
		}
		cover, _ := makeCover(cols)
		consider(probeCandidate{kind: joinIndexSecondary, keys: ks, cols: cols, cover: cover, prefix: len(ks)})
	}
	if best == nil {
		return nil, nil
	}
	p := &indexJoinProbe{
		meta:      meta,
		kind:      best.kind,
		keys:      append([]joinKeyPair(nil), best.keys...),
		hashCol:   best.hashCol,
		hashIdx:   best.hashIdx,
		rowidCol:  meta.s.ColumnByName(meta.s.PrimaryKey),
		cols:      best.cols,
		group:     best.group,
		prefixLen: best.prefix,
		cover:     best.cover,
	}
	for i := range p.keys {
		for _, col := range []relColumn{left.cols[p.keys[i].l], meta.rel.cols[p.keys[i].r]} {
			if col.HasType && (col.Type.Kind == TypeDate || col.Type.Kind == TypeDateTime) {
				p.keys[i].temporal = col.Type
				break
			}
		}
	}
	// Build residual ON conjuncts: every ON conjunct not consumed as one of the
	// probe's equality keys stays as a residual filter.
	if j.On != nil {
		used := map[query.Expr]bool{}
		if len(pairs) == 0 {
			// Match probe keys back to the equality conjuncts they came from.
			for _, kp := range p.keys {
				for i, kcon := range keyConj {
					if allKeys[i].l == kp.l && allKeys[i].r == kp.r {
						used[kcon] = true
						break
					}
				}
			}
		}
		for _, conj := range flattenAnd(j.On) {
			if used[conj] {
				continue
			}
			if len(pairs) > 0 {
				continue
			}
			p.residual = append(p.residual, conj)
		}
	}
	if best.cover {
		// Recompute covering positions for the chosen column set.
		_, cp := makeCover(best.cols)
		if cp == nil {
			p.cover = false
		} else {
			p.coverPos = cp
		}
	}
	p.valsBuf = make([]any, len(meta.rel.cols))
	p.keyValsBuf = make([]any, len(p.keys))
	if len(p.cols) > 0 {
		p.colOffsets = make([]int, len(p.cols))
		p.colLens = make([]int, len(p.cols))
		off := 0
		for i, c := range p.cols {
			p.colOffsets[i] = off
			p.colLens[i] = columnKeyLen(c)
			off += p.colLens[i]
		}
		p.keyLen = off
		p.lowBuf = make([]byte, off)
		p.highBuf = make([]byte, off)
		for i := range p.highBuf {
			p.highBuf[i] = 0xff
		}
		p.lowTarget = make([]byte, off+8)
	}
	switch p.kind {
	case joinIndexComposite, joinIndexSecondary:
		cache, err := ctx.db.secondaryIndexForLocked(meta.s.Name, p.cols)
		if err != nil {
			return nil, err
		}
		if cache == nil {
			return nil, nil
		}
		p.cache = cache
		prefix := len(p.keys)
		if p.kind == joinIndexComposite && prefix > len(p.cols) {
			prefix = len(p.cols)
		}
		if p.kind == joinIndexSecondary && prefix > len(p.cols) {
			prefix = len(p.cols)
		}
		p.keyConds = make([]indexCond, prefix)
		p.keyLits = make([]*query.Literal, prefix)
		for i := 0; i < prefix; i++ {
			lit := &query.Literal{}
			p.keyLits[i] = lit
			p.keyConds[i] = indexCond{Pos: i, Op: "=", Key: lit}
		}
	case joinIndexRowid, joinIndexUnique:
		// Handles already attached.
	default:
		return nil, nil
	}
	return p, nil
}

func (p *indexJoinProbe) loadRaw(ctx *evalCtx, slot uint64) ([]byte, error) {
	t := p.meta.t
	if t.snapshotBase != nil || ctx.db.activeTxCount() == 0 {
		raw, err := t.readRowIntoBuffer(p.rawBuf, slot)
		if err != nil {
			return nil, err
		}
		if raw == nil || len(raw) == 0 || raw[0] != StatusLive {
			return nil, nil
		}
		p.rawBuf = raw
		return raw, nil
	}
	raw, err := ctx.db.readVisibleRow(t, slot)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 || raw[0] != StatusLive {
		return nil, nil
	}
	return raw, nil
}

func (p *indexJoinProbe) loadVals(ctx *evalCtx, slot uint64) ([]any, error) {
	raw, err := p.loadRaw(ctx, slot)
	if err != nil || raw == nil {
		return nil, err
	}
	vals, derr := decodePrunedRowBuf(p.meta.s, raw, p.meta.idx, p.valsBuf)
	if derr != nil {
		return nil, derr
	}
	p.valsBuf = vals
	return vals, nil
}

// probe invokes fn for every right-side row matching the left row's probe
// keys. Right row values are pruned relation values matching meta.rel.cols and
// are only valid during the callback (callers copy into their join scratch).
func (p *indexJoinProbe) probe(ctx *evalCtx, leftRow []any, fn func(slot uint64, rvals []any) error) error {
	if p == nil || len(p.keys) == 0 {
		return nil
	}
	keyVals := p.keyValsBuf
	if len(keyVals) != len(p.keys) {
		keyVals = make([]any, len(p.keys))
		p.keyValsBuf = keyVals
	}
	for i := range p.keys {
		kp := p.keys[i]
		if kp.l < 0 || kp.l >= len(leftRow) {
			return nil
		}
		v := kp.normalize(leftRow[kp.l])
		if v == nil {
			return nil
		}
		keyVals[i] = v
	}
	switch p.kind {
	case joinIndexRowid:
		if p.rowidCol == nil {
			return nil
		}
		v := coerceIndexKeyForColumn(p.rowidCol, keyVals[0])
		id, ok := intSQL(v)
		if !ok || id < 1 {
			return nil
		}
		slot := uint64(id - 1)
		if p.cover {
			raw, err := p.loadRaw(ctx, slot)
			if err != nil || raw == nil {
				return err
			}
			for j := range p.valsBuf {
				p.valsBuf[j] = int64(id)
			}
			return fn(slot, p.valsBuf)
		}
		vals, err := p.loadVals(ctx, slot)
		if err != nil || vals == nil {
			return err
		}
		return fn(slot, vals)
	case joinIndexUnique:
		if p.hashIdx == nil || p.hashCol == nil {
			return nil
		}
		v := coerceIndexKeyForColumn(p.hashCol, keyVals[0])
		key, err := keyBytesForColumn(p.hashCol, v)
		if err != nil {
			return nil
		}
		slot, found := p.hashIdx.Find(key)
		if !found {
			return nil
		}
		if p.cover {
			raw, rerr := p.loadRaw(ctx, slot)
			if rerr != nil || raw == nil {
				return rerr
			}
			for j := range p.valsBuf {
				p.valsBuf[j] = v
			}
			return fn(slot, p.valsBuf)
		}
		vals, derr := p.loadVals(ctx, slot)
		if derr != nil || vals == nil {
			return derr
		}
		return fn(slot, vals)
	case joinIndexComposite, joinIndexSecondary:
		if p.cache == nil {
			return nil
		}
		for i := range p.keys {
			col := p.cols[i]
			v := coerceIndexKeyForColumn(col, keyVals[i])
			if v == nil {
				return nil
			}
			off := p.colOffsets[i]
			n := p.colLens[i]
			writeIndexValue(p.lowBuf[off:off+n], col, v)
			writeIndexValue(p.highBuf[off:off+n], col, v)
		}
		// Fast prefix iteration directly over the mapped B-tree happens under
		// the cache read lock; matching slots/tuples are copied into reusable
		// scratch buffers before decoding/callback outside the lock.
		c, err := ctx.db.lockSecondaryIndexRead(p.cache)
		if err != nil || c == nil {
			return err
		}
		if c.tree != nil && len(c.delta) == 0 {
			tree := c.tree
			p.slotScratch = p.slotScratch[:0]
			p.tupleScratch = p.tupleScratch[:0]
			err := tree.rangeIterBuf(p.lowBuf, p.highBuf, p.lowTarget, func(tuple []byte, slot uint64) error {
				p.slotScratch = append(p.slotScratch, slot)
				if p.cover {
					p.tupleScratch = append(p.tupleScratch, tuple...)
				}
				return nil
			})
			c.mu.RUnlock()
			matched := int64(len(p.slotScratch))
			ctx.db.noteIndexCandidateSlots(matched)
			if err != nil {
				return err
			}
			if p.cover {
				keyLen := p.keyLen
				for i, slot := range p.slotScratch {
					tuple := p.tupleScratch[i*keyLen : (i+1)*keyLen]
					for j, pos := range p.coverPos {
						off := p.colOffsets[pos]
						n := p.colLens[pos]
						p.valsBuf[j] = decodeIndexValue(p.cols[pos], tuple[off:off+n])
					}
					if ferr := fn(slot, p.valsBuf); ferr != nil {
						return ferr
					}
				}
				return nil
			}
			for _, slot := range p.slotScratch {
				vals, lerr := p.loadVals(ctx, slot)
				if lerr != nil {
					return lerr
				}
				if vals == nil {
					continue
				}
				if ferr := fn(slot, vals); ferr != nil {
					return ferr
				}
			}
			return nil
		}
		c.mu.RUnlock()
		// Fallback for delta overlays and small in-memory caches.
		for i := range p.keys {
			p.keyLits[i].Value = coerceIndexKeyForColumn(p.cols[i], keyVals[i])
		}
		entries, err := ctx.db.secondaryIndexQueryEntries(c, p.cols, p.keyConds[:len(p.keys)], nil, false)
		if err != nil {
			return err
		}
		ctx.db.noteIndexCandidateSlots(int64(len(entries)))
		if p.cover {
			for i := range entries {
				ent := &entries[i]
				for j, pos := range p.coverPos {
					if pos >= 0 && pos < len(ent.vals) {
						p.valsBuf[j] = ent.vals[pos]
					} else {
						p.valsBuf[j] = nil
					}
				}
				if err := fn(ent.slot, p.valsBuf); err != nil {
					return err
				}
			}
			return nil
		}
		for i := range entries {
			vals, derr := p.loadVals(ctx, entries[i].slot)
			if derr != nil {
				return derr
			}
			if vals == nil {
				continue
			}
			if err := fn(entries[i].slot, vals); err != nil {
				return err
			}
		}
		return nil
	}
	return nil
}

// materializeMetaBase returns the right base relation, preferring a covering
// index scan when every needed column is available from index tuples.
func (ctx *evalCtx) materializeMetaBase(meta *rightTableMeta) (*relation, error) {
	if meta == nil {
		return nil, nil
	}
	if len(meta.keep) > 0 {
		if rel, ok, err := ctx.materializeCoveringMeta(meta, meta.pushed, true); err != nil {
			return nil, err
		} else if ok {
			return rel, nil
		}
	}
	return ctx.materializeBaseAll(meta)
}

// execIndexJoinProbe executes a true index nested-loop join: each left row
// probes the right index once and matching right rows are streamed directly
// into the joined relation, avoiding right-side materialization and hash-map
// construction.
func (ctx *evalCtx) execIndexJoinProbe(j *query.JoinedTable, probe *indexJoinProbe, pairs []joinKeyPair, left *relation, meta *rightTableMeta, isLeft bool) (*relation, error) {
	rightCols := meta.rel.cols
	outCols := make([]relColumn, 0, len(left.cols)+len(rightCols))
	outCols = append(outCols, left.cols...)
	outCols = append(outCols, rightCols...)
	if len(pairs) > 0 {
		for _, p := range pairs {
			if p.r >= 0 && p.r < len(rightCols) && p.l >= 0 && p.l < len(left.cols) {
				outCols[len(left.cols)+p.r].HideWildcard = true
			}
		}
	}
	out := &relation{cols: outCols}
	scratch := make([]any, len(outCols))
	rc := &rowCtx{rel: out, vals: scratch, idx: -1}
	env := ctx.withRow(rc)
	var joinCandidatesExamined int64
	for li, lrow := range left.rows {
		if err := ctx.checkBudget(); err != nil {
			return nil, err
		}
		var lorig []rowOrigin
		if li < len(left.origins) {
			lorig = left.origins[li]
		}
		matchedLeft := false
		err := probe.probe(ctx, lrow, func(slot uint64, rvals []any) error {
			joinCandidatesExamined++
			if len(pairs) > 0 {
				for _, p := range pairs {
					if p.l >= len(lrow) || p.r >= len(rvals) {
						return nil
					}
					cmp, hasNull, cerr := compareSQL(lrow[p.l], rvals[p.r])
					if cerr != nil {
						return cerr
					}
					if hasNull || cmp != 0 {
						return nil
					}
				}
			}
			copy(scratch[:len(left.cols)], lrow)
			copy(scratch[len(left.cols):], rvals)
			rc.vals = scratch
			rc.idx = -1
			for _, re := range probe.residual {
				v, herr := evalE(env, re)
				if herr != nil {
					return herr
				}
				okv, terr := truthySQL(v)
				if terr != nil {
					return terr
				}
				if !okv {
					return nil
				}
			}
			matchedLeft = true
			combined := make([]any, len(scratch))
			copy(combined, scratch)
			out.rows = append(out.rows, combined)
			if ctx.wantOrigins {
				orig := append([]rowOrigin(nil), lorig...)
				orig = append(orig, rowOrigin{Alias: meta.alias, Table: meta.s.Name, Slot: slot})
				out.origins = append(out.origins, orig)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		if !matchedLeft && isLeft {
			vals := make([]any, len(outCols))
			copy(vals, lrow)
			out.rows = append(out.rows, vals)
			if ctx.wantOrigins {
				out.origins = append(out.origins, append([]rowOrigin(nil), lorig...))
			}
		}
	}
	if ctx.db != nil && ctx.db.core != nil {
		ctx.db.core.joinIndexLoops.Add(1)
		if joinCandidatesExamined > 0 {
			ctx.db.core.joinCandidates.Add(joinCandidatesExamined)
		}
	}
	ctx.db.noteJoinMethod("index_nested_loop", int64(len(out.rows)))
	return out, nil
}

// sortSlots is a small helper shared by probe callers needing slot ordering.
func sortSlots(slots []uint64) {
	sort.Slice(slots, func(i, j int) bool { return slots[i] < slots[j] })
}
