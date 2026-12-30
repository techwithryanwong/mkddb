package mkddb

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"world.local/playground/internal/mkddb/query"
)

// Small secondary indexes keep a decoded in-memory entry slice; larger ones
// keep only the mapped/paged B+tree and a compact delta overlay.
const secondaryIndexInMemoryEntries = 4096

// Queue compaction at half of either limit and retain the hard limits for
// workloads that outrun the background worker.
const (
	secondaryIndexDeltaMinEntries = 4096
	secondaryIndexDeltaByteLimit  = 16 << 20
	secondaryIndexCompactBatch    = 512
)

type secondaryIndexDeltaEntry struct {
	vals   []any
	tuple  []byte
	slot   uint64
	insert bool // false = tombstone (delete old key)
}

func secondaryIndexValuesEqual(a, b []any) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		av, bv := a[i], b[i]
		if av == nil || bv == nil {
			if av != nil || bv != nil {
				return false
			}
			continue
		}
		switch x := av.(type) {
		case string:
			y, ok := bv.(string)
			if !ok || x != y {
				return false
			}
		case []byte:
			y, ok := bv.([]byte)
			if !ok || !bytes.Equal(x, y) {
				return false
			}
		case int64:
			y, ok := bv.(int64)
			if !ok || x != y {
				return false
			}
		case uint64:
			y, ok := bv.(uint64)
			if !ok || x != y {
				return false
			}
		case float64:
			y, ok := bv.(float64)
			if !ok || x != y {
				return false
			}
		case bool:
			y, ok := bv.(bool)
			if !ok || x != y {
				return false
			}
		default:
			if !reflect.DeepEqual(av, bv) {
				return false
			}
		}
	}
	return true
}

func (d secondaryIndexDeltaEntry) encodedTuple(cols []*Column) []byte {
	if d.tuple != nil {
		return d.tuple
	}
	return encodeIndexTuple(cols, d.vals)
}

type secondaryIndexSlotDelta struct {
	last  secondaryIndexDeltaEntry
	count int
}

type secondaryIndexCache struct {
	mu             sync.RWMutex
	closed         bool
	gen            uint64
	cols           []*Column
	colsKey        string
	tableName      string
	liveTable      *Table
	snapshotLocal  bool
	compacting     bool
	spec           *indexKeySpec
	schemaHash     string
	entries        []secondaryIndexEntry // retained only for small/online indexes
	tree           *btreeFile
	path           string
	cleanup        func()
	baseVersion    uint64
	baseSlotCount  uint64
	writeSeq       uint64
	maintenance    bool
	maintenanceGen uint64
	stateVersion   uint64
	delta          []secondaryIndexDeltaEntry
	deltaBySlot    map[uint64]secondaryIndexSlotDelta
	deltaBytes     int64
}

func (c *secondaryIndexCache) close() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0
	}
	dropped := len(c.delta)
	c.closed = true
	if c.cleanup != nil {
		c.cleanup()
		c.cleanup = nil
	}
	c.entries = nil
	c.tree = nil
	c.delta = nil
	c.deltaBySlot = nil
	c.deltaBytes = 0
	return dropped
}

func (db *DB) closeSecondaryIndexCache(c *secondaryIndexCache) {
	if n := c.close(); n != 0 && db.core != nil {
		db.core.indexDeltaEntries.Add(-int64(n))
	}
}

func (db *DB) secondaryDeltaThreshold(table string, t *Table) int {
	live := uint64(0)
	if st := db.stats[strings.ToLower(table)]; st != nil && st.RowCount > 0 {
		live = st.RowCount
	} else if t != nil {
		live = t.SlotCount()
	}
	thr := int(live / 50)
	if thr < secondaryIndexDeltaMinEntries {
		thr = secondaryIndexDeltaMinEntries
	}
	return thr
}

// buildSecondaryIndexCacheLocked scans the base table once to construct a
// cache. Small indexes retain decoded entries; large indexes persist a raw
// B-tree sidecar (mmap-friendly) and drop entries to bound heap memory.
func (db *DB) buildSecondaryIndexCacheLocked(table string, cols []*Column, t *Table, s *Schema, ci []int, gen uint64, key string) (*secondaryIndexCache, error) {
	btEntries := make([]btreeEntry, 0, 256)
	var smallEntries []secondaryIndexEntry
	smallValid := true
	var count int
	err := t.Scan(func(slot uint64, raw []byte) error {
		if raw[0] != StatusLive {
			return nil
		}
		vals := make([]any, len(ci))
		for i, colIdx := range ci {
			v, derr := DecodeColumn(s, colIdx, raw)
			if derr != nil {
				return derr
			}
			vals[i] = v
		}
		tuple := encodeIndexTuple(cols, vals)
		btEntries = append(btEntries, btreeEntry{tuple: tuple, slot: slot})
		count++
		if smallValid && count <= secondaryIndexInMemoryEntries {
			smallEntries = append(smallEntries, secondaryIndexEntry{vals: vals, slot: slot})
		} else if smallValid {
			smallValid = false
			smallEntries = nil
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.SliceStable(btEntries, func(i, j int) bool {
		c := bytes.Compare(btEntries[i].tuple, btEntries[j].tuple)
		if c != 0 {
			return c < 0
		}
		return btEntries[i].slot < btEntries[j].slot
	})
	if db.core != nil {
		db.core.indexBaseBuilds.Add(1)
	}
	cache := &secondaryIndexCache{
		gen:           gen,
		cols:          cols,
		colsKey:       key,
		tableName:     table,
		schemaHash:    s.SchemaHash,
		baseVersion:   db.cacheStateVersion(),
		baseSlotCount: t.SlotCount(),
		writeSeq:      t.WriteSeq(),
		stateVersion:  db.cacheStateVersion(),
		path:          secondaryBTreePath(db.dir, table, cols),
	}
	bf, data, berr := buildBTree(cols, btEntries, cache.baseVersion, cache.baseSlotCount)
	if berr != nil {
		// Key too wide for a B-tree page: fall back to an in-memory sorted
		// entry slice (decode tuples if they were not already retained).
		entries := smallEntries
		if !smallValid || len(entries) != len(btEntries) {
			entries = make([]secondaryIndexEntry, len(btEntries))
			for i, e := range btEntries {
				entries[i] = secondaryIndexEntry{vals: decodeIndexTuple(cols, e.tuple), slot: e.slot}
			}
			sort.SliceStable(entries, func(i, j int) bool {
				c := cmpSecondaryTupleTyped(entries[i].vals, entries[j].vals, cols)
				if c != 0 {
					return c < 0
				}
				return entries[i].slot < entries[j].slot
			})
		}
		cache.entries = entries
		cache.path = ""
		return cache, nil
	}
	cache.tree = bf
	large := len(btEntries) > secondaryIndexInMemoryEntries
	if large {
		// Drop decoded/tuple build memory for large indexes; the mapped tree
		// answers queries directly.
		cache.entries = nil
	} else if smallValid {
		sort.SliceStable(smallEntries, func(i, j int) bool {
			c := cmpSecondaryTupleTyped(smallEntries[i].vals, smallEntries[j].vals, cols)
			if c != 0 {
				return c < 0
			}
			return smallEntries[i].slot < smallEntries[j].slot
		})
		cache.entries = smallEntries
	}
	canPersist := db.canPersistSecondaryIndex(t) && cache.path != ""
	if canPersist {
		if werr := btreeRawWrite(cache.path, data); werr == nil {
			if mbf, cleanup, merr := loadPersistedBTreeMmap(cache.path, cols); merr == nil {
				cache.tree = mbf
				cache.cleanup = cleanup
			}
		} else {
			cache.path = ""
		}
	}
	return cache, nil
}

// A pinned reader can use the live sidecar while it holds the live table's
// apply lock and its pinned version still matches when the build starts.
func (db *DB) canPersistSecondaryIndex(t *Table) bool {
	return (db.snapshotID == 0 || db.snapshotPinned && t.snapshotBase == nil) && !db.txActive && db.dir != ""
}

// tryLoadPersistedSecondaryCacheLocked loads an existing B-tree sidecar when
// it matches the current table state. Raw (large) files are mmap'd; compressed
// (small legacy) files are decoded and served through tree pages.
func (db *DB) tryLoadPersistedSecondaryCacheLocked(table string, cols []*Column, t *Table, s *Schema, gen uint64, key string, path string) *secondaryIndexCache {
	if !db.canPersistSecondaryIndex(t) || db.core == nil || len(cols) == 0 || path == "" {
		return nil
	}
	curVersion := db.versionSnapshot()
	curSlots := t.SlotCount()
	validate := func(bf *btreeFile) bool {
		return bf != nil && bf.keyLen == indexTupleKeyLen(cols) && bf.dataVersion == curVersion &&
			bf.slotCount == curSlots && bf.colsKey == key
	}
	if bf, cleanup, err := loadPersistedBTreeMmap(path, cols); err == nil {
		if validate(bf) {
			return &secondaryIndexCache{
				gen:           gen,
				cols:          cols,
				colsKey:       key,
				tableName:     table,
				schemaHash:    s.SchemaHash,
				tree:          bf,
				path:          path,
				cleanup:       cleanup,
				baseVersion:   curVersion,
				baseSlotCount: curSlots,
				writeSeq:      t.WriteSeq(),
				stateVersion:  curVersion,
			}
		}
		if cleanup != nil {
			cleanup()
		}
	}
	if bf, err := loadPersistedBTree(path, cols); err == nil && validate(bf) {
		return &secondaryIndexCache{
			gen:           gen,
			cols:          cols,
			colsKey:       key,
			tableName:     table,
			schemaHash:    s.SchemaHash,
			tree:          bf,
			path:          path,
			baseVersion:   curVersion,
			baseSlotCount: curSlots,
			writeSeq:      t.WriteSeq(),
			stateVersion:  curVersion,
		}
	}
	return nil
}

// secondaryIndexChange describes one committed row change for secondary-index
// delta maintenance. Values may come from decoded maps or directly from raw
// fixed-width rows (oldRaw/newRaw), letting DML fast paths skip full DecodeRow
// and letting a multi-row statement update all index caches in one batch.
type secondaryIndexChange struct {
	slot    uint64
	oldVals map[string]any
	newVals map[string]any
	oldRaw  []byte
	newRaw  []byte
}

func (ch secondaryIndexChange) hasOld() bool { return ch.oldVals != nil || ch.oldRaw != nil }
func (ch secondaryIndexChange) hasNew() bool { return ch.newVals != nil || ch.newRaw != nil }

func indexChangeValue(schema *Schema, colIdx int, col *Column, vals map[string]any, raw []byte) any {
	if vals != nil {
		return vals[col.Name]
	}
	if raw == nil || colIdx < 0 || len(raw) < schema.RowWidth {
		return nil
	}
	v, err := DecodeColumn(schema, colIdx, raw)
	if err != nil {
		return nil
	}
	return v
}

// maintainSecondaryIndexesForChangeLocked appends a delta entry to every cached
// secondary index on the table for a committed row change. Caches whose write
// sequence does not line up with the table are dropped so the next read rebuilds
// from the base table (correctness fallback).
func (db *DB) maintainSecondaryIndexesForChangeLocked(schema *Schema, slot uint64, oldVals, newVals map[string]any) {
	ch := secondaryIndexChange{slot: slot, oldVals: oldVals, newVals: newVals}
	db.maintainSecondaryIndexesBatchLocked(schema, &ch, nil)
}

// maintainSecondaryIndexesForChangesLocked applies all row changes of one
// statement under a single secIdxMu/cache lock acquisition and evaluates the
// compaction threshold once per cache instead of once per row.
func (db *DB) maintainSecondaryIndexesForChangesLocked(schema *Schema, changes []secondaryIndexChange) {
	db.maintainSecondaryIndexesBatchLocked(schema, nil, changes)
}

// maintainSecondaryIndexesForRawChangeLocked is the single-row entry point for
// raw fixed-width changes without a decoded value map.
func (db *DB) maintainSecondaryIndexesForRawChangeLocked(schema *Schema, slot uint64, oldRaw, newRaw []byte) {
	ch := secondaryIndexChange{slot: slot, oldRaw: oldRaw, newRaw: newRaw}
	db.maintainSecondaryIndexesBatchLocked(schema, &ch, nil)
}

func (db *DB) maintainSecondaryIndexesBatchLocked(schema *Schema, one *secondaryIndexChange, changes []secondaryIndexChange) {
	if db == nil || db.secIdxMu == nil || schema == nil || (one == nil && len(changes) == 0) {
		return
	}
	if one == nil {
		hasAny := false
		for i := range changes {
			if changes[i].hasOld() || changes[i].hasNew() {
				hasAny = true
				break
			}
		}
		if !hasAny {
			return
		}
	} else if !one.hasOld() && !one.hasNew() {
		return
	}
	table := strings.ToLower(schema.Name)
	t := db.tableOrNil(table)
	if t == nil {
		return
	}
	curSeq := t.WriteSeq()
	db.secIdxMu.Lock()
	defer db.secIdxMu.Unlock()
	m := db.secIdx[table]
	if len(m) == 0 {
		return
	}
	instrumentStart := time.Now()
	defer func() {
		if db.core != nil {
			db.core.noteIndexTime(time.Since(instrumentStart))
		}
	}()
	threshold := db.secondaryDeltaThreshold(table, t)
	stateVersion := db.versionSnapshot()
	n := len(changes)
	if one != nil {
		n = 1
	}
	for key, c := range m {
		if c == nil || c.spec != nil {
			// Functional/prefix (special) caches keep generation invalidation.
			continue
		}
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			continue
		}
		prev := c.writeSeq
		if !(prev == curSeq || prev+1 == curSeq) {
			c.mu.Unlock()
			delete(m, key)
			db.closeSecondaryIndexCache(c)
			continue
		}
		cols := c.cols
		colIdx := make([]int, len(cols))
		for i, col := range cols {
			colIdx[i] = schema.ColumnIndex(col.Name)
		}
		oldEntry := make([]any, len(cols))
		newEntry := make([]any, len(cols))
		added := 0
		for ci := 0; ci < n; ci++ {
			var ch secondaryIndexChange
			if one != nil {
				ch = *one
			} else {
				ch = changes[ci]
			}
			hasOld, hasNew := ch.hasOld(), ch.hasNew()
			for i, col := range cols {
				oldEntry[i] = nil
				newEntry[i] = nil
				if hasOld {
					oldEntry[i] = indexChangeValue(schema, colIdx[i], col, ch.oldVals, ch.oldRaw)
				}
				if hasNew {
					newEntry[i] = indexChangeValue(schema, colIdx[i], col, ch.newVals, ch.newRaw)
				}
			}
			oldDelta := secondaryIndexDeltaEntry{slot: ch.slot}
			newDelta := secondaryIndexDeltaEntry{slot: ch.slot, insert: true}
			sameKey := hasOld && hasNew && secondaryIndexValuesEqual(oldEntry, newEntry)
			if !sameKey && c.tree != nil {
				if hasOld {
					oldDelta.tuple = encodeIndexTuple(cols, oldEntry)
				}
				if hasNew {
					newDelta.tuple = encodeIndexTuple(cols, newEntry)
				}
				sameKey = hasOld && hasNew && bytes.Equal(oldDelta.tuple, newDelta.tuple)
			}
			if sameKey {
				continue
			}
			if hasOld {
				oldDelta.vals = append([]any(nil), oldEntry...)
				c.appendDelta(oldDelta)
				added++
			}
			if hasNew {
				newDelta.vals = append([]any(nil), newEntry...)
				c.appendDelta(newDelta)
				added++
			}
		}
		if added > 0 && db.core != nil {
			db.core.indexDeltaEntries.Add(int64(added))
		}
		if c.tableName == "" {
			c.tableName, c.liveTable = table, t
		}
		if !c.maintenance || curSeq != prev {
			c.maintenance = true
			c.maintenanceGen = db.tableGenValue(table)
		}
		c.writeSeq = curSeq
		c.stateVersion = stateVersion
		deltaN := len(c.delta)
		over := deltaN > threshold || c.deltaBytes > secondaryIndexDeltaByteLimit
		ready := deltaN > threshold/2 || c.deltaBytes > secondaryIndexDeltaByteLimit/2
		if !over && ready && c.tree != nil && !c.compacting {
			c.compacting = true
			go db.backgroundCompactSecondaryIndexes(t, c)
		}
		c.mu.Unlock()
		if over {
			delete(m, key)
			db.closeSecondaryIndexCache(c)
			if db.core != nil {
				db.core.indexCompactions.Add(1)
			}
		}
	}
}

func (c *secondaryIndexCache) appendDelta(d secondaryIndexDeltaEntry) {
	if c.deltaBySlot == nil {
		c.deltaBySlot = make(map[uint64]secondaryIndexSlotDelta)
	}
	pending := c.deltaBySlot[d.slot]
	pending.last = d
	pending.count++
	c.deltaBySlot[d.slot] = pending
	c.delta = append(c.delta, d)
	c.deltaBytes += d.byteSize()
}

func (d secondaryIndexDeltaEntry) byteSize() int64 {
	size := int64(16*len(d.vals) + len(d.tuple) + 88)
	for _, v := range d.vals {
		switch v := v.(type) {
		case string:
			size += int64(len(v))
		case []byte:
			size += int64(len(v))
		}
	}
	return size
}

func (db *DB) backgroundCompactSecondaryIndexes(t *Table, c *secondaryIndexCache) {
	// Bound concurrent background compactions. A bulk delete touches several
	// secondary indexes of one table at once; letting every index compact in
	// parallel multiplied CPU, apply-lock contention and sidecar sync storms.
	if db.core != nil && db.core.compactSem != nil {
		db.core.compactSem <- struct{}{}
		defer func() { <-db.core.compactSem }()
	}
	db.catMu.RLock()
	db.mu.RLock()
	c.mapLegacyTree()
	db.mu.RUnlock()
	db.catMu.RUnlock()
	for db.backgroundSecondaryDeltaBatch(t, c) {
	}
}

// Online index builds and older compressed sidecars can start with a heap
// image. Stage a raw copy before its first edit so future batches can update
// mapped pages. The existing tree serves reads while the copy is written.
func (c *secondaryIndexCache) mapLegacyTree() {
	c.mu.RLock()
	tree, path, cols := c.tree, c.path, c.cols
	canMap := !c.closed && tree != nil && tree.file == nil && tree.overrides == nil && c.cleanup == nil && path != ""
	c.mu.RUnlock()
	if !canMap {
		return
	}
	temp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".compact-*")
	if err != nil {
		return
	}
	pending := temp.Name()
	defer os.Remove(pending)
	if err := temp.Close(); err != nil {
		return
	}
	// Keep c.mu read-held while copying the heap image: a concurrent close may
	// otherwise unmap tree.data underneath btreeRawWrite.
	c.mu.RLock()
	if c.closed || c.tree != tree {
		c.mu.RUnlock()
		return
	}
	err = btreeRawWrite(pending, tree.data)
	c.mu.RUnlock()
	if err != nil {
		return
	}
	mapped, cleanup, err := loadPersistedBTreeMmap(pending, cols)
	if err != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.tree != tree || os.Rename(pending, path) != nil {
		cleanup()
		return
	}
	c.tree, c.cleanup = mapped, cleanup
}

func (db *DB) backgroundSecondaryDeltaBatch(t *Table, c *secondaryIndexCache) bool {
	db.catMu.RLock()
	defer db.catMu.RUnlock()
	db.mu.RLock()
	defer db.mu.RUnlock()

	// A single SQL statement can append multiple entries for the same
	// writeSeq. Acquire the apply lock before touching the sidecar file so a
	// concurrent writer cannot drop the cache and close/unmap it underneath us.
	t.applyMu.Lock()
	c.mu.Lock()
	var invalidate *os.File
	if !c.closed && c.tree != nil && !c.tree.dirty {
		invalidate = c.tree.file
	}
	var err error
	if invalidate != nil {
		// Still holding c.mu across invalidation prevents close/unmap races.
		err = invalidateBTreeFile(invalidate)
	}
	if err == nil && invalidate != nil && !c.closed && c.tree != nil {
		c.tree.dirty = true
	}
	if err != nil || c.closed || c.writeSeq != t.WriteSeq() || db.activeTxCount() != 0 {
		c.compacting = false
		c.mu.Unlock()
		t.applyMu.Unlock()
		return false
	}
	c.maintenance = false
	err = db.applySecondaryDeltaBatchLocked(t, c)
	if err != nil || len(c.delta) != 0 {
		c.compacting = err == nil
		c.mu.Unlock()
		t.applyMu.Unlock()
		return err == nil
	}
	tree := c.tree
	file := tree.file
	if file == nil || !tree.dirty || t.asyncWAL.Load() {
		c.compacting = false
		c.mu.Unlock()
		t.applyMu.Unlock()
		return false
	}

	// Keep checkpoints behind the WAL sync so they cannot truncate the
	// captured WAL offset. Writers can append new deltas during the
	// subsequent sidecar sync while this worker owns the base pages.
	version, slots, walEnd := c.baseVersion, c.baseSlotCount, t.CurrentWALSize()
	c.mu.Unlock()
	err = t.WaitSyncedBytes(walEnd)
	t.applyMu.Unlock()
	if err == nil {
		// Hold c.mu read-locked across file syncs so a concurrent cache close
		// cannot unmap/close the sidecar before publish completes.
		c.mu.RLock()
		if c.closed || c.tree != tree {
			c.mu.RUnlock()
		} else {
			err = syncOrdered(file)
			c.mu.RUnlock()
			if err == nil {
				c.mu.Lock()
				published := !c.closed && c.tree == tree && tree.writeHeader(version, slots) == nil
				c.mu.Unlock()
				if published {
					c.mu.RLock()
					if !c.closed && c.tree == tree {
						_ = syncOrdered(file)
					}
					c.mu.RUnlock()
				}
			}
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	threshold := db.secondaryDeltaThreshold(c.tableName, t)
	c.compacting = !c.closed && (len(c.delta) > threshold/2 || c.deltaBytes > secondaryIndexDeltaByteLimit/2)
	return c.compacting
}

func (db *DB) applySecondaryDeltaBatchLocked(t *Table, c *secondaryIndexCache) error {
	n := min(len(c.delta), secondaryIndexCompactBatch)
	if n == 0 {
		return nil
	}
	batch := c.delta[:n]
	if err := c.tree.applyDelta(c.cols, batch); err != nil {
		return err
	}
	for _, d := range batch {
		c.deltaBytes -= d.byteSize()
		pending := c.deltaBySlot[d.slot]
		if pending.count == 1 {
			delete(c.deltaBySlot, d.slot)
		} else {
			pending.count--
			c.deltaBySlot[d.slot] = pending
		}
	}
	clear(batch)
	c.delta = c.delta[n:]
	if len(c.delta) == 0 {
		c.delta = nil
		c.deltaBySlot = nil
		c.baseVersion = c.stateVersion
		c.baseSlotCount = t.SlotCount()
	}
	if db.core != nil {
		db.core.indexDeltaEntries.Add(-int64(n))
	}
	return nil
}

// tupleIndexCondMatches evaluates index conditions on an encoded fixed-width
// tuple using byte comparison, matching the B-tree's index ordering exactly.
func tupleIndexCondMatches(tuple []byte, cols []*Column, conds []indexCond, condEnc [][]byte, colOff []int) bool {
	for i, cd := range conds {
		if cd.Pos < 0 || cd.Pos >= len(cols) || i >= len(condEnc) {
			return false
		}
		n := columnKeyLen(cols[cd.Pos])
		off := colOff[cd.Pos]
		if off+n > len(tuple) {
			return false
		}
		cmp := bytes.Compare(tuple[off:off+n], condEnc[i])
		switch cd.Op {
		case "=":
			if cmp != 0 {
				return false
			}
		case ">=":
			if cmp < 0 {
				return false
			}
		case ">":
			if cmp <= 0 {
				return false
			}
		case "<=":
			if cmp > 0 {
				return false
			}
		case "<":
			if cmp >= 0 {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// secondaryIndexQueryEntries returns base-tree/entry candidates merged with the
// delta overlay for the given conditions. Delta tombstones cancel base entries
// for affected slots; final inserted keys are merged in index order. The caller
// still validates row visibility/live status after reading slots.
func (db *DB) secondaryIndexQueryEntries(c *secondaryIndexCache, cols []*Column, conds []indexCond, params []any, reverse bool) ([]secondaryIndexEntry, error) {
	if c == nil || len(cols) == 0 {
		return nil, nil
	}
	low, high, matches, err := secondaryIndexScanBounds(cols, conds, params)
	if err != nil || matches == nil {
		return nil, err
	}

	c, err = db.lockSecondaryIndexRead(c)
	if err != nil || c == nil {
		return nil, err
	}
	defer c.mu.RUnlock()
	hasDelta := len(c.delta) > 0

	type rec struct {
		vals  []any
		slot  uint64
		tuple []byte
	}
	var recs []rec
	if c.tree != nil {
		// Prefer the range iterator over the base B-tree: small caches also keep
		// decoded entries, but scanning all entries per indexed probe would turn
		// nested-loop joins into O(left*n) index work.
		_ = c.tree.rangeIter(low, high, func(tuple []byte, slot uint64) error {
			if _, changed := c.deltaBySlot[slot]; changed {
				return nil
			}
			if !matches(tuple) {
				return nil
			}
			vals := decodeIndexTuple(cols, tuple)
			recs = append(recs, rec{vals: vals, slot: slot, tuple: append([]byte(nil), tuple...)})
			return nil
		})
	} else if c.entries != nil {
		entries := c.entries
		startIdx := 0
		if len(conds) > 0 && len(entries) > 0 {
			startIdx = sort.Search(len(entries), func(i int) bool {
				return bytes.Compare(encodeIndexTuple(cols, entries[i].vals), low) >= 0
			})
		}
		recs = make([]rec, 0)
		for i := startIdx; i < len(entries); i++ {
			e := entries[i]
			tuple := encodeIndexTuple(cols, e.vals)
			if len(conds) > 0 && bytes.Compare(tuple, high) > 0 {
				break
			}
			if _, changed := c.deltaBySlot[e.slot]; changed {
				continue
			}
			if !matches(tuple) {
				continue
			}
			recs = append(recs, rec{vals: e.vals, slot: e.slot, tuple: tuple})
		}
	}
	if hasDelta {
		for slot, pending := range c.deltaBySlot {
			d := pending.last
			if !d.insert {
				continue
			}
			tuple := d.encodedTuple(cols)
			if len(tuple) != len(low) {
				continue
			}
			if bytes.Compare(tuple, low) < 0 || bytes.Compare(tuple, high) > 0 {
				continue
			}
			if !matches(tuple) {
				continue
			}
			recs = append(recs, rec{vals: d.vals, slot: slot, tuple: tuple})
		}
		// Merge delta insertions into index order.
		if len(recs) > 1 {
			sort.Slice(recs, func(i, j int) bool {
				cmp := bytes.Compare(recs[i].tuple, recs[j].tuple)
				if cmp != 0 {
					return cmp < 0
				}
				return recs[i].slot < recs[j].slot
			})
		}
	}
	out := make([]secondaryIndexEntry, len(recs))
	for i, r := range recs {
		out[i] = secondaryIndexEntry{vals: r.vals, slot: r.slot}
	}
	if reverse {
		for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
			out[i], out[j] = out[j], out[i]
		}
	}
	return out, nil
}

// compactSecondaryIndexesForTable drains eligible trees and publishes their
// sidecars at a stable table boundary. Called by ANALYZE and clean close.
func (db *DB) compactSecondaryIndexesForTable(table string, force bool) {
	if db == nil || db.secIdxMu == nil {
		return
	}
	table = strings.ToLower(table)
	t := db.tableOrNil(table)
	if t == nil || t.Schema == nil {
		return
	}
	t.applyMu.Lock()
	defer t.applyMu.Unlock()
	db.secIdxMu.Lock()
	defer db.secIdxMu.Unlock()
	for _, c := range db.secIdx[table] {
		if c == nil || c.spec != nil {
			continue
		}
		c.mu.Lock()
		if !c.closed && c.tree != nil && c.writeSeq == t.WriteSeq() && db.activeTxCount() == 0 {
			threshold := db.secondaryDeltaThreshold(table, t)
			ready := len(c.delta) > threshold/2 || c.deltaBytes > secondaryIndexDeltaByteLimit/2
			if force || c.tree.needsPacking() || ready {
				for len(c.delta) != 0 {
					if err := db.applySecondaryDeltaBatchLocked(t, c); err != nil {
						break
					}
				}
				if len(c.delta) == 0 && c.path != "" {
					db.publishSecondaryTreeLocked(t, c, force)
				}
			}
		}
		c.mu.Unlock()
	}
}

func (db *DB) publishSecondaryTreeLocked(t *Table, c *secondaryIndexCache, force bool) {
	tree := c.tree
	version, slots := db.versionSnapshot(), t.SlotCount()
	pack := tree.needsPacking() || tree.file == nil
	if !pack && !tree.dirty && tree.dataVersion == version && tree.slotCount == slots {
		return
	}
	walEnd := t.CurrentWALSize()
	if t.asyncWAL.Load() {
		// ANALYZE respects async WAL mode. Clean close can sync the WAL
		// before it makes the edited sidecar eligible for a later reopen.
		if walEnd != 0 && (!force || t.syncWALFile(walEnd, true) != nil) {
			return
		}
	} else if err := t.WaitSyncedBytes(walEnd); err != nil {
		return
	}
	if pack {
		data, err := tree.packedImage(c.cols, version, slots)
		if err != nil || btreeRawWrite(c.path, data) != nil {
			return
		}
		mapped, cleanup, err := loadPersistedBTreeMmap(c.path, c.cols)
		if err != nil {
			return
		}
		if c.cleanup != nil {
			c.cleanup()
		}
		c.tree, c.cleanup = mapped, cleanup
	} else if tree.dirty || tree.dataVersion != version || tree.slotCount != slots {
		if err := tree.publish(version, slots); err != nil {
			return
		}
	}
	c.baseVersion, c.baseSlotCount = version, slots
}

// compactAllSecondaryIndexesLocked runs at clean close before DB.Close clears
// the cache map. Closing the caches also releases their mapped sidecars.
func (db *DB) compactAllSecondaryIndexesLocked() {
	if db == nil || db.secIdxMu == nil {
		return
	}
	db.secIdxMu.Lock()
	tables := make([]string, 0, len(db.secIdx))
	for table := range db.secIdx {
		tables = append(tables, table)
	}
	db.secIdxMu.Unlock()
	for _, table := range tables {
		db.compactSecondaryIndexesForTable(table, true)
	}
	db.secIdxMu.Lock()
	defer db.secIdxMu.Unlock()
	for _, caches := range db.secIdx {
		for _, c := range caches {
			db.closeSecondaryIndexCache(c)
		}
	}
}

// secondaryIndexEqualityConds builds leading equality conditions from values.
func secondaryIndexEqualityConds(vals []any) ([]indexCond, bool) {
	if len(vals) == 0 {
		return nil, false
	}
	conds := make([]indexCond, len(vals))
	for i, v := range vals {
		if v == nil {
			return nil, false
		}
		conds[i] = indexCond{Pos: i, Op: "=", Key: &query.Literal{Value: v}}
	}
	return conds, true
}
