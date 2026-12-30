package mkddb

import (
	"fmt"
	"sort"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

func schemaValsRow(s *Schema, vals map[string]any) (*relation, []any) {
	rel := emptySchemaRelation(s)
	row := make([]any, len(s.Columns))
	for i, c := range s.Columns {
		row[i] = vals[c.Name]
	}
	rel.rows = [][]any{row}
	return rel, row
}

func (db *DB) findConflictSlotLocked(schema *Schema, values map[string]any, ignoreSlot uint64, pending []map[string]any) (uint64, bool, error) {
	return db.findConflictSlotLockedCached(schema, values, ignoreSlot, pending, nil)
}

// pendingUniqueCache indexes keys already accepted by the current multi-row
// INSERT/REPLACE statement so duplicate checks stay O(1) per row instead of
// rescanning and re-encoding every pending row (O(n^2) for batched upserts).
type pendingUniqueCache struct {
	colKeys   map[string]map[string]struct{}
	groupKeys map[string]map[string]struct{}
}

func newPendingUniqueCache(schema *Schema) *pendingUniqueCache {
	c := &pendingUniqueCache{
		colKeys:   map[string]map[string]struct{}{},
		groupKeys: map[string]map[string]struct{}{},
	}
	for _, col := range indexedColumns(schema) {
		c.colKeys[col.Name] = map[string]struct{}{}
	}
	for _, group := range compositeUniqueGroups(schema) {
		c.groupKeys[compositeGroupKey(group)] = map[string]struct{}{}
	}
	return c
}

func (c *pendingUniqueCache) add(schema *Schema, values map[string]any) error {
	if c == nil {
		return nil
	}
	for _, col := range indexedColumns(schema) {
		v := values[col.Name]
		if v == nil {
			continue
		}
		key, err := keyBytesForColumn(col, v)
		if err != nil {
			return err
		}
		m := c.colKeys[col.Name]
		if m == nil {
			m = map[string]struct{}{}
			c.colKeys[col.Name] = m
		}
		m[string(key)] = struct{}{}
	}
	for _, group := range compositeUniqueGroups(schema) {
		key, err := keyValuesForGroup(schema, group, values)
		if err != nil {
			return err
		}
		if len(key) == 0 {
			continue
		}
		gk := compositeGroupKey(group)
		m := c.groupKeys[gk]
		if m == nil {
			m = map[string]struct{}{}
			c.groupKeys[gk] = m
		}
		m[string(key)] = struct{}{}
	}
	return nil
}

func (db *DB) findConflictSlotLockedCached(schema *Schema, values map[string]any, ignoreSlot uint64, pending []map[string]any, cache *pendingUniqueCache) (uint64, bool, error) {
	t := db.tableOrNil(schema.Name)
	if t == nil {
		return 0, false, fmt.Errorf("table %q does not exist", schema.Name)
	}
	// Rowid primary key direct addressing.
	if schema.PKMode == "rowid" && schema.PrimaryKey != "" {
		if v := values[schema.PrimaryKey]; v != nil {
			id, ok := intSQL(v)
			if !ok || id < 1 {
				return 0, false, fmt.Errorf("primary key %s must be a positive integer", schema.PrimaryKey)
			}
			slot := uint64(id - 1)
			if slot != ignoreSlot && slot < t.SlotCount() {
				raw, err := t.ReadRow(slot)
				if err != nil {
					return 0, false, err
				}
				if raw[0] == StatusLive {
					return slot, true, nil
				}
			}
		}
	}
	// Single-column hash indexes (non-rowid PK and UNIQUE).
	idxMap := db.indexesForTable(schema.Name)
	for _, col := range indexedColumns(schema) {
		idx, ok := idxMap[col.Name]
		if !ok || idx == nil {
			continue
		}
		v := values[col.Name]
		if v == nil {
			continue
		}
		key, err := keyBytesForColumn(col, v)
		if err != nil {
			return 0, false, fmt.Errorf("column %s: %w", col.Name, err)
		}
		if slot, found := idx.Find(key); found && slot != ignoreSlot {
			return slot, true, nil
		}
		dup := false
		if cache != nil {
			_, dup = cache.colKeys[col.Name][string(key)]
		} else {
			for _, pv := range pending {
				pvv := pv[col.Name]
				if pvv == nil {
					continue
				}
				pkey, err := keyBytesForColumn(col, pvv)
				if err != nil {
					return 0, false, fmt.Errorf("column %s: %w", col.Name, err)
				}
				if string(pkey) == string(key) {
					dup = true
					break
				}
			}
		}
		if dup {
			keyName := col.Name
			if col.Primary {
				keyName = "PRIMARY"
			} else {
				keyName = uniqueIndexNameForColumn(schema, col.Name)
			}
			return 0, false, duplicateEntryError(schema.Name, keyName, values[col.Name])
		}
	}
	// Composite PK / composite UNIQUE constraints.
	var groups [][]string
	if schema.PKMode == "composite" && len(schema.PrimaryColumns) > 0 {
		groups = append(groups, schema.PrimaryColumns)
	}
	for _, g := range schema.UniqueGroups {
		if len(g) > 1 {
			groups = append(groups, g)
		}
	}
	for _, group := range groups {
		key, err := keyValuesForGroup(schema, group, values)
		if err != nil {
			return 0, false, err
		}
		if key == nil {
			continue
		}
		compIdx, ierr := db.compositeIndexForLocked(schema, group)
		if ierr != nil {
			return 0, false, ierr
		}
		if compIdx != nil {
			if slot, found := compIdx.Find(key); found && slot != ignoreSlot {
				return slot, true, nil
			}
		} else {
			var conflict uint64
			found := false
			err = t.Scan(func(slot uint64, raw []byte) error {
				if raw[0] != StatusLive || slot == ignoreSlot || found {
					return nil
				}
				oldVals, err := DecodeRow(schema, raw)
				if err != nil {
					return err
				}
				oldKey, err := keyValuesForGroup(schema, group, oldVals)
				if err != nil {
					return err
				}
				if len(oldKey) > 0 && string(oldKey) == string(key) {
					conflict = slot
					found = true
				}
				return nil
			})
			if err != nil {
				return 0, false, err
			}
			if found {
				return conflict, true, nil
			}
		}
		groupName := compositeUniqueGroupName(schema, group)
		if cache != nil {
			if _, dup := cache.groupKeys[compositeGroupKey(group)][string(key)]; dup {
				return 0, false, duplicateEntryError(schema.Name, groupName, values[group[0]])
			}
			continue
		}
		for _, pv := range pending {
			pkey, err := keyValuesForGroup(schema, group, pv)
			if err != nil {
				return 0, false, err
			}
			if len(pkey) > 0 && string(pkey) == string(key) {
				return 0, false, duplicateEntryError(schema.Name, groupName, pv[group[0]])
			}
		}
	}
	return 0, false, nil
}

func fkValueSet(schema *Schema, cols []string, values map[string]any) ([]any, bool, error) {
	out := make([]any, len(cols))
	for i, name := range cols {
		c := schema.ColumnByName(name)
		if c == nil {
			return nil, false, fmt.Errorf("FK column %q not found", name)
		}
		v := values[c.Name]
		if v == nil {
			return nil, false, nil // SQL: any NULL FK value skips check
		}
		out[i] = v
	}
	return out, true, nil
}

func (db *DB) checkFKInsertLocked(schema *Schema, values map[string]any) error {
	if len(schema.ForeignKeys) == 0 {
		return nil
	}
	return db.checkFKInsertWithPlanLocked(schema, values, nil)
}

func (db *DB) checkFKDeleteLocked(schema *Schema, oldVals map[string]any, ignoreSchema string, ignoreSlot uint64) error {
	// Check inbound references from all tables whose FK points at this table.
	for _, otherSchema := range db.cat.Tables {
		if len(otherSchema.ForeignKeys) == 0 {
			continue
		}
		for _, fk := range otherSchema.ForeignKeys {
			if strings.ToLower(fk.RefTable) != schema.Name {
				continue
			}
			refCols := fk.RefColumns
			if len(refCols) == 0 {
				if schema.PrimaryKey != "" {
					refCols = []string{schema.PrimaryKey}
				} else {
					refCols = schema.PrimaryColumns
				}
			}
			rvv, ok, err := fkValueSet(schema, refCols, oldVals)
			if err != nil || !ok {
				continue
			}
			if otherSchema.Name == ignoreSchema {
				// A row's own key changing: still check other rows; skip same slot below.
			}
			t := db.tableOrNil(otherSchema.Name)
			if t == nil {
				continue
			}
			err = t.Scan(func(slot uint64, raw []byte) error {
				if raw[0] != StatusLive || (otherSchema.Name == ignoreSchema && slot == ignoreSlot) {
					return nil
				}
				rowVals, err := DecodeRow(otherSchema, raw)
				if err != nil {
					return err
				}
				lvv, ok, err := fkValueSet(otherSchema, fk.Columns, rowVals)
				if err != nil || !ok {
					return err
				}
				if len(lvv) != len(rvv) {
					return nil
				}
				for i := range lvv {
					c, h, err := compareSQL(lvv[i], rvv[i])
					if err != nil {
						return err
					}
					if h || c != 0 {
						return nil
					}
				}
				return fmt.Errorf("FOREIGN KEY %s constraint prevents deleting/updating referenced row", fk.Name)
			})
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (db *DB) updateUniqueIndexesForChangeLocked(schema *Schema, slot uint64, oldVals, newVals map[string]any) error {
	for _, col := range indexedColumns(schema) {
		idx, ok := db.indexesForTable(schema.Name)[col.Name]
		if !ok || idx == nil {
			continue
		}
		var oldKey, newKey []byte
		if oldVals != nil {
			if v := oldVals[col.Name]; v != nil {
				oldKey, _ = keyBytesForColumn(col, v)
			}
		}
		if newVals != nil {
			if v := newVals[col.Name]; v != nil {
				var err error
				newKey, err = keyBytesForColumn(col, v)
				if err != nil {
					return err
				}
			}
		}
		if len(oldKey) == 0 && len(newKey) == 0 {
			continue
		}
		if len(oldKey) > 0 && len(newKey) > 0 && string(oldKey) == string(newKey) {
			continue
		}
		if len(oldKey) > 0 {
			idx.Delete(oldKey)
		}
		if len(newKey) > 0 {
			if err := idx.Insert(newKey, slot); err != nil {
				return err
			}
		}
	}
	for _, group := range compositeUniqueGroups(schema) {
		idx := db.lookupCompositeIndex(schema, group)
		if idx == nil {
			continue
		}
		var oldKey, newKey []byte
		if oldVals != nil {
			oldKey, _ = keyValuesForGroup(schema, group, oldVals)
		}
		if newVals != nil {
			var err error
			newKey, err = keyValuesForGroup(schema, group, newVals)
			if err != nil {
				return err
			}
		}
		if len(oldKey) == 0 && len(newKey) == 0 {
			continue
		}
		if len(oldKey) > 0 && len(newKey) > 0 && string(oldKey) == string(newKey) {
			continue
		}
		if len(oldKey) > 0 {
			idx.Delete(oldKey)
		}
		if len(newKey) > 0 {
			if err := idx.Insert(newKey, slot); err != nil {
				return err
			}
		}
	}
	return nil
}

func (db *DB) updateIndexesForChangeLocked(schema *Schema, slot uint64, oldVals, newVals map[string]any) error {
	if err := db.updateUniqueIndexesForChangeLocked(schema, slot, oldVals, newVals); err != nil {
		return err
	}
	db.maintainSecondaryIndexesForChangeLocked(schema, slot, oldVals, newVals)
	return nil
}

// updateIndexesForChangesLocked updates unique/composite indexes per change and
// then applies all secondary-index deltas in one batched cache pass.
func (db *DB) updateIndexesForChangesLocked(schema *Schema, changes []secondaryIndexChange) error {
	for i := range changes {
		ch := &changes[i]
		if err := db.updateUniqueIndexesForChangeLocked(schema, ch.slot, ch.oldVals, ch.newVals); err != nil {
			return err
		}
	}
	db.maintainSecondaryIndexesForChangesLocked(schema, changes)
	return nil
}

type insertOp struct {
	slot      uint64
	row       []byte
	oldRaw    []byte
	oldVals   map[string]any
	newVals   map[string]any
	delete    bool
	tombstone bool
}

func (db *DB) insertRowMapsLocked(schema *Schema, inputRows []map[string]any, onDup []query.Assignment, replace bool, params []any) (Result, error) {
	return db.insertRowMapsCore(schema, inputRows, onDup, replace, params, nil, false, false)
}

func (db *DB) insertRowMapsCore(schema *Schema, inputRows []map[string]any, onDup []query.Assignment, replace bool, params []any, allowedPartitions []string, ignore bool, fromSelect bool) (Result, error) {
	t := db.tableOrNil(schema.Name)
	if t == nil {
		return Result{}, fmt.Errorf("table %q does not exist", schema.Name)
	}
	if len(allowedPartitions) > 0 {
		if schema.Partition == nil || len(schema.Partition.Parts) == 0 {
			return Result{}, &mysqlDiagnosticError{code: 1747, state: "HY000", message: "PARTITION () clause on non partitioned table"}
		}
		for _, pn := range allowedPartitions {
			if !partitionNameExists(schema, pn) {
				return Result{}, partitionUnknownErr(pn, schema.Name)
			}
		}
	}
	backfill := db.effectiveBackfillRow(schema)
	alloc := newSlotAllocator(t, backfill)
	var autoBlock []uint64
	useAutoBlock := false
	var pkAutoCol *Column
	if schema.PKMode == "rowid" && schema.PrimaryKey != "" {
		if c := schema.ColumnByName(schema.PrimaryKey); c != nil && c.AutoIncrement {
			pkAutoCol = c
		}
	}
	if pkAutoCol != nil && !alloc.backfill {
		noAutoZero := db.sqlModeHas("NO_AUTO_VALUE_ON_ZERO")
		autoNeeded := 0
		for _, r := range inputRows {
			v, ok := r[pkAutoCol.Name]
			if !ok || v == nil {
				autoNeeded++
				continue
			}
			if n, okInt := intSQL(v); okInt && n == 0 && !noAutoZero {
				autoNeeded++
			}
		}
		if autoNeeded > 0 {
			blockN := len(inputRows)
			if fromSelect {
				// InnoDB bulk INSERT ... SELECT allocates 1,3,7,15... values.
				blockN = 1
				for blockN < len(inputRows) {
					blockN = blockN*2 + 1
				}
			}
			if blockN > 0 {
				autoBlock = make([]uint64, 0, blockN)
				for k := 0; k < blockN; k++ {
					sl, aerr := alloc.take()
					if aerr != nil {
						return Result{}, aerr
					}
					autoBlock = append(autoBlock, sl)
				}
				useAutoBlock = true
			}
		}
	}
	autoAssigned := 0
	var ops []insertOp
	var gapSlots []uint64
	pendingSlots := map[uint64]bool{}
	var pendingVals []map[string]any
	var affected, lastID int64

	assign := onDup
	ctxBase := newEvalCtx(db, params, nil)
	pendingCache := newPendingUniqueCache(schema)
	// ON DUPLICATE KEY UPDATE and REPLACE both require conflict detection.
	for rIdx, inVals := range inputRows {
		values := make(map[string]any, len(inVals))
		for k, v := range inVals {
			values[strings.ToLower(k)] = v
		}
		if err := db.checkInsertRequiredDefaults(schema, values, rIdx+1); err != nil {
			return Result{}, fmt.Errorf("row %d: %w", rIdx+1, err)
		}
		if err := applyRowDefaults(schema, values); err != nil {
			return Result{}, fmt.Errorf("row %d: %w", rIdx+1, err)
		}
		if err := db.prepareRowWrite(schema, values, rIdx+1); err != nil {
			return Result{}, fmt.Errorf("row %d: %w", rIdx+1, err)
		}
		if err := db.runBeforeTriggersLocked(schema, "insert", nil, values); err != nil {
			return Result{}, fmt.Errorf("row %d: %w", rIdx+1, err)
		}
		if len(allowedPartitions) > 0 {
			valsForPart := rowValuesFromMap(schema, values)
			matchedPartition := false
			for _, pn := range allowedPartitions {
				if partitionRowMatches(schema, valsForPart, pn) {
					matchedPartition = true
					break
				}
			}
			if !matchedPartition {
				return Result{}, &mysqlDiagnosticError{code: 1748, state: "HY000", message: "Found a row not matching the given partition set"}
			}
		}
		// Choose auto-increment slot/id before NOT NULL / generated checks.
		autoSlotSet := false
		var autoSlot uint64
		if pkAutoCol != nil {
			pkCol := pkAutoCol
			needAuto := values[pkCol.Name] == nil
			if !needAuto {
				if n, ok := intSQL(values[pkCol.Name]); ok && n == 0 && !db.sqlModeHas("NO_AUTO_VALUE_ON_ZERO") {
					needAuto = true
				}
			}
			if needAuto {
				var slot uint64
				if useAutoBlock {
					if autoAssigned >= len(autoBlock) {
						return Result{}, fmt.Errorf("row %d: auto-increment allocation exhausted", rIdx+1)
					}
					// Reuse the same block slot until a row is actually inserted,
					// matching MySQL's accepted-rows-then-trailing-gaps order.
					slot = autoBlock[autoAssigned]
				} else {
					var aerr error
					slot, aerr = alloc.take()
					if aerr != nil {
						return Result{}, aerr
					}
				}
				autoSlot = slot
				autoSlotSet = true
				values[pkCol.Name] = int64(autoSlot) + 1
			}
		}
		releaseAutoSlot := func() {
			if !autoSlotSet {
				return
			}
			if !useAutoBlock && alloc.backfill {
				alloc.release(autoSlot)
			}
			autoSlotSet = false
		}
		// Assign non-PK AUTO_INCREMENT columns (calculate max existing + 1).
		noAutoZero := db.sqlModeHas("NO_AUTO_VALUE_ON_ZERO")
		for ci := range schema.Columns {
			c := &schema.Columns[ci]
			if !c.AutoIncrement || (schema.PKMode == "rowid" && c.Name == schema.PrimaryKey) {
				continue
			}
			if v, ok := values[c.Name]; ok && v != nil {
				if n, okInt := intSQL(v); !okInt || n != 0 || noAutoZero {
					continue
				}
				// Explicit 0 on an AUTO_INCREMENT column generates the next
				// value unless NO_AUTO_VALUE_ON_ZERO preserves 0.
			}
			nextVal, err := db.nextAutoIncrementValueLocked(schema, c)
			if err != nil {
				return Result{}, err
			}
			for _, pv := range pendingVals {
				if nv, ok := intSQL(pv[c.Name]); ok && nv >= nextVal {
					nextVal = nv + 1
				}
			}
			values[c.Name] = nextVal
		}
		if err := applyRowGenerationChecks(schema, values); err != nil {
			return Result{}, fmt.Errorf("row %d: %w", rIdx+1, err)
		}
		if err := db.checkFKInsertWithPlanPendingLocked(schema, values, nil, pendingVals); err != nil {
			return Result{}, fmt.Errorf("row %d: %w", rIdx+1, err)
		}
		if err := db.checkSpecialUniqueIndexesLocked(schema, values, ^uint64(0), pendingVals); err != nil {
			if ignore && isDuplicateKeyError(err) {
				releaseAutoSlot()
				continue
			}
			return Result{}, fmt.Errorf("row %d: %w", rIdx+1, err)
		}

		conflictSlot, hasConflict, err := db.findConflictSlotLockedCached(schema, values, ^uint64(0), pendingVals, pendingCache)
		if err != nil {
			if ignore && isDuplicateKeyError(err) {
				releaseAutoSlot()
				continue
			}
			return Result{}, fmt.Errorf("row %d: %w", rIdx+1, err)
		}
		// Explicit rowid slot collision is also a primary-key conflict.
		rowidSlot := ^uint64(0)
		if schema.PKMode == "rowid" && schema.PrimaryKey != "" && values[schema.PrimaryKey] != nil {
			id, ok := intSQL(values[schema.PrimaryKey])
			if !ok || id < 1 {
				return Result{}, fmt.Errorf("row %d: primary key %s must be a positive integer", rIdx+1, schema.PrimaryKey)
			}
			rowidSlot = uint64(id - 1)
			alloc.reserve(rowidSlot)
			if !hasConflict && rowidSlot < t.SlotCount() {
				raw, err := t.ReadRow(rowidSlot)
				if err != nil {
					return Result{}, err
				}
				if raw[0] == StatusLive {
					conflictSlot, hasConflict = rowidSlot, true
				}
			}
		}

		if hasConflict && ignore && len(assign) == 0 && !replace {
			wasAuto := autoSlotSet
			releaseAutoSlot()
			if rowidSlot != ^uint64(0) && !(useAutoBlock && wasAuto) {
				alloc.release(rowidSlot)
			}
			continue
		}
		if hasConflict {
			oldRaw, err := t.ReadRow(conflictSlot)
			if err != nil {
				return Result{}, err
			}
			oldVals, err := DecodeRow(schema, oldRaw)
			if err != nil {
				return Result{}, err
			}
			if len(assign) > 0 {
				cur := map[string]any{}
				for k, v := range oldVals {
					cur[k] = v
				}
				explicit := map[string]bool{}
				for _, a := range assign {
					col := strings.ToLower(a.Column)
					if i := strings.LastIndexByte(col, '.'); i >= 0 {
						col = col[i+1:]
					}
					idx := schema.ColumnIndex(col)
					if idx < 0 {
						return Result{}, fmt.Errorf("unknown column %q in ON DUPLICATE KEY UPDATE", a.Column)
					}
					if schema.Columns[idx].GeneratedSQL != "" {
						continue
					}
					rel, _ := schemaValsRow(schema, cur)
					env := ctxBase.withRow(&rowCtx{rel: rel, vals: rel.rows[0]})
					env.valuesRow = values
					env.defaultLookup = func(name string) (any, error) {
						if name == "" {
							return nil, nil
						}
						cn := strings.ToLower(name)
						if i := strings.LastIndexByte(cn, '.'); i >= 0 {
							cn = cn[i+1:]
						}
						if _, ok := values[cn]; ok {
							return values[cn], nil
						}
						c := schema.ColumnByName(cn)
						if c != nil && c.HasDefault {
							return evalSQLExpr(env, c.DefaultSQL)
						}
						return nil, nil
					}
					v, err := evalE(env, a.Expr)
					if err != nil {
						return Result{}, fmt.Errorf("ON DUPLICATE KEY UPDATE %s: %w", a.Column, err)
					}
					cur[col] = v
					explicit[col] = true
				}
				if err := db.prepareRowWrite(schema, cur, rIdx+1); err != nil {
					return Result{}, err
				}
				if err := db.runBeforeTriggersLocked(schema, "update", oldVals, cur); err != nil {
					return Result{}, err
				}
				if err := applyRowGenerationChecks(schema, cur); err != nil {
					return Result{}, err
				}
				if err := db.checkFKInsertWithPlanPendingLocked(schema, cur, nil, pendingVals); err != nil {
					return Result{}, err
				}
				if err := db.checkSpecialUniqueIndexesLocked(schema, cur, conflictSlot, pendingVals); err != nil {
					return Result{}, err
				}
				if _, conflict, err := db.findConflictSlotLockedCached(schema, cur, conflictSlot, pendingVals, pendingCache); err != nil {
					return Result{}, err
				} else if conflict {
					return Result{}, bestDuplicateError(schema, cur)
				}
				newRaw, err := EncodeRow(schema, cur, StatusLive)
				if err != nil {
					return Result{}, err
				}
				ops = append(ops, insertOp{slot: conflictSlot, row: newRaw, oldRaw: oldRaw, oldVals: oldVals, newVals: cur})
				changed := false
				for k, v := range cur {
					ov := oldVals[k]
					c, n, err := compareSQL(v, ov)
					if err != nil || n || c != 0 {
						changed = true
						break
					}
				}
				if replace {
					affected += 2
				} else if changed {
					affected += 2
				}
				releaseAutoSlot()
				continue
			}
			if replace {
				// REPLACE: delete conflicting old row, then insert the new row.
				if rowidSlot == conflictSlot && rowidSlot != ^uint64(0) {
					newRaw, err := EncodeRow(schema, values, StatusLive)
					if err != nil {
						return Result{}, err
					}
					ops = append(ops, insertOp{slot: rowidSlot, row: newRaw, oldRaw: oldRaw, oldVals: oldVals, newVals: values})
					affected += 2
					continue
				}
				delRaw := append([]byte(nil), oldRaw...)
				delRaw[0] = StatusDeleted
				ops = append(ops, insertOp{slot: conflictSlot, row: delRaw, oldRaw: oldRaw, oldVals: oldVals, delete: true})
				affected++ // REPLACE counts the deleted conflicting row plus the new row
				// fall through to insert new row below
			} else {
				return Result{}, bestDuplicateError(schema, values)
			}
		}

		// Allocate slot for a new row.
		var slot uint64
		switch {
		case autoSlotSet:
			slot = autoSlot
		case schema.PKMode == "rowid" && schema.PrimaryKey != "":
			slot = rowidSlot
		default:
			var aerr error
			slot, aerr = alloc.take()
			if aerr != nil {
				return Result{}, aerr
			}
		}
		if pendingSlots[slot] {
			if ignore {
				if autoSlotSet {
					releaseAutoSlot()
				} else {
					alloc.release(slot)
				}
				continue
			}
			return Result{}, duplicateEntryError(schema.Name, "PRIMARY", values[schema.PrimaryKey])
		}
		newRaw, err := EncodeRow(schema, values, StatusLive)
		if err != nil {
			return Result{}, fmt.Errorf("row %d: %w", rIdx+1, err)
		}
		ops = append(ops, insertOp{slot: slot, row: newRaw, newVals: values})
		if autoSlotSet {
			if lastID == 0 {
				lastID = int64(autoSlot) + 1
			}
			if useAutoBlock && slot == autoSlot {
				autoAssigned++
			}
			autoSlotSet = false
		}
		pendingSlots[slot] = true
		pendingVals = append(pendingVals, values)
		if err := pendingCache.add(schema, values); err != nil {
			return Result{}, err
		}
		affected++
	}
	if useAutoBlock && autoAssigned < len(autoBlock) {
		gapSlots = append(gapSlots, autoBlock[autoAssigned:]...)
	}
	// Deduplicate trailing gap slots and skip any slot occupied by an op.
	seenGap := map[uint64]bool{}
	cleanGaps := gapSlots[:0]
	for _, sl := range gapSlots {
		if !seenGap[sl] {
			seenGap[sl] = true
			cleanGaps = append(cleanGaps, sl)
		}
	}
	gapSlots = cleanGaps
	for _, slot := range gapSlots {
		used := false
		for _, op := range ops {
			if op.slot == slot && !op.delete && !op.tombstone {
				used = true
				break
			}
		}
		if used {
			continue
		}
		tomb := make([]byte, schema.RowWidth)
		tomb[0] = StatusDeleted
		ops = append(ops, insertOp{slot: slot, row: tomb, tombstone: true})
	}
	if len(ops) == 0 {
		return Result{RowsAffected: 0, Message: "0 row(s) inserted"}, nil
	}
	opSlots := make([]uint64, len(ops))
	for i, op := range ops {
		opSlots[i] = op.slot
	}
	if err := db.acquireRowLocks(schema.Name, opSlots); err != nil {
		return Result{}, err
	}
	tx, err := db.beginTableTxn(t)
	if err != nil {
		return Result{}, err
	}
	for _, op := range ops {
		if err := db.putRowUndoLocked(t, tx, op.slot, op.row); err != nil {
			_ = tx.Rollback()
			return Result{}, err
		}
	}
	if err := db.commitDataTxn(tx); err != nil {
		return Result{}, err
	}
	alloc.commit()
	var freedSlots []uint64
	for _, op := range ops {
		if op.delete && !op.tombstone {
			freedSlots = append(freedSlots, op.slot)
		}
	}
	if len(freedSlots) > 0 {
		t.noteSlotsFreed(freedSlots)
	}
	if len(ops) == 1 && !ops[0].tombstone {
		op := ops[0]
		if op.delete {
			if err := db.updateIndexesForChangeLocked(schema, op.slot, op.oldVals, nil); err != nil {
				return Result{}, err
			}
		} else if err := db.updateIndexesForChangeLocked(schema, op.slot, op.oldVals, op.newVals); err != nil {
			return Result{}, err
		}
	} else {
		changes := make([]secondaryIndexChange, 0, len(ops))
		for _, op := range ops {
			if op.tombstone {
				continue
			}
			if op.delete {
				changes = append(changes, secondaryIndexChange{slot: op.slot, oldVals: op.oldVals})
			} else {
				changes = append(changes, secondaryIndexChange{slot: op.slot, oldVals: op.oldVals, newVals: op.newVals})
			}
		}
		if err := db.updateIndexesForChangesLocked(schema, changes); err != nil {
			return Result{}, err
		}
	}
	return Result{RowsAffected: affected, LastInsertID: lastID, Message: fmt.Sprintf("%d row(s) inserted", affected)}, nil
}

func canUseLegacyInsert(in *query.Insert, schema *Schema) bool {
	if in == nil || in.Unsupported != "" || in.Replace || in.Ignore || in.SelectQuery != nil || len(in.OnDuplicate) > 0 || len(in.SetAssignments) > 0 || in.HasAlias {
		return false
	}
	if len(in.Rows) == 0 {
		return false
	}
	for _, row := range in.Rows {
		for _, e := range row {
			if !exprLegacySimple(e) {
				return false
			}
		}
	}
	if schema.hasCompositeConstraints() || len(schema.ForeignKeys) > 0 || len(schema.CheckSQL) > 0 {
		return false
	}
	for i := range schema.Columns {
		c := &schema.Columns[i]
		if c.HasDefault || c.OnUpdateSQL != "" || c.GeneratedSQL != "" {
			return false
		}
		if c.AutoIncrement && !(schema.PKMode == "rowid" && c.Name == schema.PrimaryKey) {
			// Non-PK AUTO_INCREMENT assignment and NO_AUTO_VALUE_ON_ZERO are
			// handled by the general insert path.
			return false
		}
	}
	return true
}

func (db *DB) execInsertGeneral(in *query.Insert, params []any) (Result, error) {
	table := strings.ToLower(in.Table)
	if i := strings.LastIndexByte(table, '.'); i >= 0 {
		table = table[i+1:]
	}
	t, err := db.table(table)
	if err != nil {
		return Result{}, err
	}
	s := t.Schema
	colNames := make([]string, 0, len(in.Columns))
	for _, c := range in.Columns {
		cn := strings.ToLower(c)
		if i := strings.LastIndexByte(cn, '.'); i >= 0 {
			cn = cn[i+1:]
		}
		if s.ColumnIndex(cn) < 0 {
			return Result{}, fmt.Errorf("unknown column %q in table %s", c, s.Name)
		}
		colNames = append(colNames, cn)
	}
	ctx := newEvalCtx(db, params, nil)
	emptyRel := emptySchemaRelation(s)

	var rows []map[string]any
	switch {
	case in.SelectQuery != nil:
		rel, err := ctx.evalQuerySelect(in.SelectQuery)
		if err != nil {
			return Result{}, err
		}
		targetCols := colNames
		if len(targetCols) == 0 {
			targetCols = make([]string, len(s.Columns))
			for i, c := range s.Columns {
				targetCols[i] = c.Name
			}
		}
		if len(rel.cols) != len(targetCols) {
			return Result{}, fmt.Errorf("INSERT SELECT column count %d does not match target %d", len(rel.cols), len(targetCols))
		}
		for _, row := range rel.rows {
			m := map[string]any{}
			for i, cn := range targetCols {
				m[cn] = row[i]
			}
			rows = append(rows, m)
		}
	case len(in.SetAssignments) > 0:
		m := map[string]any{}
		for _, a := range in.SetAssignments {
			cn := strings.ToLower(a.Column)
			if i := strings.LastIndexByte(cn, '.'); i >= 0 {
				cn = cn[i+1:]
			}
			if s.ColumnIndex(cn) < 0 {
				return Result{}, fmt.Errorf("unknown column %q in table %s", a.Column, s.Name)
			}
			rel, vals := schemaValsRow(s, m)
			env := ctx.withRow(&rowCtx{rel: rel, vals: vals})
			env.defaultLookup = defaultLookupForSchema(s, env)
			v, err := evalE(env, a.Expr)
			if err != nil {
				return Result{}, err
			}
			m[cn] = v
		}
		rows = append(rows, m)
	default:
		targetCols := colNames
		if len(targetCols) == 0 {
			targetCols = make([]string, len(s.Columns))
			for i, c := range s.Columns {
				targetCols[i] = c.Name
			}
		}
		for rIdx, rowExprs := range in.Rows {
			if len(rowExprs) == 0 {
				// INSERT INTO t () VALUES () / INSERT INTO t VALUE (): apply
				// defaults for all columns.
				rows = append(rows, map[string]any{})
				continue
			}
			if len(rowExprs) != len(targetCols) {
				return Result{}, fmt.Errorf("row %d has %d values but %d columns", rIdx+1, len(rowExprs), len(targetCols))
			}
			m := map[string]any{}
			for i, e := range rowExprs {
				rel, vals := schemaValsRow(s, m)
				env := ctx.withRow(&rowCtx{rel: rel, vals: vals})
				env.defaultLookup = defaultLookupForSchema(s, env)
				env.valuesRow = m
				v, err := evalE(env, e)
				if err != nil {
					return Result{}, fmt.Errorf("row %d column %s: %w", rIdx+1, targetCols[i], err)
				}
				m[targetCols[i]] = v
			}
			rows = append(rows, m)
		}
	}
	if in.HasAlias && len(in.AliasColumns) > 0 {
		// Alias columns rename input columns; apply positionally if matching count.
		for _, m := range rows {
			for i, ac := range in.AliasColumns {
				if i < len(colNames) {
					if v, ok := m[colNames[i]]; ok {
						m[strings.ToLower(ac)] = v
					}
				}
			}
		}
	}
	_ = emptyRel
	return db.insertRowMapsCore(s, rows, in.OnDuplicate, in.Replace, params, in.Partition, in.Ignore, in.SelectQuery != nil)
}

func defaultLookupForSchema(s *Schema, env *evalCtx) func(string) (any, error) {
	return func(name string) (any, error) {
		if name == "" {
			return nil, nil
		}
		cn := strings.ToLower(name)
		if i := strings.LastIndexByte(cn, '.'); i >= 0 {
			cn = cn[i+1:]
		}
		c := s.ColumnByName(cn)
		if c == nil {
			return nil, fmt.Errorf("unknown column %q in DEFAULT()", name)
		}
		if c.HasDefault {
			return evalSQLExpr(env, c.DefaultSQL)
		}
		return nil, nil
	}
}

// sortRowsForDML sorts relation row indices according to order items.
func sortRowIndicesForDML(ctx *evalCtx, rel *relation, indices []int, orderBy []query.OrderItem) ([]int, error) {
	if len(orderBy) == 0 {
		return indices, nil
	}
	type entry struct {
		idx  int
		keys []any
	}
	entries := make([]entry, len(indices))
	for i, ri := range indices {
		rc := &rowCtx{rel: rel, vals: rel.rows[ri]}
		env := ctx.withRow(rc)
		keys := make([]any, len(orderBy))
		for k, o := range orderBy {
			e := o.Expr
			if e == nil {
				e = &query.ColumnRef{Name: o.Column}
			}
			v, err := evalE(env, e)
			if err != nil {
				return nil, err
			}
			keys[k] = v
		}
		entries[i] = entry{idx: ri, keys: keys}
	}
	sort.SliceStable(entries, func(i, j int) bool {
		for k, o := range orderBy {
			cmp, hn, err := compareSQL(entries[i].keys[k], entries[j].keys[k])
			if err != nil {
				return false
			}
			if hn {
				if entries[i].keys[k] == nil && entries[j].keys[k] == nil {
					continue
				}
				if entries[i].keys[k] == nil {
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
	out := make([]int, len(entries))
	for i, e := range entries {
		out[i] = e.idx
	}
	return out, nil
}

func (db *DB) nextAutoIncrementValueLocked(schema *Schema, col *Column) (int64, error) {
	t := db.tableOrNil(schema.Name)
	if t == nil {
		return 1, nil
	}
	var max int64
	err := t.Scan(func(slot uint64, raw []byte) error {
		if raw[0] != StatusLive {
			return nil
		}
		idx := schema.ColumnIndex(col.Name)
		if idx < 0 {
			return nil
		}
		v, err := DecodeColumn(schema, idx, raw)
		if err != nil {
			return err
		}
		if n, ok := intSQL(v); ok && n > max {
			max = n
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return max + 1, nil
}

func exprLegacySimple(e query.Expr) bool {
	switch x := e.(type) {
	case *query.Literal, *query.Placeholder:
		return true
	case *query.UnaryExpr:
		return exprLegacySimple(x.X)
	case *query.BinaryExpr:
		if x.Op != "+" && x.Op != "-" && x.Op != "*" && x.Op != "/" && x.Op != "%" {
			return false
		}
		return exprLegacySimple(x.Left) && exprLegacySimple(x.Right)
	case *query.IsNullExpr:
		return exprLegacySimple(x.X)
	default:
		return false
	}
}
