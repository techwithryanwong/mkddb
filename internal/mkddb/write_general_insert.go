package mkddb

import (
	"fmt"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

func rawGeneralInsertEligible(db *DB, s *Schema, in *query.Insert) bool {
	if in == nil || in.Unsupported != "" || in.Replace || in.Ignore || len(in.OnDuplicate) > 0 ||
		in.SelectQuery != nil || len(in.SetAssignments) > 0 || in.HasAlias || len(in.Rows) == 0 {
		return false
	}
	if len(db.triggers) > 0 || len(db.pendingTriggers) > 0 {
		return false
	}
	if s.Partition != nil && len(s.Partition.Parts) > 0 {
		return false
	}
	if len(s.CheckSQL) > 0 || schemaHasSpecialUniqueIndex(s) {
		return false
	}
	if s.PKMode != "rowid" && s.PKMode != "composite" {
		return false
	}
	if db.effectiveBackfillRow(s) {
		return false
	}
	if db.sqlModeHas("NO_AUTO_VALUE_ON_ZERO") {
		return false
	}
	for i := range s.Columns {
		c := &s.Columns[i]
		if c.GeneratedSQL != "" || c.OnUpdateSQL != "" {
			return false
		}
		if c.AutoIncrement {
			if !(s.PKMode == "rowid" && strings.EqualFold(c.Name, s.PrimaryKey)) {
				return false
			}
		}
		if c.HasDefault && !rawLiteralDefaultSQL(c.DefaultSQL) {
			return false
		}
	}
	for _, fk := range s.ForeignKeys {
		if strings.EqualFold(fk.RefTable, s.Name) {
			return false
		}
	}
	// Validate the target column list and literal row expressions up front.
	cols := in.Columns
	seen := map[string]bool{}
	if len(cols) > 0 {
		for _, cn := range cols {
			name := rawGeneralColName(cn)
			if s.ColumnIndex(name) < 0 || seen[name] {
				return false
			}
			seen[name] = true
		}
	}
	for _, row := range in.Rows {
		if len(row) != len(cols) {
			return false
		}
		for _, e := range row {
			if !exprLegacySimple(e) {
				return false
			}
		}
	}
	return true
}

func rawLiteralDefaultSQL(sql string) bool {
	s := strings.TrimSpace(sql)
	if s == "" {
		return false
	}
	up := strings.ToUpper(s)
	switch up {
	case "NULL", "TRUE", "FALSE":
		return true
	}
	if s[0] == '\'' || s[0] == '"' || s[0] == '-' || s[0] == '+' || (s[0] >= '0' && s[0] <= '9') {
		if s[0] == '\'' || s[0] == '"' {
			return true
		}
		if _, err := strconv.ParseFloat(s, 64); err == nil {
			return true
		}
	}
	return false
}

func rawGeneralRawFKInsertLocked(db *DB, s *Schema, raw []byte) error {
	if db.suppressFKCheck {
		return nil
	}
	for _, fk := range s.ForeignKeys {
		lv := make([]any, 0, len(fk.Columns))
		skip := false
		for _, cn := range fk.Columns {
			v, err := rawGeneralColumnValue(s, raw, cn)
			if err != nil {
				return err
			}
			if v == nil {
				skip = true
				break
			}
			lv = append(lv, v)
		}
		if skip {
			continue
		}
		refTbl := db.tableOrNil(strings.ToLower(strings.TrimSpace(fk.RefTable)))
		if refTbl == nil || refTbl.Schema == nil {
			return db.fkConstraintError(s, fk, nil, false)
		}
		refSchema := refTbl.Schema
		refCols := fkRefColumns(fk, refSchema)
		if len(refCols) != len(lv) {
			return db.fkConstraintError(s, fk, refSchema, false)
		}
		found := false
		slot, handled := db.fkParentSlotLookupLocked(refSchema, refCols, lv)
		if handled {
			if slot < refTbl.SlotCount() {
				ok, err := db.fkParentMatchesPlanOrRowLocked(refSchema, refTbl, slot, refCols, lv, nil)
				if err != nil {
					return err
				}
				found = ok
			}
		} else {
			refColIdx := make([]int, len(refCols))
			for i, rc := range refCols {
				ci := refSchema.ColumnIndex(rawGeneralColName(rc))
				if ci < 0 {
					return db.fkConstraintError(s, fk, refSchema, false)
				}
				refColIdx[i] = ci
			}
			rvv := make([]any, len(refCols))
			err := refTbl.Scan(func(slot uint64, rawp []byte) error {
				if found || len(rawp) == 0 || rawp[0] != StatusLive {
					return nil
				}
				okAll := true
				for i, ci := range refColIdx {
					v, err := DecodeColumn(refSchema, ci, rawp)
					if err != nil {
						return err
					}
					if v == nil {
						okAll = false
						break
					}
					rvv[i] = v
				}
				if okAll && fkValuesEqual(rvv, lv) {
					found = true
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
		if !found {
			return db.fkConstraintError(s, fk, refSchema, false)
		}
	}
	return nil
}

func rawGeneralInsertUniqueCols(s *Schema) []*Column {
	return indexedColumns(s)
}

func rawGeneralInsertGroupValue(s *Schema, raw []byte, group []string) (any, bool) {
	if len(group) == 0 {
		return nil, false
	}
	col := s.ColumnByName(strings.ToLower(strings.TrimSpace(group[0])))
	if col == nil {
		return nil, false
	}
	ci := s.ColumnIndex(col.Name)
	if ci < 0 {
		return nil, false
	}
	v, err := DecodeColumn(s, ci, raw)
	if err != nil || v == nil {
		return nil, false
	}
	return v, true
}

// tryExecInsertGeneralRaw inserts literal VALUES rows directly into fixed-width
// rows for schemas with defaults, AUTO_INCREMENT, unique/composite keys, or
// foreign keys, while preserving the general path's constraint and WAL/history
// semantics. Returns handled=false for shapes it does not cover.
func (db *DB) tryExecInsertGeneralRaw(t *Table, s *Schema, in *query.Insert, params []any) (Result, bool, error) {
	if !rawGeneralInsertEligible(db, s, in) {
		return Result{}, false, nil
	}
	colNames := in.Columns
	if len(colNames) == 0 {
		colNames = make([]string, len(s.Columns))
		for i := range s.Columns {
			colNames[i] = s.Columns[i].Name
		}
	}
	colIdxByName := make([]int, len(colNames))
	for i, cn := range colNames {
		ci := s.ColumnIndex(rawGeneralColName(cn))
		if ci < 0 {
			return Result{}, false, nil
		}
		colIdxByName[i] = ci
	}
	// Pre-evaluate literal defaults once per column.
	ctx := newEvalCtx(db, params, nil)
	defaultVal := make([]any, len(s.Columns))
	hasDefault := make([]bool, len(s.Columns))
	for i := range s.Columns {
		c := &s.Columns[i]
		if c.HasDefault {
			v, err := evalSQLExpr(ctx, c.DefaultSQL)
			if err != nil {
				return Result{}, false, nil
			}
			defaultVal[i] = normalizeLiteralScalar(v)
			hasDefault[i] = true
		}
	}
	type rawInsertRow struct {
		row        []byte
		slot       uint64
		assignedID int64
		autoSlot   bool
	}
	rows := make([]rawInsertRow, 0, len(in.Rows))
	valsPerRow := make([][]any, len(in.Rows))
	// Build values for every row first so AUTO_INCREMENT block allocation sees
	// the same input as insertRowMapsCore.
	for rIdx, rowExprs := range in.Rows {
		vals := make([]any, len(s.Columns))
		present := make([]bool, len(s.Columns))
		for i, e := range rowExprs {
			v, err := evalConst(e, params)
			if err != nil {
				return Result{}, false, nil
			}
			ci := colIdxByName[i]
			vals[ci] = v
			present[ci] = true
		}
		for ci := range s.Columns {
			if present[ci] {
				continue
			}
			c := &s.Columns[ci]
			if c.GeneratedSQL != "" || c.AutoIncrement {
				continue
			}
			if c.HasDefault {
				vals[ci] = defaultVal[ci]
				present[ci] = true
				continue
			}
			if c.Nullable {
				vals[ci] = nil
				present[ci] = true
				continue
			}
			msg := fmt.Sprintf("Field '%s' doesn't have a default value", c.Name)
			if db.strictMode() {
				return Result{}, true, fmt.Errorf("row %d: %w", rIdx+1, &mysqlDiagnosticError{code: 1364, state: "HY000", message: msg})
			}
			db.addWarning("Warning", 1364, msg)
			vals[ci] = implicitColumnDefault(c)
			present[ci] = true
		}
		valsPerRow[rIdx] = vals
		_ = present
	}
	backfill := db.effectiveBackfillRow(s)
	if backfill {
		return Result{}, false, nil
	}
	alloc := newSlotAllocator(t, backfill)
	var pkAutoIdx = -1
	if s.PKMode == "rowid" && s.PrimaryKey != "" {
		if c := s.ColumnByName(s.PrimaryKey); c != nil && c.AutoIncrement {
			pkAutoIdx = s.ColumnIndex(c.Name)
		}
	}
	var autoBlock []uint64
	useAutoBlock := false
	if pkAutoIdx >= 0 {
		autoNeeded := 0
		for rIdx := range in.Rows {
			vals := valsPerRow[rIdx]
			provided := false
			for _, cj := range colIdxByName {
				if cj == pkAutoIdx {
					provided = true
					break
				}
			}
			if !provided || vals[pkAutoIdx] == nil {
				autoNeeded++
				continue
			}
			if n, ok := intSQL(vals[pkAutoIdx]); ok && n == 0 {
				autoNeeded++
			}
		}
		if autoNeeded > 0 {
			autoBlock = make([]uint64, 0, len(in.Rows))
			for k := 0; k < len(in.Rows); k++ {
				sl, err := alloc.take()
				if err != nil {
					return Result{}, true, err
				}
				autoBlock = append(autoBlock, sl)
			}
			useAutoBlock = true
		}
	}
	autoAssigned := 0
	var ops []insertOp
	var affected, lastID int64
	pendingSlots := map[uint64]bool{}
	pendingColKeys := map[string]map[string]bool{}
	pendingGroupKeys := map[string]map[string]bool{}
	groupIndexes := map[string]*CompositeHashIndex{}
	groups := compositeUniqueGroups(s)
	var changes []secondaryIndexChange

	for rIdx := range in.Rows {
		vals := valsPerRow[rIdx]
		// Determine PK auto assignment.
		autoSlotSet := false
		var autoSlot uint64
		if pkAutoIdx >= 0 {
			provided := false
			for _, cj := range colIdxByName {
				if cj == pkAutoIdx {
					provided = true
					break
				}
			}
			needAuto := !provided || vals[pkAutoIdx] == nil
			if !needAuto {
				if n, ok := intSQL(vals[pkAutoIdx]); ok && n == 0 {
					needAuto = true
				}
			}
			if needAuto {
				if useAutoBlock {
					if autoAssigned >= len(autoBlock) {
						return Result{}, true, fmt.Errorf("row %d: auto-increment allocation exhausted", rIdx+1)
					}
					autoSlot = autoBlock[autoAssigned]
				} else {
					sl, err := alloc.take()
					if err != nil {
						return Result{}, true, err
					}
					autoSlot = sl
				}
				autoSlotSet = true
				vals[pkAutoIdx] = int64(autoSlot) + 1
			}
		}
		// Prepare conversions for all resolved non-nil values.
		for ci := range s.Columns {
			v := vals[ci]
			if v == nil {
				continue
			}
			nv, err := db.prepareColumnWrite(&s.Columns[ci], v, rIdx+1)
			if err != nil {
				return Result{}, true, fmt.Errorf("row %d: %w", rIdx+1, err)
			}
			vals[ci] = nv
		}
		// NOT NULL / primary key validation (no generated/check columns are
		// eligible for this fast path).
		for ci := range s.Columns {
			c := &s.Columns[ci]
			v := vals[ci]
			if v == nil && !c.Nullable && !(c.AutoIncrement && c.Primary) {
				return Result{}, true, fmt.Errorf("row %d: %w", rIdx+1, &mysqlDiagnosticError{code: 1048, message: fmt.Sprintf("Column '%s' cannot be null", c.Name)})
			}
			if c.Primary && v == nil {
				return Result{}, true, fmt.Errorf("row %d: %w", rIdx+1, &mysqlDiagnosticError{code: 1048, message: fmt.Sprintf("Column '%s' cannot be null", c.Name)})
			}
		}
		// Encode fixed-width row once.
		row := make([]byte, s.RowWidth)
		row[0] = StatusLive
		for ci := range s.Columns {
			c := &s.Columns[ci]
			v := vals[ci]
			if v == nil {
				if !c.Nullable && !(c.AutoIncrement && c.Primary) {
					return Result{}, true, fmt.Errorf("row %d: column %s is NOT NULL", rIdx+1, c.Name)
				}
				if c.Primary {
					return Result{}, true, fmt.Errorf("row %d: %w", rIdx+1, &mysqlDiagnosticError{code: 1048, message: fmt.Sprintf("Column '%s' cannot be null", c.Name)})
				}
				SetNull(s, row, ci, true)
				continue
			}
			enc, err := EncodeColumnValue(c, v)
			if err != nil {
				return Result{}, true, fmt.Errorf("row %d: column %s: %w", rIdx+1, c.Name, err)
			}
			copy(row[c.Offset:c.Offset+c.Width], enc)
		}
		// Unique/composite conflict checks against existing indexes and rows
		// already accepted in this statement.
		slot := uint64(0)
		assignedID := int64(0)
		if s.PKMode == "rowid" {
			pkIdx := s.ColumnIndex(s.PrimaryKey)
			id, ok := asInt(vals[pkIdx])
			if !ok || id < 1 {
				return Result{}, true, fmt.Errorf("row %d: primary key %s must be a positive integer", rIdx+1, s.PrimaryKey)
			}
			slot = uint64(id - 1)
			assignedID = id
			alloc.reserve(slot)
			if autoSlotSet {
				slot = autoSlot
			}
			if pendingSlots[slot] {
				return Result{}, true, duplicateEntryError(s.Name, "PRIMARY", vals[pkIdx])
			}
			if slot < t.SlotCount() {
				live := false
				_ = t.WithRawRow(slot, func(raw []byte) error {
					if len(raw) > 0 && raw[0] == StatusLive {
						live = true
					}
					return nil
				})
				if live {
					return Result{}, true, duplicateEntryError(s.Name, "PRIMARY", vals[pkIdx])
				}
			}
		} else {
			sl, err := alloc.take()
			if err != nil {
				return Result{}, true, err
			}
			slot = sl
		}
		for _, col := range rawGeneralInsertUniqueCols(s) {
			ci := s.ColumnIndex(col.Name)
			v := vals[ci]
			if v == nil {
				if col.Primary {
					return Result{}, true, fmt.Errorf("row %d: primary key %s cannot be NULL", rIdx+1, col.Name)
				}
				continue
			}
			key, err := keyBytesForColumn(col, v)
			if err != nil {
				return Result{}, true, fmt.Errorf("row %d: column %s: %w", rIdx+1, col.Name, err)
			}
			ks := string(key)
			if pendingColKeys[col.Name][ks] {
				return Result{}, true, duplicateEntryError(s.Name, uniqueIndexNameForColumn(s, col.Name), v)
			}
			if idx := db.indexesForTable(s.Name)[col.Name]; idx != nil {
				if _, found := idx.Find(key); found {
					return Result{}, true, duplicateEntryError(s.Name, uniqueIndexNameForColumn(s, col.Name), v)
				}
			}
		}
		for _, group := range groups {
			key, err := rawKeyValuesForGroup(s, group, row)
			if err != nil {
				return Result{}, true, err
			}
			if key == nil {
				continue
			}
			gk := compositeGroupKey(group)
			if pendingGroupKeys[gk][string(key)] {
				errV := vals[s.ColumnIndex(s.ColumnByName(group[0]).Name)]
				return Result{}, true, duplicateEntryError(s.Name, compositeUniqueGroupName(s, group), errV)
			}
			idx := groupIndexes[gk]
			if idx == nil {
				idx, err = db.compositeIndexForLocked(s, group)
				if err != nil {
					return Result{}, true, err
				}
				if idx == nil {
					return Result{}, false, nil
				}
				groupIndexes[gk] = idx
			}
			if _, found := idx.Find(key); found {
				errV := vals[s.ColumnIndex(s.ColumnByName(group[0]).Name)]
				return Result{}, true, duplicateEntryError(s.Name, compositeUniqueGroupName(s, group), errV)
			}
		}
		if err := rawGeneralRawFKInsertLocked(db, s, row); err != nil {
			return Result{}, true, fmt.Errorf("row %d: %w", rIdx+1, err)
		}
		// Accept the row and register its keys for later rows in this statement.
		pendingSlots[slot] = true
		for _, col := range rawGeneralInsertUniqueCols(s) {
			ci := s.ColumnIndex(col.Name)
			v := vals[ci]
			if v == nil {
				continue
			}
			key, err := keyBytesForColumn(col, v)
			if err != nil {
				return Result{}, true, err
			}
			if pendingColKeys[col.Name] == nil {
				pendingColKeys[col.Name] = map[string]bool{}
			}
			pendingColKeys[col.Name][string(key)] = true
		}
		for _, group := range groups {
			key, err := rawKeyValuesForGroup(s, group, row)
			if err != nil || key == nil {
				continue
			}
			gk := compositeGroupKey(group)
			if pendingGroupKeys[gk] == nil {
				pendingGroupKeys[gk] = map[string]bool{}
			}
			pendingGroupKeys[gk][string(key)] = true
		}
		ops = append(ops, insertOp{slot: slot, row: row})
		if autoSlotSet {
			if lastID == 0 {
				lastID = int64(autoSlot) + 1
			}
			if useAutoBlock {
				autoAssigned++
			}
		}
		affected++
		rows = append(rows, rawInsertRow{row: row, slot: slot, assignedID: assignedID, autoSlot: autoSlotSet})
	}
	if useAutoBlock && autoAssigned < len(autoBlock) {
		seenGap := map[uint64]bool{}
		for _, sl := range autoBlock[autoAssigned:] {
			if seenGap[sl] {
				continue
			}
			seenGap[sl] = true
			used := false
			for _, op := range ops {
				if op.slot == sl {
					used = true
					break
				}
			}
			if used {
				continue
			}
			tomb := make([]byte, s.RowWidth)
			tomb[0] = StatusDeleted
			ops = append(ops, insertOp{slot: sl, row: tomb, tombstone: true})
		}
	}
	if len(ops) == 0 {
		return Result{RowsAffected: 0, Message: "0 row(s) inserted"}, true, nil
	}
	opSlots := make([]uint64, len(ops))
	for i, op := range ops {
		opSlots[i] = op.slot
	}
	if err := db.acquireRowLocks(s.Name, opSlots); err != nil {
		return Result{}, true, err
	}
	tx, err := db.beginTableTxn(t)
	if err != nil {
		return Result{}, true, err
	}
	for _, op := range ops {
		if err := db.putRowUndoLocked(t, tx, op.slot, op.row); err != nil {
			_ = tx.Rollback()
			return Result{}, true, err
		}
	}
	if err := db.commitDataTxn(tx); err != nil {
		return Result{}, true, err
	}
	alloc.commit()
	// Maintain unique/composite hash indexes and batched secondary indexes.
	for _, r := range rows {
		for _, col := range rawGeneralInsertUniqueCols(s) {
			idx, ok := db.indexesForTable(s.Name)[col.Name]
			if !ok || idx == nil {
				continue
			}
			ci := s.ColumnIndex(col.Name)
			v, err := DecodeColumn(s, ci, r.row)
			if err != nil {
				return Result{}, true, err
			}
			if v == nil {
				continue
			}
			key, err := keyBytesForColumn(col, v)
			if err != nil {
				return Result{}, true, err
			}
			if err := idx.Insert(key, r.slot); err != nil {
				return Result{}, true, err
			}
		}
		for _, group := range groups {
			idx := db.lookupCompositeIndex(s, group)
			if idx == nil {
				continue
			}
			key, err := rawKeyValuesForGroup(s, group, r.row)
			if err != nil {
				return Result{}, true, err
			}
			if key == nil {
				continue
			}
			if err := idx.Insert(key, r.slot); err != nil {
				return Result{}, true, err
			}
		}
		changes = append(changes, secondaryIndexChange{slot: r.slot, newRaw: r.row})
	}
	db.maintainSecondaryIndexesForChangesLocked(s, changes)
	return Result{RowsAffected: affected, LastInsertID: lastID, Message: fmt.Sprintf("%d row(s) inserted", affected)}, true, nil
}
