package mkddb

import (
	"bytes"
	"fmt"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// rawUpdateAssign is one pre-parsed SET assignment for the raw fixed-width
// UPDATE fast path.
type rawUpdateAssign struct {
	colIdx   int
	col      *Column
	expr     query.Expr
	constVal any
	isConst  bool
}

func exprHasColumnRef(e query.Expr) bool {
	switch x := e.(type) {
	case *query.ColumnRef:
		return true
	case *query.UnaryExpr:
		return exprHasColumnRef(x.X)
	case *query.BinaryExpr:
		return exprHasColumnRef(x.Left) || exprHasColumnRef(x.Right)
	}
	return false
}

func rawUpdateExprEligible(e query.Expr) bool {
	if e == nil || exprContainsSubquery(e) || exprContainsVolatile(e) {
		return false
	}
	return true
}

func schemaHasSpecialUniqueIndex(s *Schema) bool {
	for i := range s.Indexes {
		idx := &s.Indexes[i]
		if idx.Unique && indexHasSpecialParts(*idx) {
			return true
		}
	}
	return false
}

func rawUpdateEligible(db *DB, s *Schema, u *query.Update) bool {
	if len(db.triggers) > 0 || len(db.pendingTriggers) > 0 {
		return false
	}
	if len(indexedColumns(s)) > 0 || len(compositeUniqueGroups(s)) > 0 {
		return false
	}
	if s.Partition != nil && len(s.Partition.Parts) > 0 {
		return false
	}
	if schemaHasSpecialUniqueIndex(s) {
		return false
	}
	for _, a := range u.Assignments {
		if !rawUpdateExprEligible(a.Expr) {
			return false
		}
	}
	return true
}

func columnStorageValueEqual(col *Column, oldValue, newValue any) (bool, error) {
	if oldValue == nil || newValue == nil {
		return oldValue == nil && newValue == nil, nil
	}
	if col.Type.Kind == TypeChar {
		oldValue = strings.TrimRight(stringSQL(oldValue), " ")
		newValue = strings.TrimRight(stringSQL(newValue), " ")
	}
	oldBytes, err := EncodeColumnValue(col, oldValue)
	if err != nil {
		return false, err
	}
	newBytes, err := EncodeColumnValue(col, newValue)
	if err != nil {
		return false, err
	}
	return bytes.Equal(oldBytes, newBytes), nil
}

func rawInsertEligible(db *DB, s *Schema) bool {
	if len(db.triggers) > 0 || len(db.pendingTriggers) > 0 {
		return false
	}
	if len(indexedColumns(s)) > 0 || schemaHasSpecialUniqueIndex(s) {
		return false
	}
	if s.Partition != nil && len(s.Partition.Parts) > 0 {
		return false
	}
	if s.hasCompositeConstraints() {
		return false
	}
	return true
}

// tryExecInsertLegacyRaw executes a single-row INSERT (legacy simple-literal
// shape) directly into fixed-width row bytes without building a decoded
// map->encode->decode cycle. It returns handled=false for shapes needing the
// generic legacy insert path.
func (db *DB) tryExecInsertLegacyRaw(t *Table, s *Schema, colNames []string, in *query.Insert, params []any) (Result, bool, error) {
	if len(in.Rows) != 1 || !rawInsertEligible(db, s) {
		return Result{}, false, nil
	}
	rowExprs := in.Rows[0]
	if len(rowExprs) != len(colNames) {
		return Result{}, true, fmt.Errorf("row 1 has %d values but %d columns", len(rowExprs), len(colNames))
	}
	vals := make([]any, len(s.Columns))
	present := make([]bool, len(s.Columns))
	for i, e := range rowExprs {
		ci := s.ColumnIndex(colNames[i])
		if ci < 0 {
			return Result{}, true, fmt.Errorf("unknown column %q in table %s", colNames[i], s.Name)
		}
		v, err := evalConst(e, params)
		if err != nil {
			return Result{}, true, fmt.Errorf("row 1 column %s: %w", colNames[i], err)
		}
		vals[ci] = v
		present[ci] = true
	}
	// checkInsertRequiredDefaults equivalent, schema column order.
	for ci := range s.Columns {
		c := &s.Columns[ci]
		if c.GeneratedSQL != "" || c.AutoIncrement || c.HasDefault || c.Nullable {
			continue
		}
		if present[ci] {
			continue
		}
		msg := fmt.Sprintf("Field '%s' doesn't have a default value", c.Name)
		if db.strictMode() {
			return Result{}, true, fmt.Errorf("row 1: %w", &mysqlDiagnosticError{code: 1364, state: "HY000", message: msg})
		}
		db.addWarning("Warning", 1364, msg)
		vals[ci] = implicitColumnDefault(c)
		present[ci] = true
	}
	// prepareRowWrite equivalent for non-null provided/defaulted columns.
	for ci := range s.Columns {
		col := &s.Columns[ci]
		if !present[ci] || vals[ci] == nil {
			continue
		}
		nv, err := db.prepareColumnWrite(col, vals[ci], 1)
		if err != nil {
			return Result{}, true, fmt.Errorf("row 1: %w", err)
		}
		vals[ci] = nv
	}

	alloc := newSlotAllocator(t, db.effectiveBackfillRow(s))
	var slot uint64
	var assignedID int64
	if s.PKMode == "rowid" {
		pkName := s.PrimaryKey
		pkCol := s.ColumnByName(pkName)
		pkIdx := s.ColumnIndex(pkName)
		hasID := pkIdx >= 0 && present[pkIdx] && vals[pkIdx] != nil
		if hasID {
			id, ok := asInt(vals[pkIdx])
			if !ok || id < 1 {
				return Result{}, true, fmt.Errorf("primary key %s must be a positive integer", pkName)
			}
			slot = uint64(id - 1)
			alloc.reserve(slot)
			assignedID = id
		} else if pkCol != nil && pkCol.AutoIncrement {
			var aerr error
			slot, aerr = alloc.take()
			if aerr != nil {
				return Result{}, true, aerr
			}
			assignedID = int64(slot) + 1
			vals[pkIdx] = assignedID
			present[pkIdx] = true
		} else {
			return Result{}, true, fmt.Errorf("primary key %s value is required", pkName)
		}
	} else {
		var aerr error
		slot, aerr = alloc.take()
		if aerr != nil {
			return Result{}, true, aerr
		}
		if s.PKMode == "index" {
			pkCol := s.ColumnByName(s.PrimaryKey)
			pkIdx := s.ColumnIndex(pkCol.Name)
			if pkIdx < 0 || !present[pkIdx] || vals[pkIdx] == nil {
				return Result{}, true, fmt.Errorf("primary key %s value is required", pkCol.Name)
			}
		}
	}

	row := make([]byte, s.RowWidth)
	row[0] = StatusLive
	for ci := range s.Columns {
		col := &s.Columns[ci]
		v := vals[ci]
		if !present[ci] || v == nil {
			if !col.Nullable {
				return Result{}, true, fmt.Errorf("row 1: column %s is NOT NULL", col.Name)
			}
			row[1+ci/8] |= 1 << uint(ci%8)
			continue
		}
		enc, err := EncodeColumnValue(col, v)
		if err != nil {
			return Result{}, true, fmt.Errorf("row 1: column %s: %w", col.Name, err)
		}
		copy(row[col.Offset:col.Offset+col.Width], enc)
	}

	var slotArr [1]uint64
	slotArr[0] = slot
	if err := db.acquireRowLocks(s.Name, slotArr[:]); err != nil {
		return Result{}, true, err
	}
	if s.PKMode == "rowid" && slot < t.SlotCount() {
		raw, err := db.readVisibleRow(t, slot)
		if err != nil {
			return Result{}, true, err
		}
		if len(raw) > 0 && raw[0] == StatusLive {
			return Result{}, true, duplicateEntryError(s.Name, "PRIMARY", int64(slot+1))
		}
	}
	tx, err := db.beginTableTxn(t)
	if err != nil {
		return Result{}, true, err
	}
	if err := db.putRowUndoLocked(t, tx, slot, row); err != nil {
		_ = tx.Rollback()
		return Result{}, true, err
	}
	if err := db.commitDataTxn(tx); err != nil {
		return Result{}, true, err
	}
	alloc.commit()
	db.maintainSecondaryIndexesForRawChangeLocked(s, slot, nil, row)
	return Result{RowsAffected: 1, LastInsertID: assignedID, Message: "1 row(s) inserted"}, true, nil
}

// tryExecUpdateLegacyRaw executes a simple single-table UPDATE directly on
// fixed-width row bytes: it evaluates assignments against the raw row, encodes
// only the assigned columns, and writes the pre-image captured in pass 2
// through one staged WAL transaction. It returns handled=false when the
// statement shape requires the general decoded-map path.
func (db *DB) tryExecUpdateLegacyRaw(t *Table, s *Schema, u *query.Update, params []any, plan *Plan, candidateSlots []uint64) (Result, bool, error) {
	if !rawUpdateEligible(db, s, u) {
		return Result{}, false, nil
	}
	assigns := make([]rawUpdateAssign, 0, len(u.Assignments))
	for _, a := range u.Assignments {
		name := strings.ToLower(a.Column)
		ci := s.ColumnIndex(name)
		if ci < 0 {
			return Result{}, true, nil
		}
		ra := rawUpdateAssign{colIdx: ci, col: &s.Columns[ci], expr: a.Expr}
		if !exprHasColumnRef(a.Expr) {
			v, err := evalConst(a.Expr, params)
			if err != nil {
				return Result{}, true, err
			}
			ra.constVal = v
			ra.isConst = true
		}
		assigns = append(assigns, ra)
	}
	// Preparation order follows schema column order like prepareRowWrite.
	prepOrder := make([]int, len(assigns))
	for i := range prepOrder {
		prepOrder[i] = i
	}
	for i := 1; i < len(prepOrder); i++ {
		for j := i; j > 0 && assigns[prepOrder[j]].colIdx < assigns[prepOrder[j-1]].colIdx; j-- {
			prepOrder[j], prepOrder[j-1] = prepOrder[j-1], prepOrder[j]
		}
	}

	type rawChange struct {
		slot   uint64
		oldRaw []byte
		newRow []byte
	}
	var changes []rawChange
	var matched int64
	vals := make([]any, len(assigns))
	encs := make([][]byte, len(assigns))
	changedFlags := make([]bool, len(assigns))
	for _, slot := range candidateSlots {
		raw, err := db.readVisibleRow(t, slot)
		if err != nil {
			return Result{}, true, err
		}
		if len(raw) == 0 || raw[0] != StatusLive {
			continue
		}
		if plan.Where != nil {
			v, err := evalRowExpr(plan.Where, s, raw, params)
			if err != nil {
				return Result{}, true, err
			}
			ok, err := truthyValue(v)
			if err != nil {
				return Result{}, true, err
			}
			if !ok {
				continue
			}
		}
		matched++
		for i := range assigns {
			a := &assigns[i]
			var v any
			if a.isConst {
				v = a.constVal
			} else {
				v, err = evalRowExpr(a.expr, s, raw, params)
				if err != nil {
					return Result{}, true, err
				}
			}
			vals[i] = v
			encs[i] = nil
			changedFlags[i] = false
		}
		for _, ai := range prepOrder {
			v := vals[ai]
			if v == nil {
				continue
			}
			pv, err := db.prepareColumnWrite(assigns[ai].col, v, int(slot)+1)
			if err != nil {
				return Result{}, true, err
			}
			vals[ai] = pv
		}
		anyChanged := false
		for i := range assigns {
			a := &assigns[i]
			col := a.col
			newV := vals[i]
			oldV, err := DecodeColumn(s, a.colIdx, raw)
			if err != nil {
				return Result{}, true, err
			}
			if oldV == nil && newV == nil {
				continue
			}
			if oldV != nil && newV != nil {
				eq, err := columnStorageValueEqual(col, oldV, newV)
				if err != nil {
					return Result{}, true, err
				}
				if eq {
					continue
				}
			}
			// Column value changed. Encode the new storage bytes (nil stays null).
			if newV != nil {
				enc, err := EncodeColumnValue(col, newV)
				if err != nil {
					// Match EncodeRow's "column %s: %w" wrapping.
					return Result{}, true, fmt.Errorf("column %s: %w", col.Name, err)
				}
				encs[i] = enc
			} else if !col.Nullable {
				return Result{}, true, fmt.Errorf("column %s is NOT NULL", col.Name)
			}
			changedFlags[i] = true
			anyChanged = true
		}
		if !anyChanged {
			continue
		}
		newRow := make([]byte, len(raw))
		copy(newRow, raw)
		for i := range assigns {
			if !changedFlags[i] {
				continue
			}
			col := assigns[i].col
			if vals[i] == nil {
				SetNull(s, newRow, assigns[i].colIdx, true)
				clear(newRow[col.Offset : col.Offset+col.Width])
				continue
			}
			SetNull(s, newRow, assigns[i].colIdx, false)
			clear(newRow[col.Offset : col.Offset+col.Width])
			copy(newRow[col.Offset:col.Offset+col.Width], encs[i])
		}
		changes = append(changes, rawChange{slot: slot, oldRaw: raw, newRow: newRow})
	}
	if len(changes) == 0 {
		return Result{RowsMatched: matched, Message: "0 row(s) updated"}, true, nil
	}
	tx, err := db.beginTableTxn(t)
	if err != nil {
		return Result{}, true, err
	}
	for _, ch := range changes {
		var uerr error
		if db.txActive {
			// Inside an explicit transaction the snapshot-visible old row may
			// differ from the physical pre-image; capture undo/history from the
			// current row like the legacy map path does.
			uerr = db.putRowUndoLocked(t, tx, ch.slot, ch.newRow)
		} else {
			uerr = db.putRowUndoRawLocked(t, tx, ch.slot, ch.newRow, ch.oldRaw)
		}
		if uerr != nil {
			_ = tx.Rollback()
			return Result{}, true, uerr
		}
	}
	prevGrace := db.stmtSyncGrace
	db.stmtSyncGrace = true
	err = db.commitDataTxn(tx)
	db.stmtSyncGrace = prevGrace
	if err != nil {
		return Result{}, true, err
	}
	if len(changes) == 1 {
		db.maintainSecondaryIndexesForRawChangeLocked(s, changes[0].slot, changes[0].oldRaw, changes[0].newRow)
	} else {
		idxChanges := make([]secondaryIndexChange, 0, len(changes))
		for _, ch := range changes {
			idxChanges = append(idxChanges, secondaryIndexChange{slot: ch.slot, oldRaw: ch.oldRaw, newRaw: ch.newRow})
		}
		db.maintainSecondaryIndexesForChangesLocked(s, idxChanges)
	}
	return Result{RowsAffected: int64(len(changes)), RowsMatched: matched, Message: fmt.Sprintf("%d row(s) updated", len(changes))}, true, nil
}
