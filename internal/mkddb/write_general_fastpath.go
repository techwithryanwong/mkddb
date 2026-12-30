package mkddb

import (
	"fmt"
	"sort"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

type rawGeneralOrderKey struct {
	slot uint64
	keys []any
}

func rawGeneralColName(name string) string {
	name = strings.ToLower(strings.TrimSpace(name))
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		name = name[i+1:]
	}
	return name
}

func rawGeneralOrderColumn(s *Schema, o query.OrderItem) (*Column, bool) {
	if o.Expr != nil {
		cr, ok := o.Expr.(*query.ColumnRef)
		if !ok {
			return nil, false
		}
		name := rawGeneralColName(cr.Name)
		ci := s.ColumnIndex(name)
		if ci < 0 {
			return nil, false
		}
		return &s.Columns[ci], true
	}
	name := rawGeneralColName(o.Column)
	ci := s.ColumnIndex(name)
	if ci < 0 {
		return nil, false
	}
	return &s.Columns[ci], true
}

func cloneRawOrderValue(v any) any {
	if b, ok := v.([]byte); ok {
		cp := make([]byte, len(b))
		copy(cp, b)
		return cp
	}
	return v
}

func rawGeneralOrderValue(s *Schema, col *Column, raw []byte) (any, error) {
	ci := s.ColumnIndex(col.Name)
	v, err := DecodeColumn(s, ci, raw)
	if err != nil {
		return nil, err
	}
	return cloneRawOrderValue(v), nil
}

func rawGeneralOrderLess(a, b rawGeneralOrderKey, orderBy []query.OrderItem) bool {
	for k, o := range orderBy {
		av, bv := a.keys[k], b.keys[k]
		cmp, hasNull, err := compareSQL(av, bv)
		if err != nil {
			return false
		}
		if hasNull {
			if av == nil && bv == nil {
				continue
			}
			if av == nil {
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
}

func rawGeneralSortOrderKeys(entries []rawGeneralOrderKey, orderBy []query.OrderItem) {
	if len(orderBy) == 0 || len(entries) < 2 {
		return
	}
	sort.SliceStable(entries, func(i, j int) bool {
		return rawGeneralOrderLess(entries[i], entries[j], orderBy)
	})
}

func rawGeneralLimitValue(limit query.Expr, params []any) (int64, bool, error) {
	if limit == nil {
		return 0, false, nil
	}
	v, err := evalConst(limit, params)
	if err != nil {
		return 0, false, err
	}
	n, ok := intSQL(v)
	if !ok || n < 0 {
		return 0, false, fmt.Errorf("invalid LIMIT")
	}
	return n, true, nil
}

// rawPreparedPredicate compiles WHERE once for raw row evaluation, falling
// back to evalRowExpr when the fast predicate kernel cannot handle the shape.
func rawPreparedPredicate(s *Schema, where query.Expr, params []any) func([]byte) (bool, error) {
	if where == nil {
		return nil
	}
	if fp, ok, err := compileFastPredicate(where, s, params); err == nil && ok && fp != nil {
		return func(raw []byte) (bool, error) {
			v, err := fp(raw)
			if err != nil {
				return false, err
			}
			return v == 1, nil
		}
	}
	if vm, ok := compileExprVM(where, s, params); ok && vm != nil {
		return func(raw []byte) (bool, error) {
			v, err := vm.Eval(raw)
			if err != nil {
				return false, err
			}
			return truthySQL(v)
		}
	}
	return func(raw []byte) (bool, error) {
		v, err := evalRowExpr(where, s, raw, params)
		if err != nil {
			return false, err
		}
		return truthyValue(v)
	}
}

// rawGeneralSelectSlots scans the table with the existing planner, evaluates
// WHERE on raw rows, and applies raw ORDER BY/LIMIT without decoding full rows.
func (db *DB) rawGeneralSelectSlots(t *Table, s *Schema, where query.Expr, orderBy []query.OrderItem, limit query.Expr, params []any, invalidLimitMsg string) ([]uint64, error) {
	if where != nil {
		if err := validateExprColumns(where, s); err != nil {
			return nil, err
		}
	}
	orderCols := make([]*Column, len(orderBy))
	for i, o := range orderBy {
		col, ok := rawGeneralOrderColumn(s, o)
		if !ok {
			return nil, fmt.Errorf("raw order column")
		}
		orderCols[i] = col
	}
	limitN, hasLimit, err := rawGeneralLimitValue(limit, params)
	if err != nil {
		if invalidLimitMsg != "" {
			return nil, fmt.Errorf("%s", invalidLimitMsg)
		}
		return nil, fmt.Errorf("invalid LIMIT")
	}
	plan, err := db.planSelectParams(&query.Select{Table: s.Name, Star: true, Where: where}, params)
	if err != nil {
		return nil, err
	}
	entries := make([]rawGeneralOrderKey, 0, 16)
	seen := map[uint64]bool{}
	noSort := len(orderBy) == 0
	pred := rawPreparedPredicate(s, plan.Where, params)
	err = db.scanPlanRowsWithRaw(plan, params, func(slot uint64, raw []byte) error {
		if seen[slot] {
			return nil
		}
		if pred != nil {
			ok, err := pred(raw)
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
		}
		seen[slot] = true
		if noSort {
			entries = append(entries, rawGeneralOrderKey{slot: slot})
			if hasLimit && int64(len(entries)) >= limitN && limitN > 0 {
				// Scan order is the update/delete order without ORDER BY.
			}
			return nil
		}
		keys := make([]any, len(orderBy))
		for i, col := range orderCols {
			v, err := rawGeneralOrderValue(s, col, raw)
			if err != nil {
				return err
			}
			keys[i] = v
		}
		entries = append(entries, rawGeneralOrderKey{slot: slot, keys: keys})
		return nil
	})
	if err != nil {
		return nil, err
	}
	if !noSort {
		rawGeneralSortOrderKeys(entries, orderBy)
	}
	if hasLimit && int64(len(entries)) > limitN {
		entries = entries[:limitN]
	}
	slots := make([]uint64, len(entries))
	for i := range entries {
		slots[i] = entries[i].slot
	}
	return slots, nil
}

func rawGeneralOnlyOrderLimitUnsupported(msg, kind string) bool {
	if msg == "" {
		return true
	}
	return msg == "ORDER BY in "+kind+" outside v0 executor" || msg == "LIMIT in "+kind+" outside v0 executor"
}

// rawGeneralUpdateEligible checks whether a single-table UPDATE can use the
// raw fixed-width path without touching constraints or FK columns.
func rawGeneralUpdateEligible(db *DB, u *query.Update, s *Schema) bool {
	if u == nil || !rawGeneralOnlyOrderLimitUnsupported(u.Unsupported, "UPDATE") || u.Table == "" || u.MultiTable || u.HasJoins || u.HasPartition {
		return false
	}
	if len(db.triggers) > 0 || len(db.pendingTriggers) > 0 {
		return false
	}
	// Simple tables without defaults/constraints/FKs already have the legacy
	// raw single-table path and the streaming general ORDER BY/LIMIT DML plan;
	// keep those optimized paths in charge for them.
	if !schemaNeedsGeneralUpdate(s) && !db.hasInboundFK(s.Name) {
		return false
	}
	if s.Partition != nil && len(s.Partition.Parts) > 0 {
		return false
	}
	if len(s.CheckSQL) > 0 || schemaHasSpecialUniqueIndex(s) {
		return false
	}
	for i := range s.Columns {
		c := &s.Columns[i]
		if c.GeneratedSQL != "" || c.OnUpdateSQL != "" {
			return false
		}
	}
	if len(u.Assignments) == 0 {
		return false
	}
	keyCols := map[string]bool{}
	for _, c := range indexedColumns(s) {
		keyCols[strings.ToLower(c.Name)] = true
	}
	for _, g := range compositeUniqueGroups(s) {
		for _, cn := range g {
			keyCols[strings.ToLower(strings.TrimSpace(cn))] = true
		}
	}
	fkCols := map[string]bool{}
	for _, fk := range s.ForeignKeys {
		for _, cn := range fk.Columns {
			fkCols[strings.ToLower(strings.TrimSpace(cn))] = true
		}
	}
	for _, a := range u.Assignments {
		col := rawGeneralColName(a.Column)
		if s.ColumnIndex(col) < 0 {
			return false
		}
		if keyCols[col] || fkCols[col] {
			return false
		}
		if !rawUpdateExprEligible(a.Expr) {
			return false
		}
		if c := s.ColumnByName(col); c != nil && c.Primary && s.PKMode == "rowid" {
			return false
		}
	}
	if u.Where != nil && (exprContainsSubquery(u.Where) || exprContainsVolatile(u.Where)) {
		return false
	}
	for _, o := range u.OrderBy {
		if _, ok := rawGeneralOrderColumn(s, o); !ok {
			return false
		}
	}
	if db.updateTouchesInboundFK(u, s) {
		return false
	}
	if u.Limit != nil && exprNeedsGeneral(u.Limit) {
		return false
	}
	return true
}

// tryExecUpdateGeneralRaw executes a single-table UPDATE on raw slot rows when
// defaults/unique/composite constraints exist but the statement does not modify
// those constrained keys (or FK columns). Returns handled=false for shapes that
// must use the general DML path.
func (db *DB) tryExecUpdateGeneralRaw(t *Table, s *Schema, u *query.Update, params []any) (Result, bool, error) {
	if !rawGeneralUpdateEligible(db, u, s) {
		return Result{}, false, nil
	}
	// Validate assignment columns before selection so malformed statements keep
	// the existing executor's error shape.
	for _, a := range u.Assignments {
		col := rawGeneralColName(a.Column)
		if s.ColumnIndex(col) < 0 {
			return Result{}, false, nil
		}
		if err := validateExprColumns(a.Expr, s); err != nil {
			return Result{}, false, nil
		}
	}
	if u.Where != nil {
		if err := validateExprColumns(u.Where, s); err != nil {
			return Result{}, false, nil
		}
	}
	assigns := make([]rawUpdateAssign, 0, len(u.Assignments))
	for _, a := range u.Assignments {
		col := rawGeneralColName(a.Column)
		ci := s.ColumnIndex(col)
		ra := rawUpdateAssign{colIdx: ci, col: &s.Columns[ci], expr: a.Expr}
		if !exprHasColumnRef(a.Expr) {
			v, err := evalConst(a.Expr, params)
			if err != nil {
				return Result{}, false, nil
			}
			ra.constVal = v
			ra.isConst = true
		}
		assigns = append(assigns, ra)
	}
	candidateSlots, err := db.rawGeneralSelectSlots(t, s, u.Where, u.OrderBy, u.Limit, params, "invalid UPDATE LIMIT")
	if err != nil {
		return Result{}, false, nil
	}
	if len(candidateSlots) == 0 {
		return Result{RowsMatched: 0, Message: "0 row(s) updated"}, true, nil
	}
	if err := db.acquireRowLocks(s.Name, candidateSlots); err != nil {
		return Result{}, true, err
	}
	type rawGeneralChange struct {
		slot   uint64
		oldRaw []byte
		newRow []byte
	}
	changes := make([]rawGeneralChange, 0, len(candidateSlots))
	matched := int64(0)
	pred := rawPreparedPredicate(s, u.Where, params)
	for _, slot := range candidateSlots {
		raw, err := db.readVisibleRow(t, slot)
		if err != nil {
			return Result{}, true, err
		}
		if len(raw) == 0 || raw[0] != StatusLive {
			continue
		}
		if pred != nil {
			ok, err := pred(raw)
			if err != nil {
				return Result{}, true, err
			}
			if !ok {
				continue
			}
		}
		// Assignments are evaluated left-to-right against the working image so
		// later assignments observe values assigned earlier in the statement.
		working := make([]byte, len(raw))
		copy(working, raw)
		anyChanged := false
		matched++
		for i := range assigns {
			a := &assigns[i]
			var v any
			if a.isConst {
				v = a.constVal
			} else {
				v, err = evalRowExpr(a.expr, s, working, params)
				if err != nil {
					return Result{}, true, err
				}
			}
			if v != nil {
				pv, err := db.prepareColumnWrite(a.col, v, int(slot)+1)
				if err != nil {
					return Result{}, true, err
				}
				v = pv
			}
			col := a.col
			oldV, err := DecodeColumn(s, a.colIdx, working)
			if err != nil {
				return Result{}, true, err
			}
			if oldV == nil && v == nil {
				continue
			}
			if oldV != nil && v != nil {
				eq, err := columnStorageValueEqual(col, oldV, v)
				if err != nil {
					return Result{}, true, err
				}
				if eq {
					continue
				}
			}
			if v == nil {
				if !col.Nullable {
					return Result{}, true, fmt.Errorf("column %s is NOT NULL", col.Name)
				}
				SetNull(s, working, a.colIdx, true)
				clear(working[col.Offset : col.Offset+col.Width])
			} else {
				enc, err := EncodeColumnValue(col, v)
				if err != nil {
					return Result{}, true, fmt.Errorf("column %s: %w", col.Name, err)
				}
				SetNull(s, working, a.colIdx, false)
				clear(working[col.Offset : col.Offset+col.Width])
				copy(working[col.Offset:col.Offset+col.Width], enc)
			}
			anyChanged = true
		}
		if !anyChanged {
			continue
		}
		changes = append(changes, rawGeneralChange{slot: slot, oldRaw: raw, newRow: working})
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
			uerr = db.putRowUndoLocked(t, tx, ch.slot, ch.newRow)
		} else {
			uerr = db.putRowUndoRawLocked(t, tx, ch.slot, ch.newRow, ch.oldRaw)
		}
		if uerr != nil {
			_ = tx.Rollback()
			return Result{}, true, uerr
		}
	}
	if err := db.commitDataTxn(tx); err != nil {
		return Result{}, true, err
	}
	idxChanges := make([]secondaryIndexChange, 0, len(changes))
	for _, ch := range changes {
		idxChanges = append(idxChanges, secondaryIndexChange{slot: ch.slot, oldRaw: ch.oldRaw, newRaw: ch.newRow})
	}
	db.maintainSecondaryIndexesForChangesLocked(s, idxChanges)
	return Result{RowsAffected: int64(len(changes)), RowsMatched: matched, Message: fmt.Sprintf("%d row(s) updated", len(changes))}, true, nil
}

func rawGeneralDeleteEligible(db *DB, d *query.Delete, s *Schema) bool {
	if d == nil || !rawGeneralOnlyOrderLimitUnsupported(d.Unsupported, "DELETE") || d.Table == "" || d.MultiTable || d.Using || d.HasJoins || d.HasPartition {
		return false
	}
	if len(db.triggers) > 0 || len(db.pendingTriggers) > 0 {
		return false
	}
	if !schemaNeedsGeneralUpdate(s) && !db.hasInboundFK(s.Name) {
		return false
	}
	if s.Partition != nil && len(s.Partition.Parts) > 0 {
		return false
	}
	if len(s.CheckSQL) > 0 || schemaHasSpecialUniqueIndex(s) {
		return false
	}
	for i := range s.Columns {
		c := &s.Columns[i]
		if c.GeneratedSQL != "" || c.OnUpdateSQL != "" {
			return false
		}
	}
	if d.Where != nil && (exprContainsSubquery(d.Where) || exprContainsVolatile(d.Where)) {
		return false
	}
	for _, o := range d.OrderBy {
		if _, ok := rawGeneralOrderColumn(s, o); !ok {
			return false
		}
	}
	if d.Limit != nil && exprNeedsGeneral(d.Limit) {
		return false
	}
	// Deletes on tables referenced by inbound FKs need FK action/child checks.
	// RESTRICT/NO ACTION inbound keys can be checked on the raw path; cascading
	// or SET NULL actions stay on the general path.
	if db.hasInboundFK(s.Name) && !db.rawDeleteInboundSupported(s) {
		return false
	}
	return true
}

func (db *DB) rawDeleteInboundSupported(s *Schema) bool {
	for _, child := range db.cat.Tables {
		for _, fk := range child.ForeignKeys {
			if !strings.EqualFold(cleanTableToken(fk.RefTable), s.Name) {
				continue
			}
			if strings.EqualFold(child.Name, s.Name) {
				return false
			}
			if fkActionFor(fk, false) != "RESTRICT" {
				return false
			}
		}
	}
	return true
}

func (db *DB) rawCheckFKDeleteRowLocked(parent *Schema, oldRaw []byte) error {
	if db.suppressFKCheck {
		return nil
	}
	for _, child := range db.cat.Tables {
		if len(child.ForeignKeys) == 0 {
			continue
		}
		for _, fk := range child.ForeignKeys {
			if !strings.EqualFold(cleanTableToken(fk.RefTable), parent.Name) {
				continue
			}
			refCols := fkRefColumns(fk, parent)
			refVals := make([]any, 0, len(refCols))
			skip := false
			for _, cn := range refCols {
				v, err := rawGeneralColumnValue(parent, oldRaw, cn)
				if err != nil {
					return err
				}
				if v == nil {
					skip = true
					break
				}
				refVals = append(refVals, v)
			}
			if skip || len(refVals) != len(fk.Columns) {
				continue
			}
			ct := db.tableOrNil(child.Name)
			if ct == nil {
				continue
			}
			childMatches := func(raw []byte) (bool, error) {
				if len(raw) == 0 || raw[0] != StatusLive {
					return false, nil
				}
				vals := make([]any, len(fk.Columns))
				for i, cn := range fk.Columns {
					v, err := rawGeneralColumnValue(child, raw, cn)
					if err != nil {
						return false, err
					}
					if v == nil {
						return false, nil
					}
					vals[i] = v
				}
				return fkValuesEqual(vals, refVals), nil
			}
			slots, handled, err := db.fkChildIndexSlotsLocked(child, fk.Columns, refVals)
			if err != nil {
				return err
			}
			if handled {
				for _, slot := range slots {
					raw, err := db.readVisibleRow(ct, slot)
					if err != nil {
						return err
					}
					ok, err := childMatches(raw)
					if err != nil {
						return err
					}
					if ok {
						return db.fkConstraintError(child, fk, parent, true)
					}
				}
			} else {
				var conflict error
				scanErr := ct.Scan(func(slot uint64, raw []byte) error {
					if conflict != nil {
						return nil
					}
					ok, err := childMatches(raw)
					if err != nil {
						return err
					}
					if ok {
						conflict = db.fkConstraintError(child, fk, parent, true)
					}
					return nil
				})
				if scanErr != nil {
					return scanErr
				}
				if conflict != nil {
					return conflict
				}
			}
		}
	}
	return nil
}

func (db *DB) deleteUniqueIndexesForRawRowLocked(s *Schema, slot uint64, raw []byte) error {
	for _, col := range indexedColumns(s) {
		idx, ok := db.indexesForTable(s.Name)[col.Name]
		if !ok || idx == nil {
			continue
		}
		ci := s.ColumnIndex(col.Name)
		if ci < 0 {
			continue
		}
		v, err := DecodeColumn(s, ci, raw)
		if err != nil {
			return err
		}
		if v == nil {
			continue
		}
		key, err := keyBytesForColumn(col, v)
		if err != nil {
			return err
		}
		idx.Delete(key)
	}
	for _, group := range compositeUniqueGroups(s) {
		idx := db.lookupCompositeIndex(s, group)
		if idx == nil {
			continue
		}
		key, err := rawKeyValuesForGroup(s, group, raw)
		if err != nil {
			return err
		}
		if key != nil {
			idx.Delete(key)
		}
	}
	return nil
}

func (db *DB) tryExecDeleteGeneralRaw(t *Table, s *Schema, d *query.Delete, params []any) (Result, bool, error) {
	if !rawGeneralDeleteEligible(db, d, s) {
		return Result{}, false, nil
	}
	if d.Where != nil {
		if err := validateExprColumns(d.Where, s); err != nil {
			return Result{}, false, nil
		}
	}
	slots, err := db.rawGeneralSelectSlots(t, s, d.Where, d.OrderBy, d.Limit, params, "invalid DELETE LIMIT")
	if err != nil {
		return Result{}, false, nil
	}
	if len(slots) == 0 {
		return Result{RowsAffected: 0, Message: "0 row(s) deleted"}, true, nil
	}
	if err := db.acquireRowLocks(s.Name, slots); err != nil {
		return Result{}, true, err
	}
	type rawDelete struct {
		slot   uint64
		oldRaw []byte
		newRow []byte
	}
	del := make([]rawDelete, 0, len(slots))
	pred := rawPreparedPredicate(s, d.Where, params)
	for _, slot := range slots {
		raw, err := db.readVisibleRow(t, slot)
		if err != nil {
			return Result{}, true, err
		}
		if len(raw) == 0 || raw[0] != StatusLive {
			continue
		}
		if pred != nil {
			ok, err := pred(raw)
			if err != nil {
				return Result{}, true, err
			}
			if !ok {
				continue
			}
		}
		newRow := make([]byte, len(raw))
		copy(newRow, raw)
		newRow[0] = StatusDeleted
		del = append(del, rawDelete{slot: slot, oldRaw: raw, newRow: newRow})
	}
	if len(del) == 0 {
		return Result{RowsAffected: 0, Message: "0 row(s) deleted"}, true, nil
	}
	for _, ch := range del {
		if err := db.rawCheckFKDeleteRowLocked(s, ch.oldRaw); err != nil {
			return Result{}, true, err
		}
	}
	tx, err := db.beginTableTxn(t)
	if err != nil {
		return Result{}, true, err
	}
	for _, ch := range del {
		var uerr error
		if db.txActive {
			uerr = db.putRowUndoLocked(t, tx, ch.slot, ch.newRow)
		} else {
			uerr = db.putRowUndoRawLocked(t, tx, ch.slot, ch.newRow, ch.oldRaw)
		}
		if uerr != nil {
			_ = tx.Rollback()
			return Result{}, true, uerr
		}
	}
	if err := db.commitDataTxn(tx); err != nil {
		return Result{}, true, err
	}
	freed := make([]uint64, len(del))
	for i, ch := range del {
		freed[i] = ch.slot
	}
	t.noteSlotsFreed(freed)
	for _, ch := range del {
		if err := db.deleteUniqueIndexesForRawRowLocked(s, ch.slot, ch.oldRaw); err != nil {
			return Result{}, true, err
		}
	}
	idxChanges := make([]secondaryIndexChange, 0, len(del))
	for _, ch := range del {
		idxChanges = append(idxChanges, secondaryIndexChange{slot: ch.slot, oldRaw: ch.oldRaw})
	}
	db.maintainSecondaryIndexesForChangesLocked(s, idxChanges)
	return Result{RowsAffected: int64(len(del)), Message: fmt.Sprintf("%d row(s) deleted", len(del))}, true, nil
}

func rawGeneralColumnValue(s *Schema, raw []byte, colName string) (any, error) {
	ci := s.ColumnIndex(rawGeneralColName(colName))
	if ci < 0 {
		return nil, fmt.Errorf("constraint column %q not found", colName)
	}
	v, err := DecodeColumn(s, ci, raw)
	if err != nil {
		return nil, err
	}
	return v, nil
}

func rawKeyValuesForGroup(s *Schema, group []string, raw []byte) ([]byte, error) {
	parts := make([][]byte, len(group))
	for i, name := range group {
		col := s.ColumnByName(strings.ToLower(strings.TrimSpace(name)))
		if col == nil {
			return nil, fmt.Errorf("constraint column %q not found", name)
		}
		ci := s.ColumnIndex(col.Name)
		if ci < 0 {
			return nil, fmt.Errorf("constraint column %q not found", name)
		}
		v, err := DecodeColumn(s, ci, raw)
		if err != nil {
			return nil, err
		}
		if v == nil {
			return nil, nil
		}
		b, err := encodeKeyPart(col, v)
		if err != nil {
			return nil, err
		}
		parts[i] = b
	}
	var out []byte
	for i, p := range parts {
		if i > 0 {
			out = append(out, 0xff)
		}
		out = append(out, p...)
	}
	return out, nil
}
