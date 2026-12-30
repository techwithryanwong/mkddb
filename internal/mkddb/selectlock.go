package mkddb

import (
	"errors"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// isPointPredicate reports whether a WHERE clause is a conjunction of equality
// predicates against literal/placeholder values (no gap lock needed under
// InnoDB unique-index semantics).
func isPointPredicate(e query.Expr) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *query.BinaryExpr:
		switch x.Op {
		case "AND":
			return isPointPredicate(x.Left) && isPointPredicate(x.Right)
		case "=":
			return isConstExpr(x.Left) && exprIsColumnOrConst(x.Right) || isConstExpr(x.Right) && exprIsColumnOrConst(x.Left)
		}
		return false
	case *query.InExpr:
		if x.Query != nil {
			return false
		}
		for _, it := range x.List {
			if !isConstExpr(it) {
				return false
			}
		}
		return true
	}
	return false
}

func exprIsColumnOrConst(e query.Expr) bool {
	if isConstExpr(e) {
		return true
	}
	_, ok := e.(*query.ColumnRef)
	return ok
}

// lockSelectRows applies SELECT ... FOR UPDATE / FOR SHARE row locks to the
// base-table rows behind filtered. SKIP LOCKED drops rows whose locks could
// not be acquired; NOWAIT raises MySQL error 3572; otherwise a rowLockConflict
// is returned so the query layer can wait outside DB.mu and retry.
func (db *DB) lockSelectRows(src *relation, filtered []*rowCtx, lock string, rangeLock bool) ([]*rowCtx, error) {
	up := strings.ToUpper(lock)
	shared := strings.Contains(up, "SHARE") || strings.Contains(up, "LOCK IN SHARE MODE")
	nowait := strings.Contains(up, "NOWAIT")
	skipLocked := strings.Contains(up, "SKIP LOCKED")
	out := make([]*rowCtx, 0, len(filtered))
	if db.txActive && rangeLock && !skipLocked && !nowait {
		gapMode := gapModeX
		if shared {
			gapMode = gapModeS
		}
		seenTbl := map[string]bool{}
		for _, rc := range filtered {
			if rc == nil || rc.idx < 0 || rc.idx >= len(src.origins) {
				continue
			}
			for _, o := range src.origins[rc.idx] {
				if o.Table == "" || seenTbl[o.Table] || db.tableOrNil(o.Table) == nil {
					continue
				}
				seenTbl[o.Table] = true
				if gerr := db.acquireGapLock(o.Table, gapMode); gerr != nil {
					return nil, gerr
				}
			}
		}
	}
	for _, rc := range filtered {
		if rc == nil || rc.idx < 0 || rc.idx >= len(src.origins) {
			out = append(out, rc)
			continue
		}
		slotByTable := map[string][]uint64{}
		var order []string
		for _, o := range src.origins[rc.idx] {
			if o.Table == "" || db.tableOrNil(o.Table) == nil {
				continue
			}
			if _, seen := slotByTable[o.Table]; !seen {
				order = append(order, o.Table)
			}
			slotByTable[o.Table] = append(slotByTable[o.Table], o.Slot)
		}
		if len(order) == 0 {
			out = append(out, rc)
			continue
		}
		specs := make([]tableSlots, 0, len(order))
		for _, tn := range order {
			specs = append(specs, tableSlots{table: tn, slots: slotByTable[tn]})
		}
		if err := db.acquireRowLocksMultiMode(specs, shared); err != nil {
			var conflict *rowLockConflict
			if errors.As(err, &conflict) {
				if skipLocked {
					continue
				}
				if nowait {
					return nil, &mysqlDiagnosticError{
						code:    3572,
						message: "Statement aborted because lock(s) could not be acquired immediately and NOWAIT is set.",
					}
				}
			}
			return nil, err
		}
		out = append(out, rc)
	}
	return out, nil
}
