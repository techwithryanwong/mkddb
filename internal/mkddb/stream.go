package mkddb

import (
	"context"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// streamSelectShapeEligible reports whether a statement can use the row-stream
// SELECT path without materializing a ResultSet.
func streamSelectShapeEligible(st *query.Statement) bool {
	if st == nil || st.Kind != "select" || st.Select == nil {
		return false
	}
	sel := st.Select
	if sel.CountStar || !canUseLegacySelect(sel) || len(sel.Hints) > 0 {
		return false
	}
	if (sel.LimitExpr != nil && sel.Limit == nil) || (sel.OffsetExpr != nil && sel.Offset == nil) {
		return false
	}
	return true
}

// StreamSelectContext streams rows of a simple single-table SELECT without
// ORDER BY through callbacks instead of materializing a ResultSet. It returns
// handled=false when the statement or shape is not eligible, so callers can
// fall back to QueryStatementContext. Large/full scans (>1000 rows or no LIMIT,
// non-point plans) are eligible; point lookups and small LIMIT queries stay on
// the materialized fast path.
func (db *DB) StreamSelectContext(qctx context.Context, st *query.Statement, sql string, params []any, header func([]string) error, emit func([]any) error) (bool, error) {
	return db.StreamSelectContextMeta(qctx, st, sql, params, func(names []string, _ []ColumnMeta) error {
		if header == nil {
			return nil
		}
		return header(names)
	}, emit)
}

// StreamSelectContextMeta is StreamSelectContext with column metadata for the
// callback header, so wire encoders can format DATE/DATETIME/DECIMAL values
// with the same text representation as the materialized path.
func (db *DB) StreamSelectContextMeta(qctx context.Context, st *query.Statement, sql string, params []any, header func([]string, []ColumnMeta) error, emit func([]any) error) (bool, error) {
	if qctx == nil {
		qctx = context.Background()
	}
	if !streamSelectShapeEligible(st) {
		return false, nil
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.streamSelectCore(qctx, st, sql, params, header, emit)
}

// StreamSnapshotQueryCurrent streams a simple SELECT against a pinned snapshot
// of the current committed version while holding the DB read lock, protecting
// catalog maps/DDL while rows are written directly by the wire layer.
func (db *DB) StreamSnapshotQueryCurrent(qctx context.Context, st *query.Statement, sql string, params []any, header func([]string) error, emit func([]any) error) (bool, error) {
	return db.StreamSnapshotQueryCurrentMeta(qctx, st, sql, params, func(names []string, _ []ColumnMeta) error {
		if header == nil {
			return nil
		}
		return header(names)
	}, emit)
}

// StreamSnapshotQueryCurrentMeta is StreamSnapshotQueryCurrent with column
// metadata supplied to the header callback.
func (db *DB) StreamSnapshotQueryCurrentMeta(qctx context.Context, st *query.Statement, sql string, params []any, header func([]string, []ColumnMeta) error, emit func([]any) error) (bool, error) {
	if qctx == nil {
		qctx = context.Background()
	}
	if !streamSelectShapeEligible(st) {
		return false, nil
	}
	db.mu.RLock()
	snap := db.pinnedSnapshotViewLocked(db.versionSnapshot())
	id := snap.snapshotID
	handled, err := snap.streamSelectCore(qctx, st, sql, params, header, emit)
	snap.snapshotID = 0
	db.mu.RUnlock()
	db.releaseSnapshotWithoutLock(id)
	return handled, err
}

func (db *DB) streamSelectCore(qctx context.Context, st *query.Statement, sql string, params []any, header func([]string, []ColumnMeta) error, emit func([]any) error) (bool, error) {
	sel := st.Select
	if _, isView := db.views[strings.ToLower(sel.Table)]; isView {
		return false, nil
	}
	if selectHasEnumOrSetSemantics(db, sel) || db.currentSchemaIsVirtual() {
		return false, nil
	}
	plan, err := db.planSelectParams(sel, params)
	if err != nil {
		return true, err
	}
	if plan.Kind == planPointRowid || plan.Kind == planPointIndex {
		return false, nil
	}
	if plan.Limit != nil && *plan.Limit <= 1000 && len(sel.OrderBy) == 0 && sel.Where == nil {
		return false, nil
	}
	var orderedTopK bool
	var orderOffset int64
	var orderLimit int64 = -1
	if len(sel.OrderBy) > 0 && !plan.IndexOrder {
		if sel.Limit == nil {
			return false, nil
		}
		orderLimit = *sel.Limit
		if sel.Offset != nil {
			orderOffset = *sel.Offset
		}
		if orderLimit < 0 || orderOffset < 0 || orderOffset+orderLimit > 10000 {
			return false, nil
		}
		orderedTopK = true
	}
	s := plan.Schema
	colIdx := make([]int, len(plan.Columns))
	for i, name := range plan.Columns {
		idx := s.ColumnIndex(name)
		if idx < 0 {
			return true, nil
		}
		colIdx[i] = idx
	}
	if header != nil {
		if err := header(plan.Columns, schemaResultMeta(plan.Schema, plan.Columns)); err != nil {
			return true, err
		}
	}
	fastWhere, fastOK, err := compileFastPredicate(plan.Where, s, params)
	if err != nil {
		return true, err
	}
	var topH *topKHeap
	if orderedTopK {
		topH = &topKHeap{orderBy: plan.OrderBy, limit: int(orderOffset + orderLimit)}
	}
	orderCols := make([]int, len(plan.OrderBy))
	for i, o := range plan.OrderBy {
		orderCols[i] = s.ColumnIndex(o.Column)
	}
	var seq int64
	var offset, limit int64 = 0, -1
	if plan.Offset != nil {
		offset = *plan.Offset
	}
	if plan.Limit != nil {
		limit = *plan.Limit
	}
	var seen, emitted int64
	var opN uint64
	stop := false
	err = db.scanPlanRows(plan, params, func(slot uint64, raw []byte) error {
		if stop {
			return errStopScan
		}
		opN++
		if opN&255 == 0 {
			if cerr := qctx.Err(); cerr != nil {
				return cerr
			}
		}
		if plan.Where != nil {
			if fastOK {
				v, err := fastWhere(raw)
				if err != nil {
					return err
				}
				if v != 1 {
					return nil
				}
			} else {
				v, err := evalRowExpr(plan.Where, s, raw, params)
				if err != nil {
					return err
				}
				ok, err := truthyValue(v)
				if err != nil {
					return err
				}
				if !ok {
					return nil
				}
			}
		}
		if orderedTopK {
			vals := make([]any, len(colIdx))
			for i, ci := range colIdx {
				v, de := db.decodeColumn(s, ci, raw)
				if de != nil {
					return de
				}
				vals[i] = v
			}
			keys := make([]any, len(orderCols))
			for i, ci := range orderCols {
				v, de := db.decodeColumn(s, ci, raw)
				if de != nil {
					return de
				}
				keys[i] = v
			}
			topH.add(topKEntry{vals: vals, keys: keys, seq: seq})
			seq++
			return nil
		}
		seen++
		if seen <= offset {
			return nil
		}
		if limit >= 0 && emitted >= limit {
			stop = true
			return errStopScan
		}
		vals := make([]any, len(colIdx))
		for i, ci := range colIdx {
			v, err := db.decodeColumn(s, ci, raw)
			if err != nil {
				return err
			}
			vals[i] = v
		}
		if emit != nil {
			if err := emit(vals); err != nil {
				return err
			}
		}
		emitted++
		if limit >= 0 && emitted >= limit {
			stop = true
			return errStopScan
		}
		return nil
	})
	if err == errStopScan {
		err = nil
	}
	if err == nil && orderedTopK {
		sorted := topH.sorted()
		startIdx := int(orderOffset)
		if startIdx > len(sorted) {
			startIdx = len(sorted)
		}
		endIdx := len(sorted)
		if orderLimit >= 0 && startIdx+int(orderLimit) < endIdx {
			endIdx = startIdx + int(orderLimit)
		}
		for _, e := range sorted[startIdx:endIdx] {
			if emit != nil {
				if err := emit(e.vals); err != nil {
					return true, err
				}
			}
		}
	}
	return true, err
}
