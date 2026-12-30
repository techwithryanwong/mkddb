package mkddb

import (
	"math"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// joinIndexKind classifies how a join key lookup on the right side of a
// nested-loop join resolves. Direct rowid slot probes and unique hash lookups
// are substantially cheaper than ordered composite/secondary index prefixes.
type joinIndexKind int

const (
	joinIndexNone joinIndexKind = iota
	joinIndexRowid
	joinIndexUnique
	joinIndexComposite
	joinIndexSecondary
	joinIndexSpecial
)

// joinColumnIndexKind reports the cheapest usable index kind for an equality
// or range predicate on colName. It returns the full ordered index columns when
// the column participates in one (used for covering checks).
func joinColumnIndexKind(db *DB, tableName string, s *Schema, colName string) (joinIndexKind, []*Column, []string) {
	if s == nil {
		return joinIndexNone, nil, nil
	}
	lc := strings.ToLower(colName)
	col := s.ColumnByName(lc)
	if col == nil {
		return joinIndexNone, nil, nil
	}
	if s.PKMode == "rowid" && strings.EqualFold(s.PrimaryKey, lc) {
		return joinIndexRowid, []*Column{col}, nil
	}
	if db != nil {
		if idxMap := db.indexesForTable(tableName); idxMap != nil {
			if idxMap[col.Name] != nil {
				return joinIndexUnique, []*Column{col}, nil
			}
		}
	}
	for _, group := range compositeUniqueGroups(s) {
		cols := compositeGroupColumns(s, group)
		if len(cols) == 0 {
			continue
		}
		if strings.EqualFold(cols[0].Name, lc) {
			return joinIndexComposite, cols, group
		}
	}
	for _, cols := range secondaryIndexes(s) {
		if len(cols) == 0 {
			continue
		}
		if strings.EqualFold(cols[0].Name, lc) {
			return joinIndexSecondary, cols, nil
		}
	}
	for _, idx := range s.Indexes {
		if idx.Fulltext || idx.Spatial || len(idx.Columns) == 0 {
			continue
		}
		if !indexHasSpecialParts(idx) {
			continue
		}
		if strings.EqualFold(idx.Columns[0], lc) {
			return joinIndexSpecial, nil, nil
		}
	}
	return joinIndexNone, nil, nil
}

// joinIndexCovers reports whether every needed column can be reconstructed
// exactly from an index tuple (numeric encodings are exact; string encodings
// are lowercased and therefore not projection-safe).
func joinIndexCovers(keep map[string]bool, cols []*Column) bool {
	if len(keep) == 0 || len(cols) == 0 {
		return false
	}
	return indexColumnsNumericCoverage(cols, keep)
}

// coveringIndexChoice describes an index scan that can answer a base-table
// leaf without reading/decoding fixed-width table rows.
type coveringIndexChoice struct {
	cols    []*Column
	group   []string
	conds   []indexCond
	estRows float64
}

// chooseCoveringIndex finds the cheapest indexed column set covering every
// needed column of a base table (projection, join keys, WHERE, GROUP/ORDER).
// Returned conds are the leading index predicates usable for a narrowing range
// scan; callers still evaluate residual pushed predicates on decoded tuples.
func chooseCoveringIndex(db *DB, tableName string, s *Schema, keep map[string]bool, whereConjuncts []query.Expr, params []any) *coveringIndexChoice {
	if db == nil || s == nil || len(keep) == 0 {
		return nil
	}
	// WHERE columns must also be present in the index tuple; collect them
	// defensively in case a caller supplied a narrower keep set.
	needed := make(map[string]bool, len(keep)+4)
	for k, v := range keep {
		if v {
			needed[strings.ToLower(k)] = true
		}
	}
	for _, c := range whereConjuncts {
		collectExprColumnNames(c, needed)
	}
	if len(needed) == 0 {
		return nil
	}
	var baseRows float64
	if st := db.stats[strings.ToLower(tableName)]; st != nil && st.RowCount > 0 {
		baseRows = float64(st.RowCount)
	} else if t := db.tableOrNil(tableName); t != nil {
		baseRows = float64(t.SlotCount())
	}
	if baseRows < 1 {
		baseRows = 1
	}
	seen := map[string]bool{}
	var best *coveringIndexChoice
	try := func(cols []*Column, group []string) {
		if len(cols) == 0 || !joinIndexCovers(needed, cols) {
			return
		}
		names := make([]string, len(cols))
		for i, c := range cols {
			names[i] = strings.ToLower(c.Name)
		}
		key := strings.Join(names, ",")
		if seen[key] {
			return
		}
		seen[key] = true
		conds := matchSecondaryIndexConds(whereConjuncts, s, cols)
		est := baseRows
		if st := db.stats[strings.ToLower(tableName)]; st != nil && st.RowCount > 0 {
			if len(conds) > 0 {
				est = float64(estimateIndexRowsParams(st, cols, conds, params))
			} else {
				est = float64(st.RowCount)
			}
		} else if len(conds) > 0 {
			est = baseRows * 0.3
		}
		if est < 1 {
			est = 1
		}
		cand := &coveringIndexChoice{cols: cols, group: group, conds: conds, estRows: est}
		if best == nil || cand.estRows < best.estRows || (cand.estRows == best.estRows && len(cand.group) > 0 && len(best.group) == 0) {
			best = cand
		}
	}
	for _, group := range compositeUniqueGroups(s) {
		cols := compositeGroupColumns(s, group)
		try(cols, group)
	}
	for _, cols := range secondaryIndexes(s) {
		try(cols, nil)
	}
	return best
}

// indexProbeCosts returns calibrated per-probe overhead and per-candidate row
// fetch cost for an index kind. covering means candidate values are read from
// the index tuple without touching the fixed-width row.
func indexProbeCosts(kind joinIndexKind, covering bool) (overhead, fetch float64) {
	switch kind {
	case joinIndexRowid:
		overhead = 0.12
		fetch = 0.36
		if covering {
			fetch = 0.05
		}
	case joinIndexUnique:
		overhead = 0.22
		fetch = 0.34
		if covering {
			fetch = 0.05
		}
	case joinIndexComposite:
		overhead = 0.85
		fetch = 0.34
		if covering {
			fetch = 0.05
		}
	case joinIndexSecondary:
		overhead = 1.05
		fetch = 0.34
		if covering {
			fetch = 0.05
		}
	default:
		overhead = 1.3
		fetch = 0.36
	}
	return
}

// Calibrated unit costs for join planning (relative to one hash-map build row).
const (
	joinScanRawRowCost      = 0.45 // read + raw-filter one fixed-width slot
	joinDecodeRowCost       = 0.35 // decode surviving pruned columns
	joinCoveringRowCost     = 0.16 // decode one covering index tuple
	joinIndexRangeRowCost   = 0.28 // walk one index range entry
	joinFullRangeRowCost    = 0.72 // seek + fetch + decode one indexed row
	joinHashBuildRowCost    = 1.0  // insert one row into the hash side
	joinHashProbeRowCost    = 0.15 // probe the hash map per left row
	joinHashKeyExtraCost    = 0.12 // each additional key column
	joinOutRowCost          = 0.06 // materialize/combine one joined row
	joinCrossRowCost        = 0.5
	joinRowidSeekBaseCost   = 0.15
	joinRangeSeekBaseCost   = 0.35
	joinIndexSetupCost      = 8.0
	joinIndexSelectivityCut = 0.40
)

// leafDriveCost estimates the cost to produce one base-table leaf's filtered
// relation, using filteredRows when a usable index range/point plan exists and
// a reduced covering/index-only cost when all needed columns live in an index.
func leafDriveCost(db *DB, lf joinLeafInfo, whereConjuncts []query.Expr, keep map[string]bool, params []any) (cost float64, indexed bool, covering bool) {
	baseRows := math.Max(1, lf.baseRows)
	filtered := math.Max(1, lf.filteredRows)
	if keep != nil && len(keep) > 0 {
		if cover := chooseCoveringIndex(db, lf.tableName, lf.schema, keep, whereConjuncts, params); cover != nil {
			covRows := filtered
			if len(cover.conds) == 0 {
				covRows = baseRows
			}
			if cover.estRows > 0 && cover.estRows < covRows {
				// Prefer the planner's statistics estimate when it is lower.
				covRows = cover.estRows
			}
			cost = covRows*joinCoveringRowCost + joinRangeSeekBaseCost
			return cost, true, true
		}
	}
	// Check whether any single-leaf predicate targets a leading index column.
	for _, conj := range whereConjuncts {
		hit := false
		switch x := conj.(type) {
		case *query.BinaryExpr:
			if x.Op == "=" || x.Op == "!=" || x.Op == "<" || x.Op == "<=" || x.Op == ">" || x.Op == ">=" {
				for _, side := range []query.Expr{x.Left, x.Right} {
					if cr, ok := side.(*query.ColumnRef); ok {
						if kind, _, _ := joinColumnIndexKind(db, lf.tableName, lf.schema, cr.Name); kind != joinIndexNone {
							hit = true
							break
						}
					}
				}
			}
		case *query.BetweenExpr:
			if cr, ok := x.X.(*query.ColumnRef); ok {
				if kind, _, _ := joinColumnIndexKind(db, lf.tableName, lf.schema, cr.Name); kind != joinIndexNone {
					hit = true
				}
			}
		case *query.InExpr:
			if cr, ok := x.X.(*query.ColumnRef); ok {
				if kind, _, _ := joinColumnIndexKind(db, lf.tableName, lf.schema, cr.Name); kind != joinIndexNone {
					hit = true
				}
			}
		}
		if hit {
			indexed = true
			break
		}
	}
	if indexed && filtered < baseRows*joinIndexSelectivityCut {
		// Index range/point scan reads only matching index entries plus rows.
		return filtered*joinFullRangeRowCost + joinRangeSeekBaseCost, true, false
	}
	// Full scan: raw-filter every slot, then decode only surviving rows.
	return baseRows*joinScanRawRowCost + filtered*joinDecodeRowCost, indexed, false
}
