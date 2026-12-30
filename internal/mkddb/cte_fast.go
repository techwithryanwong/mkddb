package mkddb

import (
	"sort"
	"strings"
	"time"

	"world.local/playground/internal/mkddb/query"
)

// cteDateAggShapeInfo describes the recursive/CTE date-series LEFT JOIN
// aggregate shape handled by tryFastCTEDateAggSelect: one CTE supplying left
// rows, a base table on the right joined by an equality expression, grouping by
// one left CTE column, and aggregates over right-table columns.
type cteDateAggShapeInfo struct {
	cteName    string
	leftAlias  string
	rightAlias string
	leftTN     *query.TableName
	rightTN    *query.TableName
	rightTable *Table
	rightSchem *Schema
	groupName  string
	leftKey    query.Expr
	rightKey   query.Expr
}

func cleanLowerIdent(s string) string {
	return strings.ToLower(strings.TrimSpace(cleanTableToken(s)))
}

func cteOutputNames(cte query.CTE) []string {
	if len(cte.Columns) > 0 {
		out := make([]string, len(cte.Columns))
		for i, c := range cte.Columns {
			out[i] = cleanLowerIdent(c)
		}
		return out
	}
	if cte.Query == nil {
		return nil
	}
	items := cte.Query.Items
	if len(items) == 0 {
		if cte.Query.Star || cte.Query.CountStar || len(cte.Query.Columns) == 0 {
			return nil
		}
		out := make([]string, len(cte.Query.Columns))
		for i, c := range cte.Query.Columns {
			out[i] = cleanLowerIdent(c)
		}
		return out
	}
	out := make([]string, 0, len(items))
	for _, it := range items {
		if it.Star || it.Expr == nil {
			return nil
		}
		name := ""
		if it.HasAlias && it.Alias != "" {
			name = it.Alias
		} else {
			name = exprDisplayName(it.Expr)
		}
		out = append(out, cleanLowerIdent(name))
	}
	return out
}

// exprRefsOnlyRelation reports whether e contains no subqueries/volatile
// functions and every column reference resolves uniquely in rel.
func exprRefsOnlyRelation(e query.Expr, rel *relation) bool {
	if e == nil || rel == nil {
		return false
	}
	if exprContainsSubquery(e) || exprContainsVolatile(e) {
		return false
	}
	ok := true
	exprHasColumnMatching(e, func(cr *query.ColumnRef) bool {
		_, amb, found := findColumnInRel(rel, cr)
		if amb || !found {
			ok = false
		}
		return false
	})
	return ok
}

// cteDateAggShape validates the Q0959-style CTE date-series hash aggregate
// shape without executing anything. It is shared by execution and EXPLAIN so
// both agree on the fast-path label.
func (db *DB) cteDateAggShape(sel *query.Select) (*cteDateAggShapeInfo, bool) {
	if db == nil || sel == nil || sel.With == nil || len(sel.With.CTEs) != 1 {
		return nil, false
	}
	if sel.Star || sel.CountStar || len(sel.Items) == 0 || len(sel.Unions) > 0 ||
		sel.Into != nil || sel.WithRollup || len(sel.Window) > 0 || sel.Having != nil ||
		sel.Where != nil || sel.Lock != "" || selectIsDistinct(sel) ||
		len(sel.GroupBy) != 1 {
		return nil, false
	}
	cte := sel.With.CTEs[0]
	if cte.Query == nil {
		return nil, false
	}
	cteName := cleanLowerIdent(cte.Name)
	if cteName == "" {
		return nil, false
	}
	colNames := cteOutputNames(cte)
	if len(colNames) == 0 {
		return nil, false
	}
	j, ok := sel.From.(*query.JoinedTable)
	if !ok || j.Natural || len(j.Using) > 0 || j.On == nil {
		return nil, false
	}
	jt := strings.ToUpper(strings.TrimSpace(j.JoinType))
	if !(strings.Contains(jt, "LEFT")) || strings.Contains(jt, "RIGHT") || strings.Contains(jt, "FULL") {
		return nil, false
	}
	ltn, lok := j.Left.(*query.TableName)
	rtn, rok := j.Right.(*query.TableName)
	if !lok || !rok || len(ltn.ColumnAliases) > 0 || len(rtn.ColumnAliases) > 0 ||
		len(ltn.Partitions) > 0 || len(rtn.Partitions) > 0 || len(ltn.Hints) > 0 || len(rtn.Hints) > 0 ||
		len(ltn.Qualifiers) > 0 || len(rtn.Qualifiers) > 0 {
		return nil, false
	}
	if cleanLowerIdent(ltn.Name) != cteName {
		return nil, false
	}
	leftAlias := cteName
	if ltn.HasAlias && ltn.Alias != "" {
		leftAlias = cleanLowerIdent(ltn.Alias)
	}
	rightName := cleanLowerIdent(rtn.Name)
	if rightName == "" || rightName == "dual" || rightName == cteName {
		return nil, false
	}
	if _, isView := db.views[rightName]; isView {
		return nil, false
	}
	t := db.tableOrNil(rightName)
	if t == nil || t.Schema == nil || t.Schema.Partition != nil {
		return nil, false
	}
	rightAlias := rightName
	if rtn.HasAlias && rtn.Alias != "" {
		rightAlias = cleanLowerIdent(rtn.Alias)
	}
	if leftAlias == rightAlias {
		return nil, false
	}
	// Group expression must be a plain left CTE column.
	var gRef *query.ColumnRef
	if g := sel.GroupBy[0]; g.Expr != nil {
		gRef, _ = g.Expr.(*query.ColumnRef)
	} else if g.Column != "" {
		gRef = &query.ColumnRef{Name: g.Column}
	}
	if gRef == nil {
		return nil, false
	}
	if len(gRef.Qualifiers) > 0 {
		q := cleanLowerIdent(gRef.Qualifiers[len(gRef.Qualifiers)-1])
		if q != leftAlias && q != cteName {
			return nil, false
		}
	}
	groupName := cleanLowerIdent(gRef.Name)
	groupFound := false
	for _, cn := range colNames {
		if cn == groupName {
			groupFound = true
			break
		}
	}
	if !groupFound {
		return nil, false
	}
	// Reject outer constructs the streaming path cannot evaluate.
	for _, it := range sel.Items {
		if it.Star || it.Expr == nil || exprContainsSubquery(it.Expr) || exprContainsVolatile(it.Expr) {
			return nil, false
		}
		// Must be a column reference into the left CTE group or an aggregate.
		if !exprReferencesColumnName(it.Expr, groupName) && !exprHasAggregate(it.Expr) {
			// expressions like COALESCE(SUM(...),0) satisfy exprHasAggregate;
			// literals/constants also allowed if they reference no other column.
			if exprReferencesAnyColumnNotName(it.Expr, groupName) {
				return nil, false
			}
		}
	}
	for _, o := range sel.OrderBy {
		e := o.Expr
		if e == nil {
			e = &query.ColumnRef{Name: o.Column}
		}
		if e == nil || exprContainsSubquery(e) || exprContainsVolatile(e) {
			return nil, false
		}
	}
	// Join condition: equality with one side referencing only left CTE and the
	// other only the right base table.
	be, ok := j.On.(*query.BinaryExpr)
	if !ok || be.Op != "=" {
		return nil, false
	}
	// Build minimal relations for expression validation.
	leftRel := &relation{}
	for _, cn := range colNames {
		leftRel.cols = append(leftRel.cols, relColumn{Name: cn, Table: leftAlias})
	}
	rightKeep := map[string]bool{}
	for i := range t.Schema.Columns {
		rightKeep[strings.ToLower(t.Schema.Columns[i].Name)] = true
	}
	rightCols := schemaRelColumnsFor(t.Schema, rightAlias, rightKeep)
	rightRel := &relation{cols: rightCols}
	var leftKey, rightKey query.Expr
	if exprRefsOnlyRelation(be.Left, leftRel) && exprRefsOnlyRelation(be.Right, rightRel) {
		leftKey, rightKey = be.Left, be.Right
	} else if exprRefsOnlyRelation(be.Right, leftRel) && exprRefsOnlyRelation(be.Left, rightRel) {
		leftKey, rightKey = be.Right, be.Left
	} else {
		return nil, false
	}
	// Left join key must be the group column itself so one hash lookup per
	// group is exact.
	lcr, ok := leftKey.(*query.ColumnRef)
	if !ok {
		return nil, false
	}
	li, amb, found := findColumnInRel(leftRel, lcr)
	if amb || !found || strings.ToLower(leftRel.cols[li].Name) != groupName {
		return nil, false
	}
	// Supported right join-key forms: DATE(col) or a plain DATE column. Other
	// expressions need full comparison-coercion semantics and use the fallback.
	if cr, ok := rightKey.(*query.ColumnRef); ok {
		ri, ramb, rfound := findColumnInRel(rightRel, cr)
		if ramb || !rfound {
			return nil, false
		}
		// Map back to the schema column to inspect its type.
		colName := strings.ToLower(rightRel.cols[ri].Name)
		col := t.Schema.ColumnByName(colName)
		if col == nil || col.Type.Kind != TypeDate {
			return nil, false
		}
	} else if fc, ok := rightKey.(*query.FuncCall); ok {
		if len(fc.Args) != 1 || fc.Over != nil || len(fc.Qualifiers) > 0 ||
			!strings.EqualFold(strings.TrimSpace(fc.Name), "DATE") || !exprRefsOnlyRelation(fc.Args[0], rightRel) {
			return nil, false
		}
		argCol, ok := fc.Args[0].(*query.ColumnRef)
		if !ok {
			return nil, false
		}
		ri, ramb, rfound := findColumnInRel(rightRel, argCol)
		if ramb || !rfound {
			return nil, false
		}
		col := t.Schema.ColumnByName(strings.ToLower(rightRel.cols[ri].Name))
		if col == nil || (col.Type.Kind != TypeDate && col.Type.Kind != TypeDateTime) {
			return nil, false
		}
	} else {
		return nil, false
	}
	// Outer projection validation: only group columns and supported aggregates.
	aliasNames := map[string]bool{}
	for _, it := range sel.Items {
		name := it.Alias
		if !it.HasAlias || name == "" {
			name = exprDisplayName(it.Expr)
		}
		aliasNames[cleanLowerIdent(name)] = true
	}
	allowed := map[string]bool{groupName: true}
	w := aggFastWalker{allowedCols: allowed, aggIdx: map[*query.FuncCall]bool{}}
	for _, it := range sel.Items {
		w.visit(it.Expr, false)
	}
	w.hasAlias = true
	w.aliasOnly = aliasNames
	for _, o := range sel.OrderBy {
		if o.Expr != nil {
			w.visit(o.Expr, false)
		} else if o.Column != "" {
			w.visit(&query.ColumnRef{Name: o.Column}, false)
		}
	}
	if w.ineligible {
		return nil, false
	}
	for _, fc := range w.aggs {
		if fc.Distinct {
			return nil, false
		}
		if fc.Star || len(fc.Args) == 0 {
			continue
		}
		for _, arg := range fc.Args {
			if !exprRefsOnlyRelation(arg, rightRel) {
				return nil, false
			}
		}
	}
	return &cteDateAggShapeInfo{
		cteName: cteName, leftAlias: leftAlias, rightAlias: rightAlias,
		leftTN: ltn, rightTN: rtn, rightTable: t, rightSchem: t.Schema,
		groupName: groupName, leftKey: leftKey, rightKey: rightKey,
	}, true
}

func exprReferencesColumnName(e query.Expr, name string) bool {
	found := false
	exprHasColumnMatching(e, func(cr *query.ColumnRef) bool {
		if strings.EqualFold(cr.Name, name) {
			found = true
		}
		return false
	})
	return found
}

func exprReferencesAnyColumnNotName(e query.Expr, name string) bool {
	bad := false
	exprHasColumnMatching(e, func(cr *query.ColumnRef) bool {
		if !strings.EqualFold(cr.Name, name) {
			bad = true
		}
		return false
	})
	return bad
}

func normalizeCTEKeyValue(v any) any {
	switch x := v.(type) {
	case []byte:
		return string(x)
	case time.Time:
		return x.Format("2006-01-02")
	}
	return v
}

func cteAggKeyString(v any, coll string) string {
	return valuesEqualKeyCollated([]any{normalizeCTEKeyValue(v)}, []string{coll})
}

// tryFastCTEDateAggSelect scans the right base table once, accumulates typed
// per-join-key aggregate states, and probes the CTE date rows with LEFT JOIN
// semantics. Unmatched CTE rows emit COUNT=0 / SUM=NULL without materializing
// null-extended joined rows.
func (ctx *evalCtx) tryFastCTEDateAggSelect(sel *query.Select) (*relation, bool, error) {
	if ctx == nil || ctx.db == nil || sel == nil || sel.With == nil {
		return nil, false, nil
	}
	shape, ok := ctx.db.cteDateAggShape(sel)
	if !ok {
		return nil, false, nil
	}
	// Evaluate only the CTE (the outer query is handled by this fast path).
	if err := ctx.evalWithClause(sel.With); err != nil {
		return nil, true, err
	}
	cteRel, ok := ctx.ctes[shape.cteName]
	if !ok || cteRel == nil {
		return nil, false, nil
	}
	leftRel := cloneRelation(cteRel)
	for i := range leftRel.cols {
		leftRel.cols[i].Table = shape.leftAlias
	}
	groupColIdx, amb, found := findColumnInRel(leftRel, &query.ColumnRef{Name: shape.groupName, Qualifiers: []string{shape.leftAlias}})
	if amb || !found {
		// Try unqualified in case CTE output names carry different casing.
		groupColIdx, amb, found = findColumnInRel(leftRel, &query.ColumnRef{Name: shape.groupName})
	}
	if amb || !found {
		return nil, false, nil
	}
	groupColl := columnCollation(leftRel.cols[groupColIdx])

	rightKeep, ok := ctx.colPrune[shape.rightAlias]
	if !ok || len(rightKeep) == 0 {
		return nil, false, nil
	}
	// Make sure join-key and aggregate columns are available even if column
	// pruning missed an expression-only reference.
	for _, req := range []query.Expr{shape.rightKey} {
		exprHasColumnMatching(req, func(cr *query.ColumnRef) bool {
			if len(cr.Qualifiers) == 0 || cleanLowerIdent(cr.Qualifiers[len(cr.Qualifiers)-1]) == shape.rightAlias {
				rightKeep[cleanLowerIdent(cr.Name)] = true
			}
			return false
		})
	}
	rightIdx := pruningIndices(shape.rightSchem, rightKeep)
	rightRel := &relation{cols: schemaRelColumnsFor(shape.rightSchem, shape.rightAlias, rightKeep)}

	// Validate projection/aggregate walker against real relation metadata.
	// Left key expression is the group column.
	aliasNames := map[string]bool{}
	for _, it := range sel.Items {
		name := it.Alias
		if !it.HasAlias || name == "" {
			name = exprDisplayName(it.Expr)
		}
		aliasNames[cleanLowerIdent(name)] = true
	}
	allowed := map[string]bool{shape.groupName: true}
	w := aggFastWalker{allowedCols: allowed, aggIdx: map[*query.FuncCall]bool{}}
	for _, it := range sel.Items {
		w.visit(it.Expr, false)
	}
	w.hasAlias = true
	w.aliasOnly = aliasNames
	for _, o := range sel.OrderBy {
		if o.Expr != nil {
			w.visit(o.Expr, false)
		} else if o.Column != "" {
			w.visit(&query.ColumnRef{Name: o.Column}, false)
		}
	}
	if w.ineligible {
		return nil, false, nil
	}
	aggFuncs := w.aggs
	// Ensure all aggregate arguments only reference the right base relation.
	for _, fc := range aggFuncs {
		if fc.Distinct {
			return nil, false, nil
		}
		if fc.Star || len(fc.Args) == 0 {
			continue
		}
		for _, arg := range fc.Args {
			if !exprRefsOnlyRelation(arg, rightRel) {
				return nil, false, nil
			}
		}
	}

	initStates := func() []*streamAggState {
		states := make([]*streamAggState, len(aggFuncs))
		for i, fc := range aggFuncs {
			st, ok := newStreamAggState(fc)
			if !ok {
				return nil
			}
			if ctx.db != nil {
				st.divInc = ctx.db.divPrecisionIncrement()
			}
			if len(fc.Args) == 1 {
				if cr, ok := fc.Args[0].(*query.ColumnRef); ok {
					if col := shape.rightSchem.ColumnByName(cr.Name); col != nil && col.Type.Kind == TypeDecimal {
						st.argDec = true
						st.argPrec = col.Type.Precision
						st.argScale = col.Type.Scale
					}
				}
			}
			states[i] = st
		}
		return states
	}

	// Combined relation shape for evaluating outer expressions.
	combinedCols := append(append([]relColumn(nil), leftRel.cols...), rightRel.cols...)
	combinedRel := &relation{cols: combinedCols}
	specs, err := expandSelectItems(combinedRel, sel)
	if err != nil {
		return nil, false, nil
	}
	outCols := make([]relColumn, len(specs))
	for i, sp := range specs {
		outCols[i] = relColumn{Name: sp.name}
		if sp.directIdx >= 0 && sp.directRel != nil && sp.directIdx < len(sp.directRel.cols) {
			sc := sp.directRel.cols[sp.directIdx]
			outCols[i].HasType = sc.HasType
			outCols[i].Type = sc.Type
			outCols[i].Collation = sc.Collation
			outCols[i].Unsigned = sc.Unsigned
		} else if sp.expr != nil {
			if t, ok := exprTypeForOutput(ctx, nil, combinedRel, sp.expr); ok {
				outCols[i].HasType = true
				outCols[i].Type = t
			}
		}
	}

	// Direct column slot mapping for simple key / aggregate argument columns.
	rightColSlot := func(e query.Expr) int {
		cr, ok := e.(*query.ColumnRef)
		if !ok {
			return -1
		}
		idx, amb, found := findColumnInRel(rightRel, cr)
		if amb || !found {
			return -1
		}
		return idx
	}
	keyColSlot := rightColSlot(shape.rightKey)
	var keyColKind TypeKind
	if keyColSlot >= 0 {
		if col := shape.rightSchem.ColumnByName(rightRel.cols[keyColSlot].Name); col != nil {
			keyColKind = col.Type.Kind
		}
	}
	var keyDateSlot = -1
	var keyDateKind TypeKind
	if keyColSlot < 0 {
		if fc, ok := shape.rightKey.(*query.FuncCall); ok && len(fc.Args) == 1 && fc.Over == nil &&
			strings.EqualFold(strings.TrimSpace(fc.Name), "DATE") && len(fc.Qualifiers) == 0 {
			if s := rightColSlot(fc.Args[0]); s >= 0 {
				keyDateSlot = s
				if cr, ok := fc.Args[0].(*query.ColumnRef); ok {
					if col := shape.rightSchem.ColumnByName(cr.Name); col != nil {
						keyDateKind = col.Type.Kind
					}
				}
			}
		}
	}
	dateCache := map[int64]string{}
	dateStringFromDay := func(day int64) string {
		if s, ok := dateCache[day]; ok {
			return s
		}
		s := time.Unix(day*86400, 0).UTC().Format("2006-01-02")
		dateCache[day] = s
		return s
	}
	aggArgSlot := make([]int, len(aggFuncs))
	for i, fc := range aggFuncs {
		aggArgSlot[i] = -1
		if fc.Star || len(fc.Args) == 0 {
			continue
		}
		if len(fc.Args) == 1 {
			if s := rightColSlot(fc.Args[0]); s >= 0 {
				aggArgSlot[i] = s
			}
		}
	}
	argBuf := make([]any, 1)
	// Scan the right table once into a hash map keyed by the join expression.
	type aggBucket struct {
		keyVals []any
		states  []*streamAggState
	}
	buckets := map[string]*aggBucket{}
	rc := &rowCtx{rel: rightRel, idx: -1}
	env := ctx.withRow(rc)
	var scanned int64
	err = ctx.db.scanVisibleTable(shape.rightTable, func(slot uint64, raw []byte) error {
		if raw[0] != StatusLive {
			return nil
		}
		scanned++
		if scanned&255 == 0 {
			if err := ctx.checkBudgetNow(); err != nil {
				return err
			}
		}
		vals, derr := ctx.db.decodePrunedRow(shape.rightSchem, raw, rightIdx)
		if derr != nil {
			return derr
		}
		rc.vals = vals
		rc.rel = rightRel
		env.aliases = nil
		var kv any
		var kerr error
		if keyColSlot >= 0 && keyColSlot < len(vals) {
			v := vals[keyColSlot]
			if keyColKind == TypeDate {
				if d, ok := v.(int64); ok {
					kv = dateStringFromDay(d)
				}
			} else {
				kv = v
			}
		} else if keyDateSlot >= 0 && keyDateSlot < len(vals) {
			v := vals[keyDateSlot]
			switch x := v.(type) {
			case nil:
			case int64:
				switch keyDateKind {
				case TypeDateTime:
					day := x / 86400000000
					if x < 0 && x%86400000000 != 0 {
						day--
					}
					kv = dateStringFromDay(day)
				case TypeDate:
					kv = dateStringFromDay(x)
				default:
					kv, kerr = evalE(env, shape.rightKey)
				}
			case time.Time:
				kv = x.Format("2006-01-02")
			case string:
				if len(x) >= 10 && x[4] == '-' && x[7] == '-' {
					kv = x[:10]
				} else {
					kv, kerr = evalE(env, shape.rightKey)
				}
			default:
				kv, kerr = evalE(env, shape.rightKey)
			}
		} else {
			kv, kerr = evalE(env, shape.rightKey)
		}
		if kerr != nil {
			return kerr
		}
		if kv == nil {
			return nil
		}
		keyStr := cteAggKeyString(kv, groupColl)
		b := buckets[keyStr]
		if b == nil {
			states := initStates()
			if states == nil {
				return nil
			}
			b = &aggBucket{keyVals: []any{normalizeCTEKeyValue(kv)}, states: states}
			buckets[keyStr] = b
		}
		for ai, st := range b.states {
			if st == nil {
				continue
			}
			if slotIdx := aggArgSlot[ai]; slotIdx >= 0 {
				argBuf[0] = vals[slotIdx]
				if uerr := st.accumulate(argBuf); uerr != nil {
					return uerr
				}
			} else if uerr := st.update(env); uerr != nil {
				return uerr
			}
		}
		return nil
	})
	if err != nil {
		return nil, true, err
	}
	ctx.db.noteRowsScanned(scanned)
	ctx.db.noteRelationRows(int64(len(buckets)))

	// Probe left CTE rows with LEFT JOIN zero/NULL semantics.
	emptyStates := initStates()
	if emptyStates == nil {
		return nil, false, nil
	}
	type outGroup struct {
		leftVals []any
		count    int
	}
	outGroups := map[string]*outGroup{}
	orderKeys := make([]string, 0, len(leftRel.rows))
	for _, lrow := range leftRel.rows {
		if groupColIdx >= len(lrow) {
			return nil, false, nil
		}
		keyStr := cteAggKeyString(lrow[groupColIdx], groupColl)
		og := outGroups[keyStr]
		if og == nil {
			og = &outGroup{leftVals: lrow}
			outGroups[keyStr] = og
			orderKeys = append(orderKeys, keyStr)
		}
		og.count++
	}

	finalVals := make([]any, len(combinedCols))
	results := make([]topKEntry, 0, len(orderKeys))
	var seq int64
	for _, keyStr := range orderKeys {
		og := outGroups[keyStr]
		copy(finalVals, og.leftVals)
		for i := len(og.leftVals); i < len(finalVals); i++ {
			finalVals[i] = nil
		}
		rc2 := &rowCtx{rel: combinedRel, vals: finalVals, idx: -1}
		genv := ctx.withRow(rc2)
		aggMap := make(map[*query.FuncCall]any, len(aggFuncs))
		if len(aggFuncs) > 0 {
			var states []*streamAggState
			if b := buckets[keyStr]; b != nil && og.count > 0 {
				if og.count == 1 {
					states = b.states
				} else {
					states = cloneAggStates(emptyStates)
					for i := range states {
						for n := 0; n < og.count; n++ {
							states[i].merge(b.states[i])
						}
					}
				}
			} else {
				states = emptyStates
			}
			if len(states) != len(aggFuncs) {
				return nil, false, nil
			}
			for i, st := range states {
				aggMap[aggFuncs[i]] = st.finalize()
			}
		}
		genv.streamAgg = aggMap
		outVals := make([]any, len(specs))
		for i, sp := range specs {
			if sp.directIdx >= 0 && sp.directRel == combinedRel && sp.directIdx < len(finalVals) {
				outVals[i] = finalVals[sp.directIdx]
			} else {
				v, eerr := evalE(genv, sp.expr)
				if eerr != nil {
					return nil, true, eerr
				}
				outVals[i] = v
			}
		}
		aliases := make(map[string]any, len(specs))
		for i, sp := range specs {
			aliases[cleanLowerIdent(sp.name)] = outVals[i]
		}
		genv.aliases = aliases
		keys := make([]any, len(sel.OrderBy))
		jsons := make([]bool, len(sel.OrderBy))
		for k, o := range sel.OrderBy {
			keyExpr := o.Expr
			if keyExpr == nil {
				keyExpr = &query.ColumnRef{Name: o.Column}
			}
			kv, eerr := evalE(genv, keyExpr)
			if eerr != nil {
				return nil, true, eerr
			}
			keys[k] = kv
			jsons[k] = genv.exprIsJSON(keyExpr)
		}
		results = append(results, topKEntry{vals: outVals, keys: keys, seq: seq, jsons: jsons})
		seq++
	}
	if ctx.db != nil && ctx.db.core != nil {
		ctx.db.core.joinHashJoins.Add(1)
		ctx.db.core.topKStreamed.Add(1)
	}
	ctx.db.noteJoinMethod("hash_join", int64(len(results)))
	ctx.db.noteGroupRows(int64(len(results)))

	// ORDER BY / LIMIT tail.
	if len(sel.OrderBy) > 0 {
		offset, limit, lerr := ctx.evalLimitOffset(sel, nil)
		if lerr != nil {
			return nil, true, lerr
		}
		if limit >= 0 && offset >= 0 && offset <= 100000 && limit <= 100000 && offset+limit <= 100000 {
			h := &topKHeap{orderBy: sel.OrderBy, limit: int(offset + limit)}
			for _, e := range results {
				h.add(e)
			}
			sorted := h.sorted()
			start := int(offset)
			if start > len(sorted) {
				start = len(sorted)
			}
			end := start + int(limit)
			if end > len(sorted) {
				end = len(sorted)
			}
			results = sorted[start:end]
		} else {
			sort.SliceStable(results, func(i, j int) bool {
				return topKCompare(results[i], results[j], sel.OrderBy) < 0
			})
			offset, limit, _ = ctx.evalLimitOffset(sel, nil)
			if offset > 0 {
				if offset >= int64(len(results)) {
					results = nil
				} else {
					results = results[offset:]
				}
			}
			if limit >= 0 && limit < int64(len(results)) {
				results = results[:limit]
			}
		}
	} else {
		offset, limit, lerr := ctx.evalLimitOffset(sel, nil)
		if lerr != nil {
			return nil, true, lerr
		}
		if offset > 0 {
			if offset >= int64(len(results)) {
				results = nil
			} else {
				results = results[offset:]
			}
		}
		if limit >= 0 && limit < int64(len(results)) {
			results = results[:limit]
		}
	}
	rows := make([][]any, len(results))
	for i, r := range results {
		rows[i] = r.vals
	}
	return &relation{cols: outCols, rows: rows}, true, nil
}

func cloneAggStates(src []*streamAggState) []*streamAggState {
	out := make([]*streamAggState, len(src))
	for i, st := range src {
		if st == nil {
			continue
		}
		cp := *st
		if st.seenKey != nil {
			cp.seenKey = map[string]bool{}
			for k, v := range st.seenKey {
				cp.seenKey[k] = v
			}
		}
		out[i] = &cp
	}
	return out
}

// ---- CTE streaming top-K (Q0314 shape) ----

func substCTEExpr(e query.Expr, mapping map[string]query.Expr, allowedQuals map[string]bool, aliasNames map[string]bool, allowAlias bool) (query.Expr, bool) {
	if e == nil {
		return nil, true
	}
	switch x := e.(type) {
	case *query.Literal:
		return x, true
	case *query.Placeholder:
		return x, true
	case *query.ColumnRef:
		if len(x.Qualifiers) > 0 {
			q := cleanLowerIdent(x.Qualifiers[len(x.Qualifiers)-1])
			if !allowedQuals[q] {
				return nil, false
			}
		}
		ln := cleanLowerIdent(x.Name)
		if repl, ok := mapping[ln]; ok {
			return repl, true
		}
		if allowAlias && len(x.Qualifiers) == 0 && aliasNames[ln] {
			return x, true
		}
		return nil, false
	case *query.UnaryExpr:
		x2, ok := substCTEExpr(x.X, mapping, allowedQuals, aliasNames, allowAlias)
		if !ok {
			return nil, false
		}
		return &query.UnaryExpr{Op: x.Op, X: x2}, true
	case *query.BinaryExpr:
		l, ok1 := substCTEExpr(x.Left, mapping, allowedQuals, aliasNames, allowAlias)
		r, ok2 := substCTEExpr(x.Right, mapping, allowedQuals, aliasNames, allowAlias)
		if !ok1 || !ok2 {
			return nil, false
		}
		return &query.BinaryExpr{Op: x.Op, Left: l, Right: r}, true
	case *query.BetweenExpr:
		v, ok1 := substCTEExpr(x.X, mapping, allowedQuals, aliasNames, allowAlias)
		l, ok2 := substCTEExpr(x.Low, mapping, allowedQuals, aliasNames, allowAlias)
		h, ok3 := substCTEExpr(x.High, mapping, allowedQuals, aliasNames, allowAlias)
		if !ok1 || !ok2 || !ok3 {
			return nil, false
		}
		return &query.BetweenExpr{X: v, Low: l, High: h, Not: x.Not}, true
	case *query.InExpr:
		if x.Query != nil {
			return nil, false
		}
		v, ok := substCTEExpr(x.X, mapping, allowedQuals, aliasNames, allowAlias)
		if !ok {
			return nil, false
		}
		list := make([]query.Expr, len(x.List))
		for i, it := range x.List {
			lit, ok := substCTEExpr(it, mapping, allowedQuals, aliasNames, allowAlias)
			if !ok {
				return nil, false
			}
			list[i] = lit
		}
		return &query.InExpr{X: v, List: list, Not: x.Not}, true
	case *query.IsNullExpr:
		v, ok := substCTEExpr(x.X, mapping, allowedQuals, aliasNames, allowAlias)
		if !ok {
			return nil, false
		}
		return &query.IsNullExpr{X: v, What: x.What, Not: x.Not}, true
	case *query.LikeExpr:
		v, ok1 := substCTEExpr(x.X, mapping, allowedQuals, aliasNames, allowAlias)
		p, ok2 := substCTEExpr(x.Pattern, mapping, allowedQuals, aliasNames, allowAlias)
		esc, ok3 := substCTEExpr(x.Escape, mapping, allowedQuals, aliasNames, allowAlias)
		if !ok1 || !ok2 || !ok3 {
			return nil, false
		}
		return &query.LikeExpr{X: v, Pattern: p, Escape: esc, Op: x.Op, Not: x.Not}, true
	case *query.MemberOfExpr:
		v, ok1 := substCTEExpr(x.X, mapping, allowedQuals, aliasNames, allowAlias)
		s, ok2 := substCTEExpr(x.Set, mapping, allowedQuals, aliasNames, allowAlias)
		if !ok1 || !ok2 {
			return nil, false
		}
		return &query.MemberOfExpr{X: v, Set: s, Not: x.Not}, true
	case *query.CaseExpr:
		op, ok := substCTEExpr(x.Operand, mapping, allowedQuals, aliasNames, allowAlias)
		if !ok {
			return nil, false
		}
		whens := make([]query.CaseWhen, len(x.Whens))
		for i, w := range x.Whens {
			c, ok1 := substCTEExpr(w.Cond, mapping, allowedQuals, aliasNames, allowAlias)
			v, ok2 := substCTEExpr(w.Value, mapping, allowedQuals, aliasNames, allowAlias)
			if !ok1 || !ok2 {
				return nil, false
			}
			whens[i] = query.CaseWhen{Cond: c, Value: v}
		}
		el, ok := substCTEExpr(x.Else, mapping, allowedQuals, aliasNames, allowAlias)
		if !ok {
			return nil, false
		}
		return &query.CaseExpr{Operand: op, Whens: whens, Else: el}, true
	case *query.FuncCall:
		cp := *x
		cp.Args = make([]query.Expr, len(x.Args))
		for i, a := range x.Args {
			a2, ok := substCTEExpr(a, mapping, allowedQuals, aliasNames, allowAlias)
			if !ok {
				return nil, false
			}
			cp.Args[i] = a2
		}
		if x.Limit != nil {
			lim, ok := substCTEExpr(x.Limit, mapping, allowedQuals, aliasNames, allowAlias)
			if !ok {
				return nil, false
			}
			cp.Limit = lim
		}
		if len(x.OrderBy) > 0 {
			cp.OrderBy = make([]query.OrderItem, len(x.OrderBy))
			for i, o := range x.OrderBy {
				oe := o.Expr
				if oe == nil && o.Column != "" {
					oe = &query.ColumnRef{Name: o.Column}
				}
				oe2, ok := substCTEExpr(oe, mapping, allowedQuals, aliasNames, allowAlias)
				if !ok {
					return nil, false
				}
				cp.OrderBy[i] = query.OrderItem{Expr: oe2, Desc: o.Desc}
			}
		}
		return &cp, true
	case *query.CastExpr:
		v, ok := substCTEExpr(x.X, mapping, allowedQuals, aliasNames, allowAlias)
		if !ok {
			return nil, false
		}
		cp := *x
		cp.X = v
		return &cp, true
	case *query.IntervalExpr:
		v, ok := substCTEExpr(x.Value, mapping, allowedQuals, aliasNames, allowAlias)
		if !ok {
			return nil, false
		}
		return &query.IntervalExpr{Value: v, Unit: x.Unit}, true
	case *query.CollateExpr:
		v, ok := substCTEExpr(x.X, mapping, allowedQuals, aliasNames, allowAlias)
		if !ok {
			return nil, false
		}
		return &query.CollateExpr{X: v, Collation: x.Collation}, true
	case *query.TupleExpr:
		vals := make([]query.Expr, len(x.Values))
		for i, v := range x.Values {
			v2, ok := substCTEExpr(v, mapping, allowedQuals, aliasNames, allowAlias)
			if !ok {
				return nil, false
			}
			vals[i] = v2
		}
		return &query.TupleExpr{Values: vals}, true
	case *query.RowExpr:
		vals := make([]query.Expr, len(x.Values))
		for i, v := range x.Values {
			v2, ok := substCTEExpr(v, mapping, allowedQuals, aliasNames, allowAlias)
			if !ok {
				return nil, false
			}
			vals[i] = v2
		}
		return &query.RowExpr{Values: vals}, true
	case *query.ExtractExpr:
		v, ok := substCTEExpr(x.X, mapping, allowedQuals, aliasNames, allowAlias)
		if !ok {
			return nil, false
		}
		return &query.ExtractExpr{Unit: x.Unit, X: v}, true
	case *query.TrimExpr:
		v, ok1 := substCTEExpr(x.X, mapping, allowedQuals, aliasNames, allowAlias)
		rem, ok2 := substCTEExpr(x.Rem, mapping, allowedQuals, aliasNames, allowAlias)
		if !ok1 || !ok2 {
			return nil, false
		}
		return &query.TrimExpr{Mode: x.Mode, Rem: rem, X: v, HasRem: x.HasRem}, true
	case *query.PositionExpr:
		sub, ok1 := substCTEExpr(x.Substr, mapping, allowedQuals, aliasNames, allowAlias)
		str, ok2 := substCTEExpr(x.Str, mapping, allowedQuals, aliasNames, allowAlias)
		if !ok1 || !ok2 {
			return nil, false
		}
		return &query.PositionExpr{Substr: sub, Str: str}, true
	default:
		return nil, false
	}
}

// buildCTETopKSynthetic fuses a single non-recursive CTE used as the sole outer
// FROM into one synthetic SELECT whose FROM/WHERE come from the CTE and whose
// projection/ORDER BY/LIMIT come from the outer query. Column references into
// the CTE are substituted with the CTE item expressions.
func buildCTETopKSynthetic(db *DB, sel *query.Select) (*query.Select, bool) {
	if db == nil || sel == nil || sel.With == nil || len(sel.With.CTEs) != 1 {
		return nil, false
	}
	if sel.With.Recursive || sel.Star || sel.CountStar || len(sel.Items) == 0 ||
		len(sel.Unions) > 0 || sel.Into != nil || sel.WithRollup || len(sel.Window) > 0 ||
		len(sel.GroupBy) > 0 || sel.Having != nil || sel.Lock != "" ||
		selectIsDistinct(sel) || selHasAggregate(sel) ||
		len(sel.OrderBy) == 0 || (sel.Limit == nil && sel.LimitExpr == nil) {
		return nil, false
	}
	cte := sel.With.CTEs[0]
	inner := cte.Query
	if inner == nil || inner.With != nil || len(inner.Unions) > 0 || inner.Into != nil ||
		inner.Star || inner.CountStar || len(inner.Items) == 0 || len(inner.GroupBy) > 0 ||
		inner.Having != nil || inner.WithRollup || len(inner.Window) > 0 || inner.Lock != "" ||
		selectIsDistinct(inner) || selHasAggregate(inner) || len(inner.OrderBy) > 0 ||
		inner.Limit != nil || inner.LimitExpr != nil || inner.Offset != nil || inner.OffsetExpr != nil {
		return nil, false
	}
	if _, ok := inner.From.(*query.JoinedTable); !ok {
		return nil, false
	}
	cteName := cleanLowerIdent(cte.Name)
	if cteName == "" {
		return nil, false
	}
	tn, ok := sel.From.(*query.TableName)
	if !ok || len(tn.Qualifiers) > 0 || len(tn.Partitions) > 0 || len(tn.ColumnAliases) > 0 ||
		len(tn.Hints) > 0 || cleanLowerIdent(tn.Name) != cteName {
		return nil, false
	}
	outerAlias := cteName
	if tn.HasAlias && tn.Alias != "" {
		outerAlias = cleanLowerIdent(tn.Alias)
	}
	// Map CTE output names to CTE item expressions.
	colNames := cteOutputNames(cte)
	if len(colNames) == 0 || len(colNames) != len(inner.Items) {
		return nil, false
	}
	mapping := make(map[string]query.Expr, len(colNames))
	for i, name := range colNames {
		if name == "" {
			return nil, false
		}
		if _, dup := mapping[name]; dup {
			return nil, false
		}
		it := inner.Items[i]
		if it.Star || it.Expr == nil || exprContainsSubquery(it.Expr) || exprContainsVolatile(it.Expr) {
			return nil, false
		}
		mapping[name] = it.Expr
	}
	allowedQuals := map[string]bool{cteName: true, outerAlias: true}
	aliasNames := map[string]bool{}
	for _, it := range sel.Items {
		if it.Star || it.Expr == nil || exprContainsSubquery(it.Expr) || exprContainsVolatile(it.Expr) {
			return nil, false
		}
		name := it.Alias
		if !it.HasAlias || name == "" {
			name = exprDisplayName(it.Expr)
		}
		aliasNames[cleanLowerIdent(name)] = true
	}
	items := make([]query.SelectItem, len(sel.Items))
	for i, it := range sel.Items {
		e, ok := substCTEExpr(it.Expr, mapping, allowedQuals, aliasNames, false)
		if !ok {
			return nil, false
		}
		items[i] = query.SelectItem{Expr: e, Alias: it.Alias, HasAlias: it.HasAlias}
	}
	var outerWhere query.Expr
	if sel.Where != nil {
		if exprContainsSubquery(sel.Where) || exprContainsVolatile(sel.Where) {
			return nil, false
		}
		w, ok := substCTEExpr(sel.Where, mapping, allowedQuals, aliasNames, false)
		if !ok {
			return nil, false
		}
		outerWhere = w
	}
	orderBy := make([]query.OrderItem, len(sel.OrderBy))
	for i, o := range sel.OrderBy {
		oe := o.Expr
		if oe == nil {
			if o.Column == "" {
				return nil, false
			}
			oe = &query.ColumnRef{Name: o.Column}
		}
		if exprContainsSubquery(oe) || exprContainsVolatile(oe) {
			return nil, false
		}
		oe2, ok := substCTEExpr(oe, mapping, allowedQuals, aliasNames, true)
		if !ok {
			return nil, false
		}
		orderBy[i] = query.OrderItem{Expr: oe2, Desc: o.Desc}
	}
	synth := *inner
	synth.With = nil
	synth.Unions = nil
	synth.Into = nil
	synth.Items = items
	synth.Where = andExpr(inner.Where, outerWhere)
	synth.GroupBy = nil
	synth.Having = nil
	synth.WithRollup = false
	synth.Window = nil
	synth.Lock = ""
	synth.Modifiers = nil
	synth.OrderBy = orderBy
	synth.Limit = sel.Limit
	synth.Offset = sel.Offset
	synth.LimitExpr = sel.LimitExpr
	synth.OffsetExpr = sel.OffsetExpr
	synth.FromPreordered = false
	synth.Hints = nil
	return &synth, true
}

// buildCTEWindowSynthetic fuses a single non-recursive CTE used as the sole
// outer FROM into one synthetic SELECT whose FROM comes from the CTE base table,
// so tryFastWindowSelect can run over it. Column references into the CTE are
// substituted with the CTE item expressions.
func buildCTEWindowSynthetic(db *DB, sel *query.Select) (*query.Select, bool) {
	if db == nil || sel == nil || sel.With == nil || len(sel.With.CTEs) != 1 {
		return nil, false
	}
	// Outer must be a window query candidate for tryFastWindowSelect.
	if sel.Star || sel.CountStar || len(sel.Items) == 0 || len(sel.Unions) > 0 ||
		sel.Into != nil || sel.WithRollup || len(sel.GroupBy) > 0 || sel.Having != nil ||
		sel.Lock != "" || selectIsDistinct(sel) || selHasAggregate(sel) ||
		len(sel.OrderBy) > 0 {
		return nil, false
	}
	// Must contain at least one window function.
	var wfs []*query.FuncCall
	for _, it := range sel.Items {
		collectWindowFuncs(it.Expr, &wfs)
	}
	if len(wfs) == 0 {
		return nil, false
	}
	cte := sel.With.CTEs[0]
	inner := cte.Query
	if inner == nil || inner.With != nil || len(inner.Unions) > 0 || inner.Into != nil ||
		inner.Star || inner.CountStar || len(inner.Items) == 0 || len(inner.GroupBy) > 0 ||
		inner.Having != nil || inner.WithRollup || len(inner.Window) > 0 || inner.Lock != "" ||
		selectIsDistinct(inner) || selHasAggregate(inner) || len(inner.OrderBy) > 0 ||
		inner.Limit != nil || inner.LimitExpr != nil || inner.Offset != nil || inner.OffsetExpr != nil {
		return nil, false
	}
	itn, ok := inner.From.(*query.TableName)
	if !ok || len(itn.ColumnAliases) > 0 || len(itn.Partitions) > 0 || len(itn.Hints) > 0 ||
		len(itn.Qualifiers) > 0 {
		return nil, false
	}
	cteName := cleanLowerIdent(cte.Name)
	if cteName == "" {
		return nil, false
	}
	tn, ok := sel.From.(*query.TableName)
	if !ok || len(tn.Qualifiers) > 0 || len(tn.Partitions) > 0 || len(tn.ColumnAliases) > 0 ||
		len(tn.Hints) > 0 || cleanLowerIdent(tn.Name) != cteName {
		return nil, false
	}
	outerAlias := cteName
	if tn.HasAlias && tn.Alias != "" {
		outerAlias = cleanLowerIdent(tn.Alias)
	}
	colNames := cteOutputNames(cte)
	if len(colNames) == 0 || len(colNames) != len(inner.Items) {
		return nil, false
	}
	mapping := make(map[string]query.Expr, len(colNames))
	for i, name := range colNames {
		if name == "" {
			return nil, false
		}
		if _, dup := mapping[name]; dup {
			return nil, false
		}
		it := inner.Items[i]
		if it.Star || it.Expr == nil || exprContainsSubquery(it.Expr) || exprContainsVolatile(it.Expr) {
			return nil, false
		}
		mapping[name] = it.Expr
	}
	allowedQuals := map[string]bool{cteName: true, outerAlias: true}
	aliasNames := map[string]bool{}
	for _, it := range sel.Items {
		if it.Star || it.Expr == nil || exprContainsSubquery(it.Expr) || exprContainsVolatile(it.Expr) {
			return nil, false
		}
		name := it.Alias
		if !it.HasAlias || name == "" {
			name = exprDisplayName(it.Expr)
		}
		aliasNames[cleanLowerIdent(name)] = true
	}
	items := make([]query.SelectItem, len(sel.Items))
	for i, it := range sel.Items {
		e, ok := substCTEExpr(it.Expr, mapping, allowedQuals, aliasNames, false)
		if !ok {
			return nil, false
		}
		items[i] = query.SelectItem{Expr: e, Alias: it.Alias, HasAlias: it.HasAlias}
	}
	var outerWhere query.Expr
	if sel.Where != nil {
		if exprContainsSubquery(sel.Where) || exprContainsVolatile(sel.Where) {
			return nil, false
		}
		w, ok := substCTEExpr(sel.Where, mapping, allowedQuals, aliasNames, false)
		if !ok {
			return nil, false
		}
		outerWhere = w
	}
	// Window defs substitution.
	windowDefs := make([]query.WindowDef, len(sel.Window))
	for wi, wd := range sel.Window {
		spec := wd.Spec
		newSpec := *spec
		// PartitionBy
		npi := make([]query.Expr, len(spec.PartitionBy))
		for j, pe := range spec.PartitionBy {
			e2, ok := substCTEExpr(pe, mapping, allowedQuals, aliasNames, false)
			if !ok {
				return nil, false
			}
			npi[j] = e2
		}
		newSpec.PartitionBy = npi
		// OrderBy
		noi := make([]query.OrderItem, len(spec.OrderBy))
		for j, o := range spec.OrderBy {
			oe := o.Expr
			if oe == nil && o.Column != "" {
				oe = &query.ColumnRef{Name: o.Column}
			}
			oe2, ok := substCTEExpr(oe, mapping, allowedQuals, aliasNames, true)
			if !ok {
				return nil, false
			}
			noi[j] = query.OrderItem{Expr: oe2, Desc: o.Desc}
		}
		newSpec.OrderBy = noi
		windowDefs[wi] = query.WindowDef{Name: wd.Name, Spec: &newSpec}
	}
	synth := *inner
	synth.With = nil
	synth.Unions = nil
	synth.Into = nil
	synth.Items = items
	synth.Where = andExpr(inner.Where, outerWhere)
	synth.GroupBy = nil
	synth.Having = nil
	synth.WithRollup = false
	synth.Window = windowDefs
	synth.Lock = ""
	synth.Modifiers = nil
	synth.OrderBy = nil
	synth.Limit = sel.Limit
	synth.Offset = sel.Offset
	synth.LimitExpr = sel.LimitExpr
	synth.OffsetExpr = sel.OffsetExpr
	synth.FromPreordered = false
	synth.Hints = nil
	// Use base table From
	synth.From = itn
	return &synth, true
}

// cteExprUnsafe reports whether e contains a subquery, variable, or another
// construct that must stay on the general execution path. Unlike
// exprContainsVolatile it allows window function calls (Over != nil) because
// CTE window fusion evaluates them explicitly, while still inspecting their
// arguments and ordering clauses.
func cteExprUnsafe(e query.Expr) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *query.VariableExpr, *query.ExistsExpr, *query.SubqueryExpr, *query.DefaultExpr, *query.StarExpr:
		return true
	case *query.UnaryExpr:
		return cteExprUnsafe(x.X)
	case *query.BinaryExpr:
		return cteExprUnsafe(x.Left) || cteExprUnsafe(x.Right)
	case *query.BetweenExpr:
		return cteExprUnsafe(x.X) || cteExprUnsafe(x.Low) || cteExprUnsafe(x.High)
	case *query.InExpr:
		if x.Query != nil || cteExprUnsafe(x.X) {
			return true
		}
		for _, it := range x.List {
			if cteExprUnsafe(it) {
				return true
			}
		}
	case *query.IsNullExpr:
		return cteExprUnsafe(x.X)
	case *query.LikeExpr:
		return cteExprUnsafe(x.X) || cteExprUnsafe(x.Pattern) || cteExprUnsafe(x.Escape)
	case *query.MemberOfExpr:
		return cteExprUnsafe(x.X) || cteExprUnsafe(x.Set)
	case *query.CaseExpr:
		if cteExprUnsafe(x.Operand) || cteExprUnsafe(x.Else) {
			return true
		}
		for _, w := range x.Whens {
			if cteExprUnsafe(w.Cond) || cteExprUnsafe(w.Value) {
				return true
			}
		}
	case *query.FuncCall:
		if isVolatileFunctionName(x.Name) {
			return true
		}
		for _, a := range x.Args {
			if cteExprUnsafe(a) {
				return true
			}
		}
		for _, o := range x.OrderBy {
			if o.Expr != nil && cteExprUnsafe(o.Expr) {
				return true
			}
		}
		if x.Limit != nil && cteExprUnsafe(x.Limit) {
			return true
		}
	case *query.CastExpr:
		return cteExprUnsafe(x.X)
	case *query.CollateExpr:
		return cteExprUnsafe(x.X)
	case *query.IntervalExpr:
		return cteExprUnsafe(x.Value)
	case *query.TupleExpr:
		for _, v := range x.Values {
			if cteExprUnsafe(v) {
				return true
			}
		}
	case *query.RowExpr:
		for _, v := range x.Values {
			if cteExprUnsafe(v) {
				return true
			}
		}
	case *query.MatchExpr:
		for _, c := range x.Columns {
			if cteExprUnsafe(c) {
				return true
			}
		}
		return cteExprUnsafe(x.Against)
	case *query.ExtractExpr:
		return cteExprUnsafe(x.X)
	case *query.TrimExpr:
		return cteExprUnsafe(x.X) || cteExprUnsafe(x.Rem)
	case *query.PositionExpr:
		return cteExprUnsafe(x.Substr) || cteExprUnsafe(x.Str)
	}
	return false
}

// tryFastCTEWindowSelect handles a single non-recursive CTE whose inner
// SELECT contains window functions (ranked CTE patterns) or whose outer SELECT
// applies window functions over a grouped/joined CTE result. Single-table
// inner window queries are scanned directly; other inner shapes reuse the
// ordinary inner execution and only fuse the outer window/projection/tail.
func (ctx *evalCtx) tryFastCTEWindowSelect(sel *query.Select) (*relation, bool, error) {
	if ctx == nil || ctx.db == nil || sel == nil || sel.With == nil || len(sel.With.CTEs) != 1 || sel.With.Recursive {
		return nil, false, nil
	}
	if len(sel.Unions) > 0 || sel.Into != nil || sel.WithRollup || len(sel.GroupBy) > 0 ||
		sel.Having != nil || selectIsDistinct(sel) || sel.Lock != "" || selHasAggregate(sel) {
		return nil, false, nil
	}
	if ctx.db.selectNeedsGeneralCollation(sel) || selectHasEnumOrSetSemantics(ctx.db, sel) ||
		ctx.db.padCharToFullLength() || ctx.db.currentSchemaIsVirtual() {
		return nil, false, nil
	}
	if sel.Where != nil && (cteExprUnsafe(sel.Where)) {
		return nil, false, nil
	}
	var outerWhereWins []*query.FuncCall
	if sel.Where != nil {
		collectWindowFuncs(sel.Where, &outerWhereWins)
		if len(outerWhereWins) > 0 {
			return nil, false, nil
		}
	}
	if len(sel.Items) == 0 && !sel.Star && !sel.CountStar {
		return nil, false, nil
	}
	for _, it := range sel.Items {
		if it.Expr != nil && (cteExprUnsafe(it.Expr)) {
			return nil, false, nil
		}
	}
	for _, o := range sel.OrderBy {
		e := o.Expr
		if e == nil && o.Column != "" {
			e = &query.ColumnRef{Name: o.Column}
		}
		if e != nil && (cteExprUnsafe(e)) {
			return nil, false, nil
		}
	}
	tn, ok := sel.From.(*query.TableName)
	if !ok || len(tn.Qualifiers) > 0 || len(tn.Partitions) > 0 || len(tn.ColumnAliases) > 0 || len(tn.Hints) > 0 {
		return nil, false, nil
	}
	cte := sel.With.CTEs[0]
	inner := cte.Query
	if inner == nil {
		return nil, false, nil
	}
	cteName := cleanLowerIdent(cte.Name)
	if cteName == "" || cleanLowerIdent(tn.Name) != cteName {
		return nil, false, nil
	}
	outerAlias := cteName
	if tn.HasAlias && tn.Alias != "" {
		outerAlias = cleanLowerIdent(tn.Alias)
	}
	colNames := cteOutputNames(cte)
	if len(colNames) == 0 {
		return nil, false, nil
	}

	var innerWins, outerWins []*query.FuncCall
	for _, it := range inner.Items {
		collectWindowFuncs(it.Expr, &innerWins)
	}
	for _, o := range inner.OrderBy {
		collectWindowFuncs(o.Expr, &innerWins)
	}
	for _, it := range sel.Items {
		collectWindowFuncs(it.Expr, &outerWins)
	}
	for _, o := range sel.OrderBy {
		collectWindowFuncs(o.Expr, &outerWins)
	}
	innerWins = dedupeWindowFuncs(innerWins)
	outerWins = dedupeWindowFuncs(outerWins)
	if len(innerWins) == 0 && len(outerWins) == 0 {
		return nil, false, nil
	}

	if len(innerWins) > 0 && ctx.fastCTEInnerWindowSimple(inner) {
		if innerRel, ok, err := ctx.fastCTEInnerWindowRelation(inner, colNames, outerAlias, sel.Where); err != nil {
			return nil, true, err
		} else if ok {
			out, oerr := ctx.evalFastOuterWindowRelation(sel, innerRel)
			if oerr != nil {
				return nil, true, oerr
			}
			if ctx.db.core != nil {
				ctx.db.core.topKStreamed.Add(1)
			}
			return out, true, nil
		}
	}

	// Inner shape is not a plain single-table window scan (join, aggregate,
	// GROUP BY, etc.). Execute the inner query normally, then fuse the outer
	// window/projection/filter/tail without materializing a CTE table.
	sub := ctx.childForQuery()
	rel, err := sub.evalQuerySelect(inner)
	if err != nil {
		return nil, false, nil
	}
	if len(rel.cols) != len(colNames) {
		return nil, false, nil
	}
	src := &relation{cols: make([]relColumn, len(rel.cols)), rows: rel.rows}
	for i, c := range rel.cols {
		c.Name = colNames[i]
		c.Table = outerAlias
		c.OrgTable = ""
		src.cols[i] = c
	}
	out, oerr := ctx.evalFastOuterWindowRelation(sel, src)
	if oerr != nil {
		return nil, true, oerr
	}
	if ctx.db.core != nil {
		ctx.db.core.topKStreamed.Add(1)
	}
	return out, true, nil
}

// fastCTEInnerWindowSimple reports whether the inner CTE SELECT is a plain
// single-base-table window query that can be scanned directly.
func (ctx *evalCtx) fastCTEInnerWindowSimple(inner *query.Select) bool {
	if inner == nil || inner.With != nil || len(inner.Unions) > 0 || inner.Into != nil ||
		inner.Star || inner.CountStar || len(inner.Items) == 0 || len(inner.GroupBy) > 0 ||
		inner.Having != nil || inner.WithRollup || inner.Lock != "" ||
		selectIsDistinct(inner) || selHasAggregate(inner) ||
		len(inner.OrderBy) > 0 || inner.Limit != nil || inner.LimitExpr != nil ||
		inner.Offset != nil || inner.OffsetExpr != nil {
		return false
	}
	tn, ok := inner.From.(*query.TableName)
	if !ok || len(tn.Qualifiers) > 0 || len(tn.Partitions) > 0 || len(tn.ColumnAliases) > 0 || len(tn.Hints) > 0 {
		return false
	}
	name := cleanLowerIdent(tn.Name)
	if name == "" || name == "dual" {
		return false
	}
	if ctx.db.tableOrNil(name) == nil {
		return false
	}
	if _, isView := ctx.db.views[name]; isView {
		return false
	}
	if inner.Where != nil && (cteExprUnsafe(inner.Where)) {
		return false
	}
	for _, it := range inner.Items {
		if it.Star || it.Expr == nil || cteExprUnsafe(it.Expr) {
			return false
		}
		collect := []*query.FuncCall{}
		collectWindowFuncs(it.Expr, &collect)
		for _, fc := range collect {
			switch strings.ToUpper(fc.Name) {
			case "ROW_NUMBER", "RANK", "DENSE_RANK", "LAG", "LEAD", "NTILE",
				"PERCENT_RANK", "CUME_DIST", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE",
				"COUNT", "SUM", "AVG", "MIN", "MAX":
			default:
				return false
			}
		}
	}
	for _, wd := range inner.Window {
		if wd.Spec == nil {
			return false
		}
		if wd.Spec.Ref != "" {
			return false
		}
		for _, pe := range wd.Spec.PartitionBy {
			if cteExprUnsafe(pe) {
				return false
			}
		}
		for _, oe := range wd.Spec.OrderBy {
			e := oe.Expr
			if e == nil && oe.Column != "" {
				e = &query.ColumnRef{Name: oe.Column}
			}
			if e == nil || cteExprUnsafe(e) {
				return false
			}
		}
	}
	return true
}

// cteWindowPartitionPlans restricts the scan to whole partitions. The outer
// WHERE is still evaluated on the ranked rows, including any rank predicate.
func (ctx *evalCtx) cteWindowPartitionPlans(inner *query.Select, names []string, outerAlias string, where query.Expr, t *Table, base *relation, defs map[string]*query.WindowSpec) []*Plan {
	if where == nil || t.Schema.Partition != nil || len(inner.Hints) != 0 {
		return nil
	}
	column := func(e query.Expr) (int, bool) {
		ref, ok := e.(*query.ColumnRef)
		if !ok || len(ref.Qualifiers) > 1 {
			return 0, false
		}
		i, ambiguous, found := findColumnInRel(base, ref)
		return i, found && !ambiguous
	}
	partition := -1
	for _, item := range inner.Items {
		if _, ok := column(item.Expr); ok {
			continue
		}
		fc, ok := item.Expr.(*query.FuncCall)
		if !ok || fc.Over == nil || len(fc.Args) != 0 {
			return nil
		}
		switch strings.ToUpper(fc.Name) {
		case "ROW_NUMBER", "RANK", "DENSE_RANK":
		default:
			return nil
		}
		spec, err := resolveWindowSpec(fc.Over, defs)
		if err != nil || len(spec.PartitionBy) != 1 || len(spec.Frame) != 0 {
			return nil
		}
		key, ok := column(spec.PartitionBy[0])
		if !ok || (partition >= 0 && key != partition) {
			return nil
		}
		for _, order := range spec.OrderBy {
			if _, ok := column(windowOrderExpr(order)); !ok {
				return nil
			}
		}
		partition = key
	}
	if partition < 0 {
		return nil
	}
	key := t.Schema.ColumnByName(base.cols[partition].Name)
	if key == nil || key.Unsigned || key.Type.Kind != TypeBigInt {
		return nil
	}
	for _, conjunct := range flattenAnd(where) {
		var ref *query.ColumnRef
		var values []query.Expr
		switch e := conjunct.(type) {
		case *query.InExpr:
			if e.Not || e.Query != nil || len(e.List) == 0 || len(e.List) > 16 {
				continue
			}
			ref, _ = e.X.(*query.ColumnRef)
			values = e.List
		case *query.BinaryExpr:
			if e.Op != "=" {
				continue
			}
			ref, _ = e.Left.(*query.ColumnRef)
			values = []query.Expr{e.Right}
		}
		if ref == nil || len(ref.Qualifiers) > 1 || (len(ref.Qualifiers) == 1 && cleanLowerIdent(ref.Qualifiers[0]) != outerAlias) {
			continue
		}
		output := -1
		for i, name := range names {
			if name == cleanLowerIdent(ref.Name) {
				if output >= 0 {
					return nil
				}
				output = i
			}
		}
		if output < 0 {
			continue
		}
		if i, ok := column(inner.Items[output].Expr); !ok || i != partition {
			continue
		}
		plans := make([]*Plan, 0, len(values))
		seen := make(map[int64]bool, len(values))
		for _, value := range values {
			if !isConstExpr(value) {
				return nil
			}
			v, err := evalConst(value, ctx.params)
			id, ok := v.(int64)
			if err != nil || !ok {
				return nil
			}
			if seen[id] {
				continue
			}
			seen[id] = true
			p := ctx.db.tableAccessPlan(t.Schema.Name, &query.BinaryExpr{
				Op: "=", Left: &query.ColumnRef{Name: key.Name}, Right: &query.Literal{Value: id},
			}, nil, ctx.params)
			if p == nil {
				return nil
			}
			plans = append(plans, p)
		}
		return plans
	}
	return nil
}

// fastCTEInnerWindowRelation scans the base table once and computes the inner
// window projection, returning a relation with the CTE's output column names.
func (ctx *evalCtx) fastCTEInnerWindowRelation(inner *query.Select, colNames []string, outerAlias string, outerWhere query.Expr) (*relation, bool, error) {
	tn := inner.From.(*query.TableName)
	name := cleanLowerIdent(tn.Name)
	t := ctx.db.tableOrNil(name)
	if t == nil || t.Schema == nil {
		return nil, false, nil
	}
	s := t.Schema
	alias := name
	if tn.HasAlias && tn.Alias != "" {
		alias = cleanLowerIdent(tn.Alias)
	}
	keep := collectNeededForSelect(inner)
	var keepAlias map[string]bool
	if keep != nil {
		keepAlias = keep[alias]
		if keepAlias == nil {
			keepAlias = map[string]bool{}
		}
	}
	idx := pruningIndices(s, keepAlias)
	if keepAlias == nil {
		idx = nil
	}
	scanRel := &relation{cols: schemaRelColumnsFor(s, alias, keepAlias)}
	specs, err := expandSelectItems(scanRel, inner)
	if err != nil || len(specs) != len(colNames) {
		return nil, false, nil
	}
	winFuncs := []*query.FuncCall{}
	for _, it := range inner.Items {
		collectWindowFuncs(it.Expr, &winFuncs)
	}
	winFuncs = dedupeWindowFuncs(winFuncs)
	if len(winFuncs) == 0 {
		return nil, false, nil
	}
	defs := map[string]*query.WindowSpec{}
	for _, wd := range inner.Window {
		defs[strings.ToLower(wd.Name)] = wd.Spec
	}
	var fastWhere fastPred
	if inner.Where != nil {
		fw, ok, ferr := compileFastPredicate(inner.Where, s, ctx.params)
		if ferr != nil || !ok {
			return nil, false, nil
		}
		fastWhere = fw
	}
	type rowHit struct {
		slot uint64
		vals []any
	}
	var hits []rowHit
	visit := func(slot uint64, raw []byte) error {
		if raw[0] != StatusLive {
			return nil
		}
		if inner.Where != nil {
			v, err := fastWhere(raw)
			if err != nil {
				return err
			}
			if v != 1 {
				return nil
			}
		}
		vals, err := decodePrunedRow(s, raw, idx)
		if err != nil {
			return err
		}
		hits = append(hits, rowHit{slot: slot, vals: vals})
		return nil
	}
	accessPlans := ctx.cteWindowPartitionPlans(inner, colNames, outerAlias, outerWhere, t, scanRel, defs)
	if len(accessPlans) == 0 && inner.Where != nil {
		if plan := ctx.db.tableAccessPlan(name, inner.Where, nil, ctx.params); plan != nil {
			accessPlans = []*Plan{plan}
		}
	}
	var budgetN uint64
	scan := func(slot uint64, raw []byte) error {
		budgetN++
		if budgetN&255 == 0 {
			if err := ctx.checkBudgetNow(); err != nil {
				return err
			}
		}
		return visit(slot, raw)
	}
	if len(accessPlans) != 0 {
		for _, plan := range accessPlans {
			if err := ctx.db.scanPlanRows(plan, ctx.params, scan); err != nil {
				return nil, true, err
			}
		}
		sort.Slice(hits, func(i, j int) bool { return hits[i].slot < hits[j].slot })
	} else if err := t.Scan(scan); err != nil {
		return nil, true, err
	}
	innerCols := make([]relColumn, len(specs))
	for i, sp := range specs {
		innerCols[i] = relColumn{Name: colNames[i], Table: outerAlias}
		applyOutputColumnType(ctx, &innerCols[i], scanRel, sp)
	}
	if len(hits) == 0 {
		return &relation{cols: innerCols}, true, nil
	}
	rcs := make([]rowCtx, len(hits))
	envPool := make([]evalCtx, len(hits))
	cands := make([]*evalCtx, len(hits))
	for i := range hits {
		rcs[i] = rowCtx{rel: scanRel, vals: hits[i].vals, idx: int(hits[i].slot)}
		envPool[i] = *ctx.withRow(&rcs[i])
		envPool[i].rowIndex = i
		cands[i] = &envPool[i]
	}
	results, err := computeWindowResults(cands, winFuncs, defs)
	if err != nil {
		return nil, true, err
	}
	for _, env := range cands {
		env.windowResults = results
	}
	rows := make([][]any, len(cands))
	for i, env := range cands {
		out := make([]any, len(specs))
		for j, sp := range specs {
			if sp.directIdx >= 0 && sp.directRel == scanRel && sp.directIdx < len(hits[i].vals) {
				out[j] = hits[i].vals[sp.directIdx]
				continue
			}
			v, verr := evalE(env, sp.expr)
			if verr != nil {
				return nil, true, verr
			}
			out[j] = v
		}
		rows[i] = out
	}
	return &relation{cols: innerCols, rows: rows}, true, nil
}

// evalFastOuterWindowRelation evaluates an outer SELECT over an in-memory CTE
// relation: WHERE, optional window functions, projection, ORDER BY and
// LIMIT/OFFSET, including ORDER BY references to non-projected CTE columns.
func (ctx *evalCtx) evalFastOuterWindowRelation(sel *query.Select, src *relation) (*relation, error) {
	var winFuncs []*query.FuncCall
	for _, it := range sel.Items {
		collectWindowFuncs(it.Expr, &winFuncs)
	}
	for _, o := range sel.OrderBy {
		collectWindowFuncs(o.Expr, &winFuncs)
	}
	winFuncs = dedupeWindowFuncs(winFuncs)
	defs := map[string]*query.WindowSpec{}
	for _, wd := range sel.Window {
		defs[strings.ToLower(wd.Name)] = wd.Spec
	}
	active := src.rows
	if sel.Where != nil {
		filtered := make([][]any, 0, len(src.rows))
		rc := rowCtx{rel: src}
		env := ctx.withRow(&rc)
		for _, row := range src.rows {
			if err := ctx.checkBudget(); err != nil {
				return nil, err
			}
			rc.vals = row
			v, err := evalE(env, sel.Where)
			if err != nil {
				return nil, err
			}
			ok, err := truthySQL(v)
			if err != nil {
				return nil, err
			}
			if ok {
				filtered = append(filtered, row)
			}
		}
		active = filtered
	}
	specs, err := expandSelectItems(src, sel)
	if err != nil {
		return nil, err
	}
	outCols := make([]relColumn, len(specs))
	for i, sp := range specs {
		outCols[i] = relColumn{Name: sp.name}
		applyOutputColumnType(ctx, &outCols[i], src, sp)
	}
	offset, limit, err := ctx.evalLimitOffset(sel, nil)
	if err != nil {
		return nil, err
	}
	if limit == 0 {
		return &relation{cols: outCols}, nil
	}
	if len(active) == 0 {
		return &relation{cols: outCols}, nil
	}
	rcs := make([]rowCtx, len(active))
	envPool := make([]evalCtx, len(active))
	cands := make([]*evalCtx, len(active))
	for i := range active {
		rcs[i] = rowCtx{rel: src, vals: active[i], idx: i}
		envPool[i] = *ctx.withRow(&rcs[i])
		envPool[i].rowIndex = i
		cands[i] = &envPool[i]
	}
	if len(winFuncs) > 0 {
		results, werr := computeWindowResults(cands, winFuncs, defs)
		if werr != nil {
			return nil, werr
		}
		for _, env := range cands {
			env.windowResults = results
		}
	}
	orderExprs := make([]query.Expr, len(sel.OrderBy))
	for k, o := range sel.OrderBy {
		e := o.Expr
		if e == nil {
			e = &query.ColumnRef{Name: o.Column}
		}
		orderExprs[k] = e
	}
	entries := make([]topKEntry, 0, len(cands))
	for i, env := range cands {
		out := make([]any, len(specs))
		aliases := make(map[string]any, len(specs))
		for j, sp := range specs {
			var v any
			if sp.directIdx >= 0 && sp.directRel == src && sp.directIdx < len(active[i]) {
				v = active[i][sp.directIdx]
			} else {
				var verr error
				v, verr = evalE(env, sp.expr)
				if verr != nil {
					return nil, verr
				}
			}
			out[j] = v
			aliases[strings.ToLower(sp.name)] = v
		}
		env.aliases = aliases
		keys := make([]any, len(sel.OrderBy))
		for k, oe := range orderExprs {
			v, verr := evalE(env, oe)
			if verr != nil {
				return nil, verr
			}
			keys[k] = v
		}
		entries = append(entries, topKEntry{vals: out, keys: keys, seq: int64(i)})
	}
	rows := sliceTopKEntries(entries, sel.OrderBy, offset, limit)
	return &relation{cols: outCols, rows: rows}, nil
}

func (db *DB) cteTopKShape(sel *query.Select) bool {
	_, ok := buildCTETopKSynthetic(db, sel)
	return ok
}

// tryFastCTETopKSelect executes the fused CTE top-K shape through the
// streaming two-table join top-K path.
func (ctx *evalCtx) tryFastCTETopKSelect(sel *query.Select) (*relation, bool, error) {
	if ctx == nil || ctx.db == nil || sel == nil || sel.With == nil {
		return nil, false, nil
	}
	synth, ok := buildCTETopKSynthetic(ctx.db, sel)
	if !ok {
		return nil, false, nil
	}
	sub := ctx.childForQuery()
	sub.colPrune = collectNeededForSelect(synth)
	sub.rawFilterAllowed = sub.db != nil && !sub.db.selectNeedsGeneralCollation(synth) && !selectHasEnumOrSetSemantics(sub.db, synth) && !sub.db.padCharToFullLength()
	sub.rawPredAllowed = sub.db != nil && !sub.db.currentSchemaIsVirtual()
	sub.pushedWhere = nil
	sub.partitionPrune = nil
	sub.wantOrigins = false
	rel, handled, err := sub.tryFastJoinTopKSelect(synth)
	if err != nil {
		return nil, true, err
	}
	if !handled {
		return nil, false, nil
	}
	if sub.db != nil && sub.db.core != nil {
		sub.db.core.topKStreamed.Add(1)
	}
	return rel, true, nil
}
