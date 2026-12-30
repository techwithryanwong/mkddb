package mkddb

import (
	"math"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

const maxExhaustiveJoinTables = 12

// joinPlanStep describes one join step chosen by the optimizer.
type joinPlanStep struct {
	Alias      string
	Method     string
	JoinType   string
	Conditions int
	EstRows    float64
	EstCost    float64
}

// joinPlanInfo is the optimizer trace for a multi-way inner join.
type joinPlanInfo struct {
	Order         []string
	OriginalOrder []string
	Steps         []joinPlanStep
	EstRows       float64
	EstCost       float64
	Strategy      string
	Considered    int
	Reordered     bool
}

func selectAllowsJoinReorder(sel *query.Select) bool {
	if sel == nil || len(sel.Items) == 0 {
		return false
	}
	// STAR/COUNT(*) projections do not affect join ordering; only the FROM
	// shape and projection-independent WHERE/ON predicates do.
	if sel.Star && sel.CountStar {
		return false
	}
	if sel.From == nil {
		return false
	}
	_, ok := sel.From.(*query.JoinedTable)
	return ok
}

func flattenInnerJoin(te query.TableExpr) (leaves []query.TableExpr, conds []query.Expr, ok bool) {
	switch x := te.(type) {
	case *query.TableName:
		return []query.TableExpr{x}, nil, true
	case *query.JoinedTable:
		jt := strings.ToUpper(x.JoinType)
		if strings.Contains(jt, "LEFT") || strings.Contains(jt, "RIGHT") || strings.Contains(jt, "FULL") ||
			strings.Contains(jt, "NATURAL") || strings.Contains(jt, "STRAIGHT") || len(x.Using) > 0 || x.Natural {
			return nil, nil, false
		}
		ll, lc, lok := flattenInnerJoin(x.Left)
		if !lok {
			return nil, nil, false
		}
		rl, rc, rok := flattenInnerJoin(x.Right)
		if !rok {
			return nil, nil, false
		}
		leaves = append(leaves, ll...)
		leaves = append(leaves, rl...)
		conds = append(conds, lc...)
		conds = append(conds, rc...)
		if x.On != nil {
			conds = append(conds, x.On)
		}
		return leaves, conds, true
	}
	return nil, nil, false
}

func joinLeafAlias(te query.TableExpr) (string, bool) {
	tn, ok := te.(*query.TableName)
	if !ok || tn == nil {
		return "", false
	}
	if tn.HasAlias && tn.Alias != "" {
		return strings.ToLower(tn.Alias), true
	}
	return cleanTableToken(tn.Name), true
}

// resolveJoinExprRefs resolves all column references of e to leaf aliases.
// Qualified references must name a known alias; unqualified references must
// resolve to exactly one leaf's schema. Unsupported constructs fail.
func resolveJoinExprRefs(e query.Expr, aliases map[string]bool, schemas map[string]*Schema) (map[string]bool, bool) {
	refs := map[string]bool{}
	var walk func(query.Expr) bool
	walk = func(ex query.Expr) bool {
		if ex == nil {
			return true
		}
		switch x := ex.(type) {
		case *query.Literal, *query.Placeholder, *query.StarExpr:
			return true
		case *query.ColumnRef:
			if len(x.Qualifiers) > 0 {
				q := strings.ToLower(x.Qualifiers[len(x.Qualifiers)-1])
				if !aliases[q] {
					return false
				}
				refs[q] = true
				return true
			}
			owner := ""
			for al := range aliases {
				if s := schemas[al]; s != nil && s.ColumnIndex(x.Name) >= 0 {
					if owner != "" && owner != al {
						return false
					}
					owner = al
				}
			}
			if owner == "" {
				return false
			}
			refs[owner] = true
			return true
		case *query.BinaryExpr:
			return walk(x.Left) && walk(x.Right)
		case *query.UnaryExpr:
			return walk(x.X)
		case *query.BetweenExpr:
			return walk(x.X) && walk(x.Low) && walk(x.High)
		case *query.InExpr:
			if x.Query != nil || !walk(x.X) {
				return false
			}
			for _, it := range x.List {
				if !walk(it) {
					return false
				}
			}
			return true
		case *query.IsNullExpr:
			return walk(x.X)
		case *query.LikeExpr:
			return walk(x.X) && walk(x.Pattern) && walk(x.Escape)
		case *query.CaseExpr:
			if !walk(x.Operand) || !walk(x.Else) {
				return false
			}
			for _, w := range x.Whens {
				if !walk(w.Cond) || !walk(w.Value) {
					return false
				}
			}
			return true
		case *query.FuncCall:
			if x.Over != nil {
				return false
			}
			for _, a := range x.Args {
				if !walk(a) {
					return false
				}
			}
			return true
		case *query.CastExpr:
			return walk(x.X)
		case *query.CollateExpr:
			return walk(x.X)
		case *query.TupleExpr:
			for _, v := range x.Values {
				if !walk(v) {
					return false
				}
			}
			return true
		case *query.RowExpr:
			for _, v := range x.Values {
				if !walk(v) {
					return false
				}
			}
			return true
		case *query.ExtractExpr:
			return walk(x.X)
		case *query.TrimExpr:
			return walk(x.X) && walk(x.Rem)
		case *query.PositionExpr:
			return walk(x.Substr) && walk(x.Str)
		case *query.MemberOfExpr:
			return walk(x.X) && walk(x.Set)
		}
		return false
	}
	if !walk(e) {
		return nil, false
	}
	return refs, true
}

func exprJoinRefs(e query.Expr, aliases map[string]bool) (map[string]bool, bool) {
	schemas := map[string]*Schema{}
	for al := range aliases {
		schemas[al] = nil
	}
	// Legacy helper kept for callers that only have qualified references.
	return resolveJoinExprRefsLegacy(e, aliases)
}

func resolveJoinExprRefsLegacy(e query.Expr, aliases map[string]bool) (map[string]bool, bool) {
	refs := map[string]bool{}
	var walk func(query.Expr) bool
	walk = func(ex query.Expr) bool {
		if ex == nil {
			return true
		}
		switch x := ex.(type) {
		case *query.Literal, *query.Placeholder, *query.StarExpr:
			return true
		case *query.ColumnRef:
			if len(x.Qualifiers) == 0 {
				return false
			}
			q := strings.ToLower(x.Qualifiers[len(x.Qualifiers)-1])
			if !aliases[q] {
				return false
			}
			refs[q] = true
			return true
		case *query.BinaryExpr:
			return walk(x.Left) && walk(x.Right)
		case *query.UnaryExpr:
			return walk(x.X)
		case *query.BetweenExpr:
			return walk(x.X) && walk(x.Low) && walk(x.High)
		case *query.InExpr:
			if x.Query != nil || !walk(x.X) {
				return false
			}
			for _, it := range x.List {
				if !walk(it) {
					return false
				}
			}
			return true
		case *query.IsNullExpr:
			return walk(x.X)
		case *query.LikeExpr:
			return walk(x.X) && walk(x.Pattern) && walk(x.Escape)
		case *query.CaseExpr:
			if !walk(x.Operand) || !walk(x.Else) {
				return false
			}
			for _, w := range x.Whens {
				if !walk(w.Cond) || !walk(w.Value) {
					return false
				}
			}
			return true
		case *query.FuncCall:
			if x.Over != nil {
				return false
			}
			for _, a := range x.Args {
				if !walk(a) {
					return false
				}
			}
			return true
		case *query.CastExpr:
			return walk(x.X)
		case *query.CollateExpr:
			return walk(x.X)
		case *query.TupleExpr:
			for _, v := range x.Values {
				if !walk(v) {
					return false
				}
			}
			return true
		case *query.RowExpr:
			for _, v := range x.Values {
				if !walk(v) {
					return false
				}
			}
			return true
		case *query.ExtractExpr:
			return walk(x.X)
		case *query.TrimExpr:
			return walk(x.X) && walk(x.Rem)
		case *query.PositionExpr:
			return walk(x.Substr) && walk(x.Str)
		case *query.MemberOfExpr:
			return walk(x.X) && walk(x.Set)
		}
		return false
	}
	if !walk(e) {
		return nil, false
	}
	return refs, true
}

func (ctx *evalCtx) joinLeafEstimate(te query.TableExpr) float64 {
	tn, ok := te.(*query.TableName)
	if !ok || ctx.db == nil {
		return 1000
	}
	name := cleanTableToken(tn.Name)
	if ctx.db.stats != nil {
		if st := ctx.db.stats[name]; st != nil && st.RowCount > 0 {
			return float64(st.RowCount)
		}
	}
	if t := ctx.db.tableOrNil(name); t != nil {
		return float64(t.SlotCount())
	}
	return 1000
}

type joinLeafInfo struct {
	te           query.TableExpr
	alias        string
	tableName    string
	schema       *Schema
	baseRows     float64
	filteredRows float64
	keep         map[string]bool
	driveCost    float64
	indexed      bool
	covering     bool
}

type joinCondInfo struct {
	expr     query.Expr
	refs     map[string]bool
	mask     int
	single   int
	isEquiv  bool
	leftCol  string // column name on one side for equality column=column (leaf index)
	rightCol string
	leftIdx  int
	rightIdx int
}

type joinStepEval struct {
	cost       float64
	outRows    float64
	method     string
	joinType   string
	conditions int
	connected  bool
}

func log2NonNeg(x float64) float64 {
	if x <= 1 {
		return 0
	}
	return math.Log2(x)
}

func eqSelectivityForColumns(leaves []joinLeafInfo, li, ri int, lcol, rcol string, db *DB) float64 {
	l := leaves[li]
	r := leaves[ri]
	distinct := func(lf joinLeafInfo, colName string) float64 {
		lc := strings.ToLower(colName)
		if col := lf.schema.ColumnByName(lc); col != nil && (col.Primary || col.Unique) {
			return math.Max(1, lf.baseRows)
		}
		if db != nil && db.stats != nil {
			if st := db.stats[lf.tableName]; st != nil {
				if cs, ok := st.Columns[lc]; ok && cs.Distinct > 0 {
					return float64(cs.Distinct)
				}
			}
		}
		return 0
	}
	ld := distinct(l, lcol)
	rd := distinct(r, rcol)
	if ld > 0 && rd > 0 {
		return 1 / math.Max(ld, rd)
	}
	if ld > 0 {
		return 1 / math.Max(ld, r.baseRows*0.1+1)
	}
	if rd > 0 {
		return 1 / math.Max(rd, l.baseRows*0.1+1)
	}
	return 0.1
}

func exprSelectivityForLeaf(db *DB, lf joinLeafInfo, e query.Expr, params []any) float64 {
	if e == nil {
		return 1
	}
	baseRows := math.Max(lf.baseRows, 1)
	colOnLeaf := func(cr *query.ColumnRef) (string, bool) {
		if len(cr.Qualifiers) > 0 {
			q := strings.ToLower(cr.Qualifiers[len(cr.Qualifiers)-1])
			if q != lf.alias {
				return "", false
			}
		}
		if lf.schema == nil || lf.schema.ColumnIndex(cr.Name) < 0 {
			return "", false
		}
		return strings.ToLower(cr.Name), true
	}
	clampSel := func(s float64) float64 {
		if s < 1e-4 {
			return 1e-4
		}
		if s > 1 {
			return 1
		}
		return s
	}
	eqSel := func(colName string, constVal any) float64 {
		if constVal == nil {
			return 1e-4
		}
		if db != nil && db.stats != nil {
			if st := db.stats[lf.tableName]; st != nil {
				if cs, ok := st.Columns[colName]; ok {
					for _, m := range cs.MCVs {
						if cmp, hasNull, err := compareSQL(constVal, m.Value); err == nil && !hasNull && cmp == 0 {
							return clampSel(float64(m.Count) / baseRows)
						}
					}
					if cs.Distinct > 0 {
						return clampSel(1 / float64(cs.Distinct))
					}
				}
			}
		}
		if col := lf.schema.ColumnByName(colName); col != nil && (col.Primary || col.Unique) {
			return clampSel(1 / baseRows)
		}
		return 0.1
	}
	switch x := e.(type) {
	case *query.BinaryExpr:
		switch x.Op {
		case "AND":
			return clampSel(exprSelectivityForLeaf(db, lf, x.Left, params) * exprSelectivityForLeaf(db, lf, x.Right, params))
		case "OR":
			s1 := exprSelectivityForLeaf(db, lf, x.Left, params)
			s2 := exprSelectivityForLeaf(db, lf, x.Right, params)
			return clampSel(1 - (1-s1)*(1-s2))
		case "=", "!=", "<", "<=", ">", ">=":
			var colName string
			var keyExpr query.Expr
			op := x.Op
			if cr, ok := x.Left.(*query.ColumnRef); ok {
				if cn, ok2 := colOnLeaf(cr); ok2 && exprPlanConst(x.Right) {
					colName, keyExpr = cn, x.Right
				}
			}
			if colName == "" {
				if cr, ok := x.Right.(*query.ColumnRef); ok {
					if cn, ok2 := colOnLeaf(cr); ok2 && exprPlanConst(x.Left) {
						colName, keyExpr = cn, x.Left
						op = flipOp(op)
					}
				}
			}
			if colName == "" {
				return 0.5
			}
			v, err := evalConst(keyExpr, params)
			if err != nil {
				return 0.5
			}
			v = coerceIndexKeyForColumn(lf.schema.ColumnByName(colName), v)
			if op == "=" {
				return eqSel(colName, v)
			}
			if op == "!=" {
				return clampSel(1 - eqSel(colName, v))
			}
			if db != nil && db.stats != nil {
				if st := db.stats[lf.tableName]; st != nil {
					if cs, ok := st.Columns[colName]; ok {
						if v == nil {
							return 1e-4
						}
						return clampSel(rangeSelectivity(cs, v, op, uint64(baseRows)))
					}
				}
			}
			return 0.33
		}
	case *query.BetweenExpr:
		if x.Not {
			return 0.5
		}
		if cr, ok := x.X.(*query.ColumnRef); ok {
			if cn, ok2 := colOnLeaf(cr); ok2 && exprPlanConst(x.Low) && exprPlanConst(x.High) {
				lo, err1 := evalConst(x.Low, params)
				hi, err2 := evalConst(x.High, params)
				if err1 == nil && err2 == nil && db != nil && db.stats != nil {
					if st := db.stats[lf.tableName]; st != nil {
						if cs, ok := st.Columns[cn]; ok {
							return clampSel(rangeSelectivity(cs, lo, ">=", uint64(baseRows)) * rangeSelectivity(cs, hi, "<=", uint64(baseRows)))
						}
					}
				}
				return 0.25
			}
		}
	case *query.InExpr:
		if x.Query != nil {
			return 0.2
		}
		if cr, ok := x.X.(*query.ColumnRef); ok {
			if cn, ok2 := colOnLeaf(cr); ok2 {
				var s float64
				for _, it := range x.List {
					if !exprPlanConst(it) {
						return 0.3
					}
					v, err := evalConst(it, params)
					if err != nil {
						continue
					}
					s += eqSel(cn, v)
				}
				if x.Not {
					s = 1 - s
				}
				return clampSel(s)
			}
		}
	case *query.IsNullExpr:
		if cr, ok := x.X.(*query.ColumnRef); ok {
			if cn, ok2 := colOnLeaf(cr); ok2 && db != nil && db.stats != nil {
				if st := db.stats[lf.tableName]; st != nil {
					if cs, ok := st.Columns[cn]; ok {
						s := clampSel(float64(cs.Nulls) / baseRows)
						if x.Not {
							s = 1 - s
						}
						return s
					}
				}
			}
		}
		return 0.2
	case *query.LikeExpr:
		if x.Not {
			return 0.5
		}
		if cr, ok := x.X.(*query.ColumnRef); ok {
			if _, ok2 := colOnLeaf(cr); ok2 && exprPlanConst(x.Pattern) {
				pv, err := evalConst(x.Pattern, params)
				if err == nil {
					pat := stringSQL(pv)
					lead := 0
					for lead < len(pat) && pat[lead] != '%' && pat[lead] != '_' {
						lead++
					}
					if lead > 0 {
						return 0.2
					}
				}
			}
		}
		return 0.3
	case *query.UnaryExpr:
		if x.Op == "NOT" {
			return clampSel(1 - exprSelectivityForLeaf(db, lf, x.X, params))
		}
	}
	return 0.5
}

func isIndexedJoinColumn(db *DB, lf joinLeafInfo, colName string) bool {
	kind, _, _ := joinColumnIndexKind(db, lf.tableName, lf.schema, colName)
	return kind != joinIndexNone
}

// joinLeafProbeInfo returns the cheapest index kind available on a leaf for a
// join equality column and whether that index tuple covers every needed column
// of the leaf (avoiding a table-row fetch per candidate).
func joinLeafProbeInfo(db *DB, lf joinLeafInfo, colName string) (joinIndexKind, bool) {
	kind, cols, _ := joinColumnIndexKind(db, lf.tableName, lf.schema, colName)
	if kind == joinIndexNone {
		return joinIndexNone, false
	}
	if kind == joinIndexSpecial {
		return kind, false
	}
	return kind, joinIndexCovers(lf.keep, cols)
}

// optimizeSelectJoin plans an exhaustive cost-based order for a tree of inner
// joins. It returns the rebuilt join tree and trace details when reordering is
// applicable; ok=false leaves the original expression untouched.
func (db *DB) optimizeSelectJoin(sel *query.Select, params []any) (query.TableExpr, *joinPlanInfo, bool) {
	if db == nil || sel == nil || !selectAllowsJoinReorder(sel) {
		return nil, nil, false
	}
	hints := parseOptimizerHints(sel.Hints)
	if hints.noJoinReorder {
		return nil, nil, false
	}
	if sel.With != nil || len(sel.Unions) > 0 {
		return nil, nil, false
	}
	leavesExpr, onConds, ok := flattenInnerJoin(sel.From)
	if !ok || len(leavesExpr) < 2 {
		return nil, nil, false
	}
	leaves := make([]joinLeafInfo, len(leavesExpr))
	aliases := make(map[string]bool, len(leavesExpr))
	schemas := make(map[string]*Schema, len(leavesExpr))
	neededByAlias := collectNeededForSelect(sel)
	for i, lf := range leavesExpr {
		tn, ok := lf.(*query.TableName)
		if !ok || tn == nil {
			return nil, nil, false
		}
		al, ok := joinLeafAlias(lf)
		if !ok || aliases[al] {
			return nil, nil, false
		}
		name := cleanTableToken(tn.Name)
		if name == "dual" {
			return nil, nil, false
		}
		if len(tn.Qualifiers) > 0 {
			q := strings.ToLower(tn.Qualifiers[len(tn.Qualifiers)-1])
			if q == "information_schema" || q == "performance_schema" || q == "mysql" || q == "sys" || q == "mysql_innodb_cluster_metadata" {
				return nil, nil, false
			}
		}
		if _, isView := db.views[name]; isView {
			return nil, nil, false
		}
		t := db.tableOrNil(name)
		if t == nil {
			return nil, nil, false
		}
		s := t.Schema
		if s == nil {
			return nil, nil, false
		}
		base := 1000.0
		if st := db.stats[name]; st != nil && st.RowCount > 0 {
			base = float64(st.RowCount)
		} else {
			base = float64(t.SlotCount())
			if _, slots, used := t.usedBitmapStats(); slots > 0 && used > 0 && used < slots {
				base = float64(used)
			}
		}
		base = math.Max(base, 1)
		var keep map[string]bool
		if neededByAlias != nil {
			keep = neededByAlias[al]
		}
		leaves[i] = joinLeafInfo{te: lf, alias: al, tableName: name, schema: s, baseRows: base, filteredRows: base, keep: keep}
		aliases[al] = true
		schemas[al] = s
	}
	aliasIndex := make(map[string]int, len(leaves))
	for i, lf := range leaves {
		aliasIndex[lf.alias] = i
	}
	// Classify ON and WHERE conjuncts.
	var conds []joinCondInfo
	classify := func(e query.Expr, mustResolve bool) bool {
		for _, conj := range flattenAnd(e) {
			refs, ok := resolveJoinExprRefs(conj, aliases, schemas)
			if !ok {
				if mustResolve {
					return false
				}
				continue
			}
			ci := joinCondInfo{expr: conj, refs: refs}
			for al := range refs {
				if idx, ok := aliasIndex[al]; ok && idx < 63 {
					ci.mask |= 1 << idx
				}
			}
			if len(refs) == 1 {
				for al := range refs {
					ci.single = aliasIndex[al]
				}
			}
			if be, ok := conj.(*query.BinaryExpr); ok && be.Op == "=" {
				if lref, lok := be.Left.(*query.ColumnRef); lok {
					if rref, rok := be.Right.(*query.ColumnRef); rok {
						ls, rok2 := resolveJoinExprRefs(lref, aliases, schemas)
						rs, lok2 := resolveJoinExprRefs(rref, aliases, schemas)
						if rok2 && lok2 && len(ls) == 1 && len(rs) == 1 {
							var la, ra string
							for a := range ls {
								la = a
							}
							for a := range rs {
								ra = a
							}
							if la != ra {
								ci.isEquiv = true
								ci.leftCol = strings.ToLower(lref.Name)
								ci.rightCol = strings.ToLower(rref.Name)
								ci.leftIdx = aliasIndex[la]
								ci.rightIdx = aliasIndex[ra]
							}
						}
					}
				}
			}
			conds = append(conds, ci)
		}
		return true
	}
	if !classify(sel.Where, false) {
		return nil, nil, false
	}
	if !classify(exprAndAll(onConds), true) {
		return nil, nil, false
	}
	// Single-leaf predicates reduce each leaf's filtered row estimate and
	// determine its driving access cost (covering index, index range, or full
	// scan).
	singleWhere := make([][]query.Expr, len(leaves))
	for i := range leaves {
		selEst := 1.0
		for _, ci := range conds {
			if ci.mask == (1<<i) && ci.mask&(ci.mask-1) == 0 {
				selEst *= exprSelectivityForLeaf(db, leaves[i], ci.expr, params)
				singleWhere[i] = append(singleWhere[i], ci.expr)
			}
		}
		leaves[i].filteredRows = math.Max(1, leaves[i].baseRows*selEst)
		leaves[i].driveCost, leaves[i].indexed, leaves[i].covering = leafDriveCost(db, leaves[i], singleWhere[i], leaves[i].keep, params)
	}
	// Only multi-leaf conjuncts participate in join steps.
	var joinConds []joinCondInfo
	for _, ci := range conds {
		if ci.mask != 0 && ci.mask&(ci.mask-1) != 0 {
			joinConds = append(joinConds, ci)
		}
	}
	stepEval := func(prevMask, addIdx int, prevRows float64) joinStepEval {
		lf := leaves[addIdx]
		addBit := 1 << addIdx
		fullMask := prevMask | addBit
		outRows := prevRows * lf.filteredRows
		cost := 0.0
		method := "nested_loop"
		joinType := "CROSS JOIN"
		connected := false
		condCount := 0
		bestKind := joinIndexNone
		bestCover := false
		bestRank := 99
		equalities := 0
		residual := 0
		for _, ci := range joinConds {
			if ci.mask&addBit == 0 || ci.mask & ^fullMask != 0 {
				continue
			}
			if ci.mask & ^addBit == 0 {
				continue
			}
			condCount++
			connected = true
			joinType = "INNER JOIN"
			if ci.isEquiv {
				li, ri := ci.leftIdx, ci.rightIdx
				if li == addIdx || ri == addIdx {
					addCol := ci.leftCol
					if ri == addIdx {
						addCol = ci.rightCol
					}
					outRows *= eqSelectivityForColumns(leaves, li, ri, ci.leftCol, ci.rightCol, db)
					equalities++
					kind, cover := joinLeafProbeInfo(db, leaves[addIdx], addCol)
					if kind != joinIndexNone {
						rank := int(kind)
						if rank < bestRank || (rank == bestRank && cover && !bestCover) {
							bestRank = rank
							bestKind = kind
							bestCover = cover
						}
					}
				}
			} else {
				residual++
				outRows *= 0.5
			}
		}
		if !connected {
			method = "nested_loop"
			cost = (prevRows*lf.filteredRows + prevRows + lf.filteredRows) * joinCrossRowCost
		} else if bestKind != joinIndexNone && equalities > 0 {
			method = "index_nested_loop"
			overhead, fetch := indexProbeCosts(bestKind, bestCover)
			cost = joinIndexSetupCost + prevRows*overhead + outRows*fetch + outRows*joinOutRowCost
			if bestKind == joinIndexRowid {
				cost += joinRowidSeekBaseCost
			} else {
				cost += joinRangeSeekBaseCost
			}
		} else {
			method = "hash_join"
			// Drive/filter the right leaf, then build a typed-key hash map over
			// its filtered rows and probe it once per left row.
			keys := 1
			if equalities > 1 {
				keys = equalities
			}
			buildRows := lf.filteredRows
			hashCost := lf.driveCost + buildRows*(joinHashBuildRowCost+float64(keys-1)*joinHashKeyExtraCost)
			hashCost += prevRows * joinHashProbeRowCost * float64(keys)
			hashCost += outRows * joinOutRowCost
			cost = hashCost
		}
		cost += prevRows*0.01 + float64(residual)*0.01
		outRows = math.Max(1, outRows)
		_ = joinType
		_ = condCount
		return joinStepEval{cost: cost, outRows: outRows, method: method, joinType: joinType, conditions: condCount, connected: connected}
	}
	n := len(leaves)
	originalOrder := make([]int, n)
	for i := range originalOrder {
		originalOrder[i] = i
	}
	simulate := func(order []int) (float64, float64, []joinPlanStep) {
		mask := 1 << order[0]
		rows := leaves[order[0]].filteredRows
		cost := leaves[order[0]].driveCost
		steps := make([]joinPlanStep, 0, len(order)-1)
		for k := 1; k < len(order); k++ {
			addIdx := order[k]
			ev := stepEval(mask, addIdx, rows)
			steps = append(steps, joinPlanStep{
				Alias: leaves[addIdx].alias, Method: ev.method, JoinType: ev.joinType,
				Conditions: ev.conditions, EstRows: ev.outRows, EstCost: ev.cost,
			})
			cost += ev.cost
			rows = ev.outRows
			mask |= 1 << addIdx
		}
		return cost, rows, steps
	}
	origCost, origRows, origSteps := simulate(originalOrder)
	chosenOrder := originalOrder
	bestCost := origCost
	bestRows := origRows
	bestSteps := origSteps
	strategy := "exhaustive"
	considered := 0
	hintApplied := false
	if len(hints.joinOrder) > 0 {
		order := make([]int, 0, n)
		used := map[int]bool{}
		valid := true
		for _, nm := range hints.joinOrder {
			idx := -1
			for i := range leaves {
				if strings.EqualFold(leaves[i].alias, nm) {
					idx = i
					break
				}
			}
			if idx < 0 || used[idx] {
				valid = false
				break
			}
			used[idx] = true
			order = append(order, idx)
		}
		if valid && len(order) == n {
			c, r, st := simulate(order)
			chosenOrder, bestCost, bestRows, bestSteps = order, c, r, st
			strategy = "hint"
			hintApplied = true
		}
	}
	if !hintApplied {
		if n <= maxExhaustiveJoinTables {
			total := 1 << n
			dpCost := make([]float64, total)
			dpRows := make([]float64, total)
			dpPrev := make([]int, total)
			// Prefer plans that can attach a predicate at each join. Still
			// allow cross products for disconnected graphs and multi-table predicates.
			dpCross := make([]int, total)
			const inf = math.MaxFloat64 / 4
			for m := 1; m < total; m++ {
				dpCost[m] = inf
				dpPrev[m] = -1
			}
			for i := 0; i < n; i++ {
				m := 1 << i
				dpCost[m] = leaves[i].driveCost
				dpRows[m] = leaves[i].filteredRows
				dpPrev[m] = -1
			}
			for m := 1; m < total; m++ {
				if m&(m-1) == 0 {
					continue
				}
				for i := 0; i < n; i++ {
					bit := 1 << i
					if m&bit == 0 {
						continue
					}
					pm := m ^ bit
					if dpCost[pm] >= inf || pm == 0 {
						continue
					}
					considered++
					ev := stepEval(pm, i, dpRows[pm])
					cand := dpCost[pm] + ev.cost
					cross := dpCross[pm]
					if !ev.connected {
						cross++
					}
					if dpPrev[m] < 0 || cross < dpCross[m] || (cross == dpCross[m] && cand < dpCost[m]) {
						dpCross[m] = cross
						dpCost[m] = cand
						dpRows[m] = ev.outRows
						dpPrev[m] = i
					}
				}
			}
			full := total - 1
			if dpCost[full] < inf {
				var rev []int
				m := full
				for m != 0 {
					last := dpPrev[m]
					if last < 0 {
						// Singleton base.
						for i := 0; i < n; i++ {
							if m == 1<<i {
								last = i
							}
						}
					}
					if last < 0 {
						break
					}
					rev = append(rev, last)
					m ^= 1 << last
				}
				if len(rev) == n {
					order := make([]int, n)
					for i := range rev {
						order[i] = rev[n-1-i]
					}
					c, r, st := simulate(order)
					origCross := 0
					for _, step := range origSteps {
						if step.Conditions == 0 {
							origCross++
						}
					}
					if dpCross[full] < origCross || (dpCross[full] == origCross && c < origCost-1e-9) {
						chosenOrder, bestCost, bestRows, bestSteps = order, c, r, st
					}
				}
			}
		} else {
			strategy = "greedy"
			// Greedy connectivity-first fallback for very wide joins.
			remaining := map[int]bool{}
			for i := range leaves {
				remaining[i] = true
			}
			first := 0
			for i := 1; i < n; i++ {
				if leaves[i].baseRows > leaves[first].baseRows {
					first = i
				}
			}
			order := []int{first}
			delete(remaining, first)
			mask := 1 << first
			rows := leaves[first].filteredRows
			for len(order) < n {
				bestI := -1
				bestScore := math.Inf(1)
				for i := range leaves {
					if !remaining[i] {
						continue
					}
					considered++
					ev := stepEval(mask, i, rows)
					score := ev.cost
					if !ev.connected {
						score += 1e12
					}
					if score < bestScore {
						bestScore = score
						bestI = i
					}
				}
				if bestI < 0 {
					break
				}
				round := make([]int, 0, n)
				round = append(round, order...)
				round = append(round, bestI)
				for i := range leaves {
					if remaining[i] && i != bestI {
						round = append(round, i)
					}
				}
				c, r, st := simulate(round)
				if c > origCost+1e-9 {
					break
				}
				order = append(order, bestI)
				delete(remaining, bestI)
				mask |= 1 << bestI
				rows = stepEval(mask&^(1<<bestI), bestI, rows).outRows
				bestCost, bestRows, bestSteps = c, r, st
				chosenOrder = append([]int(nil), order...)
			}
		}
	}
	// Rebuild left-deep join tree in the chosen order.
	reordered := false
	for i := range chosenOrder {
		if chosenOrder[i] != originalOrder[i] {
			reordered = true
			break
		}
	}
	// Attach ON conditions as soon as all their referenced leaves are present.
	chosenNow := map[string]bool{leaves[chosenOrder[0]].alias: true}
	cur := leaves[chosenOrder[0]].te
	used := make([]bool, len(onConds))
	attachFor := func(chosenAliases map[string]bool) ([]query.Expr, int) {
		var attach []query.Expr
		count := 0
		for ci, c := range onConds {
			if used[ci] {
				continue
			}
			refs, ok := resolveJoinExprRefs(c, aliases, schemas)
			if !ok {
				// Single-leaf unqualified refs may resolve now.
				refs, ok = exprJoinRefs(c, aliases)
			}
			if !ok {
				continue
			}
			ready := true
			for r := range refs {
				if !chosenAliases[r] {
					ready = false
					break
				}
			}
			if ready {
				attach = append(attach, c)
				used[ci] = true
				count++
			}
		}
		return attach, count
	}
	for step := 1; step < len(chosenOrder); step++ {
		idx := chosenOrder[step]
		chosenNow[leaves[idx].alias] = true
		attach, _ := attachFor(chosenNow)
		jt := &query.JoinedTable{Left: cur, Right: leaves[idx].te, JoinType: "CROSS JOIN"}
		if step-1 < len(bestSteps) {
			jt.PlanMethod = bestSteps[step-1].Method
		}
		if len(attach) > 0 {
			jt.JoinType = "INNER JOIN"
			var on query.Expr
			for _, e := range attach {
				on = andExpr(on, e)
			}
			jt.On = on
		}
		cur = jt
	}
	if final, ok := cur.(*query.JoinedTable); ok {
		for ci, c := range onConds {
			if !used[ci] {
				final.On = andExpr(final.On, c)
				if final.JoinType == "CROSS JOIN" {
					final.JoinType = "INNER JOIN"
				}
			}
		}
	}
	info := &joinPlanInfo{
		Order:         make([]string, len(chosenOrder)),
		OriginalOrder: make([]string, len(originalOrder)),
		Steps:         bestSteps,
		EstRows:       math.Round(bestRows),
		EstCost:       bestCost,
		Strategy:      strategy,
		Considered:    considered,
		Reordered:     reordered,
	}
	for i, idx := range chosenOrder {
		info.Order[i] = leaves[idx].alias
	}
	for i, idx := range originalOrder {
		info.OriginalOrder[i] = leaves[idx].alias
	}
	// Ensure step JoinType reflects the rebuilt tree (INNER for connected).
	for i := range info.Steps {
		if info.Steps[i].JoinType == "" {
			info.Steps[i].JoinType = "INNER JOIN"
		}
	}
	return cur, info, true
}

func exprAndAll(conds []query.Expr) query.Expr {
	var out query.Expr
	for _, c := range conds {
		out = andExpr(out, c)
	}
	return out
}

func (jp *joinPlanInfo) summary() string {
	if jp == nil {
		return ""
	}
	var b strings.Builder
	b.WriteString("JoinPlan(strategy=")
	b.WriteString(jp.Strategy)
	b.WriteString(", order=")
	b.WriteString(strings.Join(jp.Order, "->"))
	b.WriteString(", estimated_rows=")
	b.WriteString(formatFloatCompact(jp.EstRows))
	b.WriteString(", cost=")
	b.WriteString(formatFloatCompact(jp.EstCost))
	b.WriteString(", considered_plans=")
	b.WriteString(intToString(jp.Considered))
	if jp.Reordered {
		b.WriteString(", reordered=true")
	} else {
		b.WriteString(", reordered=false")
	}
	if len(jp.Steps) > 0 {
		b.WriteString(", steps=[")
		for i, st := range jp.Steps {
			if i > 0 {
				b.WriteString("; ")
			}
			b.WriteString(st.Alias)
			b.WriteString(":")
			b.WriteString(st.Method)
			b.WriteString("/")
			b.WriteString(st.JoinType)
			b.WriteString(" conds=")
			b.WriteString(intToString(st.Conditions))
			b.WriteString(" est_rows=")
			b.WriteString(formatFloatCompact(st.EstRows))
			b.WriteString(" cost=")
			b.WriteString(formatFloatCompact(st.EstCost))
		}
		b.WriteString("]")
	}
	b.WriteString(")")
	return b.String()
}

func (jp *joinPlanInfo) traceMap() map[string]any {
	if jp == nil {
		return nil
	}
	steps := make([]any, len(jp.Steps))
	for i, st := range jp.Steps {
		steps[i] = map[string]any{
			"table":          st.Alias,
			"join_type":      st.JoinType,
			"join_algorithm": st.Method,
			"conditions":     int64(st.Conditions),
			"estimated_rows": st.EstRows,
			"estimated_cost": st.EstCost,
		}
	}
	return map[string]any{
		"strategy":         jp.Strategy,
		"order":            append([]string(nil), jp.Order...),
		"original_order":   append([]string(nil), jp.OriginalOrder...),
		"reordered":        jp.Reordered,
		"considered_plans": int64(jp.Considered),
		"estimated_rows":   jp.EstRows,
		"estimated_cost":   jp.EstCost,
		"steps":            steps,
	}
}

func formatFloatCompact(f float64) string {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return "0"
	}
	if math.Abs(f-math.Round(f)) < 1e-6 && math.Abs(f) < 1e15 {
		return strconv.FormatInt(int64(math.Round(f)), 10)
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

func intToString(n int) string {
	return strconv.Itoa(n)
}

// reorderJoinTree is retained for the relational evaluation path; it delegates
// to the cost-based exhaustive planner using the current WHERE context.
func (ctx *evalCtx) reorderJoinTree(te query.TableExpr) query.TableExpr {
	if ctx == nil || ctx.db == nil {
		return te
	}
	sel := &query.Select{Table: "", From: te, Star: true, Items: []query.SelectItem{{Star: true}}}
	if nf, _, ok := ctx.db.optimizeSelectJoin(sel, ctx.params); ok {
		return nf
	}
	return te
}
