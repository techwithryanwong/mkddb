package mkddb

import (
	"fmt"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

type correlatedKind byte

const (
	corrExists correlatedKind = 'e'
	corrCount  correlatedKind = 'c'
	corrTop1   correlatedKind = 't'
	corrAgg    correlatedKind = 'a'
)

type correlatedSubqueryPlan struct {
	kind       correlatedKind
	innerTable string
	alias      string
	schema     *Schema
	localWhere query.Expr
	corrCols   []*Column
	corrOuter  []query.Expr
	corrColls  []string
	orderBy    []query.OrderItem
	selectExpr query.Expr
	agg        *corrAggPlan
}

type corrTopBest struct {
	orderKeys []any
	val       any
}

// hoistedScalarEntry memoizes a deterministic uncorrelated scalar subquery for
// the lifetime of one statement. Structurally identical AST nodes share the
// entry through hoistedScalarByKey so repeated assignments evaluate once.
type hoistedScalarEntry struct {
	sub  *query.Select
	done bool
	val  any
	err  error
}

type correlatedCache struct {
	plan          *correlatedSubqueryPlan
	ready         bool
	disabled      bool
	exists        map[string]struct{}
	counts        map[string]int64
	top           map[string]corrTopBest
	agg           map[string]any
	aggEmpty      any
	aggEmptyReady bool
	aggPrepared   bool
	aggBuilt      bool
	aggTemplate   []*streamAggState
	localCompiled bool
	localFast     fastPred
	localFastOK   bool
	localVM       *exprVM
}

// evalIndependentSubquery evaluates a subquery that has no outer references
// through the normal planner/fast paths instead of forcing the relational
// materialized path.
func (ctx *evalCtx) evalIndependentSubquery(q *query.Select) (*relation, error) {
	child := &evalCtx{
		db:           ctx.db,
		params:       ctx.params,
		ctes:         cloneCTEMap(ctx.ctes),
		outer:        nil,
		rowIndex:     -1,
		userVars:     ctx.rootUserVars(),
		bindVars:     ctx.bindVars,
		queryNow:     ctx.nowTime(),
		budget:       ctx.budget,
		outerRowHint: -1,
	}
	return child.evalQuerySelect(q)
}

// walkSubqueryExprs visits every subquery node in e without descending into the
// subquery bodies themselves.
func walkSubqueryExprs(e query.Expr, fn func(query.Expr)) {
	if e == nil {
		return
	}
	switch x := e.(type) {
	case *query.ExistsExpr:
		fn(e)
	case *query.SubqueryExpr:
		fn(e)
	case *query.InExpr:
		fn(e)
		walkSubqueryExprs(x.X, fn)
		for _, it := range x.List {
			walkSubqueryExprs(it, fn)
		}
	case *query.UnaryExpr:
		walkSubqueryExprs(x.X, fn)
	case *query.BinaryExpr:
		walkSubqueryExprs(x.Left, fn)
		walkSubqueryExprs(x.Right, fn)
	case *query.BetweenExpr:
		walkSubqueryExprs(x.X, fn)
		walkSubqueryExprs(x.Low, fn)
		walkSubqueryExprs(x.High, fn)
	case *query.IsNullExpr:
		walkSubqueryExprs(x.X, fn)
	case *query.LikeExpr:
		walkSubqueryExprs(x.X, fn)
		walkSubqueryExprs(x.Pattern, fn)
		walkSubqueryExprs(x.Escape, fn)
	case *query.MemberOfExpr:
		walkSubqueryExprs(x.X, fn)
		walkSubqueryExprs(x.Set, fn)
	case *query.CaseExpr:
		walkSubqueryExprs(x.Operand, fn)
		for _, w := range x.Whens {
			walkSubqueryExprs(w.Cond, fn)
			walkSubqueryExprs(w.Value, fn)
		}
		walkSubqueryExprs(x.Else, fn)
	case *query.FuncCall:
		for _, a := range x.Args {
			walkSubqueryExprs(a, fn)
		}
	case *query.CastExpr:
		walkSubqueryExprs(x.X, fn)
	case *query.CollateExpr:
		walkSubqueryExprs(x.X, fn)
	case *query.IntervalExpr:
		walkSubqueryExprs(x.Value, fn)
	case *query.ExtractExpr:
		walkSubqueryExprs(x.X, fn)
	case *query.TrimExpr:
		walkSubqueryExprs(x.Rem, fn)
		walkSubqueryExprs(x.X, fn)
	case *query.PositionExpr:
		walkSubqueryExprs(x.Substr, fn)
		walkSubqueryExprs(x.Str, fn)
	case *query.TupleExpr:
		for _, v := range x.Values {
			walkSubqueryExprs(v, fn)
		}
	case *query.RowExpr:
		for _, v := range x.Values {
			walkSubqueryExprs(v, fn)
		}
	case *query.MatchExpr:
		for _, c := range x.Columns {
			walkSubqueryExprs(c, fn)
		}
		walkSubqueryExprs(x.Against, fn)
	}
}

// exprHasColumnMatching walks e and reports whether any column reference
// satisfies pred. A nested subquery is conservatively treated as a match when
// the caller is checking for absence of inner references.
func exprHasColumnMatching(e query.Expr, pred func(*query.ColumnRef) bool) bool {
	if e == nil {
		return false
	}
	var out bool
	var walk func(query.Expr)
	walk = func(x query.Expr) {
		if x == nil || out {
			return
		}
		switch v := x.(type) {
		case *query.ColumnRef:
			if pred(v) {
				out = true
			}
		case *query.ExistsExpr, *query.SubqueryExpr:
			out = true
		case *query.InExpr:
			if v.Query != nil {
				out = true
				return
			}
			walk(v.X)
			for _, it := range v.List {
				walk(it)
			}
		case *query.UnaryExpr:
			walk(v.X)
		case *query.BinaryExpr:
			walk(v.Left)
			walk(v.Right)
		case *query.BetweenExpr:
			walk(v.X)
			walk(v.Low)
			walk(v.High)
		case *query.IsNullExpr:
			walk(v.X)
		case *query.LikeExpr:
			walk(v.X)
			walk(v.Pattern)
			walk(v.Escape)
		case *query.CaseExpr:
			walk(v.Operand)
			for _, w := range v.Whens {
				walk(w.Cond)
				walk(w.Value)
			}
			walk(v.Else)
		case *query.FuncCall:
			for _, a := range v.Args {
				walk(a)
			}
		case *query.CastExpr:
			walk(v.X)
		case *query.CollateExpr:
			walk(v.X)
		case *query.IntervalExpr:
			walk(v.Value)
		case *query.ExtractExpr:
			walk(v.X)
		case *query.TrimExpr:
			walk(v.Rem)
			walk(v.X)
		case *query.PositionExpr:
			walk(v.Substr)
			walk(v.Str)
		case *query.TupleExpr:
			for _, it := range v.Values {
				walk(it)
			}
		case *query.RowExpr:
			for _, it := range v.Values {
				walk(it)
			}
		case *query.MemberOfExpr:
			walk(v.X)
			walk(v.Set)
		}
	}
	walk(e)
	return out
}

func exprHasAnyColumn(e query.Expr) bool {
	return exprHasColumnMatching(e, func(*query.ColumnRef) bool { return true })
}

func (ctx *evalCtx) analyzeCorrelatedSubquery(sub *query.Select, kind correlatedKind) (*correlatedSubqueryPlan, bool) {
	if ctx == nil || ctx.db == nil || sub == nil {
		return nil, false
	}
	if sub.With != nil || len(sub.Unions) > 0 || len(sub.Window) > 0 || len(sub.GroupBy) > 0 ||
		sub.Having != nil || sub.Into != nil {
		return nil, false
	}
	tn, ok := sub.From.(*query.TableName)
	if !ok || len(tn.Partitions) > 0 || len(tn.Hints) > 0 || len(tn.ColumnAliases) > 0 {
		return nil, false
	}
	tableName := strings.ToLower(cleanTableToken(tn.Name))
	if _, isCTE := ctx.ctes[tableName]; isCTE {
		return nil, false
	}
	if ctx.db.views != nil {
		if _, isView := ctx.db.views[tableName]; isView {
			return nil, false
		}
	}
	tbl := ctx.db.tableOrNil(tableName)
	if tbl == nil || tbl.Schema == nil {
		return nil, false
	}
	schema := tbl.Schema
	alias := tableName
	if tn.HasAlias && tn.Alias != "" {
		alias = strings.ToLower(strings.Trim(tn.Alias, "`"))
	}
	innerOK := func(ref *query.ColumnRef) bool {
		if ref == nil {
			return false
		}
		if len(ref.Qualifiers) > 0 {
			q := strings.ToLower(strings.Trim(ref.Qualifiers[len(ref.Qualifiers)-1], "`"))
			return q == alias || q == tableName
		}
		return schemaHasColumnCI(schema, ref.Name)
	}
	// Output/order expressions must be inner-only.
	for _, it := range sub.Items {
		if it.Star {
			continue
		}
		if exprRefsOuterColumn(it.Expr, innerOK) {
			return nil, false
		}
	}
	for _, o := range sub.OrderBy {
		e := o.Expr
		if e == nil {
			e = &query.ColumnRef{Name: o.Column}
		}
		if exprRefsOuterColumn(e, innerOK) {
			return nil, false
		}
	}

	var locals []query.Expr
	var corrCols []*Column
	var corrOuter []query.Expr
	for _, conj := range splitAndConjuncts(sub.Where) {
		if !exprRefsOuterColumn(conj, innerOK) {
			locals = append(locals, conj)
			continue
		}
		be, ok := conj.(*query.BinaryExpr)
		if !ok || be.Op != "=" {
			return nil, false
		}
		var innerRef *query.ColumnRef
		var outerExpr query.Expr
		if r, ok := be.Left.(*query.ColumnRef); ok && innerOK(r) &&
			!exprHasColumnMatching(be.Right, innerOK) && !exprContainsSubquery(be.Right) {
			innerRef, outerExpr = r, be.Right
		} else if r, ok := be.Right.(*query.ColumnRef); ok && innerOK(r) &&
			!exprHasColumnMatching(be.Left, innerOK) && !exprContainsSubquery(be.Left) {
			innerRef, outerExpr = r, be.Left
		} else {
			return nil, false
		}
		if !exprHasAnyColumn(outerExpr) || exprHasAggregate(outerExpr) {
			return nil, false
		}
		cn := strings.ToLower(strings.Trim(innerRef.Name, "`"))
		col := schema.ColumnByName(cn)
		if col == nil {
			return nil, false
		}
		corrCols = append(corrCols, col)
		corrOuter = append(corrOuter, outerExpr)
	}
	if len(corrCols) == 0 {
		return nil, false
	}

	var localWhere query.Expr
	for _, l := range locals {
		localWhere = andExpr(localWhere, l)
	}
	colls := make([]string, len(corrCols))
	for i, c := range corrCols {
		rc := relColumnFromSchemaCol(*c, alias, schema.Name)
		colls[i] = rc.Collation
	}

	plan := &correlatedSubqueryPlan{
		kind:       kind,
		innerTable: schema.Name,
		alias:      alias,
		schema:     schema,
		localWhere: localWhere,
		corrCols:   corrCols,
		corrOuter:  corrOuter,
		corrColls:  colls,
	}

	switch kind {
	case corrExists:
		if sub.Limit != nil || sub.Offset != nil || sub.LimitExpr != nil || sub.OffsetExpr != nil || len(sub.OrderBy) > 0 {
			return nil, false
		}
	case corrCount:
		var fc *query.FuncCall
		if len(sub.Items) == 1 {
			fc, _ = sub.Items[0].Expr.(*query.FuncCall)
		}
		if fc == nil || strings.ToUpper(fc.Name) != "COUNT" || fc.Over != nil || fc.Distinct || !fc.Star {
			return nil, false
		}
		if sub.Limit != nil || sub.Offset != nil || sub.LimitExpr != nil || sub.OffsetExpr != nil || len(sub.OrderBy) > 0 {
			return nil, false
		}
	case corrTop1:
		if len(sub.Items) != 1 || sub.Items[0].Star || sub.Items[0].Expr == nil {
			return nil, false
		}
		if exprHasAggregate(sub.Items[0].Expr) {
			return nil, false
		}
		if sub.Limit == nil || *sub.Limit != 1 {
			return nil, false
		}
		if sub.Offset != nil && *sub.Offset != 0 {
			return nil, false
		}
		if sub.OffsetExpr != nil {
			return nil, false
		}
		if len(sub.OrderBy) == 0 {
			return nil, false
		}
		plan.selectExpr = sub.Items[0].Expr
		for _, o := range sub.OrderBy {
			e := o.Expr
			if e == nil {
				e = &query.ColumnRef{Name: o.Column}
			}
			ci := o
			ci.Expr = e
			plan.orderBy = append(plan.orderBy, ci)
		}
	}
	return plan, true
}

func canonicalSubqueryIdent(s string) string {
	return strings.ToLower(strings.TrimSpace(strings.Trim(s, "`")))
}

func canonicalSubqueryIdents(parts []string) string {
	if len(parts) == 0 {
		return ""
	}
	out := make([]string, len(parts))
	for i, p := range parts {
		out[i] = canonicalSubqueryIdent(p)
	}
	return strings.Join(out, ".")
}

func writeCanonToken(b *strings.Builder, tag, val string) {
	b.WriteString(tag)
	b.WriteByte('(')
	b.WriteString(strconv.Itoa(len(val)))
	b.WriteByte(':')
	b.WriteString(val)
	b.WriteByte(')')
}

func writeCanonOrderItems(b *strings.Builder, items []query.OrderItem) bool {
	b.WriteByte('[')
	for _, o := range items {
		b.WriteByte('{')
		e := o.Expr
		if e == nil && o.Column != "" {
			e = &query.ColumnRef{Name: o.Column}
		}
		if !writeCanonExprKey(b, e) {
			return false
		}
		if o.Desc {
			b.WriteString("d1")
		} else {
			b.WriteString("d0")
		}
		b.WriteByte('}')
	}
	b.WriteByte(']')
	return true
}

func writeCanonExprKey(b *strings.Builder, e query.Expr) bool {
	if e == nil {
		b.WriteString("nil;")
		return true
	}
	switch x := e.(type) {
	case *query.Literal:
		writeCanonToken(b, "lit", literalSQL(x.Value))
	case *query.Placeholder:
		writeCanonToken(b, "ph", strconv.Itoa(x.Index))
	case *query.ColumnRef:
		writeCanonToken(b, "col", canonicalSubqueryIdents(append(append([]string(nil), x.Qualifiers...), x.Name)))
	case *query.UnaryExpr:
		writeCanonToken(b, "un", strings.ToUpper(strings.TrimSpace(x.Op)))
		if !writeCanonExprKey(b, x.X) {
			return false
		}
	case *query.BinaryExpr:
		writeCanonToken(b, "bin", strings.ToUpper(strings.TrimSpace(x.Op)))
		if !writeCanonExprKey(b, x.Left) || !writeCanonExprKey(b, x.Right) {
			return false
		}
	case *query.BetweenExpr:
		if x.Not {
			b.WriteString("nb")
		} else {
			b.WriteString("b")
		}
		if !writeCanonExprKey(b, x.X) || !writeCanonExprKey(b, x.Low) || !writeCanonExprKey(b, x.High) {
			return false
		}
	case *query.InExpr:
		if x.Query != nil {
			return false
		}
		if x.Not {
			b.WriteString("nin")
		} else {
			b.WriteString("in")
		}
		if !writeCanonExprKey(b, x.X) {
			return false
		}
		b.WriteByte('[')
		for _, it := range x.List {
			if !writeCanonExprKey(b, it) {
				return false
			}
			b.WriteByte(',')
		}
		b.WriteByte(']')
	case *query.IsNullExpr:
		writeCanonToken(b, "isn", strings.ToUpper(strings.TrimSpace(x.What)))
		if x.Not {
			b.WriteString("n")
		} else {
			b.WriteString("y")
		}
		if !writeCanonExprKey(b, x.X) {
			return false
		}
	case *query.LikeExpr:
		writeCanonToken(b, "like", strings.ToUpper(strings.TrimSpace(x.Op)))
		if x.Not {
			b.WriteString("n")
		} else {
			b.WriteString("y")
		}
		if !writeCanonExprKey(b, x.X) || !writeCanonExprKey(b, x.Pattern) || !writeCanonExprKey(b, x.Escape) {
			return false
		}
	case *query.MemberOfExpr:
		if x.Not {
			b.WriteString("nmo")
		} else {
			b.WriteString("mo")
		}
		if !writeCanonExprKey(b, x.X) || !writeCanonExprKey(b, x.Set) {
			return false
		}
	case *query.CaseExpr:
		b.WriteString("case")
		if !writeCanonExprKey(b, x.Operand) {
			return false
		}
		for _, w := range x.Whens {
			b.WriteString("w")
			if !writeCanonExprKey(b, w.Cond) || !writeCanonExprKey(b, w.Value) {
				return false
			}
		}
		b.WriteString("e")
		if !writeCanonExprKey(b, x.Else) {
			return false
		}
	case *query.FuncCall:
		if x.Over != nil {
			return false
		}
		writeCanonToken(b, "fn", strings.ToUpper(strings.TrimSpace(x.Name)))
		writeCanonToken(b, "fq", canonicalSubqueryIdents(x.Qualifiers))
		if x.Distinct {
			b.WriteString("D1")
		} else {
			b.WriteString("D0")
		}
		if x.Star {
			b.WriteString("S1")
		} else {
			b.WriteString("S0")
		}
		b.WriteByte('(')
		for _, a := range x.Args {
			if !writeCanonExprKey(b, a) {
				return false
			}
			b.WriteByte(',')
		}
		b.WriteByte(')')
		if len(x.OrderBy) > 0 && !writeCanonOrderItems(b, x.OrderBy) {
			return false
		}
		writeCanonToken(b, "sep", x.Separator)
		if x.Limit != nil {
			b.WriteString("L")
			if !writeCanonExprKey(b, x.Limit) {
				return false
			}
		} else {
			b.WriteString("L0")
		}
		writeCanonToken(b, "nt", strings.ToUpper(strings.TrimSpace(x.NullTreatment)))
		writeCanonToken(b, "fp", strings.ToUpper(strings.TrimSpace(x.FromPosition)))
		writeCanonToken(b, "uc", strings.ToUpper(strings.TrimSpace(x.UsingCharset)))
		writeCanonToken(b, "wa", strings.ToUpper(strings.TrimSpace(x.WeightAs)))
		writeCanonToken(b, "wl", strconv.Itoa(x.WeightLen))
	case *query.CastExpr:
		if x.Convert {
			b.WriteString("C1")
		} else {
			b.WriteString("C0")
		}
		if !writeCanonExprKey(b, x.X) {
			return false
		}
		writeCanonToken(b, "cs", strings.ToLower(strings.TrimSpace(x.Charset)))
		if x.Type != nil {
			writeCanonToken(b, "tn", strings.ToUpper(strings.TrimSpace(x.Type.Name)))
			if x.Type.HasArgs {
				b.WriteByte('A')
			} else {
				b.WriteByte('a')
			}
			for _, a := range x.Type.Args {
				writeCanonToken(b, "ta", strconv.Itoa(a))
			}
			for _, s := range x.Type.StrArgs {
				writeCanonToken(b, "ts", s)
			}
		} else {
			b.WriteString("tnil")
		}
	case *query.IntervalExpr:
		writeCanonToken(b, "iv", strings.ToUpper(strings.TrimSpace(x.Unit)))
		if !writeCanonExprKey(b, x.Value) {
			return false
		}
	case *query.CollateExpr:
		writeCanonToken(b, "co", strings.ToLower(strings.TrimSpace(x.Collation)))
		if !writeCanonExprKey(b, x.X) {
			return false
		}
	case *query.ExtractExpr:
		writeCanonToken(b, "ex", strings.ToUpper(strings.TrimSpace(x.Unit)))
		if !writeCanonExprKey(b, x.X) {
			return false
		}
	case *query.TrimExpr:
		writeCanonToken(b, "tm", strings.ToUpper(strings.TrimSpace(x.Mode)))
		if x.HasRem {
			b.WriteString("r1")
		} else {
			b.WriteString("r0")
		}
		if !writeCanonExprKey(b, x.Rem) || !writeCanonExprKey(b, x.X) {
			return false
		}
	case *query.PositionExpr:
		b.WriteString("pos")
		if !writeCanonExprKey(b, x.Substr) || !writeCanonExprKey(b, x.Str) {
			return false
		}
	case *query.TupleExpr:
		b.WriteString("tup(")
		for _, v := range x.Values {
			if !writeCanonExprKey(b, v) {
				return false
			}
			b.WriteByte(',')
		}
		b.WriteByte(')')
	case *query.RowExpr:
		b.WriteString("row(")
		for _, v := range x.Values {
			if !writeCanonExprKey(b, v) {
				return false
			}
			b.WriteByte(',')
		}
		b.WriteByte(')')
	case *query.MatchExpr:
		b.WriteString("match(")
		for _, c := range x.Columns {
			if !writeCanonExprKey(b, c) {
				return false
			}
			b.WriteByte(',')
		}
		if !writeCanonExprKey(b, x.Against) {
			return false
		}
		writeCanonToken(b, "mod", strings.ToUpper(strings.TrimSpace(x.Modifier)))
		b.WriteByte(')')
	default:
		return false
	}
	return true
}

func writeCanonTableExprKey(b *strings.Builder, te query.TableExpr) bool {
	if te == nil {
		b.WriteString("nilte;")
		return true
	}
	switch x := te.(type) {
	case *query.TableName:
		if len(x.ColumnAliases) > 0 || len(x.Partitions) > 0 || x.IndexHints || x.VindexHints || len(x.Hints) > 0 {
			return false
		}
		b.WriteString("tbl")
		writeCanonToken(b, "q", canonicalSubqueryIdents(x.Qualifiers))
		writeCanonToken(b, "n", canonicalSubqueryIdent(x.Name))
		if x.HasAlias {
			b.WriteString("ha")
			writeCanonToken(b, "a", canonicalSubqueryIdent(x.Alias))
		} else {
			b.WriteString("na")
		}
	case *query.JoinedTable:
		b.WriteString("join")
		writeCanonToken(b, "jt", strings.ToUpper(strings.TrimSpace(x.JoinType)))
		if x.Natural {
			b.WriteString("nat")
		} else {
			b.WriteString("non")
		}
		if !writeCanonTableExprKey(b, x.Left) || !writeCanonTableExprKey(b, x.Right) {
			return false
		}
		if !writeCanonExprKey(b, x.On) {
			return false
		}
		b.WriteString("using(")
		for _, u := range x.Using {
			writeCanonToken(b, "u", canonicalSubqueryIdent(u))
		}
		b.WriteByte(')')
	case *query.DerivedTable:
		if x.Lateral || x.Query == nil {
			return false
		}
		b.WriteString("drv")
		if x.HasAlias {
			b.WriteString("ha")
			writeCanonToken(b, "a", canonicalSubqueryIdent(x.Alias))
		} else {
			b.WriteString("na")
		}
		for _, c := range x.ColumnAliases {
			writeCanonToken(b, "ca", canonicalSubqueryIdent(c))
		}
		if !writeCanonSelectKey(b, x.Query) {
			return false
		}
	default:
		return false
	}
	return true
}

func writeCanonSelectKey(b *strings.Builder, sel *query.Select) bool {
	if sel == nil {
		return false
	}
	if sel.With != nil || len(sel.Unions) > 0 || len(sel.Window) > 0 || sel.Into != nil ||
		len(sel.Values) > 0 || len(sel.Hints) > 0 {
		return false
	}
	b.WriteString("sel{")
	writeCanonToken(b, "tbl", canonicalSubqueryIdent(sel.Table))
	writeCanonToken(b, "uns", sel.Unsupported)
	if sel.Star {
		b.WriteString("S1")
	} else {
		b.WriteString("S0")
	}
	if sel.CountStar {
		b.WriteString("C1")
	} else {
		b.WriteString("C0")
	}
	if sel.NoFrom {
		b.WriteString("NF1")
	} else {
		b.WriteString("NF0")
	}
	if sel.WithRollup {
		b.WriteString("WR1")
	} else {
		b.WriteString("WR0")
	}
	writeCanonToken(b, "lock", sel.Lock)
	for _, c := range sel.Columns {
		writeCanonToken(b, "c", canonicalSubqueryIdent(c))
	}
	for _, m := range sel.Modifiers {
		writeCanonToken(b, "m", strings.ToUpper(strings.TrimSpace(m)))
	}
	for _, it := range sel.Items {
		b.WriteByte('<')
		if it.Star {
			b.WriteString("star")
			writeCanonToken(b, "sq", canonicalSubqueryIdents(it.Qualifiers))
		} else {
			if !writeCanonExprKey(b, it.Expr) {
				return false
			}
		}
		if it.HasAlias {
			b.WriteString("ha")
			writeCanonToken(b, "al", canonicalSubqueryIdent(it.Alias))
		} else {
			b.WriteString("na")
		}
		b.WriteByte('>')
	}
	if !writeCanonTableExprKey(b, sel.From) {
		return false
	}
	if !writeCanonExprKey(b, sel.Where) {
		return false
	}
	if len(sel.GroupBy) > 0 && !writeCanonOrderItems(b, sel.GroupBy) {
		return false
	}
	if !writeCanonExprKey(b, sel.Having) {
		return false
	}
	if len(sel.OrderBy) > 0 && !writeCanonOrderItems(b, sel.OrderBy) {
		return false
	}
	if sel.Limit != nil {
		b.WriteString("lim")
		writeCanonToken(b, "l", strconv.FormatInt(*sel.Limit, 10))
	} else {
		b.WriteString("lim0")
	}
	if sel.Offset != nil {
		b.WriteString("off")
		writeCanonToken(b, "o", strconv.FormatInt(*sel.Offset, 10))
	} else {
		b.WriteString("off0")
	}
	if !writeCanonExprKey(b, sel.LimitExpr) {
		return false
	}
	if !writeCanonExprKey(b, sel.OffsetExpr) {
		return false
	}
	b.WriteByte('}')
	return true
}

func canonicalScalarSubqueryKey(sel *query.Select) (string, bool) {
	var b strings.Builder
	if !writeCanonSelectKey(&b, sel) {
		return "", false
	}
	return b.String(), true
}

func hoistExprHasVolatile(e query.Expr) bool {
	return exprHasVolatile(e)
}

func hoistSelectHasVolatile(sel *query.Select) bool {
	if sel == nil {
		return true
	}
	for _, it := range sel.Items {
		if !it.Star && hoistExprHasVolatile(it.Expr) {
			return true
		}
	}
	if hoistExprHasVolatile(sel.Where) || hoistExprHasVolatile(sel.Having) ||
		hoistExprHasVolatile(sel.LimitExpr) || hoistExprHasVolatile(sel.OffsetExpr) {
		return true
	}
	for _, o := range sel.OrderBy {
		if o.Expr != nil && hoistExprHasVolatile(o.Expr) {
			return true
		}
	}
	for _, g := range sel.GroupBy {
		if g.Expr != nil && hoistExprHasVolatile(g.Expr) {
			return true
		}
	}
	var fromVol func(te query.TableExpr) bool
	fromVol = func(te query.TableExpr) bool {
		switch x := te.(type) {
		case *query.JoinedTable:
			if hoistExprHasVolatile(x.On) {
				return true
			}
			return fromVol(x.Left) || fromVol(x.Right)
		case *query.DerivedTable:
			return x.Query == nil || hoistSelectHasVolatile(x.Query)
		case *query.TableFunction:
			return true
		}
		return false
	}
	return fromVol(sel.From)
}

func (ctx *evalCtx) scalarSubqueryHoistable(sub *query.Select) bool {
	if ctx == nil || ctx.db == nil || sub == nil {
		return false
	}
	if sub.With != nil || len(sub.Window) > 0 || len(sub.Unions) > 0 {
		return false
	}
	if !ctx.semiJoinSelectUncorrelated(sub) {
		return false
	}
	if hoistSelectHasVolatile(sub) {
		return false
	}
	tables := map[string]bool{}
	if !ctx.db.collectTablesInSelect(sub, map[string]bool{}, tables) {
		return false
	}
	for t := range tables {
		if ctx.mutationTables != nil && ctx.mutationTables[strings.ToLower(t)] {
			return false
		}
	}
	return true
}

func (ctx *evalCtx) prepareHoistedScalarCaches(roots []query.Expr) {
	if ctx == nil || ctx.db == nil {
		return
	}
	if ctx.hoistedScalar == nil {
		ctx.hoistedScalar = map[*query.SubqueryExpr]*hoistedScalarEntry{}
	}
	if ctx.hoistedScalarByKey == nil {
		ctx.hoistedScalarByKey = map[string]*hoistedScalarEntry{}
	}
	for _, root := range roots {
		walkSubqueryExprs(root, func(e query.Expr) {
			x, ok := e.(*query.SubqueryExpr)
			if !ok || x == nil || x.Query == nil {
				return
			}
			if _, exists := ctx.hoistedScalar[x]; exists {
				return
			}
			if !ctx.scalarSubqueryHoistable(x.Query) {
				return
			}
			key, haveKey := canonicalScalarSubqueryKey(x.Query)
			if haveKey {
				if ent := ctx.hoistedScalarByKey[key]; ent != nil {
					ctx.hoistedScalar[x] = ent
					return
				}
			}
			ent := &hoistedScalarEntry{sub: x.Query}
			if haveKey {
				ctx.hoistedScalarByKey[key] = ent
			}
			ctx.hoistedScalar[x] = ent
		})
	}
}

func (ctx *evalCtx) hoistedScalarResult(x *query.SubqueryExpr, ent *hoistedScalarEntry) (bool, any, error) {
	if ent == nil {
		return false, nil, nil
	}
	if ent.done {
		return true, ent.val, ent.err
	}
	ent.done = true
	ctx.noteSubqueryCacheBuild()
	rel, err := ctx.evalIndependentSubquery(ent.sub)
	if err != nil {
		ent.err = err
		return true, nil, err
	}
	if len(rel.cols) == 0 || len(rel.rows) == 0 {
		ent.val = nil
		return true, nil, nil
	}
	if len(rel.rows) > 1 {
		ent.err = fmt.Errorf("subquery returns more than 1 row")
		return true, nil, ent.err
	}
	if len(rel.rows[0]) > 1 {
		ent.err = fmt.Errorf("operand should contain 1 column")
		return true, nil, ent.err
	}
	ent.val = rel.rows[0][0]
	return true, ent.val, nil
}

func (ctx *evalCtx) prepareSubqueryCaches(roots []query.Expr, hints optimizerHintSet) {
	if ctx == nil {
		return
	}
	ctx.prepareHoistedScalarCaches(roots)
	if hints.noSemiJoin {
		if ctx.db != nil && ctx.traceEligible {
			ctx.db.recordOptimizerTraceSemiJoin(0, true)
		}
		return
	}
	if ctx.semiJoinCaches == nil {
		ctx.semiJoinCaches = map[query.Expr]*semiJoinCache{}
	}
	if ctx.correlatedCaches == nil {
		ctx.correlatedCaches = map[query.Expr]*correlatedCache{}
	}
	count := 0
	for _, root := range roots {
		walkSubqueryExprs(root, func(e query.Expr) {
			switch x := e.(type) {
			case *query.InExpr:
				if x.Query == nil || len(x.Query.Items) != 1 {
					return
				}
				if _, ok := x.X.(*query.TupleExpr); ok {
					return
				}
				if _, ok := x.X.(*query.RowExpr); ok {
					return
				}
				if !ctx.semiJoinSubqueryUncorrelated(x.Query) {
					return
				}
				if _, exists := ctx.semiJoinCaches[x]; !exists {
					ctx.semiJoinCaches[x] = &semiJoinCache{kind: 'i', sub: x.Query, outer: x.X}
				}
				count++
			case *query.ExistsExpr:
				if ctx.semiJoinSubqueryUncorrelated(x.Query) {
					if _, exists := ctx.semiJoinCaches[x]; !exists {
						ctx.semiJoinCaches[x] = &semiJoinCache{kind: 'e', sub: x.Query}
					}
					count++
					return
				}
				if _, exists := ctx.correlatedCaches[x]; exists {
					return
				}
				if plan, ok := ctx.analyzeCorrelatedSubquery(x.Query, corrExists); ok {
					ctx.correlatedCaches[x] = &correlatedCache{plan: plan}
				}
			case *query.SubqueryExpr:
				if _, exists := ctx.correlatedCaches[x]; exists {
					return
				}
				if plan, ok := ctx.analyzeCorrelatedSubquery(x.Query, corrTop1); ok {
					ctx.correlatedCaches[x] = &correlatedCache{plan: plan}
					return
				}
				if plan, ok := ctx.analyzeCorrelatedSubquery(x.Query, corrCount); ok {
					ctx.correlatedCaches[x] = &correlatedCache{plan: plan}
					return
				}
				if plan, reason, ok := ctx.analyzeCorrelatedAggregate(x.Query); ok {
					ctx.correlatedCaches[x] = &correlatedCache{plan: plan}
				} else if reason != "" && selHasAggregate(x.Query) && ctx.db != nil && ctx.traceEligible {
					ctx.db.recordOptimizerTraceDependentAggFallback(reason)
				}
			}
		})
	}
	if ctx.db != nil && ctx.traceEligible {
		ctx.db.recordOptimizerTraceSemiJoin(count, false)
	}
}

func (ctx *evalCtx) evalLocalPredicate(raw []byte, s *Schema, fastOK bool, fastWhere fastPred, whereVM *exprVM, localWhere query.Expr) (bool, error) {
	if localWhere == nil {
		return true, nil
	}
	if fastOK {
		v, err := fastWhere(raw)
		if err != nil {
			return false, err
		}
		return v == 1, nil
	}
	if whereVM != nil {
		v, err := whereVM.Eval(raw)
		if err != nil {
			return false, err
		}
		t, known, err := truthiness(v)
		if err != nil {
			return false, err
		}
		return known && t, nil
	}
	v, err := evalRowExpr(localWhere, s, raw, ctx.params)
	if err != nil {
		return false, err
	}
	return truthyValue(v)
}

func (ctx *evalCtx) buildCorrelatedCache(cache *correlatedCache) error {
	if cache.ready {
		return nil
	}
	if cache.disabled || cache.plan == nil {
		cache.ready = true
		return nil
	}
	ctx.noteSubqueryCacheBuild()
	p := cache.plan
	fake := &query.Select{Table: p.innerTable, Star: true, Where: p.localWhere}
	pl, err := ctx.db.planSelectParams(fake, ctx.params)
	if err != nil {
		return err
	}
	var fastOK bool
	var fastWhere fastPred
	var whereVM *exprVM
	if p.localWhere != nil {
		if fw, ok, ferr := compileFastPredicate(p.localWhere, p.schema, ctx.params); ferr != nil {
			return ferr
		} else if ok {
			fastWhere, fastOK = fw, true
		} else if vm, vok := compileExprVM(p.localWhere, p.schema, ctx.params); vok {
			whereVM = vm
		}
	}
	corrIdx := make([]int, len(p.corrCols))
	for i, col := range p.corrCols {
		corrIdx[i] = p.schema.ColumnIndex(col.Name)
		if corrIdx[i] < 0 {
			cache.disabled = true
			cache.ready = true
			return nil
		}
	}
	switch p.kind {
	case corrExists:
		cache.exists = map[string]struct{}{}
	case corrCount:
		cache.counts = map[string]int64{}
	case corrTop1:
		cache.top = map[string]corrTopBest{}
	}
	scanErr := ctx.db.scanPlanRows(pl, ctx.params, func(slot uint64, raw []byte) error {
		ok, err := ctx.evalLocalPredicate(raw, p.schema, fastOK, fastWhere, whereVM, p.localWhere)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		vals := make([]any, len(corrIdx))
		for i, ci := range corrIdx {
			v, err := DecodeColumn(p.schema, ci, raw)
			if err != nil {
				return err
			}
			if v == nil {
				return nil
			}
			vals[i] = v
		}
		key := valuesEqualKeyCollated(vals, p.corrColls)
		switch p.kind {
		case corrExists:
			cache.exists[key] = struct{}{}
		case corrCount:
			cache.counts[key]++
		case corrTop1:
			keys := make([]any, len(p.orderBy))
			for i, o := range p.orderBy {
				e := o.Expr
				if e == nil {
					e = &query.ColumnRef{Name: o.Column}
				}
				kv, err := evalRowExpr(e, p.schema, raw, ctx.params)
				if err != nil {
					return err
				}
				keys[i] = kv
			}
			val, err := evalRowExpr(p.selectExpr, p.schema, raw, ctx.params)
			if err != nil {
				return err
			}
			prev, found := cache.top[key]
			if !found || corrOrderKeyLess(keys, prev.orderKeys, p.orderBy) {
				cache.top[key] = corrTopBest{orderKeys: keys, val: val}
			}
		}
		return nil
	})
	if scanErr != nil {
		return scanErr
	}
	cache.ready = true
	return nil
}

func corrOrderKeyLess(a, b []any, orderBy []query.OrderItem) bool {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		desc := i < len(orderBy) && orderBy[i].Desc
		ai, bi := a[i], b[i]
		if ai == nil || bi == nil {
			if ai == nil && bi == nil {
				continue
			}
			if ai == nil {
				return !desc
			}
			return desc
		}
		cmp, hasNull, err := compareSQL(ai, bi)
		if err != nil || hasNull {
			continue
		}
		if cmp == 0 {
			continue
		}
		if desc {
			return cmp > 0
		}
		return cmp < 0
	}
	return false
}

func (ctx *evalCtx) outerCorrelationKey(cache *correlatedCache) (string, bool, error) {
	p := cache.plan
	vals := make([]any, len(p.corrOuter))
	for i, e := range p.corrOuter {
		v, err := evalE(ctx, e)
		if err != nil {
			return "", false, err
		}
		if v == nil {
			return "", true, nil
		}
		v = coerceIndexKeyForColumn(p.corrCols[i], v)
		vals[i] = v
	}
	return valuesEqualKeyCollated(vals, p.corrColls), false, nil
}

func (ctx *evalCtx) correlatedExistsResult(x *query.ExistsExpr) (bool, any, error) {
	if ctx == nil || ctx.correlatedCaches == nil {
		return false, nil, nil
	}
	c := ctx.correlatedCaches[x]
	if c == nil {
		return false, nil, nil
	}
	if c.disabled {
		return false, nil, nil
	}
	key, isNull, err := ctx.outerCorrelationKey(c)
	if err != nil {
		return true, nil, err
	}
	if isNull {
		return true, false, nil
	}
	if err := ctx.buildCorrelatedCache(c); err != nil {
		return true, nil, err
	}
	if c.disabled {
		return false, nil, nil
	}
	_, ok := c.exists[key]
	return true, ok, nil
}

func (ctx *evalCtx) correlatedScalarResult(x *query.SubqueryExpr) (bool, any, error) {
	if ctx == nil {
		return false, nil, nil
	}
	if ctx.hoistedScalar != nil {
		if ent := ctx.hoistedScalar[x]; ent != nil {
			return ctx.hoistedScalarResult(x, ent)
		}
	}
	if ctx.correlatedCaches == nil {
		return false, nil, nil
	}
	c := ctx.correlatedCaches[x]
	if c == nil {
		return false, nil, nil
	}
	if c.disabled {
		return false, nil, nil
	}
	if c.plan.kind == corrAgg {
		return ctx.correlatedAggScalarResult(c)
	}
	key, isNull, err := ctx.outerCorrelationKey(c)
	if err != nil {
		return true, nil, err
	}
	if c.plan.kind == corrTop1 && ctx.outerRowHint >= 0 && ctx.outerRowHint <= 64 && !isNull {
		if v, handled, perr := ctx.correlatedTop1Pushdown(c, key); handled {
			return true, v, perr
		} else if perr != nil {
			return true, nil, perr
		}
	}
	if c.plan.kind == corrCount && ctx.outerRowHint >= 0 && ctx.outerRowHint <= 64 && !isNull {
		if v, handled, perr := ctx.correlatedCountPushdown(c); handled {
			return true, v, perr
		} else if perr != nil {
			return true, nil, perr
		}
	}
	if isNull {
		if c.plan.kind == corrCount {
			return true, int64(0), nil
		}
		return true, nil, nil
	}
	if err := ctx.buildCorrelatedCache(c); err != nil {
		return true, nil, err
	}
	if c.disabled {
		return false, nil, nil
	}
	switch c.plan.kind {
	case corrCount:
		return true, c.counts[key], nil
	case corrTop1:
		if best, ok := c.top[key]; ok {
			return true, best.val, nil
		}
		return true, nil, nil
	}
	return false, nil, nil
}

// correlatedTop1Pushdown evaluates a correlated ORDER BY ... LIMIT 1 scalar
// subquery for the current outer row by substituting the outer values as
// literals and using the normal planner/index path.
func (ctx *evalCtx) correlatedTop1Pushdown(c *correlatedCache, _ string) (any, bool, error) {
	p := c.plan
	vals := make([]any, len(p.corrOuter))
	for i, e := range p.corrOuter {
		v, err := evalE(ctx, e)
		if err != nil {
			return nil, true, err
		}
		if v == nil {
			return nil, true, nil
		}
		vals[i] = coerceIndexKeyForColumn(p.corrCols[i], v)
	}
	where := p.localWhere
	for i, col := range p.corrCols {
		eq := &query.BinaryExpr{
			Op:    "=",
			Left:  &query.ColumnRef{Name: col.Name},
			Right: &query.Literal{Value: vals[i]},
		}
		where = andExpr(where, eq)
	}
	pl, err := ctx.db.planSelectParams(&query.Select{Table: p.innerTable, Star: true, Where: where}, ctx.params)
	if err != nil || pl.Kind == planFullScan {
		return nil, false, nil
	}
	var fastOK bool
	var fastWhere fastPred
	var whereVM *exprVM
	if where != nil {
		if fw, ok, ferr := compileFastPredicate(where, p.schema, ctx.params); ferr != nil {
			return nil, false, nil
		} else if ok {
			fastWhere, fastOK = fw, true
		} else if vm, vok := compileExprVM(where, p.schema, ctx.params); vok {
			whereVM = vm
		}
	}
	var best *corrTopBest
	scanErr := ctx.db.scanPlanRows(pl, ctx.params, func(slot uint64, raw []byte) error {
		ok, err := ctx.evalLocalPredicate(raw, p.schema, fastOK, fastWhere, whereVM, where)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		keys := make([]any, len(p.orderBy))
		for i, o := range p.orderBy {
			e := o.Expr
			if e == nil {
				e = &query.ColumnRef{Name: o.Column}
			}
			kv, err := evalRowExpr(e, p.schema, raw, ctx.params)
			if err != nil {
				return err
			}
			keys[i] = kv
		}
		val, err := evalRowExpr(p.selectExpr, p.schema, raw, ctx.params)
		if err != nil {
			return err
		}
		if best == nil || corrOrderKeyLess(keys, best.orderKeys, p.orderBy) {
			best = &corrTopBest{orderKeys: keys, val: val}
		}
		return nil
	})
	if scanErr != nil {
		return nil, false, nil
	}
	if best == nil {
		return nil, true, nil
	}
	return best.val, true, nil
}

// correlatedCountPushdown answers a correlated COUNT(*) subquery for a small
// outer source using the inner table's index when one covers the correlation
// column; otherwise it returns handled=false so the grouped cache is used.
func (ctx *evalCtx) correlatedCountPushdown(c *correlatedCache) (any, bool, error) {
	p := c.plan
	vals := make([]any, len(p.corrOuter))
	for i, e := range p.corrOuter {
		v, err := evalE(ctx, e)
		if err != nil {
			return nil, true, err
		}
		if v == nil {
			return int64(0), true, nil
		}
		vals[i] = coerceIndexKeyForColumn(p.corrCols[i], v)
	}
	where := p.localWhere
	for i, col := range p.corrCols {
		eq := &query.BinaryExpr{
			Op:    "=",
			Left:  &query.ColumnRef{Name: col.Name},
			Right: &query.Literal{Value: vals[i]},
		}
		where = andExpr(where, eq)
	}
	pl, err := ctx.db.planSelectParams(&query.Select{Table: p.innerTable, Star: true, Where: where}, ctx.params)
	if err != nil || pl.Kind == planFullScan {
		return nil, false, nil
	}
	var fastOK bool
	var fastWhere fastPred
	var whereVM *exprVM
	if where != nil {
		if fw, ok, ferr := compileFastPredicate(where, p.schema, ctx.params); ferr != nil {
			return nil, false, nil
		} else if ok {
			fastWhere, fastOK = fw, true
		} else if vm, vok := compileExprVM(where, p.schema, ctx.params); vok {
			whereVM = vm
		}
	}
	var count int64
	scanErr := ctx.db.scanPlanRows(pl, ctx.params, func(slot uint64, raw []byte) error {
		ok, err := ctx.evalLocalPredicate(raw, p.schema, fastOK, fastWhere, whereVM, where)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		count++
		return nil
	})
	if scanErr != nil {
		return nil, false, nil
	}
	return count, true, nil
}
