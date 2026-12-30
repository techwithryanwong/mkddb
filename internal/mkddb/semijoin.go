package mkddb

import (
	"math/big"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

type semiJoinCache struct {
	kind     byte // 'i' = IN subquery, 'e' = EXISTS
	sub      *query.Select
	outer    query.Expr
	ready    bool
	disabled bool
	keys     map[string]struct{}
	hasNull  bool
	coll     string
	class    int
	exists   bool
}

func splitAndConjuncts(e query.Expr) []query.Expr {
	if e == nil {
		return nil
	}
	if b, ok := e.(*query.BinaryExpr); ok && strings.EqualFold(b.Op, "AND") {
		return append(splitAndConjuncts(b.Left), splitAndConjuncts(b.Right)...)
	}
	return []query.Expr{e}
}

func semiJoinValueClass(v any) int {
	switch v.(type) {
	case int64, int, int32, int16, int8, uint64, uint32, uint16, uint8, float64, float32, Decimal, *big.Int:
		return 1
	case string, []byte:
		return 2
	}
	return 3
}

func schemaHasColumnCI(s *Schema, name string) bool {
	if s == nil {
		return false
	}
	for _, c := range s.Columns {
		if strings.EqualFold(c.Name, name) {
			return true
		}
	}
	return false
}

// exprRefsOuterColumn returns true when any column reference in e fails the
// inner-column check, or when e contains a nested subquery (conservatively
// treated as correlated).
func exprRefsOuterColumn(e query.Expr, innerOK func(*query.ColumnRef) bool) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *query.ColumnRef:
		return !innerOK(x)
	case *query.ExistsExpr, *query.SubqueryExpr:
		return true
	case *query.UnaryExpr:
		return exprRefsOuterColumn(x.X, innerOK)
	case *query.BinaryExpr:
		return exprRefsOuterColumn(x.Left, innerOK) || exprRefsOuterColumn(x.Right, innerOK)
	case *query.BetweenExpr:
		return exprRefsOuterColumn(x.X, innerOK) || exprRefsOuterColumn(x.Low, innerOK) || exprRefsOuterColumn(x.High, innerOK)
	case *query.IsNullExpr:
		return exprRefsOuterColumn(x.X, innerOK)
	case *query.LikeExpr:
		return exprRefsOuterColumn(x.X, innerOK) || exprRefsOuterColumn(x.Pattern, innerOK)
	case *query.CaseExpr:
		if exprRefsOuterColumn(x.Operand, innerOK) || exprRefsOuterColumn(x.Else, innerOK) {
			return true
		}
		for _, w := range x.Whens {
			if exprRefsOuterColumn(w.Cond, innerOK) || exprRefsOuterColumn(w.Value, innerOK) {
				return true
			}
		}
	case *query.FuncCall:
		for _, a := range x.Args {
			if exprRefsOuterColumn(a, innerOK) {
				return true
			}
		}
	case *query.CastExpr:
		return exprRefsOuterColumn(x.X, innerOK)
	case *query.CollateExpr:
		return exprRefsOuterColumn(x.X, innerOK)
	case *query.InExpr:
		if x.Query != nil {
			return true
		}
		if exprRefsOuterColumn(x.X, innerOK) {
			return true
		}
		for _, it := range x.List {
			if exprRefsOuterColumn(it, innerOK) {
				return true
			}
		}
	case *query.TupleExpr:
		for _, v := range x.Values {
			if exprRefsOuterColumn(v, innerOK) {
				return true
			}
		}
	case *query.RowExpr:
		for _, v := range x.Values {
			if exprRefsOuterColumn(v, innerOK) {
				return true
			}
		}
	case *query.IntervalExpr:
		return exprRefsOuterColumn(x.Value, innerOK)
	}
	return false
}

func (ctx *evalCtx) semiJoinSubqueryUncorrelated(sub *query.Select) bool {
	if ctx == nil || ctx.db == nil || sub == nil {
		return false
	}
	if sub.With != nil || len(sub.Window) > 0 {
		return false
	}
	return ctx.semiJoinSelectUncorrelated(sub)
}

func (ctx *evalCtx) prepareSemiJoinCaches(sel *query.Select, hints optimizerHintSet) {
	if ctx == nil || sel == nil {
		return
	}
	var roots []query.Expr
	if sel.Where != nil {
		roots = append(roots, sel.Where)
	}
	for _, it := range sel.Items {
		if it.Expr != nil {
			roots = append(roots, it.Expr)
		}
	}
	if sel.Having != nil {
		roots = append(roots, sel.Having)
	}
	for _, o := range sel.OrderBy {
		if o.Expr != nil {
			roots = append(roots, o.Expr)
		}
	}
	ctx.prepareSubqueryCaches(roots, hints)
}

func (ctx *evalCtx) semiJoinInResult(x *query.InExpr, xv any) (bool, any, error) {
	if ctx == nil || ctx.semiJoinCaches == nil {
		return false, nil, nil
	}
	c := ctx.semiJoinCaches[x]
	if c == nil || c.kind != 'i' {
		return false, nil, nil
	}
	if c.disabled {
		return false, nil, nil
	}
	if !c.ready {
		if t, ok := exprColumnType(ctx, x.X); ok && isEnumOrSetType(t) {
			c.disabled = true
			return false, nil, nil
		}
		if semiJoinValueClass(xv) == 3 {
			c.disabled = true
			return false, nil, nil
		}
		coll, err := ctx.collationFor(x.X)
		if err != nil {
			c.ready = true
			return true, nil, err
		}
		rel, err := ctx.evalIndependentSubquery(c.sub)
		if err != nil {
			c.ready = true
			return true, nil, err
		}
		if len(rel.cols) != 1 {
			c.disabled = true
			return false, nil, nil
		}
		keys := map[string]struct{}{}
		hasNull := false
		innerClass := 0
		for _, row := range rel.rows {
			if len(row) == 0 {
				continue
			}
			if len(row) > 1 {
				c.disabled = true
				return false, nil, nil
			}
			v := row[0]
			if v == nil {
				hasNull = true
				continue
			}
			vc := semiJoinValueClass(v)
			if vc == 3 {
				c.disabled = true
				return false, nil, nil
			}
			if innerClass == 0 {
				innerClass = vc
			} else if innerClass != vc {
				c.disabled = true
				return false, nil, nil
			}
			keys[valuesEqualKeyCollated([]any{v}, []string{coll})] = struct{}{}
		}
		if innerClass != 0 && innerClass != semiJoinValueClass(xv) {
			c.disabled = true
			return false, nil, nil
		}
		c.coll = coll
		c.keys = keys
		c.hasNull = hasNull
		c.class = innerClass
		c.ready = true
		ctx.noteSubqueryCacheBuild()
	}
	if c.class != semiJoinValueClass(xv) {
		return false, nil, nil
	}
	key := valuesEqualKeyCollated([]any{xv}, []string{c.coll})
	if _, ok := c.keys[key]; ok {
		return true, !x.Not, nil
	}
	if c.hasNull {
		return true, nil, nil
	}
	return true, x.Not, nil
}

func (ctx *evalCtx) semiJoinExistsResult(x *query.ExistsExpr) (bool, any, error) {
	if ctx == nil || ctx.semiJoinCaches == nil {
		return false, nil, nil
	}
	c := ctx.semiJoinCaches[x]
	if c == nil || c.kind != 'e' {
		return false, nil, nil
	}
	if !c.ready {
		rel, err := ctx.evalIndependentSubquery(c.sub)
		if err != nil {
			c.ready = true
			return true, nil, err
		}
		c.exists = len(rel.rows) > 0
		c.ready = true
		ctx.noteSubqueryCacheBuild()
	}
	return true, c.exists, nil
}
