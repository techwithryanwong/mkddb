package mkddb

import (
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// rawPredMatcher evaluates a single-table WHERE predicate directly on the
// fixed-width raw slot bytes before any column is decoded into Go values.
type rawPredMatcher struct {
	db       *DB
	fast     fastPred
	fastOK   bool
	vm       *exprVM
	where    query.Expr
	schema   *Schema
	params   []any
	fastOnly bool
}

func (m *rawPredMatcher) match(raw []byte) (bool, error) {
	if m == nil || m.where == nil {
		return true, nil
	}
	var pass bool
	var err error
	if m.fastOK {
		v, ferr := m.fast(raw)
		if ferr != nil {
			return false, ferr
		}
		pass = v == 1
	} else if m.vm != nil {
		v, verr := m.vm.Eval(raw)
		if verr != nil {
			return false, verr
		}
		pass, err = truthySQL(v)
	} else if !m.fastOnly {
		v, eerr := evalRowExpr(m.where, m.schema, raw, m.params)
		if eerr != nil {
			return false, eerr
		}
		pass, err = truthySQL(v)
	}
	if err == nil && !pass {
		m.db.noteRowsRawFiltered()
	}
	return pass, err
}

// exprOnlyBaseTable reports whether e references columns only from the given
// base table/alias, contains no subqueries/user variables, and is safe to
// evaluate against the raw row before decoding.
func exprOnlyBaseTable(e query.Expr, schema *Schema, alias string) bool {
	_, _, ok := analyzeBaseTableExpr(e, schema, alias)
	return ok
}

// analyzeBaseTableExpr validates e for raw-row evaluation and reports the
// uniform effective collation of referenced collatable columns plus whether a
// CHAR column is referenced (which PAD_CHAR_TO_FULL_LENGTH affects).
func analyzeBaseTableExpr(e query.Expr, schema *Schema, alias string) (string, bool, bool) {
	if e == nil || schema == nil {
		return "", false, true
	}
	ok := true
	coll := ""
	hasChar := false
	hasLike := false
	var walk func(query.Expr)
	walk = func(x query.Expr) {
		if x == nil || !ok {
			return
		}
		switch v := x.(type) {
		case *query.Literal, *query.Placeholder:
		case *query.ColumnRef:
			if len(v.Qualifiers) > 0 {
				q := strings.ToLower(strings.Trim(v.Qualifiers[len(v.Qualifiers)-1], "`"))
				a := strings.ToLower(strings.Trim(alias, "`"))
				if q != a && !(a == "" && q == strings.ToLower(schema.Name)) {
					ok = false
					return
				}
			}
			idx := schema.ColumnIndex(v.Name)
			if idx < 0 {
				ok = false
				return
			}
			col := &schema.Columns[idx]
			if col.Type.Kind == TypeChar {
				hasChar = true
			}
			if isCollatableColumnKind(col.Type.Kind) {
				c := col.Collation
				if c == "" {
					c = "utf8mb4_general_ci"
				}
				if coll == "" {
					coll = c
				} else if coll != c {
					ok = false
					return
				}
			}
		case *query.UnaryExpr:
			if strings.EqualFold(v.Op, "BINARY") {
				ok = false
				return
			}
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
			if v.Escape != nil {
				ok = false
				return
			}
			if v.Op == "" || strings.EqualFold(v.Op, "LIKE") {
				hasLike = true
			}
			walk(v.X)
			walk(v.Pattern)
		case *query.MemberOfExpr:
			walk(v.X)
			walk(v.Set)
		case *query.CaseExpr:
			walk(v.Operand)
			for _, w := range v.Whens {
				walk(w.Cond)
				walk(w.Value)
			}
			walk(v.Else)
		case *query.FuncCall:
			if v.Over != nil || isCorrVolatileFunc(v.Name) {
				ok = false
				return
			}
			for _, a := range v.Args {
				walk(a)
			}
		case *query.CastExpr:
			walk(v.X)
		case *query.CollateExpr:
			// Explicit COLLATE overrides require collation-aware evaluation.
			ok = false
			return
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
		case *query.InExpr:
			if v.Query != nil {
				ok = false
				return
			}
			walk(v.X)
			for _, it := range v.List {
				walk(it)
			}
		case *query.TupleExpr:
			for _, it := range v.Values {
				walk(it)
			}
		case *query.RowExpr:
			for _, it := range v.Values {
				walk(it)
			}
		case *query.StarExpr, *query.VariableExpr, *query.DefaultExpr, *query.ExistsExpr,
			*query.SubqueryExpr, *query.MatchExpr:
			ok = false
		}
	}
	walk(e)
	// The compiled LIKE kernel uses general_ci case-insensitive matching;
	// other collations require the collation-aware evaluator.
	if hasLike && coll != "" && coll != "utf8mb4_general_ci" {
		return "", false, false
	}
	return coll, hasChar, ok
}

func isCollatableColumnKind(k TypeKind) bool {
	switch k {
	case TypeChar, TypeVarchar, TypeText:
		return true
	}
	return false
}

func compileRawPredMatcher(db *DB, where query.Expr, schema *Schema, alias string, params []any) (*rawPredMatcher, bool, error) {
	if where == nil {
		return nil, true, nil
	}
	if schema == nil {
		return nil, false, nil
	}
	coll, hasChar, ok := analyzeBaseTableExpr(where, schema, alias)
	if !ok {
		return nil, false, nil
	}
	// PAD_CHAR_TO_FULL_LENGTH pads decoded CHAR values with spaces; raw slots
	// store zero padding instead, so predicates on CHAR columns must decode.
	if hasChar && db != nil && db.padCharToFullLength() {
		return nil, false, nil
	}
	if fw, ok, err := compileFastPredicate(where, schema, params); err != nil {
		return nil, false, err
	} else if ok {
		return &rawPredMatcher{db: db, fast: fw, fastOK: true, where: where, schema: schema, params: params}, true, nil
	}
	if vm, ok := compileExprVM(where, schema, params); ok {
		if coll != "" {
			vm.collation = coll
		}
		return &rawPredMatcher{db: db, vm: vm, where: where, schema: schema, params: params}, true, nil
	}
	return nil, false, nil
}

// evalBaseTableRawFiltered scans a base table with a compiled raw predicate so
// only surviving rows are decoded into Go values. It returns used=false when
// the predicate cannot be safely evaluated on raw bytes.
func (ctx *evalCtx) evalBaseTableRawFiltered(t *Table, s *Schema, alias string, keep map[string]bool, idx []int, where query.Expr, plan *Plan) (*relation, bool, error) {
	if ctx == nil || ctx.db == nil || t == nil || s == nil || where == nil {
		return nil, false, nil
	}
	if !ctx.rawPredAllowed {
		return nil, false, nil
	}
	matcher, ok, err := compileRawPredMatcher(ctx.db, where, s, alias, ctx.params)
	if err != nil {
		return nil, true, err
	}
	if !ok || matcher == nil {
		return nil, false, nil
	}
	rel := &relation{cols: schemaRelColumnsFor(s, alias, keep)}
	rel.rawFiltered = true
	var ops uint64
	process := func(slot uint64, raw []byte) error {
		ops++
		if ops&255 == 0 {
			if err := ctx.checkBudgetNow(); err != nil {
				return err
			}
		}
		if raw[0] != StatusLive {
			return nil
		}
		pass, merr := matcher.match(raw)
		if merr != nil {
			return merr
		}
		if !pass {
			return nil
		}
		vals, derr := ctx.db.decodePrunedRow(s, raw, idx)
		if derr != nil {
			return derr
		}
		rel.rows = append(rel.rows, vals)
		if ctx.wantOrigins {
			rel.origins = append(rel.origins, []rowOrigin{{Alias: alias, Table: s.Name, Slot: slot}})
		}
		return nil
	}
	if plan != nil && plan.Kind != planFullScan && (ctx.db.activeTxCount() == 0 || rowidPlanPreservesVisibility(plan, ctx.params)) {
		if err := ctx.db.scanPlanRows(plan, ctx.params, process); err != nil {
			return nil, true, err
		}
	} else {
		if err := ctx.db.scanVisibleTable(t, process); err != nil {
			return nil, true, err
		}
	}
	for i := range rel.cols {
		rel.cols[i].Table = alias
		if rel.cols[i].OrgTable == "" {
			rel.cols[i].OrgTable = strings.ToLower(s.Name)
		}
	}
	return rel, true, nil
}
