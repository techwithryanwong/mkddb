package mkddb

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb/query"
)

// corrAggPlan describes a dependent scalar aggregate: the inner FROM tree is
// evaluated once, grouped by every inner correlation key expression, and the
// aggregate wrapper result is cached by the canonical outer key tuple.
type corrAggPlan struct {
	innerFrom        query.TableExpr
	innerTables      []*corrInnerLeaf
	innerRel         *relation
	localWhere       query.Expr
	innerKeyExprs    []query.Expr
	outerKeyExprs    []query.Expr
	keyColls         []string
	keyTypes         []ColumnType
	keyHasType       []bool
	aggItem          query.Expr
	aggFuncs         []*query.FuncCall
	strategy         string
	decisionReason   string
	singleBase       bool
	singleTable      *Table
	singleAlias      string
	singleSchema     *Schema
	singleKeyCols    []*Column
	singleKeyNames   []string
	mutationConflict bool
	fallbackReason   string
}

type corrInnerLeaf struct {
	tableName string
	alias     string
	schema    *Schema
}

type corrAggGroup struct {
	states []*streamAggState
}

func isCorrVolatileFunc(name string) bool {
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "RAND", "RANDOM", "RANDOM_BYTES", "UUID", "UUID_SHORT", "SLEEP", "BENCHMARK",
		"SYSDATE", "GET_LOCK", "RELEASE_LOCK", "RELEASE_ALL_LOCKS", "IS_FREE_LOCK",
		"IS_USED_LOCK", "CONNECTION_ID", "LAST_INSERT_ID", "ROW_COUNT", "FOUND_ROWS":
		return true
	}
	return false
}

func exprHasVolatile(e query.Expr) bool {
	if e == nil {
		return false
	}
	found := false
	var walk func(query.Expr)
	walk = func(x query.Expr) {
		if x == nil || found {
			return
		}
		switch v := x.(type) {
		case *query.VariableExpr, *query.DefaultExpr, *query.ExistsExpr, *query.SubqueryExpr:
			found = true
		case *query.FuncCall:
			if isCorrVolatileFunc(v.Name) || v.Over != nil {
				found = true
				return
			}
			for _, a := range v.Args {
				walk(a)
			}
		case *query.InExpr:
			if v.Query != nil {
				found = true
				return
			}
			walk(v.X)
			for _, it := range v.List {
				walk(it)
			}
		case *query.UnaryExpr:
			if strings.EqualFold(v.Op, "BINARY") {
				// BINARY is deterministic, keep walking.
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
		case *query.MatchExpr:
			for _, c := range v.Columns {
				walk(c)
			}
			walk(v.Against)
		case *query.MemberOfExpr:
			walk(v.X)
			walk(v.Set)
		}
	}
	walk(e)
	return found
}

func (ctx *evalCtx) collectCorrInnerLeaves(te query.TableExpr, leaves *[]*corrInnerLeaf) bool {
	switch x := te.(type) {
	case *query.TableName:
		if x == nil || len(x.Partitions) > 0 || len(x.ColumnAliases) > 0 || len(x.Hints) > 0 || len(x.Qualifiers) > 0 {
			return false
		}
		name := strings.ToLower(cleanTableToken(x.Name))
		if name == "dual" || name == "" {
			return false
		}
		if _, ok := ctx.ctes[name]; ok {
			return false
		}
		if ctx.db == nil {
			return false
		}
		if _, ok := ctx.db.views[name]; ok {
			return false
		}
		t := ctx.db.tableOrNil(name)
		if t == nil || t.Schema == nil || t.Schema.Partition != nil {
			return false
		}
		alias := name
		if x.HasAlias && x.Alias != "" {
			alias = strings.ToLower(strings.Trim(x.Alias, "`"))
		}
		*leaves = append(*leaves, &corrInnerLeaf{tableName: name, alias: alias, schema: t.Schema})
		return true
	case *query.JoinedTable:
		if x == nil || x.Natural {
			return false
		}
		jt := strings.ToUpper(strings.TrimSpace(x.JoinType))
		if strings.Contains(jt, "LEFT") || strings.Contains(jt, "RIGHT") || strings.Contains(jt, "FULL") || strings.Contains(jt, "NATURAL") {
			return false
		}
		return ctx.collectCorrInnerLeaves(x.Left, leaves) && ctx.collectCorrInnerLeaves(x.Right, leaves)
	default:
		return false
	}
}

func buildCorrInnerRelation(leaves []*corrInnerLeaf) *relation {
	rel := &relation{}
	for _, l := range leaves {
		cols := schemaRelColumnsFor(l.schema, l.alias, nil)
		rel.cols = append(rel.cols, cols...)
	}
	return rel
}

func corrInnerOKForLeaves(leaves []*corrInnerLeaf) func(*query.ColumnRef) bool {
	aliases := map[string]bool{}
	cols := map[string]bool{}
	for _, l := range leaves {
		aliases[l.alias] = true
		aliases[l.tableName] = true
		for _, c := range l.schema.Columns {
			cols[strings.ToLower(c.Name)] = true
		}
	}
	return func(ref *query.ColumnRef) bool {
		if ref == nil {
			return false
		}
		if len(ref.Qualifiers) > 0 {
			q := strings.ToLower(strings.Trim(ref.Qualifiers[len(ref.Qualifiers)-1], "`"))
			return aliases[q]
		}
		return cols[strings.ToLower(strings.Trim(ref.Name, "`"))]
	}
}

func validateCorrInnerExprNoSubqueryVolatile(e query.Expr) bool {
	if e == nil {
		return true
	}
	if exprContainsSubquery(e) || exprHasVolatile(e) {
		return false
	}
	return true
}

func (ctx *evalCtx) validateCorrAggItem(item query.Expr, innerOK func(*query.ColumnRef) bool) ([]*query.FuncCall, string, bool) {
	if item == nil || exprContainsSubquery(item) || exprHasVolatile(item) {
		return nil, "aggregate wrapper contains subquery or volatile expression", false
	}
	var aggFuncs []*query.FuncCall
	var walk func(e query.Expr, insideAgg bool) bool
	walk = func(e query.Expr, insideAgg bool) bool {
		if e == nil {
			return true
		}
		switch v := e.(type) {
		case *query.ColumnRef:
			if !insideAgg {
				return false
			}
			return innerOK(v)
		case *query.VariableExpr, *query.DefaultExpr, *query.StarExpr, *query.ExistsExpr, *query.SubqueryExpr:
			return false
		case *query.FuncCall:
			if v.Over != nil {
				return false
			}
			name := strings.ToUpper(strings.TrimSpace(v.Name))
			if funcIsAggregate(name) {
				if insideAgg {
					return false
				}
				switch name {
				case "SUM", "AVG", "COUNT", "MIN", "MAX":
				default:
					return false
				}
				if v.Distinct {
					return false
				}
				if v.Star && name != "COUNT" {
					return false
				}
				aggFuncs = append(aggFuncs, v)
				for _, a := range v.Args {
					if !walk(a, true) {
						return false
					}
				}
				return true
			}
			if !insideAgg {
				switch name {
				case "COALESCE", "IFNULL", "NULLIF", "ROUND", "TRUNCATE", "ABS",
					"CEIL", "CEILING", "FLOOR", "SIGN", "LEAST", "GREATEST",
					"MOD", "POW", "POWER", "SQRT", "IF":
				default:
					return false
				}
			}
			if isCorrVolatileFunc(name) {
				return false
			}
			for _, a := range v.Args {
				if !walk(a, insideAgg) {
					return false
				}
			}
			return true
		case *query.InExpr:
			if v.Query != nil {
				return false
			}
			if !walk(v.X, insideAgg) {
				return false
			}
			for _, it := range v.List {
				if !walk(it, insideAgg) {
					return false
				}
			}
			return true
		case *query.UnaryExpr:
			return walk(v.X, insideAgg)
		case *query.BinaryExpr:
			return walk(v.Left, insideAgg) && walk(v.Right, insideAgg)
		case *query.BetweenExpr:
			return walk(v.X, insideAgg) && walk(v.Low, insideAgg) && walk(v.High, insideAgg)
		case *query.IsNullExpr:
			return walk(v.X, insideAgg)
		case *query.LikeExpr:
			return walk(v.X, insideAgg) && walk(v.Pattern, insideAgg) && walk(v.Escape, insideAgg)
		case *query.CaseExpr:
			if !walk(v.Operand, insideAgg) || !walk(v.Else, insideAgg) {
				return false
			}
			for _, w := range v.Whens {
				if !walk(w.Cond, insideAgg) || !walk(w.Value, insideAgg) {
					return false
				}
			}
			return true
		case *query.CastExpr:
			return walk(v.X, insideAgg)
		case *query.CollateExpr:
			return walk(v.X, insideAgg)
		case *query.IntervalExpr:
			return walk(v.Value, insideAgg)
		case *query.ExtractExpr:
			return walk(v.X, insideAgg)
		case *query.TrimExpr:
			return walk(v.Rem, insideAgg) && walk(v.X, insideAgg)
		case *query.PositionExpr:
			return walk(v.Substr, insideAgg) && walk(v.Str, insideAgg)
		case *query.TupleExpr:
			for _, it := range v.Values {
				if !walk(it, insideAgg) {
					return false
				}
			}
			return true
		case *query.RowExpr:
			for _, it := range v.Values {
				if !walk(it, insideAgg) {
					return false
				}
			}
			return true
		case *query.MatchExpr:
			return false
		case *query.MemberOfExpr:
			return walk(v.X, insideAgg) && walk(v.Set, insideAgg)
		case *query.Literal, *query.Placeholder:
			return true
		default:
			return false
		}
	}
	if !walk(item, false) {
		return nil, "aggregate item is not a supported scalar aggregate wrapper", false
	}
	if len(aggFuncs) == 0 {
		return nil, "subquery has no supported scalar aggregate", false
	}
	return aggFuncs, "", true
}

func corrExprColumnTypeProbe(probe *evalCtx, rel *relation, e query.Expr) (ColumnType, bool) {
	if e == nil || rel == nil {
		return ColumnType{}, false
	}
	switch x := e.(type) {
	case *query.ColumnRef:
		idx, amb, found := findColumnInRel(rel, x)
		if amb || !found || idx < 0 || idx >= len(rel.cols) {
			return ColumnType{}, false
		}
		c := rel.cols[idx]
		if c.HasType {
			return c.Type, true
		}
	case *query.FuncCall:
		if x.Over != nil {
			return ColumnType{}, false
		}
		switch strings.ToUpper(strings.TrimSpace(x.Name)) {
		case "DATE":
			return ColumnType{Kind: TypeDate}, true
		case "DATETIME", "TIMESTAMP":
			return ColumnType{Kind: TypeDateTime}, true
		}
	}
	if probe != nil {
		if t, ok := exprColumnType(probe, e); ok {
			return t, true
		}
	}
	return ColumnType{}, false
}

func (ctx *evalCtx) analyzeCorrelatedAggregate(sub *query.Select) (*correlatedSubqueryPlan, string, bool) {
	if ctx == nil || ctx.db == nil || sub == nil {
		return nil, "nil subquery", false
	}
	if sub.With != nil || len(sub.Unions) > 0 || len(sub.Window) > 0 || len(sub.GroupBy) > 0 ||
		sub.Having != nil || sub.Into != nil || sub.Limit != nil || sub.Offset != nil ||
		sub.LimitExpr != nil || sub.OffsetExpr != nil || sub.Star ||
		selectIsDistinct(sub) || sub.From == nil {
		return nil, "subquery shape outside dependent aggregate normal form", false
	}
	leaves := make([]*corrInnerLeaf, 0, 2)
	if !ctx.collectCorrInnerLeaves(sub.From, &leaves) || len(leaves) == 0 {
		return nil, "inner FROM is not an inner join of base tables", false
	}
	aliasSeen := map[string]bool{}
	for _, l := range leaves {
		if aliasSeen[l.alias] {
			return nil, "duplicate inner alias", false
		}
		aliasSeen[l.alias] = true
		if ctx.mutationTables != nil && ctx.mutationTables[strings.ToLower(l.tableName)] {
			return nil, "inner source reads mutating target table", false
		}
	}
	innerOK := corrInnerOKForLeaves(leaves)
	innerRel := buildCorrInnerRelation(leaves)

	// Inner join ON expressions must be inner-only and deterministic.
	var checkJoin func(te query.TableExpr) string
	checkJoin = func(te query.TableExpr) string {
		switch x := te.(type) {
		case *query.JoinedTable:
			if x.On != nil {
				if !validateCorrInnerExprNoSubqueryVolatile(x.On) || exprRefsOuterColumn(x.On, innerOK) {
					return "inner join ON references outer column or subquery"
				}
			}
			if s := checkJoin(x.Left); s != "" {
				return s
			}
			return checkJoin(x.Right)
		}
		return ""
	}
	if reason := checkJoin(sub.From); reason != "" {
		return nil, reason, false
	}

	// Scalar item must be an aggregate with optional COALESCE/IFNULL wrappers.
	var aggItem query.Expr
	if len(sub.Items) == 1 && !sub.Items[0].Star && sub.Items[0].Expr != nil {
		aggItem = sub.Items[0].Expr
	} else if sub.CountStar && len(sub.Items) == 0 {
		aggItem = &query.FuncCall{Name: "COUNT", Star: true}
	} else {
		return nil, "subquery does not project a single scalar aggregate", false
	}
	aggFuncs, reason, ok := ctx.validateCorrAggItem(aggItem, innerOK)
	if !ok {
		return nil, reason, false
	}
	// Reject aggregates whose argument types need enum/set or collation-distinct
	// semantics the streaming accumulator does not mirror.
	probeEnv := &evalCtx{
		db:           ctx.db,
		params:       ctx.params,
		userVars:     ctx.rootUserVars(),
		bindVars:     ctx.bindVars,
		queryNow:     ctx.nowTime(),
		budget:       ctx.budget,
		row:          &rowCtx{rel: innerRel, vals: make([]any, len(innerRel.cols))},
		rowIndex:     -1,
		outerRowHint: -1,
	}
	for _, fc := range aggFuncs {
		if len(fc.Args) > 0 {
			if t, tok := corrExprColumnTypeProbe(probeEnv, innerRel, fc.Args[0]); tok {
				if t.Kind == TypeEnum || t.Kind == TypeSet || t.Kind == TypeJSON || t.Kind == TypeGeometry {
					return nil, "aggregate argument type requires general evaluator", false
				}
			}
		}
	}

	// Split WHERE into local predicates and top-level equality correlations.
	var locals []query.Expr
	var innerKeys []query.Expr
	var outerKeys []query.Expr
	for _, conj := range splitAndConjuncts(sub.Where) {
		if !validateCorrInnerExprNoSubqueryVolatile(conj) {
			return nil, "correlated predicate contains subquery or volatile expression", false
		}
		if !exprRefsOuterColumn(conj, innerOK) {
			locals = append(locals, conj)
			continue
		}
		be, isBin := conj.(*query.BinaryExpr)
		if !isBin || be.Op != "=" {
			return nil, "outer reference is not a top-level equality conjunct", false
		}
		leftOuter := exprRefsOuterColumn(be.Left, innerOK)
		rightOuter := exprRefsOuterColumn(be.Right, innerOK)
		if leftOuter == rightOuter {
			return nil, "ambiguous equality correlation sides", false
		}
		innerSide, outerSide := be.Left, be.Right
		if leftOuter {
			innerSide, outerSide = be.Right, be.Left
		}
		innerOnly := !exprRefsOuterColumn(innerSide, innerOK) && exprHasColumnMatching(innerSide, innerOK)
		outerOnly := !exprHasColumnMatching(outerSide, innerOK) && exprRefsOuterColumn(outerSide, innerOK) && exprHasAnyColumn(outerSide)
		if !innerOnly || !outerOnly {
			return nil, "equality correlation key must be pure inner expression = pure outer expression", false
		}
		if !validateCorrInnerExprNoSubqueryVolatile(innerSide) || !validateCorrInnerExprNoSubqueryVolatile(outerSide) {
			return nil, "correlation key contains subquery or volatile expression", false
		}
		if exprHasAggregate(innerSide) || exprHasAggregate(outerSide) {
			return nil, "correlation key contains aggregate", false
		}
		innerKeys = append(innerKeys, innerSide)
		outerKeys = append(outerKeys, outerSide)
	}
	if len(innerKeys) == 0 {
		return nil, "subquery has no equality correlation keys", false
	}

	var localWhere query.Expr
	for _, l := range locals {
		localWhere = andExpr(localWhere, l)
	}

	plan := &correlatedSubqueryPlan{
		kind:       corrAgg,
		localWhere: localWhere,
	}
	ap := &corrAggPlan{
		innerFrom:      sub.From,
		innerTables:    leaves,
		innerRel:       innerRel,
		localWhere:     localWhere,
		innerKeyExprs:  innerKeys,
		outerKeyExprs:  outerKeys,
		aggItem:        aggItem,
		aggFuncs:       aggFuncs,
		strategy:       "hash_group",
		decisionReason: "default grouped inner scan",
	}
	plan.agg = ap

	if tn, ok := sub.From.(*query.TableName); ok && len(leaves) == 1 {
		l := leaves[0]
		if t := ctx.db.tableOrNil(l.tableName); t != nil && t.Schema != nil {
			ap.singleBase = true
			ap.singleTable = t
			ap.singleAlias = l.alias
			ap.singleSchema = l.schema
		}
		_ = tn
	}
	if ap.singleBase {
		simple := true
		keyCols := make([]*Column, len(innerKeys))
		keyNames := make([]string, len(innerKeys))
		for i, e := range innerKeys {
			ref, ok := e.(*query.ColumnRef)
			if !ok {
				simple = false
				break
			}
			if len(ref.Qualifiers) > 0 {
				q := strings.ToLower(strings.Trim(ref.Qualifiers[len(ref.Qualifiers)-1], "`"))
				if q != ap.singleAlias && q != strings.ToLower(ap.singleSchema.Name) {
					simple = false
					break
				}
			}
			col := ap.singleSchema.ColumnByName(strings.ToLower(strings.Trim(ref.Name, "`")))
			if col == nil {
				simple = false
				break
			}
			keyCols[i] = col
			keyNames[i] = strings.ToLower(col.Name)
		}
		if simple {
			ap.singleKeyCols = keyCols
			ap.singleKeyNames = keyNames
		}
		// A batched index probe requires simple column keys; mark otherwise.
		if !simple {
			ap.singleBase = false
		}
	}

	// Typed key metadata: type hints and collations for canonical key tuples.
	ap.keyColls = make([]string, len(innerKeys))
	ap.keyTypes = make([]ColumnType, len(innerKeys))
	ap.keyHasType = make([]bool, len(innerKeys))
	for i, e := range innerKeys {
		if c, err := probeEnv.collationFor(e); err == nil {
			ap.keyColls[i] = c
		} else {
			return nil, "cannot resolve correlation key collation", false
		}
		t, ok := corrExprColumnTypeProbe(probeEnv, innerRel, e)
		ap.keyTypes[i], ap.keyHasType[i] = t, ok
		if ok {
			switch t.Kind {
			case TypeEnum, TypeSet, TypeJSON, TypeGeometry:
				return nil, "correlation key type requires general evaluator", false
			}
		}
	}
	return plan, "", true
}

func (ctx *evalCtx) precomputeCorrelatedAggregates() {
	if ctx == nil || ctx.correlatedCaches == nil {
		return
	}
	for _, c := range ctx.correlatedCaches {
		if c == nil || c.plan == nil || c.plan.kind != corrAgg || c.disabled || c.aggPrepared {
			continue
		}
		if err := ctx.prepareCorrAggCache(c); err != nil {
			// Leave the cache unbuilt; scalar evaluation falls back to the
			// normal per-query evaluator on failure so semantics stay intact.
			c.disabled = true
		}
	}
}

func (ctx *evalCtx) corrAggStateTemplate(c *correlatedCache) []*streamAggState {
	if c.aggTemplate == nil {
		c.aggTemplate = ctx.newCorrAggStates(c, c.plan.agg)
	}
	return c.aggTemplate
}

func cloneCorrAggStates(template []*streamAggState) []*streamAggState {
	out := make([]*streamAggState, len(template))
	for i, st := range template {
		if st == nil {
			continue
		}
		cp := *st
		cp.seenKey = nil
		out[i] = &cp
	}
	return out
}

func (ctx *evalCtx) prepareCorrAggEmpty(c *correlatedCache) error {
	if c.aggEmptyReady {
		return nil
	}
	ap := c.plan.agg
	states := cloneCorrAggStates(ctx.corrAggStateTemplate(c))
	aggMap := make(map[*query.FuncCall]any, len(ap.aggFuncs))
	for i, fc := range ap.aggFuncs {
		aggMap[fc] = states[i].finalize()
	}
	fenv := ctx.newCorrAggEvalEnv()
	fenv.streamAgg = aggMap
	v, err := evalE(fenv, ap.aggItem)
	if err != nil {
		return err
	}
	c.aggEmpty = v
	c.aggEmptyReady = true
	return nil
}

func (ctx *evalCtx) newCorrAggEvalEnv() *evalCtx {
	return &evalCtx{
		db:           ctx.db,
		params:       ctx.params,
		ctes:         cloneCTEMap(ctx.ctes),
		outer:        nil,
		userVars:     ctx.rootUserVars(),
		bindVars:     ctx.bindVars,
		queryNow:     ctx.nowTime(),
		budget:       ctx.budget,
		rowIndex:     -1,
		outerRowHint: -1,
	}
}

func (ctx *evalCtx) newCorrAggStates(c *correlatedCache, ap *corrAggPlan) []*streamAggState {
	probeEnv := &evalCtx{
		db:       ctx.db,
		params:   ctx.params,
		userVars: ctx.rootUserVars(),
		bindVars: ctx.bindVars,
		queryNow: ctx.nowTime(),
		budget:   ctx.budget,
		row:      &rowCtx{rel: ap.innerRel, vals: make([]any, len(ap.innerRel.cols))},
		rowIndex: -1,
	}
	states := make([]*streamAggState, len(ap.aggFuncs))
	for i, fc := range ap.aggFuncs {
		st, _ := newStreamAggState(fc)
		if st == nil {
			continue
		}
		if ctx.db != nil {
			st.divInc = ctx.db.divPrecisionIncrement()
		}
		if len(fc.Args) == 1 {
			if p, s, ok := probeEnv.exprDecimalTypeInfo(fc.Args[0]); ok {
				st.argDec = true
				st.argPrec = p
				st.argScale = s
			}
		}
		states[i] = st
	}
	return states
}

// prepareCorrAggCache decides the physical strategy and eagerly computes the
// empty-group result. With hash_group it also materializes the grouped inner
// result once per statement; with batched_index_probe the per-key probes stay
// memoized in the cache.
func (ctx *evalCtx) prepareCorrAggCache(c *correlatedCache) error {
	if c.aggPrepared {
		return nil
	}
	ap := c.plan.agg
	if ctx.db != nil && ctx.db.core != nil {
		ctx.db.core.correlatedAggBuilds.Add(1)
	}
	if err := ctx.prepareCorrAggEmpty(c); err != nil {
		return err
	}
	ap.strategy, ap.decisionReason = ctx.selectCorrAggStrategy(ap)
	if ctx.db != nil && ctx.traceEligible && ctx.db.optimizerTraceCollecting() {
		ctx.db.recordOptimizerTraceDependentAgg(ap.strategy, ap.decisionReason, ap.innerKeyExprs)
	}
	if ap.strategy == "batched_index_probe" {
		ctx.noteSubqueryCacheBuild()
		c.agg = make(map[string]any)
		c.aggPrepared = true
		return nil
	}
	if err := ctx.buildCorrAggHash(c); err != nil {
		return err
	}
	c.aggPrepared = true
	return nil
}

func (ctx *evalCtx) selectCorrAggStrategy(ap *corrAggPlan) (string, string) {
	if !ap.singleBase || len(ap.singleKeyCols) == 0 || ap.singleTable == nil {
		return "hash_group", "inner source is not a single base table with simple column keys"
	}
	if ctx.db == nil {
		return "hash_group", "no database context"
	}
	if !ctx.db.indexJoinAvailable(ap.singleTable, ap.singleKeyNames) {
		return "hash_group", "no leading index for correlation keys"
	}
	st, ok := ctx.db.stats[strings.ToLower(ap.singleSchema.Name)]
	if !ok || st == nil || st.RowCount == 0 {
		return "hash_group", "no ANALYZE statistics for batched index probe"
	}
	if ctx.outerRowHint < 1 {
		return "hash_group", "unknown outer cardinality"
	}
	ndv := uint64(1)
	if cs, ok := st.Columns[strings.ToLower(ap.singleKeyCols[0].Name)]; ok && cs.Distinct > 0 {
		ndv = cs.Distinct
	}
	if uint64(ctx.outerRowHint) >= ndv {
		return "hash_group", "many distinct outer keys; grouped inner scan is cheaper"
	}
	return "batched_index_probe", "outer cardinality below key NDV with leading index"
}

const (
	corrRowExprFallback byte = iota
	corrRowExprColumn
	corrRowExprConst
	corrRowExprDateMicros
)

// corrRowExpr is a pre-resolved inner-row expression used while building the
// grouped correlated aggregate cache. Simple column references and DATE()
// over a DATETIME column avoid repeated catalog/name resolution and time
// parsing inside the inner scan loop.
type corrRowExpr struct {
	kind byte
	idx  int
	val  any
	expr query.Expr
}

func corrDayFromMicros(x int64) int64 {
	const microsPerDay = int64(86400) * 1_000_000
	d := x / microsPerDay
	if x < 0 && x%microsPerDay != 0 {
		d--
	}
	return d
}

func (ce *corrRowExpr) eval(env *evalCtx, vals []any) (any, error) {
	switch ce.kind {
	case corrRowExprColumn:
		if ce.idx >= 0 && ce.idx < len(vals) {
			return vals[ce.idx], nil
		}
		return nil, nil
	case corrRowExprConst:
		return ce.val, nil
	case corrRowExprDateMicros:
		if ce.idx < 0 || ce.idx >= len(vals) {
			return nil, nil
		}
		switch x := vals[ce.idx].(type) {
		case nil:
			return nil, nil
		case int64:
			return corrDayFromMicros(x), nil
		case int:
			return corrDayFromMicros(int64(x)), nil
		case time.Time:
			return x.UTC().Unix() / 86400, nil
		case string:
			if tm, ok := parseTimeSQL(x); ok {
				return tm.UTC().Unix() / 86400, nil
			}
			return nil, nil
		case []byte:
			if tm, ok := parseTimeSQL(string(x)); ok {
				return tm.UTC().Unix() / 86400, nil
			}
			return nil, nil
		}
	}
	if ce.expr == nil {
		return nil, nil
	}
	return evalE(env, ce.expr)
}

func compileCorrRowExpr(rel *relation, e query.Expr, params []any, dateKey bool) corrRowExpr {
	ce := corrRowExpr{idx: -1, expr: e}
	switch x := e.(type) {
	case *query.Literal:
		ce.kind = corrRowExprConst
		ce.val = x.Value
		return ce
	case *query.Placeholder:
		if x.Index >= 0 && x.Index < len(params) {
			ce.kind = corrRowExprConst
			ce.val = params[x.Index]
			return ce
		}
	case *query.ColumnRef:
		if idx, amb, found := findColumnInRel(rel, x); found && !amb {
			ce.kind = corrRowExprColumn
			ce.idx = idx
			return ce
		}
	case *query.FuncCall:
		if dateKey && x.Over == nil && strings.EqualFold(strings.TrimSpace(x.Name), "DATE") && len(x.Args) == 1 {
			arg := x.Args[0]
			if ref, ok := arg.(*query.ColumnRef); ok {
				if idx, amb, found := findColumnInRel(rel, ref); found && !amb && idx >= 0 && idx < len(rel.cols) {
					if rel.cols[idx].HasType {
						switch rel.cols[idx].Type.Kind {
						case TypeDateTime:
							ce.kind = corrRowExprDateMicros
							ce.idx = idx
							return ce
						case TypeDate:
							ce.kind = corrRowExprColumn
							ce.idx = idx
							return ce
						}
					}
				}
			}
			if lit, ok := arg.(*query.Literal); ok {
				if tm, ok2 := parseTimeSQL(lit.Value); ok2 {
					ce.kind = corrRowExprConst
					ce.val = tm.UTC().Unix() / 86400
				} else {
					ce.kind = corrRowExprConst
					ce.val = nil
				}
				return ce
			}
			if ph, ok := arg.(*query.Placeholder); ok && ph.Index >= 0 && ph.Index < len(params) {
				if tm, ok2 := parseTimeSQL(params[ph.Index]); ok2 {
					ce.kind = corrRowExprConst
					ce.val = tm.UTC().Unix() / 86400
					return ce
				}
			}
		}
	}
	ce.kind = corrRowExprFallback
	return ce
}

func (ctx *evalCtx) buildCorrAggHash(c *correlatedCache) error {
	if c.aggBuilt {
		return nil
	}
	ap := c.plan.agg
	ctx.noteSubqueryCacheBuild()

	child := ctx.newCorrAggEvalEnv()
	fake := &query.Select{
		From:  ap.innerFrom,
		Where: ap.localWhere,
		Items: []query.SelectItem{{Expr: ap.aggItem}},
	}
	if len(ap.innerKeyExprs) > 0 {
		fake.GroupBy = make([]query.OrderItem, len(ap.innerKeyExprs))
		for i, e := range ap.innerKeyExprs {
			fake.GroupBy[i] = query.OrderItem{Expr: e}
		}
	}
	child.colPrune = collectNeededForSelect(fake)
	residualWhere := ap.localWhere
	if ap.localWhere != nil {
		if len(ap.innerTables) == 1 {
			alias := ap.innerTables[0].alias
			for _, conj := range splitAndConjuncts(ap.localWhere) {
				child.addPushed(alias, conj)
			}
			residualWhere = nil
		} else {
			child.setupSelectWherePushdown(ap.innerFrom, ap.localWhere)
			pushed := map[query.Expr]bool{}
			for _, list := range child.pushedWhere {
				for _, conj := range list {
					pushed[conj] = true
				}
			}
			var residual []query.Expr
			for _, conj := range splitAndConjuncts(ap.localWhere) {
				if !pushed[conj] {
					residual = append(residual, conj)
				}
			}
			residualWhere = combineConjunctExprs(residual)
		}
	}
	innerRel, err := child.evalTableExpr(ap.innerFrom)
	if err != nil {
		return err
	}

	baseEnv := ctx.newCorrAggEvalEnv()
	rc := &rowCtx{rel: innerRel}
	env := baseEnv.withRow(rc)

	keyEvals := make([]corrRowExpr, len(ap.innerKeyExprs))
	for i, e := range ap.innerKeyExprs {
		keyEvals[i] = compileCorrRowExpr(innerRel, e, ctx.params, true)
	}
	type corrAggArgPlan struct {
		noArgs bool
		star   bool
		exprs  []corrRowExpr
		buf    []any
	}
	aggPlans := make([]corrAggArgPlan, len(ap.aggFuncs))
	for i, fc := range ap.aggFuncs {
		if fc.Star || len(fc.Args) == 0 {
			aggPlans[i].noArgs = true
			aggPlans[i].star = fc.Star
			continue
		}
		aggPlans[i].exprs = make([]corrRowExpr, len(fc.Args))
		for j, a := range fc.Args {
			aggPlans[i].exprs[j] = compileCorrRowExpr(innerRel, a, ctx.params, false)
		}
		aggPlans[i].buf = make([]any, len(fc.Args))
	}
	groups := map[string]*corrAggGroup{}
	visited := int64(0)
	keyVals := make([]any, len(keyEvals))
	keyBuf := make([]byte, 0, 64)
	for _, row := range innerRel.rows {
		visited++
		rc.rel = innerRel
		rc.vals = row
		if residualWhere != nil {
			v, err := evalE(env, residualWhere)
			if err != nil {
				return err
			}
			ok, err := truthySQL(v)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
		}
		nullKey := false
		for i := range keyEvals {
			v, err := keyEvals[i].eval(env, row)
			if err != nil {
				return err
			}
			if v == nil {
				nullKey = true
				break
			}
			keyVals[i] = v
		}
		if nullKey {
			continue
		}
		keyBuf = ap.appendCanonicalKey(keyBuf[:0], keyVals)
		g := groups[string(keyBuf)]
		if g == nil {
			key := string(keyBuf)
			g = &corrAggGroup{states: cloneCorrAggStates(ctx.corrAggStateTemplate(c))}
			groups[key] = g
		}
		for si, st := range g.states {
			if st == nil {
				continue
			}
			plan := &aggPlans[si]
			if plan.noArgs {
				if err := st.accumulate(nil); err != nil {
					return err
				}
				continue
			}
			for j := range plan.exprs {
				v, err := plan.exprs[j].eval(env, row)
				if err != nil {
					return err
				}
				plan.buf[j] = v
			}
			if err := st.accumulate(plan.buf); err != nil {
				return err
			}
		}
	}
	if ctx.db != nil && ctx.db.core != nil && visited > 0 {
		ctx.db.core.correlatedAggInnerRows.Add(visited)
	}

	results := make(map[string]any, len(groups))
	if len(ap.aggFuncs) == 1 && ap.aggItem == ap.aggFuncs[0] {
		for key, g := range groups {
			if g.states[0] != nil {
				results[key] = g.states[0].finalize()
			}
		}
	} else {
		fenv := ctx.newCorrAggEvalEnv()
		aggMap := make(map[*query.FuncCall]any, len(ap.aggFuncs))
		for key, g := range groups {
			for i, fc := range ap.aggFuncs {
				if g.states[i] != nil {
					aggMap[fc] = g.states[i].finalize()
				} else {
					delete(aggMap, fc)
				}
			}
			fenv.streamAgg = aggMap
			v, err := evalE(fenv, ap.aggItem)
			if err != nil {
				return err
			}
			results[key] = v
		}
	}
	c.agg = results
	c.aggBuilt = true
	return nil
}

func (ctx *evalCtx) evalCorrAggOuterValues(c *correlatedCache) ([]any, bool, error) {
	ap := c.plan.agg
	vals := make([]any, len(ap.outerKeyExprs))
	for i, e := range ap.outerKeyExprs {
		v, err := evalE(ctx, e)
		if err != nil {
			return nil, false, err
		}
		if v == nil {
			return nil, true, nil
		}
		vals[i] = v
	}
	return vals, false, nil
}

func (ctx *evalCtx) correlatedAggScalarResult(c *correlatedCache) (bool, any, error) {
	if c == nil || c.plan == nil || c.plan.agg == nil {
		return false, nil, nil
	}
	if c.disabled {
		return false, nil, nil
	}
	if !c.aggPrepared {
		if err := ctx.prepareCorrAggCache(c); err != nil {
			c.disabled = true
			return false, nil, nil
		}
	}
	vals, isNull, err := ctx.evalCorrAggOuterValues(c)
	if err != nil {
		return true, nil, err
	}
	ap := c.plan.agg
	if isNull {
		return true, c.aggEmpty, nil
	}
	key := ap.canonicalKey(vals)
	if ap.strategy == "batched_index_probe" {
		if v, ok := c.agg[key]; ok {
			return true, v, nil
		}
		v, err := ctx.corrAggBatchedProbe(c, key, vals)
		if err != nil {
			return true, nil, err
		}
		c.agg[key] = v
		return true, v, nil
	}
	if !c.aggBuilt {
		if err := ctx.buildCorrAggHash(c); err != nil {
			c.disabled = true
			return false, nil, nil
		}
	}
	if v, ok := c.agg[key]; ok {
		return true, v, nil
	}
	return true, c.aggEmpty, nil
}

func (ctx *evalCtx) corrAggBatchedProbe(c *correlatedCache, key string, outerVals []any) (any, error) {
	ap := c.plan.agg
	if ctx.db != nil && ctx.db.core != nil {
		ctx.db.core.correlatedAggProbes.Add(1)
	}
	typed := make([]any, len(ap.singleKeyCols))
	for i, col := range ap.singleKeyCols {
		typed[i] = coerceIndexKeyForColumn(col, outerVals[i])
	}
	slots, err := ctx.db.lookupIndexJoinSlots(ap.singleTable, ap.singleKeyNames, typed)
	if err != nil {
		return nil, err
	}
	if ctx.db != nil && ctx.db.core != nil && len(slots) > 0 {
		ctx.db.core.correlatedAggInnerRows.Add(int64(len(slots)))
	}
	if len(slots) == 0 {
		return c.aggEmpty, nil
	}
	if !c.localCompiled {
		if ap.localWhere != nil {
			if fw, ok, ferr := compileFastPredicate(ap.localWhere, ap.singleSchema, ctx.params); ferr == nil && ok {
				c.localFast, c.localFastOK = fw, true
			} else if vm, vok := compileExprVM(ap.localWhere, ap.singleSchema, ctx.params); vok {
				c.localVM = vm
			}
		}
		c.localCompiled = true
	}
	schema := ap.singleSchema
	rel := &relation{cols: schemaRelColumnsFor(schema, ap.singleAlias, nil)}
	rc := &rowCtx{rel: rel}
	env := ctx.newCorrAggEvalEnv().withRow(rc)
	states := cloneCorrAggStates(ctx.corrAggStateTemplate(c))
	matched := false
	for _, slot := range slots {
		raw, rerr := ctx.db.readVisibleRow(ap.singleTable, slot)
		if rerr != nil {
			return nil, rerr
		}
		if len(raw) == 0 || raw[0] != StatusLive {
			continue
		}
		if ap.localWhere != nil {
			ok, perr := ctx.evalLocalPredicate(raw, schema, c.localFastOK, c.localFast, c.localVM, ap.localWhere)
			if perr != nil {
				return nil, perr
			}
			if !ok {
				continue
			}
		}
		vals, derr := decodePrunedRow(schema, raw, nil)
		if derr != nil {
			return nil, derr
		}
		rc.rel = rel
		rc.vals = vals
		for _, st := range states {
			if st == nil {
				continue
			}
			if uerr := st.update(env); uerr != nil {
				return nil, uerr
			}
		}
		matched = true
	}
	if !matched {
		return c.aggEmpty, nil
	}
	aggMap := make(map[*query.FuncCall]any, len(ap.aggFuncs))
	for i, fc := range ap.aggFuncs {
		if states[i] != nil {
			aggMap[fc] = states[i].finalize()
		}
	}
	fenv := ctx.newCorrAggEvalEnv()
	fenv.streamAgg = aggMap
	return evalE(fenv, ap.aggItem)
}

// canonicalKey builds a collision-free typed SQL key tuple using the same
// value equality rules as compareSQL/grouping: dates/datetimes coerce strings
// to native day/microsecond integers, numerics canonicalize through exact
// decimals, and strings use the expression collation.
func (ap *corrAggPlan) canonicalKey(vals []any) string {
	var buf [64]byte
	return string(ap.appendCanonicalKey(buf[:0], vals))
}

func (ap *corrAggPlan) appendCanonicalKey(dst []byte, vals []any) []byte {
	var scratch [48]byte
	for i, v := range vals {
		part := ap.appendCanonicalKeyPart(scratch[:0], i, v)
		dst = strconv.AppendInt(dst, int64(len(part)), 10)
		dst = append(dst, ':')
		dst = append(dst, part...)
		dst = append(dst, '|')
	}
	return dst
}

func (ap *corrAggPlan) appendCanonicalKeyPart(dst []byte, i int, v any) []byte {
	if v == nil {
		return append(dst, 'N')
	}
	var typ ColumnType
	hasType := i < len(ap.keyHasType) && ap.keyHasType[i]
	if i < len(ap.keyTypes) {
		typ = ap.keyTypes[i]
	}
	if hasType && (typ.Kind == TypeDate || typ.Kind == TypeDateTime) {
		switch x := v.(type) {
		case string:
			if conv, ok := coerceToColumnType(typ, x); ok {
				v = conv
			}
		case []byte:
			if conv, ok := coerceToColumnType(typ, string(x)); ok {
				v = conv
			}
		}
	}
	switch x := v.(type) {
	case bool:
		if x {
			return append(dst, "I:1"...)
		}
		return append(dst, "I:0"...)
	case int:
		dst = append(dst, "I:"...)
		return strconv.AppendInt(dst, int64(x), 10)
	case int64:
		dst = append(dst, "I:"...)
		return strconv.AppendInt(dst, x, 10)
	case int32:
		dst = append(dst, "I:"...)
		return strconv.AppendInt(dst, int64(x), 10)
	case int16:
		dst = append(dst, "I:"...)
		return strconv.AppendInt(dst, int64(x), 10)
	case int8:
		dst = append(dst, "I:"...)
		return strconv.AppendInt(dst, int64(x), 10)
	case uint64:
		dst = append(dst, "U:"...)
		return strconv.AppendUint(dst, x, 10)
	case uint32:
		dst = append(dst, "U:"...)
		return strconv.AppendUint(dst, uint64(x), 10)
	case uint16:
		dst = append(dst, "U:"...)
		return strconv.AppendUint(dst, uint64(x), 10)
	case uint8:
		dst = append(dst, "U:"...)
		return strconv.AppendUint(dst, uint64(x), 10)
	case float32:
		return append(dst, canonicalDecimalKeyFloat(float64(x))...)
	case float64:
		return append(dst, canonicalDecimalKeyFloat(x)...)
	case Decimal:
		return append(dst, canonicalDecimalKey(x)...)
	case string:
		return append(dst, valuesEqualKeyCollated([]any{x}, []string{ap.keyColl(i)})...)
	case []byte:
		return append(dst, valuesEqualKeyCollated([]any{x}, []string{ap.keyColl(i)})...)
	case fmt.Stringer:
		dst = append(dst, "S:"...)
		return append(dst, strings.ToLower(x.String())...)
	default:
		return append(dst, valueKeyScalar(v)...)
	}
}

func (ap *corrAggPlan) keyColl(i int) string {
	if i >= 0 && i < len(ap.keyColls) {
		return ap.keyColls[i]
	}
	return ""
}

func (ap *corrAggPlan) canonicalKeyPart(i int, v any) string {
	if v == nil {
		return "N"
	}
	var typ ColumnType
	hasType := i < len(ap.keyHasType) && ap.keyHasType[i]
	if i < len(ap.keyTypes) {
		typ = ap.keyTypes[i]
	}
	coll := ""
	if i < len(ap.keyColls) {
		coll = ap.keyColls[i]
	}
	if hasType && (typ.Kind == TypeDate || typ.Kind == TypeDateTime) {
		switch x := v.(type) {
		case string:
			if conv, ok := coerceToColumnType(typ, x); ok {
				v = conv
			}
		case []byte:
			if conv, ok := coerceToColumnType(typ, string(x)); ok {
				v = conv
			}
		}
	}
	switch x := v.(type) {
	case bool:
		if x {
			return "I:1"
		}
		return "I:0"
	case int:
		return "I:" + strconv.FormatInt(int64(x), 10)
	case int64:
		return "I:" + strconv.FormatInt(x, 10)
	case int32:
		return "I:" + strconv.FormatInt(int64(x), 10)
	case int16:
		return "I:" + strconv.FormatInt(int64(x), 10)
	case int8:
		return "I:" + strconv.FormatInt(int64(x), 10)
	case uint64:
		return "U:" + strconv.FormatUint(x, 10)
	case uint32:
		return "U:" + strconv.FormatUint(uint64(x), 10)
	case uint16:
		return "U:" + strconv.FormatUint(uint64(x), 10)
	case uint8:
		return "U:" + strconv.FormatUint(uint64(x), 10)
	case float32:
		return canonicalDecimalKeyFloat(float64(x))
	case float64:
		return canonicalDecimalKeyFloat(x)
	case Decimal:
		return canonicalDecimalKey(x)
	case string:
		return valuesEqualKeyCollated([]any{x}, []string{coll})
	case []byte:
		return valuesEqualKeyCollated([]any{x}, []string{coll})
	case fmt.Stringer:
		return "S:" + strings.ToLower(x.String())
	default:
		return valueKeyScalar(v)
	}
}

func canonicalDecimalKeyFloat(f float64) string {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return "F:" + strconv.FormatFloat(f, 'g', -1, 64)
	}
	d, ok := decimalFromAny(f)
	if !ok {
		return "F:" + strconv.FormatFloat(f, 'g', -1, 64)
	}
	return canonicalDecimalKey(d)
}

func canonicalDecimalKey(d Decimal) string {
	scaled := d.Scaled
	scale := d.Scale
	if scale < 0 {
		scale = 0
	}
	for scale > 0 && scaled != 0 && scaled%10 == 0 {
		scaled /= 10
		scale--
	}
	if scale == 0 {
		return "I:" + strconv.FormatInt(scaled, 10)
	}
	return "D:" + strconv.FormatInt(scaled, 10) + "/" + strconv.Itoa(scale)
}
