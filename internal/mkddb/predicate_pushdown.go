package mkddb

import (
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// ---- Alias-aware predicate pushdown ----

const (
	pushLeafBase    byte = 1
	pushLeafDerived byte = 2
)

type pushLeaf struct {
	alias     string
	kind      byte
	te        query.TableExpr
	schema    *Schema
	cols      map[string]bool
	colsKnown bool
	pushable  bool
	whereSafe bool
	derived   *query.DerivedTable
}

type pushScope struct {
	leaves           map[string]*pushLeaf
	order            []string
	allowUnqualified bool
}

func newPushScope() *pushScope {
	return &pushScope{leaves: map[string]*pushLeaf{}, allowUnqualified: true}
}

func (s *pushScope) addLeaf(lf *pushLeaf) {
	if lf == nil {
		return
	}
	if exist, dup := s.leaves[lf.alias]; dup {
		exist.pushable = false
		lf.pushable = false
		s.allowUnqualified = false
		// Keep the first leaf entry; ambiguous alias never pushes.
		return
	}
	s.leaves[lf.alias] = lf
	s.order = append(s.order, lf.alias)
	if !lf.colsKnown {
		s.allowUnqualified = false
	}
}

func (s *pushScope) merge(other *pushScope) {
	if other == nil {
		return
	}
	for _, alias := range other.order {
		s.addLeaf(other.leaves[alias])
	}
	if !other.allowUnqualified {
		s.allowUnqualified = false
	}
}

func (ctx *evalCtx) buildPushScope(te query.TableExpr, whereSafe bool) *pushScope {
	scope := newPushScope()
	if te == nil || ctx == nil || ctx.db == nil {
		scope.allowUnqualified = false
		return scope
	}
	var walk func(te query.TableExpr, safe bool)
	walk = func(te query.TableExpr, safe bool) {
		switch x := te.(type) {
		case *query.TableName:
			alias := strings.ToLower(cleanTableToken(x.Name))
			if x.HasAlias && x.Alias != "" {
				alias = strings.ToLower(strings.Trim(x.Alias, "`"))
			}
			lf := &pushLeaf{alias: alias, kind: pushLeafBase, te: x, whereSafe: safe}
			name := strings.ToLower(cleanTableToken(x.Name))
			if name != "dual" && len(x.ColumnAliases) == 0 && len(x.Partitions) == 0 && !ctx.db.currentSchemaIsVirtual() {
				if len(x.Qualifiers) > 0 {
					q := strings.ToLower(x.Qualifiers[len(x.Qualifiers)-1])
					if q == "information_schema" || q == "performance_schema" || q == "mysql" || q == "sys" || q == "mysql_innodb_cluster_metadata" {
						lf.pushable = false
					}
				}
				if _, isCTE := ctx.ctes[name]; !isCTE {
					if _, isView := ctx.db.views[name]; !isView {
						if t := ctx.db.tableOrNil(name); t != nil && t.Schema != nil && t.Schema.Partition == nil {
							lf.schema = t.Schema
							lf.cols = make(map[string]bool, len(t.Schema.Columns))
							for i := range t.Schema.Columns {
								lf.cols[strings.ToLower(t.Schema.Columns[i].Name)] = true
							}
							lf.colsKnown = true
							lf.pushable = true
						}
					}
				}
			}
			scope.addLeaf(lf)
		case *query.DerivedTable:
			alias := ""
			if x.HasAlias {
				alias = strings.ToLower(strings.Trim(x.Alias, "`"))
			}
			lf := &pushLeaf{alias: alias, kind: pushLeafDerived, te: x, whereSafe: safe, derived: x}
			if alias != "" && !x.Lateral {
				if mapping, ok := ctx.derivedOutputMapping(x); ok {
					lf.cols = make(map[string]bool, len(mapping))
					safeCols := true
					for name, expr := range mapping {
						lf.cols[name] = true
						if expr == nil {
							safeCols = false
						}
					}
					if safeCols && ctx.canPushDerivedQuery(x) {
						lf.colsKnown = true
						lf.pushable = true
					}
				}
			}
			scope.addLeaf(lf)
		case *query.JoinedTable:
			jt := strings.ToUpper(x.JoinType)
			isLeft := strings.Contains(jt, "LEFT")
			isRight := strings.Contains(jt, "RIGHT")
			isFull := strings.Contains(jt, "FULL")
			walk(x.Left, safe && !isRight && !isFull)
			walk(x.Right, safe && !isLeft && !isFull)
		case *query.TableFunction:
			alias := ""
			if x.HasAlias {
				alias = strings.ToLower(strings.Trim(x.Alias, "`"))
			}
			scope.addLeaf(&pushLeaf{alias: alias, te: x, whereSafe: safe, pushable: false})
		}
	}
	walk(te, whereSafe)
	return scope
}

func isVolatileFunctionName(name string) bool {
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "RAND", "RANDOM", "RANDOM_BYTES", "UUID", "UUID_SHORT", "SLEEP", "BENCHMARK",
		"SYSDATE", "GET_LOCK", "RELEASE_LOCK", "RELEASE_ALL_LOCKS",
		"LAST_INSERT_ID", "ROW_COUNT", "FOUND_ROWS", "CONNECTION_ID":
		return true
	}
	return false
}

func exprContainsVolatile(e query.Expr) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *query.VariableExpr:
		return true
	case *query.ExistsExpr, *query.SubqueryExpr:
		return true
	case *query.UnaryExpr:
		return exprContainsVolatile(x.X)
	case *query.BinaryExpr:
		return exprContainsVolatile(x.Left) || exprContainsVolatile(x.Right)
	case *query.BetweenExpr:
		return exprContainsVolatile(x.X) || exprContainsVolatile(x.Low) || exprContainsVolatile(x.High)
	case *query.InExpr:
		if x.Query != nil {
			return true
		}
		if exprContainsVolatile(x.X) {
			return true
		}
		for _, it := range x.List {
			if exprContainsVolatile(it) {
				return true
			}
		}
	case *query.IsNullExpr:
		return exprContainsVolatile(x.X)
	case *query.LikeExpr:
		return exprContainsVolatile(x.X) || exprContainsVolatile(x.Pattern) || exprContainsVolatile(x.Escape)
	case *query.MemberOfExpr:
		return exprContainsVolatile(x.X) || exprContainsVolatile(x.Set)
	case *query.CaseExpr:
		if exprContainsVolatile(x.Operand) || exprContainsVolatile(x.Else) {
			return true
		}
		for _, w := range x.Whens {
			if exprContainsVolatile(w.Cond) || exprContainsVolatile(w.Value) {
				return true
			}
		}
	case *query.FuncCall:
		if isVolatileFunctionName(x.Name) || x.Over != nil {
			return true
		}
		for _, a := range x.Args {
			if exprContainsVolatile(a) {
				return true
			}
		}
		for _, o := range x.OrderBy {
			if o.Expr != nil && exprContainsVolatile(o.Expr) {
				return true
			}
		}
		if x.Limit != nil && exprContainsVolatile(x.Limit) {
			return true
		}
	case *query.CastExpr:
		return exprContainsVolatile(x.X)
	case *query.CollateExpr:
		return exprContainsVolatile(x.X)
	case *query.IntervalExpr:
		return exprContainsVolatile(x.Value)
	case *query.TupleExpr:
		for _, v := range x.Values {
			if exprContainsVolatile(v) {
				return true
			}
		}
	case *query.RowExpr:
		for _, v := range x.Values {
			if exprContainsVolatile(v) {
				return true
			}
		}
	case *query.MatchExpr:
		for _, c := range x.Columns {
			if exprContainsVolatile(c) {
				return true
			}
		}
		return exprContainsVolatile(x.Against)
	case *query.ExtractExpr:
		return exprContainsVolatile(x.X)
	case *query.TrimExpr:
		return exprContainsVolatile(x.X) || exprContainsVolatile(x.Rem)
	case *query.PositionExpr:
		return exprContainsVolatile(x.Substr) || exprContainsVolatile(x.Str)
	case *query.DefaultExpr, *query.StarExpr:
		return true
	}
	return false
}

// resolvePushConjunct resolves every ColumnRef of e to a single leaf alias.
// Returns ok=false when e has subqueries, volatile/user-variable constructs,
// unresolved/ambiguous columns, or references more than one leaf.
func resolvePushConjunct(e query.Expr, scope *pushScope) (string, bool) {
	if e == nil || scope == nil || len(scope.leaves) == 0 {
		return "", false
	}
	refs := map[string]bool{}
	ok := true
	var walk func(query.Expr)
	walk = func(ex query.Expr) {
		if ex == nil || !ok {
			return
		}
		switch x := ex.(type) {
		case *query.Literal, *query.Placeholder:
			return
		case *query.ColumnRef:
			name := strings.ToLower(strings.Trim(x.Name, "`"))
			if len(x.Qualifiers) > 0 {
				q := strings.ToLower(strings.Trim(x.Qualifiers[len(x.Qualifiers)-1], "`"))
				lf := scope.leaves[q]
				if lf == nil {
					ok = false
					return
				}
				if lf.colsKnown && !lf.cols[name] {
					ok = false
					return
				}
				refs[q] = true
				return
			}
			if !scope.allowUnqualified {
				ok = false
				return
			}
			owner := ""
			for _, alias := range scope.order {
				lf := scope.leaves[alias]
				if lf.colsKnown && lf.cols[name] {
					if owner != "" && owner != alias {
						ok = false
						return
					}
					owner = alias
				}
			}
			if owner == "" {
				ok = false
				return
			}
			refs[owner] = true
		case *query.VariableExpr, *query.StarExpr, *query.DefaultExpr, *query.ExistsExpr, *query.SubqueryExpr:
			ok = false
			return
		case *query.UnaryExpr:
			walk(x.X)
		case *query.BinaryExpr:
			walk(x.Left)
			walk(x.Right)
		case *query.BetweenExpr:
			walk(x.X)
			walk(x.Low)
			walk(x.High)
		case *query.InExpr:
			if x.Query != nil {
				ok = false
				return
			}
			walk(x.X)
			for _, it := range x.List {
				walk(it)
			}
		case *query.IsNullExpr:
			walk(x.X)
		case *query.LikeExpr:
			walk(x.X)
			walk(x.Pattern)
			walk(x.Escape)
		case *query.MemberOfExpr:
			walk(x.X)
			walk(x.Set)
		case *query.CaseExpr:
			walk(x.Operand)
			for _, w := range x.Whens {
				walk(w.Cond)
				walk(w.Value)
			}
			walk(x.Else)
		case *query.FuncCall:
			if isVolatileFunctionName(x.Name) || x.Over != nil {
				ok = false
				return
			}
			for _, a := range x.Args {
				walk(a)
			}
			for _, o := range x.OrderBy {
				if o.Expr != nil {
					walk(o.Expr)
				}
			}
			walk(x.Limit)
		case *query.CastExpr:
			walk(x.X)
		case *query.CollateExpr:
			walk(x.X)
		case *query.IntervalExpr:
			walk(x.Value)
		case *query.TupleExpr:
			for _, v := range x.Values {
				walk(v)
			}
		case *query.RowExpr:
			for _, v := range x.Values {
				walk(v)
			}
		case *query.MatchExpr:
			for _, c := range x.Columns {
				walk(c)
			}
			walk(x.Against)
		case *query.ExtractExpr:
			walk(x.X)
		case *query.TrimExpr:
			walk(x.X)
			walk(x.Rem)
		case *query.PositionExpr:
			walk(x.Substr)
			walk(x.Str)
		default:
			ok = false
			return
		}
	}
	walk(e)
	if !ok || len(refs) != 1 {
		return "", false
	}
	for alias := range refs {
		return alias, true
	}
	return "", false
}

func (ctx *evalCtx) addPushed(alias string, conj query.Expr) {
	if ctx == nil || alias == "" || conj == nil {
		return
	}
	if ctx.pushedWhere == nil {
		ctx.pushedWhere = map[string][]query.Expr{}
	}
	ctx.pushedWhere[alias] = append(ctx.pushedWhere[alias], conj)
}

func (ctx *evalCtx) pushedFor(alias string) []query.Expr {
	if ctx == nil || ctx.pushedWhere == nil {
		return nil
	}
	return ctx.pushedWhere[strings.ToLower(alias)]
}

func combineConjunctExprs(conjuncts []query.Expr) query.Expr {
	var out query.Expr
	for _, c := range conjuncts {
		out = andExpr(out, c)
	}
	return out
}

// setupSelectWherePushdown attaches safe WHERE conjuncts to FROM leaves.
// Pushdown only narrows rows read early; the original WHERE is still applied
// after the FROM relation is built.
func (ctx *evalCtx) setupSelectWherePushdown(fromExpr query.TableExpr, where query.Expr) {
	if ctx == nil || ctx.db == nil || where == nil || fromExpr == nil {
		return
	}
	switch fromExpr.(type) {
	case *query.JoinedTable, *query.DerivedTable:
	default:
		return
	}
	scope := ctx.buildPushScope(fromExpr, true)
	if len(scope.leaves) == 0 {
		return
	}
	for _, conj := range splitAndConjuncts(where) {
		alias, ok := resolvePushConjunct(conj, scope)
		if !ok {
			continue
		}
		lf := scope.leaves[alias]
		if lf == nil || !lf.pushable || !lf.whereSafe {
			continue
		}
		ctx.addPushed(alias, conj)
	}
}

func isInnerJoinType(joinType string, natural bool) bool {
	if natural {
		return false
	}
	jt := strings.ToUpper(strings.TrimSpace(joinType))
	if strings.Contains(jt, "LEFT") || strings.Contains(jt, "RIGHT") || strings.Contains(jt, "FULL") || strings.Contains(jt, "NATURAL") {
		return false
	}
	return true
}

// pushJoinOnPredicates pushes single-leaf ON conjuncts of an INNER join into
// the referenced base/derived leaf before either side is evaluated. The ON
// predicate remains as a residual condition in the join matcher.
func (ctx *evalCtx) pushJoinOnPredicates(j *query.JoinedTable) {
	if ctx == nil || ctx.db == nil || j == nil || j.On == nil {
		return
	}
	if !isInnerJoinType(j.JoinType, j.Natural) {
		return
	}
	scope := newPushScope()
	scope.merge(ctx.buildPushScope(j.Left, true))
	scope.merge(ctx.buildPushScope(j.Right, true))
	if len(scope.leaves) == 0 {
		return
	}
	for _, conj := range splitAndConjuncts(j.On) {
		alias, ok := resolvePushConjunct(conj, scope)
		if !ok {
			continue
		}
		lf := scope.leaves[alias]
		if lf == nil || !lf.pushable {
			continue
		}
		ctx.addPushed(alias, conj)
	}
}

// evalPushConjuncts evaluates pushed predicates against one decoded relation
// row. When fastWhere is available and raw is non-nil it uses the compiled raw
// predicate for speed.
func (ctx *evalCtx) evalPushConjuncts(pushed []query.Expr, rel *relation, vals []any, raw []byte, fastWhere fastPred, fastOK bool) (bool, error) {
	if len(pushed) == 0 {
		return true, nil
	}
	if fastOK && fastWhere != nil && raw != nil {
		v, err := fastWhere(raw)
		if err != nil {
			return false, err
		}
		return v == 1, nil
	}
	env := ctx.withRow(&rowCtx{rel: rel, vals: vals})
	for _, conj := range pushed {
		v, err := evalE(env, conj)
		if err != nil {
			return false, err
		}
		ok, err := truthySQL(v)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

func filterRelationByPushed(ctx *evalCtx, rel *relation, pushed []query.Expr) error {
	if len(pushed) == 0 || rel == nil {
		return nil
	}
	keepRows := make([][]any, 0, len(rel.rows))
	var keepOrigins [][]rowOrigin
	hasOrigins := len(rel.origins) == len(rel.rows) && len(rel.origins) > 0
	if hasOrigins {
		keepOrigins = make([][]rowOrigin, 0, len(rel.rows))
	}
	rc := &rowCtx{rel: rel}
	env := ctx.withRow(rc)
	for i, row := range rel.rows {
		rc.vals = row
		ok := true
		for _, conj := range pushed {
			v, err := evalE(env, conj)
			if err != nil {
				return err
			}
			t, err := truthySQL(v)
			if err != nil {
				return err
			}
			if !t {
				ok = false
				break
			}
		}
		if ok {
			keepRows = append(keepRows, row)
			if hasOrigins {
				keepOrigins = append(keepOrigins, rel.origins[i])
			}
		}
	}
	rel.rows = keepRows
	if hasOrigins {
		rel.origins = keepOrigins
	}
	return nil
}

// ---- Derived table pushdown ----

func (ctx *evalCtx) derivedOutputMapping(dt *query.DerivedTable) (map[string]query.Expr, bool) {
	if ctx == nil || ctx.db == nil || dt == nil || dt.Query == nil {
		return nil, false
	}
	q := dt.Query
	var names []string
	var exprs []query.Expr
	if len(q.Items) > 0 {
		for _, it := range q.Items {
			if it.Star {
				if len(q.Items) != 1 || q.From == nil {
					return nil, false
				}
				tn, ok := q.From.(*query.TableName)
				if !ok || len(tn.ColumnAliases) > 0 || len(tn.Partitions) > 0 {
					return nil, false
				}
				qual := ""
				if len(it.Qualifiers) > 0 {
					qual = strings.ToLower(strings.Trim(it.Qualifiers[len(it.Qualifiers)-1], "`"))
				}
				alias := strings.ToLower(cleanTableToken(tn.Name))
				if tn.HasAlias && tn.Alias != "" {
					alias = strings.ToLower(strings.Trim(tn.Alias, "`"))
				}
				tname := strings.ToLower(cleanTableToken(tn.Name))
				if qual != "" && qual != alias && qual != tname {
					return nil, false
				}
				if _, isCTE := ctx.ctes[tname]; isCTE {
					return nil, false
				}
				if _, isView := ctx.db.views[tname]; isView {
					return nil, false
				}
				t := ctx.db.tableOrNil(tname)
				if t == nil || t.Schema == nil {
					return nil, false
				}
				for i := range t.Schema.Columns {
					cn := strings.ToLower(t.Schema.Columns[i].Name)
					names = append(names, cn)
					exprs = append(exprs, &query.ColumnRef{Name: cn})
				}
				continue
			}
			if it.Expr == nil {
				return nil, false
			}
			name := it.Alias
			if !it.HasAlias {
				name = exprDisplayName(it.Expr)
			}
			names = append(names, strings.ToLower(name))
			exprs = append(exprs, it.Expr)
		}
	} else if len(q.Columns) > 0 {
		for _, cn := range q.Columns {
			names = append(names, strings.ToLower(cn))
			exprs = append(exprs, &query.ColumnRef{Name: strings.ToLower(cn)})
		}
	} else if q.Star {
		if q.From == nil {
			return nil, false
		}
		tn, ok := q.From.(*query.TableName)
		if !ok || len(tn.ColumnAliases) > 0 || len(tn.Partitions) > 0 {
			return nil, false
		}
		tname := strings.ToLower(cleanTableToken(tn.Name))
		if _, isCTE := ctx.ctes[tname]; isCTE {
			return nil, false
		}
		if _, isView := ctx.db.views[tname]; isView {
			return nil, false
		}
		t := ctx.db.tableOrNil(tname)
		if t == nil || t.Schema == nil {
			return nil, false
		}
		for i := range t.Schema.Columns {
			cn := strings.ToLower(t.Schema.Columns[i].Name)
			names = append(names, cn)
			exprs = append(exprs, &query.ColumnRef{Name: cn})
		}
	} else {
		return nil, false
	}
	if len(names) == 0 {
		return nil, false
	}
	if len(dt.ColumnAliases) > 0 {
		if len(dt.ColumnAliases) > len(names) {
			return nil, false
		}
		for i, a := range dt.ColumnAliases {
			names[i] = strings.ToLower(strings.Trim(a, "`"))
		}
	}
	out := make(map[string]query.Expr, len(names))
	for i := range names {
		if _, dup := out[names[i]]; dup {
			out[names[i]] = nil
			continue
		}
		out[names[i]] = exprs[i]
	}
	return out, true
}

func (ctx *evalCtx) canPushDerivedQuery(dt *query.DerivedTable) bool {
	if ctx == nil || ctx.db == nil || dt == nil || dt.Query == nil || dt.Lateral {
		return false
	}
	q := dt.Query
	if q.With != nil || len(q.Unions) > 0 || q.Into != nil || selectIsDistinct(q) {
		return false
	}
	if len(q.GroupBy) > 0 || q.Having != nil || len(q.Window) > 0 || q.WithRollup {
		return false
	}
	if q.Limit != nil || q.Offset != nil || q.LimitExpr != nil || q.OffsetExpr != nil {
		return false
	}
	if q.Star && len(q.Items) == 0 {
		// allowed only for the single-base-table star shape
	} else if q.CountStar || q.Star {
		return false
	}
	if selHasAggregate(q) {
		return false
	}
	var winFuncs []*query.FuncCall
	for _, it := range q.Items {
		if it.Expr != nil {
			collectWindowFuncs(it.Expr, &winFuncs)
		}
	}
	for _, o := range q.OrderBy {
		if o.Expr != nil {
			collectWindowFuncs(o.Expr, &winFuncs)
		}
	}
	if len(winFuncs) > 0 {
		return false
	}
	if q.From == nil && q.Table == "" {
		return false
	}
	_, ok := ctx.derivedOutputMapping(dt)
	return ok
}

func rewritePushExpr(e query.Expr, alias string, mapping map[string]query.Expr, ok *bool) query.Expr {
	if e == nil || !*ok {
		return nil
	}
	mapRef := func(ref *query.ColumnRef) query.Expr {
		name := strings.ToLower(strings.Trim(ref.Name, "`"))
		if len(ref.Qualifiers) > 0 {
			q := strings.ToLower(strings.Trim(ref.Qualifiers[len(ref.Qualifiers)-1], "`"))
			if q != alias {
				*ok = false
				return nil
			}
		}
		inner, exists := mapping[name]
		if !exists || inner == nil || exprContainsVolatile(inner) {
			*ok = false
			return nil
		}
		return inner
	}
	switch x := e.(type) {
	case *query.Literal, *query.Placeholder:
		return x
	case *query.ColumnRef:
		return mapRef(x)
	case *query.UnaryExpr:
		nx := *x
		nx.X = rewritePushExpr(x.X, alias, mapping, ok)
		return &nx
	case *query.BinaryExpr:
		nx := *x
		nx.Left = rewritePushExpr(x.Left, alias, mapping, ok)
		nx.Right = rewritePushExpr(x.Right, alias, mapping, ok)
		return &nx
	case *query.BetweenExpr:
		nx := *x
		nx.X = rewritePushExpr(x.X, alias, mapping, ok)
		nx.Low = rewritePushExpr(x.Low, alias, mapping, ok)
		nx.High = rewritePushExpr(x.High, alias, mapping, ok)
		return &nx
	case *query.InExpr:
		if x.Query != nil {
			*ok = false
			return nil
		}
		nx := *x
		nx.X = rewritePushExpr(x.X, alias, mapping, ok)
		nx.List = make([]query.Expr, len(x.List))
		for i, it := range x.List {
			nx.List[i] = rewritePushExpr(it, alias, mapping, ok)
		}
		return &nx
	case *query.IsNullExpr:
		nx := *x
		nx.X = rewritePushExpr(x.X, alias, mapping, ok)
		return &nx
	case *query.LikeExpr:
		nx := *x
		nx.X = rewritePushExpr(x.X, alias, mapping, ok)
		nx.Pattern = rewritePushExpr(x.Pattern, alias, mapping, ok)
		nx.Escape = rewritePushExpr(x.Escape, alias, mapping, ok)
		return &nx
	case *query.MemberOfExpr:
		nx := *x
		nx.X = rewritePushExpr(x.X, alias, mapping, ok)
		nx.Set = rewritePushExpr(x.Set, alias, mapping, ok)
		return &nx
	case *query.CaseExpr:
		nx := *x
		nx.Operand = rewritePushExpr(x.Operand, alias, mapping, ok)
		nx.Else = rewritePushExpr(x.Else, alias, mapping, ok)
		nx.Whens = make([]query.CaseWhen, len(x.Whens))
		for i, w := range x.Whens {
			nx.Whens[i] = query.CaseWhen{
				Cond:  rewritePushExpr(w.Cond, alias, mapping, ok),
				Value: rewritePushExpr(w.Value, alias, mapping, ok),
			}
		}
		return &nx
	case *query.FuncCall:
		if isVolatileFunctionName(x.Name) || x.Over != nil {
			*ok = false
			return nil
		}
		nx := *x
		nx.Args = make([]query.Expr, len(x.Args))
		for i, a := range x.Args {
			nx.Args[i] = rewritePushExpr(a, alias, mapping, ok)
		}
		if len(x.OrderBy) > 0 {
			nx.OrderBy = make([]query.OrderItem, len(x.OrderBy))
			for i, o := range x.OrderBy {
				no := o
				no.Expr = rewritePushExpr(o.Expr, alias, mapping, ok)
				nx.OrderBy[i] = no
			}
		}
		if x.Limit != nil {
			nx.Limit = rewritePushExpr(x.Limit, alias, mapping, ok)
		}
		return &nx
	case *query.CastExpr:
		nx := *x
		nx.X = rewritePushExpr(x.X, alias, mapping, ok)
		return &nx
	case *query.CollateExpr:
		nx := *x
		nx.X = rewritePushExpr(x.X, alias, mapping, ok)
		return &nx
	case *query.IntervalExpr:
		nx := *x
		nx.Value = rewritePushExpr(x.Value, alias, mapping, ok)
		return &nx
	case *query.TupleExpr:
		nx := *x
		nx.Values = make([]query.Expr, len(x.Values))
		for i, v := range x.Values {
			nx.Values[i] = rewritePushExpr(v, alias, mapping, ok)
		}
		return &nx
	case *query.RowExpr:
		nx := *x
		nx.Values = make([]query.Expr, len(x.Values))
		for i, v := range x.Values {
			nx.Values[i] = rewritePushExpr(v, alias, mapping, ok)
		}
		return &nx
	case *query.MatchExpr:
		nx := *x
		nx.Columns = make([]query.Expr, len(x.Columns))
		for i, c := range x.Columns {
			nx.Columns[i] = rewritePushExpr(c, alias, mapping, ok)
		}
		nx.Against = rewritePushExpr(x.Against, alias, mapping, ok)
		return &nx
	case *query.ExtractExpr:
		nx := *x
		nx.X = rewritePushExpr(x.X, alias, mapping, ok)
		return &nx
	case *query.TrimExpr:
		nx := *x
		nx.X = rewritePushExpr(x.X, alias, mapping, ok)
		nx.Rem = rewritePushExpr(x.Rem, alias, mapping, ok)
		return &nx
	case *query.PositionExpr:
		nx := *x
		nx.Substr = rewritePushExpr(x.Substr, alias, mapping, ok)
		nx.Str = rewritePushExpr(x.Str, alias, mapping, ok)
		return &nx
	default:
		*ok = false
		return nil
	}
}

// rewriteDerivedWithPushed returns a shallow copy of dt.Query with rewritten
// pushed predicates ANDed into its WHERE. Unrewritable conjuncts are skipped;
// the caller's residual outer WHERE still guarantees correctness.
func (ctx *evalCtx) rewriteDerivedWithPushed(dt *query.DerivedTable, pushed []query.Expr) (*query.Select, bool) {
	if ctx == nil || dt == nil || dt.Query == nil || len(pushed) == 0 {
		return nil, false
	}
	if !ctx.canPushDerivedQuery(dt) {
		return nil, false
	}
	mapping, ok := ctx.derivedOutputMapping(dt)
	if !ok {
		return nil, false
	}
	alias := ""
	if dt.HasAlias {
		alias = strings.ToLower(strings.Trim(dt.Alias, "`"))
	}
	newWhere := dt.Query.Where
	added := 0
	for _, conj := range pushed {
		rok := true
		rewritten := rewritePushExpr(conj, alias, mapping, &rok)
		if !rok || rewritten == nil {
			continue
		}
		newWhere = andExpr(newWhere, rewritten)
		added++
	}
	if added == 0 {
		return nil, false
	}
	cp := *dt.Query
	cp.Where = newWhere
	return &cp, true
}

// ---- General scope walk for uncorrelated subquery detection ----

type subqueryScope struct {
	aliasSet   map[string]bool
	cols       map[string]map[string]bool // alias -> lowercase column names (nil if unknown)
	anyUnknown bool
}

func (ctx *evalCtx) buildSubqueryScope(te query.TableExpr) *subqueryScope {
	scope := &subqueryScope{aliasSet: map[string]bool{}, cols: map[string]map[string]bool{}}
	if ctx == nil || ctx.db == nil || te == nil {
		scope.anyUnknown = true
		return scope
	}
	var walk func(te query.TableExpr)
	walk = func(te query.TableExpr) {
		switch x := te.(type) {
		case *query.TableName:
			alias := strings.ToLower(cleanTableToken(x.Name))
			if x.HasAlias && x.Alias != "" {
				alias = strings.ToLower(strings.Trim(x.Alias, "`"))
			}
			scope.aliasSet[alias] = true
			if len(x.Partitions) > 0 || x.IndexHints {
				if scope.cols[alias] == nil {
					scope.cols[alias] = nil
					scope.anyUnknown = true
				}
				return
			}
			name := strings.ToLower(cleanTableToken(x.Name))
			if len(x.Qualifiers) > 0 {
				q := strings.ToLower(x.Qualifiers[len(x.Qualifiers)-1])
				if q == "information_schema" || q == "performance_schema" || q == "mysql" || q == "sys" || q == "mysql_innodb_cluster_metadata" {
					scope.cols[alias] = nil
					scope.anyUnknown = true
					return
				}
			}
			if rel, ok := ctx.ctes[name]; ok && rel != nil {
				cols := make(map[string]bool, len(rel.cols))
				for i := range rel.cols {
					cols[strings.ToLower(rel.cols[i].Name)] = true
				}
				if len(x.ColumnAliases) > 0 {
					cols = map[string]bool{}
					for i, a := range x.ColumnAliases {
						if i < len(rel.cols) {
							cols[strings.ToLower(strings.Trim(a, "`"))] = true
						}
					}
					for i := len(x.ColumnAliases); i < len(rel.cols); i++ {
						cols[strings.ToLower(rel.cols[i].Name)] = true
					}
				}
				scope.cols[alias] = cols
				return
			}
			if _, isView := ctx.db.views[name]; isView {
				scope.cols[alias] = nil
				scope.anyUnknown = true
				return
			}
			t := ctx.db.tableOrNil(name)
			if t == nil || t.Schema == nil {
				scope.cols[alias] = nil
				scope.anyUnknown = true
				return
			}
			cols := make(map[string]bool, len(t.Schema.Columns))
			for i := range t.Schema.Columns {
				cols[strings.ToLower(t.Schema.Columns[i].Name)] = true
			}
			if len(x.ColumnAliases) > 0 {
				ks := make([]string, 0, len(cols))
				for i := range t.Schema.Columns {
					ks = append(ks, strings.ToLower(t.Schema.Columns[i].Name))
				}
				cols = map[string]bool{}
				for i, a := range x.ColumnAliases {
					if i < len(ks) {
						cols[strings.ToLower(strings.Trim(a, "`"))] = true
					}
				}
				for i := len(x.ColumnAliases); i < len(ks); i++ {
					cols[ks[i]] = true
				}
			}
			scope.cols[alias] = cols
		case *query.DerivedTable:
			alias := ""
			if x.HasAlias {
				alias = strings.ToLower(strings.Trim(x.Alias, "`"))
			}
			if alias == "" || x.Lateral {
				scope.anyUnknown = true
				return
			}
			scope.aliasSet[alias] = true
			if mapping, ok := ctx.derivedOutputMapping(x); ok {
				cols := make(map[string]bool, len(mapping))
				allKnown := true
				for n, expr := range mapping {
					cols[n] = true
					if expr == nil {
						allKnown = false
					}
				}
				if allKnown && dbDerivedColumnsUsable(mapping) {
					scope.cols[alias] = cols
					return
				}
			}
			scope.cols[alias] = nil
			scope.anyUnknown = true
		case *query.JoinedTable:
			walk(x.Left)
			walk(x.Right)
		case *query.TableFunction:
			alias := ""
			if x.HasAlias {
				alias = strings.ToLower(strings.Trim(x.Alias, "`"))
			}
			if alias != "" {
				scope.aliasSet[alias] = true
			}
			scope.anyUnknown = true
		default:
			scope.anyUnknown = true
		}
	}
	walk(te)
	return scope
}

func dbDerivedColumnsUsable(mapping map[string]query.Expr) bool {
	for _, e := range mapping {
		if e == nil || exprContainsVolatile(e) {
			return false
		}
	}
	return true
}

func (ctx *evalCtx) semiJoinSelectUncorrelated(sub *query.Select) bool {
	if ctx == nil || ctx.db == nil || sub == nil {
		return false
	}
	if sub.With != nil || len(sub.Window) > 0 {
		return false
	}
	for _, part := range sub.Unions {
		if part.Select == nil || !ctx.semiJoinSelectUncorrelated(part.Select) {
			return false
		}
	}
	if sub.From == nil {
		noCols := func(*query.ColumnRef) bool { return false }
		if exprRefsOuterColumn(sub.Where, noCols) {
			return false
		}
		for _, it := range sub.Items {
			if exprRefsOuterColumn(it.Expr, noCols) {
				return false
			}
		}
		return true
	}
	scope := ctx.buildSubqueryScope(sub.From)
	if len(scope.aliasSet) == 0 {
		return false
	}
	innerOK := func(ref *query.ColumnRef) bool {
		name := strings.ToLower(strings.Trim(ref.Name, "`"))
		if len(ref.Qualifiers) > 0 {
			q := strings.ToLower(strings.Trim(ref.Qualifiers[len(ref.Qualifiers)-1], "`"))
			return scope.aliasSet[q]
		}
		if scope.anyUnknown {
			return false
		}
		found := false
		for _, cols := range scope.cols {
			if cols == nil {
				return false
			}
			if cols[name] {
				found = true
			}
		}
		return found
	}
	for _, it := range sub.Items {
		if exprRefsOuterColumn(it.Expr, innerOK) {
			return false
		}
	}
	if exprRefsOuterColumn(sub.Where, innerOK) || exprRefsOuterColumn(sub.Having, innerOK) {
		return false
	}
	for _, g := range sub.GroupBy {
		if g.Expr != nil && exprRefsOuterColumn(g.Expr, innerOK) {
			return false
		}
	}
	for _, o := range sub.OrderBy {
		if o.Expr != nil && exprRefsOuterColumn(o.Expr, innerOK) {
			return false
		}
	}
	var fromCorrelated func(te query.TableExpr) bool
	fromCorrelated = func(te query.TableExpr) bool {
		switch x := te.(type) {
		case *query.JoinedTable:
			if x.On != nil && exprRefsOuterColumn(x.On, innerOK) {
				return true
			}
			for _, u := range x.Using {
				if !scope.aliasSet[strings.ToLower(strings.Trim(u, "`"))] && !scope.anyUnknown {
					_ = u
				}
			}
			return fromCorrelated(x.Left) || fromCorrelated(x.Right)
		case *query.DerivedTable:
			if x.Lateral || x.Query == nil {
				return true
			}
			// A derived table must itself be uncorrelated to the outer query;
			// otherwise the enclosing subquery is correlated too.
			return !ctx.semiJoinSelectUncorrelated(x.Query)
		}
		return false
	}
	if sub.From != nil && fromCorrelated(sub.From) {
		return false
	}
	return true
}
