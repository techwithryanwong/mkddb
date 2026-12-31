package query

import (
	"strconv"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// SQL-for-documents frontend (task M4-08): parses the SQL subset documented in
// docs/SQL_FRONTEND.md with a hand-rolled recursive-descent parser
// (sql_parser.go) and lowers the checked AST into the shared LogicalPlan IR.
//
// Lowering conventions (legacy placeholder string fields plus M4-01 typed
// fields where the IR can express the construct):
//   - FROM collection            -> PlanScan{Collection, AsField: alias}
//   - FROM (subquery) / CTE      -> PlanMaterialize{Spec: name|"subquery", AsField: alias, Input: ...}
//   - unnest(expr)               -> PlanUnwind{Path: expr, AsField: alias}
//   - JOIN ON                    -> PlanLookup{RightCollection (or Inputs for subquery/CTE),
//                                   AsField: alias, Predicate: ON expr, Join: &JoinSpec{...},
//                                   Spec: "inner"|"left"|"cross"}
//   - WHERE                      -> PlanFilter{Predicate: canonical SQL expr, PredicateExpr: typed Expr}
//   - GROUP BY / aggregates      -> PlanAggregate{Group: "expr, ...", Aggs: []aggregate call exprs,
//                                   GroupExpr: typed Expr/ArrayExpr, AggregateSpecs: []AggSpec}
//   - HAVING                     -> PlanFilter{Predicate: having expr, PredicateExpr: typed Expr}
//   - window functions           -> PlanWindow{Spec: "call[, call]"}
//   - SELECT list                -> PlanProject{Spec: "expr [AS alias], ...", Projection: []ProjectField}
//   - DISTINCT                   -> PlanDistinct
//   - ORDER BY + LIMIT           -> PlanTopK{Keys: "expr ASC, ...", SortKeys: []SortField, Limit, Offset}
//   - ORDER BY alone             -> PlanSort{Keys: "expr ASC, ...", SortKeys: []SortField}
//   - LIMIT/OFFSET without ORDER -> PlanSkip{Offset}, PlanLimit{Limit}
//   - UNION [ALL]                -> PlanUnion{Inputs: [left, right], Spec: "all"|"distinct"}
//   - INSERT/UPDATE/DELETE       -> PlanCommand{CmdName: "insert"|"update"|"delete",
//                                   Collection, AsField: alias, Command: &CommandSpec,
//                                   Spec: column list (insert) or "col = expr, ..." (update),
//                                   Args: "VALUES (...), ..." (insert values),
//                                   Input: select plan (insert select),
//                                   Predicate/PredicateExpr: WHERE expr,
//                                   Keys: RETURNING list}
//
// Expression strings come from canonicalSQLExpr (sql_parser.go), which renders
// the AST deterministically; `doc.age` is shorthand for `doc->>'age'` as
// documented, while JSON operators, casts, and SQL functions render in their
// normal SQL spelling. sqlExprToTyped maps SQL expressions into the typed Expr
// AST using Mongo-style $ operators/calls and SQL JSON/helper function calls
// (json_text/json_get/etc.) sharing one expression tree with the MQL frontend.
// Errors are typed *core.Error values: KindValidation with line/column/token
// details for syntax errors and KindUnsupported with a feature name for
// unsupported statements/grammar.

// ParseSQL parses SQL text into a logical plan.
func ParseSQL(sql string) (LogicalPlan, error) {
	stmt, err := parseSQLText(sql)
	if err != nil {
		return LogicalPlan{}, err
	}
	return lowerSQLStatement(stmt, newSQLLowerer())
}

type sqlLowerer struct {
	ctes       map[string]LogicalPlan
	currentCTE string
}

func newSQLLowerer() *sqlLowerer {
	return &sqlLowerer{ctes: make(map[string]LogicalPlan)}
}

func (l *sqlLowerer) child() *sqlLowerer {
	c := &sqlLowerer{
		ctes:       make(map[string]LogicalPlan, len(l.ctes)),
		currentCTE: l.currentCTE,
	}
	for k, v := range l.ctes {
		c.ctes[k] = v
	}
	return c
}

func wrapSQLPlan(prev LogicalPlan, next LogicalPlan) LogicalPlan {
	p := prev
	next.Input = &p
	if next.Collection == "" {
		next.Collection = prev.Collection
	}
	return next
}

func lowerSQLStatement(stmt sqlStatement, l *sqlLowerer) (LogicalPlan, error) {
	switch s := stmt.(type) {
	case *sqlQuery:
		return l.lowerQuery(s)
	case *sqlInsertStmt:
		return l.lowerInsert(s)
	case *sqlUpdateStmt:
		return l.lowerUpdate(s)
	case *sqlDeleteStmt:
		return l.lowerDelete(s)
	default:
		return LogicalPlan{}, core.Newf(core.KindInternal, "unknown SQL statement type %T", stmt)
	}
}

func (l *sqlLowerer) lowerQuery(q *sqlQuery) (LogicalPlan, error) {
	if q == nil {
		return LogicalPlan{}, core.Newf(core.KindValidation, "nil SQL query")
	}
	sub := l.child()
	if q.With != nil {
		if q.With.Recursive {
			return LogicalPlan{}, core.Newf(core.KindUnsupported, "WITH RECURSIVE is not supported")
		}
		for i := range q.With.CTEs {
			cte := &q.With.CTEs[i]
			if cte.Name == "" || cte.Query == nil {
				return LogicalPlan{}, core.Newf(core.KindValidation, "invalid common table expression in WITH clause")
			}
			if _, dup := sub.ctes[cte.Name]; dup {
				return LogicalPlan{}, core.Newf(core.KindValidation, "duplicate common table expression %q", cte.Name)
			}
			prev := sub.currentCTE
			sub.currentCTE = cte.Name
			plan, err := sub.lowerQuery(cte.Query)
			sub.currentCTE = prev
			if err != nil {
				return LogicalPlan{}, err
			}
			if len(cte.Columns) > 0 {
				// Column aliases on a CTE rename output columns; the placeholder
				// IR has no column-name binding yet, so preserve the select plan
				// as-is and document the alias list on the materialize node.
				inner := plan
				plan = LogicalPlan{Kind: PlanMaterialize, Spec: strings.Join(cte.Columns, ", "), Input: &inner}
			}
			sub.ctes[cte.Name] = plan
		}
	}
	plan, err := sub.lowerSelectCore(q.Select)
	if err != nil {
		return LogicalPlan{}, err
	}
	for _, arm := range q.Unions {
		right, err := sub.lowerSelectCore(arm.Body)
		if err != nil {
			return LogicalPlan{}, err
		}
		spec := "distinct"
		if arm.All {
			spec = "all"
		}
		union := LogicalPlan{
			Kind:   PlanUnion,
			Inputs: []LogicalPlan{plan, right},
			Spec:   spec,
		}
		if union.Collection == "" {
			union.Collection = plan.Collection
		}
		plan = union
	}
	return sub.applyOrderLimit(plan, q)
}

func (l *sqlLowerer) applyOrderLimit(plan LogicalPlan, q *sqlQuery) (LogicalPlan, error) {
	orderText := ""
	if len(q.OrderBy) > 0 {
		orderText = renderSQLOrderList(q.OrderBy)
	}
	sortKeys := sqlSortKeys(q.OrderBy)
	offset := uint64(0)
	if q.HasOffset {
		offset = q.Offset
	}
	switch {
	case q.HasLimit && orderText != "":
		node := LogicalPlan{Kind: PlanTopK, Keys: orderText, SortKeys: sortKeys, Limit: q.Limit}
		if offset > 0 {
			node.Offset = offset
		}
		return wrapSQLPlan(plan, node), nil
	case q.HasLimit:
		if offset > 0 {
			plan = wrapSQLPlan(plan, LogicalPlan{Kind: PlanSkip, Offset: offset})
		}
		return wrapSQLPlan(plan, LogicalPlan{Kind: PlanLimit, Limit: q.Limit}), nil
	case orderText != "":
		plan = wrapSQLPlan(plan, LogicalPlan{Kind: PlanSort, Keys: orderText, SortKeys: sortKeys})
		if offset > 0 {
			plan = wrapSQLPlan(plan, LogicalPlan{Kind: PlanSkip, Offset: offset})
		}
		return plan, nil
	case offset > 0:
		return wrapSQLPlan(plan, LogicalPlan{Kind: PlanSkip, Offset: offset}), nil
	default:
		return plan, nil
	}
}

func (l *sqlLowerer) lowerSelectCore(sel *sqlSelectCore) (LogicalPlan, error) {
	if sel == nil {
		return LogicalPlan{}, core.Newf(core.KindValidation, "nil SQL select")
	}
	plan, err := l.lowerFrom(sel)
	if err != nil {
		return LogicalPlan{}, err
	}
	if sel.Where != nil {
		plan = wrapSQLPlan(plan, LogicalPlan{
			Kind:          PlanFilter,
			Predicate:     canonicalSQLExpr(sel.Where),
			PredicateExpr: sqlExprToTyped(sel.Where),
		})
	}
	aggCalls := collectSQLAggregateCalls(sel.Items, sel.Having)
	aggs := make([]string, len(aggCalls))
	for i, c := range aggCalls {
		aggs[i] = canonicalSQLExpr(c)
	}
	windowCalls := collectSQLWindowCalls(sel.Items)
	if len(sel.GroupBy) > 0 || len(aggs) > 0 {
		groupParts := make([]string, len(sel.GroupBy))
		for i, g := range sel.GroupBy {
			groupParts[i] = canonicalSQLExpr(g)
		}
		plan = wrapSQLPlan(plan, LogicalPlan{
			Kind:           PlanAggregate,
			Group:          strings.Join(groupParts, ", "),
			Aggs:           aggs,
			GroupExpr:      sqlGroupExpr(sel.GroupBy),
			AggregateSpecs: sqlAggSpecs(aggCalls),
		})
	}
	if sel.Having != nil {
		plan = wrapSQLPlan(plan, LogicalPlan{
			Kind:          PlanFilter,
			Predicate:     canonicalSQLExpr(sel.Having),
			PredicateExpr: sqlExprToTyped(sel.Having),
		})
	}
	if len(windowCalls) > 0 {
		plan = wrapSQLPlan(plan, LogicalPlan{Kind: PlanWindow, Spec: strings.Join(windowCalls, ", ")})
	}
	plan = wrapSQLPlan(plan, LogicalPlan{
		Kind:       PlanProject,
		Spec:       renderSQLSelectItems(sel.Items),
		Projection: sqlProjectionFields(sel.Items),
	})
	if sel.Distinct {
		plan = wrapSQLPlan(plan, LogicalPlan{Kind: PlanDistinct})
	}
	return plan, nil
}

func (l *sqlLowerer) lowerFrom(sel *sqlSelectCore) (LogicalPlan, error) {
	var plan LogicalPlan
	if sel.From == nil {
		// Constant SELECT without FROM (docs/SQL_FRONTEND.md §5): represented as
		// a zero-collection Scan sentinel feeding the Project.
		plan = LogicalPlan{Kind: PlanScan, Collection: ""}
	} else {
		p, _, _, err := l.lowerTableRef(sel.From)
		if err != nil {
			return LogicalPlan{}, err
		}
		plan = p
	}
	for _, j := range sel.Joins {
		next, err := l.lowerJoin(plan, j)
		if err != nil {
			return LogicalPlan{}, err
		}
		plan = next
	}
	return plan, nil
}

// lowerTableRef returns the plan for a table reference, whether it is a plain
// collection scan (isCollection=true, name set) or a derived/CTE/unnest source.
func (l *sqlLowerer) lowerTableRef(ref *sqlTableRef) (plan LogicalPlan, isCollection bool, name string, err error) {
	if ref == nil {
		return LogicalPlan{}, false, "", core.Newf(core.KindValidation, "nil SQL table reference")
	}
	switch ref.Kind {
	case sqlTableCollection:
		if l.currentCTE != "" && ref.Name == l.currentCTE {
			e := core.Newf(core.KindUnsupported, "WITH RECURSIVE: recursive common table expression reference %q is not supported at line %d, column %d", ref.Name, ref.pos.line, ref.pos.col)
			e.Details = map[string]string{
				"feature": "WITH RECURSIVE",
				"line":    strconv.Itoa(ref.pos.line),
				"column":  strconv.Itoa(ref.pos.col),
				"token":   ref.pos.display(),
			}
			return LogicalPlan{}, false, "", e
		}
		if ctePlan, ok := l.ctes[ref.Name]; ok {
			p := ctePlan
			if ref.Alias != "" {
				return wrapSQLPlan(p, LogicalPlan{Kind: PlanMaterialize, Spec: ref.Name, AsField: ref.Alias}), false, ref.Name, nil
			}
			return p, false, ref.Name, nil
		}
		return LogicalPlan{Kind: PlanScan, Collection: ref.Name, AsField: ref.Alias}, true, ref.Name, nil
	case sqlTableSubquery:
		sub, err := l.lowerQuery(ref.Subquery)
		if err != nil {
			return LogicalPlan{}, false, "", err
		}
		return LogicalPlan{Kind: PlanMaterialize, Spec: "subquery", AsField: ref.Alias, Input: &sub}, false, "", nil
	case sqlTableUnnest:
		return LogicalPlan{Kind: PlanUnwind, Path: canonicalSQLExpr(ref.Unnest), AsField: ref.Alias}, false, "", nil
	default:
		return LogicalPlan{}, false, "", core.Newf(core.KindValidation, "unsupported SQL table reference kind %d", ref.Kind)
	}
}

func (l *sqlLowerer) lowerJoin(left LogicalPlan, j sqlJoin) (LogicalPlan, error) {
	rightPlan, isCollection, name, err := l.lowerTableRef(j.Ref)
	if err != nil {
		return LogicalPlan{}, err
	}
	pred := ""
	var joinPred Expr
	if j.On != nil {
		pred = canonicalSQLExpr(j.On)
		joinPred = sqlExprToTyped(j.On)
	}
	as := j.Ref.Alias
	if as == "" {
		if name != "" {
			if i := strings.LastIndexByte(name, '.'); i >= 0 {
				as = name[i+1:]
			} else {
				as = name
			}
		} else {
			as = "subquery"
		}
	}
	node := LogicalPlan{
		Kind:      PlanLookup,
		AsField:   as,
		Predicate: pred,
		Spec:      j.Kind,
	}
	if isCollection {
		node.RightCollection = name
	} else {
		// Right side is a derived relation (subquery, CTE, or unnest): keep the
		// plan in Inputs (same convention as MQL $lookup pipeline form). The
		// right collection name falls back to the alias so ValidatePlan and
		// JoinSpec stay well-formed.
		if name != "" {
			node.RightCollection = name
		} else {
			node.RightCollection = as
		}
		node.Inputs = []LogicalPlan{rightPlan}
	}
	node.Join = &JoinSpec{
		RightCollection: node.RightCollection,
		AsField:         as,
		Predicate:       joinPred,
	}
	return wrapSQLPlan(left, node), nil
}

func (l *sqlLowerer) lowerInsert(s *sqlInsertStmt) (LogicalPlan, error) {
	plan := LogicalPlan{
		Kind:       PlanCommand,
		CmdName:    "insert",
		Collection: s.Table,
	}
	if len(s.Columns) > 0 {
		cols := make([]string, len(s.Columns))
		for i, c := range s.Columns {
			cols[i] = sqlFormatIdentPart(c)
		}
		plan.Spec = "(" + strings.Join(cols, ", ") + ")"
	}
	if s.Query != nil {
		sub, err := l.lowerQuery(s.Query)
		if err != nil {
			return LogicalPlan{}, err
		}
		plan.Input = &sub
	} else if len(s.Values) > 0 {
		rows := make([]string, len(s.Values))
		for i, row := range s.Values {
			rows[i] = "(" + renderSQLExprList(row) + ")"
		}
		plan.Args = "VALUES " + strings.Join(rows, ", ")
	} else {
		return LogicalPlan{}, core.Newf(core.KindValidation, "INSERT requires VALUES or SELECT")
	}
	if len(s.Returning) > 0 {
		plan.Keys = renderSQLSelectItems(s.Returning)
	}
	plan.Command = &CommandSpec{CmdName: "insert", Args: sqlInsertCommandArgs(s)}
	return plan, nil
}

func (l *sqlLowerer) lowerUpdate(s *sqlUpdateStmt) (LogicalPlan, error) {
	plan := LogicalPlan{
		Kind:       PlanCommand,
		CmdName:    "update",
		Collection: s.Table,
		AsField:    s.Alias,
	}
	if len(s.Sets) == 0 {
		return LogicalPlan{}, core.Newf(core.KindValidation, "UPDATE requires at least one SET assignment")
	}
	sets := make([]string, len(s.Sets))
	for i, a := range s.Sets {
		sets[i] = sqlIdentText(a.Column) + " = " + canonicalSQLExpr(a.Expr)
	}
	plan.Spec = strings.Join(sets, ", ")
	if s.Where != nil {
		plan.Predicate = canonicalSQLExpr(s.Where)
		plan.PredicateExpr = sqlExprToTyped(s.Where)
	}
	if len(s.Returning) > 0 {
		plan.Keys = renderSQLSelectItems(s.Returning)
	}
	plan.Command = &CommandSpec{CmdName: "update", Args: sqlUpdateCommandArgs(s)}
	return plan, nil
}

func (l *sqlLowerer) lowerDelete(s *sqlDeleteStmt) (LogicalPlan, error) {
	plan := LogicalPlan{
		Kind:       PlanCommand,
		CmdName:    "delete",
		Collection: s.Table,
		AsField:    s.Alias,
	}
	if s.Where != nil {
		plan.Predicate = canonicalSQLExpr(s.Where)
		plan.PredicateExpr = sqlExprToTyped(s.Where)
	}
	if len(s.Returning) > 0 {
		plan.Keys = renderSQLSelectItems(s.Returning)
	}
	plan.Command = &CommandSpec{CmdName: "delete", Args: sqlDeleteCommandArgs(s)}
	return plan, nil
}

// --- SQL AST -> typed Expr IR ---

func normalizeSQLJSONPath(path string) string {
	p := strings.TrimSpace(path)
	p = strings.TrimPrefix(p, "$")
	p = strings.TrimPrefix(p, ".")
	return p
}

func sqlStaticJSONPath(e sqlExpr) (string, bool) {
	lit, ok := e.(*sqlLiteral)
	if !ok || lit.Val.Kind != core.KindString {
		return "", false
	}
	p := normalizeSQLJSONPath(lit.Val.Str)
	if p == "" {
		return "", false
	}
	return p, true
}

func sqlJSONPathExpr(e sqlExpr) Expr {
	if p, ok := sqlStaticJSONPath(e); ok {
		return NewLiteral(core.Value{Kind: core.KindString, Str: p})
	}
	return sqlExprToTyped(e)
}

func sqlCastFuncName(typ string) string {
	base := strings.ToUpper(strings.TrimSpace(typ))
	if i := strings.IndexByte(base, '('); i >= 0 {
		base = base[:i]
	}
	switch base {
	case "INT", "INTEGER":
		return "$toInt"
	case "BIGINT", "SMALLINT":
		return "$toLong"
	case "DOUBLE", "DOUBLE PRECISION", "FLOAT", "REAL":
		return "$toDouble"
	case "DECIMAL", "NUMERIC":
		return "$toDecimal"
	case "BOOLEAN", "BOOL":
		return "$toBool"
	case "TEXT", "VARCHAR", "CHAR", "CHARACTER VARYING":
		return "$toString"
	case "DATE", "TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE", "TIME":
		return "$toDate"
	default:
		return "$convert"
	}
}

func sqlBinaryOpName(op string) string {
	switch strings.ToUpper(op) {
	case "AND":
		return "$and"
	case "OR":
		return "$or"
	case "=":
		return "$eq"
	case "<>":
		return "$ne"
	case "<":
		return "$lt"
	case "<=":
		return "$lte"
	case ">":
		return "$gt"
	case ">=":
		return "$gte"
	case "+":
		return "$add"
	case "-":
		return "$subtract"
	case "*":
		return "$multiply"
	case "/":
		return "$divide"
	case "%":
		return "$mod"
	case "||":
		return "$concat"
	case "AT TIME ZONE":
		return "$atTimeZone"
	default:
		return op
	}
}

func sqlAggRefName(low string) string {
	switch low {
	case "count":
		return "$count"
	case "sum":
		return "$sum"
	case "avg":
		return "$avg"
	case "min":
		return "$min"
	case "max":
		return "$max"
	case "string_agg":
		return "$stringAgg"
	case "array_agg":
		return "$arrayAgg"
	case "stddev_pop", "stddev":
		return "$stdDevPop"
	case "stddev_samp":
		return "$stdDevSamp"
	case "variance", "var_pop":
		return "$variance"
	case "percentile_cont", "percentile_disc":
		return "$percentile"
	case "bool_and":
		return "$boolAnd"
	case "bool_or":
		return "$boolOr"
	case "median":
		return "$median"
	default:
		return "$" + low
	}
}

func sqlTypedArgs(args []sqlExpr) []Expr {
	out := make([]Expr, len(args))
	for i, a := range args {
		out[i] = sqlExprToTyped(a)
	}
	return out
}

func sqlExprToTyped(e sqlExpr) Expr {
	if e == nil {
		return nil
	}
	switch x := e.(type) {
	case *sqlLiteral:
		return NewLiteral(x.Val)
	case *sqlIdent:
		parts := x.Parts
		switch {
		case len(parts) == 1:
			if parts[0] == "doc" {
				return NewVariable("ROOT")
			}
			return NewFieldPath(parts[0])
		case parts[0] == "doc":
			return NewCall("json_text", NewFieldPath(strings.Join(parts[1:], ".")))
		case len(parts) >= 2 && parts[1] == "doc":
			base := NewVariable(parts[0] + ".doc")
			if len(parts) == 2 {
				return base
			}
			return NewCall("json_text", base, sqlJSONPathExpr(&sqlLiteral{Val: core.Value{Kind: core.KindString, Str: strings.Join(parts[2:], ".")}}))
		default:
			// alias.field shorthand: field text on the alias's document.
			return NewCall("json_text", NewVariable(parts[0]+".doc"),
				NewLiteral(core.Value{Kind: core.KindString, Str: strings.Join(parts[1:], ".")}))
		}
	case *sqlBinary:
		return NewBinary(sqlBinaryOpName(x.Op), sqlExprToTyped(x.L), sqlExprToTyped(x.R))
	case *sqlUnary:
		op := "$neg"
		switch {
		case strings.EqualFold(x.Op, "NOT"):
			op = "$not"
		case x.Op == "+":
			op = "$pos"
		}
		return NewUnary(op, sqlExprToTyped(x.X))
	case *sqlIsNull:
		op := "$eq"
		if x.Not {
			op = "$ne"
		}
		return NewBinary(op, sqlExprToTyped(x.X), NewLiteral(core.Value{Kind: core.KindNull}))
	case *sqlIsBool:
		op := "$eq"
		if x.Not {
			op = "$ne"
		}
		return NewBinary(op, sqlExprToTyped(x.X), NewLiteral(core.Value{Kind: core.KindBool, Bool: x.Val}))
	case *sqlIn:
		left := sqlExprToTyped(x.X)
		elems := sqlTypedArgs(x.List)
		call := NewCall("$in", left, NewArray(elems...))
		if x.Not {
			return NewUnary("$not", call)
		}
		return call
	case *sqlBetween:
		left := sqlExprToTyped(x.X)
		cond := NewBinary("$and",
			NewBinary("$gte", left, sqlExprToTyped(x.Lo)),
			NewBinary("$lte", left, sqlExprToTyped(x.Hi)))
		if x.Not {
			return NewUnary("$not", cond)
		}
		return cond
	case *sqlLike:
		name := "like"
		if x.Op == "ILIKE" {
			name = "ilike"
		}
		args := []Expr{sqlExprToTyped(x.X), sqlExprToTyped(x.Pat)}
		if x.Escape != nil {
			args = append(args, sqlExprToTyped(x.Escape))
		}
		call := NewCall(name, args...)
		if x.Not {
			return NewUnary("$not", call)
		}
		return call
	case *sqlCast:
		return NewCall(sqlCastFuncName(x.Type), sqlExprToTyped(x.X))
	case *sqlJsonOp:
		name := "json_get"
		if x.Text {
			name = "json_text"
		}
		if id, ok := x.X.(*sqlIdent); ok && len(id.Parts) > 0 && id.Parts[0] == "doc" {
			if p, ok := sqlStaticJSONPath(x.Path); ok {
				field := NewFieldPath(p)
				if !x.Text {
					return field
				}
				return NewCall("json_text", field)
			}
		}
		return NewCall(name, sqlExprToTyped(x.X), sqlJSONPathExpr(x.Path))
	case *sqlExtract:
		return NewCall("extract", NewLiteral(core.Value{Kind: core.KindString, Str: x.Field}), sqlExprToTyped(x.X))
	case *sqlCall:
		return sqlCallToTyped(x)
	case *sqlCase:
		sw := Switch{}
		var base Expr
		if x.Base != nil {
			base = sqlExprToTyped(x.Base)
		}
		for _, w := range x.Whens {
			cond := sqlExprToTyped(w.Cond)
			if base != nil {
				cond = NewBinary("$eq", base, cond)
			}
			sw.Branches = append(sw.Branches, SwitchBranch{Case: cond, Then: sqlExprToTyped(w.Then)})
		}
		if x.Else != nil {
			sw.Default = sqlExprToTyped(x.Else)
		}
		return sw
	}
	return nil
}

func sqlCallToTyped(x *sqlCall) Expr {
	low := strings.ToLower(x.Name)
	args := sqlTypedArgs(x.Args)
	if x.Over != nil {
		return NewCall(low, args...)
	}
	if isSQLAggregateName(low) {
		agg := AggRef{Name: sqlAggRefName(low), Args: args, Distinct: x.Distinct}
		if x.Filter != nil {
			return NewCall("$filterAgg", agg, sqlExprToTyped(x.Filter))
		}
		return agg
	}
	switch low {
	case "coalesce":
		return NewIfNull(args...)
	case "nullif":
		if len(args) >= 2 {
			return Cond{
				If:   NewBinary("$eq", args[0], args[1]),
				Then: NewLiteral(core.Value{Kind: core.KindNull}),
				Else: args[0],
			}
		}
	}
	return NewCall(low, args...)
}

func isValidSQLPath(path string) bool {
	if strings.TrimSpace(path) == "" {
		return false
	}
	p, err := codec.ParsePath(path)
	if err != nil {
		return false
	}
	return !p.Wildcard && len(p.Segments) > 0
}

func sqlOutputPath(e sqlExpr) string {
	switch x := e.(type) {
	case *sqlIdent:
		if len(x.Parts) == 1 {
			return x.Parts[0]
		}
		if x.Parts[0] == "doc" && len(x.Parts) > 1 {
			return strings.Join(x.Parts[1:], ".")
		}
	case *sqlJsonOp:
		if p, ok := sqlStaticJSONPath(x.Path); ok {
			return p
		}
	case *sqlCast:
		return sqlOutputPath(x.X)
	}
	return ""
}

func sqlProjectionFields(items []sqlSelectItem) []ProjectField {
	for _, it := range items {
		if it.Star {
			// Wildcard projection cannot be represented as a validated field
			// path; the legacy Spec field carries "*" / "alias.*".
			return nil
		}
	}
	out := make([]ProjectField, 0, len(items))
	for _, it := range items {
		pf := ProjectField{Expr: sqlExprToTyped(it.Expr)}
		path := ""
		if it.HasAlias {
			path = it.Alias
		} else {
			path = sqlOutputPath(it.Expr)
		}
		if isValidSQLPath(path) {
			pf.Path = path
		}
		out = append(out, pf)
	}
	return out
}

func sqlOrderPath(e sqlExpr) string {
	switch x := e.(type) {
	case *sqlIdent:
		if len(x.Parts) == 1 {
			return x.Parts[0]
		}
		if x.Parts[0] == "doc" && len(x.Parts) > 1 {
			return strings.Join(x.Parts[1:], ".")
		}
		return strings.Join(x.Parts, ".")
	case *sqlJsonOp:
		if p, ok := sqlStaticJSONPath(x.Path); ok {
			return p
		}
	case *sqlCast:
		return sqlOrderPath(x.X)
	}
	return ""
}

func sqlSortKeys(orders []sqlOrder) []SortField {
	if len(orders) == 0 {
		return nil
	}
	out := make([]SortField, 0, len(orders))
	for _, o := range orders {
		path := sqlOrderPath(o.Expr)
		if !isValidSQLPath(path) {
			return nil
		}
		out = append(out, SortField{Path: path, Descending: o.Desc})
	}
	return out
}

func sqlGroupExpr(exprs []sqlExpr) Expr {
	if len(exprs) == 0 {
		return nil
	}
	if len(exprs) == 1 {
		return sqlExprToTyped(exprs[0])
	}
	return NewArray(sqlTypedArgs(exprs)...)
}

func sqlAggSpecs(calls []*sqlCall) []AggSpec {
	out := make([]AggSpec, 0, len(calls))
	for _, c := range calls {
		low := strings.ToLower(c.Name)
		args := sqlTypedArgs(c.Args)
		spec := AggSpec{Name: sqlAggRefName(low), Args: args, Distinct: c.Distinct}
		if len(args) == 1 {
			spec.Expr = args[0]
		}
		out = append(out, spec)
	}
	return out
}

// --- DML command argument documents (typed CommandSpec.Args) ---

func sqlStringArrayValue(items []string) core.Value {
	arr := make([]core.Value, len(items))
	for i, s := range items {
		arr[i] = core.Value{Kind: core.KindString, Str: s}
	}
	return core.Value{Kind: core.KindArray, Array: arr}
}

func sqlReturningStrings(items []sqlSelectItem) []string {
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = renderSQLSelectItem(it)
	}
	return out
}

func sqlInsertCommandArgs(s *sqlInsertStmt) core.Document {
	d := core.Document{}
	if len(s.Columns) > 0 {
		d = append(d, core.Field{Key: "columns", Value: sqlStringArrayValue(s.Columns)})
	}
	if len(s.Values) > 0 {
		rows := make([]core.Value, len(s.Values))
		for i, row := range s.Values {
			cells := make([]string, len(row))
			for j, e := range row {
				cells[j] = canonicalSQLExpr(e)
			}
			rows[i] = sqlStringArrayValue(cells)
		}
		d = append(d, core.Field{Key: "values", Value: core.Value{Kind: core.KindArray, Array: rows}})
	}
	if s.Query != nil {
		d = append(d, core.Field{Key: "select", Value: core.Value{Kind: core.KindBool, Bool: true}})
	}
	if len(s.Returning) > 0 {
		d = append(d, core.Field{Key: "returning", Value: sqlStringArrayValue(sqlReturningStrings(s.Returning))})
	}
	return d
}

func sqlUpdateCommandArgs(s *sqlUpdateStmt) core.Document {
	d := core.Document{}
	assignments := make([]core.Value, len(s.Sets))
	for i, a := range s.Sets {
		ad := core.Document{
			{Key: "column", Value: core.Value{Kind: core.KindString, Str: sqlIdentText(a.Column)}},
			{Key: "expression", Value: core.Value{Kind: core.KindString, Str: canonicalSQLExpr(a.Expr)}},
		}
		assignments[i] = core.Value{Kind: core.KindDocument, Doc: ad}
	}
	d = append(d, core.Field{Key: "assignments", Value: core.Value{Kind: core.KindArray, Array: assignments}})
	if len(s.Returning) > 0 {
		d = append(d, core.Field{Key: "returning", Value: sqlStringArrayValue(sqlReturningStrings(s.Returning))})
	}
	return d
}

func sqlDeleteCommandArgs(s *sqlDeleteStmt) core.Document {
	d := core.Document{}
	if len(s.Returning) > 0 {
		d = append(d, core.Field{Key: "returning", Value: sqlStringArrayValue(sqlReturningStrings(s.Returning))})
	}
	return d
}

// --- aggregation/window discovery ---

func isSQLAggregateName(name string) bool {
	switch strings.ToLower(name) {
	case "count", "sum", "avg", "min", "max", "string_agg", "array_agg",
		"stddev_pop", "stddev", "stddev_samp", "variance", "var_pop",
		"percentile_cont", "percentile_disc", "bool_and", "bool_or", "median":
		return true
	}
	return false
}

func collectSQLAggregateCalls(items []sqlSelectItem, having sqlExpr) []*sqlCall {
	var out []*sqlCall
	seen := map[string]bool{}
	var add func(e sqlExpr)
	add = func(e sqlExpr) {
		if e == nil {
			return
		}
		switch x := e.(type) {
		case *sqlCall:
			if x.Over != nil {
				for _, a := range x.Args {
					add(a)
				}
				return
			}
			if isSQLAggregateName(x.Name) {
				s := canonicalSQLExpr(x)
				if !seen[s] {
					seen[s] = true
					out = append(out, x)
				}
			}
			for _, a := range x.Args {
				add(a)
			}
			add(x.Filter)
		case *sqlBinary:
			add(x.L)
			add(x.R)
		case *sqlUnary:
			add(x.X)
		case *sqlIsNull:
			add(x.X)
		case *sqlIsBool:
			add(x.X)
		case *sqlIn:
			add(x.X)
			for _, a := range x.List {
				add(a)
			}
		case *sqlBetween:
			add(x.X)
			add(x.Lo)
			add(x.Hi)
		case *sqlLike:
			add(x.X)
			add(x.Pat)
			add(x.Escape)
		case *sqlCast:
			add(x.X)
		case *sqlJsonOp:
			add(x.X)
			add(x.Path)
		case *sqlExtract:
			add(x.X)
		case *sqlCase:
			add(x.Base)
			for _, w := range x.Whens {
				add(w.Cond)
				add(w.Then)
			}
			add(x.Else)
		}
	}
	for _, it := range items {
		if !it.Star {
			add(it.Expr)
		}
	}
	add(having)
	return out
}

func collectSQLAggregates(items []sqlSelectItem, having sqlExpr) []string {
	calls := collectSQLAggregateCalls(items, having)
	out := make([]string, len(calls))
	for i, c := range calls {
		out[i] = canonicalSQLExpr(c)
	}
	return out
}

func collectSQLWindowCalls(items []sqlSelectItem) []string {
	var out []string
	seen := map[string]bool{}
	var walk func(e sqlExpr)
	walk = func(e sqlExpr) {
		if e == nil {
			return
		}
		switch x := e.(type) {
		case *sqlCall:
			if x.Over != nil {
				s := canonicalSQLExpr(x)
				if !seen[s] {
					seen[s] = true
					out = append(out, s)
				}
				for _, a := range x.Args {
					walk(a)
				}
				return
			}
			for _, a := range x.Args {
				walk(a)
			}
			walk(x.Filter)
		case *sqlBinary:
			walk(x.L)
			walk(x.R)
		case *sqlUnary:
			walk(x.X)
		case *sqlCase:
			walk(x.Base)
			for _, w := range x.Whens {
				walk(w.Cond)
				walk(w.Then)
			}
			walk(x.Else)
		case *sqlCast:
			walk(x.X)
		case *sqlJsonOp:
			walk(x.X)
		case *sqlIsNull:
			walk(x.X)
		case *sqlIn:
			walk(x.X)
			for _, a := range x.List {
				walk(a)
			}
		case *sqlBetween:
			walk(x.X)
			walk(x.Lo)
			walk(x.Hi)
		case *sqlLike:
			walk(x.X)
			walk(x.Pat)
		}
	}
	for _, it := range items {
		if !it.Star {
			walk(it.Expr)
		}
	}
	return out
}
