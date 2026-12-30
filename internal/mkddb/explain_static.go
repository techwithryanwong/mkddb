package mkddb

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// staticExplainTable is one base-table entry in the non-executing EXPLAIN
// descriptor used for relational/general query shapes.
type staticExplainTable struct {
	Table         string
	Alias         string
	AccessType    string
	AccessDetail  string
	EstimatedRows float64
	StatsUsed     bool
	Pushed        []string
}

// staticSelectExplain is a query-plan descriptor assembled purely from the
// parsed AST, planner metadata and ANALYZE statistics. It never scans rows.
type staticSelectExplain struct {
	Tables        []staticExplainTable
	Pushed        []string
	GroupBy       []string
	OrderBy       []string
	Having        string
	Limit         string
	Offset        string
	Distinct      bool
	Unions        int
	CTEs          int
	Windows       int
	EstimatedRows float64
	Strategy      string
}

type staticExplainLeaf struct {
	table     string
	alias     string
	schema    *Schema
	isCTE     bool
	isView    bool
	tableFunc bool
}

func collectStaticCTENames(w *query.WithClause, out map[string]bool) {
	if w == nil {
		return
	}
	for _, c := range w.CTEs {
		name := strings.ToLower(cleanTableToken(c.Name))
		if name != "" {
			out[name] = true
		}
		if c.Query != nil {
			collectStaticCTENames(c.Query.With, out)
		}
	}
}

func (db *DB) collectStaticLeaves(te query.TableExpr, ctes map[string]bool, out *[]staticExplainLeaf) {
	if te == nil {
		return
	}
	switch x := te.(type) {
	case *query.TableName:
		name := strings.ToLower(cleanTableToken(x.Name))
		alias := name
		if x.HasAlias && strings.TrimSpace(x.Alias) != "" {
			alias = strings.ToLower(cleanTableToken(x.Alias))
		}
		leaf := staticExplainLeaf{table: name, alias: alias}
		if ctes[name] {
			leaf.isCTE = true
		} else if _, ok := db.views[name]; ok {
			leaf.isView = true
		} else if t := db.tableOrNil(name); t != nil {
			leaf.schema = t.Schema
		}
		*out = append(*out, leaf)
	case *query.JoinedTable:
		db.collectStaticLeaves(x.Left, ctes, out)
		db.collectStaticLeaves(x.Right, ctes, out)
	case *query.DerivedTable:
		if x.Query != nil {
			innerCTEs := make(map[string]bool, len(ctes))
			for k, v := range ctes {
				innerCTEs[k] = v
			}
			collectStaticCTENames(x.Query.With, innerCTEs)
			db.collectStaticLeaves(x.Query.From, innerCTEs, out)
		}
	case *query.TableFunction:
		name := strings.ToLower(cleanTableToken(x.Name))
		alias := name
		if x.HasAlias && strings.TrimSpace(x.Alias) != "" {
			alias = strings.ToLower(cleanTableToken(x.Alias))
		}
		*out = append(*out, staticExplainLeaf{table: name, alias: alias, tableFunc: true})
	}
}

func collectJoinOnConjuncts(te query.TableExpr, out *[]query.Expr) {
	switch x := te.(type) {
	case *query.JoinedTable:
		collectJoinOnConjuncts(x.Left, out)
		collectJoinOnConjuncts(x.Right, out)
		if x.On != nil {
			*out = append(*out, flattenAnd(x.On)...)
		}
	}
}

// resolveStaticExprRefs resolves all column references in e to leaf indexes.
// It returns ok=false for constructs that cannot be classified (ambiguous or
// unknown qualifiers/columns, subqueries, variables, stars, etc.).
func resolveStaticExprRefs(e query.Expr, leaves []staticExplainLeaf, aliasIdx map[string]int) (map[int]bool, bool) {
	refs := map[int]bool{}
	ok := true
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
				idx, found := aliasIdx[q]
				if !found || idx < 0 {
					ok = false
					return
				}
				refs[idx] = true
				return
			}
			owner := -1
			for i, l := range leaves {
				if l.schema != nil && l.schema.ColumnIndex(v.Name) >= 0 {
					if owner >= 0 && owner != i {
						ok = false
						return
					}
					owner = i
				}
			}
			if owner < 0 {
				ok = false
				return
			}
			refs[owner] = true
		case *query.UnaryExpr:
			walk(v.X)
		case *query.BinaryExpr:
			walk(v.Left)
			walk(v.Right)
		case *query.BetweenExpr:
			walk(v.X)
			walk(v.Low)
			walk(v.High)
		case *query.InExpr:
			if v.Query != nil {
				ok = false
				return
			}
			walk(v.X)
			for _, it := range v.List {
				walk(it)
			}
		case *query.IsNullExpr:
			walk(v.X)
		case *query.LikeExpr:
			walk(v.X)
			walk(v.Pattern)
			walk(v.Escape)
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
		case *query.CastExpr:
			walk(v.X)
		case *query.CollateExpr:
			walk(v.X)
		case *query.IntervalExpr:
			walk(v.Value)
		case *query.ExtractExpr:
			walk(v.X)
		case *query.TrimExpr:
			walk(v.X)
			walk(v.Rem)
		case *query.PositionExpr:
			walk(v.Substr)
			walk(v.Str)
		case *query.FuncCall:
			if v.Over != nil {
				// Window functions are not pushed to table scans.
				ok = false
				return
			}
			for _, a := range v.Args {
				walk(a)
			}
		case *query.TupleExpr:
			for _, it := range v.Values {
				walk(it)
			}
		case *query.RowExpr:
			for _, it := range v.Values {
				walk(it)
			}
		default:
			ok = false
		}
	}
	walk(e)
	return refs, ok
}

func explainExprString(e query.Expr) string {
	if e == nil {
		return ""
	}
	if s, err := exprSQL(e); err == nil {
		return s
	}
	return fmt.Sprintf("<%T>", e)
}

func explainOrderItemString(o query.OrderItem, withDirection bool) string {
	s := strings.TrimSpace(o.Column)
	if o.Expr != nil {
		if rendered := explainExprString(o.Expr); rendered != "" {
			s = rendered
		}
	}
	if s == "" {
		return ""
	}
	if withDirection && o.Desc {
		s += " DESC"
	}
	return s
}

func explainLimitString(limit *int64, expr query.Expr, params []any) string {
	if limit != nil {
		return strconv.FormatInt(*limit, 10)
	}
	if expr == nil {
		return ""
	}
	if v, err := evalConst(expr, params); err == nil {
		if i, ok := asInt(v); ok {
			return strconv.FormatInt(i, 10)
		}
	}
	if s, err := exprSQL(expr); err == nil {
		return s
	}
	return ""
}

func (db *DB) describeStaticSelect(sel *query.Select, params []any) *staticSelectExplain {
	desc := &staticSelectExplain{Strategy: "fallback"}
	if sel == nil {
		desc.EstimatedRows = 1
		return desc
	}
	if _, ok := db.cteDateAggShape(sel); ok {
		desc.Strategy = "cte_date_series_hash_agg"
	} else if db.cteTopKShape(sel) {
		desc.Strategy = "cte_stream_topk"
	}
	ctes := map[string]bool{}
	collectStaticCTENames(sel.With, ctes)
	var leaves []staticExplainLeaf
	if sel.From != nil {
		db.collectStaticLeaves(sel.From, ctes, &leaves)
	} else if sel.Table != "" {
		db.collectStaticLeaves(&query.TableName{Name: sel.Table}, ctes, &leaves)
	}
	aliasIdx := make(map[string]int, len(leaves))
	for i := range leaves {
		alias := leaves[i].alias
		if alias == "" {
			continue
		}
		if prev, exists := aliasIdx[alias]; exists && prev != i {
			aliasIdx[alias] = -1
			continue
		}
		aliasIdx[alias] = i
	}

	leafPreds := make([][]query.Expr, len(leaves))
	assignPred := func(conj query.Expr, singleTable bool) {
		if len(leaves) == 0 {
			return
		}
		if singleTable && len(leaves) == 1 {
			leafPreds[0] = append(leafPreds[0], conj)
			return
		}
		refs, ok := resolveStaticExprRefs(conj, leaves, aliasIdx)
		if !ok || len(refs) != 1 {
			return
		}
		for idx := range refs {
			if idx >= 0 && idx < len(leaves) {
				leafPreds[idx] = append(leafPreds[idx], conj)
			}
		}
	}
	for _, conj := range flattenAnd(sel.Where) {
		assignPred(conj, true)
	}
	var onConds []query.Expr
	collectJoinOnConjuncts(sel.From, &onConds)
	for _, conj := range onConds {
		assignPred(conj, false)
	}

	singleTable := len(leaves) == 1
	seenPushed := map[string]bool{}
	for i := range leaves {
		leaf := &leaves[i]
		info := staticExplainTable{Table: leaf.table, Alias: leaf.alias}
		for _, conj := range leafPreds[i] {
			if s := explainExprString(conj); s != "" {
				info.Pushed = append(info.Pushed, s)
				if !seenPushed[s] {
					seenPushed[s] = true
					desc.Pushed = append(desc.Pushed, s)
				}
			}
		}
		var plan *Plan
		switch {
		case leaf.tableFunc:
			info.AccessType = "table_function"
		case leaf.isCTE:
			info.AccessType = "cte"
		case leaf.isView:
			info.AccessType = "view"
		case leaf.schema == nil:
			info.AccessType = "ALL"
		default:
			whereExpr := exprAndAll(leafPreds[i])
			if singleTable && whereExpr == nil && sel.Where != nil {
				whereExpr = sel.Where
			}
			fake := &query.Select{Table: leaf.table, Star: true, Where: whereExpr}
			if p, err := db.planSelectParams(fake, params); err == nil && p != nil {
				plan = p
				info.AccessType = planKindName(p.Kind)
				info.AccessDetail = p.Explain(params)
				info.StatsUsed = p.StatsUsed
			} else {
				info.AccessType = "ALL"
			}
		}
		if st := db.stats[strings.ToLower(leaf.table)]; st != nil {
			info.StatsUsed = true
			if plan != nil && plan.StatsUsed {
				info.EstimatedRows = float64(plan.EstimatedRows)
			} else {
				info.EstimatedRows = float64(st.RowCount)
			}
		} else if t := db.tableOrNil(leaf.table); t != nil {
			info.EstimatedRows = float64(t.SlotCount())
		} else if !leaf.isCTE && !leaf.isView && !leaf.tableFunc {
			info.EstimatedRows = 1000
		}
		desc.Tables = append(desc.Tables, info)
	}
	if len(desc.Tables) == 0 {
		desc.EstimatedRows = 1
	} else {
		est := 1.0
		for _, t := range desc.Tables {
			est *= t.EstimatedRows
			if est > 1e18 {
				est = 1e18
				break
			}
		}
		desc.EstimatedRows = est
	}

	for _, g := range sel.GroupBy {
		if s := explainOrderItemString(g, true); s != "" {
			desc.GroupBy = append(desc.GroupBy, s)
		}
	}
	for _, o := range sel.OrderBy {
		if s := explainOrderItemString(o, true); s != "" {
			desc.OrderBy = append(desc.OrderBy, s)
		}
	}
	desc.Having = explainExprString(sel.Having)
	desc.Limit = explainLimitString(sel.Limit, sel.LimitExpr, params)
	desc.Offset = explainLimitString(sel.Offset, sel.OffsetExpr, params)
	for _, m := range sel.Modifiers {
		if strings.EqualFold(m, "DISTINCT") || strings.EqualFold(m, "DISTINCTROW") {
			desc.Distinct = true
		}
	}
	desc.Unions = len(sel.Unions)
	if sel.With != nil {
		desc.CTEs = len(sel.With.CTEs)
	}
	desc.Windows = len(sel.Window)
	var winCalls []*query.FuncCall
	for _, it := range sel.Items {
		collectWindowFuncs(it.Expr, &winCalls)
	}
	desc.Windows += len(winCalls)
	return desc
}

func (d *staticSelectExplain) summary() string {
	var b strings.Builder
	strategy := d.Strategy
	if strategy == "" {
		strategy = "fallback"
	}
	b.WriteString("RelationalPlan(")
	b.WriteString(strategy)
	appendField := func(name, val string) {
		if val == "" {
			return
		}
		b.WriteString(", ")
		b.WriteString(name)
		b.WriteString("=")
		b.WriteString(val)
	}
	if len(d.Tables) > 0 {
		tbls := make([]string, 0, len(d.Tables))
		for _, t := range d.Tables {
			name := t.Table
			if t.Alias != "" && t.Alias != t.Table {
				name += "(" + t.Alias + ")"
			}
			entry := name + ":" + t.AccessType
			if t.EstimatedRows > 0 || t.StatsUsed {
				entry += "(est_rows=" + formatFloatCompact(t.EstimatedRows)
				if t.StatsUsed {
					entry += ",stats=true"
				}
				entry += ")"
			}
			tbls = append(tbls, entry)
		}
		appendField("tables", "["+strings.Join(tbls, ", ")+"]")
	}
	if len(d.Pushed) > 0 {
		appendField("pushed", "["+strings.Join(d.Pushed, ", ")+"]")
	}
	if len(d.GroupBy) > 0 {
		appendField("group_by", "["+strings.Join(d.GroupBy, ", ")+"]")
	}
	if len(d.OrderBy) > 0 {
		appendField("order_by", "["+strings.Join(d.OrderBy, ", ")+"]")
	}
	if d.Having != "" {
		appendField("having", "["+d.Having+"]")
	}
	if d.Distinct {
		appendField("distinct", "true")
	}
	if d.Limit != "" {
		appendField("limit", d.Limit)
	}
	if d.Offset != "" {
		appendField("offset", d.Offset)
	}
	if len(d.Tables) > 0 {
		appendField("estimated_rows", formatFloatCompact(d.EstimatedRows))
	}
	if d.Unions > 0 {
		appendField("unions", strconv.Itoa(d.Unions))
	}
	if d.CTEs > 0 {
		appendField("ctes", strconv.Itoa(d.CTEs))
	}
	if d.Windows > 0 {
		appendField("windows", strconv.Itoa(d.Windows))
	}
	b.WriteString(", fixed-width direct-slot storage)")
	return b.String()
}

func (db *DB) renderStaticSelectExplain(sel *query.Select, format string, params []any) *ResultSet {
	desc := db.describeStaticSelect(sel, params)
	summary := desc.summary()
	switch format {
	case "json":
		tables := make([]any, 0, len(desc.Tables))
		for _, t := range desc.Tables {
			m := map[string]any{
				"table_name":     t.Table,
				"access_type":    t.AccessType,
				"estimated_rows": t.EstimatedRows,
				"stats_used":     t.StatsUsed,
			}
			if t.Alias != "" && t.Alias != t.Table {
				m["table_alias"] = t.Alias
			}
			if t.AccessDetail != "" {
				m["explain_detail"] = t.AccessDetail
			}
			if len(t.Pushed) > 0 {
				m["pushed_predicates"] = t.Pushed
			}
			tables = append(tables, m)
		}
		qb := map[string]any{
			"select_id":      int64(1),
			"cost_info":      map[string]any{"query_cost": desc.EstimatedRows},
			"estimated_rows": desc.EstimatedRows,
			"tables":         tables,
			"explain_detail": summary,
		}
		if len(desc.Pushed) > 0 {
			qb["pushed_predicates"] = desc.Pushed
		}
		if len(desc.GroupBy) > 0 {
			qb["group_by"] = desc.GroupBy
		}
		if len(desc.OrderBy) > 0 {
			qb["order_by"] = desc.OrderBy
		}
		if desc.Having != "" {
			qb["having"] = desc.Having
		}
		if desc.Distinct {
			qb["distinct"] = true
		}
		if desc.Limit != "" {
			if n, err := strconv.ParseInt(desc.Limit, 10, 64); err == nil {
				qb["limit"] = n
			} else {
				qb["limit"] = desc.Limit
			}
		}
		if desc.Offset != "" {
			if n, err := strconv.ParseInt(desc.Offset, 10, 64); err == nil {
				qb["offset"] = n
			} else {
				qb["offset"] = desc.Offset
			}
		}
		if desc.Unions > 0 {
			qb["unions"] = int64(desc.Unions)
		}
		if desc.CTEs > 0 {
			qb["ctes"] = int64(desc.CTEs)
		}
		if desc.Windows > 0 {
			qb["windows"] = int64(desc.Windows)
		}
		doc := map[string]any{"query_block": qb}
		b, _ := json.MarshalIndent(doc, "", "  ")
		return &ResultSet{Columns: []string{"EXPLAIN"}, Rows: [][]any{{string(b)}}}
	case "tree":
		var b strings.Builder
		b.WriteString("-> ")
		b.WriteString(summary)
		for _, t := range desc.Tables {
			b.WriteString("\n   -> ")
			b.WriteString(t.Table)
			if t.Alias != "" && t.Alias != t.Table {
				b.WriteString(" (")
				b.WriteString(t.Alias)
				b.WriteString(")")
			}
			b.WriteString(" access=")
			b.WriteString(t.AccessType)
			b.WriteString(" est_rows=")
			b.WriteString(formatFloatCompact(t.EstimatedRows))
			if t.AccessDetail != "" {
				b.WriteString(" [")
				b.WriteString(t.AccessDetail)
				b.WriteString("]")
			}
		}
		return &ResultSet{Columns: []string{"EXPLAIN"}, Rows: [][]any{{b.String()}}}
	default:
		return &ResultSet{Columns: []string{"plan"}, Rows: [][]any{{summary}}}
	}
}
