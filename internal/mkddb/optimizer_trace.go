package mkddb

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"world.local/playground/internal/mkddb/query"
)

const defaultOptimizerTraceMaxMem = 1048576

type optimizerTraceState struct {
	mu                  sync.Mutex
	enabled             bool
	oneLine             bool
	features            string
	maxMem              int64
	endMarkers          bool
	collecting          bool
	currentQuery        string
	pendingPlan         map[string]any
	pendingSemiJoin     map[string]any
	pendingDependentAgg []map[string]any
	hasTrace            bool
	lastQuery           string
	lastTrace           string
	missingBytes        int64
	lastTime            time.Time
}

func newOptimizerTraceState() *optimizerTraceState {
	return &optimizerTraceState{
		features: "greedy_optimizer", // informational; planner always runs exhaustive below threshold
		maxMem:   defaultOptimizerTraceMaxMem,
	}
}

func (db *DB) ensureOptimizerTrace() *optimizerTraceState {
	if db == nil {
		return nil
	}
	if db.optimizerTrace == nil {
		db.optimizerTrace = newOptimizerTraceState()
	}
	return db.optimizerTrace
}

func (db *DB) optimizerTraceActive() bool {
	if db == nil || db.optimizerTrace == nil {
		return false
	}
	st := db.optimizerTrace
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.enabled
}

// OptimizerTraceEnabled reports whether this session has optimizer_trace enabled.
func (db *DB) OptimizerTraceEnabled() bool {
	return db.optimizerTraceActive()
}

func (db *DB) setOptimizerTraceValue(val string) error {
	st := db.ensureOptimizerTrace()
	st.mu.Lock()
	defer st.mu.Unlock()
	val = strings.TrimSpace(val)
	if val == "" || strings.EqualFold(val, "default") {
		st.enabled = false
		st.oneLine = false
		return nil
	}
	parts := splitTopLevelCommaSQL(val)
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		eq := strings.IndexByte(p, '=')
		if eq < 0 {
			// Bare on/off toggles enabled.
			if on, ok := parseOnOff(p); ok {
				st.enabled = on
				continue
			}
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable 'optimizer_trace' can't be set to the value of '%s'", val)}
		}
		key := strings.ToLower(strings.TrimSpace(p[:eq]))
		v := strings.ToLower(strings.Trim(strings.TrimSpace(p[eq+1:]), "'\""))
		switch key {
		case "enabled":
			on, ok := parseOnOff(v)
			if !ok {
				return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable 'optimizer_trace' can't be set to the value of '%s'", val)}
			}
			st.enabled = on
		case "one_line":
			on, ok := parseOnOff(v)
			if !ok {
				return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable 'optimizer_trace' can't be set to the value of '%s'", val)}
			}
			st.oneLine = on
		case "features":
			st.features = v
		default:
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable 'optimizer_trace' can't be set to the value of '%s'", val)}
		}
	}
	return nil
}

func (db *DB) optimizerTraceDisplayValue() string {
	if db == nil || db.optimizerTrace == nil {
		return "enabled=off,one_line=off"
	}
	st := db.optimizerTrace
	st.mu.Lock()
	defer st.mu.Unlock()
	en, ol := "off", "off"
	if st.enabled {
		en = "on"
	}
	if st.oneLine {
		ol = "on"
	}
	return fmt.Sprintf("enabled=%s,one_line=%s", en, ol)
}

func (db *DB) beginOptimizerTrace(sql string) {
	st := db.ensureOptimizerTrace()
	if st == nil {
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if !st.enabled {
		return
	}
	st.collecting = true
	st.currentQuery = sql
	st.pendingPlan = nil
	st.pendingDependentAgg = nil
}

func (db *DB) optimizerTraceCollecting() bool {
	if db == nil || db.optimizerTrace == nil {
		return false
	}
	st := db.optimizerTrace
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.collecting
}

// recordOptimizerTracePlan stores the join optimization decision for the
// currently collecting top-level query.
func (db *DB) recordOptimizerTracePlan(sel *query.Select, jp *joinPlanInfo, params []any) {
	if db == nil || db.optimizerTrace == nil || jp == nil {
		return
	}
	st := db.optimizerTrace
	st.mu.Lock()
	if !st.collecting {
		st.mu.Unlock()
		return
	}
	st.pendingPlan = jp.traceMap()
	st.mu.Unlock()
}

func (db *DB) recordOptimizerTraceSemiJoin(count int, disabledByHint bool) {
	if db == nil || db.optimizerTrace == nil {
		return
	}
	st := db.optimizerTrace
	st.mu.Lock()
	if !st.collecting {
		st.mu.Unlock()
		return
	}
	st.pendingSemiJoin = map[string]any{
		"transformed_predicates": int64(count),
		"disabled_by_hint":       disabledByHint,
		"strategy":               "hash_semi_join",
	}
	st.mu.Unlock()
}

func (db *DB) recordOptimizerTraceDependentAgg(strategy, reason string, keyExprs []query.Expr) {
	if db == nil || db.optimizerTrace == nil {
		return
	}
	keys := make([]string, 0, len(keyExprs))
	for _, e := range keyExprs {
		if expr, err := exprSQL(e); err == nil {
			keys = append(keys, expr)
		}
	}
	st := db.optimizerTrace
	st.mu.Lock()
	if !st.collecting {
		st.mu.Unlock()
		return
	}
	st.pendingDependentAgg = append(st.pendingDependentAgg, map[string]any{
		"kind":      "dependent_aggregate",
		"strategy":  strategy,
		"key_exprs": keys,
		"reason":    reason,
		"fallback":  strategy == "fallback_relational",
	})
	st.mu.Unlock()
}

func (db *DB) recordOptimizerTraceDependentAggFallback(reason string) {
	db.recordOptimizerTraceDependentAgg("fallback_relational", reason, nil)
}

func (db *DB) finishOptimizerTrace(stmt *query.Statement, sql string, params []any, rs *ResultSet, qerr error) {
	st := db.ensureOptimizerTrace()
	if st == nil {
		return
	}
	st.mu.Lock()
	if !st.collecting {
		st.mu.Unlock()
		return
	}
	if !st.enabled {
		st.collecting = false
		st.mu.Unlock()
		return
	}
	queryText := st.currentQuery
	planMap := st.pendingPlan
	semiJoinMap := st.pendingSemiJoin
	depAgg := st.pendingDependentAgg
	st.collecting = false
	st.pendingPlan = nil
	st.pendingSemiJoin = nil
	st.pendingDependentAgg = nil
	st.mu.Unlock()

	joinOpt := map[string]any{
		"select#": int64(1),
	}
	if semiJoinMap != nil {
		joinOpt["semijoin"] = semiJoinMap
	}
	if len(depAgg) > 0 {
		joinOpt["dependent_aggregates"] = depAgg
	}
	if planMap != nil {
		joinOpt["chosen_plan"] = planMap
		joinOpt["considered_plans"] = planMap["considered_plans"]
	} else if stmt != nil && stmt.Select != nil {
		// Single-table or non-reordered case: expose the access plan.
		if access := db.optimizerTraceTableAccess(stmt.Select, params); access != nil {
			joinOpt["table_access"] = access
		}
	}
	var rowsOut int64
	if rs != nil {
		rowsOut = int64(len(rs.Rows))
	}
	steps := []any{
		map[string]any{"join_preparation": map[string]any{"select#": int64(1)}},
		map[string]any{"join_optimization": joinOpt},
		map[string]any{"join_execution": map[string]any{"select#": int64(1), "rows_returned": rowsOut}},
	}
	if qerr != nil {
		steps = append(steps, map[string]any{"error": map[string]any{"message": qerr.Error()}})
	}
	doc := map[string]any{"steps": steps}
	var raw []byte
	var err error
	if st.oneLine {
		raw, err = json.Marshal(doc)
	} else {
		raw, err = json.MarshalIndent(doc, "", "  ")
	}
	if err != nil {
		return
	}
	trace := string(raw)
	var missing int64
	st.mu.Lock()
	if st.maxMem > 0 && int64(len(trace)) > st.maxMem {
		missing = int64(len(trace)) - st.maxMem
		trace = trace[:st.maxMem]
	}
	st.lastQuery = queryText
	st.lastTrace = trace
	st.missingBytes = missing
	st.hasTrace = true
	st.lastTime = time.Now()
	st.mu.Unlock()
	_ = sql
}

func (db *DB) optimizerTraceTableAccess(sel *query.Select, params []any) map[string]any {
	if sel == nil || db == nil {
		return nil
	}
	var plan *Plan
	var err error
	if canUseLegacySelect(sel) {
		plan, err = db.planSelectParams(sel, params)
	} else if tn, ok := sel.From.(*query.TableName); ok && sel.With == nil && len(sel.Unions) == 0 {
		fake := &query.Select{Table: tn.Name, Star: true, Where: sel.Where}
		plan, err = db.planSelectParams(fake, params)
	}
	if err != nil || plan == nil {
		return nil
	}
	return map[string]any{
		"table":           plan.Schema.Name,
		"plan":            plan.Explain(params),
		"access_type":     planKindName(plan.Kind),
		"estimated_rows":  int64(plan.EstimatedRows),
		"statistics_used": plan.StatsUsed,
		"covering":        plan.Covering,
		"index_order":     plan.IndexOrder,
	}
}

func planKindName(k planKind) string {
	switch k {
	case planPointRowid:
		return "const"
	case planPointIndex:
		return "const_index"
	case planRangeRowid:
		return "range_rowid"
	case planRowidList:
		return "rowid_list"
	case planSecondaryIndex:
		return "ref_or_range_index"
	case planCompositeIndex:
		return "composite_index"
	case planFulltext:
		return "fulltext_index"
	case planSpatial:
		return "spatial_index"
	default:
		return "ALL"
	}
}

func isOptimizerTraceQuery(lowSQL string) bool {
	return strings.Contains(lowSQL, "optimizer_trace")
}

func (db *DB) optimizerTraceRows(alias string) *relation {
	cols := []relColumn{
		vcol("QUERY", TypeVarchar, 2048),
		vcol("TRACE", TypeVarchar, 65535),
		vcolInt("MISSING_BYTES_BEYOND_MAX_MEM_SIZE"),
		vcolInt("INSUFFICIENT_PRIVILEGES"),
	}
	var rows [][]any
	if db != nil && db.optimizerTrace != nil {
		st := db.optimizerTrace
		st.mu.Lock()
		has := st.hasTrace
		q := st.lastQuery
		trace := st.lastTrace
		missing := st.missingBytes
		st.mu.Unlock()
		if has {
			rows = append(rows, []any{q, trace, missing, int64(0)})
		}
	}
	rel := &relation{cols: cols, rows: rows}
	for i := range rel.cols {
		rel.cols[i].Table = alias
		rel.cols[i].OrgTable = alias
	}
	return rel
}

// explainSelectResult renders EXPLAIN for single-table and multi-table
// SELECTs. It returns handled=false only when the legacy fallback execution
// path should still be used.
func (db *DB) explainSelectResult(exp *query.Explain, params []any) (*ResultSet, bool, error) {
	if exp == nil || exp.Select == nil {
		return nil, false, nil
	}
	sel := exp.Select
	format := strings.ToLower(exp.Format)
	if format == "" {
		format = "traditional"
	}
	depLines := db.explainDependentAggregateLines(sel, params)
	if selectAllowsJoinReorder(sel) && sel.With == nil && len(sel.Unions) == 0 {
		nf, jp, ok := db.optimizeSelectJoin(sel, params)
		if ok {
			_ = nf
			return attachDependentAggLines(db.renderJoinExplain(sel, jp, format, params), depLines, format), true, nil
		}
	}
	if canUseLegacySelect(sel) {
		plan, err := db.planSelectParams(sel, params)
		if err != nil {
			return nil, true, err
		}
		return attachDependentAggLines(db.renderPlanExplain(plan, format, params), depLines, format), true, nil
	}
	if tn, ok := sel.From.(*query.TableName); ok && sel.With == nil &&
		len(sel.Unions) == 0 && len(sel.GroupBy) == 0 &&
		len(sel.Window) == 0 && sel.Having == nil && len(depLines) == 0 {
		fake := &query.Select{Table: tn.Name, Star: true, Where: sel.Where}
		if plan, perr := db.planSelectParams(fake, params); perr == nil {
			if plan.Kind != planFullScan || format == "json" || format == "tree" {
				return db.renderPlanExplain(plan, format, params), true, nil
			}
		}
	}
	// General/relational query shapes (GROUP BY, HAVING, window, CTE, UNION,
	// derived tables, outer joins, subqueries, ...) get a static descriptor
	// built from the AST, planner metadata and ANALYZE statistics. EXPLAIN
	// must never execute the query just to render its plan.
	return attachDependentAggLines(db.renderStaticSelectExplain(sel, format, params), depLines, format), true, nil
}

func (db *DB) explainDependentAggregateLines(sel *query.Select, params []any) []string {
	if db == nil || sel == nil {
		return nil
	}
	var ctx *evalCtx
	getCtx := func() *evalCtx {
		if ctx == nil {
			ctx = newEvalCtx(db, params, nil)
		}
		return ctx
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
	seen := map[*query.SubqueryExpr]bool{}
	var lines []string
	for _, root := range roots {
		walkSubqueryExprs(root, func(e query.Expr) {
			sq, ok := e.(*query.SubqueryExpr)
			if !ok || seen[sq] || sq.Query == nil {
				return
			}
			seen[sq] = true
			if plan, reason, ok := getCtx().analyzeCorrelatedAggregate(sq.Query); ok {
				ap := plan.agg
				strategy, why := getCtx().selectCorrAggStrategy(ap)
				keys := make([]string, 0, len(ap.innerKeyExprs))
				for _, ke := range ap.innerKeyExprs {
					if s, err := exprSQL(ke); err == nil {
						keys = append(keys, s)
					}
				}
				lines = append(lines, fmt.Sprintf("dependent aggregate: %s keys=(%s) (%s)", strategy, strings.Join(keys, ", "), why))
			} else if reason != "" && selHasAggregate(sq.Query) {
				lines = append(lines, fmt.Sprintf("dependent aggregate: fallback_relational (%s)", reason))
			}
		})
	}
	return lines
}

func attachDependentAggLines(rs *ResultSet, lines []string, format string) *ResultSet {
	if rs == nil || len(lines) == 0 || len(rs.Rows) == 0 {
		return rs
	}
	row := rs.Rows[0]
	if len(row) == 0 {
		return rs
	}
	switch format {
	case "json":
		var doc map[string]any
		if err := json.Unmarshal([]byte(fmt.Sprint(row[0])), &doc); err == nil {
			if qb, ok := doc["query_block"].(map[string]any); ok {
				qb["dependent_aggregates"] = lines
				if b, merr := json.MarshalIndent(doc, "", "  "); merr == nil {
					row[0] = string(b)
				}
			}
		}
	case "tree":
		var b strings.Builder
		b.WriteString(fmt.Sprint(row[0]))
		for _, line := range lines {
			b.WriteString("\n   -> ")
			b.WriteString(line)
		}
		row[0] = b.String()
	default:
		row[0] = fmt.Sprint(row[0]) + "; " + strings.Join(lines, "; ")
	}
	return rs
}

func (db *DB) renderPlanExplain(plan *Plan, format string, params []any) *ResultSet {
	expl := plan.Explain(params)
	switch format {
	case "json":
		primary := map[string]any{
			"query_block": map[string]any{
				"select_id": int64(1),
				"cost_info": map[string]any{"query_cost": float64(plan.EstimatedRows)},
				"table": map[string]any{
					"table_name":             plan.Schema.Name,
					"access_type":            planKindName(plan.Kind),
					"rows_examined_per_scan": int64(plan.EstimatedRows),
					"explain_detail":         expl,
					"using_index":            plan.Covering,
				},
			},
		}
		b, _ := json.MarshalIndent(primary, "", "  ")
		return &ResultSet{Columns: []string{"EXPLAIN"}, Rows: [][]any{{string(b)}}}
	case "tree":
		return &ResultSet{Columns: []string{"EXPLAIN"}, Rows: [][]any{{"-> " + expl}}}
	default:
		return &ResultSet{Columns: []string{"plan"}, Rows: [][]any{{expl}}}
	}
}

func (db *DB) renderGenericTableExplain(table, format string) *ResultSet {
	expl := fmt.Sprintf("FullScan(table=%s)", table)
	switch format {
	case "json":
		doc := map[string]any{"query_block": map[string]any{"select_id": int64(1), "table": map[string]any{"table_name": table, "access_type": "ALL", "explain_detail": expl}}}
		b, _ := json.MarshalIndent(doc, "", "  ")
		return &ResultSet{Columns: []string{"EXPLAIN"}, Rows: [][]any{{string(b)}}}
	case "tree":
		return &ResultSet{Columns: []string{"EXPLAIN"}, Rows: [][]any{{"-> " + expl}}}
	default:
		return &ResultSet{Columns: []string{"plan"}, Rows: [][]any{{expl}}}
	}
}

func (db *DB) renderJoinExplain(sel *query.Select, jp *joinPlanInfo, format string, params []any) *ResultSet {
	summary := jp.summary()
	tables := make([]any, 0, len(jp.Order))
	for _, alias := range jp.Order {
		row := map[string]any{"table_alias": alias}
		tables = append(tables, row)
	}
	switch format {
	case "json":
		doc := map[string]any{
			"query_block": map[string]any{
				"select_id":      int64(1),
				"cost_info":      map[string]any{"query_cost": jp.EstCost},
				"join_plan":      jp.traceMap(),
				"tables":         tables,
				"explain_detail": summary,
			},
		}
		b, _ := json.MarshalIndent(doc, "", "  ")
		return &ResultSet{Columns: []string{"EXPLAIN"}, Rows: [][]any{{string(b)}}}
	case "tree":
		var b strings.Builder
		b.WriteString("-> ")
		b.WriteString(summary)
		for _, st := range jp.Steps {
			b.WriteString("\n   -> ")
			b.WriteString(st.JoinType)
			b.WriteString(" ")
			b.WriteString(st.Alias)
			b.WriteString(" (")
			b.WriteString(st.Method)
			b.WriteString(", est_rows=")
			b.WriteString(formatFloatCompact(st.EstRows))
			b.WriteString(")")
		}
		return &ResultSet{Columns: []string{"EXPLAIN"}, Rows: [][]any{{b.String()}}}
	default:
		return &ResultSet{Columns: []string{"plan"}, Rows: [][]any{{summary}}}
	}
}

func (db *DB) optimizerTraceStatusForShow() map[string]string {
	return map[string]string{
		"optimizer_trace": db.optimizerTraceDisplayValue(),
	}
}
