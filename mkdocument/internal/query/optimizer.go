package query

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/timeseries"
)

// Runtime filter metadata is defined in ir.go (RuntimeFilterSpec).

// Join strategy names set on JoinSpec.Strategy.
const (
	JoinStrategyIndexNestedLoop = "index_nested_loop"
	JoinStrategyHash            = "hash"
)

// AdaptiveReplanFactor is the cardinality misestimate ratio (either direction)
// that triggers an adaptive re-plan.
const AdaptiveReplanFactor = 4.0

// OptimizerConfig tunes optimizer passes.
type OptimizerConfig struct {
	EnableIndexIntersection bool
	EnableAdaptive          bool
	MaxJoinReorderRelations int
	// HintIndex forces selection of a named index when the predicate supports it.
	HintIndex string
	// PinnedPlanHash pins the expected optimized plan hash (plan stability). A
	// mismatch is recorded in the optimizer trace.
	PinnedPlanHash string
	// CostModel overrides calibrated unit costs (zero fields use defaults).
	CostModel CostModel
}

// TraceEntry is one optimizer rule application record.
type TraceEntry struct {
	Pass    string
	Message string
	Before  string
	After   string
}

// PlanAlternative is one considered access path / join strategy alternative.
type PlanAlternative struct {
	Name         string
	Kind         PlanKind
	Cost         float64
	Rows         float64
	Chosen       bool
	Reason       string
	Covering     bool
	ProvidesSort bool
}

// OptimizeResult is the detailed optimizer output including trace, alternatives
// and estimated cost.
type OptimizeResult struct {
	Plan         LogicalPlan
	Trace        []TraceEntry
	Alternatives []PlanAlternative
	Cost         CostEstimate
	Rows         float64
	PlanHash     string
	Rollup       *RollupRewrite
}

// IndexCatalog exposes collection index specs to the optimizer. Stats
// implementations may optionally implement both IndexCatalog and
// IndexStatsProvider.
type IndexCatalog interface {
	CollectionIndexes(collection string) []index.IndexSpec
}

// IndexStatsProvider exposes per-index statistics.
type IndexStatsProvider interface {
	IndexStatistics(collection, indexName string) index.IndexStats
}

// Optimizer performs rule-based rewrites + cost-based plan selection.
type Optimizer struct {
	cfg OptimizerConfig
	// Rollups, when set, enables continuous-aggregate/rollup query rewrite:
	// matching aggregation queries over a registered source collection rewrite
	// to scans of the materialized view/rollup; non-matching queries fall back
	// to the raw source.
	Rollups RollupCatalog
}

// NewOptimizer creates an Optimizer with default config.
func NewOptimizer(cfg OptimizerConfig) *Optimizer { return &Optimizer{cfg: cfg} }

// SetRollupCatalog enables continuous-aggregate/rollup query rewrite.
func (o *Optimizer) SetRollupCatalog(catalog RollupCatalog) { o.Rollups = catalog }

// Optimize runs rule passes then cost-based selection.
func (o *Optimizer) Optimize(plan LogicalPlan, stats StatsCatalog, cfg OptimizerConfig) (LogicalPlan, error) {
	res, err := o.OptimizeDetailed(plan, stats, cfg)
	if err != nil {
		return LogicalPlan{}, err
	}
	return res.Plan, nil
}

func normalizeOptimizerConfig(cfg OptimizerConfig) OptimizerConfig {
	if cfg.MaxJoinReorderRelations <= 0 {
		cfg.MaxJoinReorderRelations = 8
	}
	cfg.CostModel = cfg.CostModel.withDefaults()
	return cfg
}

// OptimizeDetailed runs the optimizer and returns trace, alternatives and cost.
func (o *Optimizer) OptimizeDetailed(plan LogicalPlan, stats StatsCatalog, cfg OptimizerConfig) (OptimizeResult, error) {
	cfg = normalizeOptimizerConfig(cfg)
	cm := cfg.CostModel
	p := plan.DeepCopy()
	if p == nil {
		return OptimizeResult{}, core.Newf(core.KindValidation, "nil plan")
	}
	res := OptimizeResult{}
	trace := func(pass, msg, before, after string) {
		res.Trace = append(res.Trace, TraceEntry{Pass: pass, Message: msg, Before: before, After: after})
	}
	// 1. constant folding / expression simplification.
	o.foldPlan(p, &res.Trace)
	// 1b. continuous aggregate / rollup query rewrite (fallback raw source).
	if o != nil && o.Rollups != nil {
		if rewritten, rewrite, err := RewriteRollup(*p, o.Rollups); err != nil {
			return OptimizeResult{}, err
		} else if rewrite != nil {
			before := PlanHash(p)
			*p = rewritten
			res.Rollup = rewrite
			trace("rollup", rewrite.Note, before, PlanHash(p))
		}
	}
	// 2. predicate pushdown + safe pipeline reorder.
	o.pushFiltersRec(p, &res.Trace)
	// 3. limit/top-K pushdown.
	o.pushLimitRec(p, &res.Trace)
	// 4. projection pruning (sets Scan.Projection when constrained).
	o.pruneProjections(p, nil, false, &res.Trace)
	// 5. index selection per predicate.
	if err := o.selectIndexes(p, stats, cm, cfg, &res); err != nil {
		return OptimizeResult{}, err
	}
	// 6. join strategy / runtime filters / join reordering.
	if err := o.optimizeJoins(p, stats, cm, cfg, &res); err != nil {
		return OptimizeResult{}, err
	}
	// Finalize cost/rows/hash and pin check.
	res.Plan = *p
	res.Rows = estimatePlanRows(p, stats, cm)
	res.Cost = estimatePlanCost(p, stats, cm)
	res.PlanHash = PlanHash(p)
	if cfg.PinnedPlanHash != "" {
		if res.PlanHash == cfg.PinnedPlanHash {
			trace("pin", "optimized plan matches pinned plan hash", cfg.PinnedPlanHash, res.PlanHash)
		} else {
			trace("pin", "optimized plan differs from pinned plan hash", cfg.PinnedPlanHash, res.PlanHash)
		}
	}
	return res, nil
}

// PlanHash is defined in explain.go (stable short plan hash).

// --- constant folding ---

func (o *Optimizer) foldPlan(p *LogicalPlan, trace *[]TraceEntry) {
	ev := &ExprEvaluator{}
	WalkPlan(p, func(n *LogicalPlan) bool {
		if n.PredicateExpr != nil {
			before := ExplainString(n.PredicateExpr)
			folded, changed := foldExpr(n.PredicateExpr, ev)
			if changed {
				n.PredicateExpr = folded
				*trace = append(*trace, TraceEntry{Pass: "constant_fold", Message: "folded predicate expression", Before: before, After: ExplainString(folded)})
			}
		}
		if len(n.Projection) > 0 {
			for i := range n.Projection {
				if n.Projection[i].Expr != nil {
					folded, changed := foldExpr(n.Projection[i].Expr, ev)
					if changed {
						n.Projection[i].Expr = folded
						*trace = append(*trace, TraceEntry{Pass: "constant_fold", Before: ExplainString(n.Projection[i].Expr), After: ExplainString(folded)})
					}
				}
			}
		}
		if n.GroupExpr != nil {
			folded, changed := foldExpr(n.GroupExpr, ev)
			if changed {
				n.GroupExpr = folded
			}
		}
		for i := range n.AggregateSpecs {
			if n.AggregateSpecs[i].Expr != nil {
				if folded, changed := foldExpr(n.AggregateSpecs[i].Expr, ev); changed {
					n.AggregateSpecs[i].Expr = folded
				}
			}
			for j := range n.AggregateSpecs[i].Args {
				if folded, changed := foldExpr(n.AggregateSpecs[i].Args[j], ev); changed {
					n.AggregateSpecs[i].Args[j] = folded
				}
			}
		}
		if n.FieldExpr != nil {
			if folded, changed := foldExpr(n.FieldExpr, ev); changed {
				n.FieldExpr = folded
			}
		}
		if n.Join != nil && n.Join.Predicate != nil {
			if folded, changed := foldExpr(n.Join.Predicate, ev); changed {
				n.Join.Predicate = folded
			}
		}
		if n.Search != nil && n.Search.Filter != nil {
			if folded, changed := foldExpr(n.Search.Filter, ev); changed {
				n.Search.Filter = folded
			}
		}
		return true
	})
}

func foldExpr(e Expr, ev *ExprEvaluator) (Expr, bool) {
	if e == nil {
		return nil, false
	}
	switch n := e.(type) {
	case Literal:
		return n, false
	case *Literal:
		if n == nil {
			return e, false
		}
		return *n, false
	case FieldPath, *FieldPath, Variable, *Variable, AggRef, *AggRef:
		return e, false
	case BinaryOp:
		l, lc := foldExpr(n.Left, ev)
		r, rc := foldExpr(n.Right, ev)
		out := BinaryOp{Op: n.Op, Left: l, Right: r}
		changed := lc || rc
		op := normalizeOpName(n.Op)
		if op == "$and" {
			if lv, ok := literalBool(l); ok {
				if !lv {
					return Literal{Value: boolValue(false)}, true
				}
				return r, true
			}
			if rv, ok := literalBool(r); ok {
				if !rv {
					return Literal{Value: boolValue(false)}, true
				}
				return l, true
			}
		}
		if op == "$or" {
			if lv, ok := literalBool(l); ok {
				if lv {
					return Literal{Value: boolValue(true)}, true
				}
				return r, true
			}
			if rv, ok := literalBool(r); ok {
				if rv {
					return Literal{Value: boolValue(true)}, true
				}
				return l, true
			}
		}
		if _, lok := l.(Literal); lok {
			if _, rok := r.(Literal); rok {
				if v, err := ev.EvalValue(context.Background(), out, &EvalEnv{}); err == nil {
					return Literal{Value: v.Value}, true
				}
			}
		}
		return out, changed
	case *BinaryOp:
		if n == nil {
			return e, false
		}
		return foldExpr(*n, ev)
	case UnaryOp:
		operand, oc := foldExpr(n.Operand, ev)
		out := UnaryOp{Op: n.Op, Operand: operand}
		if _, ok := operand.(Literal); ok {
			if v, err := ev.EvalValue(context.Background(), out, &EvalEnv{}); err == nil {
				return Literal{Value: v.Value}, true
			}
		}
		return out, oc
	case *UnaryOp:
		if n == nil {
			return e, false
		}
		return foldExpr(*n, ev)
	case Call:
		args := make([]Expr, len(n.Args))
		changed := false
		allLit := true
		for i, a := range n.Args {
			fa, c := foldExpr(a, ev)
			args[i] = fa
			changed = changed || c
			if _, ok := fa.(Literal); !ok {
				allLit = false
			}
		}
		op := normalizeOpName(n.Name)
		if op == "$and" || op == "$or" {
			var kept []Expr
			var bools []bool
			for _, a := range args {
				if v, ok := literalBool(a); ok {
					bools = append(bools, v)
					if op == "$and" && !v {
						return Literal{Value: boolValue(false)}, true
					}
					if op == "$or" && v {
						return Literal{Value: boolValue(true)}, true
					}
				} else {
					kept = append(kept, a)
				}
			}
			if len(kept) == 0 {
				return Literal{Value: boolValue(op == "$and")}, true
			}
			if len(bools) > 0 || len(kept) != len(args) || changed {
				if len(kept) == 1 {
					return kept[0], true
				}
				return Call{Name: n.Name, Args: kept}, true
			}
			return Call{Name: n.Name, Args: args}, changed
		}
		if allLit {
			if v, err := ev.EvalValue(context.Background(), Call{Name: n.Name, Args: args}, &EvalEnv{}); err == nil {
				return Literal{Value: v.Value}, true
			}
		}
		return Call{Name: n.Name, Args: args}, changed
	case *Call:
		if n == nil {
			return e, false
		}
		return foldExpr(*n, ev)
	case IfNull:
		args := make([]Expr, len(n.Args))
		changed := false
		for i, a := range n.Args {
			fa, c := foldExpr(a, ev)
			args[i] = fa
			changed = changed || c
		}
		for i, a := range args {
			if lit, ok := a.(Literal); ok {
				if lit.Value.Kind == core.KindNull {
					continue
				}
				return lit, true
			}
			return IfNull{Args: args[i:]}, changed || i > 0
		}
		return Literal{Value: nullValue()}, true
	case *IfNull:
		if n == nil {
			return e, false
		}
		return foldExpr(*n, ev)
	case Cond:
		ifE, c1 := foldExpr(n.If, ev)
		if lit, ok := ifE.(Literal); ok {
			if truthy(lit.Value) {
				t, _ := foldExpr(n.Then, ev)
				return t, true
			}
			el, _ := foldExpr(n.Else, ev)
			return el, true
		}
		thenE, c2 := foldExpr(n.Then, ev)
		elseE, c3 := foldExpr(n.Else, ev)
		return Cond{If: ifE, Then: thenE, Else: elseE}, c1 || c2 || c3
	case *Cond:
		if n == nil {
			return e, false
		}
		return foldExpr(*n, ev)
	case Switch:
		changed := false
		branches := make([]SwitchBranch, 0, len(n.Branches))
		for _, br := range n.Branches {
			ce, c1 := foldExpr(br.Case, ev)
			if lit, ok := ce.(Literal); ok {
				if !truthy(lit.Value) {
					changed = true
					continue
				}
				te, _ := foldExpr(br.Then, ev)
				return te, true
			}
			te, c2 := foldExpr(br.Then, ev)
			branches = append(branches, SwitchBranch{Case: ce, Then: te})
			changed = changed || c1 || c2
		}
		def := n.Default
		if def != nil {
			d, c := foldExpr(def, ev)
			def = d
			changed = changed || c
		}
		return Switch{Branches: branches, Default: def}, changed
	case *Switch:
		if n == nil {
			return e, false
		}
		return foldExpr(*n, ev)
	case Let:
		vars := make([]LetVar, len(n.Vars))
		changed := false
		for i, v := range n.Vars {
			fv, c := foldExpr(v.Value, ev)
			vars[i] = LetVar{Name: v.Name, Value: fv}
			changed = changed || c
		}
		in, c := foldExpr(n.In, ev)
		return Let{Vars: vars, In: in}, changed || c
	case *Let:
		if n == nil {
			return e, false
		}
		return foldExpr(*n, ev)
	case ArrayExpr:
		elems := make([]Expr, len(n.Elements))
		changed := false
		for i, el := range n.Elements {
			fe, c := foldExpr(el, ev)
			elems[i] = fe
			changed = changed || c
		}
		return ArrayExpr{Elements: elems}, changed
	case *ArrayExpr:
		if n == nil {
			return e, false
		}
		return foldExpr(*n, ev)
	case ObjectExpr:
		fields := make([]ObjectField, len(n.Fields))
		changed := false
		for i, f := range n.Fields {
			fv, c := foldExpr(f.Value, ev)
			fields[i] = ObjectField{Key: f.Key, Value: fv}
			changed = changed || c
		}
		return ObjectExpr{Fields: fields}, changed
	case *ObjectExpr:
		if n == nil {
			return e, false
		}
		return foldExpr(*n, ev)
	case Map:
		in, c1 := foldExpr(n.Input, ev)
		body, c2 := foldExpr(n.In, ev)
		return Map{Input: in, As: n.As, In: body}, c1 || c2
	case *Map:
		if n == nil {
			return e, false
		}
		return foldExpr(*n, ev)
	case Filter:
		in, c1 := foldExpr(n.Input, ev)
		cond, c2 := foldExpr(n.Cond, ev)
		return Filter{Input: in, As: n.As, Cond: cond}, c1 || c2
	case *Filter:
		if n == nil {
			return e, false
		}
		return foldExpr(*n, ev)
	case Reduce:
		in, c1 := foldExpr(n.Input, ev)
		init, c2 := foldExpr(n.Initial, ev)
		body, c3 := foldExpr(n.In, ev)
		return Reduce{Input: in, Initial: init, As: n.As, In: body}, c1 || c2 || c3
	case *Reduce:
		if n == nil {
			return e, false
		}
		return foldExpr(*n, ev)
	}
	return e, false
}

func literalBool(e Expr) (bool, bool) {
	if lit, ok := e.(Literal); ok && lit.Value.Kind == core.KindBool {
		return lit.Value.Bool, true
	}
	return false, false
}

// --- predicate pushdown & pipeline reorder ---

func (o *Optimizer) pushFiltersRec(p *LogicalPlan, trace *[]TraceEntry) {
	if p == nil {
		return
	}
	if p.Kind == PlanFilter && p.Input != nil {
		in := p.Input
		switch in.Kind {
		case PlanSort:
			before := p.ExplainString()
			sortNode := *in
			filterCopy := *p
			filterCopy.Input = in.Input
			sortNode.Input = &filterCopy
			*p = sortNode
			*trace = append(*trace, TraceEntry{Pass: "predicate_pushdown", Message: "pushed filter below sort", Before: before, After: p.ExplainString()})
			o.pushFiltersRec(p, trace)
			return
		case PlanProject:
			if canPushFilterBelowProject(p) {
				before := p.ExplainString()
				proj := *in
				filterCopy := *p
				filterCopy.Input = in.Input
				proj.Input = &filterCopy
				*p = proj
				*trace = append(*trace, TraceEntry{Pass: "predicate_pushdown", Message: "pushed filter below projection", Before: before, After: p.ExplainString()})
				o.pushFiltersRec(p, trace)
				return
			}
		case PlanAddFields:
			if fields, ok := predicatePaths(p); ok && !anyPathOverlaps(fields, addedFieldPaths(in)) {
				before := p.ExplainString()
				add := *in
				filterCopy := *p
				filterCopy.Input = in.Input
				add.Input = &filterCopy
				*p = add
				*trace = append(*trace, TraceEntry{Pass: "predicate_pushdown", Message: "pushed filter below $addFields", Before: before, After: p.ExplainString()})
				o.pushFiltersRec(p, trace)
				return
			}
		case PlanUnset:
			if fields, ok := predicatePaths(p); ok && !anyPathOverlaps(fields, addedFieldPaths(in)) {
				before := p.ExplainString()
				unset := *in
				filterCopy := *p
				filterCopy.Input = in.Input
				unset.Input = &filterCopy
				*p = unset
				*trace = append(*trace, TraceEntry{Pass: "predicate_pushdown", Message: "pushed filter below $unset", Before: before, After: p.ExplainString()})
				o.pushFiltersRec(p, trace)
				return
			}
		case PlanFilter:
			if merged, ok := mergeFilters(p); ok {
				before := p.ExplainString()
				*p = merged
				*trace = append(*trace, TraceEntry{Pass: "predicate_pushdown", Message: "merged adjacent filters", Before: before, After: p.ExplainString()})
				o.pushFiltersRec(p, trace)
				return
			}
		case PlanAggregate:
			if pushed, ok := pushFilterBelowAggregate(p); ok {
				before := p.ExplainString()
				*p = pushed
				*trace = append(*trace, TraceEntry{Pass: "pipeline_reorder", Message: "pushed $match below $group on group key", Before: before, After: p.ExplainString()})
				o.pushFiltersRec(p, trace)
				return
			}
		}
	}
	if p.Input != nil {
		o.pushFiltersRec(p.Input, trace)
	}
	for i := range p.Inputs {
		o.pushFiltersRec(&p.Inputs[i], trace)
	}
}

func canPushFilterBelowProject(p *LogicalPlan) bool {
	info := analyzeProjection(p.Input)
	if !info.ok || !info.inclusion || !info.simple {
		return false
	}
	paths, ok := predicatePaths(p)
	if !ok {
		return false
	}
	allowed := map[string]bool{}
	for _, f := range info.fields {
		if f.Path != "" {
			allowed[f.Path] = true
		}
	}
	for _, path := range paths {
		if !allowed[path] {
			return false
		}
	}
	return true
}

func addedFieldPaths(p *LogicalPlan) []string {
	if p == nil {
		return nil
	}
	if p.Kind == PlanUnset {
		// legacy spec is a string or array of strings
		return specFields(p.Spec)
	}
	return specFields(p.Spec)
}

func specFields(spec string) []string {
	if spec == "" {
		return nil
	}
	doc, err := codec.FromJSON(`{"v":` + specStringValue(spec) + `}`)
	if err != nil {
		return nil
	}
	v, _ := codec.Get(doc, "v")
	switch v.Kind {
	case core.KindString:
		return []string{v.Str}
	case core.KindArray:
		var out []string
		for _, el := range v.Array {
			if el.Kind == core.KindString {
				out = append(out, el.Str)
			}
		}
		return out
	case core.KindDocument:
		out := make([]string, 0, len(v.Doc))
		for _, f := range v.Doc {
			out = append(out, f.Key)
		}
		return out
	}
	return nil
}

// specStringValue handles Spec strings that are either a canonical JSON value
// (already self-contained) or a quoted JSON string.
func specStringValue(spec string) string {
	trimmed := strings.TrimSpace(spec)
	if strings.HasPrefix(trimmed, `"`) {
		return trimmed
	}
	// Try to parse as a value first; if it fails, quote it as a string.
	if _, err := parseJSONValue(trimmed); err == nil {
		return trimmed
	}
	b, _ := jsonMarshalString(trimmed)
	return b
}

func jsonMarshalString(s string) (string, error) {
	// small helper avoiding an extra import dependency at call sites
	b := make([]byte, 0, len(s)+2)
	b = append(b, '"')
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '"', '\\':
			b = append(b, '\\', s[i])
		case '\n':
			b = append(b, '\\', 'n')
		case '\r':
			b = append(b, '\\', 'r')
		case '\t':
			b = append(b, '\\', 't')
		default:
			b = append(b, s[i])
		}
	}
	b = append(b, '"')
	return string(b), nil
}

func anyPathOverlaps(fields []string, added []string) bool {
	for _, f := range fields {
		for _, a := range added {
			if f == a || strings.HasPrefix(f, a+".") || strings.HasPrefix(a, f+".") {
				return true
			}
		}
	}
	return false
}

func mergeFilters(p *LogicalPlan) (LogicalPlan, bool) {
	in := p.Input
	if in == nil {
		return *p, false
	}
	if p.PredicateExpr != nil && in.PredicateExpr != nil {
		merged := p.DeepCopy()
		inner := in.DeepCopy()
		merged.PredicateExpr = BinaryOp{Op: "$and", Left: inner.PredicateExpr, Right: merged.PredicateExpr}
		merged.Predicate = ""
		merged.Input = inner.Input
		return *merged, true
	}
	if p.PredicateExpr == nil && in.PredicateExpr == nil && p.Predicate != "" && in.Predicate != "" {
		d1, err1 := codec.FromJSON(p.Predicate)
		d2, err2 := codec.FromJSON(in.Predicate)
		if err1 != nil || err2 != nil {
			return *p, false
		}
		mergedDoc := core.Document{{Key: "$and", Value: arrayValue([]core.Value{
			docValue(d2), docValue(d1),
		})}}
		out := *p
		out.Predicate = canonicalDocJSON(mergedDoc)
		out.Input = in.Input
		return out, true
	}
	return *p, false
}

func pushFilterBelowAggregate(p *LogicalPlan) (LogicalPlan, bool) {
	agg := p.Input
	if agg == nil || agg.Kind != PlanAggregate {
		return *p, false
	}
	// Only safe when grouping by a simple field and the post-group filter is on
	// _id (which equals the group key value).
	var keyPath string
	switch ge := agg.GroupExpr.(type) {
	case FieldPath:
		keyPath = ge.Path
	case *FieldPath:
		if ge != nil {
			keyPath = ge.Path
		}
	}
	if keyPath == "" {
		return *p, false
	}
	if p.PredicateExpr != nil {
		rewritten, ok := rewriteExprField(p.PredicateExpr, "_id", keyPath)
		if !ok {
			return *p, false
		}
		filter := *p
		filter.PredicateExpr = rewritten
		filter.Input = agg.Input
		aggCopy := *agg
		aggCopy.Input = &filter
		return aggCopy, true
	}
	// Legacy predicate JSON: only rewrite when every field path is _id.
	fields, ok := predicatePaths(p)
	if !ok || len(fields) == 0 {
		return *p, false
	}
	for _, f := range fields {
		if f != "_id" {
			return *p, false
		}
	}
	doc, err := codec.FromJSON(p.Predicate)
	if err != nil {
		return *p, false
	}
	for i := range doc {
		if doc[i].Key == "_id" {
			doc[i].Key = keyPath
		}
	}
	filter := *p
	filter.Predicate = canonicalDocJSON(doc)
	filter.PredicateExpr = nil
	filter.Input = agg.Input
	aggCopy := *agg
	aggCopy.Input = &filter
	return aggCopy, true
}

func rewriteExprField(e Expr, from, to string) (Expr, bool) {
	switch n := e.(type) {
	case FieldPath:
		if n.Path == from {
			return FieldPath{Path: to}, true
		}
		return n, false
	case *FieldPath:
		if n != nil && n.Path == from {
			return FieldPath{Path: to}, true
		}
		return e, false
	case BinaryOp:
		l, lc := rewriteExprField(n.Left, from, to)
		r, rc := rewriteExprField(n.Right, from, to)
		if !lc && !rc {
			return n, false
		}
		return BinaryOp{Op: n.Op, Left: l, Right: r}, true
	case UnaryOp:
		o, oc := rewriteExprField(n.Operand, from, to)
		if !oc {
			return n, false
		}
		return UnaryOp{Op: n.Op, Operand: o}, true
	case Call:
		args := make([]Expr, len(n.Args))
		changed := false
		for i, a := range n.Args {
			na, c := rewriteExprField(a, from, to)
			args[i] = na
			changed = changed || c
		}
		if !changed {
			return n, false
		}
		return Call{Name: n.Name, Args: args}, true
	}
	return e, false
}

// --- limit / top-K pushdown ---

func (o *Optimizer) pushLimitRec(p *LogicalPlan, trace *[]TraceEntry) {
	if p == nil {
		return
	}
	if p.Kind == PlanLimit && p.Input != nil {
		in := p.Input
		switch in.Kind {
		case PlanSort:
			before := p.ExplainString()
			out := LogicalPlan{
				Kind:       PlanTopK,
				Input:      in.Input,
				Keys:       in.Keys,
				SortKeys:   append([]SortField(nil), in.SortKeys...),
				Limit:      p.Limit,
				Offset:     p.Offset,
				Collection: p.Collection,
			}
			*p = out
			*trace = append(*trace, TraceEntry{Pass: "limit_pushdown", Message: "converted Limit(Sort) to TopK", Before: before, After: p.ExplainString()})
		case PlanSkip:
			if in.Input != nil && in.Input.Kind == PlanSort {
				before := p.ExplainString()
				sort := in.Input
				out := LogicalPlan{
					Kind:       PlanTopK,
					Input:      sort.Input,
					Keys:       sort.Keys,
					SortKeys:   append([]SortField(nil), sort.SortKeys...),
					Limit:      p.Limit,
					Offset:     in.Offset + p.Offset,
					Collection: p.Collection,
				}
				*p = out
				*trace = append(*trace, TraceEntry{Pass: "limit_pushdown", Message: "converted Limit(Skip(Sort)) to TopK", Before: before, After: p.ExplainString()})
			}
		case PlanTopK:
			if in.Limit == 0 || (p.Limit > 0 && p.Limit < in.Limit) {
				if p.Limit > 0 {
					in.Limit = p.Limit
				}
			}
			if p.Offset > 0 {
				in.Offset += p.Offset
			}
			*p = *in.DeepCopy()
			*trace = append(*trace, TraceEntry{Pass: "limit_pushdown", Message: "merged nested Limit into TopK"})
		case PlanLimit:
			if in.Limit == 0 || (p.Limit > 0 && p.Limit < in.Limit) {
				in.Limit = p.Limit
			}
			*p = *in.DeepCopy()
			*trace = append(*trace, TraceEntry{Pass: "limit_pushdown", Message: "merged nested Limits"})
		case PlanProject:
			// Limit over Project: push limit below the projection (project is row-preserving).
			before := p.ExplainString()
			limitCopy := *p
			limitCopy.Input = in.Input
			proj := *in
			proj.Input = &limitCopy
			*p = proj
			*trace = append(*trace, TraceEntry{Pass: "limit_pushdown", Message: "pushed Limit below Project", Before: before, After: p.ExplainString()})
		}
	}
	if p.Kind == PlanSkip && p.Input != nil {
		switch p.Input.Kind {
		case PlanTopK:
			top := *p.Input
			top.Offset += p.Offset
			*p = top
			*trace = append(*trace, TraceEntry{Pass: "limit_pushdown", Message: "merged Skip into TopK offset"})
		case PlanSkip:
			*p = *p.Input.DeepCopy()
			p.Offset += 0
		}
	}
	if p.Input != nil {
		o.pushLimitRec(p.Input, trace)
	}
	for i := range p.Inputs {
		o.pushLimitRec(&p.Inputs[i], trace)
	}
}

// --- projection pruning ---

type projectionAnalysis struct {
	ok        bool
	inclusion bool
	simple    bool // only simple field include/exclude flags (no computed exprs)
	legacy    bool // derived from legacy Spec JSON (default _id semantics)
	fields    []ProjectField
}

func isFieldPathExpr(e Expr) (string, bool) {
	switch n := e.(type) {
	case FieldPath:
		return n.Path, true
	case *FieldPath:
		if n != nil {
			return n.Path, true
		}
	}
	return "", false
}

func analyzeProjection(p *LogicalPlan) projectionAnalysis {
	if p == nil || p.Kind != PlanProject {
		return projectionAnalysis{}
	}
	if len(p.Projection) > 0 {
		fields := copyProjectFields(p.Projection)
		allExcl := true
		for i := range fields {
			if fields[i].Expr != nil {
				allExcl = false
				if path, ok := isFieldPathExpr(fields[i].Expr); ok {
					if fields[i].Path == "" {
						fields[i].Path = path
					}
				}
			}
			if fields[i].Include {
				allExcl = false
			}
		}
		inclusion := !allExcl
		simple := true
		for _, f := range fields {
			if f.Expr != nil {
				if path, ok := isFieldPathExpr(f.Expr); !ok || path != f.Path {
					simple = false
				}
			}
			if f.Path == "" {
				simple = false
			}
		}
		if !inclusion && allExcl {
			// exclusion projection
			for _, f := range fields {
				if f.Include || f.Expr != nil {
					inclusion = true
				}
			}
		}
		return projectionAnalysis{ok: true, inclusion: inclusion, simple: simple, fields: fields}
	}
	if p.Spec == "" {
		return projectionAnalysis{ok: true, inclusion: true, simple: true, fields: nil}
	}
	doc, err := codec.FromJSON(p.Spec)
	if err != nil {
		return projectionAnalysis{}
	}
	hasTrue := false
	allFlags := true
	for _, f := range doc {
		if f.Key == "_id" {
			continue
		}
		switch f.Value.Kind {
		case core.KindBool:
			allFlags = allFlags && true
			if f.Value.Bool {
				hasTrue = true
			}
		case core.KindInt32, core.KindInt64, core.KindDouble:
			num, _ := numericFloat(f.Value)
			if num == 1 {
				hasTrue = true
			} else if num != 0 {
				allFlags = false
			}
		default:
			allFlags = false
			hasTrue = true
		}
	}
	if !allFlags {
		// validate simple flags for _id too
		idOK := true
		for _, f := range doc {
			if f.Key == "_id" && !isProjectionFlag(f.Value) {
				idOK = false
			}
		}
		if !idOK {
			return projectionAnalysis{}
		}
		return projectionAnalysis{ok: true, inclusion: true, simple: false, legacy: true}
	}
	inclusion := hasTrue
	if len(doc) == 1 && doc[0].Key == "_id" {
		inclusion = isTruthyFlagFlag(doc[0].Value)
	}
	fields := make([]ProjectField, 0, len(doc)+1)
	idSeen := false
	for _, f := range doc {
		val := isTruthyFlagFlag(f.Value)
		if f.Key == "_id" {
			idSeen = true
		}
		if inclusion {
			if val {
				fields = append(fields, ProjectField{Path: f.Key, Include: true})
			}
		} else {
			// exclusion: record exclusions as Include=false
			if !val {
				fields = append(fields, ProjectField{Path: f.Key, Include: false})
			} else if f.Key == "_id" {
				fields = append(fields, ProjectField{Path: "_id", Include: true})
			}
		}
	}
	if inclusion && !idSeen {
		fields = append([]ProjectField{{Path: "_id", Include: true}}, fields...)
	}
	_ = idSeen
	return projectionAnalysis{ok: true, inclusion: inclusion, simple: true, legacy: true, fields: fields}
}

func isTruthyFlagFlag(v core.Value) bool {
	if isProjectionFlag(v) {
		return isTruthyFlag(v)
	}
	return false
}

func setProjectionFields(p *LogicalPlan, fields []ProjectField, legacy bool) {
	p.Projection = fields
	if legacy {
		doc := make(core.Document, 0, len(fields))
		for _, f := range fields {
			if f.Include {
				doc = append(doc, core.Field{Key: f.Path, Value: intValue(1)})
			} else {
				doc = append(doc, core.Field{Key: f.Path, Value: intValue(0)})
			}
		}
		p.Spec = canonicalDocJSON(doc)
	}
}

func projectionInputFields(fields []ProjectField) []string {
	set := map[string]bool{}
	for _, f := range fields {
		if f.Expr != nil {
			for _, path := range exprFields(f.Expr) {
				set[path] = true
			}
		} else if f.Path != "" {
			set[f.Path] = true
		}
	}
	return sortedFieldSet(set)
}

func sortedFieldSet(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func unionFieldSet(a map[string]bool, add []string) map[string]bool {
	out := make(map[string]bool, len(a)+len(add))
	for k := range a {
		out[k] = true
	}
	for _, f := range add {
		out[f] = true
	}
	return out
}

func (o *Optimizer) pruneProjections(p *LogicalPlan, required map[string]bool, constrained bool, trace *[]TraceEntry) {
	if p == nil {
		return
	}
	switch p.Kind {
	case PlanProject:
		info := analyzeProjection(p)
		if !info.ok {
			o.pruneProjections(p.Input, nil, false, trace)
			return
		}
		if info.inclusion {
			fields := info.fields
			if constrained && len(fields) > 0 {
				kept := make([]ProjectField, 0, len(fields))
				for _, f := range fields {
					if f.Path == "" || required[f.Path] {
						kept = append(kept, f)
					} else if f.Path == "_id" && required["_id"] {
						kept = append(kept, f)
					}
				}
				if len(kept) < len(fields) {
					before := p.ExplainString()
					setProjectionFields(p, kept, info.legacy)
					*trace = append(*trace, TraceEntry{Pass: "projection_pruning", Message: "pruned unused projection fields", Before: before, After: p.ExplainString()})
					fields = kept
				}
			}
			childReq := map[string]bool{}
			for _, f := range projectionInputFields(fields) {
				childReq[f] = true
			}
			o.pruneProjections(p.Input, childReq, true, trace)
		} else {
			o.pruneProjections(p.Input, nil, false, trace)
		}
	case PlanFilter:
		if constrained {
			fields, ok := predicatePaths(p)
			if ok {
				o.pruneProjections(p.Input, unionFieldSet(required, fields), true, trace)
			} else {
				o.pruneProjections(p.Input, nil, false, trace)
			}
		} else {
			o.pruneProjections(p.Input, nil, false, trace)
		}
	case PlanSort, PlanTopK:
		if constrained {
			o.pruneProjections(p.Input, unionFieldSet(required, sortPaths(p)), true, trace)
		} else {
			o.pruneProjections(p.Input, nil, false, trace)
		}
	case PlanLimit, PlanSkip, PlanMaterialize, PlanSample, PlanOut, PlanMerge:
		o.pruneProjections(p.Input, required, constrained, trace)
	case PlanDistinct:
		if constrained {
			o.pruneProjections(p.Input, unionFieldSet(required, exprFields(p.FieldExpr)), true, trace)
		} else {
			o.pruneProjections(p.Input, nil, false, trace)
		}
	case PlanUnwind:
		if constrained {
			add := []string{p.Path}
			o.pruneProjections(p.Input, unionFieldSet(required, add), true, trace)
		} else {
			o.pruneProjections(p.Input, nil, false, trace)
		}
	case PlanAggregate:
		if constrained && p.GroupExpr != nil {
			needed := map[string]bool{}
			childReq := map[string]bool{}
			if required["_id"] {
				needed["_id"] = true
				for _, f := range exprFields(p.GroupExpr) {
					childReq[f] = true
				}
			}
			kept := make([]AggSpec, 0, len(p.AggregateSpecs))
			for _, spec := range p.AggregateSpecs {
				outName := aggOutputName(spec)
				if required[outName] {
					kept = append(kept, spec)
					if spec.Expr != nil {
						for _, f := range exprFields(spec.Expr) {
							childReq[f] = true
						}
					}
					for _, a := range spec.Args {
						for _, f := range exprFields(a) {
							childReq[f] = true
						}
					}
				}
			}
			if len(kept) < len(p.AggregateSpecs) {
				before := p.ExplainString()
				p.AggregateSpecs = kept
				*trace = append(*trace, TraceEntry{Pass: "projection_pruning", Message: "pruned unused aggregate columns", Before: before, After: p.ExplainString()})
			}
			o.pruneProjections(p.Input, childReq, true, trace)
		} else {
			o.pruneProjections(p.Input, nil, false, trace)
		}
	case PlanScan, PlanIndexScan:
		if constrained && len(required) > 0 {
			paths := sortedFieldSet(required)
			fields := make([]ProjectField, 0, len(paths))
			for _, path := range paths {
				fields = append(fields, ProjectField{Path: path, Include: true})
			}
			if len(fields) != len(p.Projection) {
				p.Projection = fields
				*trace = append(*trace, TraceEntry{Pass: "projection_pruning", Message: "pushed field projection into scan"})
			}
		}
	case PlanLookup:
		if constrained {
			req := unionFieldSet(required, nil)
			if p.LocalField != "" {
				req[p.LocalField] = true
			}
			// AsField output is produced here; remove it from child requirements.
			if p.AsField != "" {
				delete(req, p.AsField)
			}
			o.pruneProjections(p.Input, req, true, trace)
		} else {
			o.pruneProjections(p.Input, nil, false, trace)
		}
	default:
		if p.Input != nil {
			o.pruneProjections(p.Input, required, constrained, trace)
		}
		for i := range p.Inputs {
			o.pruneProjections(&p.Inputs[i], required, constrained, trace)
		}
	}
}

// --- predicate helpers ---

func predicatePaths(p *LogicalPlan) ([]string, bool) {
	if p == nil || p.Kind != PlanFilter {
		return nil, true
	}
	if p.PredicateExpr != nil {
		return exprFields(p.PredicateExpr), true
	}
	if p.Predicate == "" {
		return nil, true
	}
	doc, err := codec.FromJSON(p.Predicate)
	if err != nil {
		if v, e := parseJSONValue(p.Predicate); e == nil && v.Kind == core.KindDocument {
			doc = v.Doc
		} else {
			return nil, false
		}
	}
	set := map[string]bool{}
	ok := collectFilterFields(doc, set)
	return sortedFieldSet(set), ok
}

func collectFilterFields(doc core.Document, set map[string]bool) bool {
	ok := true
	for _, f := range doc {
		switch f.Key {
		case "$and", "$or", "$nor":
			if f.Value.Kind == core.KindArray {
				for _, el := range f.Value.Array {
					if el.Kind == core.KindDocument {
						if !collectFilterFields(el.Doc, set) {
							ok = false
						}
					}
				}
			} else {
				ok = false
			}
		case "$expr", "$where", "$text", "$comment", "$jsonSchema":
			ok = false
		default:
			if strings.HasPrefix(f.Key, "$") {
				ok = false
				continue
			}
			set[f.Key] = true
		}
	}
	return ok
}

func exprFields(e Expr) []string {
	if e == nil {
		return nil
	}
	set := map[string]bool{}
	Walk(e, func(node Expr) bool {
		switch n := node.(type) {
		case FieldPath:
			set[n.Path] = true
		case *FieldPath:
			if n != nil {
				set[n.Path] = true
			}
		case Variable, *Variable, Literal, *Literal, AggRef, *AggRef:
			// no fields
		}
		return true
	})
	return sortedFieldSet(set)
}

func sortFieldsOf(p *LogicalPlan) []SortField {
	if len(p.SortKeys) > 0 {
		return append([]SortField(nil), p.SortKeys...)
	}
	if p.Keys == "" {
		return nil
	}
	doc, err := codec.FromJSON(p.Keys)
	if err != nil {
		return nil
	}
	out := make([]SortField, 0, len(doc))
	for _, f := range doc {
		dir := int64(1)
		if n, ok := numericFloat(f.Value); ok {
			dir = int64(n)
		}
		out = append(out, SortField{Path: f.Key, Descending: dir < 0})
	}
	return out
}

func sortPaths(p *LogicalPlan) []string {
	sfs := sortFieldsOf(p)
	out := make([]string, 0, len(sfs))
	for _, sf := range sfs {
		out = append(out, sf.Path)
	}
	return out
}

// summarizePredicate builds an index.PredicateSummary for a filter plan.
func summarizePredicate(p *LogicalPlan) (index.PredicateSummary, error) {
	if p == nil {
		return index.PredicateSummary{}, nil
	}
	if p.PredicateExpr != nil {
		return summarizeExprPredicate(p.PredicateExpr), nil
	}
	if p.Predicate == "" {
		return index.PredicateSummary{}, nil
	}
	doc, err := codec.FromJSON(p.Predicate)
	if err != nil {
		if v, e := parseJSONValue(p.Predicate); e == nil && v.Kind == core.KindDocument {
			doc = v.Doc
		} else {
			return index.PredicateSummary{}, nil
		}
	}
	return summarizeFilterDoc(doc), nil
}

func summarizeFilterDoc(doc core.Document) index.PredicateSummary {
	var sum index.PredicateSummary
	for _, f := range doc {
		switch f.Key {
		case "$and":
			if f.Value.Kind == core.KindArray {
				for _, el := range f.Value.Array {
					if el.Kind != core.KindDocument {
						continue
					}
					child := summarizeFilterDoc(el.Doc)
					sum.Fields = append(sum.Fields, child.Fields...)
					if len(child.Or) > 0 {
						// AND of an OR: keep OR branches (conjunction over fields
						// cannot be merged trivially; branch summaries include
						// common fields).
						for i := range child.Or {
							child.Or[i] = append(append([]index.PredicateFieldSummary(nil), child.Or[i]...), sum.Fields...)
						}
						sum.Or = append(sum.Or, child.Or...)
					}
				}
			}
		case "$or":
			if f.Value.Kind == core.KindArray {
				var branches [][]index.PredicateFieldSummary
				for _, el := range f.Value.Array {
					if el.Kind != core.KindDocument {
						continue
					}
					child := summarizeFilterDoc(el.Doc)
					if len(child.Or) > 0 {
						branches = append(branches, child.Or...)
					} else {
						branches = append(branches, child.Fields)
					}
				}
				sum.Or = append(sum.Or, branches...)
			}
		default:
			if strings.HasPrefix(f.Key, "$") {
				continue
			}
			sum.Fields = append(sum.Fields, summarizeFieldCondition(f.Key, f.Value)...)
		}
	}
	return sum
}

func summarizeFieldCondition(path string, v core.Value) []index.PredicateFieldSummary {
	if v.Kind == core.KindDocument && len(v.Doc) > 0 {
		allOps := true
		for _, f := range v.Doc {
			if !strings.HasPrefix(f.Key, "$") {
				allOps = false
				break
			}
		}
		if allOps {
			var out []index.PredicateFieldSummary
			for _, f := range v.Doc {
				switch f.Key {
				case "$eq":
					out = append(out, index.PredicateFieldSummary{Path: path, Op: "eq", Values: []core.Value{f.Value.Clone()}})
				case "$gt", "$gte", "$lt", "$lte":
					op := strings.TrimPrefix(f.Key, "$")
					out = append(out, index.PredicateFieldSummary{Path: path, Op: op, Values: []core.Value{f.Value.Clone()}})
				case "$in":
					if f.Value.Kind == core.KindArray {
						out = append(out, index.PredicateFieldSummary{Path: path, Op: "in", Values: cloneValuesSlice(f.Value.Array)})
					}
				}
			}
			return out
		}
	}
	return []index.PredicateFieldSummary{{Path: path, Op: "eq", Values: []core.Value{v.Clone()}}}
}

func cloneValuesSlice(in []core.Value) []core.Value {
	out := make([]core.Value, len(in))
	for i := range in {
		out[i] = in[i].Clone()
	}
	return out
}

func summarizeExprPredicate(e Expr) index.PredicateSummary {
	switch n := e.(type) {
	case BinaryOp:
		op := normalizeSummaryOp(n.Op)
		switch op {
		case "and":
			l := summarizeExprPredicate(n.Left)
			r := summarizeExprPredicate(n.Right)
			return combineAndSummaries(l, r)
		case "or":
			l := summarizeExprPredicate(n.Left)
			r := summarizeExprPredicate(n.Right)
			var branches [][]index.PredicateFieldSummary
			if len(l.Or) > 0 {
				branches = append(branches, l.Or...)
			} else if len(l.Fields) > 0 {
				branches = append(branches, l.Fields)
			}
			if len(r.Or) > 0 {
				branches = append(branches, r.Or...)
			} else if len(r.Fields) > 0 {
				branches = append(branches, r.Fields)
			}
			return index.PredicateSummary{Or: branches}
		case "eq", "gt", "gte", "lt", "lte":
			return comparisonSummary(op, n.Left, n.Right)
		}
	case *BinaryOp:
		if n != nil {
			return summarizeExprPredicate(*n)
		}
	case Call:
		op := normalizeSummaryOp(n.Name)
		switch op {
		case "and":
			var cur index.PredicateSummary
			for i, a := range n.Args {
				s := summarizeExprPredicate(a)
				if i == 0 {
					cur = s
				} else {
					cur = combineAndSummaries(cur, s)
				}
			}
			return cur
		case "or":
			var branches [][]index.PredicateFieldSummary
			for _, a := range n.Args {
				s := summarizeExprPredicate(a)
				if len(s.Or) > 0 {
					branches = append(branches, s.Or...)
				} else if len(s.Fields) > 0 {
					branches = append(branches, s.Fields)
				}
			}
			return index.PredicateSummary{Or: branches}
		case "eq", "gt", "gte", "lt", "lte":
			if len(n.Args) == 2 {
				return comparisonSummary(op, n.Args[0], n.Args[1])
			}
		}
	case *Call:
		if n != nil {
			return summarizeExprPredicate(*n)
		}
	}
	return index.PredicateSummary{}
}

func combineAndSummaries(l, r index.PredicateSummary) index.PredicateSummary {
	out := index.PredicateSummary{Fields: append(append([]index.PredicateFieldSummary(nil), l.Fields...), r.Fields...)}
	if len(l.Or) > 0 && len(r.Or) > 0 {
		for _, lb := range l.Or {
			for _, rb := range r.Or {
				out.Or = append(out.Or, append(append([]index.PredicateFieldSummary(nil), lb...), rb...))
			}
		}
	} else if len(l.Or) > 0 {
		for _, lb := range l.Or {
			out.Or = append(out.Or, append(append([]index.PredicateFieldSummary(nil), lb...), r.Fields...))
		}
	} else if len(r.Or) > 0 {
		for _, rb := range r.Or {
			out.Or = append(out.Or, append(append([]index.PredicateFieldSummary(nil), rb...), l.Fields...))
		}
	}
	return out
}

func normalizeSummaryOp(op string) string {
	switch strings.ToLower(strings.TrimPrefix(op, "$")) {
	case "and":
		return "and"
	case "or":
		return "or"
	case "eq", "=", "==":
		return "eq"
	case "gt", ">":
		return "gt"
	case "gte", ">=":
		return "gte"
	case "lt", "<":
		return "lt"
	case "lte", "<=":
		return "lte"
	}
	return ""
}

func comparisonSummary(op string, left, right Expr) index.PredicateSummary {
	lp, lok := isFieldPathExpr(left)
	rp, rok := isFieldPathExpr(right)
	llit, lLitOK := unwrapLiteral(left)
	rlit, rLitOK := unwrapLiteral(right)
	if lok && rLitOK {
		return index.PredicateSummary{Fields: []index.PredicateFieldSummary{{Path: lp, Op: op, Values: []core.Value{rlit}}}}
	}
	if rok && lLitOK {
		flipped := op
		switch op {
		case "gt":
			flipped = "lt"
		case "gte":
			flipped = "lte"
		case "lt":
			flipped = "gt"
		case "lte":
			flipped = "gte"
		}
		return index.PredicateSummary{Fields: []index.PredicateFieldSummary{{Path: rp, Op: flipped, Values: []core.Value{llit}}}}
	}
	return index.PredicateSummary{}
}

// --- index selection ---

type indexSelContext struct {
	stats StatsCatalog
	cm    CostModel
	cfg   OptimizerConfig
	res   *OptimizeResult
}

func catalogIndexes(stats StatsCatalog, coll string) []index.IndexSpec {
	if ic, ok := stats.(IndexCatalog); ok {
		return ic.CollectionIndexes(coll)
	}
	return nil
}

func indexStatsFor(stats StatsCatalog, coll, name string) index.IndexStats {
	if p, ok := stats.(IndexStatsProvider); ok {
		return p.IndexStatistics(coll, name)
	}
	return index.IndexStats{}
}

func collectionStatsOf(stats StatsCatalog, coll string) CollectionStats {
	if stats == nil {
		return CollectionStats{}
	}
	cs, ok := stats.CollectionStats(coll)
	if !ok {
		return CollectionStats{}
	}
	return cs
}

func sortSummariesOf(p *LogicalPlan) []index.SortKeySummary {
	sfs := sortFieldsOf(p)
	if len(sfs) == 0 {
		return nil
	}
	out := make([]index.SortKeySummary, len(sfs))
	for i, sf := range sfs {
		out[i] = index.SortKeySummary{Path: sf.Path, Desc: sf.Descending}
	}
	return out
}

func boundsToQueryBounds(bs *index.BoundsSummary) *IndexBounds {
	if bs == nil {
		return nil
	}
	out := &IndexBounds{Reverse: bs.Reverse}
	out.Fields = make([]IndexBound, len(bs.Fields))
	for i, f := range bs.Fields {
		out.Fields[i] = IndexBound{
			Field: f.Field, Low: f.Low.Clone(), High: f.High.Clone(),
			HasLow: f.HasLow, HasHigh: f.HasHigh,
			LowInclusive: f.LowInclusive, HighInclusive: f.HighInclusive, Prefix: f.Prefix,
		}
	}
	return out
}

func filteredPredicate(pred index.PredicateSummary, fields map[string]bool) index.PredicateSummary {
	var out index.PredicateSummary
	for _, f := range pred.Fields {
		if fields[f.Path] {
			out.Fields = append(out.Fields, f)
		}
	}
	return out
}

func (o *Optimizer) selectIndexes(p *LogicalPlan, stats StatsCatalog, cm CostModel, cfg OptimizerConfig, res *OptimizeResult) error {
	return o.selectIndexesRec(p, stats, cm, cfg, res, nil)
}

func (o *Optimizer) selectIndexesRec(p *LogicalPlan, stats StatsCatalog, cm CostModel, cfg OptimizerConfig, res *OptimizeResult, pendingSort []index.SortKeySummary) error {
	if p == nil {
		return nil
	}
	switch p.Kind {
	case PlanSort, PlanTopK:
		sorts := sortSummariesOf(p)
		if p.Input != nil {
			switch p.Input.Kind {
			case PlanFilter:
				return o.selectIndexesRec(p.Input, stats, cm, cfg, res, sorts)
			case PlanScan:
				synthetic := &LogicalPlan{Kind: PlanFilter, Input: p.Input}
				newInput, err := o.chooseAccessPath(synthetic, p.Input, stats, cm, cfg, res, sorts)
				if err != nil {
					return err
				}
				if newInput != nil {
					*p.Input = *newInput
				}
				return nil
			}
		}
		if p.Input != nil {
			return o.selectIndexesRec(p.Input, stats, cm, cfg, res, nil)
		}
	case PlanFilter:
		if p.Input != nil && p.Input.Kind == PlanScan {
			newInput, err := o.chooseAccessPath(p, p.Input, stats, cm, cfg, res, pendingSort)
			if err != nil {
				return err
			}
			if newInput != nil {
				*p.Input = *newInput
			}
			return nil
		}
		if p.Input != nil {
			return o.selectIndexesRec(p.Input, stats, cm, cfg, res, nil)
		}
	default:
		if p.Input != nil {
			if err := o.selectIndexesRec(p.Input, stats, cm, cfg, res, nil); err != nil {
				return err
			}
		}
		for i := range p.Inputs {
			if err := o.selectIndexesRec(&p.Inputs[i], stats, cm, cfg, res, nil); err != nil {
				return err
			}
		}
	}
	return nil
}

func (o *Optimizer) chooseAccessPath(filter *LogicalPlan, scan *LogicalPlan, stats StatsCatalog, cm CostModel, cfg OptimizerConfig, res *OptimizeResult, pendingSort []index.SortKeySummary) (*LogicalPlan, error) {
	coll := scan.Collection
	cs := collectionStatsOf(stats, coll)
	pred, err := summarizePredicate(filter)
	if err != nil {
		return nil, err
	}
	specs := catalogIndexes(stats, coll)
	required := scanRequiredFields(scan)
	var coveringFields []string
	if required != nil {
		coveringFields = sortedFieldSet(required)
	} else {
		coveringFields = nil // all fields needed: not covering
	}
	// If scan has no projection (nil), covering is impossible.
	if scan.Projection == nil {
		coveringFields = nil
	}
	avgSize := cs.AvgDocSize
	if avgSize <= 0 {
		avgSize = 100
	}
	// Sequential scan alternative (with filter and optional sort).
	seq := cm.SeqScanCost(cs.DocCount, avgSize)
	seqTotal := seq.Total + float64(cs.DocCount)*cm.FilterPerDoc
	finalRows := EstimatePredicateRows(cs, pred, cm)
	if len(pendingSort) > 0 {
		seqTotal += cm.SortCost(finalRows)
	}
	alternatives := []PlanAlternative{{
		Name: "SeqScan", Kind: PlanScan, Cost: seqTotal, Rows: finalRows,
		Reason: "full collection scan",
	}}

	type cand struct {
		summary index.IndexSummary
		match   index.CandidateMatch
		cost    CostEstimate
		rows    float64
		total   float64
		altIdx  int
	}
	var cands []cand
	for _, spec := range specs {
		if spec.Hidden {
			continue
		}
		is := indexStatsFor(stats, coll, spec.Name)
		summary := index.SummarizeIndex(spec, is)
		if summary.Height <= 0 {
			summary.Height = index.EstimateIndexHeight(is.Entries)
		}
		match, ok := index.MatchIndex(summary, pred, pendingSort, coveringFields)
		if !ok {
			alternatives = append(alternatives, PlanAlternative{
				Name: summary.Name, Kind: PlanIndexScan, Cost: math.Inf(1),
				Reason: "no matching index prefix or sort order",
			})
			continue
		}
		matchedFields := map[string]bool{}
		if match.Bounds != nil {
			for _, b := range match.Bounds.Fields {
				matchedFields[b.Field] = true
			}
		}
		seekRows := finalRows
		if match.PrefixMatch == 0 {
			seekRows = float64(cs.DocCount)
		} else if len(matchedFields) > 0 {
			seekRows = EstimatePredicateRows(cs, filteredPredicate(pred, matchedFields), cm)
		} else {
			seekRows = finalRows
		}
		cost := cm.IndexScanCost(summary.Height, seekRows, match.Covering, avgSize, match.PrefixMatch < countPredicateFields(pred))
		if len(pendingSort) > 0 && !match.ProvidesSort {
			cost.Total += cm.SortCost(finalRows)
			cost.CPU += cm.SortCost(finalRows)
		}
		reason := fmt.Sprintf("prefix=%d eq=%d covering=%v sort=%v", match.PrefixMatch, match.EqualityPrefix, match.Covering, match.ProvidesSort)
		alternatives = append(alternatives, PlanAlternative{
			Name: summary.Name, Kind: PlanIndexScan, Cost: cost.Total, Rows: seekRows,
			Covering: match.Covering, ProvidesSort: match.ProvidesSort, Reason: reason,
		})
		cands = append(cands, cand{summary: summary, match: match, cost: cost, rows: seekRows, total: cost.Total, altIdx: len(alternatives) - 1})
	}

	// Determine forced hint.
	hint := cfg.HintIndex
	if hint == "" {
		hint = extractPlanHint(filter) // plan.Args hint if present
	}
	chosenAlt := -1 // index into alternatives (0 = seq scan)
	var chosenPlan *LogicalPlan
	var chosenIsScan bool
	bestTotal := seqTotal
	if hint != "" {
		found := false
		for i := range cands {
			if cands[i].summary.Name == hint {
				found = true
				bestTotal = cands[i].total
				chosenAlt = cands[i].altIdx
				chosenPlan = buildIndexScanPlan(coll, scan, &cands[i].summary, &cands[i].match, nil)
				break
			}
		}
		if !found {
			return nil, core.Newf(core.KindValidation, "hint index %q not found or not usable for collection %q", hint, coll)
		}
	} else {
		chosenIsScan = true
		for i := range cands {
			if cands[i].total < bestTotal {
				bestTotal = cands[i].total
				chosenAlt = cands[i].altIdx
				chosenPlan = buildIndexScanPlan(coll, scan, &cands[i].summary, &cands[i].match, nil)
				chosenIsScan = false
			}
		}
		// Index intersection: two selective equality/range indexes.
		if cfg.EnableIndexIntersection && len(cands) >= 2 {
			bestI, bestJ := -1, -1
			bestInterTotal := bestTotal
			for i := 0; i < len(cands); i++ {
				if cands[i].match.PrefixMatch == 0 || cands[i].match.Bounds == nil {
					continue
				}
				for j := i + 1; j < len(cands); j++ {
					if cands[j].match.PrefixMatch == 0 || cands[j].match.Bounds == nil {
						continue
					}
					// Require different leading fields to be meaningful.
					if cands[i].match.Bounds.Fields[0].Field == cands[j].match.Bounds.Fields[0].Field {
						continue
					}
					fields := map[string]bool{}
					for _, b := range cands[i].match.Bounds.Fields {
						fields[b.Field] = true
					}
					for _, b := range cands[j].match.Bounds.Fields {
						fields[b.Field] = true
					}
					rows := EstimatePredicateRows(cs, filteredPredicate(pred, fields), cm)
					interCost := cm.IndexIntersectCost([]int{cands[i].summary.Height, cands[j].summary.Height}, rows, avgSize, false)
					if len(pendingSort) > 0 {
						interCost.Total += cm.SortCost(finalRows)
					}
					alternatives = append(alternatives, PlanAlternative{
						Name: cands[i].summary.Name + "+" + cands[j].summary.Name, Kind: PlanIndexIntersect,
						Cost: interCost.Total, Rows: rows, Reason: "index intersection",
					})
					if interCost.Total < bestInterTotal {
						bestInterTotal = interCost.Total
						bestI, bestJ = i, j
						chosenAlt = len(alternatives) - 1
					}
				}
			}
			if bestI >= 0 {
				names := []string{cands[bestI].summary.Name, cands[bestJ].summary.Name}
				plan := &LogicalPlan{Kind: PlanIndexIntersect, Collection: coll, Indexes: names, IndexBounds: boundsToQueryBounds(cands[bestI].match.Bounds), Projection: cloneProjection(scan.Projection)}
				plan.Bounds = boundsJSON(cands[bestI].match.Bounds)
				chosenPlan = plan
				chosenIsScan = false
				bestTotal = bestInterTotal
			}
		}
		// Index union for top-level OR predicates.
		if len(pred.Or) > 0 && len(specs) > 0 {
			var unionNames []string
			unionHeights := []int{}
			totalRows := 0.0
			ok := true
			seenName := map[string]bool{}
			for _, branch := range pred.Or {
				branchPred := index.PredicateSummary{Fields: branch}
				var bestBranch *cand
				for _, spec := range specs {
					if spec.Hidden {
						continue
					}
					summary := index.SummarizeIndex(spec, indexStatsFor(stats, coll, spec.Name))
					match, matched := index.MatchIndex(summary, branchPred, nil, coveringFields)
					if !matched || match.PrefixMatch == 0 {
						continue
					}
					rows := EstimatePredicateRows(cs, branchPred, cm)
					cost := cm.IndexScanCost(summary.Height, rows, match.Covering, avgSize, true)
					if bestBranch == nil || cost.Total < bestBranch.total {
						matchCopy := match
						bestBranch = &cand{summary: summary, match: matchCopy, cost: cost, rows: rows, total: cost.Total}
					}
				}
				if bestBranch == nil {
					ok = false
					break
				}
				if !seenName[bestBranch.summary.Name] {
					seenName[bestBranch.summary.Name] = true
					unionNames = append(unionNames, bestBranch.summary.Name)
					unionHeights = append(unionHeights, bestBranch.summary.Height)
				}
				totalRows += bestBranch.rows
			}
			if ok && len(unionNames) > 0 {
				ucost := cm.IndexUnionCost(unionHeights, totalRows, avgSize, false)
				if len(pendingSort) > 0 {
					ucost.Total += cm.SortCost(totalRows)
				}
				alternatives = append(alternatives, PlanAlternative{
					Name: strings.Join(unionNames, "|"), Kind: PlanIndexUnion, Cost: ucost.Total,
					Rows: totalRows, Reason: "index union for OR predicate",
				})
				if hint == "" && ucost.Total < bestTotal {
					plan := &LogicalPlan{Kind: PlanIndexUnion, Collection: coll, Indexes: append([]string(nil), unionNames...), Projection: cloneProjection(scan.Projection)}
					chosenPlan = plan
					chosenAlt = len(alternatives) - 1
					bestTotal = ucost.Total
					chosenIsScan = false
				}
			}
		}
	}
	if chosenAlt >= 0 {
		alternatives[chosenAlt].Chosen = true
	} else {
		alternatives[0].Chosen = true
	}
	res.Alternatives = append(res.Alternatives, alternatives...)
	if chosenIsScan || chosenPlan == nil {
		// Keep the original scan, but copy any pruned projection already set.
		return nil, nil
	}
	res.Trace = append(res.Trace, TraceEntry{
		Pass:    "index_selection",
		Message: fmt.Sprintf("chose %s (cost=%.2f, seq=%.2f)", chosenPlan.Kind.String(), bestTotal, seqTotal),
	})
	return chosenPlan, nil
}

func countPredicateFields(pred index.PredicateSummary) int {
	paths := map[string]bool{}
	for _, f := range pred.Fields {
		paths[f.Path] = true
	}
	return len(paths)
}

func scanRequiredFields(scan *LogicalPlan) map[string]bool {
	if scan == nil || scan.Projection == nil {
		return nil
	}
	set := map[string]bool{}
	for _, f := range scan.Projection {
		if f.Path != "" {
			set[f.Path] = true
		}
	}
	return set
}

func cloneProjection(in []ProjectField) []ProjectField {
	if in == nil {
		return nil
	}
	return copyProjectFields(in)
}

func buildIndexScanPlan(coll string, scan *LogicalPlan, summary *index.IndexSummary, match *index.CandidateMatch, proj []ProjectField) *LogicalPlan {
	p := &LogicalPlan{
		Kind:        PlanIndexScan,
		Collection:  coll,
		Index:       summary.Name,
		IndexBounds: boundsToQueryBounds(match.Bounds),
		Projection:  cloneProjection(scan.Projection),
	}
	if proj != nil {
		p.Projection = proj
	}
	if match.Bounds != nil {
		p.Bounds = boundsJSON(match.Bounds)
	}
	return p
}

func boundsJSON(bs *index.BoundsSummary) string {
	if bs == nil {
		return ""
	}
	doc := core.Document{}
	for _, b := range bs.Fields {
		d := core.Document{}
		if b.HasLow {
			d = append(d, core.Field{Key: "low", Value: b.Low.Clone()})
		}
		if b.HasHigh {
			d = append(d, core.Field{Key: "high", Value: b.High.Clone()})
		}
		if b.Prefix {
			d = append(d, core.Field{Key: "prefix", Value: boolValue(true)})
		}
		doc = append(doc, core.Field{Key: b.Field, Value: docValue(d)})
	}
	if bs.Reverse {
		doc = append(doc, core.Field{Key: "$reverse", Value: boolValue(true)})
	}
	return canonicalDocJSON(doc)
}

func extractPlanHint(p *LogicalPlan) string {
	for cur := p; cur != nil; {
		if cur.Args != "" {
			doc, err := codec.FromJSON(cur.Args)
			if err == nil {
				if hv, ok := fieldFromDoc(doc, "hint"); ok {
					if hv.Kind == core.KindString {
						return hv.Str
					}
					if hv.Kind == core.KindDocument && len(hv.Doc) == 1 {
						return hv.Doc[0].Key
					}
				}
			}
		}
		cur = cur.Input
	}
	return ""
}

// --- join optimization ---

func (o *Optimizer) optimizeJoins(p *LogicalPlan, stats StatsCatalog, cm CostModel, cfg OptimizerConfig, res *OptimizeResult) error {
	if p == nil {
		return nil
	}
	if p.Kind == PlanLookup && p.Join != nil {
		// Collect the star-join lookup chain.
		var chain []LogicalPlan
		cur := p
		for cur.Kind == PlanLookup && cur.Join != nil {
			chain = append(chain, *cur.DeepCopy())
			cur = cur.Input
		}
		// Reverse to bottom-up execution order (innermost lookup first).
		for i, j := 0, len(chain)-1; i < j; i, j = i+1, j-1 {
			chain[i], chain[j] = chain[j], chain[i]
		}
		base := cur.DeepCopy()
		baseRows := estimatePlanRows(base, stats, cm)
		if baseRows < 1 {
			baseRows = 1
		}
		for i := range chain {
			o.planJoinStrategy(&chain[i], baseRows, stats, cm, res)
		}
		// Reorder star joins when allowed.
		if cfg.MaxJoinReorderRelations > 0 && len(chain) <= cfg.MaxJoinReorderRelations && len(chain) > 1 && canReorderStarJoins(chain) {
			ordered := reorderStarJoins(chain, stats, cm)
			changed := false
			for i := range ordered {
				if ordered[i].AsField != chain[i].AsField || ordered[i].RightCollection != chain[i].RightCollection || ordered[i].Join.RightCollection != chain[i].Join.RightCollection {
					changed = true
					break
				}
			}
			if changed {
				res.Trace = append(res.Trace, TraceEntry{Pass: "join_order", Message: fmt.Sprintf("reordered %d star joins by estimated cardinality", len(chain))})
				chain = ordered
			}
		}
		// Rebuild left-deep tree from execution order (innermost first).
		var acc *LogicalPlan = base
		for i := 0; i < len(chain); i++ {
			cp := chain[i]
			cp.Input = acc
			acc = &cp
		}
		*p = *acc
		return nil
	}
	if p.Input != nil {
		if err := o.optimizeJoins(p.Input, stats, cm, cfg, res); err != nil {
			return err
		}
	}
	for i := range p.Inputs {
		if err := o.optimizeJoins(&p.Inputs[i], stats, cm, cfg, res); err != nil {
			return err
		}
	}
	return nil
}

func (o *Optimizer) planJoinStrategy(p *LogicalPlan, leftRows float64, stats StatsCatalog, cm CostModel, res *OptimizeResult) {
	if p.Join == nil {
		return
	}
	rightColl := p.RightCollection
	if rightColl == "" {
		rightColl = p.Join.RightCollection
	}
	if p.Join.RightCollection == "" {
		p.Join.RightCollection = rightColl
	}
	if p.LocalField == "" {
		p.LocalField = p.Join.LocalField
	}
	if p.ForeignField == "" {
		p.ForeignField = p.Join.ForeignField
	}
	if p.AsField == "" {
		p.AsField = p.Join.AsField
	}
	foreignField := p.Join.ForeignField
	if foreignField == "" {
		foreignField = p.ForeignField
	}
	localField := p.Join.LocalField
	if localField == "" {
		localField = p.LocalField
	}
	rightStats := collectionStatsOf(stats, rightColl)
	rightRows := float64(rightStats.DocCount)
	if rightRows <= 0 {
		rightRows = 1
	}
	rightIndexed := false
	height := 1
	for _, spec := range catalogIndexes(stats, rightColl) {
		if len(spec.Keys) > 0 && spec.Keys[0].Path == foreignField {
			rightIndexed = true
			is := indexStatsFor(stats, rightColl, spec.Name)
			height = index.EstimateIndexHeight(is.Entries)
			break
		}
	}
	hashCost := cm.HashJoinCost(leftRows, rightRows)
	inlCost := cm.IndexNestedLoopJoinCost(leftRows, rightRows, height, rightIndexed)
	strategy := JoinStrategyHash
	if rightIndexed && inlCost.Total < hashCost.Total {
		strategy = JoinStrategyIndexNestedLoop
	}
	p.Join.Strategy = strategy
	res.Alternatives = append(res.Alternatives,
		PlanAlternative{Name: "hash_join", Kind: PlanLookup, Cost: hashCost.Total, Rows: leftRows, Chosen: strategy == JoinStrategyHash, Reason: "build+probe"},
		PlanAlternative{Name: "index_nested_loop_join", Kind: PlanLookup, Cost: inlCost.Total, Rows: leftRows, Chosen: strategy == JoinStrategyIndexNestedLoop, Reason: fmt.Sprintf("right_indexed=%v height=%d", rightIndexed, height)},
	)
	res.Trace = append(res.Trace, TraceEntry{Pass: "join_strategy", Message: fmt.Sprintf("lookup %s strategy=%s hash=%.2f index_nl=%.2f", rightColl, strategy, hashCost.Total, inlCost.Total)})
	if strategy == JoinStrategyHash {
		// Build runtime filter on the smaller side and push to the probe side.
		rf := &RuntimeFilterSpec{Bloom: []byte{1}}
		if rightRows <= leftRows {
			rf.BuildSide = "right"
			rf.BuildField = foreignField
			rf.Field = localField
			if fs, ok := rightStats.Fields[foreignField]; ok {
				rf.Min = append([]byte(nil), fs.Min...)
				rf.Max = append([]byte(nil), fs.Max...)
			}
		} else {
			rf.BuildSide = "left"
			rf.BuildField = localField
			rf.Field = foreignField
			leftStats := CollectionStats{}
			if p.Input != nil {
				leftColl := findScanCollection(p.Input)
				if leftColl != "" {
					leftStats = collectionStatsOf(stats, leftColl)
				}
			}
			if fs, ok := leftStats.Fields[localField]; ok {
				rf.Min = append([]byte(nil), fs.Min...)
				rf.Max = append([]byte(nil), fs.Max...)
			}
		}
		p.Join.RuntimeFilter = rf
	} else {
		p.Join.RuntimeFilter = nil
	}
}

func findScanCollection(p *LogicalPlan) string {
	for p != nil {
		if p.Collection != "" {
			return p.Collection
		}
		p = p.Input
	}
	return ""
}

func canReorderStarJoins(chain []LogicalPlan) bool {
	asNames := map[string]int{}
	for i := range chain {
		if chain[i].Join == nil {
			return false
		}
		j := chain[i].Join
		if j.LocalField == "" || j.ForeignField == "" || len(j.Pipeline) != 0 {
			return false
		}
		if j.AsField == "" {
			return false
		}
		asNames[j.AsField] = i
	}
	// Each lookup's localField must come from the base document or a lookup
	// that appears before it; no cycles.
	for i := range chain {
		first := strings.SplitN(chain[i].Join.LocalField, ".", 2)[0]
		if dep, ok := asNames[first]; ok && dep >= i {
			return false
		}
	}
	return true
}

type joinReorderNode struct {
	idx    int
	lookup LogicalPlan
	rows   float64
	deps   map[int]bool
}

func reorderStarJoins(chain []LogicalPlan, stats StatsCatalog, cm CostModel) []LogicalPlan {
	asNames := map[string]int{}
	for i := range chain {
		asNames[chain[i].Join.AsField] = i
	}
	nodes := make([]joinReorderNode, len(chain))
	for i := range chain {
		n := joinReorderNode{idx: i, lookup: chain[i], deps: map[int]bool{}}
		first := strings.SplitN(chain[i].Join.LocalField, ".", 2)[0]
		if dep, ok := asNames[first]; ok && dep < i {
			n.deps[dep] = true
		}
		rightColl := chain[i].RightCollection
		if rightColl == "" {
			rightColl = chain[i].Join.RightCollection
		}
		n.rows = float64(collectionStatsOf(stats, rightColl).DocCount)
		if n.rows <= 0 {
			n.rows = 1
		}
		nodes[i] = n
	}
	placed := map[int]bool{}
	var ordered []LogicalPlan
	for len(ordered) < len(nodes) {
		best := -1
		for i := range nodes {
			if placed[i] {
				continue
			}
			ready := true
			for d := range nodes[i].deps {
				if !placed[d] {
					ready = false
					break
				}
			}
			if !ready {
				continue
			}
			if best == -1 || nodes[i].rows < nodes[best].rows || (nodes[i].rows == nodes[best].rows && nodes[i].idx < nodes[best].idx) {
				best = i
			}
		}
		if best == -1 {
			return chain
		}
		placed[best] = true
		ordered = append(ordered, nodes[best].lookup)
	}
	return ordered
}

// --- plan row/cost estimation ---

func estimatePlanRows(p *LogicalPlan, stats StatsCatalog, cm CostModel) float64 {
	if p == nil {
		return 0
	}
	switch p.Kind {
	case PlanScan:
		return float64(collectionStatsOf(stats, p.Collection).DocCount)
	case PlanIndexScan, PlanIndexIntersect, PlanIndexUnion:
		cs := collectionStatsOf(stats, p.Collection)
		base := float64(cs.DocCount)
		if p.IndexBounds != nil {
			// Approximate with equality selectivity.
			return math.Max(1, base*cm.withDefaults().DefaultEqSelectivity)
		}
		return base
	case PlanFilter:
		in := estimatePlanRows(p.Input, stats, cm)
		if in <= 0 {
			return 0
		}
		pred, _ := summarizePredicate(p)
		cs := collectionStatsOf(stats, p.Collection)
		if p.Collection == "" && p.Input != nil {
			cs = collectionStatsOf(stats, findScanCollection(p.Input))
		}
		sel := EstimatePredicateSelectivity(cs, pred, cm)
		if sel <= 0 {
			return 0
		}
		rows := in * sel
		if rows < 1 {
			rows = 1
		}
		return rows
	case PlanProject, PlanMaterialize, PlanAddFields, PlanUnset, PlanReplaceRoot, PlanReplaceWith, PlanOut, PlanMerge:
		return estimatePlanRows(p.Input, stats, cm)
	case PlanSort, PlanSample:
		return estimatePlanRows(p.Input, stats, cm)
	case PlanLimit:
		in := estimatePlanRows(p.Input, stats, cm)
		if p.Limit > 0 && in > float64(p.Limit) {
			return float64(p.Limit)
		}
		return in
	case PlanTopK:
		in := estimatePlanRows(p.Input, stats, cm)
		if p.Offset > 0 {
			in = math.Max(0, in-float64(p.Offset))
		}
		if p.Limit > 0 && in > float64(p.Limit) {
			return float64(p.Limit)
		}
		return in
	case PlanSkip:
		in := estimatePlanRows(p.Input, stats, cm)
		return math.Max(0, in-float64(p.Offset))
	case PlanDistinct:
		return math.Max(1, estimatePlanRows(p.Input, stats, cm)*0.5)
	case PlanUnwind:
		return estimatePlanRows(p.Input, stats, cm) * 2
	case PlanAggregate:
		in := estimatePlanRows(p.Input, stats, cm)
		if in <= 0 {
			return 0
		}
		if isLiteralNull(p.GroupExpr) {
			return 1
		}
		// Estimate NDV of the group field when possible.
		cs := collectionStatsOf(stats, findScanCollection(p.Input))
		if path := groupFieldPath(p.GroupExpr); path != "" {
			if fs, ok := cs.Fields[path]; ok && fs.NDV > 0 {
				return math.Min(in, float64(fs.NDV))
			}
		}
		return math.Max(1, in*0.1)
	case PlanLookup:
		return estimatePlanRows(p.Input, stats, cm)
	case PlanUnion:
		var total float64
		for i := range p.Inputs {
			total += estimatePlanRows(&p.Inputs[i], stats, cm)
		}
		return total
	case PlanCount:
		return 1
	}
	if p.Input != nil {
		return estimatePlanRows(p.Input, stats, cm)
	}
	return 0
}

func isLiteralNull(e Expr) bool {
	if lit, ok := unwrapLiteral(e); ok {
		return lit.Kind == core.KindNull
	}
	return false
}

func groupFieldPath(e Expr) string {
	if p, ok := isFieldPathExpr(e); ok {
		return p
	}
	return ""
}

func estimatePlanCost(p *LogicalPlan, stats StatsCatalog, cm CostModel) CostEstimate {
	if p == nil {
		return CostEstimate{}
	}
	switch p.Kind {
	case PlanScan:
		cs := collectionStatsOf(stats, p.Collection)
		c := cm.SeqScanCost(cs.DocCount, cs.AvgDocSize)
		if len(p.Projection) > 0 {
			c.Total *= 0.8
			c.IO *= 0.8
		}
		return c
	case PlanIndexScan, PlanIndexIntersect, PlanIndexUnion:
		cs := collectionStatsOf(stats, p.Collection)
		rows := estimatePlanRows(p, stats, cm)
		height := index.EstimateIndexHeight(cs.DocCount)
		covering := p.Projection != nil
		var c CostEstimate
		switch p.Kind {
		case PlanIndexScan:
			c = cm.IndexScanCost(height, rows, covering, cs.AvgDocSize, true)
		case PlanIndexIntersect:
			c = cm.IndexIntersectCost([]int{height, height}, rows, cs.AvgDocSize, covering)
		case PlanIndexUnion:
			c = cm.IndexUnionCost([]int{height}, rows, cs.AvgDocSize, covering)
		}
		return c
	case PlanFilter:
		c := estimatePlanCost(p.Input, stats, cm)
		rows := estimatePlanRows(p, stats, cm)
		f := rows * cm.withDefaults().FilterPerDoc
		if rows < 1 {
			f = 0
		}
		c.Total += f
		c.CPU += f
		return c
	case PlanSort:
		c := estimatePlanCost(p.Input, stats, cm)
		s := cm.SortCost(estimatePlanRows(p.Input, stats, cm))
		c.Total += s
		c.CPU += s
		return c
	case PlanTopK:
		c := estimatePlanCost(p.Input, stats, cm)
		rows := estimatePlanRows(p.Input, stats, cm)
		if p.Limit > 0 && float64(p.Limit) < rows {
			rows = float64(p.Limit)
		}
		s := cm.SortCost(rows)
		c.Total += s
		c.CPU += s
		return c
	case PlanAggregate:
		c := estimatePlanCost(p.Input, stats, cm)
		f := cm.AggregateCost(estimatePlanRows(p.Input, stats, cm))
		c.Total += f
		c.CPU += f
		return c
	case PlanLookup:
		c := estimatePlanCost(p.Input, stats, cm)
		leftRows := estimatePlanRows(p.Input, stats, cm)
		rightRows := float64(collectionStatsOf(stats, p.RightCollection).DocCount)
		if p.Join != nil && p.Join.Strategy == JoinStrategyIndexNestedLoop {
			jc := cm.IndexNestedLoopJoinCost(leftRows, rightRows, 2, true)
			c.Total += jc.Total
			c.CPU += jc.CPU
		} else {
			jc := cm.HashJoinCost(leftRows, rightRows)
			c.Total += jc.Total
			c.CPU += jc.CPU
		}
		return c
	case PlanUnion:
		var total CostEstimate
		for i := range p.Inputs {
			ic := estimatePlanCost(&p.Inputs[i], stats, cm)
			total.Total += ic.Total
			total.CPU += ic.CPU
			total.IO += ic.IO
			total.Rows += ic.Rows
		}
		return total
	case PlanLimit, PlanSkip, PlanProject, PlanAddFields, PlanUnset, PlanMaterialize, PlanDistinct, PlanUnwind, PlanReplaceRoot, PlanReplaceWith:
		return estimatePlanCost(p.Input, stats, cm)
	}
	if p.Input != nil {
		return estimatePlanCost(p.Input, stats, cm)
	}
	return CostEstimate{}
}

// ShouldReplan reports whether an observed cardinality differs from the
// estimate by at least AdaptiveReplanFactor in either direction.
func ShouldReplan(observedRows, estimatedRows float64, cfg OptimizerConfig) bool {
	if !cfg.EnableAdaptive {
		return false
	}
	if estimatedRows <= 0 {
		return observedRows > 0
	}
	if observedRows <= 0 {
		return estimatedRows > 0
	}
	ratio := observedRows / estimatedRows
	return ratio >= AdaptiveReplanFactor || ratio <= 1/AdaptiveReplanFactor
}

// ReplanIfNeeded implements the adaptive re-plan hook: when observed cardinality
// is off by the threshold it re-optimizes the plan and reports whether the plan
// changed.
func (o *Optimizer) ReplanIfNeeded(plan *LogicalPlan, stats StatsCatalog, cfg OptimizerConfig, observedRows float64) (*LogicalPlan, bool, error) {
	cfg = normalizeOptimizerConfig(cfg)
	estimated := estimatePlanRows(plan, stats, cfg.CostModel)
	if !ShouldReplan(observedRows, estimated, cfg) {
		return plan, false, nil
	}
	res, err := o.OptimizeDetailed(*plan, stats, cfg)
	if err != nil {
		return nil, false, err
	}
	if PlanHash(&res.Plan) == PlanHash(plan) {
		return plan, false, nil
	}
	return &res.Plan, true, nil
}

// --- continuous aggregate / rollup query rewrite (task M10-09) ---

// RollupCatalog supplies registered continuous aggregates and time-series
// rollups for query rewrite.
type RollupCatalog interface {
	ContinuousAggregates(source string) []*timeseries.ContinuousAggregate
	RollupManagers(source string) []*timeseries.RollupManager
}

// RollupRegistry is an in-memory RollupCatalog safe for concurrent lookups.
type RollupRegistry struct {
	mu         sync.RWMutex
	continuous map[string][]*timeseries.ContinuousAggregate
	rollups    map[string][]*timeseries.RollupManager
}

// NewRollupRegistry creates an empty registry.
func NewRollupRegistry() *RollupRegistry {
	return &RollupRegistry{
		continuous: make(map[string][]*timeseries.ContinuousAggregate),
		rollups:    make(map[string][]*timeseries.RollupManager),
	}
}

// RegisterContinuousAggregate validates and registers a continuous aggregate by
// its source collection.
func (r *RollupRegistry) RegisterContinuousAggregate(agg *timeseries.ContinuousAggregate) error {
	if agg == nil {
		return core.Newf(core.KindValidation, "nil continuous aggregate")
	}
	if err := agg.Validate(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, existing := range r.continuous[agg.Source] {
		if existing.Name == agg.Name {
			return core.Newf(core.KindConflict, "continuous aggregate %q already registered", agg.Name)
		}
	}
	r.continuous[agg.Source] = append(r.continuous[agg.Source], agg)
	sort.Slice(r.continuous[agg.Source], func(i, j int) bool {
		return r.continuous[agg.Source][i].Name < r.continuous[agg.Source][j].Name
	})
	return nil
}

// RegisterRollupManager registers a time-series rollup manager by its source.
func (r *RollupRegistry) RegisterRollupManager(m *timeseries.RollupManager) error {
	if m == nil {
		return core.Newf(core.KindValidation, "nil rollup manager")
	}
	def := m.Definition()
	if def.Name == "" {
		return core.Newf(core.KindValidation, "rollup manager requires a name")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, existing := range r.rollups[def.Source] {
		if existing.Definition().Name == def.Name {
			return core.Newf(core.KindConflict, "rollup %q already registered", def.Name)
		}
	}
	r.rollups[def.Source] = append(r.rollups[def.Source], m)
	sort.Slice(r.rollups[def.Source], func(i, j int) bool {
		return r.rollups[def.Source][i].Definition().Name < r.rollups[def.Source][j].Definition().Name
	})
	return nil
}

// ContinuousAggregates returns registered continuous aggregates for source.
func (r *RollupRegistry) ContinuousAggregates(source string) []*timeseries.ContinuousAggregate {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return append([]*timeseries.ContinuousAggregate(nil), r.continuous[source]...)
}

// RollupManagers returns registered rollup managers for source.
func (r *RollupRegistry) RollupManagers(source string) []*timeseries.RollupManager {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return append([]*timeseries.RollupManager(nil), r.rollups[source]...)
}

// RollupRewrite describes a successful query rewrite to a materialized view or
// rollup; Note is surfaced in EXPLAIN output and optimizer trace.
type RollupRewrite struct {
	Kind               string // "continuous_aggregate" | "rollup"
	Name               string
	Source             string
	View               string
	FromMS             int64
	ToMS               int64
	GranularitySeconds int64
	Metric             string
	StepMS             int64
	Note               string
	Continuous         *timeseries.ContinuousRewrite
	Rollup             *timeseries.RollupRewrite
}

type rollupQAgg struct {
	Name         string
	Op           string
	Field        string
	IsCount      bool
	CountLiteral core.Value
}

type rollupViewAgg struct {
	Name  string
	Op    string
	Field string
}

type rollupViewInfo struct {
	target     string
	idCanon    string
	bucketPath string
	timeField  string
	granMS     int64
	aggs       []rollupViewAgg
}

type rollupTimeBounds struct {
	hasLow   bool
	low      int64
	lowIncl  bool
	hasHigh  bool
	high     int64
	highIncl bool
}

func (b *rollupTimeBounds) addLow(t int64, inclusive bool) {
	if !b.hasLow || t > b.low {
		b.low, b.lowIncl, b.hasLow = t, inclusive, true
	} else if t == b.low {
		b.lowIncl = b.lowIncl && inclusive
	}
}

func (b *rollupTimeBounds) addHigh(t int64, inclusive bool) {
	if !b.hasHigh || t < b.high {
		b.high, b.highIncl, b.hasHigh = t, inclusive, true
	} else if t == b.high {
		b.highIncl = b.highIncl && inclusive
	}
}

// RewriteRollup matches a query pipeline/time range against registered
// rollups/views and rewrites it to scan the view when semantics match
// (granularity, group key, filter, aligned time window, watermark); otherwise
// the original raw-source plan is returned with a nil rewrite.
func RewriteRollup(plan LogicalPlan, catalog RollupCatalog) (LogicalPlan, *RollupRewrite, error) {
	if catalog == nil {
		return plan, nil, nil
	}
	root := &plan
	agg, ancestors, ok := rollupFindAggregate(root)
	if !ok {
		return plan, nil, nil
	}
	source, filters, ok := rollupSourceAndFilters(agg.Input)
	if !ok || source == "" {
		return plan, nil, nil
	}
	groupID, aggs, ok := rollupParseQueryGroup(agg)
	if !ok {
		return plan, nil, nil
	}
	for _, ca := range catalog.ContinuousAggregates(source) {
		if info, rewritten, ok := rollupTryContinuous(ca, source, filters, groupID, aggs, ancestors); ok {
			return rewritten, info, nil
		}
	}
	for _, rm := range catalog.RollupManagers(source) {
		if info, rewritten, ok := rollupTryRollupManager(rm, source, filters, groupID, aggs, ancestors); ok {
			return rewritten, info, nil
		}
	}
	return plan, nil, nil
}

// canonicalNumberLongRe fixes canonicalValueJSON's malformed bare numeric
// {"$numberLong":123"} (stray trailing quote) into the string form
// codec.FromJSON accepts. It also accepts a properly quoted number string.
var canonicalNumberLongRe = regexp.MustCompile(`("\$numberLong"):\s*(-?[0-9]+)"?`)

func rollupDecodeCanonicalJSON(s string) (core.Document, error) {
	fixed := canonicalNumberLongRe.ReplaceAllString(s, `${1}:"${2}"`)
	return codec.FromJSON(fixed)
}

func rollupFindAggregate(root *LogicalPlan) (*LogicalPlan, []*LogicalPlan, bool) {
	var ancestors []*LogicalPlan
	cur := root
	for cur != nil && cur.Kind != PlanAggregate {
		ancestors = append(ancestors, cur)
		if len(ancestors) > 256 {
			return nil, nil, false
		}
		cur = cur.Input
	}
	if cur == nil || cur.Kind != PlanAggregate || cur.Input == nil {
		return nil, nil, false
	}
	return cur, ancestors, true
}

func rollupSourceAndFilters(input *LogicalPlan) (string, []core.Document, bool) {
	var filters []core.Document
	cur := input
	for cur != nil {
		switch cur.Kind {
		case PlanScan, PlanIndexScan:
			if cur.Collection == "" {
				return "", nil, false
			}
			return cur.Collection, filters, true
		case PlanFilter:
			if cur.Predicate == "" || cur.PredicateExpr != nil {
				return "", nil, false
			}
			doc, err := rollupDecodeCanonicalJSON(cur.Predicate)
			if err != nil {
				return "", nil, false
			}
			filters = append(filters, doc)
			cur = cur.Input
		default:
			return "", nil, false
		}
	}
	return "", nil, false
}

func rollupParseQueryGroup(agg *LogicalPlan) (core.Value, []rollupQAgg, bool) {
	if agg == nil || agg.Spec == "" {
		return core.Value{}, nil, false
	}
	doc, err := rollupDecodeCanonicalJSON(agg.Spec)
	if err != nil {
		return core.Value{}, nil, false
	}
	idVal, ok := codec.Get(doc, "_id")
	if !ok {
		return core.Value{}, nil, false
	}
	aggs := make([]rollupQAgg, 0, len(doc)-1)
	for _, f := range doc {
		if f.Key == "_id" {
			continue
		}
		if f.Value.Kind != core.KindDocument || len(f.Value.Doc) != 1 {
			return core.Value{}, nil, false
		}
		op := strings.ToLower(f.Value.Doc[0].Key)
		arg := f.Value.Doc[0].Value
		qa := rollupQAgg{Name: f.Key, Op: op}
		switch op {
		case "$sum":
			if arg.Kind == core.KindString && strings.HasPrefix(arg.Str, "$") {
				qa.Field = strings.TrimPrefix(arg.Str, "$")
				if _, err := codec.ParsePath(qa.Field); err != nil {
					return core.Value{}, nil, false
				}
			} else if arg.IsNumber() {
				qa.Op = "$count"
				qa.IsCount = true
				qa.CountLiteral = arg.Clone()
			} else {
				return core.Value{}, nil, false
			}
		case "$avg", "$min", "$max":
			if arg.Kind != core.KindString || !strings.HasPrefix(arg.Str, "$") {
				return core.Value{}, nil, false
			}
			qa.Field = strings.TrimPrefix(arg.Str, "$")
			if _, err := codec.ParsePath(qa.Field); err != nil {
				return core.Value{}, nil, false
			}
		case "$count":
			if arg.Kind != core.KindDocument || len(arg.Doc) != 0 {
				return core.Value{}, nil, false
			}
			qa.IsCount = true
			qa.CountLiteral = core.Value{Kind: core.KindInt32, Int32: 1}
		default:
			return core.Value{}, nil, false
		}
		aggs = append(aggs, qa)
	}
	if len(aggs) == 0 {
		return core.Value{}, nil, false
	}
	return idVal, aggs, true
}

func rollupParseDateTrunc(v core.Value) (string, int64, bool) {
	if v.Kind != core.KindDocument || len(v.Doc) != 1 || v.Doc[0].Key != "$dateTrunc" {
		return "", 0, false
	}
	arg := v.Doc[0].Value
	if arg.Kind != core.KindDocument {
		return "", 0, false
	}
	dateVal, ok := codec.Get(arg.Doc, "date")
	if !ok || dateVal.Kind != core.KindString || !strings.HasPrefix(dateVal.Str, "$") {
		return "", 0, false
	}
	field := strings.TrimPrefix(dateVal.Str, "$")
	if _, err := codec.ParsePath(field); err != nil {
		return "", 0, false
	}
	unitVal, ok := codec.Get(arg.Doc, "unit")
	if !ok || unitVal.Kind != core.KindString {
		return "", 0, false
	}
	var unitMS int64
	switch strings.ToLower(unitVal.Str) {
	case "second":
		unitMS = 1000
	case "minute":
		unitMS = 60_000
	case "hour":
		unitMS = 3_600_000
	case "day":
		unitMS = 86_400_000
	default:
		return "", 0, false
	}
	binSize := int64(1)
	if bs, ok := codec.Get(arg.Doc, "binSize"); ok {
		if !bs.IsNumber() {
			return "", 0, false
		}
		n, ok := rollupNumericInt(bs)
		if !ok || n <= 0 {
			return "", 0, false
		}
		binSize = n
	}
	if tz, ok := codec.Get(arg.Doc, "timezone"); ok {
		if tz.Kind != core.KindString || (tz.Str != "" && tz.Str != "UTC" && tz.Str != "Etc/UTC") {
			return "", 0, false
		}
	}
	return field, unitMS * binSize, true
}

func rollupParseGroupKey(idVal core.Value) (bucketPath, timeField string, granMS int64, hasBucket, ok bool) {
	switch idVal.Kind {
	case core.KindDocument:
		if tf, g, ok := rollupParseDateTrunc(idVal); ok {
			return "_id", tf, g, true, true
		}
		for _, f := range idVal.Doc {
			if tf, g, ok := rollupParseDateTrunc(f.Value); ok {
				if hasBucket {
					return "", "", 0, false, false
				}
				bucketPath = "_id." + f.Key
				if _, err := codec.ParsePath(bucketPath); err != nil {
					return "", "", 0, false, false
				}
				timeField, granMS, hasBucket = tf, g, true
			}
		}
		return bucketPath, timeField, granMS, hasBucket, true
	case core.KindString:
		if strings.HasPrefix(idVal.Str, "$") {
			field := strings.TrimPrefix(idVal.Str, "$")
			if _, err := codec.ParsePath(field); err != nil {
				return "", "", 0, false, false
			}
		}
		return "", "", 0, false, true
	default:
		return "", "", 0, false, true
	}
}

func rollupParseView(ca *timeseries.ContinuousAggregate) (*rollupViewInfo, bool) {
	if ca == nil || ca.Pipeline == "" || ca.Target == "" {
		return nil, false
	}
	wrapped, err := codec.FromJSON(`{"pipeline":` + ca.Pipeline + `}`)
	if err != nil {
		return nil, false
	}
	pv, ok := codec.Get(wrapped, "pipeline")
	if !ok || pv.Kind != core.KindArray || len(pv.Array) == 0 {
		return nil, false
	}
	var groupDoc core.Document
	seenGroup := false
	for _, sv := range pv.Array {
		if sv.Kind != core.KindDocument || len(sv.Doc) != 1 {
			return nil, false
		}
		name, arg := sv.Doc[0].Key, sv.Doc[0].Value
		switch name {
		case "$match":
			if arg.Kind != core.KindDocument {
				return nil, false
			}
		case "$group":
			if seenGroup || arg.Kind != core.KindDocument {
				return nil, false
			}
			seenGroup = true
			groupDoc = arg.Doc
		default:
			return nil, false
		}
	}
	if !seenGroup {
		return nil, false
	}
	idVal, ok := codec.Get(groupDoc, "_id")
	if !ok {
		return nil, false
	}
	bucketPath, timeField, granMS, hasBucket, ok := rollupParseGroupKey(idVal)
	if !ok || !hasBucket || granMS <= 0 || granMS%1000 != 0 {
		return nil, false
	}
	info := &rollupViewInfo{
		target:     ca.Target,
		idCanon:    canonicalValueJSON(idVal),
		bucketPath: bucketPath,
		timeField:  timeField,
		granMS:     granMS,
	}
	for _, f := range groupDoc {
		if f.Key == "_id" {
			continue
		}
		if f.Value.Kind != core.KindDocument || len(f.Value.Doc) != 1 {
			return nil, false
		}
		op := strings.ToLower(f.Value.Doc[0].Key)
		arg := f.Value.Doc[0].Value
		va := rollupViewAgg{Name: f.Key, Op: op}
		switch op {
		case "$sum", "$avg", "$min", "$max":
			if arg.Kind != core.KindString || !strings.HasPrefix(arg.Str, "$") {
				return nil, false
			}
			va.Field = strings.TrimPrefix(arg.Str, "$")
			if _, err := codec.ParsePath(va.Field); err != nil {
				return nil, false
			}
		case "$count":
		default:
			return nil, false
		}
		info.aggs = append(info.aggs, va)
	}
	return info, true
}

func rollupCollectFilterFields(doc core.Document, out *[]core.Field) bool {
	for _, f := range doc {
		if f.Key == "$and" {
			if f.Value.Kind != core.KindArray {
				return false
			}
			for _, el := range f.Value.Array {
				if el.Kind != core.KindDocument || !rollupCollectFilterFields(el.Doc, out) {
					return false
				}
			}
			continue
		}
		if strings.HasPrefix(f.Key, "$") {
			return false
		}
		if _, err := codec.ParsePath(f.Key); err != nil {
			return false
		}
		*out = append(*out, f)
	}
	return true
}

func rollupTimeMS(v core.Value) (int64, bool) {
	switch v.Kind {
	case core.KindDateTime:
		return v.TimeMs, true
	case core.KindInt32:
		return int64(v.Int32), true
	case core.KindInt64:
		return v.Int64, true
	case core.KindDouble:
		f := v.Double
		if math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) || f > 9.0e18 || f < -9.0e18 {
			return 0, false
		}
		return int64(f), true
	}
	return 0, false
}

func rollupApplyTimeCondition(b *rollupTimeBounds, v core.Value) bool {
	if v.Kind == core.KindDocument && len(v.Doc) > 0 {
		allOps := true
		for _, op := range v.Doc {
			if !strings.HasPrefix(op.Key, "$") {
				allOps = false
				break
			}
		}
		if allOps {
			for _, op := range v.Doc {
				ms, ok := rollupTimeMS(op.Value)
				if !ok {
					return false
				}
				switch strings.ToLower(op.Key) {
				case "$gte":
					b.addLow(ms, true)
				case "$gt":
					b.addLow(ms, false)
				case "$lte":
					b.addHigh(ms, true)
				case "$lt":
					b.addHigh(ms, false)
				case "$eq":
					b.addLow(ms, true)
					b.addHigh(ms, true)
				default:
					return false
				}
			}
			return true
		}
	}
	ms, ok := rollupTimeMS(v)
	if !ok {
		return false
	}
	b.addLow(ms, true)
	b.addHigh(ms, true)
	return true
}

func rollupSplitFilters(filters []core.Document, timeField string) (rollupTimeBounds, core.Document, bool) {
	var bounds rollupTimeBounds
	var fields []core.Field
	for _, doc := range filters {
		if !rollupCollectFilterFields(doc, &fields) {
			return bounds, nil, false
		}
	}
	var rest core.Document
	for _, f := range fields {
		if f.Key == timeField {
			if !rollupApplyTimeCondition(&bounds, f.Value) {
				return bounds, nil, false
			}
			continue
		}
		rest = append(rest, f)
	}
	return bounds, rest, true
}

func rollupRangeBounds(b rollupTimeBounds) (int64, int64, bool) {
	if !b.hasLow || !b.hasHigh {
		return 0, 0, false
	}
	from := b.low
	if !b.lowIncl {
		if from == math.MaxInt64 {
			return 0, 0, false
		}
		from++
	}
	to := b.high
	if !b.highIncl {
		if to == math.MinInt64 {
			return 0, 0, false
		}
		to--
	}
	if to < from {
		return 0, 0, false
	}
	return from, to, true
}

func rollupCountLiteralIsOne(v core.Value) bool {
	switch v.Kind {
	case core.KindInt32:
		return v.Int32 == 1
	case core.KindInt64:
		return v.Int64 == 1
	case core.KindDouble:
		return v.Double == 1
	}
	return false
}

func rollupNumericInt(v core.Value) (int64, bool) {
	switch v.Kind {
	case core.KindInt32:
		return int64(v.Int32), true
	case core.KindInt64:
		return v.Int64, true
	case core.KindDouble:
		f := v.Double
		if math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) || f > 9.0e18 || f < -9.0e18 {
			return 0, false
		}
		return int64(f), true
	}
	return 0, false
}

func wrapRollupAncestors(current LogicalPlan, ancestors []*LogicalPlan) LogicalPlan {
	for i := len(ancestors) - 1; i >= 0; i-- {
		cp := *ancestors[i]
		prev := current
		cp.Input = &prev
		current = cp
	}
	return current
}

func rollupTryContinuous(ca *timeseries.ContinuousAggregate, source string, filters []core.Document, groupID core.Value, aggs []rollupQAgg, ancestors []*LogicalPlan) (*RollupRewrite, LogicalPlan, bool) {
	if ca == nil {
		return nil, LogicalPlan{}, false
	}
	if ca.Source != "" && ca.Source != source {
		return nil, LogicalPlan{}, false
	}
	view, ok := rollupParseView(ca)
	if !ok || view.target == "" || view.granMS <= 0 || view.granMS%1000 != 0 {
		return nil, LogicalPlan{}, false
	}
	qBucketPath, qTime, qGran, qHasBucket, ok := rollupParseGroupKey(groupID)
	if !ok || !qHasBucket || qTime != view.timeField || qGran != view.granMS {
		return nil, LogicalPlan{}, false
	}
	if canonicalValueJSON(groupID) != view.idCanon {
		return nil, LogicalPlan{}, false
	}
	bounds, rest, ok := rollupSplitFilters(filters, view.timeField)
	if !ok {
		return nil, LogicalPlan{}, false
	}
	fromMS, toMS, ok := rollupRangeBounds(bounds)
	if !ok {
		return nil, LogicalPlan{}, false
	}
	restJSON := ""
	if len(rest) > 0 {
		s, err := codec.ToExtendedJSON(rest)
		if err != nil {
			return nil, LogicalPlan{}, false
		}
		restJSON = s
	}
	rw, matched := ca.MatchSelector(timeseries.ContinuousSelector{
		Source:             source,
		FromMS:             fromMS,
		ToMS:               toMS,
		GranularitySeconds: qGran / 1000,
		Filter:             restJSON,
	})
	if !matched || rw.Target == "" || rw.ViewName == "" {
		return nil, LogicalPlan{}, false
	}
	if rw.ToMS == math.MaxInt64 {
		return nil, LogicalPlan{}, false
	}
	type fieldMap struct {
		out, view string
	}
	mappings := make([]fieldMap, 0, len(aggs))
	for _, qa := range aggs {
		if qa.IsCount && !rollupCountLiteralIsOne(qa.CountLiteral) {
			return nil, LogicalPlan{}, false
		}
		var matchedView rollupViewAgg
		found := false
		for _, va := range view.aggs {
			if qa.IsCount {
				if va.Op == "$count" {
					matchedView, found = va, true
					break
				}
			} else if va.Op == qa.Op && va.Field == qa.Field {
				matchedView, found = va, true
				break
			}
		}
		if !found {
			return nil, LogicalPlan{}, false
		}
		mappings = append(mappings, fieldMap{out: qa.Name, view: matchedView.Name})
	}
	bucketPath := qBucketPath
	if bucketPath == "" {
		bucketPath = view.bucketPath
	}
	if _, err := codec.ParsePath(bucketPath); err != nil {
		return nil, LogicalPlan{}, false
	}
	opDoc := core.Document{
		{Key: "$gte", Value: core.Value{Kind: core.KindDateTime, TimeMs: rw.FromMS}},
		{Key: "$lt", Value: core.Value{Kind: core.KindDateTime, TimeMs: rw.ToMS + 1}},
	}
	filterDoc := core.Document{{Key: bucketPath, Value: core.Value{Kind: core.KindDocument, Doc: opDoc}}}
	predJSON, err := codec.ToExtendedJSON(filterDoc)
	if err != nil {
		return nil, LogicalPlan{}, false
	}
	scan := LogicalPlan{Kind: PlanScan, Collection: rw.Target, Index: "rollup:" + ca.Name, Spec: "rollup=" + ca.Name}
	filterPlan := LogicalPlan{Kind: PlanFilter, Collection: rw.Target, Input: &scan, Predicate: predJSON}
	projFields := []ProjectField{{Path: "_id", Include: true}}
	projDoc := core.Document{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 1}}}
	for _, m := range mappings {
		if m.out == m.view {
			projFields = append(projFields, ProjectField{Path: m.out, Include: true})
			projDoc = append(projDoc, core.Field{Key: m.out, Value: core.Value{Kind: core.KindInt32, Int32: 1}})
		} else {
			projFields = append(projFields, ProjectField{Path: m.out, Expr: FieldPath{Path: m.view}})
			projDoc = append(projDoc, core.Field{Key: m.out, Value: core.Value{Kind: core.KindString, Str: "$" + m.view}})
		}
	}
	projSpec, err := codec.ToExtendedJSON(projDoc)
	if err != nil {
		return nil, LogicalPlan{}, false
	}
	project := LogicalPlan{Kind: PlanProject, Collection: rw.Target, Input: &filterPlan, Projection: projFields, Spec: projSpec}
	top := wrapRollupAncestors(project, ancestors)
	rwCopy := rw
	note := fmt.Sprintf("rewrote aggregate query on %s to continuous aggregate %q (view %q, granularity %ds, range [%dms,%dms])",
		source, ca.Name, rw.Target, rw.GranularitySeconds, rw.FromMS, rw.ToMS)
	info := &RollupRewrite{
		Kind:               "continuous_aggregate",
		Name:               ca.Name,
		Source:             source,
		View:               rw.Target,
		FromMS:             rw.FromMS,
		ToMS:               rw.ToMS,
		GranularitySeconds: rw.GranularitySeconds,
		Note:               note,
		Continuous:         &rwCopy,
	}
	return info, top, true
}

func rollupTryRollupManager(rm *timeseries.RollupManager, source string, filters []core.Document, groupID core.Value, aggs []rollupQAgg, ancestors []*LogicalPlan) (*RollupRewrite, LogicalPlan, bool) {
	if rm == nil {
		return nil, LogicalPlan{}, false
	}
	def := rm.Definition()
	if def.Name == "" || (def.Source != "" && def.Source != source) {
		return nil, LogicalPlan{}, false
	}
	_, qTime, qGran, qHasBucket, ok := rollupParseGroupKey(groupID)
	if !ok || !qHasBucket || qGran <= 0 || qGran%1000 != 0 {
		return nil, LogicalPlan{}, false
	}
	bounds, rest, ok := rollupSplitFilters(filters, qTime)
	if !ok || len(rest) > 0 {
		return nil, LogicalPlan{}, false
	}
	fromMS, toMS, ok := rollupRangeBounds(bounds)
	if !ok {
		return nil, LogicalPlan{}, false
	}
	metric := ""
	for _, qa := range aggs {
		if qa.IsCount && !rollupCountLiteralIsOne(qa.CountLiteral) {
			return nil, LogicalPlan{}, false
		}
		if qa.IsCount {
			continue
		}
		if qa.Op != "$sum" && qa.Op != "$avg" && qa.Op != "$min" && qa.Op != "$max" {
			return nil, LogicalPlan{}, false
		}
		if qa.Field == "" {
			return nil, LogicalPlan{}, false
		}
		if metric == "" {
			metric = qa.Field
		} else if metric != qa.Field {
			return nil, LogicalPlan{}, false
		}
	}
	if metric == "" {
		if len(def.Metrics) == 0 {
			return nil, LogicalPlan{}, false
		}
		metric = def.Metrics[0]
	}
	rw, matched := rm.MatchSelector(timeseries.RollupSelector{
		Source:             source,
		Metric:             metric,
		FromMS:             fromMS,
		ToMS:               toMS,
		GranularitySeconds: qGran / 1000,
	})
	if !matched || rw.Name == "" {
		return nil, LogicalPlan{}, false
	}
	spec := fmt.Sprintf("rollup=%s metric=%s step_ms=%d from_ms=%d to_ms=%d granularity_s=%d",
		rw.Name, rw.Metric, rw.StepMS, rw.FromMS, rw.ToMS, rw.GranularitySeconds)
	scan := LogicalPlan{Kind: PlanScan, Collection: rw.Name, Index: "rollup:" + rw.Name, Spec: spec}
	top := wrapRollupAncestors(scan, ancestors)
	rwCopy := rw
	note := fmt.Sprintf("rewrote aggregate query on %s to rollup %q (granularity %ds, step %dms, metric %q, range [%dms,%dms])",
		source, rw.Name, rw.GranularitySeconds, rw.StepMS, rw.Metric, rw.FromMS, rw.ToMS)
	info := &RollupRewrite{
		Kind:               "rollup",
		Name:               rw.Name,
		Source:             source,
		View:               rw.Name,
		FromMS:             rw.FromMS,
		ToMS:               rw.ToMS,
		GranularitySeconds: rw.GranularitySeconds,
		Metric:             rw.Metric,
		StepMS:             rw.StepMS,
		Note:               note,
		Rollup:             &rwCopy,
	}
	return info, top, true
}
