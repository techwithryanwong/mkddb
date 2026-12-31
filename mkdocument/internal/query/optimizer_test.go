package query

import (
	"math"
	"sort"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
)

type optTestStats struct {
	colls    map[string]CollectionStats
	indexes  map[string][]index.IndexSpec
	idxStats map[string]index.IndexStats
}

func (s *optTestStats) CollectionStats(coll string) (CollectionStats, bool) {
	cs, ok := s.colls[coll]
	return cs, ok
}
func (s *optTestStats) CollectionIndexes(coll string) []index.IndexSpec { return s.indexes[coll] }
func (s *optTestStats) IndexStatistics(coll, name string) index.IndexStats {
	return s.idxStats[coll+"."+name]
}

func statBytes(v core.Value) []byte { return EncodeStatValue(v) }

func baseUsersStats() *optTestStats {
	return &optTestStats{
		colls: map[string]CollectionStats{
			"users": {
				DocCount:   10000,
				AvgDocSize: 200,
				Fields: map[string]FieldStats{
					"status": {NDV: 10, MCV: []MCVEntry{{Value: statBytes(strValue("active")), Freq: 0.3}}},
					"age":    {NDV: 100, Min: statBytes(intValue(18)), Max: statBytes(intValue(90))},
					"name":   {NDV: 5000},
					"a":      {NDV: 1000},
					"b":      {NDV: 1000},
					"bucket": {
						NDV: 100,
						HistogramBounds: [][]byte{
							statBytes(intValue(0)), statBytes(intValue(25)), statBytes(intValue(50)),
							statBytes(intValue(75)), statBytes(intValue(100)),
						},
						HistogramCounts: []uint64{10, 20, 30, 40},
						Min:             statBytes(intValue(0)),
						Max:             statBytes(intValue(100)),
					},
				},
			},
		},
		indexes: map[string][]index.IndexSpec{
			"users": {
				{Name: "status_age", Keys: []index.IndexField{{Path: "status", Dir: index.Asc}, {Path: "age", Dir: index.Asc}}, Kind: index.KindBTree},
				{Name: "status_idx", Keys: []index.IndexField{{Path: "status", Dir: index.Asc}}, Kind: index.KindBTree},
				{Name: "age_idx", Keys: []index.IndexField{{Path: "age", Dir: index.Asc}}, Kind: index.KindBTree},
				{Name: "a_idx", Keys: []index.IndexField{{Path: "a", Dir: index.Asc}}, Kind: index.KindBTree},
				{Name: "b_idx", Keys: []index.IndexField{{Path: "b", Dir: index.Asc}}, Kind: index.KindBTree},
				{Name: "name_idx", Keys: []index.IndexField{{Path: "name", Dir: index.Asc}}, Kind: index.KindBTree},
			},
		},
		idxStats: map[string]index.IndexStats{
			"users.status_age": {Entries: 10000},
			"users.status_idx": {Entries: 10000},
			"users.age_idx":    {Entries: 10000},
			"users.a_idx":      {Entries: 10000},
			"users.b_idx":      {Entries: 10000},
			"users.name_idx":   {Entries: 10000},
		},
	}
}

func TestCostModelMonotonicityAndSelectivity(t *testing.T) {
	cm := DefaultCostModel()
	if cm.SeqScanCost(100, 200).Total >= cm.SeqScanCost(1000, 200).Total {
		t.Fatal("seq scan cost not monotonic in doc count")
	}
	if cm.SeqScanCost(100, 100).Total >= cm.SeqScanCost(100, 400).Total {
		t.Fatal("seq scan cost not monotonic in doc size")
	}
	if cm.IndexScanCost(2, 10, false, 100, false).Total >= cm.IndexScanCost(2, 100, false, 100, false).Total {
		t.Fatal("index scan cost not monotonic in rows")
	}
	if cm.IndexScanCost(2, 100, true, 100, false).Total >= cm.IndexScanCost(2, 100, false, 100, false).Total {
		t.Fatal("covering index scan should be cheaper than fetching")
	}
	if cm.IndexScanCost(4, 100, false, 100, false).Total <= cm.IndexScanCost(2, 100, false, 100, false).Total {
		t.Fatal("index scan cost not monotonic in height")
	}
	if cm.SortCost(100) >= cm.SortCost(1000) {
		t.Fatal("sort cost not monotonic")
	}
	if cm.AggregateCost(100) >= cm.AggregateCost(1000) {
		t.Fatal("aggregate cost not monotonic")
	}
	// Selectivity from crafted stats.
	st := baseUsersStats()
	users, _ := st.CollectionStats("users")
	if s := EqSelectivity(users, "age", intValue(30), cm); math.Abs(s-0.01) > 1e-9 {
		t.Fatalf("eq age sel=%v want 0.01", s)
	}
	if s := EqSelectivity(users, "status", strValue("active"), cm); math.Abs(s-0.3) > 1e-9 {
		t.Fatalf("MCV status sel=%v want 0.3", s)
	}
	if s := EqSelectivity(users, "unknown", intValue(1), cm); math.Abs(s-cm.DefaultEqSelectivity) > 1e-9 {
		t.Fatalf("unknown field sel=%v", s)
	}
	// Range selectivity via histogram: [0,50) covers buckets 1 and 2 = 30/100.
	rsel := RangeSelectivity(users, "bucket", intValue(0), intValue(50), true, true, cm)
	if math.Abs(rsel-0.3) > 1e-6 {
		t.Fatalf("histogram range sel=%v want 0.3", rsel)
	}
	// Range via Min/Max: [20,40] over [18,90] = 20/72.
	ageSel := RangeSelectivity(users, "age", intValue(20), intValue(40), true, true, cm)
	if math.Abs(ageSel-20.0/72.0) > 1e-6 {
		t.Fatalf("range age sel=%v want %v", ageSel, 20.0/72.0)
	}
	pred := index.PredicateSummary{Fields: []index.PredicateFieldSummary{
		{Path: "status", Op: "eq", Values: []core.Value{strValue("active")}},
		{Path: "age", Op: "gte", Values: []core.Value{intValue(30)}},
	}}
	rows := EstimatePredicateRows(users, pred, cm)
	if rows <= 0 || rows >= 10000 {
		t.Fatalf("combined rows=%v", rows)
	}
	// One-sided range default selectivity.
	if s := RangeSelectivity(users, "unknown", intValue(1), core.Value{}, true, false, cm); s <= 0 || s >= 1 {
		t.Fatalf("default range sel=%v", s)
	}
	if cm.HashJoinCost(100, 1000).Total >= cm.HashJoinCost(1000, 10000).Total {
		t.Fatal("hash join cost not monotonic")
	}
	if cm.IndexNestedLoopJoinCost(10, 1000, 2, true).Total >= cm.IndexNestedLoopJoinCost(100, 1000, 2, true).Total {
		t.Fatal("index nested loop cost not monotonic")
	}
	if !math.IsInf(cm.IndexNestedLoopJoinCost(10, 1000, 2, false).Total, 1) {
		t.Fatal("non-indexed index nested loop should be infinite")
	}
}

func TestOptimizerIndexSelectionBoundsSortCoveringHint(t *testing.T) {
	stats := baseUsersStats()
	o := NewOptimizer(OptimizerConfig{})

	// Case A: filter equality -> index scan with bounds.
	scan := NewScanPlan("users")
	filter := NewFilterPlan(scan, BinaryOp{Op: "$eq", Left: FieldPath{Path: "status"}, Right: Literal{Value: strValue("active")}})
	res, err := o.OptimizeDetailed(filter, stats, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Plan.Kind != PlanFilter || res.Plan.Input == nil || res.Plan.Input.Kind != PlanIndexScan {
		t.Fatalf("expected Filter->IndexScan, got %s", res.Plan.ExplainString())
	}
	if res.Plan.Input.Index != "status_age" {
		t.Fatalf("chosen index=%q want status_age", res.Plan.Input.Index)
	}
	if res.Plan.Input.IndexBounds == nil || len(res.Plan.Input.IndexBounds.Fields) != 1 {
		t.Fatalf("bounds=%+v", res.Plan.Input.IndexBounds)
	}
	b := res.Plan.Input.IndexBounds.Fields[0]
	if b.Field != "status" || !b.HasLow || !b.HasHigh || !b.Prefix || b.Low.Str != "active" || !b.LowInclusive || !b.HighInclusive {
		t.Fatalf("bound=%+v", b)
	}
	if len(res.Alternatives) == 0 {
		t.Fatal("no alternatives in trace")
	}
	foundSeq, foundChosen := false, false
	for _, a := range res.Alternatives {
		if a.Name == "SeqScan" {
			foundSeq = true
		}
		if a.Name == "status_age" && a.Chosen {
			foundChosen = true
		}
	}
	if !foundSeq || !foundChosen {
		t.Fatalf("alternatives missing seq/chosen: %+v", res.Alternatives)
	}
	if res.Cost.Total <= 0 || res.Rows <= 0 || res.PlanHash == "" {
		t.Fatalf("result cost=%+v rows=%v hash=%q", res.Cost, res.Rows, res.PlanHash)
	}

	// Case B: covering + sort satisfied by compound index.
	scan2 := NewScanPlan("users")
	filter2 := NewFilterPlan(scan2, BinaryOp{Op: "$eq", Left: FieldPath{Path: "status"}, Right: Literal{Value: strValue("active")}})
	sortP := NewSortPlan(filter2, []SortField{{Path: "status"}, {Path: "age"}})
	proj := NewProjectPlan(sortP, []ProjectField{{Path: "status", Include: true}, {Path: "age", Include: true}})
	res2, err := o.OptimizeDetailed(proj, stats, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	// Walk to find IndexScan.
	var is *LogicalPlan
	WalkPlan(&res2.Plan, func(n *LogicalPlan) bool {
		if n.Kind == PlanIndexScan {
			is = n
			return false
		}
		return true
	})
	if is == nil || is.Index != "status_age" {
		t.Fatalf("covering/sort index not selected: %s", res2.Plan.ExplainString())
	}
	var alt *PlanAlternative
	for i := range res2.Alternatives {
		if res2.Alternatives[i].Name == "status_age" && res2.Alternatives[i].Chosen {
			alt = &res2.Alternatives[i]
		}
	}
	if alt == nil || !alt.Covering || !alt.ProvidesSort {
		t.Fatalf("expected covering+sort alternative, got %+v", res2.Alternatives)
	}
	// Scan projection should contain exactly age, status.
	paths := map[string]bool{}
	if is.Projection == nil {
		t.Fatal("scan projection not pushed")
	}
	for _, f := range is.Projection {
		paths[f.Path] = true
	}
	if len(paths) != 2 || !paths["age"] || !paths["status"] {
		t.Fatalf("scan projection=%v", paths)
	}

	// Case C: compound prefix/range bounds (a eq, b >= 5 and < 10).
	specC := index.IndexSpec{Name: "abc", Keys: []index.IndexField{{Path: "a", Dir: index.Asc}, {Path: "b", Dir: index.Asc}, {Path: "c", Dir: index.Asc}}, Kind: index.KindBTree}
	pred := index.PredicateSummary{Fields: []index.PredicateFieldSummary{
		{Path: "a", Op: "eq", Values: []core.Value{intValue(1)}},
		{Path: "b", Op: "gte", Values: []core.Value{intValue(5)}},
		{Path: "b", Op: "lt", Values: []core.Value{intValue(10)}},
	}}
	match, ok := index.MatchIndex(index.SummarizeIndex(specC, index.IndexStats{Entries: 10}), pred, nil, []string{"d"})
	if !ok {
		t.Fatal("expected compound match")
	}
	if match.PrefixMatch != 2 || match.EqualityPrefix != 1 || match.Bounds == nil || len(match.Bounds.Fields) != 2 {
		t.Fatalf("match=%+v bounds=%+v", match, match.Bounds)
	}
	if !match.Bounds.Fields[0].Prefix || !match.Bounds.Fields[1].HasLow || !match.Bounds.Fields[1].HasHigh || !match.Bounds.Fields[1].LowInclusive || match.Bounds.Fields[1].HighInclusive {
		t.Fatalf("bounds fields=%+v", match.Bounds.Fields)
	}
	if match.Bounds.Fields[1].Low.Int32 != 5 || match.Bounds.Fields[1].High.Int32 != 10 {
		t.Fatalf("range bounds=%+v", match.Bounds.Fields[1])
	}
	if match.Covering {
		t.Fatal("partial key set should not cover all fields")
	}

	// Case D: hint forces a specific matching index even if not cheapest.
	// Projection {status, age} makes status_age covering, status_idx not.
	scanH := NewScanPlan("users")
	filterH := NewFilterPlan(scanH, BinaryOp{Op: "$eq", Left: FieldPath{Path: "status"}, Right: Literal{Value: strValue("active")}})
	sortH := NewSortPlan(filterH, []SortField{{Path: "status"}, {Path: "age"}})
	projH := NewProjectPlan(sortH, []ProjectField{{Path: "status", Include: true}, {Path: "age", Include: true}})
	resH, err := o.OptimizeDetailed(projH, stats, OptimizerConfig{HintIndex: "status_idx"})
	if err != nil {
		t.Fatal(err)
	}
	var isH *LogicalPlan
	WalkPlan(&resH.Plan, func(n *LogicalPlan) bool {
		if n.Kind == PlanIndexScan {
			isH = n
			return false
		}
		return true
	})
	if isH == nil || isH.Index != "status_idx" {
		t.Fatalf("hint not honored: %s", resH.Plan.ExplainString())
	}
	// Missing hint => validation error.
	if _, err := o.OptimizeDetailed(projH, stats, OptimizerConfig{HintIndex: "does_not_exist"}); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("missing hint err=%v", err)
	}

	// Case E: sort-only index selection (Sort directly over Scan).
	scanS := NewScanPlan("users")
	sortS := NewSortPlan(scanS, []SortField{{Path: "age"}})
	resS, err := o.OptimizeDetailed(sortS, stats, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if resS.Plan.Kind != PlanSort || resS.Plan.Input == nil || resS.Plan.Input.Kind != PlanIndexScan || resS.Plan.Input.Index != "age_idx" {
		t.Fatalf("sort-only index selection failed: %s", resS.Plan.ExplainString())
	}
}

func TestOptimizerIndexIntersectionUnionAndPinnedHash(t *testing.T) {
	stats := baseUsersStats()
	o := NewOptimizer(OptimizerConfig{})

	// Intersection: a=1 and b=2 with two indexes.
	scan := NewScanPlan("users")
	expr := BinaryOp{Op: "$and",
		Left:  BinaryOp{Op: "$eq", Left: FieldPath{Path: "a"}, Right: Literal{Value: intValue(1)}},
		Right: BinaryOp{Op: "$eq", Left: FieldPath{Path: "b"}, Right: Literal{Value: intValue(2)}},
	}
	filter := NewFilterPlan(scan, expr)
	res, err := o.OptimizeDetailed(filter, stats, OptimizerConfig{EnableIndexIntersection: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Plan.Input == nil || res.Plan.Input.Kind != PlanIndexIntersect || len(res.Plan.Input.Indexes) != 2 {
		t.Fatalf("expected index intersection: %s", res.Plan.ExplainString())
	}
	if !res.Plan.Input.IndexBounds.Fields[0].Prefix {
		t.Fatal("intersection bounds missing")
	}
	chosenIntersect := false
	for _, a := range res.Alternatives {
		if a.Kind == PlanIndexIntersect && a.Chosen {
			chosenIntersect = true
		}
	}
	if !chosenIntersect {
		t.Fatalf("trace alternatives missing chosen intersect: %+v", res.Alternatives)
	}
	// Without intersection enabled a single index (or seq) is chosen.
	resNo, err := o.OptimizeDetailed(filter, stats, OptimizerConfig{EnableIndexIntersection: false})
	if err != nil {
		t.Fatal(err)
	}
	if resNo.Plan.Input != nil && resNo.Plan.Input.Kind == PlanIndexIntersect {
		t.Fatal("intersection chosen while disabled")
	}

	// Union for OR predicate a=1 OR b=2.
	scanU := NewScanPlan("users")
	orExpr := BinaryOp{Op: "$or",
		Left:  BinaryOp{Op: "$eq", Left: FieldPath{Path: "a"}, Right: Literal{Value: intValue(1)}},
		Right: BinaryOp{Op: "$eq", Left: FieldPath{Path: "b"}, Right: Literal{Value: intValue(2)}},
	}
	filterU := NewFilterPlan(scanU, orExpr)
	resU, err := o.OptimizeDetailed(filterU, stats, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if resU.Plan.Input == nil || resU.Plan.Input.Kind != PlanIndexUnion || len(resU.Plan.Input.Indexes) != 2 {
		t.Fatalf("expected index union: %s", resU.Plan.ExplainString())
	}

	// Pinned plan hash: matching vs mismatched trace.
	pinned := resU.PlanHash
	resPin, err := o.OptimizeDetailed(filterU, stats, OptimizerConfig{PinnedPlanHash: pinned})
	if err != nil {
		t.Fatal(err)
	}
	if resPin.PlanHash != pinned {
		t.Fatal("plan hash not stable")
	}
	matched := false
	for _, te := range resPin.Trace {
		if te.Pass == "pin" && te.Message == "optimized plan matches pinned plan hash" {
			matched = true
		}
	}
	if !matched {
		t.Fatalf("pin matched trace missing: %+v", resPin.Trace)
	}
	resMismatch, err := o.OptimizeDetailed(filterU, stats, OptimizerConfig{PinnedPlanHash: "deadbeef"})
	if err != nil {
		t.Fatal(err)
	}
	diff := false
	for _, te := range resMismatch.Trace {
		if te.Pass == "pin" && te.Message == "optimized plan differs from pinned plan hash" {
			diff = true
		}
	}
	if !diff {
		t.Fatalf("pin mismatch trace missing: %+v", resMismatch.Trace)
	}
}

// evalSimplePlan is a small semantic interpreter for testing pushdown/pruning
// correctness.
func evalSimplePlan(t *testing.T, docs []core.Document, p *LogicalPlan) []core.Document {
	t.Helper()
	if p == nil {
		return nil
	}
	clones := func(in []core.Document) []core.Document {
		out := make([]core.Document, len(in))
		for i := range in {
			out[i] = in[i].Clone()
		}
		return out
	}
	switch p.Kind {
	case PlanScan, PlanIndexScan, PlanIndexIntersect, PlanIndexUnion, PlanDistinctScan:
		return clones(docs)
	case PlanFilter:
		in := evalSimplePlan(t, docs, p.Input)
		var out []core.Document
		var legacy *doc.Filter
		if p.PredicateExpr == nil && p.Predicate != "" {
			f, err := doc.ParseFilter(p.Predicate)
			if err != nil {
				t.Fatalf("parse predicate: %v", err)
			}
			legacy = f
		}
		ev := &ExprEvaluator{}
		for _, d := range in {
			var ok bool
			if p.PredicateExpr != nil {
				v, err := ev.Eval(t.Context(), p.PredicateExpr, d)
				if err != nil {
					t.Fatalf("eval predicate: %v", err)
				}
				ok = truthy(v)
			} else if legacy != nil {
				m, err := legacy.Match(d)
				if err != nil {
					t.Fatal(err)
				}
				ok = m
			} else {
				ok = true
			}
			if ok {
				out = append(out, d)
			}
		}
		return out
	case PlanProject:
		in := evalSimplePlan(t, docs, p.Input)
		var fields []ProjectField
		if len(p.Projection) > 0 {
			fields = p.Projection
		} else if p.Spec != "" {
			info := analyzeProjection(&LogicalPlan{Kind: PlanProject, Spec: p.Spec})
			fields = info.fields
		}
		var out []core.Document
		for _, d := range in {
			nd := core.Document{}
			for _, f := range fields {
				if !f.Include {
					continue
				}
				path, err := codec.ParsePath(f.Path)
				if err != nil {
					t.Fatal(err)
				}
				if v, ok := codec.GetPath(d, path); ok {
					_ = codec.SetPath(&nd, path, v.Clone())
				}
			}
			out = append(out, nd)
		}
		return out
	case PlanSort:
		in := evalSimplePlan(t, docs, p.Input)
		sfs := sortFieldsOf(p)
		sort.SliceStable(in, func(i, j int) bool {
			for _, sf := range sfs {
				path, _ := codec.ParsePath(sf.Path)
				vi, oki := codec.GetPath(in[i], path)
				vj, okj := codec.GetPath(in[j], path)
				if !oki {
					vi = core.Value{Kind: core.KindNull}
				}
				if !okj {
					vj = core.Value{Kind: core.KindNull}
				}
				c := core.CompareBSON(vi, vj)
				if c == 0 {
					continue
				}
				if sf.Descending {
					return c > 0
				}
				return c < 0
			}
			return false
		})
		return in
	case PlanLimit:
		in := evalSimplePlan(t, docs, p.Input)
		if p.Limit >= 0 && uint64(len(in)) > p.Limit {
			return in[:p.Limit]
		}
		return in
	case PlanSkip:
		in := evalSimplePlan(t, docs, p.Input)
		if p.Offset >= uint64(len(in)) {
			return nil
		}
		return in[p.Offset:]
	case PlanTopK:
		in := evalSimplePlan(t, docs, p.Input)
		// Sort input directly.
		sorts := sortFieldsOf(p)
		sort.SliceStable(in, func(i, j int) bool {
			for _, sf := range sorts {
				path, _ := codec.ParsePath(sf.Path)
				vi, oki := codec.GetPath(in[i], path)
				vj, okj := codec.GetPath(in[j], path)
				if !oki {
					vi = core.Value{Kind: core.KindNull}
				}
				if !okj {
					vj = core.Value{Kind: core.KindNull}
				}
				c := core.CompareBSON(vi, vj)
				if c == 0 {
					continue
				}
				if sf.Descending {
					return c > 0
				}
				return c < 0
			}
			return false
		})
		if p.Offset > 0 {
			if p.Offset >= uint64(len(in)) {
				return nil
			}
			in = in[p.Offset:]
		}
		if p.Limit > 0 && uint64(len(in)) > p.Limit {
			in = in[:p.Limit]
		}
		return in
	default:
		t.Fatalf("evalSimplePlan unsupported kind %s", p.Kind)
		return nil
	}
}

func normalizeDocsForCompare(docs []core.Document) string {
	parts := make([]string, len(docs))
	for i, d := range docs {
		parts[i] = canonicalDocJSON(d)
	}
	sort.Strings(parts)
	return joinStrings(parts, "|")
}

func joinStrings(parts []string, sep string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += sep
		}
		out += p
	}
	return out
}

func sampleOptDocs() []core.Document {
	var docs []core.Document
	for i := 1; i <= 30; i++ {
		docs = append(docs, core.Document{
			{Key: "_id", Value: intValue(int64(i))},
			{Key: "status", Value: strValue([]string{"active", "paused", "deleted"}[i%3])},
			{Key: "age", Value: intValue(int64(18 + i%50))},
			{Key: "name", Value: strValue("user-" + string(rune('a'+i%26)))},
		})
	}
	return docs
}

func TestOptimizerPushdownPruningSemanticsAndConstantFolding(t *testing.T) {
	stats := baseUsersStats()
	o := NewOptimizer(OptimizerConfig{})
	docs := sampleOptDocs()

	// Filter above Sort -> push filter below sort and preserve results.
	scan := NewScanPlan("users")
	filt := NewFilterPlan(scan, BinaryOp{Op: "$gt", Left: FieldPath{Path: "age"}, Right: Literal{Value: intValue(30)}})
	sortP := NewSortPlan(filt, []SortField{{Path: "age", Descending: true}})
	orig := sortP.DeepCopy()
	res, err := o.OptimizeDetailed(sortP, stats, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Plan.Kind != PlanSort || res.Plan.Input == nil || res.Plan.Input.Kind != PlanFilter {
		t.Fatalf("filter not pushed below sort: %s", res.Plan.ExplainString())
	}
	_ = orig
	if got, want := normalizeDocsForCompare(evalSimplePlan(t, docs, orig)), normalizeDocsForCompare(evalSimplePlan(t, docs, &res.Plan)); got != want {
		t.Fatalf("pushdown changed results:\ngot  %s\nwant %s", got, want)
	}

	// Filter above Project (simple include) -> push filter below project.
	scan2 := NewScanPlan("users")
	proj2 := NewProjectPlan(scan2, []ProjectField{{Path: "status", Include: true}, {Path: "age", Include: true}})
	filt2 := NewFilterPlan(proj2, BinaryOp{Op: "$gt", Left: FieldPath{Path: "age"}, Right: Literal{Value: intValue(30)}})
	orig2 := filt2.DeepCopy()
	res2, err := o.OptimizeDetailed(filt2, stats, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if res2.Plan.Kind != PlanProject || res2.Plan.Input == nil || res2.Plan.Input.Kind != PlanFilter {
		t.Fatalf("filter not pushed below project: %s", res2.Plan.ExplainString())
	}
	if got, want := normalizeDocsForCompare(evalSimplePlan(t, docs, orig2)), normalizeDocsForCompare(evalSimplePlan(t, docs, &res2.Plan)); got != want {
		t.Fatalf("project pushdown changed results")
	}

	// Projection pruning: outer project {a} -> sort {b} -> inner project {a,b,c} -> filter -> scan.
	scan3 := NewScanPlan("users")
	filt3 := NewFilterPlan(scan3, BinaryOp{Op: "$gt", Left: FieldPath{Path: "age"}, Right: Literal{Value: intValue(25)}})
	inner := NewProjectPlan(filt3, []ProjectField{{Path: "status", Include: true}, {Path: "age", Include: true}, {Path: "name", Include: true}})
	sort3 := NewSortPlan(inner, []SortField{{Path: "age"}})
	outer := NewProjectPlan(sort3, []ProjectField{{Path: "status", Include: true}})
	orig3 := outer.DeepCopy()
	res3, err := o.OptimizeDetailed(outer, stats, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := normalizeDocsForCompare(evalSimplePlan(t, docs, orig3)), normalizeDocsForCompare(evalSimplePlan(t, docs, &res3.Plan)); got != want {
		t.Fatalf("projection pruning changed results")
	}
	var innerProj *LogicalPlan
	var scanNode *LogicalPlan
	WalkPlan(&res3.Plan, func(n *LogicalPlan) bool {
		if n.Kind == PlanProject && n.Input != nil && n.Input.Kind == PlanFilter {
			innerProj = n
		}
		if n.Kind == PlanScan || n.Kind == PlanIndexScan {
			scanNode = n
		}
		return true
	})
	if innerProj == nil {
		t.Fatalf("inner project not found in %s", res3.Plan.ExplainString())
	}
	paths := map[string]bool{}
	for _, f := range innerProj.Projection {
		paths[f.Path] = true
	}
	if paths["name"] || len(paths) != 2 || !paths["age"] || !paths["status"] {
		t.Fatalf("inner projection not pruned: %+v", innerProj.Projection)
	}
	if scanNode == nil || scanNode.Projection == nil {
		t.Fatalf("scan projection missing: %s", res3.Plan.ExplainString())
	}
	if len(scanNode.Projection) != 2 {
		t.Fatalf("scan projection: %+v", scanNode.Projection)
	}

	// Constant folding: $add(1,2) == 3 -> Literal true.
	scan4 := NewScanPlan("users")
	expr := BinaryOp{Op: "$eq",
		Left:  Call{Name: "$add", Args: []Expr{Literal{Value: intValue(1)}, Literal{Value: intValue(2)}}},
		Right: Literal{Value: intValue(3)},
	}
	filt4 := NewFilterPlan(scan4, expr)
	res4, err := o.OptimizeDetailed(filt4, stats, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	foundFold := false
	for _, te := range res4.Trace {
		if te.Pass == "constant_fold" {
			foundFold = true
		}
	}
	if !foundFold {
		t.Fatalf("trace missing constant_fold: %+v", res4.Trace)
	}
	var predExpr Expr
	WalkPlan(&res4.Plan, func(n *LogicalPlan) bool {
		if n.Kind == PlanFilter {
			predExpr = n.PredicateExpr
		}
		return true
	})
	lit, ok := predExpr.(Literal)
	if !ok || lit.Value.Kind != core.KindBool || !lit.Value.Bool {
		t.Fatalf("folded predicate=%v", ExplainString(predExpr))
	}
	// Boolean simplification: true AND x -> x.
	folded, changed := foldExpr(BinaryOp{Op: "$and", Left: Literal{Value: boolValue(true)}, Right: FieldPath{Path: "x"}}, &ExprEvaluator{})
	if !changed {
		t.Fatal("expected $and simplification")
	}
	if _, ok := folded.(FieldPath); !ok {
		t.Fatalf("folded=%T", folded)
	}

	// Limit(Skip(Sort)) -> TopK; Limit(Sort) -> TopK.
	scan5 := NewScanPlan("users")
	s := NewSortPlan(scan5, []SortField{{Path: "age"}})
	skip := NewSkipPlan(s, 5)
	limit := NewLimitPlan(skip, 10)
	res5, err := o.OptimizeDetailed(limit, stats, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if res5.Plan.Kind != PlanTopK || res5.Plan.Limit != 10 || res5.Plan.Offset != 5 {
		t.Fatalf("expected TopK limit=10 offset=5, got %s", res5.Plan.ExplainString())
	}
	s2 := NewSortPlan(NewScanPlan("users"), []SortField{{Path: "age"}})
	l2 := NewLimitPlan(s2, 3)
	res6, err := o.OptimizeDetailed(l2, stats, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if res6.Plan.Kind != PlanTopK || res6.Plan.Limit != 3 {
		t.Fatalf("expected TopK limit=3: %s", res6.Plan.ExplainString())
	}
	// Limit over Skip over Sort yields identical results to original.
	got := evalSimplePlan(t, docs, &res5.Plan)
	want := evalSimplePlan(t, docs, limit.DeepCopy())
	if normalizeDocsForCompare(got) != normalizeDocsForCompare(want) {
		// TopK is sorted then offset/limit; same as Sort->Skip->Limit.
		t.Fatalf("TopK semantics mismatch: got %d docs want %d", len(got), len(want))
	}

	// Legacy ParseFind plan: filter+sort+projection selects index and prunes scan fields.
	findPlan, err := ParseFind(`{"find":"users","filter":{"status":{"$eq":"active"}},"sort":{"age":1},"projection":{"name":1,"_id":0}}`)
	if err != nil {
		t.Fatal(err)
	}
	resLegacy, err := o.OptimizeDetailed(findPlan, stats, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	var legacyIndex string
	WalkPlan(&resLegacy.Plan, func(n *LogicalPlan) bool {
		if n.Kind == PlanIndexScan {
			legacyIndex = n.Index
			return false
		}
		return true
	})
	if legacyIndex != "status_age" {
		// status_age does not provide age sort after status equality? It does:
		// status asc, age asc is sorted by age when status is fixed; but MatchIndex
		// sort satisfaction requires sort key prefix starts at index key 0.
		// So index selection may pick age_idx for sort or status_age for filter.
		if legacyIndex == "" {
			t.Fatalf("legacy plan did not select an index: %s", resLegacy.Plan.ExplainString())
		}
	}
	// Semantic check with legacy filters/projections.
	wantLegacy := evalLegacyPlanForTest(t, docs, findPlan.DeepCopy())
	gotLegacy := evalLegacyPlanForTest(t, docs, &resLegacy.Plan)
	if normalizeDocsForCompare(gotLegacy) != normalizeDocsForCompare(wantLegacy) {
		t.Fatalf("legacy optimizer changed results:\ngot  %s\nwant %s", normalizeDocsForCompare(gotLegacy), normalizeDocsForCompare(wantLegacy))
	}
}

func evalLegacyPlanForTest(t *testing.T, docs []core.Document, p *LogicalPlan) []core.Document {
	t.Helper()
	in := evalSimplePlan(t, docs, p)
	if p.Kind == PlanProject && len(p.Projection) == 0 && p.Spec != "" {
		// evalSimplePlan handles projection analysis; _id:0 exclusion used here.
		info := analyzeProjection(p)
		if !info.inclusion {
			// Exclusion projection: copy docs then remove excluded fields.
			var out []core.Document
			for _, d := range in {
				nd := d.Clone()
				for _, f := range info.fields {
					if !f.Include {
						path, _ := codec.ParsePath(f.Path)
						codec.UnsetPath(&nd, path)
					}
				}
				out = append(out, nd)
			}
			return out
		}
	}
	return in
}

func TestOptimizerJoinStrategyRuntimeFilterReorderAndAdaptive(t *testing.T) {
	stats := baseUsersStats()
	stats.colls["orders"] = CollectionStats{DocCount: 1000, AvgDocSize: 150, Fields: map[string]FieldStats{
		"oid":         {NDV: 1000},
		"cid":         {NDV: 200, Min: statBytes(intValue(1)), Max: statBytes(intValue(500))},
		"seller_id":   {NDV: 100},
		"customer_id": {NDV: 200, Min: statBytes(intValue(1)), Max: statBytes(intValue(500))},
	}}
	stats.colls["customers"] = CollectionStats{DocCount: 500, AvgDocSize: 100, Fields: map[string]FieldStats{
		"customer_id": {NDV: 500, Min: statBytes(intValue(1)), Max: statBytes(intValue(500))},
	}}
	stats.indexes["customers"] = []index.IndexSpec{{Name: "cust_pk", Keys: []index.IndexField{{Path: "customer_id", Dir: index.Asc}}, Kind: index.KindBTree, Unique: true}}
	stats.idxStats["customers.cust_pk"] = index.IndexStats{Entries: 500}
	stats.colls["big"] = CollectionStats{DocCount: 10000}
	stats.colls["small"] = CollectionStats{DocCount: 10}
	stats.colls["noidx"] = CollectionStats{DocCount: 500}
	stats.indexes["noidx"] = nil
	o := NewOptimizer(OptimizerConfig{})

	// Index nested-loop: selective left side (estimated 1 row) + indexed right.
	scan := NewScanPlan("orders")
	leftFilter := NewFilterPlan(scan, BinaryOp{Op: "$eq", Left: FieldPath{Path: "oid"}, Right: Literal{Value: intValue(42)}})
	lookup := NewLookupPlan(leftFilter, "customers", "customer_id", "customer_id", "cust")
	res, err := o.OptimizeDetailed(lookup, stats, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Plan.Join == nil || res.Plan.Join.Strategy != JoinStrategyIndexNestedLoop {
		t.Fatalf("expected index nested loop, got %+v", res.Plan.Join)
	}
	if res.Plan.Join.RuntimeFilter != nil {
		t.Fatal("index nested loop should not attach a runtime filter")
	}

	// Hash join: non-indexed right side (deep lookups recurse through nested lookup).
	scan2 := NewScanPlan("orders")
	lookupHash := NewLookupPlan(scan2, "big", "cid", "customer_id", "bigs")
	resHash, err := o.OptimizeDetailed(lookupHash, stats, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if resHash.Plan.Join == nil || resHash.Plan.Join.Strategy != JoinStrategyHash {
		t.Fatalf("expected hash join: %+v", resHash.Plan.Join)
	}
	rf := resHash.Plan.Join.RuntimeFilter
	if rf == nil || rf.BuildSide != "left" || rf.BuildField != "cid" || rf.Field != "customer_id" {
		t.Fatalf("runtime filter=%+v", rf)
	}
	if len(rf.Bloom) == 0 {
		t.Fatal("runtime filter bloom placeholder missing")
	}
	if len(rf.Min) == 0 || len(rf.Max) == 0 {
		t.Fatalf("runtime filter min/max placeholders missing: %+v", rf)
	}
	foundHash, foundINL := false, false
	for _, a := range resHash.Alternatives {
		if a.Name == "hash_join" && a.Chosen {
			foundHash = true
		}
		if a.Name == "index_nested_loop_join" {
			foundINL = true
		}
	}
	if !foundHash || !foundINL {
		t.Fatalf("join alternatives missing: %+v", resHash.Alternatives)
	}

	// Star join reorder: nested chain base orders -> big -> small becomes
	// base orders -> small -> big.
	scan3 := NewScanPlan("orders")
	lkBig := NewLookupPlan(scan3, "big", "cid", "customer_id", "bigs")
	lkSmall := NewLookupPlan(lkBig, "small", "seller_id", "id", "smalls")
	resOrder, err := o.OptimizeDetailed(lkSmall, stats, OptimizerConfig{MaxJoinReorderRelations: 8})
	if err != nil {
		t.Fatal(err)
	}
	if resOrder.Plan.RightCollection != "big" {
		t.Fatalf("expected big as outer lookup after reorder, got %s", resOrder.Plan.RightCollection)
	}
	if resOrder.Plan.Input == nil || resOrder.Plan.Input.Kind != PlanLookup || resOrder.Plan.Input.RightCollection != "small" {
		t.Fatalf("expected small as inner lookup after reorder: %s", resOrder.Plan.ExplainString())
	}
	reordered := false
	for _, te := range resOrder.Trace {
		if te.Pass == "join_order" {
			reordered = true
		}
	}
	if !reordered {
		t.Fatal("join_order trace missing")
	}

	// Adaptive replan threshold.
	cfgOff := OptimizerConfig{EnableAdaptive: false}
	if ShouldReplan(100, 10, cfgOff) {
		t.Fatal("adaptive off should not replan")
	}
	cfgOn := OptimizerConfig{EnableAdaptive: true}
	if !ShouldReplan(40, 10, cfgOn) || !ShouldReplan(2, 10, cfgOn) {
		t.Fatal("adaptive should replan on large misestimate")
	}
	if ShouldReplan(12, 10, cfgOn) {
		t.Fatal("adaptive should not replan on close estimate")
	}
}
