package query

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type explainTestStats map[string]CollectionStats

func (s explainTestStats) CollectionStats(c string) (CollectionStats, bool) {
	v, ok := s[c]
	return v, ok
}

func explainSamplePlan() *LogicalPlan {
	bounds := &IndexBounds{Fields: []IndexBound{{
		Field:         "status",
		Low:           core.Value{Kind: core.KindString, Str: "paid"},
		High:          core.Value{Kind: core.KindString, Str: "paid"},
		HasLow:        true,
		HasHigh:       true,
		LowInclusive:  true,
		HighInclusive: true,
	}}}
	scan := NewIndexScanPlan("orders", "idx_status", bounds)
	pred := BinaryOp{Op: "$eq", Left: FieldPath{Path: "status"}, Right: Literal{Value: core.Value{Kind: core.KindString, Str: "paid"}}}
	filter := NewFilterPlan(scan, pred)
	limit := NewLimitPlan(filter, 5)
	return &limit
}

func TestExplainTextAndJSONGolden(t *testing.T) {
	stats := explainTestStats{"orders": {DocCount: 10000}}
	trace := []OptimizerTraceEntry{{
		Pass:       "index-selection",
		Rule:       "choose-cheapest",
		Chosen:     "idx_status",
		CostBefore: 1200,
		CostAfter:  19,
		Considered: []PlanChoice{
			{Name: "collection-scan", Kind: "Scan", Cost: 1200, Rows: 10000, Reason: "full scan"},
			{Name: "idx_status", Kind: "IndexScan", Index: "idx_status", Cost: 19, Rows: 5, Chosen: true, Reason: "equality prefix"},
		},
		Details: map[string]string{"zkey": "last", "akey": "first"},
	}}
	actual := &ExplainActual{RowsReturned: 7, RowsExamined: 120, KeysExamined: 8, ExecutionTimeMS: 1.5}
	ex, err := BuildExplain(explainSamplePlan(), stats, actual, trace)
	if err != nil {
		t.Fatal(err)
	}
	if ex.PlanHash == "" || len(ex.PlanHash) != 16 {
		t.Fatalf("plan hash = %q", ex.PlanHash)
	}
	if ex.Root.Operator != "Limit" || len(ex.Root.Children) != 1 {
		t.Fatalf("root = %+v", ex.Root)
	}
	lim := ex.Root
	if lim.EstimatedRows != 5 || lim.ActualRows != 7 || lim.Cost != 19 {
		t.Fatalf("limit estimate = rows %v actual %d cost %v", lim.EstimatedRows, lim.ActualRows, lim.Cost)
	}
	filter := lim.Children[0]
	if filter.Operator != "Filter" || filter.EstimatedRows != 15 || filter.Cost != 18 {
		t.Fatalf("filter estimate = %+v", filter)
	}
	scan := filter.Children[0]
	if scan.Operator != "IndexScan" || scan.EstimatedRows != 50 || scan.Cost != 12 || scan.Index != "idx_status" {
		t.Fatalf("scan estimate = %+v", scan)
	}
	if !strings.Contains(scan.Bounds, "status") || !strings.Contains(scan.Bounds, `"paid"`) {
		t.Fatalf("bounds = %q", scan.Bounds)
	}
	if lim.Stats == nil || lim.Stats.RowsExamined != 120 || lim.Stats.ExecutionTimeMS != 1.5 {
		t.Fatalf("stats = %+v", lim.Stats)
	}
	// Verify estimate changes with stats catalog.
	stats2 := explainTestStats{"orders": {DocCount: 1000}}
	ex2, err := BuildExplain(explainSamplePlan(), stats2, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if ex2.Root.Children[0].Children[0].EstimatedRows != 5 {
		t.Fatalf("estimate with 1000 docs = %+v", ex2.Root.Children[0].Children[0])
	}

	text := ex.Text()
	t.Logf("GOLDEN_TEXT:\n%s", text)
	wantText := `Plan hash: ` + ex.PlanHash + `
Limit (est rows 5, cost 19.0, actual rows 7) limit=5 stats=rowsExamined=120 keysExamined=8 rowsReturned=7 timeMs=1.50
  Filter (est rows 15, cost 18.0) predicate=($status $eq "paid")
    IndexScan (est rows 50, cost 12.0) bounds=status["paid".."paid"] collection=orders index=idx_status
Optimizer trace:
  [index-selection/choose-cheapest] chosen=idx_status cost=1200.0->19.0
    considered: collection-scan (Scan, cost 1200.0, rows 10000) reason=full scan
    considered: idx_status (IndexScan, index idx_status, cost 19.0, rows 5) chosen reason=equality prefix
    akey=first
    zkey=last
`
	if text != wantText {
		t.Fatalf("explain text mismatch:\ngot:\n%s\nwant:\n%s", text, wantText)
	}
	if RenderExplainText(ex) != text {
		t.Fatal("RenderExplainText alias mismatch")
	}

	raw, err := ex.JSON()
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["planHash"] != ex.PlanHash {
		t.Fatalf("JSON planHash = %v", decoded["planHash"])
	}
	if _, ok := decoded["optimizerTrace"]; !ok {
		t.Fatalf("JSON missing optimizerTrace: %s", raw)
	}
	// Deterministic JSON across repeated renders and reordered Details maps.
	raw2, err := RenderExplainJSON(ex)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != string(raw2) {
		t.Fatal("JSON rendering not deterministic")
	}
	indented, err := ex.JSONIndented()
	if err != nil || len(indented) == 0 {
		t.Fatalf("JSONIndented err=%v", err)
	}
	if _, err := RenderNodeJSON(ex.Root); err != nil {
		t.Fatalf("RenderNodeJSON: %v", err)
	}

	// Deterministic golden JSON (plan hash is the only computed value).
	wantJSON := `{"planHash":"` + ex.PlanHash + `","root":{"operator":"Limit","estimatedRows":5,"actualRows":7,"cost":19,"details":{"limit":"5"},"children":[{"operator":"Filter","estimatedRows":15,"cost":18,"details":{"predicate":"($status $eq \"paid\")"},"children":[{"operator":"IndexScan","estimatedRows":50,"cost":12,"details":{"collection":"orders"},"index":"idx_status","bounds":"status[\"paid\"..\"paid\"]"}]}],"stats":{"rowsExamined":120,"keysExamined":8,"rowsReturned":7,"executionTimeMs":1.5}},"optimizerTrace":[{"pass":"index-selection","rule":"choose-cheapest","chosen":"idx_status","costBefore":1200,"costAfter":19,"considered":[{"name":"collection-scan","kind":"Scan","cost":1200,"rows":10000,"reason":"full scan"},{"name":"idx_status","kind":"IndexScan","index":"idx_status","cost":19,"rows":5,"chosen":true,"reason":"equality prefix"}],"details":{"akey":"first","zkey":"last"}}]}`
	if string(raw) != wantJSON {
		t.Fatalf("explain JSON golden mismatch:\ngot:\n%s\nwant:\n%s", raw, wantJSON)
	}
	// Text render is stable when called twice.
	if RenderText(ex.Root) != RenderText(ex.Root) {
		t.Fatal("RenderText not deterministic")
	}
}

func TestExplainErrorsAndEdgeCases(t *testing.T) {
	if _, err := BuildExplain(nil, nil, nil, nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("nil plan err = %v", err)
	}
	if _, err := BuildExplain(&LogicalPlan{Kind: PlanFilter}, nil, nil, nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid plan err = %v", err)
	}
	if RenderText(nil) != "" {
		t.Fatal("RenderText(nil) must be empty")
	}
	var nilExplain *Explain
	if nilExplain.Text() != "" {
		t.Fatal("nil Explain.Text must be empty")
	}
	if _, err := RenderExplainJSON(nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("nil explain JSON err = %v", err)
	}
	if _, err := RenderNodeJSON(nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("nil node JSON err = %v", err)
	}
	if PlanHash(nil) != "" {
		t.Fatal("nil plan hash must be empty")
	}
	// Plan hash is stable across structurally equal plans and differs on change.
	a := NewScanPlan("orders")
	b := NewScanPlan("orders")
	c := NewScanPlan("customers")
	if PlanHash(&a) != PlanHash(&b) || PlanHash(&a) == PlanHash(&c) {
		t.Fatal("plan hash stability/change broken")
	}
	// Empty collection scan without stats falls back to default estimate.
	ex, err := BuildExplain(&a, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if ex.Root.EstimatedRows != 1000 || ex.Root.Cost != 1000 {
		t.Fatalf("fallback estimate = %+v", ex.Root)
	}
	if got := RenderText(&ExplainNode{Operator: "Empty", EstimatedRows: 0, Cost: 0}); got != "Empty (est rows 0, cost 0.0)\n" {
		t.Fatalf("empty node text = %q", got)
	}
	// ExplainActualFromStats converts executor counters.
	st := &ExecutionStats{}
	st.RowsScanned.Add(9)
	st.RowsReturned.Add(4)
	act := ExplainActualFromStats(st, 2*time.Millisecond)
	if act == nil || act.RowsExamined != 9 || act.RowsReturned != 4 || act.ExecutionTimeMS != 2 {
		t.Fatalf("actual = %+v", act)
	}
	if ExplainActualFromStats(nil, 0) != nil {
		t.Fatal("nil stats must yield nil actual")
	}
	// Aggregate plan tree shape via constructors.
	agg := NewAggregatePlan(NewLimitPlan(NewScanPlan("metrics"), 50), FieldPath{Path: "_id"}, []AggSpec{{Name: "$sum", Args: []Expr{Literal{Value: core.Value{Kind: core.KindInt32, Int32: 1}}}}})
	ex, err = BuildExplain(&agg, explainTestStats{"metrics": {DocCount: 500}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if ex.Root.Operator != "Aggregate" || len(ex.Root.Children) != 1 || ex.Root.Children[0].Operator != "Limit" {
		t.Fatalf("aggregate tree = %+v", ex.Root)
	}
	if ex.Root.EstimatedRows != 5 { // 50 rows from limit * 0.1
		t.Fatalf("aggregate est rows = %v", ex.Root.EstimatedRows)
	}
	// Cycle guard in ExplainNode builder.
	cyclic := NewFilterPlan(NewScanPlan("x"), Literal{Value: core.Value{Kind: core.KindBool, Bool: true}})
	cyclic.Input = &cyclic
	node := buildExplainNode(&cyclic, nil, make(map[*LogicalPlan]bool))
	if len(node.Children) != 1 || node.Children[0].Details["cycle"] != "true" {
		t.Fatalf("cycle not detected: %+v", node)
	}
}
