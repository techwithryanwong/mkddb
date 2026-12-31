package query

import (
	"context"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/timeseries"
)

type rollupTestStore struct {
	docs map[string][]storage.DocRecord
}

func (s *rollupTestStore) GetDoc(coll string, id core.DocID, _ storage.SnapshotTS) (storage.DocRecord, bool, error) {
	for _, r := range s.docs[coll] {
		if r.DocID == id {
			return r, true, nil
		}
	}
	return storage.DocRecord{}, false, nil
}

func (s *rollupTestStore) ScanDocs(coll string, _ storage.SnapshotTS, fn func(storage.DocRecord) error) error {
	for _, r := range s.docs[coll] {
		if err := fn(r); err != nil {
			return err
		}
	}
	return nil
}

func rollupDateVal(ms int64) core.Value { return core.Value{Kind: core.KindDateTime, TimeMs: ms} }

func rollupSourceDoc(id string, ms int64, meta string, amount float64) core.Document {
	return core.Document{
		{Key: "_id", Value: core.Value{Kind: core.KindString, Str: id}},
		{Key: "ts", Value: rollupDateVal(ms)},
		{Key: "meta", Value: core.Value{Kind: core.KindString, Str: meta}},
		{Key: "amount", Value: core.Value{Kind: core.KindDouble, Double: amount}},
	}
}

// rollupSliceSource mirrors timeseries' slice source hook: inclusive range.
func rollupSliceSource(docs []core.Document) func(ctx context.Context, fromMS, toMS int64, visit func(core.Document) error) error {
	return func(ctx context.Context, fromMS, toMS int64, visit func(core.Document) error) error {
		for _, d := range docs {
			if err := ctx.Err(); err != nil {
				return err
			}
			v, ok := codec.Get(d, "ts")
			if !ok || v.Kind != core.KindDateTime {
				continue
			}
			if v.TimeMs < fromMS || v.TimeMs > toMS {
				continue
			}
			if err := visit(d.Clone()); err != nil {
				return err
			}
		}
		return nil
	}
}

const rollupViewPipeline = `[{"$match":{"meta":"m1"}},{"$group":{"_id":{"minute":{"$dateTrunc":{"date":"$ts","unit":"minute"}}},"total":{"$sum":"$amount"},"avg":{"$avg":"$amount"},"min":{"$min":"$amount"},"max":{"$max":"$amount"},"n":{"$count":{}}}}]`

func buildRollupContinuousAggregate(t *testing.T, base int64, docs []core.Document) (*timeseries.ContinuousAggregate, map[string][]storage.DocRecord) {
	t.Helper()
	ca, err := timeseries.NewContinuousAggregate(&timeseries.ContinuousAggregate{
		Name:       "minute_stats",
		Source:     "raw",
		Target:     "view",
		Pipeline:   rollupViewPipeline,
		SourceScan: rollupSliceSource(docs),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ca.FullRefresh(context.Background()); err != nil {
		t.Fatalf("FullRefresh: %v", err)
	}
	ca.AdvanceWatermark(base + 1_000_000)
	rows := ca.ViewRows()
	recs := make([]storage.DocRecord, 0, len(rows))
	for i, row := range rows {
		raw, err := codec.EncodeBSON(row)
		if err != nil {
			t.Fatal(err)
		}
		recs = append(recs, storage.DocRecord{DocID: core.DocID(i + 1), Version: 1, Bytes: raw})
	}
	return ca, map[string][]storage.DocRecord{"view": recs}
}

func rollupQueryPipelineArray(meta string, fromMS, toMSExclusive int64, unit string, aggFields string) string {
	return fmt.Sprintf(`[
		{"$match":{"meta":%q,"ts":{"$gte":{"$date":{"$numberLong":"%d"}},"$lt":{"$date":{"$numberLong":"%d"}}}}},
		{"$group":{"_id":{"minute":{"$dateTrunc":{"date":"$ts","unit":%q}}}%s}}
	]`, meta, fromMS, toMSExclusive, unit, aggFields)
}

func rollupQueryPipeline(base int64, meta string, fromMS, toMSExclusive int64, unit string, aggFields string) string {
	return `{"aggregate":"raw","pipeline":` + rollupQueryPipelineArray(meta, fromMS, toMSExclusive, unit, aggFields) + `}`
}

func rollupStandardAggFields() string {
	return `,"total":{"$sum":"$amount"},"avg":{"$avg":"$amount"},"min":{"$min":"$amount"},"max":{"$max":"$amount"},"n":{"$count":{}}`
}

func rollupPlanCollectionAtLeaf(t *testing.T, p *LogicalPlan) string {
	t.Helper()
	cur := p
	for cur != nil && cur.Input != nil {
		cur = cur.Input
	}
	if cur == nil {
		t.Fatal("plan has no leaf")
	}
	return cur.Collection
}

func rollupExecDocs(t *testing.T, plan *LogicalPlan, store *rollupTestStore) []core.Document {
	t.Helper()
	exec := &Executor{Store: store, Config: DefaultExecutionConfig()}
	cursor, err := exec.ExecuteContext(context.Background(), plan, storage.SnapshotTS(^uint64(0)))
	if err != nil {
		t.Fatalf("execute rewritten plan: %v", err)
	}
	defer cursor.Close()
	var rows []core.Document
	for {
		batch, err := cursor.NextBatch(64)
		if err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("next batch: %v", err)
		}
		for i := 0; i < batch.NumRows; i++ {
			d, err := batch.Document(i)
			if err != nil {
				t.Fatal(err)
			}
			rows = append(rows, d)
		}
	}
	return rows
}

func rollupDocIDCanon(d core.Document) string {
	if id, ok := codec.Get(d, "_id"); ok {
		return canonicalValueJSON(id)
	}
	return canonicalValueJSON(core.Value{Kind: core.KindDocument, Doc: d})
}

func rollupDocsEqual(t *testing.T, got, want []core.Document) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("result count got %d want %d\ngot=%v\nwant=%v", len(got), len(want), got, want)
	}
	getMap := func(d core.Document) map[string]core.Value {
		m := make(map[string]core.Value, len(d))
		for _, f := range d {
			m[f.Key] = f.Value
		}
		return m
	}
	type pair struct{ got, want core.Document }
	pairs := make([]pair, len(got))
	gs := append([]core.Document(nil), got...)
	ws := append([]core.Document(nil), want...)
	sort.Slice(gs, func(i, j int) bool { return rollupDocIDCanon(gs[i]) < rollupDocIDCanon(gs[j]) })
	sort.Slice(ws, func(i, j int) bool { return rollupDocIDCanon(ws[i]) < rollupDocIDCanon(ws[j]) })
	for i := range gs {
		pairs[i] = pair{got: gs[i], want: ws[i]}
	}
	for _, p := range pairs {
		gm, wm := getMap(p.got), getMap(p.want)
		if len(gm) != len(wm) {
			t.Fatalf("doc fields differ:\ngot=%v\nwant=%v", p.got, p.want)
		}
		for key, wv := range wm {
			gv, ok := gm[key]
			if !ok {
				t.Fatalf("field %q missing in %v want %v", key, p.got, p.want)
			}
			if !core.EqualBSON(gv, wv) {
				t.Fatalf("field %q value %v != %v\ngot=%v\nwant=%v", key, gv, wv, p.got, p.want)
			}
		}
	}
}

func TestRollupContinuousRewriteResultEquivalenceAndExplain(t *testing.T) {
	ctx := context.Background()
	base := (int64(1_700_000_000_000) / 3_600_000) * 3_600_000
	rawDocs := []core.Document{
		rollupSourceDoc("d1", base+0, "m1", 10),
		rollupSourceDoc("d2", base+20_000, "m1", 30),
		rollupSourceDoc("d3", base+60_000, "m1", 5),
		rollupSourceDoc("d4", base+10_000, "m2", 99), // filtered out by view $match
	}
	ca, storeDocs := buildRollupContinuousAggregate(t, base, rawDocs)
	reg := NewRollupRegistry()
	if err := reg.RegisterContinuousAggregate(ca); err != nil {
		t.Fatal(err)
	}

	queryJSON := rollupQueryPipeline(base, "m1", base, base+120_000, "minute", rollupStandardAggFields())
	origPlan, err := ParseAggregate(queryJSON)
	if err != nil {
		t.Fatalf("parse aggregate: %v", err)
	}
	rewritten, rewrite, err := RewriteRollup(origPlan, reg)
	if err != nil {
		t.Fatal(err)
	}
	if rewrite == nil {
		t.Fatal("matching query was not rewritten")
	}
	if rewrite.Kind != "continuous_aggregate" || rewrite.Name != "minute_stats" || rewrite.View != "view" ||
		rewrite.FromMS != base || rewrite.ToMS != base+120_000-1 || rewrite.GranularitySeconds != 60 {
		t.Fatalf("rewrite = %+v", rewrite)
	}
	if !strings.Contains(rewrite.Note, "minute_stats") || rewrite.Continuous == nil || !rewrite.Continuous.Covered {
		t.Fatalf("rewrite note/continuous = %+v / %+v", rewrite.Note, rewrite.Continuous)
	}
	if err := ValidatePlan(&rewritten); err != nil {
		t.Fatalf("rewritten plan invalid: %v", err)
	}
	if rewritten.Kind != PlanProject || rewritten.Input == nil || rewritten.Input.Kind != PlanFilter ||
		rewritten.Input.Input == nil || rewritten.Input.Input.Kind != PlanScan {
		t.Fatalf("rewritten plan shape = %s", rewritten.ExplainString())
	}
	scan := rewritten.Input.Input
	if scan.Collection != "view" || scan.Index != "rollup:minute_stats" {
		t.Fatalf("rewritten scan = collection %q index %q", scan.Collection, scan.Index)
	}
	if !strings.Contains(rewritten.Input.Predicate, "_id.minute") || !strings.Contains(rewritten.Input.Predicate, "$date") {
		t.Fatalf("rewritten filter = %q", rewritten.Input.Predicate)
	}

	// Result equivalence: direct pipeline over raw source vs rewritten view scan.
	stages, err := ParsePipelineStagesJSON(rollupQueryPipelineArray("m1", base, base+120_000, "minute", rollupStandardAggFields()))
	if err != nil {
		t.Fatal(err)
	}
	direct, err := ExecutePipeline(ctx, stages, rawDocs, PipelineOptions{})
	if err != nil {
		t.Fatalf("direct pipeline: %v", err)
	}
	got := rollupExecDocs(t, &rewritten, &rollupTestStore{docs: storeDocs})
	rollupDocsEqual(t, got, direct)
	if len(got) != 2 {
		t.Fatalf("rewritten result rows = %d, want 2: %v", len(got), got)
	}

	// Renamed query output fields map to the view's stored aggregate names.
	renamedJSON := rollupQueryPipeline(base, "m1", base, base+120_000, "minute",
		`,"sum_amount":{"$sum":"$amount"},"cnt":{"$count":{}}`)
	renamedPlan, err := ParseAggregate(renamedJSON)
	if err != nil {
		t.Fatal(err)
	}
	renamedOut, renamedRW, err := RewriteRollup(renamedPlan, reg)
	if err != nil || renamedRW == nil {
		t.Fatalf("renamed rewrite = %+v err=%v", renamedRW, err)
	}
	renamedStages, err := ParsePipelineStagesJSON(rollupQueryPipelineArray("m1", base, base+120_000, "minute",
		`,"sum_amount":{"$sum":"$amount"},"cnt":{"$count":{}}`))
	if err != nil {
		t.Fatal(err)
	}
	renamedDirect, err := ExecutePipeline(ctx, renamedStages, rawDocs, PipelineOptions{})
	if err != nil {
		t.Fatal(err)
	}
	gotRenamed := rollupExecDocs(t, &renamedOut, &rollupTestStore{docs: storeDocs})
	rollupDocsEqual(t, gotRenamed, renamedDirect)
	hasSum, hasCnt := false, false
	for _, d := range gotRenamed {
		if _, ok := codec.Get(d, "sum_amount"); ok {
			hasSum = true
		}
		if _, ok := codec.Get(d, "cnt"); ok {
			hasCnt = true
		}
		if _, ok := codec.Get(d, "total"); ok {
			t.Fatal("renamed output retained view field 'total'")
		}
	}
	if !hasSum || !hasCnt {
		t.Fatalf("renamed output fields missing: %v", gotRenamed)
	}

	// EXPLAIN shows the rewrite note (rollup index on the view scan).
	ex, err := BuildExplain(&rewritten, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	text := RenderText(ex.Root)
	if !strings.Contains(text, "index=rollup:minute_stats") {
		t.Fatalf("explain missing rollup index:\n%s", text)
	}
	if !strings.Contains(text, "collection=view") {
		t.Fatalf("explain missing view collection:\n%s", text)
	}

	// Optimizer integration records the rewrite in trace/res.Rollup.
	opt := NewOptimizer(OptimizerConfig{})
	opt.SetRollupCatalog(reg)
	res, err := opt.OptimizeDetailed(origPlan, nil, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rollup == nil || res.Rollup.Name != "minute_stats" {
		t.Fatalf("optimizer res.Rollup = %+v", res.Rollup)
	}
	foundTrace := false
	for _, tr := range res.Trace {
		if tr.Pass == "rollup" && strings.Contains(tr.Message, "minute_stats") {
			foundTrace = true
		}
	}
	if !foundTrace {
		t.Fatalf("optimizer trace missing rollup entry: %+v", res.Trace)
	}
	if !strings.Contains(res.Plan.ExplainString(), "rollup:minute_stats") {
		t.Fatalf("optimized plan missing rollup access path:\n%s", res.Plan.ExplainString())
	}
}

func TestRollupRewriteFallbacksAndNonMatches(t *testing.T) {
	base := (int64(1_700_000_000_000) / 3_600_000) * 3_600_000
	rawDocs := []core.Document{
		rollupSourceDoc("d1", base+0, "m1", 10),
		rollupSourceDoc("d2", base+60_000, "m1", 5),
	}
	ca, storeDocs := buildRollupContinuousAggregate(t, base, rawDocs)
	reg := NewRollupRegistry()
	if err := reg.RegisterContinuousAggregate(ca); err != nil {
		t.Fatal(err)
	}
	_ = storeDocs

	cases := []struct {
		name string
		json string
	}{
		{"filter mismatch", rollupQueryPipeline(base, "m2", base, base+60_000, "minute", rollupStandardAggFields())},
		{"unaligned lower bound", rollupQueryPipeline(base, "m1", base+1, base+60_000, "minute", rollupStandardAggFields())},
		{"unaligned upper bound", rollupQueryPipeline(base, "m1", base, base+60_000-1, "minute", rollupStandardAggFields())},
		{"beyond watermark", rollupQueryPipeline(base, "m1", base, base+1_800_000, "minute", rollupStandardAggFields())},
		{"granularity mismatch", rollupQueryPipeline(base, "m1", base, base+60_000, "second", rollupStandardAggFields())},
		{"missing aggregate field", rollupQueryPipeline(base, "m1", base, base+60_000, "minute", `,"bad":{"$sum":"$unknown"}`)},
		{"unsupported accumulator", rollupQueryPipeline(base, "m1", base, base+60_000, "minute", `,"p":{"$push":"$amount"}`)},
		{"no time range", fmt.Sprintf(`{"aggregate":"raw","pipeline":[{"$match":{"meta":"m1"}},{"$group":{"_id":{"minute":{"$dateTrunc":{"date":"$ts","unit":"minute"}}},"total":{"$sum":"$amount"}}}]}`)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := ParseAggregate(tc.json)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			before := PlanHash(&plan)
			out, rw, err := RewriteRollup(plan, reg)
			if err != nil {
				t.Fatal(err)
			}
			if rw != nil {
				t.Fatalf("non-matching query rewritten: %+v", rw)
			}
			if PlanHash(&out) != before {
				t.Fatalf("fallback changed plan:\nbefore=%s\nafter=%s", plan.ExplainString(), out.ExplainString())
			}
			if got := rollupPlanCollectionAtLeaf(t, &out); got != "raw" {
				t.Fatalf("fallback leaf collection = %q, want raw", got)
			}
		})
	}

	// Optimizer with rollup catalog also falls back cleanly and leaves no
	// rollup trace entry for non-matching queries.
	plan, err := ParseAggregate(rollupQueryPipeline(base, "m2", base, base+60_000, "minute", rollupStandardAggFields()))
	if err != nil {
		t.Fatal(err)
	}
	opt := NewOptimizer(OptimizerConfig{})
	opt.SetRollupCatalog(reg)
	res, err := opt.OptimizeDetailed(plan, nil, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rollup != nil {
		t.Fatalf("non-matching optimizer rewrite = %+v", res.Rollup)
	}
	for _, tr := range res.Trace {
		if tr.Pass == "rollup" {
			t.Fatalf("non-matching query recorded rollup trace: %+v", tr)
		}
	}
	if got := rollupPlanCollectionAtLeaf(t, &res.Plan); got != "raw" {
		t.Fatalf("optimized fallback leaf collection = %q", got)
	}
	// No catalog configured -> no rewrite.
	out, rw, err := RewriteRollup(plan, nil)
	if err != nil || rw != nil || PlanHash(&out) != PlanHash(&plan) {
		t.Fatalf("nil catalog rewrite = %+v err=%v", rw, err)
	}
	// Non-aggregation plan is left untouched.
	scanPlan := NewScanPlan("raw")
	scanOut, rw, err := RewriteRollup(scanPlan, reg)
	if err != nil || rw != nil || PlanHash(&scanOut) != PlanHash(&scanPlan) {
		t.Fatalf("scan plan rewrite = %+v err=%v", rw, err)
	}
}

func TestRollupRegistryAndTimeseriesRollupRewrite(t *testing.T) {
	// Registry validation and concurrency.
	reg := NewRollupRegistry()
	if err := reg.RegisterContinuousAggregate(nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("nil agg err = %v", err)
	}
	bad := &timeseries.ContinuousAggregate{Name: "bad", Source: "raw", Target: "v", Pipeline: `[{"$group":{"_id":"$meta","x":{"$push":"$amount"}}}]`}
	if err := reg.RegisterContinuousAggregate(bad); err == nil {
		t.Fatal("non-incremental pipeline registered")
	}
	if err := reg.RegisterRollupManager(nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("nil rollup manager err = %v", err)
	}
	base := (int64(1_700_000_000_000) / 3_600_000) * 3_600_000
	docs := []core.Document{rollupSourceDoc("d1", base+1000, "m1", 10)}
	ca, _ := buildRollupContinuousAggregate(t, base, docs)
	if err := reg.RegisterContinuousAggregate(ca); err != nil {
		t.Fatal(err)
	}
	if err := reg.RegisterContinuousAggregate(ca); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("duplicate continuous aggregate err = %v", err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				if got := reg.ContinuousAggregates("raw"); len(got) != 1 {
					t.Errorf("registered aggregates = %d", len(got))
					return
				}
			}
		}()
	}
	wg.Wait()

	// Time-series rollup manager selector matching.
	store, err := timeseries.NewBucketStore(timeseries.TimeSeriesConfig{TimeField: "ts", MetaField: "meta", BucketSpanSecs: 60})
	if err != nil {
		t.Fatal(err)
	}
	def := timeseries.RollupDefinition{
		Name: "metrics_rollup", Source: "metrics", Metrics: []string{"amount"}, Granularities: []int64{60, 3600},
	}
	rm, err := timeseries.NewRollupManager(store, def)
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.RegisterRollupManager(rm); err != nil {
		t.Fatal(err)
	}
	if err := reg.RegisterRollupManager(rm); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("duplicate rollup err = %v", err)
	}
	if got := reg.RollupManagers("metrics"); len(got) != 1 {
		t.Fatalf("registered rollups = %d", len(got))
	}

	buildQuery := func(unit string, from, to int64, field, extraFilter string) string {
		filter := ""
		if extraFilter != "" {
			filter = "," + extraFilter
		}
		return fmt.Sprintf(`{"aggregate":"metrics","pipeline":[
			{"$match":{"ts":{"$gte":{"$date":{"$numberLong":"%d"}},"$lt":{"$date":{"$numberLong":"%d"}}}%s}},
			{"$group":{"_id":{"bucket":{"$dateTrunc":{"date":"$ts","unit":%q}}},"total":{"$sum":"%s"}}}
		]}`, from, to, filter, unit, field)
	}
	minuteJSON := buildQuery("minute", base, base+60_000, "$amount", "")
	plan, err := ParseAggregate(minuteJSON)
	if err != nil {
		t.Fatalf("parse rollup query: %v", err)
	}
	out, rw, err := RewriteRollup(plan, reg)
	if err != nil || rw == nil {
		t.Fatalf("rollup rewrite missing: %+v err=%v", rw, err)
	}
	if rw.Kind != "rollup" || rw.Name != "metrics_rollup" || rw.Metric != "amount" || rw.GranularitySeconds != 60 || rw.StepMS != 60_000 {
		t.Fatalf("rollup rewrite = %+v", rw)
	}
	if out.Kind != PlanScan || out.Collection != "metrics_rollup" || out.Index != "rollup:metrics_rollup" || !strings.Contains(out.Spec, "rollup=metrics_rollup") {
		t.Fatalf("rollup rewritten plan = %+v", out)
	}
	if !strings.Contains(RenderText(&ExplainNode{Operator: out.Kind.String(), Details: map[string]string{"index": out.Index, "spec": out.Spec}}), "rollup:metrics_rollup") {
		t.Fatal("rollup explain note missing")
	}

	// Coarser query granularity selects the matching stored rollup granularity.
	hourJSON := buildQuery("hour", base, base+3_600_000, "$amount", "")
	hourPlan, err := ParseAggregate(hourJSON)
	if err != nil {
		t.Fatal(err)
	}
	hourOut, hourRW, err := RewriteRollup(hourPlan, reg)
	if err != nil || hourRW == nil {
		t.Fatalf("hour rollup rewrite missing: %+v err=%v", hourRW, err)
	}
	if hourRW.GranularitySeconds != 3600 || hourRW.StepMS != 3_600_000 || hourOut.Collection != "metrics_rollup" {
		t.Fatalf("hour rollup rewrite = %+v plan=%+v", hourRW, hourOut)
	}

	// Non-matches fall back to the raw source collection.
	fallbackCases := []string{
		buildQuery("minute", base, base+60_000, "$missing", ""),
		buildQuery("minute", base+1, base+60_000, "$amount", ""),
		buildQuery("minute", base, base+60_000, "$amount", `"meta":"m1"`),
	}
	for i, raw := range fallbackCases {
		p, err := ParseAggregate(raw)
		if err != nil {
			t.Fatalf("case %d parse: %v", i, err)
		}
		if _, rw, err := RewriteRollup(p, reg); err != nil || rw != nil {
			t.Fatalf("case %d expected fallback, got %+v err=%v", i, rw, err)
		}
	}

	// Optimizer trace/explain integration for rollup-manager rewrites.
	opt := NewOptimizer(OptimizerConfig{})
	opt.SetRollupCatalog(reg)
	res, err := opt.OptimizeDetailed(plan, nil, OptimizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rollup == nil || res.Rollup.Kind != "rollup" {
		t.Fatalf("optimizer rollup result = %+v", res.Rollup)
	}
	if !reflect.DeepEqual(res.Plan.Collection, "metrics_rollup") && !strings.Contains(res.Plan.ExplainString(), "rollup=metrics_rollup") {
		t.Fatalf("optimized rollup plan missing view:\n%s", res.Plan.ExplainString())
	}
}
