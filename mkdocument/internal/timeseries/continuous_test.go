package timeseries

import (
	"context"
	"math"
	"sort"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func tsSliceSource(docs *[]core.Document) func(ctx context.Context, fromMS, toMS int64, visit func(core.Document) error) error {
	return func(ctx context.Context, fromMS, toMS int64, visit func(core.Document) error) error {
		for _, d := range *docs {
			if err := ctx.Err(); err != nil {
				return err
			}
			ts, ok := fieldPathValue(d, "ts")
			if !ok || ts.Kind != core.KindDateTime {
				continue
			}
			if ts.TimeMs < fromMS || ts.TimeMs > toMS {
				continue
			}
			if err := visit(d.Clone()); err != nil {
				return err
			}
		}
		return nil
	}
}

func contViewGroupByMinute(t *testing.T, rows []core.Document, minuteMS int64) (core.Document, bool) {
	t.Helper()
	for _, r := range rows {
		id, ok := fieldPathValue(r, "_id")
		if !ok || id.Kind != core.KindDocument {
			t.Fatalf("bad _id in view row: %+v", r)
		}
		mv, ok := fieldPathValue(id.Doc, "minute")
		if ok && mv.Kind == core.KindDateTime && mv.TimeMs == minuteMS {
			return r, true
		}
	}
	return nil, false
}

func numField(t *testing.T, doc core.Document, key string) float64 {
	t.Helper()
	v, ok := fieldPathValue(doc, key)
	if !ok {
		t.Fatalf("field %q missing in %+v", key, doc)
	}
	f := numericToFloat(v)
	return f
}

func TestContinuousAggregateValidation(t *testing.T) {
	base := &ContinuousAggregate{Name: "ca", Source: "raw", Target: "view", Pipeline: `[{"$group":{"_id":"$meta","x":{"$sum":"$amount"}}}]`}
	if _, err := NewContinuousAggregate(base); err != nil {
		t.Fatalf("valid pipeline rejected: %v", err)
	}
	invalid := []string{
		`[]`,
		`{"$group":{"_id":"$meta","x":{"$sum":"$amount"}}}`,
		`[{"$sort":{"a":1}}]`,
		`[{"$lookup":{"from":"x","localField":"a","foreignField":"b","as":"y"}}]`,
		`[{"$group":{"_id":"$meta","x":{"$push":"$amount"}}}]`,
		`[{"$group":{"_id":"$meta","x":{"$addToSet":"$amount"}}}]`,
		`[{"$group":{"_id":"$meta","x":{"$stdDevPop":"$amount"}}}]`,
		`[{"$group":{"_id":"$meta","x":{"$percentile":{"input":"$amount","p":[0.5]}}}}]`,
		`[{"$group":{"_id":"$meta","x":{"$sum":"$amount"}}},{"$sort":{"x":1}}]`,
		`[{"$group":{"_id":"$meta","x":{"$sum":"$amount"}}},{"$match":{}}]`,
		`[{"$group":{"_id":"$meta","x":{"$sum":{"$add":["$amount",1]}}}}]`,
		`[{"$group":{"_id":"$meta","x":{"$sum":"$amount"}}},{"$out":"foo"}]`,
		`[{"$group":{"_id":{"$dateTrunc":{"date":"$ts","unit":"month"}},"x":{"$sum":"$amount"}}}]`,
		`[{"$match":{"$expr":{"$gt":["$a","$b"]}},{"$group":{"_id":"$meta","x":{"$sum":"$amount"}}}]`,
		`[{"$group":{"_id":{"$dateTrunc":{"date":{"$toDate":"$ts"},"unit":"minute"}},"x":{"$sum":"$amount"}}}]`,
		`[{"$group":{"_id":"$$meta","x":{"$sum":"$amount"}}}]`,
		`[{"$match":{"a":1}},{"$group":{"_id":"$meta","x":{"$count":{"$sum":1}}}}]`,
	}
	for _, p := range invalid {
		def := &ContinuousAggregate{Name: base.Name, Source: base.Source, Target: base.Target, Pipeline: p}
		if _, err := NewContinuousAggregate(def); err == nil {
			t.Errorf("invalid pipeline accepted: %s", p)
		} else if !core.IsKind(err, core.KindValidation) {
			t.Errorf("pipeline %s -> wrong error kind %v", p, err)
		}
	}
	// Literal count accumulator {} is valid.
	def := &ContinuousAggregate{Name: base.Name, Source: base.Source, Target: base.Target, Pipeline: `[{"$match":{"meta":"m1"}},{"$group":{"_id":"$meta","n":{"$count":{}},"total":{"$sum":1}}}]`}
	if _, err := NewContinuousAggregate(def); err != nil {
		t.Fatalf("count pipeline rejected: %v", err)
	}
}

func TestContinuousAggregateIncrementalUpdateLateAndMerge(t *testing.T) {
	ctx := context.Background()
	base := int64(60_000) * 28_000_000
	d1 := tsTestDoc(base+10_000, "m1", 10)
	d2 := tsTestDoc(base+20_000, "m1", 30)
	d3 := tsTestDoc(base+65_000, "m1", 5)
	d4 := tsTestDoc(base+15_000, "m2", 100)
	docs := []core.Document{d1, d2, d3, d4}
	var sinkRows [][]core.Document
	var sinkCalls int
	ca := &ContinuousAggregate{
		Name: "minute_stats", Source: "raw", Target: "view",
		Pipeline:   `[{"$match":{"meta":"m1"}},{"$group":{"_id":{"minute":{"$dateTrunc":{"date":"$ts","unit":"minute"}}},"total":{"$sum":"$amount"},"avg":{"$avg":"$amount"},"min":{"$min":"$amount"},"max":{"$max":"$amount"},"n":{"$count":{}}}}]`,
		SourceScan: tsSliceSource(&docs),
		Sink: ViewSinkFunc(func(ctx context.Context, view string, rows []core.Document) error {
			sinkCalls++
			cp := make([]core.Document, len(rows))
			for i := range rows {
				cp[i] = rows[i].Clone()
			}
			sinkRows = append(sinkRows, cp)
			return nil
		}),
	}
	if _, err := NewContinuousAggregate(ca); err != nil {
		t.Fatal(err)
	}
	// Incremental inserts (m2 filtered out by $match).
	for _, d := range docs {
		if err := ca.PushChange(ChangeEvent{Op: "insert", Doc: d}); err != nil {
			t.Fatal(err)
		}
	}
	updated, err := ca.Refresh()
	if err != nil {
		t.Fatal(err)
	}
	if updated == 0 {
		t.Fatal("refresh updated 0 groups")
	}
	rows := ca.ViewRows()
	if len(rows) != 2 {
		t.Fatalf("view rows=%d want 2: %+v", len(rows), rows)
	}
	g0, ok := contViewGroupByMinute(t, rows, base)
	if !ok {
		t.Fatalf("minute0 group missing: %+v", rows)
	}
	if numField(t, g0, "total") != 40 || numField(t, g0, "avg") != 20 || numField(t, g0, "min") != 10 || numField(t, g0, "max") != 30 || numField(t, g0, "n") != 2 {
		t.Fatalf("minute0 group wrong: %+v", g0)
	}
	g1, ok := contViewGroupByMinute(t, rows, base+60_000)
	if !ok {
		t.Fatalf("minute1 group missing: %+v", rows)
	}
	if numField(t, g1, "total") != 5 || numField(t, g1, "n") != 1 {
		t.Fatalf("minute1 group wrong: %+v", g1)
	}
	if sinkCalls == 0 || len(sinkRows) == 0 {
		t.Fatal("sink not called on incremental refresh")
	}
	// Idempotent refresh with no pending events.
	if u, err := ca.Refresh(); err != nil || u != 0 {
		t.Fatalf("empty refresh=%d err=%v", u, err)
	}

	// Update: change d2 amount 30 -> 50 and re-aggregate the affected group.
	before := docs[1]
	docs[1] = tsTestDoc(base+20_000, "m1", 50)
	if err := ca.PushChange(ChangeEvent{Op: "update", Before: before, Doc: docs[1]}); err != nil {
		t.Fatal(err)
	}
	if _, err := ca.Refresh(); err != nil {
		t.Fatal(err)
	}
	rows = ca.ViewRows()
	g0, _ = contViewGroupByMinute(t, rows, base)
	if numField(t, g0, "total") != 60 || numField(t, g0, "avg") != 30 || numField(t, g0, "min") != 10 || numField(t, g0, "max") != 50 || numField(t, g0, "n") != 2 {
		t.Fatalf("after update group=%+v", g0)
	}

	// Delete: remove d2 (now 50) and re-aggregate.
	delDoc := docs[1]
	docs = append(docs[:1], docs[2:]...)
	if err := ca.PushChange(ChangeEvent{Op: "delete", Before: delDoc}); err != nil {
		t.Fatal(err)
	}
	if _, err := ca.Refresh(); err != nil {
		t.Fatal(err)
	}
	rows = ca.ViewRows()
	g0, _ = contViewGroupByMinute(t, rows, base)
	if numField(t, g0, "total") != 10 || numField(t, g0, "n") != 1 {
		t.Fatalf("after delete group=%+v", g0)
	}

	// Late data: watermark advanced beyond a new event timestamp -> the event is
	// late and triggers a window recompute from the source.
	ca.AdvanceWatermark(base + 60_000)
	lateDoc := tsTestDoc(base+25_000, "m1", 7)
	docs = append(docs, lateDoc)
	if err := ca.PushChange(ChangeEvent{Op: "insert", Doc: lateDoc}); err != nil {
		t.Fatal(err)
	}
	if _, err := ca.Refresh(); err != nil {
		t.Fatal(err)
	}
	if ca.LateRecomputes() != 1 {
		t.Fatalf("late recomputes=%d want 1", ca.LateRecomputes())
	}
	rows = ca.ViewRows()
	g0, _ = contViewGroupByMinute(t, rows, base)
	if numField(t, g0, "total") != 17 || numField(t, g0, "n") != 2 || numField(t, g0, "max") != 10 {
		t.Fatalf("after late data group=%+v", g0)
	}

	// Periodic merge is idempotent and serves as backfill.
	extra := tsTestDoc(base+95_000, "m1", 15) // minute1 (base+60k)
	docs = append(docs, extra)
	m1, err := ca.PeriodicMerge(ctx, 0, math.MaxInt64)
	if err != nil || m1 == 0 {
		t.Fatalf("periodic merge=%d err=%v", m1, err)
	}
	rowsOnce := ca.ViewRows()
	m2, err := ca.PeriodicMerge(ctx, 0, math.MaxInt64)
	if err != nil {
		t.Fatal(err)
	}
	_ = m2
	rowsTwice := ca.ViewRows()
	if normalizeDocs(rowsOnce) != normalizeDocs(rowsTwice) {
		t.Fatalf("periodic merge not idempotent:\n%s\n%s", normalizeDocs(rowsOnce), normalizeDocs(rowsTwice))
	}
	g1, _ = contViewGroupByMinute(t, rowsTwice, base+60_000)
	if numField(t, g1, "total") != 20 || numField(t, g1, "n") != 2 {
		t.Fatalf("post-merge minute1=%+v", g1)
	}
	// Backfill matches full refresh.
	if _, err := ca.Backfill(ctx, 0, math.MaxInt64); err != nil {
		t.Fatal(err)
	}
	rowsBackfill := ca.ViewRows()
	if _, err := ca.FullRefresh(ctx); err != nil {
		t.Fatal(err)
	}
	rowsFull := ca.ViewRows()
	if normalizeDocs(rowsBackfill) != normalizeDocs(rowsFull) {
		t.Fatalf("backfill != full refresh:\n%s\n%s", normalizeDocs(rowsBackfill), normalizeDocs(rowsFull))
	}

	// Query rewrite selector API.
	ca.Source = "metrics"
	ca.AdvanceWatermark(base + 400_000)
	req := ContinuousSelector{
		Source: "metrics", Field: "amount", Agg: "$sum",
		FromMS: base, ToMS: base + 60_000 - 1, GranularitySeconds: 60,
		Filter: `{"meta":"m1"}`,
	}
	rw, ok := ca.MatchSelector(req)
	if !ok || rw.ViewName != "minute_stats" || rw.Target != "view" || rw.GranularitySeconds != 60 || !rw.Covered {
		t.Fatalf("expected rewrite match, got %+v ok=%v", rw, ok)
	}
	// Coarser requested granularity that is a multiple of the view granularity.
	req.GranularitySeconds = 120
	if _, ok := ca.MatchSelector(req); !ok {
		t.Fatal("multiple granularity should match")
	}
	// Source / filter / field / agg / alignment mismatches.
	bad := req
	bad.Source = "other"
	if _, ok := ca.MatchSelector(bad); ok {
		t.Fatal("source mismatch matched")
	}
	bad = req
	bad.Filter = `{"meta":"m2"}`
	if _, ok := ca.MatchSelector(bad); ok {
		t.Fatal("filter mismatch matched")
	}
	bad = req
	bad.Field = "unknown"
	if _, ok := ca.MatchSelector(bad); ok {
		t.Fatal("unknown field matched")
	}
	bad = req
	bad.Agg = "$median"
	if _, ok := ca.MatchSelector(bad); ok {
		t.Fatal("unsupported agg matched")
	}
	bad = req
	bad.FromMS = base + 1
	if _, ok := ca.MatchSelector(bad); ok {
		t.Fatal("unaligned range matched")
	}
	bad = req
	bad.Agg = ""
	bad.Field = ""
	if _, ok := ca.MatchSelector(bad); !ok {
		t.Fatal("unfiltered agg should match")
	}
	// Watermark coverage: queries beyond the watermark fall back to raw source.
	req.GranularitySeconds = 60
	req.FromMS = base
	req.ToMS = base + 480_000 - 1 // aligned to 60s, past the base+400_000 watermark
	if rw, ok := ca.MatchSelector(req); ok || rw.Reason != "beyond watermark" {
		t.Fatalf("beyond-watermark rewrite=%+v ok=%v", rw, ok)
	}

	// Scheduler hook starts and stops cleanly.
	sched := &ContinuousAggregate{
		Name: "ca2", Source: "metrics", Target: "v2",
		Pipeline:   `[{"$group":{"_id":"$meta","n":{"$count":{}}}}]`,
		SourceScan: tsSliceSource(&docs), RefreshIntervalMS: 5, Now: func() int64 { return base + 10_000_000 },
	}
	if _, err := NewContinuousAggregate(sched); err != nil {
		t.Fatal(err)
	}
	schedCtx, cancel := context.WithCancel(context.Background())
	done := sched.Start(schedCtx, func(error) {})
	cancel()
	<-done

	// BucketStore source path.
	store, err := NewBucketStore(TimeSeriesConfig{TimeField: "ts", MetaField: "meta", BucketSpanSecs: 60})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AppendDocument(tsTestDoc(base, "m1", 2)); err != nil {
		t.Fatal(err)
	}
	if err := store.AppendDocument(tsTestDoc(base+1000, "m1", 4)); err != nil {
		t.Fatal(err)
	}
	bca := &ContinuousAggregate{
		Name: "bucket_ca", Source: "metrics", Target: "v", Buckets: store,
		Pipeline: `[{"$group":{"_id":{"minute":{"$dateTrunc":{"date":"$ts","unit":"minute"}}},"total":{"$sum":"$amount"}}}]`,
	}
	if _, err := NewContinuousAggregate(bca); err != nil {
		t.Fatal(err)
	}
	if _, err := bca.FullRefresh(ctx); err != nil {
		t.Fatal(err)
	}
	brows := bca.ViewRows()
	if len(brows) != 1 || numField(t, brows[0], "total") != 6 {
		t.Fatalf("bucket source view=%+v", brows)
	}
}

func TestRollupManagerIncrementalFullRecomputeAndRewrite(t *testing.T) {
	base := int64(3_600_000) * 490_000 // aligned to 60s and 1h
	store, err := NewBucketStore(TimeSeriesConfig{TimeField: "ts", MetaField: "meta", BucketSpanSecs: 60})
	if err != nil {
		t.Fatal(err)
	}
	points := []core.Document{
		tsTestDoc(base+10_000, "m1", 10),
		tsTestDoc(base+50_000, "m1", 30),
		tsTestDoc(base+70_000, "m1", 20),
		tsTestDoc(base+80_000, "m2", 40),
		tsTestDoc(base+130_000, "m1", 5),
	}
	for _, d := range points {
		if err := store.AppendDocument(d); err != nil {
			t.Fatal(err)
		}
	}
	store.SealBefore(math.MaxInt64)
	metaM1, err := codec.ToExtendedJSON(core.Document{{Key: "meta", Value: core.Value{Kind: core.KindString, Str: "m1"}}})
	if err != nil {
		t.Fatal(err)
	}
	metaM2, err := codec.ToExtendedJSON(core.Document{{Key: "meta", Value: core.Value{Kind: core.KindString, Str: "m2"}}})
	if err != nil {
		t.Fatal(err)
	}
	def := RollupDefinition{Name: "metrics_rollup", Source: "metrics", Metrics: []string{"amount"}, Granularities: []int64{60, 3600}}
	mgr, err := NewRollupManager(store, def)
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.RefreshIncremental(); err != nil {
		t.Fatal(err)
	}
	checkCell := func(m *RollupManager, gran, window int64, meta string, count uint64, sum, mn, mx float64) {
		t.Helper()
		cell, ok := m.Cell(gran, window, meta)
		if !ok {
			t.Fatalf("missing cell gran=%d window=%d meta=%s", gran, window, meta)
		}
		f := cell.Fields["amount"]
		if f.Count != count || math.Abs(f.Sum-sum) > 1e-9 || math.Abs(f.Min-mn) > 1e-9 || math.Abs(f.Max-mx) > 1e-9 || math.Abs(f.Avg()-sum/float64(count)) > 1e-9 {
			t.Fatalf("cell gran=%d window=%d meta=%s = %+v want count=%d sum=%v min=%v max=%v", gran, window, meta, f, count, sum, mn, mx)
		}
	}
	checkCell(mgr, 60, base, metaM1, 2, 40, 10, 30)
	checkCell(mgr, 60, base+60_000, metaM1, 1, 20, 20, 20)
	checkCell(mgr, 60, base+60_000, metaM2, 1, 40, 40, 40)
	checkCell(mgr, 60, base+120_000, metaM1, 1, 5, 5, 5)
	checkCell(mgr, 3600, base, metaM1, 4, 65, 5, 30)
	checkCell(mgr, 3600, base, metaM2, 1, 40, 40, 40)

	// Full recompute matches incremental exactly.
	full, err := NewRollupManager(store, def)
	if err != nil {
		t.Fatal(err)
	}
	if err := full.FullRecompute(); err != nil {
		t.Fatal(err)
	}
	if !rollupCellsEqual(mgr.Cells(60), full.Cells(60)) || !rollupCellsEqual(mgr.Cells(3600), full.Cells(3600)) {
		t.Fatalf("incremental rollup != full recompute\ninc=%+v\nfull=%+v", mgr.Cells(60), full.Cells(60))
	}
	// Backfill after reset equals full recompute.
	mgr.Reset()
	if err := mgr.Backfill(); err != nil {
		t.Fatal(err)
	}
	if !rollupCellsEqual(mgr.Cells(60), full.Cells(60)) {
		t.Fatal("backfill != full recompute")
	}

	// Late data in an old sealed window: a new sealed bucket appears. Incremental
	// refresh updates the window and RecomputeWindow gives the same exact result.
	late := tsTestDoc(base+40_000, "m1", 15)
	if err := store.AppendDocument(late); err != nil {
		t.Fatal(err)
	}
	store.SealBefore(math.MaxInt64)
	if err := mgr.RefreshIncremental(); err != nil {
		t.Fatal(err)
	}
	checkCell(mgr, 60, base, metaM1, 3, 55, 10, 30)
	checkCell(mgr, 3600, base, metaM1, 5, 80, 5, 30)
	// Explicit late window recompute.
	beforeLate := mgr.LateRecomputes()
	if err := mgr.RecomputeWindow(60, base, metaM1); err != nil {
		t.Fatal(err)
	}
	if mgr.LateRecomputes() <= beforeLate {
		t.Fatal("RecomputeWindow did not count as late recompute")
	}
	checkCell(mgr, 60, base, metaM1, 3, 55, 10, 30)
	full2, _ := NewRollupManager(store, def)
	if err := full2.FullRecompute(); err != nil {
		t.Fatal(err)
	}
	if !rollupCellsEqual(mgr.Cells(60), full2.Cells(60)) || !rollupCellsEqual(mgr.Cells(3600), full2.Cells(3600)) {
		t.Fatal("late-window rollup != full recompute")
	}

	// Query rewrite selector matching.
	sel := RollupSelector{Source: "metrics", Metric: "amount", FromMS: base, ToMS: base + 3_600_000 - 1, GranularitySeconds: 3600}
	rw, ok := mgr.MatchSelector(sel)
	if !ok || rw.Name != "metrics_rollup" || rw.GranularitySeconds != 3600 || rw.StepMS != 3_600_000 || rw.Metric != "amount" || rw.FromMS != base || rw.ToMS != sel.ToMS {
		t.Fatalf("rollup rewrite=%+v ok=%v", rw, ok)
	}
	sel60 := RollupSelector{Source: "metrics", FromMS: base, ToMS: base + 60_000 - 1, GranularitySeconds: 300}
	rw60, ok := mgr.MatchSelector(sel60)
	if !ok || rw60.GranularitySeconds != 60 || rw60.StepMS != 60_000 || rw60.Metric != "amount" {
		t.Fatalf("300s selector rewrite=%+v ok=%v", rw60, ok)
	}
	bad := []RollupSelector{
		{Source: "other", Metric: "amount", FromMS: base, ToMS: base + 60_000 - 1, GranularitySeconds: 60},
		{Source: "metrics", Metric: "missing", FromMS: base, ToMS: base + 60_000 - 1, GranularitySeconds: 60},
		{Source: "metrics", Metric: "amount", FromMS: base, ToMS: base + 60_000 - 1, GranularitySeconds: 7},
		{Source: "metrics", Metric: "amount", FromMS: base + 1, ToMS: base + 60_000, GranularitySeconds: 60},
		{Source: "metrics", Metric: "amount", FromMS: base, ToMS: base - 1, GranularitySeconds: 60},
	}
	for _, b := range bad {
		if _, ok := mgr.MatchSelector(b); ok {
			t.Errorf("selector should not match: %+v", b)
		}
	}
	// Custom granularity defaults & validation.
	if _, err := NewRollupManager(store, RollupDefinition{Metrics: []string{"amount"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := NewRollupManager(store, RollupDefinition{}); err == nil {
		t.Fatal("missing metrics should error")
	}
	if _, err := NewRollupManager(nil, def); err == nil {
		t.Fatal("nil store should error")
	}
	if _, err := NewRollupManager(store, RollupDefinition{Metrics: []string{"amount"}, Granularities: []int64{0}}); err == nil {
		t.Fatal("zero granularity should error")
	}
}

func rollupCellsEqual(a, b []RollupCell) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Granularity != b[i].Granularity || a[i].WindowStartMS != b[i].WindowStartMS || a[i].Meta != b[i].Meta {
			return false
		}
		if len(a[i].Fields) != len(b[i].Fields) {
			return false
		}
		for k, fa := range a[i].Fields {
			fb, ok := b[i].Fields[k]
			if !ok {
				return false
			}
			if fa.Count != fb.Count || fa.HasValue != fb.HasValue || math.Abs(fa.Sum-fb.Sum) > 1e-9 || math.Abs(fa.Min-fb.Min) > 1e-9 || math.Abs(fa.Max-fb.Max) > 1e-9 {
				return false
			}
		}
	}
	return true
}

func normalizeDocs(docs []core.Document) string {
	parts := make([]string, len(docs))
	for i, d := range docs {
		b, _ := codec.EncodeBSON(d)
		parts[i] = string(b)
	}
	sort.Strings(parts)
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += "|"
		}
		out += p
	}
	return out
}
