package doc_test

import (
	"context"
	"math"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/query"
)

func tsTestPoint(tsMS int64, sensor string, fields ...core.Field) core.Document {
	d := core.Document{
		{Key: "ts", Value: core.Value{Kind: core.KindDateTime, TimeMs: tsMS}},
		{Key: "sensor", Value: core.Value{Kind: core.KindString, Str: sensor}},
	}
	return append(d, fields...)
}

func intVal(v int32) core.Value   { return core.Value{Kind: core.KindInt32, Int32: v} }
func dblVal(v float64) core.Value { return core.Value{Kind: core.KindDouble, Double: v} }
func strVal(v string) core.Value  { return core.Value{Kind: core.KindString, Str: v} }

func collectAll(t *testing.T, ts *doc.TimeSeriesCollection, ctx context.Context, filter string, opts doc.FindOptions) []core.Document {
	t.Helper()
	f, err := doc.ParseFilter(filter)
	if err != nil {
		t.Fatal(err)
	}
	cur, err := ts.Find(ctx, f, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	var out []core.Document
	for {
		d, ok, err := cur.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return out
		}
		out = append(out, d)
	}
}

func TestTimeSeriesCreateValidationAndInsertRouting(t *testing.T) {
	dir := t.TempDir()
	cat, err := doc.OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Invalid option matrices.
	badOpts := []func(o *doc.CollectionOptions){
		func(o *doc.CollectionOptions) { o.TimeSeries = &doc.TimeSeriesOptions{TimeField: ""} },
		func(o *doc.CollectionOptions) {
			o.TimeSeries = &doc.TimeSeriesOptions{TimeField: "ts", MetaField: "ts"}
		},
		func(o *doc.CollectionOptions) {
			o.TimeSeries = &doc.TimeSeriesOptions{TimeField: "ts", Granularity: "weeks"}
		},
		func(o *doc.CollectionOptions) {
			neg := int64(-1)
			o.TimeSeries = &doc.TimeSeriesOptions{TimeField: "ts", ExpireAfterSeconds: &neg}
		},
		func(o *doc.CollectionOptions) {
			o.TimeSeries = &doc.TimeSeriesOptions{TimeField: "a..b"}
		},
		func(o *doc.CollectionOptions) {
			o.TimeSeries = &doc.TimeSeriesOptions{TimeField: "ts", MetaField: "$bad"}
		},
	}
	for i, mut := range badOpts {
		opts := doc.DefaultCollectionOptions("bad")
		mut(&opts)
		if _, err := cat.CreateCollection("app", "bad", opts); err == nil || !core.IsKind(err, core.KindValidation) {
			t.Fatalf("bad option %d err=%v want KindValidation", i, err)
		}
	}

	expire := int64(60)
	opts := doc.DefaultCollectionOptions("metrics")
	opts.TimeSeries = &doc.TimeSeriesOptions{
		TimeField: "ts", MetaField: "sensor", Granularity: "seconds",
		BucketSpanSecs: 60, ExpireAfterSeconds: &expire,
	}
	col, err := cat.CreateCollection("app", "metrics", opts)
	if err != nil {
		t.Fatal(err)
	}
	ts := col.TimeSeries()
	if ts == nil {
		t.Fatal("time-series runtime missing")
	}
	if ts.BucketStore() == nil || ts.RetentionJob(nil) == nil {
		t.Fatal("bucket store / retention job missing")
	}
	// Handle with nil generic store routes inserts/find into buckets.
	h := col.NewHandle(nil, doc.Hooks{})
	if h.TimeSeries != ts {
		t.Fatal("collection handle not bound to time-series runtime")
	}
	ctx := context.Background()
	base := int64(60_000) * 28_000_000
	d1 := tsTestPoint(base+10_000, "s1",
		core.Field{Key: "temp", Value: intVal(21)},
		core.Field{Key: "note", Value: strVal("hello")},
		core.Field{Key: "ok", Value: core.Value{Kind: core.KindBool, Bool: true}},
	)
	d2 := tsTestPoint(base+20_000, "s1", core.Field{Key: "temp", Value: dblVal(5.5)})
	d3 := tsTestPoint(base+70_000, "s1", core.Field{Key: "temp", Value: intVal(30)})
	d4 := tsTestPoint(base+15_000, "s2", core.Field{Key: "temp", Value: intVal(40)})
	for _, d := range []core.Document{d1, d2, d3, d4} {
		id, err := h.InsertOne(ctx, d)
		if err != nil {
			t.Fatalf("insert time-series doc: %v", err)
		}
		if id.Kind != core.KindObjectIDValue {
			t.Fatalf("expected generated ObjectID, got %+v", id)
		}
	}
	// Explicit _id + duplicate rejection.
	d5 := tsTestPoint(base+1000, "s2", core.Field{Key: "_id", Value: intVal(10)}, core.Field{Key: "temp", Value: dblVal(2.5)})
	if id, err := h.InsertOne(ctx, d5); err != nil || id.Int32 != 10 {
		t.Fatalf("explicit id insert id=%+v err=%v", id, err)
	}
	if _, err := h.InsertOne(ctx, d5); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("duplicate time-series _id err=%v", err)
	}
	// Invalid time/meta types rejected.
	if _, err := h.InsertOne(ctx, core.Document{{Key: "sensor", Value: strVal("s")}}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("missing time field err=%v", err)
	}
	if _, err := h.InsertOne(ctx, core.Document{{Key: "ts", Value: strVal("not a date")}, {Key: "sensor", Value: strVal("s")}}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("non-date time field err=%v", err)
	}
	if _, err := h.InsertOne(ctx, tsTestPoint(base, "s", core.Field{Key: "m", Value: core.Value{Kind: core.KindArray}})); err != nil {
		// array meta is only rejected when the meta field itself is an array
		t.Fatalf("unrelated array field should insert: %v", err)
	}
	// Wait: that inserted an extra point; counts below account for it. Add an explicit
	// meta array rejection using a nested meta field collection.
	metaOpts := doc.DefaultCollectionOptions("nestmeta")
	metaOpts.TimeSeries = &doc.TimeSeriesOptions{TimeField: "ts", MetaField: "meta", Granularity: "seconds"}
	ncol, err := cat.CreateCollection("app", "nestmeta", metaOpts)
	if err != nil {
		t.Fatal(err)
	}
	nh := ncol.NewHandle(nil, doc.Hooks{})
	badMeta := core.Document{
		{Key: "ts", Value: core.Value{Kind: core.KindDateTime, TimeMs: base}},
		{Key: "meta", Value: core.Value{Kind: core.KindArray, Array: []core.Value{intVal(1)}}},
	}
	if _, err := nh.InsertOne(ctx, badMeta); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("array meta err=%v", err)
	}

	// Context cancellation.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := h.InsertOne(canceled, d1); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("canceled insert err=%v", err)
	}

	// Bucket metadata groups by meta field and time window.
	metas := ts.BucketMetadata()
	// s1: window base (2 docs), window base+60000 (1 doc); s2: window base (2 docs); plus array-field point sensor s (1 doc)
	if len(metas) < 4 {
		t.Fatalf("bucket metadata=%+v", metas)
	}
	s1Count, s2Count := 0, 0
	for _, m := range metas {
		if len(m.Meta) == 0 {
			t.Fatalf("missing meta grouping: %+v", m)
		}
		if containsStr(m.Meta, "s1") && m.Count >= 1 {
			s1Count += m.Count
		}
		if containsStr(m.Meta, "s2") && m.Count >= 1 {
			s2Count += m.Count
		}
	}
	if s1Count != 3 || s2Count != 2 {
		t.Fatalf("meta bucket doc counts s1=%d s2=%d metas=%+v", s1Count, s2Count, metas)
	}

	// Find path with filtering, sort, skip/limit, projection, mixed types.
	rows := collectAll(t, ts, ctx, `{"sensor":"s1"}`, doc.FindOptions{})
	if len(rows) != 3 {
		t.Fatalf("sensor=s1 rows=%d want 3", len(rows))
	}
	rows = collectAll(t, ts, ctx, `{"temp":{"$gt":20}}`, doc.FindOptions{Sort: `{"ts":-1}`})
	if len(rows) != 3 {
		t.Fatalf("temp>20 rows=%d want 3: %+v", len(rows), rows)
	}
	first := rows[0]
	if tsGot, ok := codec.Get(first, "ts"); !ok || tsGot.TimeMs != base+70_000 {
		t.Fatalf("sort desc first ts=%+v", tsGot)
	}
	rows = collectAll(t, ts, ctx, `{"sensor":"s1"}`, doc.FindOptions{Sort: `{"ts":1}`, Skip: 1, Limit: 1})
	if len(rows) != 1 {
		t.Fatalf("skip/limit rows=%d", len(rows))
	}
	if tsGot, _ := codec.Get(rows[0], "ts"); tsGot.TimeMs != base+20_000 {
		t.Fatalf("skip/limit ts=%d", tsGot.TimeMs)
	}
	rows = collectAll(t, ts, ctx, `{"sensor":"s1"}`, doc.FindOptions{Projection: `{"sensor":1,"temp":1,"_id":0}`})
	for _, r := range rows {
		if _, ok := codec.Get(r, "_id"); ok {
			t.Fatal("projection did not exclude _id")
		}
		if _, ok := codec.Get(r, "sensor"); !ok {
			t.Fatal("projection missing sensor")
		}
		if _, ok := codec.Get(r, "ts"); ok {
			t.Fatal("projection included ts")
		}
	}
	// Mixed measurement types preserved exactly.
	allS1 := collectAll(t, ts, ctx, `{"sensor":"s1"}`, doc.FindOptions{Sort: `{"ts":1}`})
	temp0, _ := codec.Get(allS1[0], "temp")
	note0, _ := codec.Get(allS1[0], "note")
	ok0, _ := codec.Get(allS1[0], "ok")
	temp1, _ := codec.Get(allS1[1], "temp")
	if temp0.Kind != core.KindInt32 || temp0.Int32 != 21 || note0.Kind != core.KindString || note0.Str != "hello" || ok0.Kind != core.KindBool || !ok0.Bool || temp1.Kind != core.KindDouble || temp1.Double != 5.5 {
		t.Fatalf("mixed measurement round-trip failed: %+v / %+v / %+v / %+v", temp0, note0, ok0, temp1)
	}

	// Aggregate read path via query pipeline over bucket scan Documents.
	docs, err := ts.Documents(ctx)
	if err != nil || len(docs) != 6 { // 4 inserted + explicit id + array-enabled doc
		t.Fatalf("documents len=%d err=%v", len(docs), err)
	}
	stages, err := query.ParsePipelineStagesJSON(`[{"$match":{"sensor":"s1"}},{"$group":{"_id":"$sensor","total":{"$sum":"$temp"},"n":{"$count":{}}}}]`)
	if err != nil {
		t.Fatal(err)
	}
	out, err := query.ExecutePipeline(ctx, stages, docs, query.PipelineOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("aggregate out=%+v", out)
	}
	totalV, _ := codec.Get(out[0], "total")
	if f, _ := numeric(totalV); math.Abs(f-56.5) > 1e-9 {
		t.Fatalf("aggregate total=%v want 56.5", f)
	}
	nV, _ := codec.Get(out[0], "n")
	if nV.Int32 != 3 {
		t.Fatalf("aggregate n=%+v want 3", nV)
	}

	// Count/Distinct go through the same find path.
	count, err := h.CountDocuments(ctx, mustFilter(t, `{"sensor":"s1"}`))
	if err != nil || count != 3 {
		t.Fatalf("count=%d err=%v", count, err)
	}

	// Reopened catalog handle shares the bucket runtime for the collection.
	col2, err := cat.GetCollection("app", "metrics")
	if err != nil {
		t.Fatal(err)
	}
	h2 := col2.NewHandle(nil, doc.Hooks{})
	count2, err := h2.CountDocuments(ctx, nil)
	if err != nil || count2 != 6 {
		t.Fatalf("second catalog handle count=%d err=%v", count2, err)
	}
	if col2.TimeSeries() != ts {
		t.Fatal("catalog did not reuse time-series runtime")
	}
}

func containsStr(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func numeric(v core.Value) (float64, bool) {
	switch v.Kind {
	case core.KindInt32:
		return float64(v.Int32), true
	case core.KindInt64:
		return float64(v.Int64), true
	case core.KindDouble:
		return v.Double, true
	}
	return 0, false
}

func mustFilter(t *testing.T, raw string) *doc.Filter {
	t.Helper()
	f, err := doc.ParseFilter(raw)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestTimeSeriesIndexRestrictionsRetentionCollMod(t *testing.T) {
	cat, err := doc.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	expire := int64(60)
	opts := doc.DefaultCollectionOptions("ret")
	opts.TimeSeries = &doc.TimeSeriesOptions{
		TimeField: "ts", MetaField: "sensor", Granularity: "seconds",
		BucketSpanSecs: 60, ExpireAfterSeconds: &expire,
	}
	col, err := cat.CreateCollection("app", "ret", opts)
	if err != nil {
		t.Fatal(err)
	}
	ts := col.TimeSeries()

	// Index restriction matrix.
	ttl := int64(600)
	if err := col.ValidateIndex(doc.TimeSeriesIndexSpec{Name: "by_meta", Keys: []string{"sensor"}, PartialFilter: `{"sensor":"s1"}`}); err != nil {
		t.Fatalf("valid meta/sensor index rejected: %v", err)
	}
	if err := col.ValidateIndex(doc.TimeSeriesIndexSpec{Name: "ttl", Keys: []string{"ts"}, ExpireAfterSecs: &ttl}); err != nil {
		t.Fatalf("valid TTL index rejected: %v", err)
	}
	invalid := []doc.TimeSeriesIndexSpec{
		{Name: "u", Keys: []string{"sensor"}, Unique: true},
		{Name: "id", Keys: []string{"_id"}},
		{Name: "wc", Keys: []string{"$**"}},
		{Name: "text", Keys: []string{"note"}, KindLabel: "text"},
		{Name: "vec", Keys: []string{"embedding"}, KindLabel: "vector"},
		{Name: "geo", Keys: []string{"loc"}, KindLabel: "geo"},
		{Name: "compound_ttl", Keys: []string{"ts", "sensor"}, ExpireAfterSecs: &ttl},
		{Name: "wrong_ttl_field", Keys: []string{"sensor"}, ExpireAfterSecs: &ttl},
		{Name: "bad_partial", Keys: []string{"sensor"}, PartialFilter: `{bad`},
		{Name: "empty_keys", Keys: nil},
	}
	for _, spec := range invalid {
		if err := col.ValidateIndex(spec); err == nil {
			t.Errorf("invalid time-series index accepted: %+v", spec)
		} else if !core.IsKind(err, core.KindValidation) {
			t.Errorf("index %s -> wrong kind %v", spec.Name, err)
		}
	}
	// Non-time-series collections impose no such restrictions.
	plain, err := cat.CreateCollection("app", "plain", doc.DefaultCollectionOptions("plain"))
	if err != nil {
		t.Fatal(err)
	}
	if err := plain.ValidateIndex(doc.TimeSeriesIndexSpec{Name: "u", Keys: []string{"_id"}, Unique: true}); err != nil {
		t.Fatalf("plain collection should not restrict: %v", err)
	}

	// Retention drops only expired buckets.
	ctx := context.Background()
	h := col.NewHandle(nil, doc.Hooks{})
	base := int64(60_000) * 28_000_000
	if _, err := h.InsertOne(ctx, tsTestPoint(base+1000, "s1", core.Field{Key: "v", Value: intVal(1)})); err != nil {
		t.Fatal(err)
	}
	if _, err := h.InsertOne(ctx, tsTestPoint(base+120_000, "s1", core.Field{Key: "v", Value: intVal(2)})); err != nil {
		t.Fatal(err)
	}
	// cutoff = now - 60s = base+40_000; old bucket max base+1000 dropped,
	// recent bucket max base+120_000 kept.
	dropped, err := ts.RunRetention(base + 100_000)
	if err != nil || dropped != 1 {
		t.Fatalf("retention dropped=%d err=%v", dropped, err)
	}
	rows := collectAll(t, ts, ctx, `{}`, doc.FindOptions{})
	if len(rows) != 1 || tsOf(t, rows[0]) != base+120_000 {
		t.Fatalf("after retention rows=%+v", rows)
	}

	// CollMod updates expireAfterSeconds.
	updated := col.Options
	updated.TimeSeries = &doc.TimeSeriesOptions{
		TimeField: "ts", MetaField: "sensor", Granularity: "seconds",
		BucketSpanSecs: 60, ExpireAfterSeconds: func() *int64 { v := int64(3600); return &v }(),
	}
	if err := cat.CollMod("app", "ret", &updated); err != nil {
		t.Fatalf("collMod expireAfterSeconds: %v", err)
	}
	// Insert a point that the old 60s expiry would have dropped but the new 1h
	// expiry keeps.
	keepTS := base + 1_000_000
	if _, err := h.InsertOne(ctx, tsTestPoint(keepTS, "s1", core.Field{Key: "v", Value: intVal(3)})); err != nil {
		t.Fatal(err)
	}
	// now = base + 3_900_000: old 60s cutoff would be base+3_840_000 (drops the
	// base+120_000 bucket); new 3600s cutoff is base+300_000, so base+120_000 is
	// dropped but the 1_000_000 point survives.
	dropped2, err := ts.RunRetention(base + 3_900_000)
	if err != nil || dropped2 != 1 {
		t.Fatalf("updated retention dropped=%d err=%v", dropped2, err)
	}
	rows = collectAll(t, ts, ctx, `{}`, doc.FindOptions{})
	if len(rows) != 1 || tsOf(t, rows[0]) != keepTS {
		t.Fatalf("after updated retention rows=%+v want ts=%d", rows, keepTS)
	}
	if job := ts.RetentionJob(nil); job == nil || job.Policy.ExpireAfterSecs != 3600 {
		t.Fatalf("retention job policy not updated: %+v", job)
	}

	// CollMod rejects immutable fields / granularity changes with existing data.
	bad := col.Options
	bad.TimeSeries = &doc.TimeSeriesOptions{TimeField: "ts", MetaField: "other", Granularity: "seconds", BucketSpanSecs: 60}
	if err := cat.CollMod("app", "ret", &bad); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("immutable metaField collMod err=%v", err)
	}
	bad = col.Options
	bad.TimeSeries = &doc.TimeSeriesOptions{TimeField: "ts", MetaField: "sensor", Granularity: "minutes", BucketSpanSecs: 60, ExpireAfterSeconds: &expire}
	if err := cat.CollMod("app", "ret", &bad); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("granularity change with data err=%v", err)
	}
	// Swapping between regular and time-series is rejected.
	bad = col.Options
	bad.TimeSeries = nil
	if err := cat.CollMod("app", "ret", &bad); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("time-series -> regular collMod err=%v", err)
	}
}

func tsOf(t *testing.T, d core.Document) int64 {
	t.Helper()
	v, ok := codec.Get(d, "ts")
	if !ok || v.Kind != core.KindDateTime {
		t.Fatalf("missing ts in %+v", d)
	}
	return v.TimeMs
}
