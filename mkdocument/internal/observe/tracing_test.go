package observe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

func TestTracingFakeExporterSpansAndAttributes(t *testing.T) {
	tr, exp, err := NewTestTracer("mkdocument-test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tr.Shutdown(context.Background()) }()

	ctx, span := tr.StartQuery(context.Background(), "orders", "abc123",
		attribute.Int64(AttrRowsExamined, 42),
		attribute.String(AttrIndexUsed, "_id_"))
	_, storage := tr.StartStorage(ctx, "get", "orders", attribute.Int64("mkdocument.bytes", 128))
	SetSpanError(storage, errors.New("boom"))
	storage.End()
	span.SetAttributes(attribute.Int64(AttrRowsReturned, 3))
	span.SetStatus(codes.Ok, "")
	span.End()

	queries := exp.Find("mkdocument.query")
	if len(queries) != 1 {
		t.Fatalf("query spans = %d want 1", len(queries))
	}
	q := queries[0]
	if q.Attributes[AttrCollection] != "orders" || q.Attributes[AttrShapeHash] != "abc123" {
		t.Fatalf("query attrs = %+v", q.Attributes)
	}
	if q.Attributes[AttrRowsExamined] != int64(42) || q.Attributes[AttrRowsReturned] != int64(3) {
		t.Fatalf("row attrs = %+v", q.Attributes)
	}
	if q.Attributes[AttrIndexUsed] != "_id_" {
		t.Fatalf("index attr = %v", q.Attributes[AttrIndexUsed])
	}
	if q.TraceID == "" || q.SpanID == "" || q.StatusCode != codes.Ok {
		t.Fatalf("query span ids/status = %+v", q)
	}
	if q.Start.IsZero() || q.End.IsZero() {
		t.Fatalf("span times missing: %+v", q)
	}
	stores := exp.Find("mkdocument.storage.get")
	if len(stores) != 1 {
		t.Fatalf("storage spans = %d want 1", len(stores))
	}
	s := stores[0]
	if s.TraceID != q.TraceID || s.ParentSpanID != q.SpanID {
		t.Fatalf("child linkage wrong: parent=%s child trace=%s parentSpan=%s span=%s", q.TraceID, s.TraceID, q.SpanID, s.ParentSpanID)
	}
	if s.StatusCode != codes.Error || s.StatusMessage == "" || s.Attributes[AttrError] == "" {
		t.Fatalf("error span = %+v", s)
	}
	if s.Attributes["mkdocument.bytes"] != int64(128) {
		t.Fatalf("bytes attr = %v", s.Attributes["mkdocument.bytes"])
	}

	// RPC span.
	_, rpc := tr.StartRPC(context.Background(), "append_entries", "node2")
	rpc.End()
	if got := exp.Find("mkdocument.rpc.append_entries"); len(got) != 1 || got[0].Kind.String() == "" || got[0].Attributes[AttrRaftPeer] != "node2" {
		t.Fatalf("rpc span = %+v", got)
	}
}

func TestTraceCommentPropagation(t *testing.T) {
	tr, exp, err := NewTestTracer("mkdocument-test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tr.Shutdown(context.Background()) }()

	ctx, parent := tr.StartQuery(context.Background(), "orders", "h")
	parentCtx := ctx
	comment := InjectTraceComment(parentCtx, "client comment")
	if !strings.Contains(comment, "traceparent=") {
		t.Fatalf("comment missing traceparent: %q", comment)
	}
	// Idempotent when a traceparent is already present.
	if second := InjectTraceComment(parentCtx, comment); second != comment {
		t.Fatalf("comment injected twice: %q", second)
	}
	extracted := ExtractTraceContext(context.Background(), comment)
	if TraceID(extracted) != TraceID(parentCtx) {
		t.Fatalf("extracted trace id %q != %q", TraceID(extracted), TraceID(parentCtx))
	}
	if parentContextSpan := exp.Spans(); len(parentContextSpan) != 0 {
		t.Fatalf("span ended before End: %+v", parentContextSpan)
	}
	_, child := tr.StartStorage(extracted, "scan", "orders")
	child.End()
	parent.End()

	spans := exp.Find("mkdocument.storage.scan")
	if len(spans) != 1 {
		t.Fatalf("child spans = %d", len(spans))
	}
	if spans[0].TraceID != TraceID(parentCtx) {
		t.Fatalf("child trace id %q want %q", spans[0].TraceID, TraceID(parentCtx))
	}
	if spans[0].ParentSpanID != SpanID(parentCtx) {
		t.Fatalf("child parent span %q want %q (remote parent)", spans[0].ParentSpanID, SpanID(parentCtx))
	}

	// JSON form and plain token form parse identically.
	tp := TraceParent(parentCtx)
	if tp == "" {
		t.Fatal("empty traceparent")
	}
	jsonComment := `{"traceparent":"` + tp + `"}`
	if got := TraceID(ExtractTraceContext(context.Background(), jsonComment)); got != TraceID(parentCtx) {
		t.Fatalf("json trace id = %q", got)
	}
	if got := TraceID(ExtractTraceContext(context.Background(), "prefix "+tp+" suffix")); got != TraceID(parentCtx) {
		t.Fatalf("bare traceparent trace id = %q", got)
	}
	// Invalid comment leaves context unchanged.
	empty := ExtractTraceContext(context.Background(), "no trace here")
	if TraceID(empty) != "" {
		t.Fatalf("invalid comment produced trace id %q", TraceID(empty))
	}
	if InjectTraceComment(context.Background(), "x") != "x" {
		t.Fatal("empty context should leave comment untouched")
	}
}

func TestStructuredJSONLoggerIncludesTraceIDs(t *testing.T) {
	tr, _, err := NewTestTracer("mkdocument-test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tr.Shutdown(context.Background()) }()

	var buf bytes.Buffer
	logger := NewJSONLogger(LogConfig{ServiceName: "mkdocument-test", Writer: &buf})
	ctx, span := tr.StartQuery(context.Background(), "orders", "")
	logger.Info(ctx, "slow query", "duration_ms", 123)
	span.End()

	line := strings.TrimSpace(buf.String())
	var rec map[string]any
	if err := json.Unmarshal([]byte(line), &rec); err != nil {
		t.Fatalf("log line is not JSON: %v (%q)", err, line)
	}
	if rec["msg"] != "slow query" || rec["service"] != "mkdocument-test" {
		t.Fatalf("log fields = %+v", rec)
	}
	if rec["trace_id"] != TraceID(ctx) || rec["span_id"] != SpanID(ctx) {
		t.Fatalf("trace ids missing/wrong: %+v want %s/%s", rec, TraceID(ctx), SpanID(ctx))
	}
	if rec["duration_ms"] != float64(123) {
		t.Fatalf("duration = %v", rec["duration_ms"])
	}
}

func TestTraceContextIdentifiers(t *testing.T) {
	tr, _, err := NewTestTracer("mkdocument-test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tr.Shutdown(context.Background()) }()
	ctx, span := tr.StartQuery(context.Background(), "c", "")
	tc, ok := TraceContextFromContext(ctx)
	if !ok {
		t.Fatal("no trace context")
	}
	if len(TraceID(ctx)) != 32 || len(SpanID(ctx)) != 16 {
		t.Fatalf("trace/span id lengths: %q %q", TraceID(ctx), SpanID(ctx))
	}
	if TraceID(ctx) != TraceParent(ctx)[3:35] {
		t.Fatalf("traceparent %q mismatch trace id %q", TraceParent(ctx), TraceID(ctx))
	}
	var zero TraceContext
	if tc == zero {
		t.Fatal("TraceContextFromContext returned zero ids")
	}
	span.End()
}
