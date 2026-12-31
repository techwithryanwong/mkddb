package timeseries

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// ContinuousAggregate is an incremental materialized view over a source
// collection/time-series store (great for dashboards: minute/hour rollups
// refreshed as new data arrives).
//
// Supported incrementalizable pipeline shape:
//
//	[{"$match": {...optional MQL filter...}},
//	 {"$group": {"_id": <key expression>, "<out>": {"$sum"|"$avg"|"$min"|"$max"|"$count": ...}}}]
//
// The group key expression may be a field path ("$meta"), a document of key
// values, or include {"$dateTrunc": {"date": "$ts", "unit": "minute"}} for
// fixed-width time buckets (second/minute/hour/day). Only additive/distributive
// accumulators are accepted; non-invertible accumulators ($push/$addToSet/...)
// and other stages are rejected as non-incrementalizable.
//
// Refresh 1 (incremental): subscribe to change events and apply inserts
// incrementally; updates/deletes re-aggregate the affected group(s) from the
// source. Events older than the watermark (after lateness) trigger a late
// window recompute rather than being dropped.
// Refresh 2 (periodic merge): scan a source time range and idempotently replace
// the affected view groups (periodic merge also serves as backfill).
type ContinuousAggregate struct {
	Name              string
	Source            string
	Target            string
	Pipeline          string
	RefreshIntervalMS uint64

	// Buckets is the optional time-series bucket source. Alternatively a
	// SourceScan hook can provide documents for arbitrary collections.
	Buckets *BucketStore
	// BucketMeta restricts a bucket source to one meta series (nil = all).
	BucketMeta *string
	// SourceScan is an injected range document source (time-range inclusive).
	SourceScan func(ctx context.Context, fromMS, toMS int64, visit func(core.Document) error) error
	// SourceTimeField optionally specifies the time field for SourceScan docs
	// (used for event timestamps and query rewrite validation).
	SourceTimeField string
	// LatenessMS is subtracted when AdvanceWatermark computes the watermark.
	LatenessMS int64
	// Sink receives upserted view rows when configured.
	Sink ViewSink
	// Now overrides the wall clock for the periodic scheduler.
	Now func() int64

	mu             sync.Mutex
	init           bool
	spec           *continuousSpec
	groups         map[string]*continuousGroup
	pending        []ChangeEvent
	watermark      int64
	maxSeenMS      int64
	lateRecomputes uint64
	refreshes      uint64
	lastMergeMS    int64
	lastErr        string
}

// ChangeEvent is one source change delivered to a continuous aggregate.
type ChangeEvent struct {
	Op     string // insert | update | delete
	ID     string
	Doc    core.Document
	Before core.Document
	TimeMS int64
}

// ViewSink receives idempotent view upserts (row-level).
type ViewSink interface {
	UpsertView(ctx context.Context, view string, rows []core.Document) error
}

// ViewSinkFunc adapts a function to ViewSink.
type ViewSinkFunc func(ctx context.Context, view string, rows []core.Document) error

func (f ViewSinkFunc) UpsertView(ctx context.Context, view string, rows []core.Document) error {
	if f == nil {
		return nil
	}
	return f(ctx, view, rows)
}

// NewContinuousAggregate validates and constructs a continuous aggregate.
func NewContinuousAggregate(def *ContinuousAggregate) (*ContinuousAggregate, error) {
	if def == nil {
		return nil, core.Newf(core.KindValidation, "nil continuous aggregate")
	}
	c := &ContinuousAggregate{
		Name:              def.Name,
		Source:            def.Source,
		Target:            def.Target,
		Pipeline:          def.Pipeline,
		RefreshIntervalMS: def.RefreshIntervalMS,
		Buckets:           def.Buckets,
		BucketMeta:        def.BucketMeta,
		SourceScan:        def.SourceScan,
		SourceTimeField:   def.SourceTimeField,
		LatenessMS:        def.LatenessMS,
		Sink:              def.Sink,
		Now:               def.Now,
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return c, nil
}

// Validate parses the pipeline and checks it is incrementalizable.
func (c *ContinuousAggregate) Validate() error {
	if c == nil {
		return core.Newf(core.KindValidation, "nil continuous aggregate")
	}
	if strings.TrimSpace(c.Name) == "" {
		return core.Newf(core.KindValidation, "continuous aggregate requires a name")
	}
	if strings.TrimSpace(c.Pipeline) == "" {
		return core.Newf(core.KindValidation, "continuous aggregate requires a pipeline")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	spec, err := parseContinuousPipeline(c.Pipeline)
	if err != nil {
		return err
	}
	c.spec = spec
	return nil
}

// PushChange queues a change event for the next incremental Refresh.
func (c *ContinuousAggregate) PushChange(ev ChangeEvent) error {
	if c == nil {
		return core.Newf(core.KindValidation, "nil continuous aggregate")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.ensureLocked(); err != nil {
		return err
	}
	if ev.TimeMS == 0 && ev.Doc != nil && c.spec.timeField != "" {
		if v, ok := fieldPathValue(ev.Doc, c.spec.timeField); ok && v.Kind == core.KindDateTime {
			ev.TimeMS = v.TimeMs
		}
	}
	if ev.TimeMS > c.maxSeenMS {
		c.maxSeenMS = ev.TimeMS
	}
	c.pending = append(c.pending, ev)
	return nil
}

// AdvanceWatermark advances the watermark to nowMS - LatenessMS. Events with
// timestamps older than the watermark are treated as late and trigger window
// recomputation.
func (c *ContinuousAggregate) AdvanceWatermark(nowMS int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	w := nowMS - c.LatenessMS
	if w > c.watermark {
		c.watermark = w
	}
}

// Watermark returns the current watermark.
func (c *ContinuousAggregate) Watermark() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.watermark
}

// Metrics-like accessors for tests/observability.
func (c *ContinuousAggregate) LateRecomputes() uint64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lateRecomputes
}

func (c *ContinuousAggregate) ensureLocked() error {
	if c.init {
		return nil
	}
	if c.spec == nil {
		spec, err := parseContinuousPipeline(c.Pipeline)
		if err != nil {
			return err
		}
		c.spec = spec
	}
	c.groups = make(map[string]*continuousGroup)
	c.init = true
	return nil
}

// Refresh runs one incremental refresh step, returning how many view groups
// were updated.
func (c *ContinuousAggregate) Refresh() (uint64, error) {
	if c == nil {
		return 0, core.Newf(core.KindValidation, "nil continuous aggregate")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.ensureLocked(); err != nil {
		return 0, err
	}
	c.refreshes++
	if len(c.pending) == 0 {
		return 0, nil
	}
	events := c.pending
	c.pending = nil
	dirty := make(map[string]core.Value)
	sinkKeys := make(map[string]bool)
	var updated uint64
	for _, ev := range events {
		late := c.watermark > 0 && ev.TimeMS > 0 && ev.TimeMS < c.watermark
		op := strings.ToLower(ev.Op)
		switch op {
		case "insert":
			if late {
				c.lateRecomputes++
				if ev.Doc != nil {
					if key, ok, err := c.groupKeyFor(ev.Doc); err != nil {
						return updated, err
					} else if ok {
						dirty[key.canon] = key.value
					}
				}
				continue
			}
			if ev.Doc == nil {
				continue
			}
			key, ok, err := c.groupKeyFor(ev.Doc)
			if err != nil {
				return updated, err
			}
			if !ok {
				continue
			}
			g := c.groups[key.canon]
			if g == nil {
				g = c.newGroup(key.value)
				c.groups[key.canon] = g
			}
			if err := g.addDoc(c.spec, ev.Doc); err != nil {
				return updated, err
			}
			sinkKeys[key.canon] = true
			updated++
		case "update":
			if ev.Before != nil {
				key, ok, err := c.groupKeyFor(ev.Before)
				if err != nil {
					return updated, err
				}
				if ok {
					dirty[key.canon] = key.value
				}
			}
			if ev.Doc != nil {
				if key, ok, err := c.groupKeyFor(ev.Doc); err != nil {
					return updated, err
				} else if ok {
					dirty[key.canon] = key.value
				}
			}
		case "delete":
			if ev.Before != nil {
				if key, ok, err := c.groupKeyFor(ev.Before); err != nil {
					return updated, err
				} else if ok {
					dirty[key.canon] = key.value
				}
			}
		default:
			return updated, core.Newf(core.KindValidation, "unknown change op %q", ev.Op)
		}
	}
	var changedRows []core.Document
	for canon, keyVal := range dirty {
		row, exists, err := c.recomputeGroupLocked(context.Background(), canon, keyVal)
		if err != nil {
			return updated, err
		}
		updated++
		if exists {
			changedRows = append(changedRows, row)
		}
		delete(sinkKeys, canon)
	}
	for canon := range sinkKeys {
		if g := c.groups[canon]; g != nil {
			changedRows = append(changedRows, g.row(c.spec))
		}
	}
	if c.Sink != nil && len(changedRows) > 0 {
		if err := c.Sink.UpsertView(context.Background(), c.Target, changedRows); err != nil {
			return updated, err
		}
	}
	return updated, nil
}

// IngestChange applies one change incrementally (convenience wrapper for a
// change-stream subscription handler).
func (c *ContinuousAggregate) IngestChange(ev ChangeEvent) error {
	if err := c.PushChange(ev); err != nil {
		return err
	}
	_, err := c.Refresh()
	return err
}

// PeriodicMerge scans the source range [fromMS, toMS] and upserts affected
// groups into the view. It is idempotent: repeating the same merge produces
// the same view state.
func (c *ContinuousAggregate) PeriodicMerge(ctx context.Context, fromMS, toMS int64) (uint64, error) {
	if c == nil {
		return 0, core.Newf(core.KindValidation, "nil continuous aggregate")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.ensureLocked(); err != nil {
		return 0, err
	}
	built, err := c.buildGroupsLocked(ctx, fromMS, toMS)
	if err != nil {
		return 0, err
	}
	for canon, g := range built {
		c.groups[canon] = g
	}
	if toMS > c.lastMergeMS {
		c.lastMergeMS = toMS
	}
	rows := c.viewRowsLocked()
	if c.Sink != nil && len(rows) > 0 {
		if err := c.Sink.UpsertView(ctx, c.Target, rows); err != nil {
			return 0, err
		}
	}
	return uint64(len(built)), nil
}

// Backfill rebuilds the view from historical buckets over [fromMS, toMS].
func (c *ContinuousAggregate) Backfill(ctx context.Context, fromMS, toMS int64) (uint64, error) {
	return c.PeriodicMerge(ctx, fromMS, toMS)
}

// FullRefresh clears the view and recomputes every group from the full source.
func (c *ContinuousAggregate) FullRefresh(ctx context.Context) (uint64, error) {
	if c == nil {
		return 0, core.Newf(core.KindValidation, "nil continuous aggregate")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.ensureLocked(); err != nil {
		return 0, err
	}
	built, err := c.buildGroupsLocked(ctx, 0, math.MaxInt64)
	if err != nil {
		return 0, err
	}
	c.groups = built
	rows := c.viewRowsLocked()
	if c.Sink != nil && len(rows) > 0 {
		if err := c.Sink.UpsertView(ctx, c.Target, rows); err != nil {
			return 0, err
		}
	}
	return uint64(len(rows)), nil
}

// ViewRows returns the current materialized view rows in deterministic order.
func (c *ContinuousAggregate) ViewRows() []core.Document {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.viewRowsLocked()
}

func (c *ContinuousAggregate) viewRowsLocked() []core.Document {
	keys := make([]string, 0, len(c.groups))
	for k := range c.groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	rows := make([]core.Document, 0, len(keys))
	for _, k := range keys {
		rows = append(rows, c.groups[k].row(c.spec))
	}
	return rows
}

func (c *ContinuousAggregate) newGroup(key core.Value) *continuousGroup {
	aggs := make([]contAcc, len(c.spec.aggs))
	for i, a := range c.spec.aggs {
		aggs[i] = contAcc{op: a.op}
	}
	return &continuousGroup{key: key.Clone(), aggs: aggs}
}

type groupKeyEval struct {
	canon string
	value core.Value
}

func (c *ContinuousAggregate) groupKeyFor(doc core.Document) (groupKeyEval, bool, error) {
	if c.spec.match != nil {
		ok, err := c.spec.match.match(doc)
		if err != nil || !ok {
			return groupKeyEval{}, false, err
		}
	}
	v, missing, err := evalContExpr(c.spec.key, doc)
	if err != nil {
		return groupKeyEval{}, false, err
	}
	if missing {
		v = core.Value{Kind: core.KindNull}
	}
	canon, err := canonKeyValue(v)
	if err != nil {
		return groupKeyEval{}, false, err
	}
	return groupKeyEval{canon: canon, value: v}, true, nil
}

func (c *ContinuousAggregate) scanSource(ctx context.Context, fromMS, toMS int64, visit func(core.Document) error) error {
	if c.SourceScan != nil {
		return c.SourceScan(ctx, fromMS, toMS, visit)
	}
	if c.Buckets != nil {
		_, err := c.Buckets.VisitDocuments(c.BucketMeta, fromMS, toMS, visit)
		return err
	}
	return core.Newf(core.KindUnsupported, "continuous aggregate %q has no configured source", c.Name)
}

func (c *ContinuousAggregate) buildGroupsLocked(ctx context.Context, fromMS, toMS int64) (map[string]*continuousGroup, error) {
	built := make(map[string]*continuousGroup)
	err := c.scanSource(ctx, fromMS, toMS, func(doc core.Document) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, ok, err := c.groupKeyFor(doc)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		g := built[key.canon]
		if g == nil {
			g = c.newGroup(key.value)
			built[key.canon] = g
		}
		return g.addDoc(c.spec, doc)
	})
	if err != nil {
		return nil, err
	}
	return built, nil
}

func (c *ContinuousAggregate) recomputeGroupLocked(ctx context.Context, canon string, keyVal core.Value) (core.Document, bool, error) {
	var acc *continuousGroup
	err := c.scanSource(ctx, 0, math.MaxInt64, func(doc core.Document) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, ok, err := c.groupKeyFor(doc)
		if err != nil {
			return err
		}
		if !ok || key.canon != canon {
			return nil
		}
		if acc == nil {
			acc = c.newGroup(keyVal)
		}
		return acc.addDoc(c.spec, doc)
	})
	if err != nil {
		return nil, false, err
	}
	if acc == nil {
		delete(c.groups, canon)
		return nil, false, nil
	}
	c.groups[canon] = acc
	return acc.row(c.spec), true, nil
}

// Start runs the periodic refresh loop (incremental Refresh + periodic merge)
// until ctx is cancelled.
func (c *ContinuousAggregate) Start(ctx context.Context, onErr func(error)) <-chan struct{} {
	interval := time.Duration(c.RefreshIntervalMS) * time.Millisecond
	if interval <= 0 {
		interval = time.Second
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if _, err := c.Refresh(); err != nil {
					if onErr != nil {
						onErr(err)
					}
					continue
				}
				c.mu.Lock()
				from := c.lastMergeMS
				c.mu.Unlock()
				var now int64
				if c.Now != nil {
					now = c.Now()
				} else {
					now = time.Now().UnixMilli()
				}
				to := now - c.LatenessMS
				if to > 0 {
					if _, err := c.PeriodicMerge(ctx, from, to); err != nil && onErr != nil {
						onErr(err)
					}
				}
			}
		}
	}()
	return done
}

// --- continuous aggregate pipeline parsing ---

type contExprKind uint8

const (
	contKindField contExprKind = iota
	contKindLiteral
	contKindDateTrunc
	contKindObject
)

type contExpr struct {
	kind    contExprKind
	field   string
	literal core.Value
	unit    string
	granMS  int64
	date    *contExpr
	fields  []contExprField
}

type contExprField struct {
	key  string
	expr contExpr
}

type contAggSpec struct {
	name string
	op   string
	expr *contExpr
}

type continuousSpec struct {
	match         *contFilter
	matchRaw      string
	key           contExpr
	aggs          []contAggSpec
	timeField     string
	granularityMS int64
}

type continuousGroup struct {
	key  core.Value
	aggs []contAcc
}

type contAcc struct {
	op       string
	count    uint64
	numCount uint64
	sum      float64
	min, max float64
	hasMin   bool
	hasMax   bool
}

func (g *continuousGroup) addDoc(spec *continuousSpec, doc core.Document) error {
	for i := range spec.aggs {
		a := &spec.aggs[i]
		aState := &g.aggs[i]
		switch a.op {
		case "$count":
			aState.count++
		case "$sum", "$avg", "$min", "$max":
			v, missing, err := evalContExpr(*a.expr, doc)
			if err != nil {
				return err
			}
			if missing || v.Kind == core.KindNull || !v.IsNumber() {
				continue
			}
			f := numericToFloat(v)
			aState.numCount++
			aState.sum += f
			if a.op == "$min" {
				if !aState.hasMin || f < aState.min {
					aState.min = f
					aState.hasMin = true
				}
			}
			if a.op == "$max" {
				if !aState.hasMax || f > aState.max {
					aState.max = f
					aState.hasMax = true
				}
			}
		}
	}
	return nil
}

func (g *continuousGroup) row(spec *continuousSpec) core.Document {
	doc := core.Document{{Key: "_id", Value: g.key.Clone()}}
	for i, a := range spec.aggs {
		doc = append(doc, core.Field{Key: a.name, Value: g.aggs[i].value()})
	}
	return doc
}

func (a *contAcc) value() core.Value {
	switch a.op {
	case "$sum":
		return core.Value{Kind: core.KindDouble, Double: a.sum}
	case "$avg":
		if a.numCount == 0 {
			return core.Value{Kind: core.KindNull}
		}
		return core.Value{Kind: core.KindDouble, Double: a.sum / float64(a.numCount)}
	case "$min":
		if !a.hasMin {
			return core.Value{Kind: core.KindNull}
		}
		return core.Value{Kind: core.KindDouble, Double: a.min}
	case "$max":
		if !a.hasMax {
			return core.Value{Kind: core.KindNull}
		}
		return core.Value{Kind: core.KindDouble, Double: a.max}
	case "$count":
		return core.Value{Kind: core.KindInt32, Int32: int32(a.count)}
	default:
		return core.Value{Kind: core.KindNull}
	}
}

func numericToFloat(v core.Value) float64 {
	switch v.Kind {
	case core.KindInt32:
		return float64(v.Int32)
	case core.KindInt64:
		return float64(v.Int64)
	case core.KindDouble:
		return v.Double
	case core.KindDecimal128:
		if r, ok := core.NumericRat(v); ok {
			f, _ := r.Float64()
			return f
		}
	}
	return 0
}

func canonKeyValue(v core.Value) (string, error) {
	b, err := codec.EncodeBSON(core.Document{{Key: "k", Value: v}})
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func parseContinuousPipeline(pipeline string) (*continuousSpec, error) {
	doc, err := codec.FromJSON(`{"pipeline":` + pipeline + `}`)
	if err != nil {
		return nil, core.Wrap(core.KindValidation, err, "parse continuous pipeline")
	}
	pv, ok := codec.Get(doc, "pipeline")
	if !ok || pv.Kind != core.KindArray || len(pv.Array) == 0 {
		return nil, core.Newf(core.KindValidation, "continuous pipeline must be a non-empty array")
	}
	if len(pv.Array) > 8 {
		return nil, core.Newf(core.KindValidation, "continuous pipeline has too many stages")
	}
	spec := &continuousSpec{timeField: "ts"}
	seenGroup := false
	for i, sv := range pv.Array {
		if sv.Kind != core.KindDocument || len(sv.Doc) != 1 {
			return nil, core.Newf(core.KindValidation, "continuous pipeline stage %d must be a single-key document", i)
		}
		name := sv.Doc[0].Key
		arg := sv.Doc[0].Value
		switch name {
		case "$match":
			if i != 0 || seenGroup {
				return nil, core.Newf(core.KindValidation, "$match must be the first stage in an incremental pipeline")
			}
			if arg.Kind != core.KindDocument {
				return nil, core.Newf(core.KindValidation, "$match requires a document")
			}
			norm, err := normalizeFilterDoc(arg.Doc)
			if err != nil {
				return nil, err
			}
			f, err := compileContFilter(arg.Doc)
			if err != nil {
				return nil, err
			}
			spec.match = f
			spec.matchRaw = norm
		case "$group":
			if seenGroup {
				return nil, core.Newf(core.KindValidation, "only one $group stage is incrementalizable")
			}
			if arg.Kind != core.KindDocument {
				return nil, core.Newf(core.KindValidation, "$group requires a document")
			}
			seenGroup = true
			if err := parseContGroup(spec, arg.Doc); err != nil {
				return nil, err
			}
		default:
			return nil, core.Newf(core.KindValidation, "stage %s is not incrementalizable", name)
		}
	}
	if !seenGroup {
		return nil, core.Newf(core.KindValidation, "continuous pipeline requires a $group stage")
	}
	return spec, nil
}

func normalizeFilterDoc(doc core.Document) (string, error) {
	clone := doc.Clone()
	// Top-level conditions are commutative; sort keys for stable comparison.
	sort.SliceStable(clone, func(i, j int) bool { return clone[i].Key < clone[j].Key })
	b, err := json.Marshal(clone)
	if err != nil {
		return "", core.Wrap(core.KindValidation, err, "normalize filter")
	}
	return string(b), nil
}

func parseContGroup(spec *continuousSpec, group core.Document) error {
	var keyVal core.Value
	foundID := false
	for _, f := range group {
		if f.Key == "_id" {
			foundID = true
			keyVal = f.Value
		}
	}
	if !foundID {
		return core.Newf(core.KindValidation, "$group requires _id")
	}
	keyExpr, err := parseContExpr(keyVal, spec, 0, true)
	if err != nil {
		return err
	}
	spec.key = keyExpr
	for _, f := range group {
		if f.Key == "_id" {
			continue
		}
		if f.Key == "" {
			return core.Newf(core.KindValidation, "$group output field name must not be empty")
		}
		if f.Value.Kind != core.KindDocument || len(f.Value.Doc) != 1 {
			return core.Newf(core.KindValidation, "$group accumulator %q must be a single-key document", f.Key)
		}
		op := strings.ToLower(f.Value.Doc[0].Key)
		arg := f.Value.Doc[0].Value
		specAgg := contAggSpec{name: f.Key, op: op}
		switch op {
		case "$count":
			if arg.Kind != core.KindDocument || len(arg.Doc) != 0 {
				return core.Newf(core.KindValidation, "$count accumulator takes an empty document")
			}
		case "$sum", "$avg", "$min", "$max":
			expr, err := parseContExpr(arg, spec, 0, false)
			if err != nil {
				return err
			}
			if expr.kind != contKindField && expr.kind != contKindLiteral {
				return core.Newf(core.KindValidation, "%s accumulator requires a field path or numeric literal", op)
			}
			if expr.kind == contKindLiteral && !expr.literal.IsNumber() {
				return core.Newf(core.KindValidation, "%s accumulator literal must be numeric", op)
			}
			specAgg.expr = &expr
		case "$push", "$addtoset", "$first", "$last", "$percentile", "$median", "$stddevpop", "$stddevsamp", "$mergeobjects":
			return core.Newf(core.KindValidation, "accumulator %s is not incrementalizable", f.Value.Doc[0].Key)
		default:
			return core.Newf(core.KindValidation, "unsupported accumulator %q", f.Value.Doc[0].Key)
		}
		spec.aggs = append(spec.aggs, specAgg)
	}
	if len(spec.aggs) == 0 {
		return core.Newf(core.KindValidation, "$group requires at least one accumulator")
	}
	return nil
}

func parseContExpr(v core.Value, spec *continuousSpec, depth int, allowDateTrunc bool) (contExpr, error) {
	if depth > 16 {
		return contExpr{}, core.Newf(core.KindValidation, "continuous expression nesting too deep")
	}
	switch v.Kind {
	case core.KindString:
		if strings.HasPrefix(v.Str, "$$") {
			return contExpr{}, core.Newf(core.KindValidation, "variables are not incrementalizable")
		}
		if strings.HasPrefix(v.Str, "$") {
			path := strings.TrimPrefix(v.Str, "$")
			p, err := codec.ParsePath(path)
			if err != nil || len(p.Segments) == 0 {
				return contExpr{}, core.Newf(core.KindValidation, "invalid field path %q", path)
			}
			return contExpr{kind: contKindField, field: path}, nil
		}
		return contExpr{kind: contKindLiteral, literal: v.Clone()}, nil
	case core.KindDocument:
		if len(v.Doc) == 1 && strings.HasPrefix(v.Doc[0].Key, "$") {
			op := strings.ToLower(v.Doc[0].Key)
			if op == "$datetrunc" {
				if !allowDateTrunc {
					return contExpr{}, core.Newf(core.KindValidation, "$dateTrunc is only supported in the group key")
				}
				arg := v.Doc[0].Value
				if arg.Kind != core.KindDocument {
					return contExpr{}, core.Newf(core.KindValidation, "$dateTrunc requires a document")
				}
				dateV, ok := docFieldValueLocal(arg.Doc, "date")
				unitV, ok2 := docFieldValueLocal(arg.Doc, "unit")
				if !ok || !ok2 || unitV.Kind != core.KindString {
					return contExpr{}, core.Newf(core.KindValidation, "$dateTrunc requires date and unit")
				}
				dateExpr, err := parseContExpr(dateV, spec, depth+1, false)
				if err != nil {
					return contExpr{}, err
				}
				if dateExpr.kind != contKindField {
					return contExpr{}, core.Newf(core.KindValidation, "$dateTrunc date must be a field path")
				}
				gran, err := contUnitMS(unitV.Str)
				if err != nil {
					return contExpr{}, err
				}
				spec.timeField = dateExpr.field
				if spec.granularityMS == 0 || gran < spec.granularityMS {
					spec.granularityMS = gran
				}
				return contExpr{kind: contKindDateTrunc, unit: strings.ToLower(unitV.Str), granMS: gran, date: &dateExpr}, nil
			}
			if op == "$literal" {
				return contExpr{kind: contKindLiteral, literal: v.Doc[0].Value.Clone()}, nil
			}
			return contExpr{}, core.Newf(core.KindValidation, "operator %s is not incrementalizable", v.Doc[0].Key)
		}
		out := contExpr{kind: contKindObject}
		for _, f := range v.Doc {
			if strings.HasPrefix(f.Key, "$") {
				return contExpr{}, core.Newf(core.KindValidation, "invalid object key %q in continuous expression", f.Key)
			}
			ch, err := parseContExpr(f.Value, spec, depth+1, allowDateTrunc)
			if err != nil {
				return contExpr{}, err
			}
			out.fields = append(out.fields, contExprField{key: f.Key, expr: ch})
		}
		return out, nil
	case core.KindArray:
		return contExpr{}, core.Newf(core.KindValidation, "array expressions are not incrementalizable")
	default:
		return contExpr{kind: contKindLiteral, literal: v.Clone()}, nil
	}
}

func contUnitMS(unit string) (int64, error) {
	switch strings.ToLower(unit) {
	case "second":
		return 1000, nil
	case "minute":
		return 60 * 1000, nil
	case "hour":
		return 3600 * 1000, nil
	case "day":
		return 24 * 3600 * 1000, nil
	default:
		return 0, core.Newf(core.KindValidation, "unsupported $dateTrunc unit %q for continuous aggregates", unit)
	}
}

func docFieldValueLocal(doc core.Document, key string) (core.Value, bool) {
	for _, f := range doc {
		if f.Key == key {
			return f.Value, true
		}
	}
	return core.Value{}, false
}

func evalContExpr(expr contExpr, doc core.Document) (core.Value, bool, error) {
	switch expr.kind {
	case contKindField:
		v, ok := fieldPathValue(doc, expr.field)
		if !ok {
			return core.Value{Kind: core.KindNull}, true, nil
		}
		return v, false, nil
	case contKindLiteral:
		return expr.literal.Clone(), false, nil
	case contKindDateTrunc:
		v, missing, err := evalContExpr(*expr.date, doc)
		if err != nil || missing {
			return core.Value{Kind: core.KindNull}, missing, err
		}
		if v.Kind == core.KindNull || v.Kind == core.KindDateTime {
			if v.Kind == core.KindNull {
				return v, false, nil
			}
			return core.Value{Kind: core.KindDateTime, TimeMs: truncateMS(v.TimeMs, expr.granMS)}, false, nil
		}
		return core.Value{}, false, core.Newf(core.KindValidation, "%s requires a date value", "$dateTrunc")
	case contKindObject:
		docOut := make(core.Document, 0, len(expr.fields))
		for _, f := range expr.fields {
			v, _, err := evalContExpr(f.expr, doc)
			if err != nil {
				return core.Value{}, false, err
			}
			docOut = append(docOut, core.Field{Key: f.key, Value: v.Clone()})
		}
		return core.Value{Kind: core.KindDocument, Doc: docOut}, false, nil
	default:
		return core.Value{}, false, core.Newf(core.KindInternal, "invalid continuous expression")
	}
}

func fieldPathValue(doc core.Document, path string) (core.Value, bool) {
	p, err := codec.ParsePath(path)
	if err != nil {
		return core.Value{}, false
	}
	return codec.GetPath(doc, p)
}

func truncateMS(ms, granMS int64) int64 {
	if granMS <= 0 {
		return ms
	}
	q := ms / granMS
	if ms%granMS < 0 {
		q--
	}
	return q * granMS
}

// ContinuousSelector is a query-rewrite selector describing a query against
// the raw source that might be answered from a continuous aggregate or rollup.
type ContinuousSelector struct {
	Source             string
	Field              string
	Agg                string // "$sum" | "$avg" | "$min" | "$max" | "$count"
	FromMS             int64
	ToMS               int64
	GranularitySeconds int64
	Filter             string
}

// ContinuousRewrite is the query-rewrite decision returned to the planner.
type ContinuousRewrite struct {
	ViewName           string
	Target             string
	FromMS             int64
	ToMS               int64
	GranularitySeconds int64
	Covered            bool
	Reason             string
}

func normalizeAggName(a string) string {
	a = strings.ToLower(strings.TrimSpace(a))
	if a == "" {
		return ""
	}
	if !strings.HasPrefix(a, "$") {
		a = "$" + a
	}
	return a
}

// MatchSelector reports whether selector can be answered from the aggregate.
func (c *ContinuousAggregate) MatchSelector(sel ContinuousSelector) (ContinuousRewrite, bool) {
	if c == nil {
		return ContinuousRewrite{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.ensureLocked(); err != nil {
		return ContinuousRewrite{Reason: err.Error()}, false
	}
	spec := c.spec
	if sel.Source != "" && c.Source != "" && sel.Source != c.Source {
		return ContinuousRewrite{Reason: "source mismatch"}, false
	}
	if sel.ToMS < sel.FromMS {
		return ContinuousRewrite{Reason: "invalid time range"}, false
	}
	// Filter must match the view's $match exactly (a narrower/wider query cannot
	// be answered from the view).
	selNorm := ""
	if strings.TrimSpace(sel.Filter) != "" {
		doc, err := codec.FromJSON(sel.Filter)
		if err != nil {
			return ContinuousRewrite{Reason: "invalid selector filter"}, false
		}
		norm, err := normalizeFilterDoc(doc)
		if err != nil {
			return ContinuousRewrite{Reason: err.Error()}, false
		}
		selNorm = norm
	}
	if selNorm != spec.matchRaw {
		return ContinuousRewrite{Reason: "filter mismatch"}, false
	}
	if spec.granularityMS <= 0 {
		return ContinuousRewrite{Reason: "view is not time-bucketed"}, false
	}
	viewGranSec := spec.granularityMS / 1000
	if sel.GranularitySeconds <= 0 || sel.GranularitySeconds%viewGranSec != 0 {
		return ContinuousRewrite{Reason: "granularity mismatch"}, false
	}
	archiveSum := normalizeAggName(sel.Agg)
	if archiveSum != "" {
		matched := false
		for _, a := range spec.aggs {
			if a.op != archiveSum {
				continue
			}
			if sel.Field == "" {
				matched = true
				break
			}
			if a.expr != nil && a.expr.kind == contKindField && a.expr.field == sel.Field {
				matched = true
				break
			}
		}
		if !matched {
			return ContinuousRewrite{Reason: "aggregation or field not materialized"}, false
		}
	} else if sel.Field != "" {
		matched := false
		for _, a := range spec.aggs {
			if a.expr != nil && a.expr.kind == contKindField && a.expr.field == sel.Field {
				matched = true
				break
			}
		}
		if !matched {
			return ContinuousRewrite{Reason: "field not materialized"}, false
		}
	}
	if sel.FromMS%spec.granularityMS != 0 || (sel.ToMS+1)%spec.granularityMS != 0 {
		return ContinuousRewrite{Reason: "time range not aligned to view granularity"}, false
	}
	if c.watermark > 0 && sel.ToMS >= c.watermark {
		return ContinuousRewrite{Reason: "beyond watermark"}, false
	}
	return ContinuousRewrite{
		ViewName: c.Name, Target: c.Target, FromMS: sel.FromMS, ToMS: sel.ToMS,
		GranularitySeconds: viewGranSec, Covered: true, Reason: "continuous aggregate matches",
	}, true
}

// --- rollups over time-series buckets (1m/1h/1d) ---

// DefaultRollupGranularities returns the standard 1m/1h/1d rollup windows in seconds.
func DefaultRollupGranularities() []int64 { return []int64{60, 3600, 86400} }

// RollupDefinition configures downsampling rollups over bucket points.
type RollupDefinition struct {
	Name          string
	Source        string
	Metrics       []string // numeric measurement fields; empty = all gathered from metrics list update
	Granularities []int64  // seconds; empty = DefaultRollupGranularities()
}

// FieldAgg is one field's rollup aggregate within a cell.
type FieldAgg struct {
	Count    uint64
	Sum      float64
	Min      float64
	Max      float64
	HasValue bool
}

// Avg returns the mean value (0 when empty).
func (f FieldAgg) Avg() float64 {
	if f.Count == 0 {
		return 0
	}
	return f.Sum / float64(f.Count)
}

// RollupCell is one materialized rollup window.
type RollupCell struct {
	Granularity   int64
	WindowStartMS int64
	Meta          string
	Fields        map[string]FieldAgg
}

type rollupCellKey struct {
	gran, window int64
	meta         string
}

type rollupCell struct {
	granularity int64
	windowStart int64
	meta        string
	fields      map[string]*FieldAgg
}

type rollupIngest struct {
	gran int64
	meta string
	time int64
	doc  core.Document
}

// RollupManager materializes 1m/1h/1d downsampling rollups from sealed buckets.
// Rollups are built incrementally when buckets seal; late/existing bucket changes
// recompute the affected windows from source buckets; Backfill/FullRecompute
// rebuilds identically from historical buckets.
type RollupManager struct {
	mu             sync.Mutex
	store          *BucketStore
	def            RollupDefinition
	metrics        []string
	metricPaths    []codec.Path
	grans          []int64
	cells          map[rollupCellKey]*rollupCell
	seen           map[*bucket]uint64
	lateRecomputes uint64
}

// NewRollupManager validates and constructs a rollup manager.
func NewRollupManager(store *BucketStore, def RollupDefinition) (*RollupManager, error) {
	if store == nil {
		return nil, core.Newf(core.KindValidation, "rollup manager requires a bucket store")
	}
	if def.Name == "" {
		def.Name = "rollup"
	}
	if len(def.Metrics) == 0 {
		return nil, core.Newf(core.KindValidation, "rollup requires at least one metric field")
	}
	paths := make([]codec.Path, len(def.Metrics))
	for i, m := range def.Metrics {
		p, err := codec.ParsePath(m)
		if err != nil {
			return nil, err
		}
		paths[i] = p
	}
	grans := def.Granularities
	if len(grans) == 0 {
		grans = DefaultRollupGranularities()
	}
	seenG := map[int64]bool{}
	uniq := make([]int64, 0, len(grans))
	for _, g := range grans {
		if g <= 0 {
			return nil, core.Newf(core.KindValidation, "rollup granularity must be positive")
		}
		if !seenG[g] {
			seenG[g] = true
			uniq = append(uniq, g)
		}
	}
	sort.Slice(uniq, func(i, j int) bool { return uniq[i] < uniq[j] })
	def.Granularities = uniq
	return &RollupManager{
		store: store, def: def, metrics: append([]string(nil), def.Metrics...),
		metricPaths: paths, grans: uniq, cells: make(map[rollupCellKey]*rollupCell),
		seen: make(map[*bucket]uint64),
	}, nil
}

// Definition returns the rollup definition.
func (r *RollupManager) Definition() RollupDefinition { return r.def }

// LateRecomputes reports how many late-window recomputations were performed.
func (r *RollupManager) LateRecomputes() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lateRecomputes
}

func decodeBucketEntries(bk *bucket) ([]Point, error) {
	data := bk.data
	if len(bk.data) != bk.rawBytes {
		dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(32<<20))
		if err != nil {
			return nil, err
		}
		plain, err := dec.DecodeAll(bk.data, nil)
		dec.Close()
		if err != nil {
			return nil, core.Wrap(core.KindCorrupt, err, "decode sealed bucket")
		}
		data = plain
	}
	if len(data) != bk.rawBytes {
		return nil, core.Newf(core.KindCorrupt, "sealed bucket length mismatch")
	}
	pts := make([]Point, 0, len(bk.times))
	var start uint32
	for i, ts := range bk.times {
		end := bk.ends[i]
		if end < start || int(end) > len(data) {
			return nil, core.Newf(core.KindCorrupt, "sealed bucket offsets invalid")
		}
		pts = append(pts, Point{TimeMS: ts, Meta: bk.info.Meta, Encoded: bytes.Clone(data[start:end])})
		start = end
	}
	return pts, nil
}

func (r *RollupManager) addPointToCellsLocked(p Point, doc core.Document) {
	for _, gran := range r.grans {
		granMS := gran * 1000
		window := truncateMS(p.TimeMS, granMS)
		key := rollupCellKey{gran: gran, window: window, meta: p.Meta}
		cell := r.cells[key]
		if cell == nil {
			cell = &rollupCell{granularity: gran, windowStart: window, meta: p.Meta, fields: make(map[string]*FieldAgg, len(r.metrics))}
			r.cells[key] = cell
		}
		for i, path := range r.metricPaths {
			v, ok := codec.GetPath(doc, path)
			if !ok || v.Kind == core.KindNull || !v.IsNumber() {
				continue
			}
			f := numericToFloat(v)
			agg := cell.fields[r.metrics[i]]
			if agg == nil {
				agg = &FieldAgg{}
				cell.fields[r.metrics[i]] = agg
			}
			if !agg.HasValue {
				agg.Min, agg.Max, agg.HasValue = f, f, true
			} else {
				if f < agg.Min {
					agg.Min = f
				}
				if f > agg.Max {
					agg.Max = f
				}
			}
			agg.Count++
			agg.Sum += f
		}
	}
}

func (r *RollupManager) ingestPointsLocked(points []Point) error {
	for _, p := range points {
		doc, err := codec.DecodeBSON(p.Encoded)
		if err != nil {
			return err
		}
		r.addPointToCellsLocked(p, doc)
	}
	return nil
}

// RefreshIncremental ingests newly sealed buckets incrementally and
// recomputes windows whose previously-seen bucket grew (late data). It returns
// the number of sealed buckets processed.
func (r *RollupManager) RefreshIncremental() error {
	_, err := r.refreshIncremental()
	return err
}

func (r *RollupManager) refreshIncremental() (int, error) {
	type newBucket struct {
		bk     *bucket
		points []Point
		count  uint64
	}
	var news []newBucket
	type changedWin struct {
		gran, window int64
		meta         string
	}
	var changed []changedWin
	r.mu.Lock()
	seenSnapshot := make(map[*bucket]uint64, len(r.seen))
	for k, v := range r.seen {
		seenSnapshot[k] = v
	}
	r.mu.Unlock()
	r.store.mu.Lock()
	r.store.flushAllLocked()
	for _, s := range r.store.series {
		for _, win := range s.windows {
			for _, bk := range s.buckets[win] {
				if !bk.info.Sealed {
					continue
				}
				count := uint64(bk.info.Count)
				if prev, ok := seenSnapshot[bk]; ok {
					if count != prev {
						for _, g := range r.grans {
							changed = append(changed, changedWin{g, truncateMS(bk.info.MinTimeMS, g*1000), bk.info.Meta})
						}
					}
					continue
				}
				pts, err := decodeBucketEntries(bk)
				if err != nil {
					r.store.mu.Unlock()
					return 0, err
				}
				news = append(news, newBucket{bk: bk, points: pts, count: count})
			}
		}
	}
	r.store.mu.Unlock()
	r.mu.Lock()
	for _, nb := range news {
		if err := r.ingestPointsLocked(nb.points); err != nil {
			r.mu.Unlock()
			return 0, err
		}
		r.seen[nb.bk] = nb.count
	}
	for _, cw := range changed {
		r.lateRecomputes++
		delete(r.cells, rollupCellKey{gran: cw.gran, window: cw.window, meta: cw.meta})
	}
	r.mu.Unlock()
	for _, nb := range news {
		_ = nb
	}
	for _, cw := range changed {
		if err := r.RecomputeWindow(cw.gran, cw.window, cw.meta); err != nil {
			return 0, err
		}
	}
	return len(news), nil
}

// RecomputeWindow rebuilds one rollup window from all source bucket points in
// [windowStart, windowStart+granularity). It is used for late data.
func (r *RollupManager) RecomputeWindow(granularity, windowStartMS int64, meta string) error {
	if granularity <= 0 {
		return core.Newf(core.KindValidation, "rollup granularity must be positive")
	}
	r.lateRecomputes++
	windowEnd := windowStartMS + granularity*1000 - 1
	cell := &rollupCell{granularity: granularity, windowStart: windowStartMS, meta: meta, fields: make(map[string]*FieldAgg, len(r.metrics))}
	metaCopy := meta
	_, err := r.store.VisitDocuments(&metaCopy, windowStartMS, windowEnd, func(doc core.Document) error {
		for i, path := range r.metricPaths {
			v, ok := codec.GetPath(doc, path)
			if !ok || v.Kind == core.KindNull || !v.IsNumber() {
				continue
			}
			f := numericToFloat(v)
			agg := cell.fields[r.metrics[i]]
			if agg == nil {
				agg = &FieldAgg{}
				cell.fields[r.metrics[i]] = agg
			}
			if !agg.HasValue {
				agg.Min, agg.Max, agg.HasValue = f, f, true
			} else {
				if f < agg.Min {
					agg.Min = f
				}
				if f > agg.Max {
					agg.Max = f
				}
			}
			agg.Count++
			agg.Sum += f
		}
		return nil
	})
	if err != nil {
		return err
	}
	r.mu.Lock()
	key := rollupCellKey{gran: granularity, window: windowStartMS, meta: meta}
	if len(cell.fields) == 0 {
		delete(r.cells, key)
	} else {
		r.cells[key] = cell
	}
	r.mu.Unlock()
	return nil
}

// FullRecompute clears all rollup cells and rebuilds them from sealed buckets.
// It is deterministic and equal to incremental building on the same buckets.
func (r *RollupManager) FullRecompute() error {
	r.mu.Lock()
	r.cells = make(map[rollupCellKey]*rollupCell)
	r.seen = make(map[*bucket]uint64)
	r.mu.Unlock()
	return r.RefreshIncremental()
}

// Backfill rebuilds rollups from historical buckets (same as FullRecompute).
func (r *RollupManager) Backfill() error { return r.FullRecompute() }

// Reset clears the rollup state without recomputing.
func (r *RollupManager) Reset() {
	r.mu.Lock()
	r.cells = make(map[rollupCellKey]*rollupCell)
	r.seen = make(map[*bucket]uint64)
	r.mu.Unlock()
}

// Cells returns all cells at a granularity sorted by meta then window.
func (r *RollupManager) Cells(granularity int64) []RollupCell {
	r.mu.Lock()
	defer r.mu.Unlock()
	var keys []rollupCellKey
	for k := range r.cells {
		if k.gran == granularity {
			keys = append(keys, k)
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].meta != keys[j].meta {
			return keys[i].meta < keys[j].meta
		}
		return keys[i].window < keys[j].window
	})
	out := make([]RollupCell, 0, len(keys))
	for _, k := range keys {
		c := r.cells[k]
		fc := make(map[string]FieldAgg, len(c.fields))
		for name, f := range c.fields {
			fc[name] = *f
		}
		out = append(out, RollupCell{Granularity: c.granularity, WindowStartMS: c.windowStart, Meta: c.meta, Fields: fc})
	}
	return out
}

// Cell returns one cell snapshot.
func (r *RollupManager) Cell(granularity, windowStartMS int64, meta string) (RollupCell, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c := r.cells[rollupCellKey{gran: granularity, window: windowStartMS, meta: meta}]
	if c == nil {
		return RollupCell{}, false
	}
	fc := make(map[string]FieldAgg, len(c.fields))
	for name, f := range c.fields {
		fc[name] = *f
	}
	return RollupCell{Granularity: c.granularity, WindowStartMS: c.windowStart, Meta: c.meta, Fields: fc}, true
}

// RollupSelector describes a query that might be answered from a rollup.
type RollupSelector struct {
	Source             string
	Metric             string
	FromMS             int64
	ToMS               int64
	GranularitySeconds int64
}

// RollupRewrite is the selected rollup rewrite.
type RollupRewrite struct {
	Name               string
	GranularitySeconds int64
	FromMS             int64
	ToMS               int64
	StepMS             int64
	Metric             string
}

// MatchSelector matches a query selector against the rollup definition and
// returns the rollup rewrite plan consumed by the query planner (M10-09).
func (r *RollupManager) MatchSelector(sel RollupSelector) (RollupRewrite, bool) {
	if r == nil || sel.ToMS < sel.FromMS {
		return RollupRewrite{}, false
	}
	if sel.Source != "" && r.def.Source != "" && sel.Source != r.def.Source {
		return RollupRewrite{}, false
	}
	if sel.Metric != "" {
		ok := false
		for _, m := range r.metrics {
			if m == sel.Metric {
				ok = true
				break
			}
		}
		if !ok {
			return RollupRewrite{}, false
		}
	}
	if sel.GranularitySeconds <= 0 {
		return RollupRewrite{}, false
	}
	var chosen int64
	for _, g := range r.grans {
		if sel.GranularitySeconds%g == 0 && g > chosen {
			chosen = g
		}
	}
	if chosen <= 0 {
		return RollupRewrite{}, false
	}
	step := chosen * 1000
	if sel.FromMS%step != 0 || (sel.ToMS+1)%step != 0 {
		return RollupRewrite{}, false
	}
	metric := sel.Metric
	if metric == "" && len(r.metrics) > 0 {
		metric = r.metrics[0]
	}
	return RollupRewrite{Name: r.def.Name, GranularitySeconds: chosen, FromMS: sel.FromMS, ToMS: sel.ToMS, StepMS: step, Metric: metric}, true
}

// --- self-contained MQL filter subset for incremental $match stages ---
// (timeseries cannot import internal/doc because doc imports timeseries for
// time-series collection integration.)

type contFilter struct {
	doc core.Document
}

func compileContFilter(doc core.Document) (*contFilter, error) {
	if err := validateContFilterDoc(doc, 0); err != nil {
		return nil, err
	}
	return &contFilter{doc: doc.Clone()}, nil
}

func validateContFilterDoc(doc core.Document, depth int) error {
	if depth > 20 {
		return core.Newf(core.KindValidation, "filter nesting too deep")
	}
	for _, f := range doc {
		switch f.Key {
		case "$and", "$or", "$nor":
			if f.Value.Kind != core.KindArray || len(f.Value.Array) == 0 {
				return core.Newf(core.KindValidation, "%s requires a non-empty array", f.Key)
			}
			for _, el := range f.Value.Array {
				if el.Kind != core.KindDocument {
					return core.Newf(core.KindValidation, "%s elements must be documents", f.Key)
				}
				if err := validateContFilterDoc(el.Doc, depth+1); err != nil {
					return err
				}
			}
		default:
			if strings.HasPrefix(f.Key, "$") {
				return core.Newf(core.KindValidation, "unsupported top-level operator %s in continuous $match", f.Key)
			}
			if _, err := codec.ParsePath(f.Key); err != nil {
				return err
			}
			if f.Value.Kind == core.KindDocument && len(f.Value.Doc) > 0 {
				for _, op := range f.Value.Doc {
					switch strings.ToLower(op.Key) {
					case "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin", "$exists":
						if op.Key == "$in" || op.Key == "$nin" {
							if op.Value.Kind != core.KindArray {
								return core.Newf(core.KindValidation, "%s requires an array", op.Key)
							}
						}
					default:
						if strings.HasPrefix(op.Key, "$") {
							return core.Newf(core.KindValidation, "unsupported operator %s in continuous $match", op.Key)
						}
						// not an operator document; literal equality to this document
						goto okdoc
					}
				}
			}
		okdoc:
		}
	}
	return nil
}

func (f *contFilter) match(doc core.Document) (bool, error) {
	return matchContFilterDoc(f.doc, doc)
}

func matchContFilterDoc(filter, doc core.Document) (bool, error) {
	for _, f := range filter {
		switch f.Key {
		case "$and":
			for _, el := range f.Value.Array {
				ok, err := matchContFilterDoc(el.Doc, doc)
				if err != nil || !ok {
					return false, err
				}
			}
		case "$or":
			any := false
			for _, el := range f.Value.Array {
				ok, err := matchContFilterDoc(el.Doc, doc)
				if err != nil {
					return false, err
				}
				if ok {
					any = true
					break
				}
			}
			if !any {
				return false, nil
			}
		case "$nor":
			for _, el := range f.Value.Array {
				ok, err := matchContFilterDoc(el.Doc, doc)
				if err != nil {
					return false, err
				}
				if ok {
					return false, nil
				}
			}
		default:
			ok, err := matchContField(f.Key, f.Value, doc)
			if err != nil || !ok {
				return false, err
			}
		}
	}
	return true, nil
}

func matchContField(path string, cond core.Value, doc core.Document) (bool, error) {
	p, err := codec.ParsePath(path)
	if err != nil {
		return false, err
	}
	vals := codec.GetPathAll(doc, p)
	present := len(vals) > 0
	eq := func(target core.Value) bool {
		if !present {
			return target.Kind == core.KindNull
		}
		for _, v := range vals {
			if core.EqualBSON(v, target) {
				return true
			}
			if v.Kind == core.KindArray {
				for _, el := range v.Array {
					if core.EqualBSON(el, target) {
						return true
					}
				}
			}
		}
		return false
	}
	cmp := func(target core.Value, fn func(int) bool) bool {
		for _, v := range vals {
			if v.Kind == core.KindArray {
				for _, el := range v.Array {
					if core.CompareBSON(el, target) == 0 || fn(core.CompareBSON(el, target)) {
						return true
					}
				}
			} else if fn(core.CompareBSON(v, target)) {
				return true
			}
		}
		return false
	}
	if cond.Kind == core.KindDocument && len(cond.Doc) > 0 {
		allOps := true
		for _, op := range cond.Doc {
			if !strings.HasPrefix(op.Key, "$") {
				allOps = false
				break
			}
		}
		if allOps {
			for _, op := range cond.Doc {
				switch strings.ToLower(op.Key) {
				case "$eq":
					if !eq(op.Value) {
						return false, nil
					}
				case "$ne":
					if eq(op.Value) {
						return false, nil
					}
				case "$gt":
					if !cmp(op.Value, func(c int) bool { return c > 0 }) {
						return false, nil
					}
				case "$gte":
					if !cmp(op.Value, func(c int) bool { return c >= 0 }) {
						return false, nil
					}
				case "$lt":
					if !cmp(op.Value, func(c int) bool { return c < 0 }) {
						return false, nil
					}
				case "$lte":
					if !cmp(op.Value, func(c int) bool { return c <= 0 }) {
						return false, nil
					}
				case "$in":
					found := false
					for _, target := range op.Value.Array {
						if eq(target) {
							found = true
							break
						}
					}
					if !found {
						return false, nil
					}
				case "$nin":
					for _, target := range op.Value.Array {
						if eq(target) {
							return false, nil
						}
					}
				case "$exists":
					want := truthyCont(op.Value)
					if present != want {
						return false, nil
					}
				default:
					return false, core.Newf(core.KindValidation, "unsupported operator %s", op.Key)
				}
			}
			return true, nil
		}
	}
	return eq(cond), nil
}

func truthyCont(v core.Value) bool {
	switch v.Kind {
	case core.KindBool:
		return v.Bool
	case core.KindNull:
		return false
	case core.KindInt32:
		return v.Int32 != 0
	case core.KindInt64:
		return v.Int64 != 0
	case core.KindDouble:
		return v.Double != 0
	default:
		return true
	}
}
