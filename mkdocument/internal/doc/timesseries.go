package doc

import (
	"context"
	"math"
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/timeseries"
)

// TimeSeriesCollection is the document-layer runtime for a time-series
// collection. It routes point inserts into time-bucketed columnar buckets
// (grouped by meta field + time window) and serves find/aggregate reads from
// the bucket scan interface.
type TimeSeriesCollection struct {
	mu       sync.Mutex
	opts     CollectionOptions
	store    *timeseries.BucketStore
	timePath codec.Path
	metaPath codec.Path
	hasMeta  bool
	seenIDs  map[string]struct{}
}

func bucketConfigFor(opts CollectionOptions) timeseries.TimeSeriesConfig {
	ts := opts.TimeSeries
	cfg := timeseries.TimeSeriesConfig{
		TimeField:   ts.TimeField,
		MetaField:   ts.MetaField,
		Granularity: ts.Granularity,
	}
	if ts.BucketSpanSecs > 0 {
		cfg.BucketSpanSecs = ts.BucketSpanSecs
	}
	return cfg
}

func newTimeSeriesCollection(opts CollectionOptions) (*TimeSeriesCollection, error) {
	if opts.TimeSeries == nil {
		return nil, core.Newf(core.KindValidation, "time-series collection requires TimeSeries options")
	}
	if err := opts.TimeSeries.Validate(); err != nil {
		return nil, err
	}
	store, err := timeseries.NewBucketStore(bucketConfigFor(opts))
	if err != nil {
		return nil, err
	}
	timePath, err := codec.ParsePath(opts.TimeSeries.TimeField)
	if err != nil {
		return nil, err
	}
	var metaPath codec.Path
	hasMeta := opts.TimeSeries.MetaField != ""
	if hasMeta {
		metaPath, err = codec.ParsePath(opts.TimeSeries.MetaField)
		if err != nil {
			return nil, err
		}
	}
	tsCopy := *opts.TimeSeries
	optsCopy := opts
	optsCopy.TimeSeries = &tsCopy
	return &TimeSeriesCollection{
		opts: optsCopy, store: store, timePath: timePath, metaPath: metaPath, hasMeta: hasMeta,
		seenIDs: make(map[string]struct{}),
	}, nil
}

// Configure updates the time-series options (collMod). timeField/metaField are
// immutable; granularity/bucket span changes are rejected once data exists;
// retention (expireAfterSeconds) may always be changed.
func (t *TimeSeriesCollection) Configure(opts CollectionOptions) error {
	if t == nil {
		return core.Newf(core.KindValidation, "nil time-series collection")
	}
	if opts.TimeSeries == nil {
		return core.Newf(core.KindValidation, "time-series options required")
	}
	if err := opts.TimeSeries.Validate(); err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	oldTS := t.opts.TimeSeries
	if oldTS.TimeField != opts.TimeSeries.TimeField || oldTS.MetaField != opts.TimeSeries.MetaField {
		return core.Newf(core.KindValidation, "time-series timeField/metaField are immutable")
	}
	newCfg := bucketConfigFor(opts)
	oldCfg := bucketConfigFor(t.opts)
	if newCfg.Granularity != oldCfg.Granularity || newCfg.BucketSpanSecs != oldCfg.BucketSpanSecs {
		if len(t.store.BucketMetadata()) > 0 {
			return core.Newf(core.KindValidation, "cannot change time-series granularity with existing data")
		}
		newStore, err := timeseries.NewBucketStore(newCfg)
		if err != nil {
			return err
		}
		t.store = newStore
	}
	tsCopy := *opts.TimeSeries
	optsCopy := opts
	optsCopy.TimeSeries = &tsCopy
	t.opts = optsCopy
	return nil
}

// BucketStore exposes the underlying bucket store (bucket scan/source
// interface for aggregation and retention).
func (t *TimeSeriesCollection) BucketStore() *timeseries.BucketStore {
	if t == nil {
		return nil
	}
	return t.store
}

// Options returns the current collection options (with cloned time-series options).
func (t *TimeSeriesCollection) Options() CollectionOptions {
	if t == nil {
		return CollectionOptions{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	out := t.opts
	if out.TimeSeries != nil {
		ts := *out.TimeSeries
		out.TimeSeries = &ts
	}
	return out
}

// BucketMetadata returns time-series bucket metadata (meta grouping, min/max
// time, counts, sealed state).
func (t *TimeSeriesCollection) BucketMetadata() []timeseries.BucketInfo {
	if t == nil {
		return nil
	}
	return t.store.BucketMetadata()
}

func timeSeriesIDKey(id core.Value) string {
	raw, _ := codec.EncodeBSON(core.Document{{Key: "_id", Value: id}})
	return string(raw)
}

func (t *TimeSeriesCollection) insert(ctx context.Context, d core.Document) (core.Value, error) {
	if err := contextError(ctx); err != nil {
		return core.Value{}, err
	}
	if t == nil {
		return core.Value{}, core.Newf(core.KindValidation, "nil time-series collection")
	}
	d = d.Clone()
	if d == nil {
		d = core.Document{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	tv, ok := codec.GetPath(d, t.timePath)
	timeField := t.opts.TimeSeries.TimeField
	if !ok {
		return core.Value{}, core.Newf(core.KindValidation, "time-series document is missing time field %q", timeField)
	}
	if tv.Kind != core.KindDateTime {
		return core.Value{}, core.Newf(core.KindValidation, "time-series time field %q must be a date, got %s", timeField, tv.TypeName())
	}
	if t.hasMeta {
		// Validate the meta path parses and, if present, has a storable scalar
		// or document value (arrays are rejected as bucket grouping keys).
		if mv, present := codec.GetPath(d, t.metaPath); present && mv.Kind == core.KindArray {
			return core.Value{}, core.Newf(core.KindValidation, "time-series meta field %q must not be an array", t.opts.TimeSeries.MetaField)
		}
	}
	id, ok := codec.Get(d, "_id")
	if !ok {
		id = core.Value{Kind: core.KindObjectIDValue, OID: core.NewObjectID()}
		d = append(d, core.Field{Key: "_id", Value: id})
	} else if id.Kind == core.KindArray || id.Kind == core.KindRegex {
		return core.Value{}, core.Newf(core.KindValidation, "invalid time-series _id value")
	}
	key := timeSeriesIDKey(id)
	if _, dup := t.seenIDs[key]; dup {
		return core.Value{}, core.Newf(core.KindDuplicateKey, "duplicate _id %v in time-series collection", id)
	}
	if err := t.store.AppendDocument(d); err != nil {
		return core.Value{}, err
	}
	t.seenIDs[key] = struct{}{}
	return id, nil
}

// InsertDocument inserts one time-series point (exported helper for callers
// without a CollectionHandle).
func (t *TimeSeriesCollection) InsertDocument(ctx context.Context, d core.Document) (core.Value, error) {
	return t.insert(ctx, d)
}

func (t *TimeSeriesCollection) scanAll(ctx context.Context, visit func(core.Document) error) error {
	if t == nil {
		return core.Newf(core.KindValidation, "nil time-series collection")
	}
	if err := contextError(ctx); err != nil {
		return err
	}
	metas := t.store.BucketMetadata()
	if len(metas) == 0 {
		return nil
	}
	minT, maxT := metas[0].MinTimeMS, metas[0].MaxTimeMS
	for _, m := range metas[1:] {
		if m.MinTimeMS < minT {
			minT = m.MinTimeMS
		}
		if m.MaxTimeMS > maxT {
			maxT = m.MaxTimeMS
		}
	}
	_, err := t.store.VisitDocuments(nil, minT, maxT, func(d core.Document) error {
		if err := contextError(ctx); err != nil {
			return err
		}
		return visit(d)
	})
	return err
}

// Scan streams all documents in the time-series collection (bucket scan/source
// interface for aggregation).
func (t *TimeSeriesCollection) Scan(ctx context.Context, visit func(core.Document) error) error {
	if visit == nil {
		return core.Newf(core.KindValidation, "nil time-series visitor")
	}
	return t.scanAll(ctx, visit)
}

// Documents materializes all documents for aggregate source consumers.
func (t *TimeSeriesCollection) Documents(ctx context.Context) ([]core.Document, error) {
	var out []core.Document
	err := t.scanAll(ctx, func(d core.Document) error {
		out = append(out, d.Clone())
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

type timeSeriesCursor struct {
	docs       []core.Document
	projection *Projection
	idx        int
	closed     bool
}

func (c *timeSeriesCursor) Next(ctx context.Context) (core.Document, bool, error) {
	if c.closed {
		return nil, false, nil
	}
	if err := contextError(ctx); err != nil {
		return nil, false, err
	}
	if c.idx >= len(c.docs) {
		return nil, false, nil
	}
	d := c.docs[c.idx].Clone()
	c.idx++
	if c.projection != nil {
		nd, err := c.projection.Apply(d)
		if err != nil {
			return nil, false, err
		}
		d = nd
	}
	return d, true, nil
}

func (c *timeSeriesCursor) Close() error {
	c.closed = true
	c.docs = nil
	return nil
}

// Find executes a find against the bucket scan path with filtering, sorting,
// projection, skip/limit and cancellation.
func (t *TimeSeriesCollection) Find(ctx context.Context, filter *Filter, opts FindOptions) (Cursor, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if t == nil {
		return nil, core.Newf(core.KindValidation, "nil time-series collection")
	}
	var projection *Projection
	if opts.Projection != "" {
		p, err := ParseProjection(opts.Projection)
		if err != nil {
			return nil, err
		}
		projection = p
	}
	sortSpec, err := ParseSort(opts.Sort)
	if err != nil {
		return nil, err
	}
	var matched []core.Document
	err = t.scanAll(ctx, func(d core.Document) error {
		if filter != nil {
			ok, err := filter.Match(d)
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
		}
		matched = append(matched, d)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if !sortSpec.IsEmpty() {
		if err := sortSpec.SortDocs(matched); err != nil {
			return nil, err
		}
	}
	docs := matched
	if opts.Skip > 0 {
		if opts.Skip >= uint64(len(docs)) {
			docs = nil
		} else {
			docs = docs[opts.Skip:]
		}
	}
	if opts.Limit > 0 && uint64(len(docs)) > opts.Limit {
		docs = docs[:opts.Limit]
	}
	if opts.SingleBatch && opts.BatchSize > 0 && uint64(len(docs)) > uint64(opts.BatchSize) {
		docs = docs[:opts.BatchSize]
	}
	return &timeSeriesCursor{docs: docs, projection: projection}, nil
}

// Count returns the number of documents matching filter.
func (t *TimeSeriesCollection) Count(ctx context.Context, filter *Filter) (uint64, error) {
	cur, err := t.Find(ctx, filter, FindOptions{})
	if err != nil {
		return 0, err
	}
	defer cur.Close()
	var n uint64
	for {
		_, ok, err := cur.Next(ctx)
		if err != nil || !ok {
			return n, err
		}
		n++
	}
}

// TimeSeriesIndexSpec is the index metadata validated against time-series
// collection restrictions (the doc package cannot import internal/index at
// runtime because index depends on doc for partial filter evaluation).
type TimeSeriesIndexSpec struct {
	Name            string
	Keys            []string // dotted key paths in key order
	Unique          bool
	Sparse          bool
	Hidden          bool
	KindLabel       string // e.g. "text", "vector", "geo"
	PartialFilter   string
	ExpireAfterSecs *int64
}

// ValidateTimeSeriesIndex enforces Mongo time-series collection index
// restrictions: no unique indexes, no _id or wildcard/text/vector keys,
// TTL indexes must be single-field on the time field, and partial filters must
// be valid.
func ValidateTimeSeriesIndex(opts CollectionOptions, spec TimeSeriesIndexSpec) error {
	if opts.TimeSeries == nil {
		return nil
	}
	if spec.Unique {
		return core.Newf(core.KindValidation, "unique indexes are not supported on time-series collections")
	}
	if len(spec.Keys) == 0 {
		return core.Newf(core.KindValidation, "index requires at least one key")
	}
	switch strings.ToLower(spec.KindLabel) {
	case "text", "vector", "geo", "wildcard":
		return core.Newf(core.KindValidation, "%s indexes are not supported on time-series collections", spec.KindLabel)
	}
	for _, key := range spec.Keys {
		if key == "" {
			return core.Newf(core.KindValidation, "index key path must not be empty")
		}
		if key == "_id" {
			return core.Newf(core.KindValidation, "time-series collections do not support _id indexes")
		}
		if strings.Contains(key, "$**") {
			return core.Newf(core.KindValidation, "wildcard indexes are not supported on time-series collections")
		}
		p, err := codec.ParsePath(key)
		if err != nil || p.Wildcard || len(p.Segments) == 0 {
			return core.Newf(core.KindValidation, "invalid index key path %q", key)
		}
	}
	if spec.ExpireAfterSecs != nil {
		if *spec.ExpireAfterSecs < 0 {
			return core.Newf(core.KindValidation, "TTL expireAfterSeconds must be non-negative")
		}
		if len(spec.Keys) != 1 {
			return core.Newf(core.KindValidation, "time-series TTL index must be a single-field index")
		}
		if spec.Keys[0] != opts.TimeSeries.TimeField {
			return core.Newf(core.KindValidation, "time-series TTL index must be on time field %q", opts.TimeSeries.TimeField)
		}
	}
	if strings.TrimSpace(spec.PartialFilter) != "" {
		if _, err := ParseFilter(spec.PartialFilter); err != nil {
			return err
		}
	}
	return nil
}

// ValidateIndex validates an index spec for this time-series collection.
func (c *Collection) ValidateIndex(spec TimeSeriesIndexSpec) error {
	if c == nil || c.Options.TimeSeries == nil {
		return nil
	}
	return ValidateTimeSeriesIndex(c.Options, spec)
}

// RetentionJob builds a retention job for this time-series collection using
// the configured expireAfterSeconds (nil/zero returns a no-op job with policy 0).
func (t *TimeSeriesCollection) RetentionJob(now func() int64) *timeseries.RetentionJob {
	opts := t.Options()
	var expire uint64
	if opts.TimeSeries != nil && opts.TimeSeries.ExpireAfterSeconds != nil && *opts.TimeSeries.ExpireAfterSeconds > 0 {
		expire = uint64(*opts.TimeSeries.ExpireAfterSeconds)
	}
	return &timeseries.RetentionJob{
		Policy: timeseries.RetentionPolicy{ExpireAfterSecs: expire},
		Store:  t.store,
		Now:    now,
	}
}

// RunRetention runs one retention pass at nowMS, dropping whole expired buckets.
func (t *TimeSeriesCollection) RunRetention(nowMS int64) (uint64, error) {
	opts := t.Options()
	if opts.TimeSeries == nil || opts.TimeSeries.ExpireAfterSeconds == nil {
		return 0, nil
	}
	if *opts.TimeSeries.ExpireAfterSeconds <= 0 {
		return 0, nil
	}
	job := t.RetentionJob(nil)
	return job.Run(nowMS)
}

// ensure math import is used (range helpers kept for future options).
var _ = math.MaxInt64
