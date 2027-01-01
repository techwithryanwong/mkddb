package doc

import (
	"context"
	"errors"
	"io"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// maxOCCAttempts bounds retry loops for optimistic-concurrency conflicts.
const maxOCCAttempts = 8

type FindOptions struct {
	Projection   string
	Sort         string
	Skip         uint64
	Limit        uint64
	BatchSize    uint32
	SingleBatch  bool
	AllowDiskUse bool
	MaxTimeMS    uint64
	// FilterDoc is the raw decoded filter used for secondary index selection.
	// Residual filtering with the compiled Filter still applies to every row.
	FilterDoc *core.Document
}

type WriteResult struct {
	MatchedCount  uint64
	ModifiedCount uint64
	UpsertedID    *core.Value
	InsertedIDs   []core.Value
	DeletedCount  uint64
}

type IndexHook interface {
	OnInsert(string, core.DocID, core.Document) error
	OnUpdate(string, core.DocID, core.Document, core.Document) error
	OnDelete(string, core.DocID, core.Document) error
}

type DocumentChange struct {
	Collection    string
	DocID         core.DocID
	Version       uint64
	Before, After core.Document
}

// AtomicIndexHook preflights all index entries before commit and publishes them
// only after the document succeeds. The commit closure must run at most once.
type AtomicIndexHook interface {
	IndexHook
	ApplyChange(DocumentChange, func() error) error
}

type OplogHook interface{ OnCommit([]DocumentChange) error }

type Hooks struct {
	Index     IndexHook
	IndexRead SecondaryIndexReader
	Policy    PolicyHook
	Validator *Validator
	Schema    *SchemaRegistry
	Oplog     OplogHook
}

type CollectionStore interface {
	GetDoc(string, core.DocID, storage.SnapshotTS) (storage.DocRecord, bool, error)
	ScanDocs(string, storage.SnapshotTS, func(storage.DocRecord) error) error
	PutDoc(string, *core.DocID, []byte, uint64) (core.DocID, error)
	DeleteDoc(string, core.DocID, uint64) (bool, error)
}

// CollectionHandle is shared by callers of a collection. It serializes
// read-modify-write operations against that collection's primary index.
type CollectionHandle struct {
	Name       string
	Store      CollectionStore
	Hooks      Hooks
	TimeSeries *TimeSeriesCollection
	// Commit records the mutation ahead of the store write when configured.
	Commit  func(DocumentChange, []byte) error
	mu      sync.RWMutex
	ready   bool
	version uint64
	nextID  core.DocID
	primary map[uint64][]primaryDoc
}

type primaryDoc struct {
	id    core.Value
	docID core.DocID
}

func NewCollectionHandle(name string, store CollectionStore, hooks Hooks) *CollectionHandle {
	return &CollectionHandle{Name: name, Store: store, Hooks: hooks}
}

func contextError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return core.Wrap(core.KindTimeout, err, "document operation canceled")
	}
	return nil
}

func (h *CollectionHandle) initialize(ctx context.Context) error {
	if h.ready {
		return nil
	}
	if h.Store == nil {
		return core.Newf(core.KindValidation, "collection has no document store")
	}
	primary := make(map[uint64][]primaryDoc)
	var last core.DocID
	var version uint64
	err := h.Store.ScanDocs(h.Name, storage.SnapshotTS(math.MaxUint64), func(r storage.DocRecord) error {
		if err := contextError(ctx); err != nil {
			return err
		}
		if r.Deleted {
			return nil
		}
		document, err := codec.DecodeBSON(r.Bytes)
		if err != nil {
			return err
		}
		id, ok := codec.Get(document, "_id")
		if !ok {
			return core.Newf(core.KindCorrupt, "document %d has no _id", r.DocID)
		}
		hash := core.HashValue(id)
		for _, other := range primary[hash] {
			if core.EqualBSON(other.id, id) {
				return core.Newf(core.KindCorrupt, "duplicate persisted _id")
			}
		}
		primary[hash] = append(primary[hash], primaryDoc{id, r.DocID})
		last = max(last, r.DocID)
		version = max(version, r.Version)
		return nil
	})
	if err != nil {
		return err
	}
	if store, ok := h.Store.(interface {
		DocIDHighWater(string) (core.DocID, error)
	}); ok {
		high, err := store.DocIDHighWater(h.Name)
		if err != nil {
			return err
		}
		last = max(last, high)
	}
	if store, ok := h.Store.(interface{ DocVersionHighWater(string) (uint64, error) }); ok {
		high, err := store.DocVersionHighWater(h.Name)
		if err != nil {
			return err
		}
		version = max(version, high)
	}
	h.primary, h.nextID, h.version, h.ready = primary, last, version, true
	return nil
}

func (h *CollectionHandle) recordsAfter(snapshot storage.SnapshotTS, after core.DocID) (func() (storage.DocRecord, error), error) {
	if source, ok := h.Store.(interface {
		DocIteratorAfter(string, storage.SnapshotTS, core.DocID) (func() (storage.DocRecord, error), error)
	}); ok {
		return source.DocIteratorAfter(h.Name, snapshot, after)
	}
	var rows []storage.DocRecord
	err := h.Store.ScanDocs(h.Name, snapshot, func(rec storage.DocRecord) error {
		if rec.DocID > after {
			rows = append(rows, rec)
		}
		return nil
	})
	return func() (storage.DocRecord, error) {
		if len(rows) == 0 {
			return storage.DocRecord{}, io.EOF
		}
		rec := rows[0]
		rows[0] = storage.DocRecord{}
		rows = rows[1:]
		return rec, nil
	}, err
}

func (h *CollectionHandle) upcast(d core.Document) (core.Document, error) {
	if h.Hooks.Schema == nil {
		return d, nil
	}
	return h.Hooks.Schema.Upcast(d)
}

func (h *CollectionHandle) lookupPrimary(id core.Value) (core.DocID, bool) {
	hash := core.HashValue(id)
	for _, entry := range h.primary[hash] {
		if core.EqualBSON(entry.id, id) {
			return entry.docID, true
		}
	}
	return 0, false
}

func (h *CollectionHandle) removePrimary(id core.Value, docID core.DocID) {
	hash := core.HashValue(id)
	list := h.primary[hash]
	for i, entry := range list {
		if entry.docID == docID {
			list[i] = list[len(list)-1]
			list = list[:len(list)-1]
			break
		}
	}
	if len(list) == 0 {
		delete(h.primary, hash)
	} else {
		h.primary[hash] = list
	}
}

type equalityField struct {
	path  string
	value core.Value
}

func filterEqualityFields(filter *Filter) []equalityField {
	if filter == nil || strings.TrimSpace(filter.Raw) == "" {
		return nil
	}
	doc, err := codec.FromJSON(filter.Raw)
	if err != nil {
		return nil
	}
	return collectEqualityFields(doc)
}

func collectEqualityFields(doc core.Document) []equalityField {
	var out []equalityField
	for _, field := range doc {
		if field.Key == "$and" && field.Value.Kind == core.KindArray {
			for _, sub := range field.Value.Array {
				if sub.Kind == core.KindDocument {
					out = append(out, collectEqualityFields(sub.Doc)...)
				}
			}
			continue
		}
		if strings.HasPrefix(field.Key, "$") {
			continue
		}
		value := field.Value
		if value.Kind == core.KindDocument && len(value.Doc) > 0 {
			operator := true
			for _, f := range value.Doc {
				if !strings.HasPrefix(f.Key, "$") {
					operator = false
					break
				}
			}
			if operator {
				if len(value.Doc) == 1 && value.Doc[0].Key == "$eq" {
					out = append(out, equalityField{field.Key, value.Doc[0].Value})
				}
				continue
			}
		}
		out = append(out, equalityField{field.Key, value})
	}
	return out
}

// filterID returns the unique equality _id predicate, if any, so scans can use
// the primary index lookup path instead of reading the collection.
func filterID(filter *Filter) (core.Value, bool) {
	var found core.Value
	seen := false
	for _, eq := range filterEqualityFields(filter) {
		if eq.path != "_id" {
			continue
		}
		if seen && !core.EqualBSON(found, eq.value) {
			return core.Value{}, false
		}
		found = eq.value
		seen = true
	}
	return found, seen
}

func (h *CollectionHandle) indexLookupReader(id core.Value, snapshot storage.SnapshotTS) (func() (storage.DocRecord, error), error) {
	docID, ok := h.lookupPrimary(id)
	if !ok {
		return eofRecordReader(), nil
	}
	rec, found, err := h.Store.GetDoc(h.Name, docID, snapshot)
	if err != nil {
		return nil, err
	}
	if !found || rec.Deleted {
		return eofRecordReader(), nil
	}
	return singleRecordReader(rec), nil
}

// secondaryLookupReader resolves a conjunctive filter prefix through a
// secondary index and returns a single-pass reader over the matching records.
// Residual filtering in findCursor still evaluates the complete filter.
func (h *CollectionHandle) secondaryLookupReader(reader SecondaryIndexReader, filterDoc core.Document, snapshot storage.SnapshotTS, limit int) (func() (storage.DocRecord, error), error) {
	if query, ok := textSearchQuery(filterDoc); ok {
		// Fetch a small multiple of the requested limit so residual filters can
		// discard non-matching candidates without scanning the whole text index.
		textLimit := max(limit*4, 101)
		refs, err := reader.SecondaryTextSearch(query, textLimit)
		if err != nil {
			return nil, err
		}
		return h.refsToRecordReaderPreserveOrder(refs, snapshot)
	}
	preds := extractFieldPredicates(filterDoc)
	plan := chooseSecondaryIndex(reader.SecondaryIndexes(), preds)
	if plan == nil {
		return nil, nil
	}
	var refs []SecondaryDocRef
	var err error
	switch {
	case len(plan.InValues) > 0:
		for _, tuple := range plan.InValues {
			var hits []SecondaryDocRef
			hits, err = reader.SecondaryLookupRange(plan.Index.Name, tuple, plan.Hi)
			if err != nil {
				return nil, err
			}
			refs = append(refs, hits...)
		}
	case plan.Range:
		refs, err = reader.SecondaryLookupRange(plan.Index.Name, plan.Lo, plan.Hi)
		if err != nil {
			return nil, err
		}
	default:
		refs, err = reader.SecondaryLookupEq(plan.Index.Name, plan.Values)
		if err != nil {
			return nil, err
		}
	}
	return h.refsToRecordReader(refs, snapshot)
}

func (h *CollectionHandle) refsToRecordReaderPreserveOrder(refs []SecondaryDocRef, snapshot storage.SnapshotTS) (func() (storage.DocRecord, error), error) {
	seen := make(map[core.DocID]struct{}, len(refs))
	recs := make([]storage.DocRecord, 0, len(refs))
	for _, r := range refs {
		if _, ok := seen[r.DocID]; ok {
			continue
		}
		seen[r.DocID] = struct{}{}
		rec, found, err := h.Store.GetDoc(h.Name, r.DocID, snapshot)
		if err != nil {
			return nil, err
		}
		if !found || rec.Deleted {
			continue
		}
		recs = append(recs, rec)
	}
	return sliceRecordReader(recs), nil
}

func (h *CollectionHandle) refsToRecordReader(refs []SecondaryDocRef, snapshot storage.SnapshotTS) (func() (storage.DocRecord, error), error) {
	refs = dedupDocRefs(refs)
	recs := make([]storage.DocRecord, 0, len(refs))
	for _, r := range refs {
		rec, found, gerr := h.Store.GetDoc(h.Name, r.DocID, snapshot)
		if gerr != nil {
			return nil, gerr
		}
		if !found || rec.Deleted {
			continue
		}
		recs = append(recs, rec)
	}
	return sliceRecordReader(recs), nil
}

func (h *CollectionHandle) InsertOne(ctx context.Context, d core.Document) (core.Value, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.insert(ctx, d)
}

// InsertMany inserts documents in slice order. On failure an ordered insert
// stops immediately; an unordered insert attempts the remaining documents and
// returns the first error alongside the inserted IDs.
func (h *CollectionHandle) InsertMany(ctx context.Context, docs []core.Document, orderedOpt ...bool) (WriteResult, error) {
	ordered := true
	if len(orderedOpt) > 0 {
		ordered = orderedOpt[0]
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	var result WriteResult
	var firstErr error
	for _, d := range docs {
		id, err := h.insert(ctx, d)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			if ordered {
				return result, err
			}
			if core.IsKind(err, core.KindTimeout) {
				return result, firstErr
			}
			continue
		}
		result.InsertedIDs = append(result.InsertedIDs, id)
	}
	return result, firstErr
}

func (h *CollectionHandle) insert(ctx context.Context, d core.Document) (core.Value, error) {
	if h.TimeSeries != nil {
		return h.TimeSeries.insert(ctx, d)
	}
	if err := contextError(ctx); err != nil {
		return core.Value{}, err
	}
	if err := h.initialize(ctx); err != nil {
		return core.Value{}, err
	}
	d = d.Clone()
	if d == nil {
		d = core.Document{}
	}
	id, ok := codec.Get(d, "_id")
	if !ok {
		id = core.Value{Kind: core.KindObjectIDValue, OID: core.NewObjectID()}
		d = append(d, core.Field{Key: "_id", Value: id})
	}
	if id.Kind == core.KindArray || id.Kind == core.KindRegex {
		return core.Value{}, core.Newf(core.KindValidation, "invalid _id value")
	}
	if _, duplicate := h.lookupPrimary(id); duplicate {
		return core.Value{}, core.Newf(core.KindDuplicateKey, "duplicate _id")
	}
	if h.nextID == math.MaxUint64 {
		return core.Value{}, core.Newf(core.KindStorageFull, "DocID space exhausted")
	}
	h.nextID++
	docID := h.nextID
	hash := core.HashValue(id)
	for attempt := 0; ; attempt++ {
		change, err := h.write(ctx, docID, nil, d)
		if err == nil {
			h.primary[hash] = append(h.primary[hash], primaryDoc{id.Clone(), docID})
			return id, h.notify(change)
		}
		if !core.IsKind(err, core.KindConflict) || attempt+1 >= maxOCCAttempts {
			return core.Value{}, err
		}
	}
}

func (h *CollectionHandle) write(ctx context.Context, id core.DocID, before, after core.Document) (DocumentChange, error) {
	if err := contextError(ctx); err != nil {
		return DocumentChange{}, err
	}
	var data []byte
	if after != nil {
		version := uint32(1)
		if h.Hooks.Schema != nil {
			version = h.Hooks.Schema.Current()
		}
		after = setSchemaVersion(after.Clone(), version)
		action := security.ActionUpdate
		if before == nil {
			action = security.ActionInsert
		}
		if err := h.validatePolicy(ctx, action, after); err != nil {
			return DocumentChange{}, err
		}
		if h.Hooks.Validator != nil {
			if err := h.Hooks.Validator.Validate(after); err != nil {
				return DocumentChange{}, err
			}
		}
		var err error
		data, err = codec.EncodeBSON(after)
		if err != nil {
			return DocumentChange{}, err
		}
	}
	if h.version == math.MaxUint64 {
		return DocumentChange{}, core.Newf(core.KindStorageFull, "document version exhausted")
	}
	// A persisted store may contain tombstones with versions newer than its
	// live rows. Wall time supplies a floor for reopened handles.
	h.version = max(h.version+1, uint64(time.Now().UnixNano()))
	change := DocumentChange{Collection: h.Name, DocID: id, Version: h.version, Before: before, After: after}
	if err := contextError(ctx); err != nil {
		return DocumentChange{}, err
	}
	apply := func() error {
		if h.Commit != nil {
			if err := h.Commit(change, data); err != nil {
				return err
			}
		}
		if after == nil {
			_, err := h.Store.DeleteDoc(h.Name, id, change.Version)
			return err
		}
		_, err := h.Store.PutDoc(h.Name, &id, data, change.Version)
		return err
	}
	if hook, ok := h.Hooks.Index.(AtomicIndexHook); ok {
		if err := hook.ApplyChange(change, apply); err != nil {
			return DocumentChange{}, err
		}
	} else {
		if h.Hooks.Index != nil {
			var err error
			switch {
			case before == nil:
				err = h.Hooks.Index.OnInsert(h.Name, id, after)
			case after == nil:
				err = h.Hooks.Index.OnDelete(h.Name, id, before)
			default:
				err = h.Hooks.Index.OnUpdate(h.Name, id, before, after)
			}
			if err != nil {
				return DocumentChange{}, err
			}
		}
		if err := apply(); err != nil {
			return DocumentChange{}, err
		}
	}
	return change, nil
}

func (h *CollectionHandle) notify(change DocumentChange) error {
	if h.Hooks.Oplog == nil {
		return nil
	}
	return h.Hooks.Oplog.OnCommit([]DocumentChange{change})
}

func (h *CollectionHandle) Find(ctx context.Context, filter *Filter, opts FindOptions) (Cursor, error) {
	if h.TimeSeries != nil {
		return h.TimeSeries.Find(ctx, filter, opts)
	}
	// Reads that do not need to initialize the primary index take a read lock
	// so concurrent queries on the same collection can proceed in parallel.
	h.mu.RLock()
	ready := h.ready && h.Store != nil
	h.mu.RUnlock()
	if ready {
		h.mu.RLock()
		defer h.mu.RUnlock()
	} else {
		h.mu.Lock()
		defer h.mu.Unlock()
	}
	if h.Store == nil {
		return nil, core.Newf(core.KindValidation, "collection has no document store")
	}
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	userFilter := filter
	policy, err := h.AuthorizedFilter(ctx, filter, security.ActionFind)
	if err != nil {
		return nil, err
	}
	epoch := h.PolicyEpoch()
	var projection *Projection
	if opts.Projection != "" {
		projection, err = ParseProjection(opts.Projection)
		if err != nil {
			return nil, err
		}
	}
	sortSpec, err := ParseSort(opts.Sort)
	if err != nil {
		return nil, err
	}
	if err := h.initialize(ctx); err != nil {
		return nil, err
	}
	var next func() (storage.DocRecord, error)
	id, hasID := filterID(userFilter)
	if !hasID && userFilter != nil && userFilter.FilterDoc != nil {
		if preds := extractFieldPredicates(*userFilter.FilterDoc); preds["_id"] != nil && len(preds["_id"].Eq) == 1 {
			id, hasID = preds["_id"].Eq[0], true
		}
	}
	if hasID {
		next, err = h.indexLookupReader(id, storage.SnapshotTS(h.version))
	} else if reader := h.Hooks.IndexRead; reader != nil && opts.FilterDoc != nil {
		next, err = h.secondaryLookupReader(reader, *opts.FilterDoc, storage.SnapshotTS(h.version), int(opts.Limit))
		if err == nil && next == nil {
			next, err = h.recordsAfter(storage.SnapshotTS(h.version), 0)
		}
	} else {
		next, err = h.recordsAfter(storage.SnapshotTS(h.version), 0)
	}
	if err != nil {
		return nil, err
	}
	cursor := &findCursor{policyEpoch: epoch, handle: h, read: next, filter: policy, projection: projection, skip: opts.Skip, limit: opts.Limit}
	if opts.SingleBatch {
		size := opts.BatchSize
		if size == 0 {
			size = 101
		}
		if cursor.limit == 0 || uint64(size) < cursor.limit {
			cursor.limit = uint64(size)
		}
	}
	if opts.MaxTimeMS > 0 {
		ms := min(opts.MaxTimeMS, uint64(math.MaxInt64/int64(time.Millisecond)))
		cursor.deadline = time.Now().Add(time.Duration(ms) * time.Millisecond)
	}
	if !sortSpec.IsEmpty() {
		for {
			d, ok, err := cursor.match(ctx)
			if err != nil {
				return nil, err
			}
			if !ok {
				break
			}
			cursor.sorted = append(cursor.sorted, d)
		}
		if err = sortSpec.SortDocs(cursor.sorted); err != nil {
			return nil, err
		}
		cursor.read = nil
	}
	return cursor, nil
}

func (h *CollectionHandle) FindAll(ctx context.Context, filter *Filter, opts FindOptions) ([]core.Document, error) {
	cursor, err := h.Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	defer cursor.Close()
	var rows []core.Document
	for {
		row, ok, err := cursor.Next(ctx)
		if err != nil || !ok {
			return rows, err
		}
		rows = append(rows, row)
	}
}

func (h *CollectionHandle) first(ctx context.Context, filter *Filter, action security.Action) (storage.DocRecord, core.Document, error) {
	userFilter := filter
	authorized, err := h.AuthorizedFilter(ctx, filter, action)
	if err != nil {
		return storage.DocRecord{}, nil, err
	}
	id, hasID := filterID(userFilter)
	if !hasID && userFilter != nil && userFilter.FilterDoc != nil {
		if preds := extractFieldPredicates(*userFilter.FilterDoc); preds["_id"] != nil && len(preds["_id"].Eq) == 1 {
			id, hasID = preds["_id"].Eq[0], true
		}
	}
	if hasID {
		docID, found := h.lookupPrimary(id)
		if found {
			record, ok, err := h.Store.GetDoc(h.Name, docID, storage.SnapshotTS(math.MaxUint64))
			if err != nil {
				return storage.DocRecord{}, nil, err
			}
			if ok && !record.Deleted {
				document, err := h.decodeRecord(record)
				if err != nil {
					return storage.DocRecord{}, nil, err
				}
				matched, err := authorized.Match(document)
				if err != nil || matched {
					return record, document, err
				}
			}
		}
		return storage.DocRecord{}, nil, nil
	}
	var next func() (storage.DocRecord, error)
	if userFilter != nil && userFilter.FilterDoc != nil && h.Hooks.IndexRead != nil {
		next, err = h.secondaryLookupReader(h.Hooks.IndexRead, *userFilter.FilterDoc, storage.SnapshotTS(math.MaxUint64), 1)
	}
	if err != nil {
		return storage.DocRecord{}, nil, err
	}
	if next == nil {
		next, err = h.recordsAfter(storage.SnapshotTS(math.MaxUint64), 0)
		if err != nil {
			return storage.DocRecord{}, nil, err
		}
	}
	for {
		if err := contextError(ctx); err != nil {
			return storage.DocRecord{}, nil, err
		}
		rec, err := next()
		if errors.Is(err, io.EOF) {
			return storage.DocRecord{}, nil, nil
		}
		if err != nil {
			return storage.DocRecord{}, nil, err
		}
		if rec.Deleted {
			continue
		}
		document, err := h.decodeRecord(rec)
		if err != nil {
			return storage.DocRecord{}, nil, err
		}
		ok, err := authorized.Match(document)
		if err != nil || ok {
			return rec, document, err
		}
	}
}

// documentsEqual compares two documents after normalizing the schema version
// stamp that write() would add, so replacements/updates that only differ by an
// omitted _sv field are detected as no-ops.
func (h *CollectionHandle) documentsEqual(a, b core.Document) bool {
	version := uint32(1)
	if h.Hooks.Schema != nil {
		version = h.Hooks.Schema.Current()
	}
	left := setSchemaVersion(a.Clone(), version)
	right := setSchemaVersion(b.Clone(), version)
	return core.EqualBSON(core.Value{Kind: core.KindDocument, Doc: left}, core.Value{Kind: core.KindDocument, Doc: right})
}

func (h *CollectionHandle) upsertCandidate(filter *Filter, spec *UpdateSpec, seed core.Document) (core.Document, error) {
	base := core.Document{}
	for _, eq := range filterEqualityFields(filter) {
		if strings.HasPrefix(eq.path, "$") {
			continue
		}
		path, err := codec.ParsePath(eq.path)
		if err != nil || path.Wildcard || len(path.Segments) == 0 {
			continue
		}
		if err := codec.SetPath(&base, path, eq.value.Clone()); err != nil {
			continue
		}
	}
	for _, field := range seed {
		if field.Key == "" {
			continue
		}
		path, err := codec.ParsePath(field.Key)
		if err == nil && !path.Wildcard && len(path.Segments) > 0 {
			if err := codec.SetPath(&base, path, field.Value.Clone()); err != nil {
				return nil, err
			}
			continue
		}
		codec.Set(&base, field.Key, field.Value.Clone())
	}
	after := base
	if _, _, err := spec.Apply(&after, UpdateOptions{Upsert: true}); err != nil {
		return nil, err
	}
	if err := applySetOnInsert(&after, spec); err != nil {
		return nil, err
	}
	return after, nil
}

func applySetOnInsert(doc *core.Document, spec *UpdateSpec) error {
	if spec == nil || len(spec.SetOnInsert) == 0 {
		return nil
	}
	keys := make([]string, 0, len(spec.SetOnInsert))
	for key := range spec.SetOnInsert {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		path, err := codec.ParsePath(key)
		if err != nil || path.Wildcard || len(path.Segments) == 0 {
			return core.Newf(core.KindValidation, "invalid $setOnInsert path %q", key)
		}
		if err := codec.SetPath(doc, path, spec.SetOnInsert[key].Clone()); err != nil {
			return err
		}
	}
	return nil
}

func (h *CollectionHandle) UpdateOne(ctx context.Context, filter *Filter, spec *UpdateSpec) (WriteResult, error) {
	return h.UpdateOneWithOptions(ctx, filter, spec, false, nil)
}

// UpdateOneWithOptions uses seed as the insert candidate assembled from
// equality predicates by the caller.
func (h *CollectionHandle) UpdateOneWithOptions(ctx context.Context, filter *Filter, spec *UpdateSpec, upsert bool, seed core.Document) (WriteResult, error) {
	if spec == nil {
		return WriteResult{}, core.Newf(core.KindValidation, "missing update specification")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.initialize(ctx); err != nil {
		return WriteResult{}, err
	}
	for attempt := 0; ; attempt++ {
		if err := contextError(ctx); err != nil {
			return WriteResult{}, err
		}
		rec, before, err := h.first(ctx, filter, security.ActionUpdate)
		if err != nil {
			return WriteResult{}, err
		}
		if before == nil {
			if !upsert {
				return WriteResult{}, nil
			}
			after, err := h.upsertCandidate(filter, spec, seed)
			if err != nil {
				return WriteResult{}, err
			}
			id, err := h.insert(ctx, after)
			if err != nil {
				return WriteResult{}, err
			}
			return WriteResult{UpsertedID: &id}, nil
		}
		after := before.Clone()
		modified, _, err := spec.Apply(&after, UpdateOptions{})
		if err != nil {
			return WriteResult{}, err
		}
		if !modified {
			return WriteResult{MatchedCount: 1}, nil
		}
		if err = preserveID(before, after); err != nil {
			return WriteResult{}, err
		}
		if h.documentsEqual(before, after) {
			return WriteResult{MatchedCount: 1}, nil
		}
		change, err := h.write(ctx, rec.DocID, before, after)
		if err != nil {
			if core.IsKind(err, core.KindConflict) && attempt+1 < maxOCCAttempts {
				continue
			}
			return WriteResult{}, err
		}
		return WriteResult{MatchedCount: 1, ModifiedCount: 1}, h.notify(change)
	}
}

// UpdateMany applies spec to every document matching filter. Conflicts are
// retried per document by re-reading and re-evaluating the filter.
func (h *CollectionHandle) UpdateMany(ctx context.Context, filter *Filter, spec *UpdateSpec) (WriteResult, error) {
	if spec == nil {
		return WriteResult{}, core.Newf(core.KindValidation, "missing update specification")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.initialize(ctx); err != nil {
		return WriteResult{}, err
	}
	authorized, err := h.AuthorizedFilter(ctx, filter, security.ActionUpdate)
	if err != nil {
		return WriteResult{}, err
	}
	ids, err := h.matchingDocIDs(ctx, authorized, filter)
	if err != nil {
		return WriteResult{}, err
	}
	var result WriteResult
	for _, docID := range ids {
		for attempt := 0; ; attempt++ {
			if err := contextError(ctx); err != nil {
				return result, err
			}
			rec, ok, err := h.Store.GetDoc(h.Name, docID, storage.SnapshotTS(math.MaxUint64))
			if err != nil {
				return result, err
			}
			if !ok || rec.Deleted {
				break
			}
			before, err := h.decodeRecord(rec)
			if err != nil {
				return result, err
			}
			matched, err := authorized.Match(before)
			if err != nil {
				return result, err
			}
			if !matched {
				break
			}
			after := before.Clone()
			modified, _, err := spec.Apply(&after, UpdateOptions{})
			if err != nil {
				return result, err
			}
			if !modified {
				result.MatchedCount++
				break
			}
			if err = preserveID(before, after); err != nil {
				return result, err
			}
			if h.documentsEqual(before, after) {
				result.MatchedCount++
				break
			}
			change, err := h.write(ctx, docID, before, after)
			if err != nil {
				if core.IsKind(err, core.KindConflict) && attempt+1 < maxOCCAttempts {
					continue
				}
				return result, err
			}
			result.MatchedCount++
			result.ModifiedCount++
			if err = h.notify(change); err != nil {
				return result, err
			}
			break
		}
	}
	return result, nil
}

func (h *CollectionHandle) matchingDocIDs(ctx context.Context, authorized *Filter, userFilter *Filter) ([]core.DocID, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if id, ok := filterID(userFilter); ok {
		docID, found := h.lookupPrimary(id)
		if !found {
			return nil, nil
		}
		rec, ok, err := h.Store.GetDoc(h.Name, docID, storage.SnapshotTS(math.MaxUint64))
		if err != nil {
			return nil, err
		}
		if !ok || rec.Deleted {
			return nil, nil
		}
		document, err := h.decodeRecord(rec)
		if err != nil {
			return nil, err
		}
		matched, err := authorized.Match(document)
		if err != nil {
			return nil, err
		}
		if matched {
			return []core.DocID{docID}, nil
		}
		return nil, nil
	}
	next, err := h.recordsAfter(storage.SnapshotTS(math.MaxUint64), 0)
	if err != nil {
		return nil, err
	}
	var ids []core.DocID
	for {
		if err := contextError(ctx); err != nil {
			return nil, err
		}
		rec, err := next()
		if errors.Is(err, io.EOF) {
			return ids, nil
		}
		if err != nil {
			return nil, err
		}
		if rec.Deleted {
			continue
		}
		document, err := h.decodeRecord(rec)
		if err != nil {
			return nil, err
		}
		ok, err := authorized.Match(document)
		if err != nil {
			return nil, err
		}
		if ok {
			ids = append(ids, rec.DocID)
		}
	}
}

func (h *CollectionHandle) DeleteOne(ctx context.Context, filter *Filter) (WriteResult, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.initialize(ctx); err != nil {
		return WriteResult{}, err
	}
	for attempt := 0; ; attempt++ {
		if err := contextError(ctx); err != nil {
			return WriteResult{}, err
		}
		rec, before, err := h.first(ctx, filter, security.ActionRemove)
		if err != nil || before == nil {
			return WriteResult{}, err
		}
		change, err := h.write(ctx, rec.DocID, before, nil)
		if err != nil {
			if core.IsKind(err, core.KindConflict) && attempt+1 < maxOCCAttempts {
				continue
			}
			return WriteResult{}, err
		}
		id, _ := codec.Get(before, "_id")
		h.removePrimary(id, rec.DocID)
		return WriteResult{DeletedCount: 1}, h.notify(change)
	}
}

// DeleteMany removes every document matching filter. Conflicts are retried
// per document after re-reading and re-evaluating the filter.
func (h *CollectionHandle) DeleteMany(ctx context.Context, filter *Filter) (WriteResult, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.initialize(ctx); err != nil {
		return WriteResult{}, err
	}
	authorized, err := h.AuthorizedFilter(ctx, filter, security.ActionRemove)
	if err != nil {
		return WriteResult{}, err
	}
	ids, err := h.matchingDocIDs(ctx, authorized, filter)
	if err != nil {
		return WriteResult{}, err
	}
	var result WriteResult
	for _, docID := range ids {
		for attempt := 0; ; attempt++ {
			if err := contextError(ctx); err != nil {
				return result, err
			}
			rec, ok, err := h.Store.GetDoc(h.Name, docID, storage.SnapshotTS(math.MaxUint64))
			if err != nil {
				return result, err
			}
			if !ok || rec.Deleted {
				break
			}
			before, err := h.decodeRecord(rec)
			if err != nil {
				return result, err
			}
			matched, err := authorized.Match(before)
			if err != nil {
				return result, err
			}
			if !matched {
				break
			}
			change, err := h.write(ctx, docID, before, nil)
			if err != nil {
				if core.IsKind(err, core.KindConflict) && attempt+1 < maxOCCAttempts {
					continue
				}
				return result, err
			}
			id, _ := codec.Get(before, "_id")
			h.removePrimary(id, docID)
			result.DeletedCount++
			if err = h.notify(change); err != nil {
				return result, err
			}
			break
		}
	}
	return result, nil
}

func (h *CollectionHandle) CountDocuments(ctx context.Context, filter *Filter) (uint64, error) {
	cursor, err := h.Find(ctx, filter, FindOptions{})
	if err != nil {
		return 0, err
	}
	defer cursor.Close()
	var count uint64
	for {
		_, ok, err := cursor.Next(ctx)
		if err != nil || !ok {
			return count, err
		}
		count++
	}
}

// EstimatedDocumentCount returns the number of live documents in the
// collection without applying a filter. With a policy hook it falls back to
// an authorized count; otherwise it scans storage directly.
func (h *CollectionHandle) EstimatedDocumentCount(ctx context.Context) (uint64, error) {
	if h.TimeSeries != nil {
		return h.TimeSeries.Count(ctx, nil)
	}
	if h.Hooks.Policy != nil {
		return h.CountDocuments(ctx, nil)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.Store == nil {
		return 0, core.Newf(core.KindValidation, "collection has no document store")
	}
	if err := contextError(ctx); err != nil {
		return 0, err
	}
	if err := h.initialize(ctx); err != nil {
		return 0, err
	}
	next, err := h.recordsAfter(storage.SnapshotTS(h.version), 0)
	if err != nil {
		return 0, err
	}
	var count uint64
	for {
		if err := contextError(ctx); err != nil {
			return count, err
		}
		rec, err := next()
		if errors.Is(err, io.EOF) {
			return count, nil
		}
		if err != nil {
			return count, err
		}
		if !rec.Deleted {
			count++
		}
	}
}

func (h *CollectionHandle) Distinct(ctx context.Context, path string, filter *Filter) ([]core.Value, error) {
	p, err := codec.ParsePath(path)
	if err != nil {
		return nil, err
	}
	cursor, err := h.Find(ctx, filter, FindOptions{})
	if err != nil {
		return nil, err
	}
	defer cursor.Close()
	var out []core.Value
	seen := make(map[uint64][]core.Value)
	for {
		d, ok, err := cursor.Next(ctx)
		if err != nil || !ok {
			return out, err
		}
		for _, v := range codec.GetPathAll(d, p) {
			values := []core.Value{v}
			if v.Kind == core.KindArray {
				values = v.Array
			}
			for _, v := range values {
				key := core.HashValue(v)
				dup := false
				for _, existing := range seen[key] {
					if core.EqualBSON(v, existing) {
						dup = true
						break
					}
				}
				if !dup {
					seen[key] = append(seen[key], v)
					out = append(out, v)
				}
			}
		}
	}
}

// FindOneAndUpdate evaluates read and write authorization under the same lock
// as the update. A caller asking for the post-image must be able to read it.
func (h *CollectionHandle) FindOneAndUpdate(ctx context.Context, filter *Filter, spec *UpdateSpec, returnAfter bool) (core.Document, error) {
	if spec == nil {
		return nil, core.Newf(core.KindValidation, "missing update specification")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.initialize(ctx); err != nil {
		return nil, err
	}
	readFilter, err := h.AuthorizedFilter(ctx, filter, security.ActionFind)
	if err != nil {
		return nil, err
	}
	for attempt := 0; ; attempt++ {
		if err := contextError(ctx); err != nil {
			return nil, err
		}
		rec, before, err := h.first(ctx, readFilter, security.ActionUpdate)
		if err != nil || before == nil {
			return nil, err
		}
		after := before.Clone()
		changed, _, err := spec.Apply(&after, UpdateOptions{})
		if err != nil {
			return nil, err
		}
		if !changed || h.documentsEqual(before, after) {
			return before, nil
		}
		if err = preserveID(before, after); err != nil {
			return nil, err
		}
		if returnAfter {
			if err = matchPolicyForRead(h, ctx, after); err != nil {
				return nil, err
			}
		}
		change, err := h.write(ctx, rec.DocID, before, after)
		if err != nil {
			if core.IsKind(err, core.KindConflict) && attempt+1 < maxOCCAttempts {
				continue
			}
			return nil, err
		}
		if returnAfter {
			return change.After, h.notify(change)
		}
		return before, h.notify(change)
	}
}

// FindOneAndReplace atomically replaces the first matching document and
// returns the pre- or post-image depending on returnAfter.
func (h *CollectionHandle) FindOneAndReplace(ctx context.Context, filter *Filter, replacement core.Document, returnAfter bool) (core.Document, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.initialize(ctx); err != nil {
		return nil, err
	}
	readFilter, err := h.AuthorizedFilter(ctx, filter, security.ActionFind)
	if err != nil {
		return nil, err
	}
	for attempt := 0; ; attempt++ {
		if err := contextError(ctx); err != nil {
			return nil, err
		}
		rec, before, err := h.first(ctx, readFilter, security.ActionUpdate)
		if err != nil || before == nil {
			return nil, err
		}
		after := replacement.Clone()
		if after == nil {
			after = core.Document{}
		}
		if _, ok := codec.Get(after, "_id"); !ok {
			id, _ := codec.Get(before, "_id")
			after = append(after, core.Field{Key: "_id", Value: id.Clone()})
		}
		if err = preserveID(before, after); err != nil {
			return nil, err
		}
		if h.documentsEqual(before, after) {
			return before, nil
		}
		if returnAfter {
			if err = matchPolicyForRead(h, ctx, after); err != nil {
				return nil, err
			}
		}
		change, err := h.write(ctx, rec.DocID, before, after)
		if err != nil {
			if core.IsKind(err, core.KindConflict) && attempt+1 < maxOCCAttempts {
				continue
			}
			return nil, err
		}
		if returnAfter {
			return change.After, h.notify(change)
		}
		return before, h.notify(change)
	}
}

// FindOneAndDelete atomically removes the first matching document and returns
// its pre-image.
func (h *CollectionHandle) FindOneAndDelete(ctx context.Context, filter *Filter) (core.Document, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.initialize(ctx); err != nil {
		return nil, err
	}
	readFilter, err := h.AuthorizedFilter(ctx, filter, security.ActionFind)
	if err != nil {
		return nil, err
	}
	for attempt := 0; ; attempt++ {
		if err := contextError(ctx); err != nil {
			return nil, err
		}
		rec, before, err := h.first(ctx, readFilter, security.ActionRemove)
		if err != nil || before == nil {
			return nil, err
		}
		change, err := h.write(ctx, rec.DocID, before, nil)
		if err != nil {
			if core.IsKind(err, core.KindConflict) && attempt+1 < maxOCCAttempts {
				continue
			}
			return nil, err
		}
		id, _ := codec.Get(before, "_id")
		h.removePrimary(id, rec.DocID)
		return before, h.notify(change)
	}
}

func matchPolicyForRead(h *CollectionHandle, ctx context.Context, document core.Document) error {
	f, err := h.AuthorizedFilter(ctx, nil, security.ActionFind)
	if err != nil {
		return err
	}
	return matchPolicy(f, document)
}

func preserveID(before, after core.Document) error {
	old, _ := codec.Get(before, "_id")
	next, ok := codec.Get(after, "_id")
	if !ok || !core.EqualBSON(old, next) {
		return core.Newf(core.KindValidation, "_id is immutable")
	}
	return nil
}

func (h *CollectionHandle) ReplaceOne(ctx context.Context, filter *Filter, replacement core.Document) (WriteResult, error) {
	return h.ReplaceOneWithOptions(ctx, filter, replacement, false, nil)
}

// ReplaceOneWithOptions atomically replaces the first matching document;
// upsert inserts replacement (inheriting a filter _id when omitted) when no
// document matches.
func (h *CollectionHandle) ReplaceOneWithOptions(ctx context.Context, filter *Filter, replacement core.Document, upsert bool, seed core.Document) (WriteResult, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.initialize(ctx); err != nil {
		return WriteResult{}, err
	}
	for attempt := 0; ; attempt++ {
		if err := contextError(ctx); err != nil {
			return WriteResult{}, err
		}
		rec, before, err := h.first(ctx, filter, security.ActionUpdate)
		if err != nil {
			return WriteResult{}, err
		}
		if before == nil {
			if !upsert {
				return WriteResult{}, nil
			}
			after := replacement.Clone()
			if after == nil {
				after = core.Document{}
			}
			if _, ok := codec.Get(after, "_id"); !ok {
				if id, ok := filterID(filter); ok {
					after = append(after, core.Field{Key: "_id", Value: id.Clone()})
				} else if seed != nil {
					if id, ok := codec.Get(seed, "_id"); ok {
						after = append(after, core.Field{Key: "_id", Value: id.Clone()})
					}
				}
			}
			id, err := h.insert(ctx, after)
			if err != nil {
				return WriteResult{}, err
			}
			return WriteResult{UpsertedID: &id}, nil
		}
		after := replacement.Clone()
		if after == nil {
			after = core.Document{}
		}
		if _, ok := codec.Get(after, "_id"); !ok {
			id, _ := codec.Get(before, "_id")
			after = append(after, core.Field{Key: "_id", Value: id.Clone()})
		}
		if err = preserveID(before, after); err != nil {
			return WriteResult{}, err
		}
		if h.documentsEqual(before, after) {
			return WriteResult{MatchedCount: 1}, nil
		}
		change, err := h.write(ctx, rec.DocID, before, after)
		if err != nil {
			if core.IsKind(err, core.KindConflict) && attempt+1 < maxOCCAttempts {
				continue
			}
			return WriteResult{}, err
		}
		return WriteResult{MatchedCount: 1, ModifiedCount: 1}, h.notify(change)
	}
}

type WriteOperation uint8

const (
	WriteInsert WriteOperation = iota
	WriteUpdate
	WriteReplace
	WriteDelete
)

type WriteModel struct {
	Operation WriteOperation
	Document  core.Document
	Filter    *Filter
	Update    *UpdateSpec
	Upsert    bool
	Seed      core.Document
}

type BulkResult struct {
	Result WriteResult
	Error  error
}

// BulkWrite sends each statement through the same authorization and mutation
// paths as a standalone call. In ordered mode the first failure ends the batch.
func (h *CollectionHandle) BulkWrite(ctx context.Context, models []WriteModel, ordered bool) []BulkResult {
	result := make([]BulkResult, 0, len(models))
	for _, model := range models {
		var r BulkResult
		switch model.Operation {
		case WriteInsert:
			id, err := h.InsertOne(ctx, model.Document)
			r.Error = err
			if err == nil {
				r.Result.InsertedIDs = []core.Value{id}
			}
		case WriteUpdate:
			r.Result, r.Error = h.UpdateOneWithOptions(ctx, model.Filter, model.Update, model.Upsert, model.Seed)
		case WriteReplace:
			r.Result, r.Error = h.ReplaceOneWithOptions(ctx, model.Filter, model.Document, model.Upsert, model.Seed)
		case WriteDelete:
			r.Result, r.Error = h.DeleteOne(ctx, model.Filter)
		default:
			r.Error = core.Newf(core.KindValidation, "unknown write operation %d", model.Operation)
		}
		result = append(result, r)
		if ordered && r.Error != nil {
			break
		}
	}
	return result
}
