package doc

import (
	"context"
	"errors"
	"io"
	"math"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/security"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/storage"
)

type FindOptions struct {
	Projection   string
	Sort         string
	Skip         uint64
	Limit        uint64
	BatchSize    uint32
	SingleBatch  bool
	AllowDiskUse bool
	MaxTimeMS    uint64
}

type WriteResult struct {
	MatchedCount  uint64
	ModifiedCount uint64
	UpsertedID    *core.Value
	InsertedIDs   []core.Value
	DeletedCount  uint64
}

type Cursor interface {
	Next(context.Context) (core.Document, bool, error)
	Close() error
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
	Policy    PolicyHook
	Validator *Validator
	Schema    *SchemaRegistry
	Oplog     OplogHook
}

type CollectionStore interface {
	ScanDocs(string, storage.SnapshotTS, func(storage.DocRecord) error) error
	PutDoc(string, *core.DocID, []byte, uint64) (core.DocID, error)
	DeleteDoc(string, core.DocID, uint64) (bool, error)
}

// CollectionHandle is shared by callers of a collection. It serializes
// read-modify-write operations against that collection's primary index.
type CollectionHandle struct {
	Name  string
	Store CollectionStore
	Hooks Hooks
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

func documentField(d core.Document, key string) (core.Value, bool) {
	for _, f := range d {
		if f.Key == key {
			return f.Value, true
		}
	}
	return core.Value{}, false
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
		document, err := codec.DecodeBSON(r.Bytes)
		if err != nil {
			return err
		}
		id, ok := documentField(document, "_id")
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

func (h *CollectionHandle) InsertOne(ctx context.Context, d core.Document) (core.Value, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.insert(ctx, d)
}

func (h *CollectionHandle) insert(ctx context.Context, d core.Document) (core.Value, error) {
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
	id, ok := documentField(d, "_id")
	if !ok {
		id = core.Value{Kind: core.KindObjectIDValue, OID: core.NewObjectID()}
		d = append(d, core.Field{Key: "_id", Value: id})
	}
	if id.Kind == core.KindArray || id.Kind == core.KindRegex {
		return core.Value{}, core.Newf(core.KindValidation, "invalid _id value")
	}
	hash := core.HashValue(id)
	for _, other := range h.primary[hash] {
		if core.EqualBSON(other.id, id) {
			return core.Value{}, core.Newf(core.KindDuplicateKey, "duplicate _id")
		}
	}
	if h.nextID == math.MaxUint64 {
		return core.Value{}, core.Newf(core.KindStorageFull, "DocID space exhausted")
	}
	h.nextID++
	did := h.nextID
	change, err := h.write(ctx, did, nil, d)
	if err != nil {
		return core.Value{}, err
	}
	h.primary[hash] = append(h.primary[hash], primaryDoc{id.Clone(), did})
	return id, h.notify(change)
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
	apply := func() error {
		if err := contextError(ctx); err != nil {
			return err
		}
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
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.Store == nil {
		return nil, core.Newf(core.KindValidation, "collection has no document store")
	}
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	policy, err := h.AuthorizedFilter(ctx, filter, security.ActionFind)
	if err != nil {
		return nil, err
	}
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
	next, err := h.recordsAfter(storage.SnapshotTS(h.version), 0)
	if err != nil {
		return nil, err
	}
	cursor := &findCursor{handle: h, read: next, filter: policy, projection: projection, skip: opts.Skip, limit: opts.Limit}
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

type findCursor struct {
	handle                *CollectionHandle
	read                  func() (storage.DocRecord, error)
	filter                *Filter
	projection            *Projection
	deadline              time.Time
	skip, limit, returned uint64
	sorted                []core.Document
	closed                bool
}

func (c *findCursor) match(ctx context.Context) (core.Document, bool, error) {
	for {
		if err := contextError(ctx); err != nil {
			return nil, false, err
		}
		if !c.deadline.IsZero() && time.Now().After(c.deadline) {
			return nil, false, core.Newf(core.KindTimeout, "find deadline exceeded")
		}
		if c.read == nil {
			if len(c.sorted) == 0 {
				return nil, false, nil
			}
			d := c.sorted[0]
			c.sorted[0] = nil
			c.sorted = c.sorted[1:]
			return d, true, nil
		}
		r, err := c.read()
		if errors.Is(err, io.EOF) {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		d, err := codec.DecodeBSON(r.Bytes)
		if err == nil {
			d, err = c.handle.upcast(d)
		}
		if err != nil {
			return nil, false, err
		}
		ok, err := c.filter.Match(d)
		if err != nil || ok {
			return d, ok, err
		}
	}
}

func (c *findCursor) Next(ctx context.Context) (core.Document, bool, error) {
	if c.closed {
		return nil, false, nil
	}
	if c.limit != 0 && c.returned == c.limit {
		_ = c.Close()
		return nil, false, nil
	}
	for {
		d, ok, err := c.match(ctx)
		if err != nil || !ok {
			_ = c.Close()
			return nil, false, err
		}
		if c.skip != 0 {
			c.skip--
			continue
		}
		if c.projection != nil {
			d, err = c.projection.Apply(d)
			if err != nil {
				_ = c.Close()
				return nil, false, err
			}
		}
		c.returned++
		return d, true, nil
	}
}

func (c *findCursor) Close() error { c.closed = true; c.read = nil; c.sorted = nil; return nil }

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
	filter, err := h.AuthorizedFilter(ctx, filter, action)
	if err != nil {
		return storage.DocRecord{}, nil, err
	}
	next, err := h.recordsAfter(storage.SnapshotTS(math.MaxUint64), 0)
	if err != nil {
		return storage.DocRecord{}, nil, err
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
		document, err := codec.DecodeBSON(rec.Bytes)
		if err == nil {
			document, err = h.upcast(document)
		}
		if err != nil {
			return storage.DocRecord{}, nil, err
		}
		ok, err := filter.Match(document)
		if err != nil || ok {
			return rec, document, err
		}
	}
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
	rec, before, err := h.first(ctx, filter, security.ActionUpdate)
	if err != nil {
		return WriteResult{}, err
	}
	if before == nil {
		if !upsert {
			return WriteResult{}, nil
		}
		after := seed.Clone()
		if after == nil {
			after = core.Document{}
		}
		if _, _, err = spec.Apply(&after, UpdateOptions{Upsert: true}); err != nil {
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
	if err != nil || !modified {
		return WriteResult{MatchedCount: 1}, err
	}
	a, _ := documentField(before, "_id")
	b, ok := documentField(after, "_id")
	if !ok || !core.EqualBSON(a, b) {
		return WriteResult{}, core.Newf(core.KindValidation, "_id is immutable")
	}
	change, err := h.write(ctx, rec.DocID, before, after)
	if err != nil {
		return WriteResult{}, err
	}
	return WriteResult{MatchedCount: 1, ModifiedCount: 1}, h.notify(change)
}

func (h *CollectionHandle) DeleteOne(ctx context.Context, filter *Filter) (WriteResult, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.initialize(ctx); err != nil {
		return WriteResult{}, err
	}
	rec, before, err := h.first(ctx, filter, security.ActionRemove)
	if err != nil || before == nil {
		return WriteResult{}, err
	}
	change, err := h.write(ctx, rec.DocID, before, nil)
	if err != nil {
		return WriteResult{}, err
	}
	id, _ := documentField(before, "_id")
	hash := core.HashValue(id)
	list := h.primary[hash]
	for i, e := range list {
		if e.docID == rec.DocID {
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
	return WriteResult{DeletedCount: 1}, h.notify(change)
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
