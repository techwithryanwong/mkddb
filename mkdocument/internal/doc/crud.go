package doc

import (
	"context"
	"errors"
	"io"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// maxOCCAttempts bounds retry loops for optimistic-concurrency conflicts.
const maxOCCAttempts = 8

type FindOptions struct {
	Projection string
	// SelectFields restricts BSON decoding to these top-level fields (plus
	// _id). Nil decodes the full document.
	SelectFields map[string]bool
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
	// ReuseDoc lets the cursor reuse one document buffer across rows; callers
	// must consume each document before requesting the next one.
	ReuseDoc bool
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
	// DirtyPaths lists the fields modified by an update. Index maintenance
	// uses it to skip indexes whose key paths are unaffected; nil means all
	// index keys must be recomputed.
	DirtyPaths []codec.Path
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

const writeStripes = 64

type CollectionStore interface {
	GetDoc(string, core.DocID, storage.SnapshotTS) (storage.DocRecord, bool, error)
	ScanDocs(string, storage.SnapshotTS, func(storage.DocRecord) error) error
	PutDoc(string, *core.DocID, []byte, uint64) (core.DocID, error)
	DeleteDoc(string, core.DocID, uint64) (bool, error)
}

// CollectionHandle is shared by callers of a collection. Reads are lock-free
// apart from short metadata lookups; writes apply MVCC visibility and
// per-document striped locks so independent documents proceed concurrently.
type CollectionHandle struct {
	Name       string
	Store      CollectionStore
	Hooks      Hooks
	TimeSeries *TimeSeriesCollection
	// Commit records the mutation ahead of the store write when configured.
	Commit func(DocumentChange, []byte) error
	// CommitCtx is the context-aware variant used by the server so a write
	// command can batch WAL appends/fsyncs across documents.
	CommitCtx  func(context.Context, DocumentChange, []byte) error
	mu         sync.RWMutex
	ready      bool
	nextID     core.DocID
	primary    map[string]core.DocID
	primaryOID oidMap
	fieldMu    sync.Mutex
	fields     atomic.Pointer[map[string]struct{}]

	stripes [writeStripes]sync.Mutex

	// verMu protects version allocation and the pending set used to compute a
	// consistent read snapshot (min in-flight version - 1).
	verMu   sync.Mutex
	version uint64
	pending map[uint64]struct{}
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
	primary := make(map[string]core.DocID)
	var primaryOID oidMap
	fields := make(map[string]struct{})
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
		for _, f := range document {
			fields[f.Key] = struct{}{}
		}
		id, ok := codec.Get(document, "_id")
		if !ok {
			return core.Newf(core.KindCorrupt, "document %d has no _id", r.DocID)
		}
		if id.Kind == core.KindObjectIDValue {
			if _, exists := primaryOID.Get(id.OID); exists {
				return core.Newf(core.KindCorrupt, "duplicate persisted _id")
			}
			primaryOID.Set(id.OID, r.DocID)
		} else {
			key := core.CanonicalKey(id)
			if _, exists := primary[key]; exists {
				return core.Newf(core.KindCorrupt, "duplicate persisted _id")
			}
			primary[key] = r.DocID
		}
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
	h.primary, h.primaryOID, h.nextID, h.version, h.ready = primary, primaryOID, last, version, true
	h.fields.Store(&fields)
	return nil
}

func (h *CollectionHandle) ensureReady(ctx context.Context) error {
	if h.TimeSeries != nil {
		return nil
	}
	h.mu.RLock()
	ready := h.ready
	h.mu.RUnlock()
	if ready {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ready {
		return nil
	}
	return h.initialize(ctx)
}

func (h *CollectionHandle) stripeForValue(id core.Value) *sync.Mutex {
	return &h.stripes[core.HashValue(id)%writeStripes]
}

func (h *CollectionHandle) stripeForDocID(id core.DocID) *sync.Mutex {
	return &h.stripes[uint64(id)%writeStripes]
}

func (h *CollectionHandle) allocVersion() (uint64, error) {
	h.verMu.Lock()
	defer h.verMu.Unlock()
	if h.version == math.MaxUint64 {
		return 0, core.Newf(core.KindStorageFull, "document version exhausted")
	}
	h.version = max(h.version+1, uint64(time.Now().UnixNano()))
	if h.pending == nil {
		h.pending = make(map[uint64]struct{})
	}
	h.pending[h.version] = struct{}{}
	return h.version, nil
}

func (h *CollectionHandle) finishVersion(version uint64) {
	h.verMu.Lock()
	delete(h.pending, version)
	h.verMu.Unlock()
}

// snapshotVersion returns the largest version at or below which every
// allocated write has finished applying to storage and indexes.
func (h *CollectionHandle) snapshotVersion() uint64 {
	h.verMu.Lock()
	defer h.verMu.Unlock()
	if len(h.pending) == 0 {
		return h.version
	}
	minPending := uint64(math.MaxUint64)
	for v := range h.pending {
		if v < minPending {
			minPending = v
		}
	}
	if minPending == 0 {
		return 0
	}
	return minPending - 1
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
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.lookupPrimaryLocked(id)
}

func (h *CollectionHandle) lookupPrimaryLocked(id core.Value) (core.DocID, bool) {
	if id.Kind == core.KindObjectIDValue {
		return h.primaryOID.Get(id.OID)
	}
	docID, ok := h.primary[core.CanonicalKey(id)]
	return docID, ok
}

func (h *CollectionHandle) addPrimary(id core.Value, docID core.DocID) {
	if id.Kind == core.KindObjectIDValue {
		h.mu.Lock()
		h.primaryOID.Set(id.OID, docID)
		h.mu.Unlock()
		return
	}
	key := core.CanonicalKey(id)
	h.mu.Lock()
	if h.primary == nil {
		h.primary = make(map[string]core.DocID)
	}
	h.primary[key] = docID
	h.mu.Unlock()
}

func (h *CollectionHandle) nextDocID() (core.DocID, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.nextID == math.MaxUint64 {
		return 0, core.Newf(core.KindStorageFull, "DocID space exhausted")
	}
	h.nextID++
	return h.nextID, nil
}

func (h *CollectionHandle) removePrimary(id core.Value, docID core.DocID) {
	if id.Kind == core.KindObjectIDValue {
		h.mu.Lock()
		if cur, ok := h.primaryOID.Get(id.OID); ok && cur == docID {
			h.primaryOID.Delete(id.OID)
		}
		h.mu.Unlock()
		return
	}
	key := core.CanonicalKey(id)
	h.mu.Lock()
	if cur, ok := h.primary[key]; ok && cur == docID {
		delete(h.primary, key)
	}
	h.mu.Unlock()
}

// noteDocumentFields records top-level field names seen in stored documents so
// filters on a never-present field can short-circuit without scanning.
func (h *CollectionHandle) noteDocumentFields(document core.Document) {
	if document == nil {
		return
	}
	cur := h.fields.Load()
	if cur != nil {
		all := true
		for _, f := range document {
			if _, ok := (*cur)[f.Key]; !ok {
				all = false
				break
			}
		}
		if all {
			return
		}
	}
	h.fieldMu.Lock()
	defer h.fieldMu.Unlock()
	cur = h.fields.Load()
	next := make(map[string]struct{}, len(document)+8)
	if cur != nil {
		for k := range *cur {
			next[k] = struct{}{}
		}
	}
	for _, f := range document {
		next[f.Key] = struct{}{}
	}
	h.fields.Store(&next)
}

func predicateImpossibleOnMissing(v core.Value) bool {
	if v.Kind == core.KindNull {
		return false
	}
	if v.Kind == core.KindDocument && isOperatorDoc(v.Doc) {
		if len(v.Doc) == 0 {
			return false
		}
		for _, op := range v.Doc {
			switch op.Key {
			case "$eq":
				if op.Value.Kind == core.KindNull {
					return false
				}
			case "$gt", "$gte", "$lt", "$lte":
				if op.Value.Kind == core.KindNull {
					return false
				}
			case "$in":
				if op.Value.Kind != core.KindArray || len(op.Value.Array) == 0 {
					return false
				}
				for _, e := range op.Value.Array {
					if e.Kind == core.KindNull {
						return false
					}
				}
			default:
				return false
			}
		}
		return true
	}
	return true
}

func filterRequiresAbsentField(document core.Document, hasField func(string) bool) bool {
	for _, f := range document {
		if f.Key == "$and" && f.Value.Kind == core.KindArray {
			for _, el := range f.Value.Array {
				if el.Kind == core.KindDocument && filterRequiresAbsentField(el.Doc, hasField) {
					return true
				}
			}
			continue
		}
		if len(f.Key) == 0 || f.Key[0] == '$' {
			continue
		}
		top := f.Key
		if i := strings.IndexByte(top, '.'); i >= 0 {
			top = top[:i]
		}
		if hasField(top) {
			continue
		}
		if predicateImpossibleOnMissing(f.Value) {
			return true
		}
	}
	return false
}

func (h *CollectionHandle) filterImpossible(filter *Filter) bool {
	if filter == nil || filter.FilterDoc == nil || len(*filter.FilterDoc) == 0 {
		return false
	}
	fields := h.fields.Load()
	if fields == nil {
		return false
	}
	return filterRequiresAbsentField(*filter.FilterDoc, func(name string) bool {
		_, ok := (*fields)[name]
		return ok
	})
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

// filterIDValue returns the equality _id predicate from either a parsed or
// document-compiled filter.
func filterIDValue(filter *Filter) (core.Value, bool) {
	if id, ok := filterID(filter); ok {
		return id, true
	}
	if filter != nil && filter.FilterDoc != nil {
		if preds := extractFieldPredicates(*filter.FilterDoc); preds["_id"] != nil && len(preds["_id"].Eq) == 1 {
			return preds["_id"].Eq[0], true
		}
	}
	return core.Value{}, false
}

// lockLoadByID acquires the document stripe for idVal and reloads the latest
// document, verifying the authorized filter. The caller must unlock stripe
// when it is non-nil.
func (h *CollectionHandle) lockLoadByID(ctx context.Context, idVal core.Value, authorized *Filter) (*sync.Mutex, storage.DocRecord, core.Document, bool, error) {
	stripe := h.stripeForValue(idVal)
	stripe.Lock()
	docID, ok := h.lookupPrimary(idVal)
	if !ok {
		return stripe, storage.DocRecord{}, nil, false, nil
	}
	rec, doc, found, err := h.reloadLatest(ctx, docID)
	if err != nil {
		stripe.Unlock()
		return nil, storage.DocRecord{}, nil, false, err
	}
	if !found {
		return stripe, rec, nil, false, nil
	}
	matched, err := authorized.Match(doc)
	if err != nil {
		stripe.Unlock()
		return nil, storage.DocRecord{}, nil, false, err
	}
	if !matched {
		return stripe, rec, nil, false, nil
	}
	return stripe, rec, doc, true, nil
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
	if _, ok := reader.(SecondaryEntryReader); ok {
		entries, err := h.lookupPlanEntries(reader, plan, preds, snapshot, false)
		if err != nil {
			return nil, err
		}
		refs := filterSecondaryEntries(entries, plan, preds)
		return h.refsToRecordReaderLazy(dedupDocRefs(refs), snapshot), nil
	}
	var refs []SecondaryDocRef
	var err error
	switch {
	case len(plan.InBounds) > 0:
		for _, b := range plan.InBounds {
			var hits []SecondaryDocRef
			hits, err = reader.SecondaryLookupRange(plan.Index.Name, b.Lo, b.Hi)
			if err != nil {
				return nil, err
			}
			refs = append(refs, hits...)
		}
	case plan.Values != nil:
		refs, err = reader.SecondaryLookupEq(plan.Index.Name, plan.Values)
		if err != nil {
			return nil, err
		}
	case plan.Range || len(plan.Lo) > 0 || len(plan.Hi) > 0:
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

// expandGapBounds splits a range scan over an unconstrained middle/leading key
// into one constrained range per distinct value when that key has low
// cardinality (for example level in (service, level, ts)). Lexicographic range
// bounds alone cannot constrain a trailing ts range when an earlier key is
// MinKey..MaxKey; branching restores index selectivity without fetching docs.
func (h *CollectionHandle) expandGapBounds(reader SecondaryIndexReader, plan *secondaryPlan, preds map[string]*secondaryPred, snapshot storage.SnapshotTS) []secondaryBounds {
	rdr, ok := reader.(RangeDistinctIndexReader)
	if !ok || len(plan.Index.Keys) == 0 {
		return nil
	}
	meaningful := func(p *secondaryPred) bool {
		return p != nil && (len(p.Eq) > 0 || p.Range)
	}
	last := -1
	for i, k := range plan.Index.Keys {
		if meaningful(preds[k.Path]) {
			last = i
		}
	}
	if last <= 0 {
		return nil
	}
	var gaps []int
	for i := 0; i < last; i++ {
		if !meaningful(preds[plan.Index.Keys[i].Path]) {
			gaps = append(gaps, i)
		}
	}
	if len(gaps) == 0 {
		return nil
	}
	branches := []secondaryBounds{{
		Lo: append([]core.Value(nil), plan.Lo...),
		Hi: append([]core.Value(nil), plan.Hi...),
	}}
	const maxBranches = 64
	for _, gap := range gaps {
		vals, ok, err := rdr.DistinctFieldValuesInRange(plan.Index.Name, gap, plan.Lo, plan.Hi, uint64(snapshot), maxBranches)
		if err != nil || !ok || len(vals) == 0 || len(branches)*len(vals) > maxBranches {
			return nil
		}
		next := make([]secondaryBounds, 0, len(branches)*len(vals))
		for _, b := range branches {
			for _, v := range vals {
				lo := append([]core.Value(nil), b.Lo...)
				hi := append([]core.Value(nil), b.Hi...)
				lo[gap], hi[gap] = v, v
				next = append(next, secondaryBounds{Lo: lo, Hi: hi})
			}
		}
		branches = next
	}
	return branches
}

func (h *CollectionHandle) lookupPlanEntries(reader SecondaryIndexReader, plan *secondaryPlan, preds map[string]*secondaryPred, snapshot storage.SnapshotTS, decodeKeys bool) ([]SecondaryDocEntry, error) {
	entryReader, ok := reader.(SecondaryEntryReader)
	if !ok {
		return nil, nil
	}
	var constraints []SecondaryKeyConstraint
	if creader, ok := reader.(ConstrainedEntryReader); ok {
		for i, kf := range plan.Index.Keys {
			p := preds[kf.Path]
			if p == nil || (len(p.Eq) == 0 && !p.Range) {
				continue
			}
			constraints = append(constraints, SecondaryKeyConstraint{
				Field: i, Eq: p.Eq, Range: p.Range,
				Low: p.Low, High: p.High, HasLow: p.HasLow, HasHigh: p.HasHigh,
				LowStrict: p.LowStrict, HighStrict: p.HighStrict,
			})
		}
		var entries []SecondaryDocEntry
		lookupRange := func(lo, hi []core.Value) error {
			var hits []SecondaryDocEntry
			var err error
			if creader != nil {
				hits, err = creader.SecondaryLookupRangeEntriesConstrained(plan.Index.Name, lo, hi, uint64(snapshot), constraints, decodeKeys)
			} else {
				hits, err = entryReader.SecondaryLookupRangeEntries(plan.Index.Name, lo, hi, uint64(snapshot))
			}
			if err != nil {
				return err
			}
			entries = append(entries, hits...)
			return nil
		}
		var err error
		switch {
		case len(plan.InBounds) > 0:
			for _, b := range plan.InBounds {
				if err := lookupRange(b.Lo, b.Hi); err != nil {
					return nil, err
				}
			}
		case plan.Values != nil:
			if creader != nil {
				entries, err = creader.SecondaryLookupEqEntriesConstrained(plan.Index.Name, plan.Values, uint64(snapshot), constraints, decodeKeys)
			} else {
				entries, err = entryReader.SecondaryLookupEqEntries(plan.Index.Name, plan.Values, uint64(snapshot))
			}
		case plan.Range || len(plan.Lo) > 0 || len(plan.Hi) > 0:
			branches := h.expandGapBounds(reader, plan, preds, snapshot)
			if len(branches) > 0 {
				for _, b := range branches {
					if lerr := lookupRange(b.Lo, b.Hi); lerr != nil {
						return nil, lerr
					}
				}
				break
			}
			if err = lookupRange(plan.Lo, plan.Hi); err != nil {
				return nil, err
			}
		default:
			if creader != nil {
				entries, err = creader.SecondaryLookupEqEntriesConstrained(plan.Index.Name, plan.Values, uint64(snapshot), constraints, decodeKeys)
			} else {
				entries, err = entryReader.SecondaryLookupEqEntries(plan.Index.Name, plan.Values, uint64(snapshot))
			}
		}
		return entries, err
	}
	var entries []SecondaryDocEntry
	lookupRangeOld := func(lo, hi []core.Value) error {
		hits, err := entryReader.SecondaryLookupRangeEntries(plan.Index.Name, lo, hi, uint64(snapshot))
		if err != nil {
			return err
		}
		entries = append(entries, hits...)
		return nil
	}
	var err error
	switch {
	case len(plan.InBounds) > 0:
		for _, b := range plan.InBounds {
			if err := lookupRangeOld(b.Lo, b.Hi); err != nil {
				return nil, err
			}
		}
	case plan.Values != nil:
		entries, err = entryReader.SecondaryLookupEqEntries(plan.Index.Name, plan.Values, uint64(snapshot))
	case plan.Range || len(plan.Lo) > 0 || len(plan.Hi) > 0:
		if err = lookupRangeOld(plan.Lo, plan.Hi); err != nil {
			return nil, err
		}
	default:
		entries, err = entryReader.SecondaryLookupEqEntries(plan.Index.Name, plan.Values, uint64(snapshot))
	}
	return entries, err
}

func (h *CollectionHandle) orderedIndexNext(reader SecondaryIndexReader, filterDoc core.Document, snapshot storage.SnapshotTS, sortSpec *SortSpec, limit int) (func() (storage.DocRecord, error), error) {
	oc, ok := reader.(OrderedConstrainedEntryReader)
	if !ok || sortSpec == nil || len(sortSpec.Keys) == 0 {
		return nil, nil
	}
	preds := extractFieldPredicates(filterDoc)
	bestPlan := chooseSecondaryIndex(reader.SecondaryIndexes(), preds)
	if bestPlan == nil {
		return nil, nil
	}
	for _, idx := range reader.SecondaryIndexes() {
		if idx.Name != bestPlan.Index.Name {
			continue
		}
		if idx.Kind == "text" || idx.Kind == "hash" || len(idx.Keys) == 0 {
			continue
		}
		if !partialIndexUsable(idx.PartialFilter, preds) {
			continue
		}
		pos := -1
		for i, k := range idx.Keys {
			if k.Path == sortSpec.Keys[0].Path {
				pos = i
				break
			}
		}
		if pos < 0 {
			continue
		}
		if pos+len(sortSpec.Keys) > len(idx.Keys) {
			continue
		}
		eqPrefix := true
		for i := 0; i < pos; i++ {
			p := preds[idx.Keys[i].Path]
			if p == nil || len(p.Eq) != 1 {
				eqPrefix = false
				break
			}
		}
		if !eqPrefix {
			continue
		}
		same, rev := true, true
		for j, sk := range sortSpec.Keys {
			ik := idx.Keys[pos+j]
			if ik.Path != sk.Path {
				same, rev = false, false
				break
			}
			desc := sk.Dir < 0
			if ik.Desc != desc {
				same = false
			}
			if ik.Desc == desc {
				rev = false
			}
		}
		if !same && !rev {
			continue
		}
		plan := matchSecondaryIndex(idx, preds)
		if plan == nil || len(plan.InBounds) > 0 {
			continue
		}
		var constraints []SecondaryKeyConstraint
		for i, kf := range idx.Keys {
			p := preds[kf.Path]
			if p == nil || (len(p.Eq) == 0 && !p.Range) {
				continue
			}
			constraints = append(constraints, SecondaryKeyConstraint{
				Field: i, Eq: p.Eq, Range: p.Range,
				Low: p.Low, High: p.High, HasLow: p.HasLow, HasHigh: p.HasHigh,
				LowStrict: p.LowStrict, HighStrict: p.HighStrict,
			})
		}
		var entries []SecondaryDocEntry
		var err error
		if limit > 0 {
			if loc, ok := reader.(LimitedOrderedConstrainedEntryReader); ok {
				entries, err = loc.SecondaryLookupRangeEntriesConstrainedOrderedLimit(idx.Name, plan.Lo, plan.Hi, uint64(snapshot), constraints, false, rev, limit)
			} else {
				entries, err = oc.SecondaryLookupRangeEntriesConstrainedOrdered(idx.Name, plan.Lo, plan.Hi, uint64(snapshot), constraints, false, rev)
			}
		} else {
			entries, err = oc.SecondaryLookupRangeEntriesConstrainedOrdered(idx.Name, plan.Lo, plan.Hi, uint64(snapshot), constraints, false, rev)
		}
		if err != nil {
			return nil, err
		}
		if len(entries) == 0 {
			return eofRecordReader(), nil
		}
		refs := make([]SecondaryDocRef, 0, len(entries))
		var seen map[core.DocID]struct{}
		for _, e := range entries {
			if len(entries) > 1 {
				if seen == nil {
					seen = make(map[core.DocID]struct{}, len(entries))
				}
				if _, dup := seen[e.DocID]; dup {
					continue
				}
				seen[e.DocID] = struct{}{}
			}
			refs = append(refs, SecondaryDocRef{DocID: e.DocID, Version: e.Version})
		}
		return h.refsToRecordReaderLazy(refs, snapshot), nil
	}
	return nil, nil
}

// CountCoveredIndex counts simple-range filter matches from a covering index
// without decoding key values or materializing documents. It returns
// covered=false when the filter is not index-safe or no index covers it.
func (h *CollectionHandle) CountCoveredIndex(ctx context.Context, filterDoc core.Document) (uint64, bool, error) {
	if h.TimeSeries != nil {
		return 0, false, nil
	}
	if !filterIsSimpleRange(filterDoc) {
		return 0, false, nil
	}
	if err := h.ensureReady(ctx); err != nil {
		return 0, false, err
	}
	reader := h.Hooks.IndexRead
	if reader == nil {
		return 0, false, nil
	}
	if _, ok := reader.(SecondaryEntryReader); !ok {
		return 0, false, nil
	}
	preds := extractFieldPredicates(filterDoc)
	if len(preds) == 0 {
		return 0, false, nil
	}
	plan := chooseCoveringIndex(reader.SecondaryIndexes(), preds, nil)
	if plan == nil {
		return 0, false, nil
	}
	snapshot := storage.SnapshotTS(h.snapshotVersion())
	entries, err := h.lookupPlanEntries(reader, plan, preds, snapshot, false)
	if err != nil {
		return 0, false, err
	}
	if len(entries) == 0 {
		return 0, true, nil
	}
	seen := make(map[core.DocID]struct{}, len(entries))
	for _, e := range entries {
		seen[e.DocID] = struct{}{}
	}
	return uint64(len(seen)), true, nil
}

// CoveringIndexPlan returns the covering index name, encoded search bounds,
// raw-byte key constraints, key field descriptors and snapshot for filterDoc
// and requiredPaths. It returns covered=false when no index covers both.
func (h *CollectionHandle) CoveringIndexPlan(ctx context.Context, filterDoc core.Document, requiredPaths []string) (string, []core.Value, []core.Value, []SecondaryKeyConstraint, []SecondaryKeyField, uint64, bool, error) {
	if h.TimeSeries != nil {
		return "", nil, nil, nil, nil, 0, false, nil
	}
	if err := h.ensureReady(ctx); err != nil {
		return "", nil, nil, nil, nil, 0, false, err
	}
	reader := h.Hooks.IndexRead
	if reader == nil {
		return "", nil, nil, nil, nil, 0, false, nil
	}
	if _, ok := reader.(SecondaryEntryReader); !ok {
		return "", nil, nil, nil, nil, 0, false, nil
	}
	preds := extractFieldPredicates(filterDoc)
	plan := chooseCoveringIndex(reader.SecondaryIndexes(), preds, requiredPaths)
	if plan == nil || len(plan.InBounds) > 0 {
		return "", nil, nil, nil, nil, 0, false, nil
	}
	var constraints []SecondaryKeyConstraint
	for i, kf := range plan.Index.Keys {
		p := preds[kf.Path]
		if p == nil || (len(p.Eq) == 0 && !p.Range) {
			continue
		}
		constraints = append(constraints, SecondaryKeyConstraint{
			Field: i, Eq: p.Eq, Range: p.Range,
			Low: p.Low, High: p.High, HasLow: p.HasLow, HasHigh: p.HasHigh,
			LowStrict: p.LowStrict, HighStrict: p.HighStrict,
		})
	}
	return plan.Index.Name, plan.Lo, plan.Hi, constraints, plan.Index.Keys, uint64(h.snapshotVersion()), true, nil
}

// ScanCoveredIndex entries for an index that covers all filter paths plus the
// required paths. It returns decoded key values aligned with info.Keys, and
// false when no covering index exists or the index is multikey (fanout would
// duplicate documents for a scalar group).
func (h *CollectionHandle) ScanCoveredIndex(ctx context.Context, filterDoc core.Document, requiredPaths []string) (SecondaryIndexInfo, [][]core.Value, bool, error) {
	if h.TimeSeries != nil {
		return SecondaryIndexInfo{}, nil, false, nil
	}
	if err := h.ensureReady(ctx); err != nil {
		return SecondaryIndexInfo{}, nil, false, err
	}
	reader := h.Hooks.IndexRead
	if reader == nil {
		return SecondaryIndexInfo{}, nil, false, nil
	}
	if _, ok := reader.(SecondaryEntryReader); !ok {
		return SecondaryIndexInfo{}, nil, false, nil
	}
	preds := extractFieldPredicates(filterDoc)
	plan := chooseCoveringIndex(reader.SecondaryIndexes(), preds, requiredPaths)
	if plan == nil {
		return SecondaryIndexInfo{}, nil, false, nil
	}
	snapshot := storage.SnapshotTS(h.snapshotVersion())
	entries, err := h.lookupPlanEntries(reader, plan, preds, snapshot, true)
	if err != nil || entries == nil {
		return SecondaryIndexInfo{}, nil, false, err
	}
	seen := make(map[core.DocID]struct{}, len(entries))
	out := make([][]core.Value, 0, len(entries))
	for _, e := range entries {
		if len(e.Key) != len(plan.Index.Keys) {
			return SecondaryIndexInfo{}, nil, false, nil
		}
		if _, dup := seen[e.DocID]; dup {
			return SecondaryIndexInfo{}, nil, false, nil
		}
		seen[e.DocID] = struct{}{}
		ok := true
		for i, kf := range plan.Index.Keys {
			if p := preds[kf.Path]; p != nil && !predMatchesKeyValue(p, e.Key[i]) {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}
		out = append(out, e.Key)
	}
	return plan.Index, out, true, nil
}

// refsToRecordReaderLazy fetches matching documents only as the cursor
// consumes them. Reference slices can be large (tenant-prefix scans) and the
// caller may stop early via $limit or a sort limit.
func (h *CollectionHandle) refsToRecordReaderLazy(refs []SecondaryDocRef, snapshot storage.SnapshotTS) func() (storage.DocRecord, error) {
	i := 0
	into, hasInto := h.Store.(interface {
		GetDocInto(string, core.DocID, storage.SnapshotTS, []byte, []byte) (storage.DocRecord, bool, error)
	})
	var buf, scratch []byte
	if hasInto {
		buf = make([]byte, 32*1024)
		scratch = make([]byte, 4096)
	}
	return func() (storage.DocRecord, error) {
		for i < len(refs) {
			r := refs[i]
			i++
			if hasInto {
				rec, found, err := into.GetDocInto(h.Name, r.DocID, snapshot, buf, scratch)
				if err != nil {
					return storage.DocRecord{}, err
				}
				if !found || rec.Deleted {
					continue
				}
				return rec, nil
			}
			rec, found, err := h.Store.GetDoc(h.Name, r.DocID, snapshot)
			if err != nil {
				return storage.DocRecord{}, err
			}
			if !found || rec.Deleted {
				continue
			}
			return rec, nil
		}
		return storage.DocRecord{}, io.EOF
	}
}

func (h *CollectionHandle) refsToRecordReaderPreserveOrder(refs []SecondaryDocRef, snapshot storage.SnapshotTS) (func() (storage.DocRecord, error), error) {
	seen := make(map[core.DocID]struct{}, len(refs))
	into, hasInto := h.Store.(docIntoStore)
	var bufp, scratchp *[]byte
	if hasInto {
		bufp = docReadBufPool.Get().(*[]byte)
		scratchp = docScratchPool.Get().(*[]byte)
	}
	released := false
	release := func() {
		if hasInto && !released {
			released = true
			docReadBufPool.Put(bufp)
			docScratchPool.Put(scratchp)
		}
	}
	i := 0
	return func() (storage.DocRecord, error) {
		for i < len(refs) {
			r := refs[i]
			i++
			if _, ok := seen[r.DocID]; ok {
				continue
			}
			seen[r.DocID] = struct{}{}
			var rec storage.DocRecord
			var found bool
			var err error
			if hasInto {
				rec, found, err = into.GetDocInto(h.Name, r.DocID, snapshot, *bufp, *scratchp)
			} else {
				rec, found, err = h.Store.GetDoc(h.Name, r.DocID, snapshot)
			}
			if err != nil {
				release()
				return storage.DocRecord{}, err
			}
			if !found || rec.Deleted {
				continue
			}
			return rec, nil
		}
		release()
		return storage.DocRecord{}, io.EOF
	}, nil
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
	return h.insert(ctx, d, false)
}

// InsertOwned inserts d when the caller transfers ownership of the decoded
// document. It avoids cloning input that protocol handlers already own and
// never mutated after decoding.
func (h *CollectionHandle) InsertOwned(ctx context.Context, d core.Document) (core.Value, error) {
	return h.insert(ctx, d, true)
}

// InsertMany inserts documents in slice order. On failure an ordered insert
// stops immediately; an unordered insert attempts the remaining documents and
// returns the first error alongside the inserted IDs.
func (h *CollectionHandle) InsertMany(ctx context.Context, docs []core.Document, orderedOpt ...bool) (WriteResult, error) {
	ordered := true
	if len(orderedOpt) > 0 {
		ordered = orderedOpt[0]
	}
	var result WriteResult
	var firstErr error
	for _, d := range docs {
		id, err := h.insert(ctx, d, false)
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

func (h *CollectionHandle) insert(ctx context.Context, d core.Document, owned bool) (core.Value, error) {
	if h.TimeSeries != nil {
		return h.TimeSeries.insert(ctx, d)
	}
	if err := contextError(ctx); err != nil {
		return core.Value{}, err
	}
	if err := h.ensureReady(ctx); err != nil {
		return core.Value{}, err
	}
	if !owned {
		// Inserts never mutate nested values; a shallow top-level copy is
		// enough to preserve the caller's document and avoids deep-cloning
		// every nested document/array/string. Reserve capacity for _id/_sv.
		if d == nil {
			d = make(core.Document, 0, 2)
		} else {
			cp := make(core.Document, len(d), len(d)+2)
			copy(cp, d)
			d = cp
		}
	} else if d == nil {
		d = make(core.Document, 0, 2)
	}
	id, ok := codec.Get(d, "_id")
	if !ok {
		id = core.Value{Kind: core.KindObjectIDValue, OID: core.NewObjectID()}
		d = append(d, core.Field{Key: "_id", Value: id})
	}
	if id.Kind == core.KindArray || id.Kind == core.KindRegex {
		return core.Value{}, core.Newf(core.KindValidation, "invalid _id value")
	}
	stripe := h.stripeForValue(id)
	stripe.Lock()
	defer stripe.Unlock()
	if _, duplicate := h.lookupPrimary(id); duplicate {
		return core.Value{}, core.Newf(core.KindDuplicateKey, "duplicate _id")
	}
	docID, err := h.nextDocID()
	if err != nil {
		return core.Value{}, err
	}
	var change DocumentChange
	for attempt := 0; ; attempt++ {
		change, err = h.write(ctx, docID, nil, d, nil)
		if err == nil {
			break
		}
		if !core.IsKind(err, core.KindConflict) || attempt+1 >= maxOCCAttempts {
			return core.Value{}, err
		}
	}
	h.addPrimary(id, docID)
	h.finishVersion(change.Version)
	return id, h.notify(change)
}

func (h *CollectionHandle) write(ctx context.Context, id core.DocID, before, after core.Document, dirty []codec.Path) (DocumentChange, error) {
	if err := contextError(ctx); err != nil {
		return DocumentChange{}, err
	}
	var data []byte
	if after != nil {
		version := uint32(1)
		if h.Hooks.Schema != nil {
			version = h.Hooks.Schema.Current()
		}
		after = setSchemaVersion(after, version)
		h.noteDocumentFields(after)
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
	ver, err := h.allocVersion()
	if err != nil {
		return DocumentChange{}, err
	}
	change := DocumentChange{Collection: h.Name, DocID: id, Version: ver, Before: before, After: after, DirtyPaths: dirty}
	if err := contextError(ctx); err != nil {
		h.finishVersion(ver)
		return DocumentChange{}, err
	}
	apply := func() error {
		if h.CommitCtx != nil {
			if err := h.CommitCtx(ctx, change, data); err != nil {
				return err
			}
		} else if h.Commit != nil {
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
			h.finishVersion(ver)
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
				h.finishVersion(ver)
				return DocumentChange{}, err
			}
		}
		if err := apply(); err != nil {
			h.finishVersion(ver)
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
	if h.Store == nil {
		return nil, core.Newf(core.KindValidation, "collection has no document store")
	}
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if err := h.ensureReady(ctx); err != nil {
		return nil, err
	}
	if opts.FilterDoc == nil && filter != nil && filter.FilterDoc != nil {
		opts.FilterDoc = filter.FilterDoc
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
	impossibleFilter := h.filterImpossible(policy) || h.filterImpossible(userFilter)
	var selectFields map[string]bool
	projFields := map[string]bool(nil)
	if projection != nil {
		if pf := projection.TopLevelIncludeFields(); pf != nil {
			projFields = pf
		}
	}
	if len(opts.SelectFields) > 0 || projFields != nil {
		selectFields = map[string]bool{"_id": true}
		for k := range opts.SelectFields {
			if top := topLevelField(k); top != "" {
				selectFields[top] = true
			}
		}
		for k := range projFields {
			selectFields[k] = true
		}
		for _, f := range policy.Fields() {
			if top := topLevelField(f); top != "" {
				selectFields[top] = true
			}
		}
		for _, k := range sortSpec.Keys {
			if top := topLevelField(k.Path); top != "" {
				selectFields[top] = true
			}
		}
	}
	snapshot := storage.SnapshotTS(h.snapshotVersion())
	var next func() (storage.DocRecord, error)
	sortSatisfied := false
	if impossibleFilter {
		next = eofRecordReader()
	} else {
		id, hasID := filterID(userFilter)
		if !hasID && userFilter != nil && userFilter.FilterDoc != nil {
			if preds := extractFieldPredicates(*userFilter.FilterDoc); preds["_id"] != nil && len(preds["_id"].Eq) == 1 {
				id, hasID = preds["_id"].Eq[0], true
			}
		}
		if hasID {
			next, err = h.indexLookupReader(id, snapshot)
		} else if reader := h.Hooks.IndexRead; reader != nil && opts.FilterDoc != nil {
			if !sortSpec.IsEmpty() && reader != nil {
				ordLimit := int(opts.Limit)
				if ordLimit > 0 && opts.Skip > 0 && opts.Skip < uint64(math.MaxInt32) {
					ordLimit += int(opts.Skip)
				}
				next, err = h.orderedIndexNext(reader, *opts.FilterDoc, snapshot, sortSpec, ordLimit)
				if err == nil && next != nil {
					sortSatisfied = true
				}
			}
			if next == nil && err == nil {
				next, err = h.secondaryLookupReader(reader, *opts.FilterDoc, snapshot, int(opts.Limit))
			}
			if err == nil && next == nil {
				next, err = h.recordsAfter(snapshot, 0)
			}
		} else {
			next, err = h.recordsAfter(snapshot, 0)
		}
	}
	if err != nil {
		return nil, err
	}
	cursor := &findCursor{policyEpoch: epoch, handle: h, read: next, filter: policy, projection: projection, selectFields: selectFields, skip: opts.Skip, limit: opts.Limit, reuseDoc: opts.ReuseDoc && sortSpec.IsEmpty() && projection == nil}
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
	if !sortSpec.IsEmpty() && !sortSatisfied {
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

var (
	docReadBufPool = sync.Pool{New: func() any { b := make([]byte, 32*1024); return &b }}
	docScratchPool = sync.Pool{New: func() any { b := make([]byte, 4096); return &b }}
)

type docIntoStore interface {
	GetDocInto(string, core.DocID, storage.SnapshotTS, []byte, []byte) (storage.DocRecord, bool, error)
}

func (h *CollectionHandle) loadDocInto(ctx context.Context, id core.DocID, snapshot storage.SnapshotTS) (storage.DocRecord, core.Document, bool, error) {
	if err := contextError(ctx); err != nil {
		return storage.DocRecord{}, nil, false, err
	}
	into, ok := h.Store.(docIntoStore)
	if !ok {
		rec, found, err := h.Store.GetDoc(h.Name, id, snapshot)
		if err != nil || !found || rec.Deleted {
			return rec, nil, false, err
		}
		doc, err := h.decodeRecord(rec)
		if err != nil {
			return storage.DocRecord{}, nil, false, err
		}
		return rec, doc, true, nil
	}
	bufp := docReadBufPool.Get().(*[]byte)
	scratchp := docScratchPool.Get().(*[]byte)
	defer func() {
		docReadBufPool.Put(bufp)
		docScratchPool.Put(scratchp)
	}()
	rec, found, err := into.GetDocInto(h.Name, id, snapshot, *bufp, *scratchp)
	if err != nil || !found || rec.Deleted {
		return rec, nil, false, err
	}
	doc, err := h.decodeRecord(rec)
	if err != nil {
		return storage.DocRecord{}, nil, false, err
	}
	rec.Bytes = nil
	return rec, doc, true, nil
}

func topLevelField(path string) string {
	if path == "" || strings.HasPrefix(path, "$") {
		return ""
	}
	if i := strings.IndexByte(path, '.'); i >= 0 {
		path = path[:i]
	}
	return path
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
	authorized, err := h.AuthorizedFilter(ctx, filter, action)
	if err != nil {
		return storage.DocRecord{}, nil, err
	}
	return h.firstAuthorized(ctx, authorized, filter)
}

// firstAuthorized finds the first document matching the already-authorized
// filter using the latest committed state (snapshot MaxUint64).
func (h *CollectionHandle) firstAuthorized(ctx context.Context, authorized *Filter, userFilter *Filter) (storage.DocRecord, core.Document, error) {
	if err := h.ensureReady(ctx); err != nil {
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
			record, document, ok, err := h.loadDocInto(ctx, docID, storage.SnapshotTS(math.MaxUint64))
			if err != nil {
				return storage.DocRecord{}, nil, err
			}
			if ok && !record.Deleted {
				matched, err := authorized.Match(document)
				if err != nil || matched {
					return record, document, err
				}
			}
		}
		return storage.DocRecord{}, nil, nil
	}
	var next func() (storage.DocRecord, error)
	var err error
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
	// Copy only the field headers before normalizing _sv; deep-cloning both
	// documents on every update just to compare them is pure allocation.
	left := append(core.Document(nil), a...)
	right := append(core.Document(nil), b...)
	left = setSchemaVersion(left, version)
	right = setSchemaVersion(right, version)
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
	if err := h.ensureReady(ctx); err != nil {
		return WriteResult{}, err
	}
	for attempt := 0; ; attempt++ {
		if err := contextError(ctx); err != nil {
			return WriteResult{}, err
		}
		authorized, err := h.AuthorizedFilter(ctx, filter, security.ActionUpdate)
		if err != nil {
			return WriteResult{}, err
		}
		var rec2 storage.DocRecord
		var latest core.Document
		var stripe *sync.Mutex
		var found bool
		if idVal, hasID := filterIDValue(filter); hasID {
			stripe, rec2, latest, found, err = h.lockLoadByID(ctx, idVal, authorized)
			if err != nil {
				return WriteResult{}, err
			}
			if stripe == nil {
				stripe = h.stripeForValue(idVal)
				stripe.Lock()
			}
		} else {
			rec, before, ferr := h.firstAuthorized(ctx, authorized, filter)
			if ferr != nil {
				return WriteResult{}, ferr
			}
			if before != nil {
				id, _ := codec.Get(before, "_id")
				stripe = h.stripeForValue(id)
				stripe.Lock()
				rec2, latest, found, err = h.reloadLatest(ctx, rec.DocID)
				if err != nil {
					stripe.Unlock()
					return WriteResult{}, err
				}
				if found {
					matched, merr := authorized.Match(latest)
					if merr != nil {
						stripe.Unlock()
						return WriteResult{}, merr
					}
					if !matched {
						found = false
					}
				}
			}
		}
		if !found {
			if stripe != nil {
				stripe.Unlock()
			}
			if !upsert {
				return WriteResult{}, nil
			}
			after, err := h.upsertCandidate(filter, spec, seed)
			if err != nil {
				return WriteResult{}, err
			}
			id, err := h.insert(ctx, after, true)
			if err != nil {
				return WriteResult{}, err
			}
			return WriteResult{UpsertedID: &id}, nil
		}
		after := latest.Clone()
		modified, dirty, err := spec.Apply(&after, UpdateOptions{})
		if err != nil {
			stripe.Unlock()
			return WriteResult{}, err
		}
		if !modified {
			stripe.Unlock()
			return WriteResult{MatchedCount: 1}, nil
		}
		if err = preserveID(latest, after); err != nil {
			stripe.Unlock()
			return WriteResult{}, err
		}
		if h.documentsEqual(latest, after) {
			stripe.Unlock()
			return WriteResult{MatchedCount: 1}, nil
		}
		change, err := h.write(ctx, rec2.DocID, latest, after, dirty)
		if err != nil {
			stripe.Unlock()
			if core.IsKind(err, core.KindConflict) && attempt+1 < maxOCCAttempts {
				continue
			}
			return WriteResult{}, err
		}
		h.finishVersion(change.Version)
		nerr := h.notify(change)
		stripe.Unlock()
		return WriteResult{MatchedCount: 1, ModifiedCount: 1}, nerr
	}
}

// reloadLatest fetches the newest visible record for docID.
func (h *CollectionHandle) reloadLatest(ctx context.Context, docID core.DocID) (storage.DocRecord, core.Document, bool, error) {
	return h.loadDocInto(ctx, docID, storage.SnapshotTS(math.MaxUint64))
}

// UpdateMany applies spec to every document matching filter.
func (h *CollectionHandle) UpdateMany(ctx context.Context, filter *Filter, spec *UpdateSpec) (WriteResult, error) {
	if spec == nil {
		return WriteResult{}, core.Newf(core.KindValidation, "missing update specification")
	}
	if err := h.ensureReady(ctx); err != nil {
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
		matched, modified, nerr, err := h.updateOneDocID(ctx, docID, authorized, spec)
		if err != nil {
			return result, err
		}
		if matched {
			result.MatchedCount++
		}
		if modified {
			result.ModifiedCount++
		}
		if nerr != nil {
			return result, nerr
		}
	}
	return result, nil
}

func (h *CollectionHandle) updateOneDocID(ctx context.Context, docID core.DocID, authorized *Filter, spec *UpdateSpec) (matched, modified bool, notifyErr, err error) {
	for attempt := 0; ; attempt++ {
		if err := contextError(ctx); err != nil {
			return false, false, nil, err
		}
		_, before, ok, err := h.reloadLatest(ctx, docID)
		if err != nil || !ok {
			return false, false, nil, err
		}
		id, _ := codec.Get(before, "_id")
		stripe := h.stripeForValue(id)
		stripe.Lock()
		rec2, latest, ok, err := h.reloadLatest(ctx, docID)
		if err != nil || !ok {
			stripe.Unlock()
			if err != nil {
				return false, false, nil, err
			}
			return false, false, nil, nil
		}
		matches, err := authorized.Match(latest)
		if err != nil || !matches {
			stripe.Unlock()
			return false, false, nil, err
		}
		after := latest.Clone()
		changed, dirty, err := spec.Apply(&after, UpdateOptions{})
		if err != nil {
			stripe.Unlock()
			return false, false, nil, err
		}
		if !changed {
			stripe.Unlock()
			return true, false, nil, nil
		}
		if err = preserveID(latest, after); err != nil {
			stripe.Unlock()
			return false, false, nil, err
		}
		if h.documentsEqual(latest, after) {
			stripe.Unlock()
			return true, false, nil, nil
		}
		change, err := h.write(ctx, rec2.DocID, latest, after, dirty)
		if err != nil {
			stripe.Unlock()
			if core.IsKind(err, core.KindConflict) && attempt+1 < maxOCCAttempts {
				continue
			}
			return false, false, nil, err
		}
		h.finishVersion(change.Version)
		nerr := h.notify(change)
		stripe.Unlock()
		return true, true, nerr, nil
	}
}

func (h *CollectionHandle) matchingDocIDs(ctx context.Context, authorized *Filter, userFilter *Filter) ([]core.DocID, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if err := h.ensureReady(ctx); err != nil {
		return nil, err
	}
	if id, ok := filterID(userFilter); ok {
		docID, found := h.lookupPrimary(id)
		if !found {
			return nil, nil
		}
		rec, document, ok, err := h.loadDocInto(ctx, docID, storage.SnapshotTS(math.MaxUint64))
		if err != nil {
			return nil, err
		}
		if !ok || rec.Deleted {
			return nil, nil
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
	if err := h.ensureReady(ctx); err != nil {
		return WriteResult{}, err
	}
	authorized, err := h.AuthorizedFilter(ctx, filter, security.ActionRemove)
	if err != nil {
		return WriteResult{}, err
	}
	for {
		if err := contextError(ctx); err != nil {
			return WriteResult{}, err
		}
		rec, before, err := h.firstAuthorized(ctx, authorized, filter)
		if err != nil {
			return WriteResult{}, err
		}
		if before == nil {
			return WriteResult{}, nil
		}
		deleted, nerr, err := h.deleteDocID(ctx, rec.DocID, authorized, nil)
		if err != nil {
			return WriteResult{}, err
		}
		if !deleted {
			continue
		}
		if nerr != nil {
			return WriteResult{DeletedCount: 1}, nerr
		}
		return WriteResult{DeletedCount: 1}, nil
	}
}

// deleteDocID removes docID if it still matches authorized. beforeFilter is
// optional; when non-nil the pre-image is returned for FindOneAndDelete.
func (h *CollectionHandle) deleteDocID(ctx context.Context, docID core.DocID, authorized *Filter, returnBefore *core.Document) (bool, error, error) {
	for attempt := 0; ; attempt++ {
		if err := contextError(ctx); err != nil {
			return false, nil, err
		}
		_, before, ok, err := h.reloadLatest(ctx, docID)
		if err != nil {
			return false, nil, err
		}
		if !ok {
			return false, nil, nil
		}
		id, _ := codec.Get(before, "_id")
		stripe := h.stripeForValue(id)
		stripe.Lock()
		rec2, latest, ok, err := h.reloadLatest(ctx, docID)
		if err != nil || !ok {
			stripe.Unlock()
			if err != nil {
				return false, nil, err
			}
			return false, nil, nil
		}
		matches, err := authorized.Match(latest)
		if err != nil || !matches {
			stripe.Unlock()
			if err != nil {
				return false, nil, err
			}
			return false, nil, nil
		}
		idVal, _ := codec.Get(latest, "_id")
		change, err := h.write(ctx, rec2.DocID, latest, nil, nil)
		if err != nil {
			stripe.Unlock()
			if core.IsKind(err, core.KindConflict) && attempt+1 < maxOCCAttempts {
				continue
			}
			return false, nil, err
		}
		h.removePrimary(idVal, rec2.DocID)
		h.finishVersion(change.Version)
		nerr := h.notify(change)
		if returnBefore != nil {
			*returnBefore = latest
		}
		stripe.Unlock()
		return true, nerr, nil
	}
}

// DeleteMany removes every document matching filter.
func (h *CollectionHandle) DeleteMany(ctx context.Context, filter *Filter) (WriteResult, error) {
	if err := h.ensureReady(ctx); err != nil {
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
		deleted, nerr, err := h.deleteDocID(ctx, docID, authorized, nil)
		if err != nil {
			return result, err
		}
		if !deleted {
			continue
		}
		result.DeletedCount++
		if nerr != nil {
			return result, nerr
		}
	}
	return result, nil
}

func (h *CollectionHandle) CountDocuments(ctx context.Context, filter *Filter) (uint64, error) {
	if filter != nil && filter.FilterDoc != nil {
		if err := h.ensureReady(ctx); err != nil {
			return 0, err
		}
		authorized, err := h.AuthorizedFilter(ctx, filter, security.ActionFind)
		if err != nil {
			return 0, err
		}
		if h.filterImpossible(authorized) || h.filterImpossible(filter) {
			return 0, nil
		}
		if authorized.FilterDoc != nil && filterIsSimpleRange(*authorized.FilterDoc) {
			if n, covered, serr := h.CountCoveredIndex(ctx, *authorized.FilterDoc); serr == nil && covered {
				return n, nil
			}
			if _, rows, covered, serr := h.ScanCoveredIndex(ctx, *authorized.FilterDoc, nil); serr == nil && covered {
				return uint64(len(rows)), nil
			}
		}
	}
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
	if h.Store == nil {
		return 0, core.Newf(core.KindValidation, "collection has no document store")
	}
	if err := contextError(ctx); err != nil {
		return 0, err
	}
	if err := h.ensureReady(ctx); err != nil {
		return 0, err
	}
	next, err := h.recordsAfter(storage.SnapshotTS(h.snapshotVersion()), 0)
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
	if err := h.ensureReady(ctx); err != nil {
		return nil, err
	}
	authorized, err := h.AuthorizedFilter(ctx, filter, security.ActionFind)
	if err != nil {
		return nil, err
	}
	empty := authorized.FilterDoc == nil || len(*authorized.FilterDoc) == 0
	if empty {
		if scanner, ok := h.Hooks.IndexRead.(DistinctIndexReader); ok && h.Hooks.IndexRead != nil {
			for _, idx := range h.Hooks.IndexRead.SecondaryIndexes() {
				if idx.Sparse || idx.PartialFilter != "" || idx.Kind == "text" || idx.Kind == "hash" || len(idx.Keys) == 0 {
					continue
				}
				if idx.Keys[0].Path != path || p.Wildcard {
					continue
				}
				vals, derr := scanner.DistinctIndexValues(idx.Name, 0, uint64(h.snapshotVersion()))
				if derr == nil {
					out := make([]core.Value, 0, len(vals))
					for _, v := range vals {
						if v.Kind == core.KindArray {
							for _, e := range v.Array {
								out = append(out, e.Clone())
							}
						} else {
							out = append(out, v.Clone())
						}
					}
					return out, nil
				}
			}
		}
		if scanner, ok := h.Hooks.IndexRead.(FullIndexScanner); ok && h.Hooks.IndexRead != nil {
			var best *SecondaryIndexInfo
			for _, idx := range h.Hooks.IndexRead.SecondaryIndexes() {
				if idx.Sparse || idx.PartialFilter != "" || idx.Kind == "text" || idx.Kind == "hash" {
					continue
				}
				has := false
				for _, k := range idx.Keys {
					if k.Path == path {
						has = true
						break
					}
				}
				if !has {
					continue
				}
				if best == nil || idx.Keys[0].Path == path {
					cp := idx
					best = &cp
				}
			}
			if best != nil {
				snapshot := uint64(h.snapshotVersion())
				entries, serr := scanner.SecondaryScanAllEntries(best.Name, snapshot)
				if serr == nil {
					keyIdx := -1
					for i, k := range best.Keys {
						if k.Path == path {
							keyIdx = i
							break
						}
					}
					if keyIdx >= 0 {
						out := make([]core.Value, 0, 32)
						seen := make(map[string]struct{})
						for _, e := range entries {
							if len(e.Key) != len(best.Keys) {
								return nil, nil
							}
							v := e.Key[keyIdx]
							values := []core.Value{v}
							if v.Kind == core.KindArray {
								values = v.Array
							}
							for _, vv := range values {
								cv := vv.Clone()
								k := core.CanonicalKey(cv)
								if _, dup := seen[k]; !dup {
									seen[k] = struct{}{}
									out = append(out, cv)
								}
							}
						}
						return out, nil
					}
				}
			}
		}
	}
	if authorized.FilterDoc != nil && len(*authorized.FilterDoc) > 0 {
		if vals, ok, derr := h.distinctIndexOnly(ctx, *authorized.FilterDoc, path, p); derr != nil {
			return nil, derr
		} else if ok {
			return vals, nil
		}
	}
	findOpts := FindOptions{}
	if !p.Wildcard && len(p.Segments) > 0 {
		findOpts.SelectFields = map[string]bool{p.Segments[0].Raw: true, "_id": true}
	}
	cursor, err := h.Find(ctx, authorized, findOpts)
	if err != nil {
		return nil, err
	}
	defer cursor.Close()
	var out []core.Value
	seen := make(map[string]struct{})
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
				cv := v.Clone()
				k := core.CanonicalKey(cv)
				if _, dup := seen[k]; dup {
					continue
				}
				seen[k] = struct{}{}
				out = append(out, cv)
			}
		}
	}
}

// distinctIndexOnly answers a simple filtered distinct from secondary index
// entries alone: an index covering the filter yields the allowed DocID set,
// then another index containing the requested path supplies distinct key
// segments. No document fetch or BSON decode is needed. It returns ok=false
// whenever the indexes cannot prove exactness, so the caller falls back to the
// normal filtered scan.
func (h *CollectionHandle) distinctIndexOnly(ctx context.Context, filterDoc core.Document, path string, p codec.Path) ([]core.Value, bool, error) {
	if h.TimeSeries != nil || p.Wildcard || len(p.Segments) != 1 || !filterIsSimpleRange(filterDoc) {
		return nil, false, nil
	}
	reader := h.Hooks.IndexRead
	if reader == nil {
		return nil, false, nil
	}
	preds := extractFieldPredicates(filterDoc)
	if len(preds) == 0 {
		return nil, false, nil
	}
	plan := chooseSecondaryIndex(reader.SecondaryIndexes(), preds)
	if plan == nil || len(plan.InBounds) > 0 || plan.Index.Sparse || plan.Index.PartialFilter != "" ||
		plan.Index.Kind == "text" || plan.Index.Kind == "hash" {
		return nil, false, nil
	}
	// Every filter predicate must be represented in the chosen index so no
	// residual policy predicate is silently ignored.
	for field := range preds {
		found := false
		for _, k := range plan.Index.Keys {
			if k.Path == field {
				found = true
				break
			}
		}
		if !found {
			return nil, false, nil
		}
	}
	frdr, ok := reader.(FilteredDistinctIndexReader)
	if !ok {
		return nil, false, nil
	}
	snapshot := storage.SnapshotTS(h.snapshotVersion())
	entries, err := h.lookupPlanEntries(reader, plan, preds, snapshot, true)
	if err != nil || entries == nil {
		return nil, false, err
	}
	allowed := make(map[uint64]struct{}, len(entries))
	for _, e := range entries {
		if len(e.Key) != len(plan.Index.Keys) {
			return nil, false, nil
		}
		matches := true
		for i, kf := range plan.Index.Keys {
			if pr := preds[kf.Path]; pr != nil && !predMatchesKeyValue(pr, e.Key[i]) {
				matches = false
				break
			}
		}
		if matches {
			allowed[uint64(e.DocID)] = struct{}{}
		}
	}
	if len(allowed) == 0 {
		return []core.Value{}, true, nil
	}
	for _, idx := range reader.SecondaryIndexes() {
		if idx.Name == plan.Index.Name || idx.Sparse || idx.PartialFilter != "" ||
			idx.Kind == "text" || idx.Kind == "hash" {
			continue
		}
		for pos, k := range idx.Keys {
			if k.Path != path {
				continue
			}
			vals, ok, derr := frdr.DistinctFieldValuesForDocIDs(idx.Name, pos, allowed, uint64(snapshot), 512)
			if derr != nil {
				return nil, false, derr
			}
			if ok {
				return vals, true, nil
			}
		}
	}
	return nil, false, nil
}

// FindOneAndUpdate atomically updates the first matching document and returns
// the pre- or post-image depending on returnAfter.
func (h *CollectionHandle) FindOneAndUpdate(ctx context.Context, filter *Filter, spec *UpdateSpec, returnAfter bool) (core.Document, error) {
	if spec == nil {
		return nil, core.Newf(core.KindValidation, "missing update specification")
	}
	if err := h.ensureReady(ctx); err != nil {
		return nil, err
	}
	readFilter, err := h.AuthorizedFilter(ctx, filter, security.ActionFind)
	if err != nil {
		return nil, err
	}
	authorized, err := h.AuthorizedFilter(ctx, readFilter, security.ActionUpdate)
	if err != nil {
		return nil, err
	}
	for attempt := 0; ; attempt++ {
		if err := contextError(ctx); err != nil {
			return nil, err
		}
		var rec2 storage.DocRecord
		var latest core.Document
		var stripe *sync.Mutex
		var found bool
		if idVal, hasID := filterIDValue(filter); hasID {
			stripe, rec2, latest, found, err = h.lockLoadByID(ctx, idVal, authorized)
			if err != nil {
				return nil, err
			}
			if stripe == nil {
				stripe = h.stripeForValue(idVal)
				stripe.Lock()
			}
			if !found {
				stripe.Unlock()
				return nil, nil
			}
		} else {
			rec, before, ferr := h.firstAuthorized(ctx, authorized, readFilter)
			if ferr != nil || before == nil {
				return nil, ferr
			}
			idVal, _ := codec.Get(before, "_id")
			stripe = h.stripeForValue(idVal)
			stripe.Lock()
			rec2, latest, found, err = h.reloadLatest(ctx, rec.DocID)
			if err != nil {
				stripe.Unlock()
				return nil, err
			}
			if !found {
				stripe.Unlock()
				continue
			}
			matched, merr := authorized.Match(latest)
			if merr != nil {
				stripe.Unlock()
				return nil, merr
			}
			if !matched {
				stripe.Unlock()
				continue
			}
		}
		after := latest.Clone()
		changed, dirty, err := spec.Apply(&after, UpdateOptions{})
		if err != nil {
			stripe.Unlock()
			return nil, err
		}
		if !changed || h.documentsEqual(latest, after) {
			stripe.Unlock()
			return latest, nil
		}
		if err = preserveID(latest, after); err != nil {
			stripe.Unlock()
			return nil, err
		}
		if returnAfter {
			if err = matchPolicyForRead(h, ctx, after); err != nil {
				stripe.Unlock()
				return nil, err
			}
		}
		change, err := h.write(ctx, rec2.DocID, latest, after, dirty)
		if err != nil {
			stripe.Unlock()
			if core.IsKind(err, core.KindConflict) && attempt+1 < maxOCCAttempts {
				continue
			}
			return nil, err
		}
		h.finishVersion(change.Version)
		nerr := h.notify(change)
		stripe.Unlock()
		if returnAfter {
			return change.After, nerr
		}
		return latest, nerr
	}
}

// FindOneAndReplace atomically replaces the first matching document and
// returns the pre- or post-image depending on returnAfter.
func (h *CollectionHandle) FindOneAndReplace(ctx context.Context, filter *Filter, replacement core.Document, returnAfter bool) (core.Document, error) {
	if err := h.ensureReady(ctx); err != nil {
		return nil, err
	}
	readFilter, err := h.AuthorizedFilter(ctx, filter, security.ActionFind)
	if err != nil {
		return nil, err
	}
	authorized, err := h.AuthorizedFilter(ctx, readFilter, security.ActionUpdate)
	if err != nil {
		return nil, err
	}
	for attempt := 0; ; attempt++ {
		if err := contextError(ctx); err != nil {
			return nil, err
		}
		rec, before, err := h.firstAuthorized(ctx, authorized, readFilter)
		if err != nil || before == nil {
			return nil, err
		}
		idVal, _ := codec.Get(before, "_id")
		stripe := h.stripeForValue(idVal)
		stripe.Lock()
		rec2, latest, ok, err := h.reloadLatest(ctx, rec.DocID)
		if err != nil {
			stripe.Unlock()
			return nil, err
		}
		if !ok {
			stripe.Unlock()
			continue
		}
		matches, err := authorized.Match(latest)
		if err != nil {
			stripe.Unlock()
			return nil, err
		}
		if !matches {
			stripe.Unlock()
			continue
		}
		after := replacement.Clone()
		if after == nil {
			after = core.Document{}
		}
		if _, ok := codec.Get(after, "_id"); !ok {
			id, _ := codec.Get(latest, "_id")
			after = append(after, core.Field{Key: "_id", Value: id.Clone()})
		}
		if err = preserveID(latest, after); err != nil {
			stripe.Unlock()
			return nil, err
		}
		if h.documentsEqual(latest, after) {
			stripe.Unlock()
			return latest, nil
		}
		if returnAfter {
			if err = matchPolicyForRead(h, ctx, after); err != nil {
				stripe.Unlock()
				return nil, err
			}
		}
		change, err := h.write(ctx, rec2.DocID, latest, after, nil)
		if err != nil {
			stripe.Unlock()
			if core.IsKind(err, core.KindConflict) && attempt+1 < maxOCCAttempts {
				continue
			}
			return nil, err
		}
		h.finishVersion(change.Version)
		nerr := h.notify(change)
		stripe.Unlock()
		if returnAfter {
			return change.After, nerr
		}
		return latest, nerr
	}
}

// FindOneAndDelete atomically removes the first matching document and returns
// its pre-image.
func (h *CollectionHandle) FindOneAndDelete(ctx context.Context, filter *Filter) (core.Document, error) {
	if err := h.ensureReady(ctx); err != nil {
		return nil, err
	}
	readFilter, err := h.AuthorizedFilter(ctx, filter, security.ActionFind)
	if err != nil {
		return nil, err
	}
	authorized, err := h.AuthorizedFilter(ctx, readFilter, security.ActionRemove)
	if err != nil {
		return nil, err
	}
	for {
		if err := contextError(ctx); err != nil {
			return nil, err
		}
		rec, before, err := h.firstAuthorized(ctx, authorized, readFilter)
		if err != nil || before == nil {
			return nil, err
		}
		var removed core.Document
		deleted, nerr, err := h.deleteDocID(ctx, rec.DocID, authorized, &removed)
		if err != nil {
			return nil, err
		}
		if !deleted {
			continue
		}
		if nerr != nil {
			return removed, nerr
		}
		return removed, nil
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
	if err := h.ensureReady(ctx); err != nil {
		return WriteResult{}, err
	}
	for attempt := 0; ; attempt++ {
		if err := contextError(ctx); err != nil {
			return WriteResult{}, err
		}
		authorized, err := h.AuthorizedFilter(ctx, filter, security.ActionUpdate)
		if err != nil {
			return WriteResult{}, err
		}
		rec, before, err := h.firstAuthorized(ctx, authorized, filter)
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
			id, err := h.insert(ctx, after, true)
			if err != nil {
				return WriteResult{}, err
			}
			return WriteResult{UpsertedID: &id}, nil
		}
		idVal, _ := codec.Get(before, "_id")
		stripe := h.stripeForValue(idVal)
		stripe.Lock()
		rec2, latest, ok, err := h.reloadLatest(ctx, rec.DocID)
		if err != nil {
			stripe.Unlock()
			return WriteResult{}, err
		}
		if !ok {
			stripe.Unlock()
			continue
		}
		matches, err := authorized.Match(latest)
		if err != nil {
			stripe.Unlock()
			return WriteResult{}, err
		}
		if !matches {
			stripe.Unlock()
			continue
		}
		after := replacement.Clone()
		if after == nil {
			after = core.Document{}
		}
		if _, ok := codec.Get(after, "_id"); !ok {
			id, _ := codec.Get(latest, "_id")
			after = append(after, core.Field{Key: "_id", Value: id.Clone()})
		}
		if err = preserveID(latest, after); err != nil {
			stripe.Unlock()
			return WriteResult{}, err
		}
		if h.documentsEqual(latest, after) {
			stripe.Unlock()
			return WriteResult{MatchedCount: 1}, nil
		}
		change, err := h.write(ctx, rec2.DocID, latest, after, nil)
		if err != nil {
			stripe.Unlock()
			if core.IsKind(err, core.KindConflict) && attempt+1 < maxOCCAttempts {
				continue
			}
			return WriteResult{}, err
		}
		h.finishVersion(change.Version)
		nerr := h.notify(change)
		stripe.Unlock()
		return WriteResult{MatchedCount: 1, ModifiedCount: 1}, nerr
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
