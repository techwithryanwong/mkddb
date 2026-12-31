package doc

import (
	"context"
	"math"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

type crudFaultStore struct {
	inner CollectionStore
	mu    sync.Mutex

	getErrs    []error
	scanErrs   []error
	putErrs    []error
	deleteErrs []error
}

func (s *crudFaultStore) take(list *[]error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(*list) == 0 {
		return nil
	}
	err := (*list)[0]
	*list = (*list)[1:]
	return err
}

func (s *crudFaultStore) GetDoc(coll string, id core.DocID, snap storage.SnapshotTS) (storage.DocRecord, bool, error) {
	if err := s.take(&s.getErrs); err != nil {
		return storage.DocRecord{}, false, err
	}
	return s.inner.GetDoc(coll, id, snap)
}

func (s *crudFaultStore) ScanDocs(coll string, snap storage.SnapshotTS, fn func(storage.DocRecord) error) error {
	if err := s.take(&s.scanErrs); err != nil {
		return err
	}
	return s.inner.ScanDocs(coll, snap, fn)
}

func (s *crudFaultStore) PutDoc(coll string, id *core.DocID, data []byte, version uint64) (core.DocID, error) {
	if err := s.take(&s.putErrs); err != nil {
		return 0, err
	}
	return s.inner.PutDoc(coll, id, data, version)
}

func (s *crudFaultStore) DeleteDoc(coll string, id core.DocID, version uint64) (bool, error) {
	if err := s.take(&s.deleteErrs); err != nil {
		return false, err
	}
	return s.inner.DeleteDoc(coll, id, version)
}

type crudStaticStore struct {
	rows []storage.DocRecord
}

func (s *crudStaticStore) GetDoc(string, core.DocID, storage.SnapshotTS) (storage.DocRecord, bool, error) {
	return storage.DocRecord{}, false, nil
}

func (s *crudStaticStore) ScanDocs(_ string, _ storage.SnapshotTS, fn func(storage.DocRecord) error) error {
	for _, rec := range s.rows {
		if err := fn(rec); err != nil {
			return err
		}
	}
	return nil
}

func (s *crudStaticStore) PutDoc(string, *core.DocID, []byte, uint64) (core.DocID, error) {
	return 0, core.Newf(core.KindUnsupported, "static store")
}

func (s *crudStaticStore) DeleteDoc(string, core.DocID, uint64) (bool, error) {
	return false, core.Newf(core.KindUnsupported, "static store")
}

type crudHighWaterStore struct {
	CollectionStore
	idErr      error
	versionErr error
}

func (s *crudHighWaterStore) DocIDHighWater(string) (core.DocID, error) {
	if s.idErr != nil {
		return 0, s.idErr
	}
	return 0, nil
}

func (s *crudHighWaterStore) DocVersionHighWater(string) (uint64, error) {
	if s.versionErr != nil {
		return 0, s.versionErr
	}
	return 0, nil
}

type crudIteratorFaultStore struct {
	CollectionStore
	err error
}

func (s *crudIteratorFaultStore) DocIteratorAfter(string, storage.SnapshotTS, core.DocID) (func() (storage.DocRecord, error), error) {
	return func() (storage.DocRecord, error) { return storage.DocRecord{}, s.err }, nil
}

type crudAtomicHook struct {
	mu      sync.Mutex
	fail    error
	changes []DocumentChange
	commits int
}

func (h *crudAtomicHook) OnInsert(string, core.DocID, core.Document) error { return nil }
func (h *crudAtomicHook) OnUpdate(string, core.DocID, core.Document, core.Document) error {
	return nil
}
func (h *crudAtomicHook) OnDelete(string, core.DocID, core.Document) error { return nil }

func (h *crudAtomicHook) ApplyChange(change DocumentChange, commit func() error) error {
	h.mu.Lock()
	if h.fail != nil {
		err := h.fail
		h.mu.Unlock()
		return err
	}
	h.changes = append(h.changes, change)
	h.mu.Unlock()
	if err := commit(); err != nil {
		return err
	}
	h.mu.Lock()
	h.commits++
	h.mu.Unlock()
	return nil
}

type crudErrorOplog struct{ err error }

func (o crudErrorOplog) OnCommit([]DocumentChange) error { return o.err }

func TestCRUDErrorsNilStore(t *testing.T) {
	ctx := context.Background()
	h := NewCollectionHandle("app.none", nil, Hooks{})
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":1}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("insert nil store err = %v", err)
	}
	if _, err := h.InsertMany(ctx, []core.Document{crudDoc(t, `{"_id":1}`)}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("insertMany nil store err = %v", err)
	}
	if _, err := h.Find(ctx, nil, FindOptions{}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("find nil store err = %v", err)
	}
	if _, err := h.FindAll(ctx, nil, FindOptions{}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("findAll nil store err = %v", err)
	}
	if _, err := h.CountDocuments(ctx, nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("count nil store err = %v", err)
	}
	if _, err := h.EstimatedDocumentCount(ctx); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("estimated nil store err = %v", err)
	}
	if _, err := h.UpdateOne(ctx, nil, crudUpdate(t, `{"$set":{"a":1}}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("update nil store err = %v", err)
	}
	if _, err := h.UpdateMany(ctx, nil, crudUpdate(t, `{"$set":{"a":1}}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("updateMany nil store err = %v", err)
	}
	if _, err := h.ReplaceOne(ctx, nil, crudDoc(t, `{"a":1}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("replace nil store err = %v", err)
	}
	if _, err := h.DeleteOne(ctx, nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("delete nil store err = %v", err)
	}
	if _, err := h.DeleteMany(ctx, nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("deleteMany nil store err = %v", err)
	}
	if _, err := h.FindOneAndUpdate(ctx, nil, crudUpdate(t, `{"$set":{"a":1}}`), true); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("fam update nil store err = %v", err)
	}
	if _, err := h.FindOneAndReplace(ctx, nil, crudDoc(t, `{"a":1}`), true); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("fam replace nil store err = %v", err)
	}
	if _, err := h.FindOneAndDelete(ctx, nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("fam delete nil store err = %v", err)
	}
	if _, err := h.Distinct(ctx, "a", nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("distinct nil store err = %v", err)
	}
}

func TestCRUDErrorsContextCanceled(t *testing.T) {
	ctx := context.Background()
	h, _ := crudDiskHandle(t, "app.cancel", Hooks{})
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":1,"v":1}`)); err != nil {
		t.Fatal(err)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	check := func(name string, err error) {
		t.Helper()
		if !core.IsKind(err, core.KindTimeout) {
			t.Fatalf("%s err = %v, want KindTimeout", name, err)
		}
	}
	_, err := h.InsertOne(cctx, crudDoc(t, `{"_id":2}`))
	check("insert", err)
	_, err = h.InsertMany(cctx, []core.Document{crudDoc(t, `{"_id":3}`)})
	check("insertMany", err)
	_, err = h.Find(cctx, nil, FindOptions{})
	check("find", err)
	_, err = h.FindAll(cctx, nil, FindOptions{})
	check("findAll", err)
	_, err = h.UpdateOne(cctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"v":2}}`))
	check("update", err)
	_, err = h.UpdateMany(cctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"v":2}}`))
	check("updateMany", err)
	_, err = h.ReplaceOne(cctx, crudFilter(t, `{"_id":1}`), crudDoc(t, `{"v":3}`))
	check("replace", err)
	_, err = h.DeleteOne(cctx, crudFilter(t, `{"_id":1}`))
	check("delete", err)
	_, err = h.DeleteMany(cctx, crudFilter(t, `{"_id":1}`))
	check("deleteMany", err)
	_, err = h.FindOneAndUpdate(cctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"v":2}}`), true)
	check("findOneAndUpdate", err)
	_, err = h.FindOneAndReplace(cctx, crudFilter(t, `{"_id":1}`), crudDoc(t, `{"v":2}`), true)
	check("findOneAndReplace", err)
	_, err = h.FindOneAndDelete(cctx, crudFilter(t, `{"_id":1}`))
	check("findOneAndDelete", err)
	_, err = h.CountDocuments(cctx, nil)
	check("count", err)
	_, err = h.Distinct(cctx, "v", nil)
	check("distinct", err)
	_, err = h.EstimatedDocumentCount(cctx)
	check("estimated", err)
}

func TestCRUDErrorsValidationOptions(t *testing.T) {
	ctx := context.Background()
	h, _ := crudDiskHandle(t, "app.badopts", Hooks{})
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":1,"v":1}`)); err != nil {
		t.Fatal(err)
	}
	for _, spec := range []*UpdateSpec{nil} {
		if _, err := h.UpdateOne(ctx, nil, spec); !core.IsKind(err, core.KindValidation) {
			t.Fatalf("nil update spec err = %v", err)
		}
		if _, err := h.UpdateMany(ctx, nil, spec); !core.IsKind(err, core.KindValidation) {
			t.Fatalf("nil updateMany spec err = %v", err)
		}
		if _, err := h.FindOneAndUpdate(ctx, nil, spec, true); !core.IsKind(err, core.KindValidation) {
			t.Fatalf("nil fam spec err = %v", err)
		}
	}
	if _, err := h.Find(ctx, nil, FindOptions{Projection: `{"a":1,"b":0}`}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("mixed projection err = %v", err)
	}
	if _, err := h.Find(ctx, nil, FindOptions{Sort: `{"a":2}`}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid sort err = %v", err)
	}
	if _, err := h.Find(ctx, nil, FindOptions{Sort: `{`}); err == nil {
		t.Fatal("malformed sort accepted")
	}
	if _, err := h.Distinct(ctx, "a..b", nil); err == nil {
		t.Fatal("invalid distinct path accepted")
	}
	if _, err := h.UpdateOneWithOptions(ctx, crudFilter(t, `{"_id":[1]}`), crudUpdate(t, `{"$set":{"v":2}}`), true, nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("upsert invalid array _id err = %v", err)
	}
	if _, err := h.UpdateOneWithOptions(ctx, crudFilter(t, `{"_id":1,"v":999}`), crudUpdate(t, `{"$set":{"v":2}}`), true, nil); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("upsert duplicate _id err = %v", err)
	}
	if count, err := h.CountDocuments(ctx, nil); err != nil || count != 1 {
		t.Fatalf("failed upserts changed count: %d %v", count, err)
	}
}

func TestCRUDErrorsStoreFailures(t *testing.T) {
	ctx := context.Background()
	h, engine := crudDiskHandle(t, "app.fail", Hooks{})
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":1,"v":1}`)); err != nil {
		t.Fatal(err)
	}
	ioErr := core.Newf(core.KindIO, "injected io failure")
	fault := &crudFaultStore{inner: engine}
	h.Store = fault

	fault.putErrs = append(fault.putErrs, ioErr)
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":2}`)); !core.IsKind(err, core.KindIO) {
		t.Fatalf("insert store error = %v", err)
	}
	if rows, err := h.FindAll(ctx, crudFilter(t, `{"_id":2}`), FindOptions{}); err != nil || len(rows) != 0 {
		t.Fatalf("failed insert persisted: rows=%v err=%v", rows, err)
	}
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":2}`)); err != nil {
		t.Fatalf("retry insert after failure: %v", err)
	}

	fault.putErrs = append(fault.putErrs, ioErr)
	if _, err := h.UpdateOne(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"v":2}}`)); !core.IsKind(err, core.KindIO) {
		t.Fatalf("update store error = %v", err)
	}
	rows, err := h.FindAll(ctx, crudFilter(t, `{"_id":1}`), FindOptions{})
	if err != nil || len(rows) != 1 {
		t.Fatal(err)
	}
	if v, _ := codec.Get(rows[0], "v"); crudInt(t, v, true, "v") != 1 {
		t.Fatalf("failed update changed doc: %v", rows[0])
	}

	fault.deleteErrs = append(fault.deleteErrs, ioErr)
	if _, err := h.DeleteOne(ctx, crudFilter(t, `{"_id":1}`)); !core.IsKind(err, core.KindIO) {
		t.Fatalf("delete store error = %v", err)
	}
	rows, err = h.FindAll(ctx, crudFilter(t, `{"_id":1}`), FindOptions{})
	if err != nil || len(rows) != 1 {
		t.Fatalf("failed delete removed doc: rows=%v err=%v", rows, err)
	}
	if res, err := h.DeleteOne(ctx, crudFilter(t, `{"_id":1}`)); err != nil || res.DeletedCount != 1 {
		t.Fatalf("retry delete result=%+v err=%v", res, err)
	}

	// Read failures: indexed lookup, scan fallback and iterator error.
	fault = &crudFaultStore{inner: engine}
	h.Store = fault
	fault.getErrs = append(fault.getErrs, ioErr)
	if _, err := h.Find(ctx, crudFilter(t, `{"_id":2}`), FindOptions{}); !core.IsKind(err, core.KindIO) {
		t.Fatalf("find index lookup error = %v", err)
	}
	fault.scanErrs = append(fault.scanErrs, ioErr)
	if _, err := h.Find(ctx, crudFilter(t, `{"v":1}`), FindOptions{}); !core.IsKind(err, core.KindIO) {
		t.Fatalf("find scan error = %v", err)
	}
	fault.getErrs = append(fault.getErrs, ioErr)
	if _, err := h.UpdateOne(ctx, crudFilter(t, `{"_id":2}`), crudUpdate(t, `{"$set":{"v":9}}`)); !core.IsKind(err, core.KindIO) {
		t.Fatalf("update lookup error = %v", err)
	}
	fault.scanErrs = append(fault.scanErrs, ioErr)
	if _, err := h.DeleteOne(ctx, crudFilter(t, `{"v":1}`)); !core.IsKind(err, core.KindIO) {
		t.Fatalf("delete scan error = %v", err)
	}

	iterStore := &crudIteratorFaultStore{CollectionStore: engine, err: ioErr}
	h.Store = iterStore
	cur, err := h.Find(ctx, crudFilter(t, `{"v":1}`), FindOptions{})
	if err != nil {
		t.Fatalf("find iterator create: %v", err)
	}
	if _, ok, err := cur.Next(ctx); !core.IsKind(err, core.KindIO) || ok {
		t.Fatalf("iterator next ok=%v err=%v", ok, err)
	}
	h.Store = engine
}

func TestCRUDErrorsCommitAndHooks(t *testing.T) {
	ctx := context.Background()
	ioErr := core.Newf(core.KindIO, "commit failure")
	h, engine := crudDiskHandle(t, "app.commit", Hooks{})
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":1,"v":1}`)); err != nil {
		t.Fatal(err)
	}
	h.Commit = func(DocumentChange, []byte) error { return ioErr }
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":2}`)); !core.IsKind(err, core.KindIO) {
		t.Fatalf("commit error insert = %v", err)
	}
	if rows, err := h.FindAll(ctx, crudFilter(t, `{"_id":2}`), FindOptions{}); err != nil || len(rows) != 0 {
		t.Fatalf("commit error persisted: rows=%v err=%v", rows, err)
	}
	if _, err := h.UpdateOne(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"v":5}}`)); !core.IsKind(err, core.KindIO) {
		t.Fatalf("commit error update = %v", err)
	}
	h.Commit = nil
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":2}`)); err != nil {
		t.Fatalf("insert after commit error cleared: %v", err)
	}

	// Oplog errors propagate after the store write.
	h.Hooks.Oplog = crudErrorOplog{err: ioErr}
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":3}`)); !core.IsKind(err, core.KindIO) {
		t.Fatalf("oplog error insert = %v", err)
	}
	h.Hooks.Oplog = nil

	// Atomic index hook failures abort before commit; success commits once.
	atomic := &crudAtomicHook{}
	atomic.fail = core.Newf(core.KindValidation, "index preflight failed")
	h3, engine3 := crudDiskHandle(t, "app.atomic", Hooks{Index: atomic})
	if _, err := h3.InsertOne(ctx, crudDoc(t, `{"_id":1}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("atomic preflight err = %v", err)
	}
	if rows, err := h3.FindAll(ctx, nil, FindOptions{}); err != nil || len(rows) != 0 {
		t.Fatalf("atomic preflight persisted rows=%v err=%v", rows, err)
	}
	if atomic.commits != 0 {
		t.Fatalf("atomic commit ran on preflight failure: %d", atomic.commits)
	}
	atomic.mu.Lock()
	atomic.fail = nil
	atomic.mu.Unlock()
	if _, err := h3.InsertOne(ctx, crudDoc(t, `{"_id":1}`)); err != nil {
		t.Fatal(err)
	}
	if atomic.commits != 1 || len(atomic.changes) != 1 {
		t.Fatalf("atomic commits=%d changes=%d", atomic.commits, len(atomic.changes))
	}
	rows, err := h3.FindAll(ctx, nil, FindOptions{})
	if err != nil || len(rows) != 1 {
		t.Fatalf("atomic committed document missing: rows=%v err=%v", rows, err)
	}

	// Store error after atomic preflight leaves the index change unpublished and
	// returns the store error.
	fault := &crudFaultStore{inner: engine3, putErrs: []error{ioErr}}
	h3.Store = fault
	if _, err := h3.UpdateOne(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"v":2}}`)); !core.IsKind(err, core.KindIO) {
		t.Fatalf("atomic store failure err = %v", err)
	}
	if atomic.commits != 1 {
		t.Fatalf("atomic commit counted failed store write: %d", atomic.commits)
	}

	_ = engine
	_ = engine3
}

func TestCRUDErrorsCorruptAndHighWater(t *testing.T) {
	ctx := context.Background()
	valid, err := codec.EncodeBSON(crudDoc(t, `{"_id":1}`))
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		rows []storage.DocRecord
		kind core.Kind
	}{
		{"missing _id", []storage.DocRecord{{DocID: 1, Version: 1, Bytes: mustEncodeCRUD(t, crudDoc(t, `{"a":1}`))}}, core.KindCorrupt},
		{"duplicate _id", []storage.DocRecord{
			{DocID: 1, Version: 1, Bytes: valid},
			{DocID: 2, Version: 2, Bytes: valid},
		}, core.KindCorrupt},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := NewCollectionHandle("app.corrupt", &crudStaticStore{rows: tc.rows}, Hooks{})
			_, err := h.Find(ctx, nil, FindOptions{})
			if !core.IsKind(err, tc.kind) {
				t.Fatalf("initialize err = %v, want %v", err, tc.kind)
			}
		})
	}
	h := NewCollectionHandle("app.corrupt", &crudStaticStore{rows: []storage.DocRecord{{DocID: 1, Version: 1, Bytes: []byte{1, 2, 3}}}}, Hooks{})
	if _, err := h.Find(ctx, nil, FindOptions{}); err == nil {
		t.Fatal("corrupt BSON accepted during initialize")
	}

	ioErr := core.Newf(core.KindIO, "high water failure")
	h2, engine := crudDiskHandle(t, "app.hw", Hooks{})
	wrapped := &crudHighWaterStore{CollectionStore: engine, idErr: ioErr}
	h2.Store = wrapped
	if _, err := h2.InsertOne(ctx, crudDoc(t, `{"_id":1}`)); !core.IsKind(err, core.KindIO) {
		t.Fatalf("docid high water err = %v", err)
	}
	wrapped.idErr = nil
	wrapped.versionErr = ioErr
	h3 := NewCollectionHandle("app.hw", wrapped, Hooks{})
	if _, err := h3.Find(ctx, nil, FindOptions{}); !core.IsKind(err, core.KindIO) {
		t.Fatalf("version high water err = %v", err)
	}

	fault := &crudFaultStore{inner: engine, scanErrs: []error{ioErr}}
	h4 := NewCollectionHandle("app.hw2", fault, Hooks{})
	if _, err := h4.InsertOne(ctx, crudDoc(t, `{"_id":1}`)); !core.IsKind(err, core.KindIO) {
		t.Fatalf("scan error during initialize = %v", err)
	}
	_ = ctx
}

func mustEncodeCRUD(t *testing.T, d core.Document) []byte {
	t.Helper()
	raw, err := codec.EncodeBSON(d)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestCRUDErrorsExhaustion(t *testing.T) {
	ctx := context.Background()
	h, _ := crudDiskHandle(t, "app.exhaust", Hooks{})
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":1,"v":1}`)); err != nil {
		t.Fatal(err)
	}
	h.nextID = math.MaxUint64
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":2}`)); !core.IsKind(err, core.KindStorageFull) {
		t.Fatalf("docid exhaustion err = %v", err)
	}
	h.version = math.MaxUint64
	if _, err := h.UpdateOne(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"v":2}}`)); !core.IsKind(err, core.KindStorageFull) {
		t.Fatalf("version exhaustion update err = %v", err)
	}
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":3}`)); !core.IsKind(err, core.KindStorageFull) {
		t.Fatalf("version exhaustion insert err = %v", err)
	}
}
