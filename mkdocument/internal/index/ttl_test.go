package index

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

type ttlTestStore struct {
	mu          sync.Mutex
	docs        map[core.DocID]storage.DocRecord
	next        core.DocID
	putVersions uint64
}

func newTTLTestStore() *ttlTestStore {
	return &ttlTestStore{docs: make(map[core.DocID]storage.DocRecord)}
}

func (s *ttlTestStore) ScanDocs(_ string, snapshot storage.SnapshotTS, fn func(storage.DocRecord) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]core.DocID, 0, len(s.docs))
	for id := range s.docs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		r := s.docs[id]
		if r.Deleted || r.Version > uint64(snapshot) {
			continue
		}
		r.Bytes = append([]byte(nil), r.Bytes...)
		if err := fn(r); err != nil {
			return err
		}
	}
	return nil
}

func (s *ttlTestStore) PutDoc(_ string, id *core.DocID, data []byte, version uint64) (core.DocID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id == nil {
		s.next++
		v := s.next
		id = &v
	}
	s.putVersions++
	s.docs[*id] = storage.DocRecord{DocID: *id, Version: version, Bytes: append([]byte(nil), data...)}
	return *id, nil
}

func (s *ttlTestStore) DeleteDoc(_ string, id core.DocID, version uint64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.docs[id]
	if !ok || r.Deleted {
		return false, nil
	}
	r.Deleted = true
	r.Version = version
	r.Bytes = nil
	s.docs[id] = r
	return true, nil
}

func (s *ttlTestStore) GetDoc(_ string, id core.DocID, snapshot storage.SnapshotTS) (storage.DocRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.docs[id]
	if !ok || r.Version > uint64(snapshot) {
		return storage.DocRecord{}, false, nil
	}
	r.Bytes = append([]byte(nil), r.Bytes...)
	return r, true, nil
}

type ttlOplogRecorder struct {
	mu      sync.Mutex
	changes []doc.DocumentChange
}

func (o *ttlOplogRecorder) OnCommit(events []doc.DocumentChange) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.changes = append(o.changes, events...)
	return nil
}

func (o *ttlOplogRecorder) snapshot() []doc.DocumentChange {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]doc.DocumentChange(nil), o.changes...)
}

func ttlDate(ms int64) core.Value { return core.Value{Kind: core.KindDateTime, TimeMs: ms} }

func ttlDoc(id string, created core.Value) core.Document {
	return core.Document{
		{Key: "_id", Value: core.Value{Kind: core.KindString, Str: id}},
		{Key: "createdAt", Value: created},
		{Key: "v", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
	}
}

type ttlFixture struct {
	store    *ttlTestStore
	manager  *Manager
	handle   *doc.CollectionHandle
	oplog    *ttlOplogRecorder
	expireAt int64
}

func newTTLFixture(t *testing.T, expireSecs int64, desc bool) *ttlFixture {
	t.Helper()
	store := newTTLTestStore()
	manager, err := OpenManager("app.orders", "", store)
	if err != nil {
		t.Fatal(err)
	}
	dir := Asc
	if desc {
		dir = Desc
	}
	spec := IndexSpec{
		Name:            "ttl_createdAt",
		Keys:            []IndexField{{Path: "createdAt", Dir: dir}},
		Kind:            KindBTree,
		ExpireAfterSecs: &expireSecs,
	}
	if err := manager.CreateIndex(spec); err != nil {
		t.Fatal(err)
	}
	oplog := &ttlOplogRecorder{}
	handle := doc.NewCollectionHandle("app.orders", store, doc.Hooks{Index: manager, Oplog: oplog})
	return &ttlFixture{store: store, manager: manager, handle: handle, oplog: oplog}
}

func (f *ttlFixture) insert(t *testing.T, id string, created core.Value) {
	t.Helper()
	if _, err := f.handle.InsertOne(context.Background(), ttlDoc(id, created)); err != nil {
		t.Fatalf("insert %s: %v", id, err)
	}
}

func (f *ttlFixture) has(t *testing.T, id string) bool {
	t.Helper()
	docs, err := f.handle.FindAll(context.Background(), nil, doc.FindOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range docs {
		if v, ok := codec.Get(d, "_id"); ok && v.Kind == core.KindString && v.Str == id {
			return true
		}
	}
	return false
}

func TestTTLSweeperDeletesExpiredInBatchesAndHooks(t *testing.T) {
	const now int64 = 1_700_000_000_000
	f := newTTLFixture(t, 5, false)
	f.insert(t, "a", ttlDate(now-6000))
	f.insert(t, "b", ttlDate(now-5000)) // exactly at cutoff: expired
	f.insert(t, "c", ttlDate(now-4999)) // one ms too young
	f.insert(t, "d", ttlDate(now-100000))
	f.insert(t, "e", core.Value{Kind: core.KindString, Str: "not a date"})
	f.insert(t, "g", ttlDate(now+10000))

	sw := &TTLSweeper{Manager: f.manager, Collection: f.handle, BatchSize: 1}
	deleted, err := sw.Sweep(now)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 3 {
		t.Fatalf("deleted = %d, want 3", deleted)
	}
	for _, id := range []string{"a", "b", "d"} {
		if f.has(t, id) {
			t.Errorf("expired document %s still present", id)
		}
	}
	for _, id := range []string{"c", "e", "g"} {
		if !f.has(t, id) {
			t.Errorf("live document %s was deleted", id)
		}
	}
	events := f.oplog.snapshot()
	var deletes int
	for _, ev := range events {
		if ev.After == nil && ev.Before != nil {
			deletes++
		}
	}
	if deletes != 3 {
		t.Fatalf("oplog delete events = %d, want 3 (all events %d)", deletes, len(events))
	}
	for _, ev := range events {
		if ev.Before == nil && ev.After == nil {
			t.Errorf("oplog event has neither before nor after: %+v", ev)
		}
	}
	m := sw.Metrics()
	if m.Expired != 3 || m.Sweeps != 1 || m.Batches < 3 || m.Errors != 0 {
		t.Fatalf("metrics = %+v", m)
	}
	if m.LastSweepMS != now || m.LastDurationMS < 0 {
		t.Fatalf("metrics timing = %+v", m)
	}
	// Index entries for deleted documents must be gone, so a second sweep is a no-op.
	deleted, err = sw.Sweep(now)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 0 {
		t.Fatalf("second sweep deleted = %d, want 0", deleted)
	}
	events = f.oplog.snapshot()
	var deletesAfter int
	for _, ev := range events {
		if ev.After == nil && ev.Before != nil {
			deletesAfter++
		}
	}
	if deletesAfter != 3 {
		t.Fatalf("second sweep fired %d extra delete events", deletesAfter-3)
	}
	if m := sw.Metrics(); m.Sweeps != 2 || m.Expired != 3 {
		t.Fatalf("metrics after second sweep = %+v", m)
	}
}

func TestTTLSweeperDescendingIndexAndStaleLookup(t *testing.T) {
	const now int64 = 1_700_000_000_000
	f := newTTLFixture(t, 10, true)
	f.insert(t, "old", ttlDate(now-20000))
	f.insert(t, "young", ttlDate(now-5000))
	sw := &TTLSweeper{Manager: f.manager, Collection: f.handle, BatchSize: 10}
	deleted, err := sw.Sweep(now)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 1 || f.has(t, "old") || !f.has(t, "young") {
		t.Fatalf("descending sweep deleted=%d old=%v young=%v", deleted, f.has(t, "old"), f.has(t, "young"))
	}
}

func TestTTLSweeperOwnerGateAndLifecycle(t *testing.T) {
	const now int64 = 1_700_000_000_000
	f := newTTLFixture(t, 5, false)
	f.insert(t, "expired", ttlDate(now-60000))

	var owner atomic.Bool
	nowFn := atomic.Int64{}
	nowFn.Store(now)
	sw := &TTLSweeper{
		Manager:    f.manager,
		Collection: f.handle,
		IntervalMS: 5,
		IsOwner:    func() bool { return owner.Load() },
		Now:        func() int64 { return nowFn.Load() },
	}
	if n, err := sw.Sweep(now); err != nil || n != 0 {
		t.Fatalf("non-owner sweep n=%d err=%v", n, err)
	}
	if !f.has(t, "expired") {
		t.Fatal("non-owner deleted a document")
	}
	if m := sw.Metrics(); m.Skipped != 1 || m.Expired != 0 {
		t.Fatalf("non-owner metrics = %+v", m)
	}
	owner.Store(true)
	sw.Start(context.Background())
	sw.Start(context.Background()) // idempotent
	deadline := time.Now().Add(2 * time.Second)
	for sw.Metrics().Sweeps == 0 {
		if time.Now().After(deadline) {
			t.Fatal("periodic sweep did not run")
		}
		time.Sleep(2 * time.Millisecond)
	}
	sw.Stop()
	sw.Stop() // idempotent
	if f.has(t, "expired") {
		t.Fatal("periodic sweep left expired document")
	}
	sweeps := sw.Metrics().Sweeps
	time.Sleep(20 * time.Millisecond)
	if got := sw.Metrics().Sweeps; got != sweeps {
		t.Fatalf("sweeps continued after Stop: %d -> %d", sweeps, got)
	}
}

func TestTTLSweeperDeleteCallbackAndCancel(t *testing.T) {
	const now int64 = 1_700_000_000_000
	f := newTTLFixture(t, 5, false)
	for _, id := range []string{"1", "2", "3", "4", "5"} {
		f.insert(t, id, ttlDate(now-60000))
	}
	// Delete all 5 via the callback path (Collection left nil).
	mgr, err := OpenManager("app.orders", "", f.store)
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.CreateIndex(IndexSpec{Name: "ttl", Keys: []IndexField{{Path: "createdAt"}}, Kind: KindBTree, ExpireAfterSecs: ptrInt64(5)}); err != nil {
		t.Fatal(err)
	}
	f.insert(t, "x", ttlDate(now-60000))
	// Rebuild the manager index from the store source so it matches all docs.
	if err := mgr.Rebuild(); err != nil {
		t.Fatal(err)
	}
	var batches [][]core.DocID
	var expiredCallbacks atomic.Uint64
	sw := &TTLSweeper{
		Manager:   mgr,
		BatchSize: 2,
		Delete: func(_ context.Context, coll string, ids []core.DocID) (uint64, error) {
			if coll != "app.orders" {
				t.Errorf("delete coll = %q", coll)
			}
			batches = append(batches, append([]core.DocID(nil), ids...))
			return uint64(len(ids)), nil
		},
		OnExpire: func(_ string, _ []core.DocID) { expiredCallbacks.Add(1) },
	}
	n, err := sw.Sweep(now)
	if err != nil {
		t.Fatal(err)
	}
	if n != 6 {
		t.Fatalf("callback sweep n=%d want 6", n)
	}
	if len(batches) != 3 || len(batches[0]) != 2 || len(batches[2]) != 2 {
		t.Fatalf("batches = %v", batches)
	}
	if expiredCallbacks.Load() != 3 {
		t.Fatalf("OnExpire calls = %d want 3", expiredCallbacks.Load())
	}
	// Canceled context aborts before deleting anything.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := sw.SweepContext(ctx, now); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("canceled sweep err = %v, want timeout", err)
	}
	// Missing delete target is a validation error.
	bad := &TTLSweeper{Manager: mgr}
	if _, err := bad.Sweep(now); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("missing delete target err = %v", err)
	}
	if _, err := (&TTLSweeper{}).Sweep(now); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("missing manager err = %v", err)
	}
}

func ptrInt64(n int64) *int64 { return &n }
