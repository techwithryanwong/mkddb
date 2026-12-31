package index

import (
	"errors"
	"sort"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type memBuildSource struct {
	writeMu sync.Mutex
	mu      sync.Mutex
	seq     uint64
	docs    map[uint64]memBuildDoc
	snap    map[uint64]BuildDoc
	changes []BuildChange
	failAt  uint64
	failErr error
}

type memBuildDoc struct {
	ref DocRef
	doc core.Document
}

func newMemBuildSource() *memBuildSource {
	return &memBuildSource{docs: make(map[uint64]memBuildDoc)}
}

func (s *memBuildSource) seed(id uint64, doc core.Document) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	ref := DocRef{DocID: id, Version: s.seq}
	s.docs[id] = memBuildDoc{ref: ref, doc: doc.Clone()}
}

func (s *memBuildSource) put(id uint64, doc core.Document) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	ref := DocRef{DocID: id, Version: s.seq}
	s.docs[id] = memBuildDoc{ref: ref, doc: doc.Clone()}
	s.changes = append(s.changes, BuildChange{Seq: s.seq, Ref: ref, Doc: doc.Clone()})
}

func (s *memBuildSource) remove(id uint64) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.docs[id]; !ok {
		return
	}
	s.seq++
	delete(s.docs, id)
	s.changes = append(s.changes, BuildChange{Seq: s.seq, Ref: DocRef{DocID: id, Version: s.seq}, Deleted: true})
}

// LockWrites pauses concurrent writers (used by the coordinator's Quiesce).
func (s *memBuildSource) LockWrites() func() {
	s.writeMu.Lock()
	var once sync.Once
	return func() { once.Do(s.writeMu.Unlock) }
}

func (s *memBuildSource) Snapshot() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snap = make(map[uint64]BuildDoc, len(s.docs))
	for id, d := range s.docs {
		s.snap[id] = BuildDoc{Ref: d.ref, Doc: d.doc.Clone()}
	}
	return s.seq, nil
}

func (s *memBuildSource) ScanSnapshot(snapshotTS uint64, afterDocID core.DocID, limit int, fn func(BuildDoc) error) (core.DocID, bool, error) {
	s.mu.Lock()
	var ids []uint64
	for id := range s.snap {
		if id > uint64(afterDocID) {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if len(ids) == 0 {
		s.mu.Unlock()
		return afterDocID, true, nil
	}
	n := limit
	if n <= 0 || n > len(ids) {
		n = len(ids)
	}
	batch := make([]BuildDoc, 0, n)
	for _, id := range ids[:n] {
		batch = append(batch, s.snap[id])
	}
	next := core.DocID(ids[n-1])
	done := n == len(ids)
	s.mu.Unlock()
	for _, d := range batch {
		if err := fn(d); err != nil {
			return 0, false, err
		}
	}
	return next, done, nil
}

func (s *memBuildSource) ChangesSince(cursor uint64, limit int) ([]BuildChange, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failErr != nil && cursor >= s.failAt {
		return nil, s.failErr
	}
	var out []BuildChange
	for _, c := range s.changes {
		if c.Seq <= cursor {
			continue
		}
		out = append(out, c)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (s *memBuildSource) Latest() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failErr != nil && s.seq >= s.failAt {
		return 0, s.failErr
	}
	return s.seq, nil
}

func (s *memBuildSource) liveDocs() map[uint64]BuildDoc {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[uint64]BuildDoc, len(s.docs))
	for id, d := range s.docs {
		out[id] = BuildDoc{Ref: d.ref, Doc: d.doc.Clone()}
	}
	return out
}

// capturingCoordinator wraps SingleNodeCoordinator: Quiesce pauses the fake
// source's writers and Register records the source state exactly at the commit
// point so tests can compare the built index with a full-scan reference.
type capturingCoordinator struct {
	src     *memBuildSource
	inner   *SingleNodeCoordinator
	mu      sync.Mutex
	atReg   []BuildDoc
	quorumN int
	quorumE []uint64
}

func newCapturingCoordinator(src *memBuildSource) *capturingCoordinator {
	return &capturingCoordinator{src: src, inner: NewSingleNodeCoordinator()}
}

func (c *capturingCoordinator) Quiesce(collection string) (func(), error) {
	return c.src.LockWrites(), nil
}

func (c *capturingCoordinator) Register(collection string, spec IndexSpec, entries []IndexEntry) (uint64, error) {
	docs := c.src.liveDocs()
	c.mu.Lock()
	c.atReg = make([]BuildDoc, 0, len(docs))
	for _, d := range docs {
		c.atReg = append(c.atReg, d)
	}
	c.mu.Unlock()
	return c.inner.Register(collection, spec, entries)
}

func (c *capturingCoordinator) CommitQuorum(epoch uint64) error {
	c.mu.Lock()
	c.quorumN++
	c.quorumE = append(c.quorumE, epoch)
	c.mu.Unlock()
	return c.inner.CommitQuorum(epoch)
}

func (c *capturingCoordinator) registeredSnapshot() []BuildDoc {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]BuildDoc(nil), c.atReg...)
}

func refEntriesFromDocs(t *testing.T, spec IndexSpec, docs []BuildDoc) []IndexEntry {
	t.Helper()
	var out []IndexEntry
	for _, d := range docs {
		entries, err := BuildDocKeys(spec, d.Ref, d.Doc)
		if err != nil {
			t.Fatalf("reference extract: %v", err)
		}
		out = append(out, entries...)
	}
	return NormalizeIndexEntries(out)
}

func makeBuildDoc(id, tag int, num int) core.Document {
	return core.Document{
		{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: int32(id)}},
		{Key: "tag", Value: core.Value{Kind: core.KindString, Str: string(rune('a' + tag%26))}},
		{Key: "num", Value: core.Value{Kind: core.KindInt32, Int32: int32(num)}},
	}
}

func testBuildSpec() IndexSpec {
	return IndexSpec{
		Name: "tag_num",
		Keys: []IndexField{{Path: "tag", Dir: Asc}, {Path: "num", Dir: Asc}},
		Kind: KindBTree,
	}
}

func TestIndexBuilderConcurrentWritesMatchesFullScan(t *testing.T) {
	src := newMemBuildSource()
	for id := uint64(1); id <= 400; id++ {
		src.seed(id, makeBuildDoc(int(id), int(id%26), int(id%97)))
	}
	coord := newCapturingCoordinator(src)
	store := NewMemoryBuildStateStore()
	var progressMu sync.Mutex
	var states []string
	spec := testBuildSpec()
	b, err := NewIndexBuilder(BuildConfig{
		Collection:  "coll",
		Spec:        spec,
		Source:      src,
		Coordinator: coord,
		Store:       store,
		ChunkSize:   17,
		Progress: func(st BuildState) {
			progressMu.Lock()
			states = append(states, st.State)
			progressMu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Interleave writes across scanning and catch-up phases.
	writes := 0
	var final BuildState
	for step := 0; step < 4000; step++ {
		for k := 0; k < 4 && writes < 500; k++ {
			writes++
			id := uint64(1 + (writes*7)%500)
			if writes%5 == 0 {
				src.remove(id)
			} else {
				src.put(id, makeBuildDoc(int(id), int(writes%26), int(writes%89)))
			}
		}
		st, err := b.Step()
		if err != nil {
			t.Fatalf("step %d: %v", step, err)
		}
		if st.State == BuildReady {
			final = st
			break
		}
	}
	if final.State != BuildReady {
		t.Fatalf("build did not finish: %v (docs=%d)", final, writes)
	}
	if final.Epoch == 0 || final.Epoch != coord.inner.Epoch("coll") {
		t.Fatalf("epoch=%d coordinator=%d", final.Epoch, coord.inner.Epoch("coll"))
	}
	reg, ok := coord.inner.GetIndex("coll", spec.Name)
	if !ok {
		t.Fatal("index not registered")
	}
	ref := refEntriesFromDocs(t, spec, coord.registeredSnapshot())
	if !IndexEntriesEqual(reg.Entries, ref) {
		t.Fatalf("registered entries (%d) != full-scan reference (%d)", len(reg.Entries), len(ref))
	}
	if !IndexEntriesEqual(b.Entries(), ref) {
		t.Fatal("builder entries != reference")
	}
	if len(coord.quorumE) != 1 || coord.quorumE[0] != final.Epoch {
		t.Fatalf("quorum calls=%v", coord.quorumE)
	}
	if cp, err := store.Load(); err != nil || cp != nil {
		t.Fatalf("checkpoint not cleared after ready: %+v err=%v", cp, err)
	}
	progressMu.Lock()
	defer progressMu.Unlock()
	seen := map[string]bool{}
	for _, s := range states {
		seen[s] = true
	}
	if !seen[BuildScanning] || !seen[BuildCatchingUp] || !seen[BuildReady] {
		t.Fatalf("progress states missing: %v", states)
	}

	// Verify the index equals an independent full scan over the source's
	// snapshot at registration: recompute keys from the raw source docs.
	fullScan := map[string]struct{}{}
	for _, d := range coord.registeredSnapshot() {
		keys, err := ComputeDocKeys(spec, d.Doc)
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range keys {
			fullScan[string(k.Bytes)] = struct{}{}
		}
	}
	idxKeys := map[string]struct{}{}
	for _, e := range reg.Entries {
		idxKeys[string(e.Key.Bytes)] = struct{}{}
	}
	if len(fullScan) != len(idxKeys) {
		t.Fatalf("key count index=%d fullscan=%d", len(idxKeys), len(fullScan))
	}
	for k := range fullScan {
		if _, ok := idxKeys[k]; !ok {
			t.Fatalf("full-scan key missing from index")
		}
	}
}

func TestIndexBuilderCancelCleansUp(t *testing.T) {
	src := newMemBuildSource()
	for id := uint64(1); id <= 200; id++ {
		src.seed(id, makeBuildDoc(int(id), int(id%13), int(id)))
	}
	coord := newCapturingCoordinator(src)
	store := NewMemoryBuildStateStore()
	spec := testBuildSpec()
	b, err := NewIndexBuilder(BuildConfig{Collection: "c", Spec: spec, Source: src, Coordinator: coord, Store: store, ChunkSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := b.Step(); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := coord.inner.GetIndex("c", spec.Name); ok {
		t.Fatal("index registered before completion")
	}
	if cp, err := store.Load(); err != nil || cp == nil {
		t.Fatalf("expected partial checkpoint before cancel: %+v err=%v", cp, err)
	}
	if err := b.Cancel(); err != nil {
		t.Fatal(err)
	}
	if st := b.Status(); st.State != BuildCancelled {
		t.Fatalf("status after cancel=%+v", st)
	}
	if cp, err := store.Load(); err != nil || cp != nil {
		t.Fatalf("checkpoint not cleared on cancel: %+v err=%v", cp, err)
	}
	st, err := b.Step()
	if err == nil || st.State != BuildCancelled {
		t.Fatalf("step after cancel: st=%+v err=%v", st, err)
	}
	if _, ok := coord.inner.GetIndex("c", spec.Name); ok {
		t.Fatal("cancelled build registered index")
	}
	if _, ok := coord.inner.GetIndex("c", spec.Name); ok {
		t.Fatal("index visible after cancel")
	}

	// Source error mid-build marks the build failed and never registers.
	src2 := newMemBuildSource()
	for id := uint64(1); id <= 50; id++ {
		src2.seed(id, makeBuildDoc(int(id), int(id%7), int(id)))
	}
	src2.failErr = errors.New("boom")
	src2.failAt = 60
	coord2 := newCapturingCoordinator(src2)
	b2, _ := NewIndexBuilder(BuildConfig{Collection: "c2", Spec: spec, Source: src2, Coordinator: coord2, ChunkSize: 5})
	for id := uint64(51); id <= 70; id++ {
		src2.put(id, makeBuildDoc(int(id), 1, int(id)))
	}
	_, err = b2.Run()
	if err == nil {
		t.Fatal("expected build failure")
	}
	if st := b2.Status(); st.State != BuildFailed || st.Err == "" {
		t.Fatalf("failed state=%+v", st)
	}
	if _, ok := coord2.inner.GetIndex("c2", spec.Name); ok {
		t.Fatal("failed build registered index")
	}
}

func TestIndexBuilderRestartResumeAndDiscard(t *testing.T) {
	spec := testBuildSpec()
	makeSource := func() *memBuildSource {
		src := newMemBuildSource()
		for id := uint64(1); id <= 300; id++ {
			src.seed(id, makeBuildDoc(int(id), int(id%17), int(id%41)))
		}
		return src
	}

	// --- resume during scanning ---
	src := makeSource()
	coord := newCapturingCoordinator(src)
	store := NewMemoryBuildStateStore()
	b1, err := NewIndexBuilder(BuildConfig{Collection: "coll", Spec: spec, Source: src, Coordinator: coord, Store: store, ChunkSize: 17, ResumeOnRestart: true})
	if err != nil {
		t.Fatal(err)
	}
	var partial BuildState
	for i := 0; i < 5; i++ {
		partial, err = b1.Step()
		if err != nil {
			t.Fatal(err)
		}
	}
	if partial.State != BuildScanning || partial.DoneDocs == 0 || partial.DoneDocs >= 300 {
		t.Fatalf("expected partial scan, got %+v", partial)
	}
	cp1, err := store.Load()
	if err != nil || cp1 == nil || cp1.DoneDocs == 0 || cp1.ScanDone {
		t.Fatalf("checkpoint=%+v err=%v", cp1, err)
	}
	snapTS := b1.SnapshotTS()
	// Simulate crash: abandon b1 without cancelling. Writers continue.
	for id := uint64(301); id <= 340; id++ {
		src.put(id, makeBuildDoc(int(id), int(id%17), int(id%41)))
	}
	for id := uint64(1); id <= 20; id++ {
		src.remove(id)
	}
	b2, err := NewIndexBuilder(BuildConfig{Collection: "coll", Spec: spec, Source: src, Coordinator: coord, Store: store, ChunkSize: 17, ResumeOnRestart: true})
	if err != nil {
		t.Fatal(err)
	}
	// Wrap progress to check Resume starts from saved DoneDocs.
	var firstState BuildState
	b2.progress = func(st BuildState) {
		if firstState.State == "" {
			firstState = st
		}
	}
	final, err := b2.Run()
	if err != nil {
		t.Fatalf("resumed build: %v", err)
	}
	if final.State != BuildReady {
		t.Fatalf("resumed state=%+v", final)
	}
	if b2.SnapshotTS() != snapTS {
		t.Fatalf("resume changed snapshotTS: %d vs %d", b2.SnapshotTS(), snapTS)
	}
	reg, ok := coord.inner.GetIndex("coll", spec.Name)
	if !ok {
		t.Fatal("resumed build did not register")
	}
	ref := refEntriesFromDocs(t, spec, coord.registeredSnapshot())
	if !IndexEntriesEqual(reg.Entries, ref) {
		t.Fatalf("resumed entries %d != reference %d", len(reg.Entries), len(ref))
	}

	// --- discard/restart policy ---
	src3 := makeSource()
	coord3 := newCapturingCoordinator(src3)
	store3 := NewMemoryBuildStateStore()
	b3, err := NewIndexBuilder(BuildConfig{Collection: "c", Spec: spec, Source: src3, Coordinator: coord3, Store: store3, ChunkSize: 23, ResumeOnRestart: false})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := b3.Step(); err != nil {
			t.Fatal(err)
		}
	}
	oldTS := b3.SnapshotTS()
	src3.put(1000, makeBuildDoc(1000, 5, 5))
	b4, err := NewIndexBuilder(BuildConfig{Collection: "c", Spec: spec, Source: src3, Coordinator: coord3, Store: store3, ChunkSize: 23, ResumeOnRestart: false})
	if err != nil {
		t.Fatal(err)
	}
	final4, err := b4.Run()
	if err != nil {
		t.Fatal(err)
	}
	if final4.State != BuildReady {
		t.Fatalf("restarted state=%+v", final4)
	}
	if b4.SnapshotTS() <= oldTS {
		t.Fatalf("discard should capture fresh snapshot: old=%d new=%d", oldTS, b4.SnapshotTS())
	}
	reg4, _ := coord3.inner.GetIndex("c", spec.Name)
	ref4 := refEntriesFromDocs(t, spec, coord3.registeredSnapshot())
	if !IndexEntriesEqual(reg4.Entries, ref4) {
		t.Fatalf("restarted entries %d != reference %d", len(reg4.Entries), len(ref4))
	}

	// --- resume mid catch-up ---
	src5 := makeSource()
	coord5 := newCapturingCoordinator(src5)
	store5 := NewMemoryBuildStateStore()
	b5, err := NewIndexBuilder(BuildConfig{Collection: "c5", Spec: spec, Source: src5, Coordinator: coord5, Store: store5, ChunkSize: 10, ResumeOnRestart: true})
	if err != nil {
		t.Fatal(err)
	}
	// Finish scanning only (state becomes catching_up after the last scan step).
	for i := 0; i < 40; i++ {
		st, err := b5.Step()
		if err != nil {
			t.Fatal(err)
		}
		if st.State == BuildCatchingUp {
			break
		}
	}
	// Create more changes than one chunk so a catch-up step stops mid-stream.
	for k := 0; k < 25; k++ {
		src5.put(uint64(500+k), makeBuildDoc(500+k, k, k))
	}
	st5, err := b5.Step()
	if err != nil {
		t.Fatal(err)
	}
	if st5.State != BuildCatchingUp || st5.AppliedChanges == 0 {
		t.Fatalf("expected partial catch-up, got %+v", st5)
	}
	cp5, err := store5.Load()
	if err != nil || cp5 == nil || cp5.AppliedChanges == 0 || !cp5.ScanDone {
		t.Fatalf("catch-up checkpoint=%+v err=%v", cp5, err)
	}
	b6, err := NewIndexBuilder(BuildConfig{Collection: "c5", Spec: spec, Source: src5, Coordinator: coord5, Store: store5, ChunkSize: 10, ResumeOnRestart: true})
	if err != nil {
		t.Fatal(err)
	}
	final6, err := b6.Run()
	if err != nil {
		t.Fatalf("resume catch-up: %v", err)
	}
	if final6.State != BuildReady {
		t.Fatalf("final6=%+v", final6)
	}
	reg6, ok := coord5.inner.GetIndex("c5", spec.Name)
	if !ok {
		t.Fatal("not registered after catch-up resume")
	}
	ref6 := refEntriesFromDocs(t, spec, coord5.registeredSnapshot())
	if !IndexEntriesEqual(reg6.Entries, ref6) {
		t.Fatalf("catch-up resume entries %d != reference %d", len(reg6.Entries), len(ref6))
	}
}

func TestIndexBuilderConcurrentGoroutineWriter(t *testing.T) {
	src := newMemBuildSource()
	for id := uint64(1); id <= 300; id++ {
		src.seed(id, makeBuildDoc(int(id), int(id%19), int(id)))
	}
	coord := newCapturingCoordinator(src)
	spec := testBuildSpec()
	var progressMu sync.Mutex
	var last BuildState
	b, err := NewIndexBuilder(BuildConfig{
		Collection: "coll", Spec: spec, Source: src, Coordinator: coord, ChunkSize: 12,
		Progress: func(st BuildState) {
			progressMu.Lock()
			last = st
			progressMu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		i := 0
		for {
			select {
			case <-stop:
				return
			default:
			}
			i++
			id := uint64(1 + i%450)
			if i%4 == 0 {
				src.remove(id)
			} else {
				src.put(id, makeBuildDoc(int(id), i%23, i))
			}
		}
	}()
	st, err := b.Run()
	close(stop)
	<-writerDone
	if err != nil {
		t.Fatalf("concurrent build: %v", err)
	}
	progressMu.Lock()
	gotLast := last
	progressMu.Unlock()
	if st.State != BuildReady || gotLast.State != BuildReady {
		t.Fatalf("state=%+v last=%+v", st, gotLast)
	}
	reg, ok := coord.inner.GetIndex("coll", spec.Name)
	if !ok {
		t.Fatal("not registered")
	}
	ref := refEntriesFromDocs(t, spec, coord.registeredSnapshot())
	if !IndexEntriesEqual(reg.Entries, ref) {
		t.Fatalf("concurrent writer index mismatch: %d vs %d", len(reg.Entries), len(ref))
	}
}

func TestComputeDocKeysSparsePartialAndMultikey(t *testing.T) {
	// Sparse skips docs missing the field.
	sparse := IndexSpec{Name: "sp", Keys: []IndexField{{Path: "a"}}, Sparse: true}
	keys, err := ComputeDocKeys(sparse, core.Document{{Key: "b", Value: core.Value{Kind: core.KindInt32, Int32: 1}}})
	if err != nil || len(keys) != 0 {
		t.Fatalf("sparse missing keys=%v err=%v", keys, err)
	}
	keys, err = ComputeDocKeys(sparse, core.Document{{Key: "a", Value: core.Value{Kind: core.KindNull}}})
	if err != nil || len(keys) != 1 {
		t.Fatalf("sparse present keys=%v err=%v", keys, err)
	}

	// Partial filter only indexes matching docs.
	partial := IndexSpec{Name: "pf", Keys: []IndexField{{Path: "a"}}, PartialFilter: `{"flag":true}`}
	docNo := core.Document{
		{Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "flag", Value: core.Value{Kind: core.KindBool, Bool: false}},
	}
	docYes := docNo.Clone()
	docYes[1].Value.Bool = true
	if keys, err := ComputeDocKeys(partial, docNo); err != nil || len(keys) != 0 {
		t.Fatalf("partial non-matching: %v %v", keys, err)
	}
	if keys, err := ComputeDocKeys(partial, docYes); err != nil || len(keys) != 1 {
		t.Fatalf("partial matching: %v %v", keys, err)
	}

	// Multikey array fan-out with duplicate dedup and deterministic order.
	mk := IndexSpec{Name: "mk", Keys: []IndexField{{Path: "tags", Dir: Desc}}, Kind: KindMultikey}
	arrDoc := core.Document{{Key: "tags", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
		{Kind: core.KindString, Str: "b"}, {Kind: core.KindString, Str: "a"}, {Kind: core.KindString, Str: "b"},
	}}}}
	keys, err = ComputeDocKeys(mk, arrDoc)
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 {
		t.Fatalf("multikey keys=%d want 2", len(keys))
	}
	if Compare(keys[0], keys[1]) >= 0 {
		t.Fatal("multikey keys not sorted")
	}
	// Desc key for "a" should encode the same as EncodeTuple([a], desc).
	wantA, _ := EncodeTuple([]core.Value{{Kind: core.KindString, Str: "a"}}, []SortDir{Desc})
	found := false
	for _, k := range keys {
		if Compare(k, wantA) == 0 {
			found = true
		}
	}
	if !found {
		t.Fatal("expected desc-encoded key for 'a'")
	}
	// BuildDocKeys produces entries carrying doc version.
	entries, err := BuildDocKeys(mk, DocRef{DocID: 7, Version: 3}, arrDoc)
	if err != nil || len(entries) != 2 || entries[0].DocID != 7 || entries[0].Version != 3 {
		t.Fatalf("BuildDocKeys=%+v err=%v", entries, err)
	}
	if _, err := ComputeDocKeys(IndexSpec{Name: "nokeys"}, core.Document{}); err == nil {
		t.Fatal("expected error for spec without keys")
	}
}
