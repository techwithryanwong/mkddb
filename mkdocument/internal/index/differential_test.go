package index

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// diffSource is an in-memory collection source for Manager rebuild/scan tests.
type diffSource struct {
	mu   sync.Mutex
	docs map[core.DocID]storage.DocRecord
}

func newDiffSource() *diffSource {
	return &diffSource{docs: make(map[core.DocID]storage.DocRecord)}
}

func (s *diffSource) upsert(id core.DocID, version uint64, d core.Document, deleted bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if deleted {
		rec := s.docs[id]
		rec.DocID, rec.Version, rec.Bytes, rec.Deleted = id, version, nil, true
		s.docs[id] = rec
		return nil
	}
	data, err := codec.EncodeBSON(d)
	if err != nil {
		return err
	}
	s.docs[id] = storage.DocRecord{DocID: id, Version: version, Bytes: data}
	return nil
}

func (s *diffSource) current(id core.DocID) (docRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.docs[id]
	if !ok || rec.Deleted {
		return docRecord{}, false
	}
	d, err := codec.DecodeBSON(rec.Bytes)
	if err != nil {
		return docRecord{}, false
	}
	return docRecord{rec: rec, doc: d}, true
}

func (s *diffSource) ScanDocs(_ string, snapshot storage.SnapshotTS, fn func(storage.DocRecord) error) error {
	s.mu.Lock()
	ids := make([]core.DocID, 0, len(s.docs))
	for id := range s.docs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	recs := make([]storage.DocRecord, 0, len(ids))
	for _, id := range ids {
		rec := s.docs[id]
		if rec.Deleted || rec.Version > uint64(snapshot) {
			continue
		}
		rec.Bytes = append([]byte(nil), rec.Bytes...)
		recs = append(recs, rec)
	}
	s.mu.Unlock()
	for _, rec := range recs {
		if err := fn(rec); err != nil {
			return err
		}
	}
	return nil
}

type docRecord struct {
	rec storage.DocRecord
	doc core.Document
}

func int32Val(v int32) core.Value { return core.Value{Kind: core.KindInt32, Int32: v} }
func boolVal(v bool) core.Value   { return core.Value{Kind: core.KindBool, Bool: v} }
func strVal(v string) core.Value  { return core.Value{Kind: core.KindString, Str: v} }
func makeDiffDoc(id int, age, score int32, status string, active bool, tags []string, email, note string, version uint64) core.Document {
	tagVals := make([]core.Value, len(tags))
	for i, t := range tags {
		tagVals[i] = strVal(t)
	}
	_ = version
	return core.Document{
		{Key: "_id", Value: strVal(fmt.Sprintf("d%d", id))},
		{Key: "age", Value: int32Val(age)},
		{Key: "score", Value: int32Val(score)},
		{Key: "status", Value: strVal(status)},
		{Key: "active", Value: boolVal(active)},
		{Key: "tags", Value: core.Value{Kind: core.KindArray, Array: tagVals}},
		{Key: "email", Value: strVal(email)},
		{Key: "note", Value: strVal(note)},
	}
}

func docSet(ids []core.DocID) map[core.DocID]bool {
	out := make(map[core.DocID]bool, len(ids))
	for _, id := range ids {
		out[id] = true
	}
	return out
}

func fullScanDocs(t *testing.T, src *diffSource, filterJSON string) map[core.DocID]bool {
	t.Helper()
	f, err := doc.ParseFilter(filterJSON)
	if err != nil {
		t.Fatalf("parse filter %s: %v", filterJSON, err)
	}
	src.mu.Lock()
	defer src.mu.Unlock()
	out := map[core.DocID]bool{}
	for id, rec := range src.docs {
		if rec.Deleted {
			continue
		}
		d, err := codec.DecodeBSON(rec.Bytes)
		if err != nil {
			t.Fatalf("decode doc %d: %v", id, err)
		}
		ok, err := f.Match(d)
		if err != nil {
			t.Fatalf("match: %v", err)
		}
		if ok {
			out[id] = true
		}
	}
	return out
}

func indexRefsDocIDs(refs []DocRef) map[core.DocID]bool {
	out := map[core.DocID]bool{}
	for _, r := range refs {
		out[core.DocID(r.DocID)] = true
	}
	return out
}

func assertSameSet(t *testing.T, what string, got, want map[core.DocID]bool) {
	t.Helper()
	if len(got) != len(want) {
		gs, ws := make([]int, 0, len(got)), make([]int, 0, len(want))
		for id := range got {
			gs = append(gs, int(id))
		}
		for id := range want {
			ws = append(ws, int(id))
		}
		sort.Ints(gs)
		sort.Ints(ws)
		t.Fatalf("%s: doc id set mismatch got=%v want=%v", what, gs, ws)
	}
	for id := range want {
		if !got[id] {
			t.Fatalf("%s: missing doc %d (got %v)", what, id, got)
		}
	}
}

func TestIndexDifferentialRandomizedDocsFiltersUpdatesDeletesRelocations(t *testing.T) {
	rng := rand.New(rand.NewSource(20261231))
	src := newDiffSource()
	mgr, err := OpenManager("app.docs", t.TempDir(), src)
	if err != nil {
		t.Fatal(err)
	}
	// Single-field BTree, compound ordered BTree, multikey, partial, hash.
	specs := []IndexSpec{
		{Name: "age_1", Kind: KindBTree, Keys: []IndexField{{Path: "age", Dir: Asc}}},
		{Name: "status_score", Kind: KindBTree, Keys: []IndexField{{Path: "status", Dir: Asc}, {Path: "score", Dir: Desc}}},
		{Name: "tags_multi", Kind: KindMultikey, Keys: []IndexField{{Path: "tags", Dir: Asc}}},
		{Name: "active_status", Kind: KindBTree, Keys: []IndexField{{Path: "status", Dir: Asc}}, PartialFilter: `{"active":true}`},
		{Name: "email_hash", Kind: KindHash, Keys: []IndexField{{Path: "email", Dir: Asc}}},
	}
	for _, s := range specs {
		if err := mgr.CreateIndex(s); err != nil {
			t.Fatalf("CreateIndex %s: %v", s.Name, err)
		}
	}
	// Seed documents.
	statuses := []string{"a", "b", "c", "d"}
	tagPool := []string{"x", "y", "z", "w"}
	nextID := 1
	versions := map[core.DocID]uint64{}
	docs := map[core.DocID]core.Document{}
	emailSeq := 1
	addDoc := func(id core.DocID) error {
		age := int32(rng.Intn(61))
		score := int32(rng.Intn(101))
		status := statuses[rng.Intn(len(statuses))]
		active := rng.Intn(2) == 0
		nTags := rng.Intn(4)
		tags := make([]string, nTags)
		for i := range tags {
			tags[i] = tagPool[rng.Intn(len(tagPool))]
		}
		email := fmt.Sprintf("u%d@example.com", emailSeq)
		emailSeq++
		d := makeDiffDoc(int(id), age, score, status, active, tags, email, fmt.Sprintf("note-%d", id), 0)
		versions[id]++
		v := versions[id]
		docs[id] = d
		return mgr.ApplyChange(doc.DocumentChange{Collection: "app.docs", DocID: id, Version: v, After: d}, func() error {
			return src.upsert(id, v, d, false)
		})
	}
	for i := 0; i < 120; i++ {
		if err := addDoc(core.DocID(nextID)); err != nil {
			t.Fatal(err)
		}
		nextID++
	}
	// Randomized mutations: updates (including key changes), deletes, and
	// same-key relocations (indexed keys unchanged, version bumped).
	ids := make([]core.DocID, 0, len(docs))
	for id := range docs {
		ids = append(ids, id)
	}
	for step := 0; step < 320; step++ {
		op := rng.Intn(100)
		switch {
		case op < 15 && len(docs) < 180:
			id := core.DocID(nextID)
			if err := addDoc(id); err != nil {
				t.Fatal(err)
			}
			nextID++
			ids = append(ids, id)
		case op < 75 && len(ids) > 0:
			id := ids[rng.Intn(len(ids))]
			before, ok := docs[id]
			if !ok {
				continue
			}
			// Mutate a random subset of indexed fields.
			after := before.Clone()
			if rng.Intn(2) == 0 {
				codec.Set(&after, "age", int32Val(int32(rng.Intn(61))))
			}
			if rng.Intn(2) == 0 {
				codec.Set(&after, "score", int32Val(int32(rng.Intn(101))))
			}
			if rng.Intn(2) == 0 {
				codec.Set(&after, "status", strVal(statuses[rng.Intn(len(statuses))]))
			}
			if rng.Intn(2) == 0 {
				codec.Set(&after, "active", boolVal(rng.Intn(2) == 0))
			}
			if rng.Intn(2) == 0 {
				n := rng.Intn(4)
				tags := make([]core.Value, n)
				for i := range tags {
					tags[i] = strVal(tagPool[rng.Intn(len(tagPool))])
				}
				codec.Set(&after, "tags", core.Value{Kind: core.KindArray, Array: tags})
			}
			versions[id]++
			v := versions[id]
			if err := mgr.ApplyChange(doc.DocumentChange{Collection: "app.docs", DocID: id, Version: v, Before: before, After: after}, func() error {
				return src.upsert(id, v, after, false)
			}); err != nil {
				t.Fatalf("update doc %d: %v", id, err)
			}
			docs[id] = after
		case op < 88 && len(ids) > 0:
			id := ids[rng.Intn(len(ids))]
			before, ok := docs[id]
			if !ok {
				continue
			}
			versions[id]++
			v := versions[id]
			if err := mgr.ApplyChange(doc.DocumentChange{Collection: "app.docs", DocID: id, Version: v, Before: before}, func() error {
				return src.upsert(id, v, nil, true)
			}); err != nil {
				t.Fatalf("delete doc %d: %v", id, err)
			}
			delete(docs, id)
		case len(ids) > 0:
			// Relocation: doc moves slot/tier but stable DocID and indexed keys
			// stay identical; only version changes in the index view.
			id := ids[rng.Intn(len(ids))]
			before, ok := docs[id]
			if !ok {
				continue
			}
			after := before.Clone()
			codec.Set(&after, "note", strVal(fmt.Sprintf("relocated-%d-%d", step, id)))
			versions[id]++
			v := versions[id]
			if err := mgr.ApplyChange(doc.DocumentChange{Collection: "app.docs", DocID: id, Version: v, Before: before, After: after}, func() error {
				return src.upsert(id, v, after, false)
			}); err != nil {
				t.Fatalf("relocate doc %d: %v", id, err)
			}
			docs[id] = after
		}
		if step%20 == 0 {
			checkDifferential(t, mgr, src, rng)
		}
	}
	// Rebuild indexes from the source and verify differential results again.
	if err := mgr.Rebuild(); err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	checkDifferential(t, mgr, src, rng)
	checkDifferential(t, mgr, src, rng)

	// Every index lookup must only reference live current versions.
	for _, name := range []string{"age_1", "status_score", "tags_multi", "active_status", "email_hash"} {
		idx, ok := mgr.GetIndex(name)
		if !ok {
			t.Fatalf("missing index %s", name)
		}
		refs, err := idx.LookupRange(nil, nil)
		if err != nil {
			if idx.Spec().Kind == KindHash {
				continue
			}
			t.Fatalf("range %s: %v", name, err)
		}
		for _, ref := range refs {
			rec, ok := src.current(core.DocID(ref.DocID))
			if !ok {
				t.Fatalf("%s references deleted doc %d", name, ref.DocID)
			}
			if rec.rec.Version != ref.Version {
				t.Fatalf("%s references stale version doc=%d version=%d current=%d", name, ref.DocID, ref.Version, rec.rec.Version)
			}
		}
	}
}

func checkDifferential(t *testing.T, mgr *Manager, src *diffSource, rng *rand.Rand) {
	t.Helper()
	statuses := []string{"a", "b", "c", "d"}
	tagPool := []string{"x", "y", "z", "w"}
	// Single-field equality and range on BTree.
	aget, _ := mgr.GetIndex("age_1")
	for i := 0; i < 5; i++ {
		v := int32(rng.Intn(61))
		key, err := EncodeKey([]core.Value{int32Val(v)})
		if err != nil {
			t.Fatal(err)
		}
		refs, err := aget.LookupEq(key)
		if err != nil {
			t.Fatal(err)
		}
		want := fullScanDocs(t, src, fmt.Sprintf(`{"age":%d}`, v))
		assertSameSet(t, fmt.Sprintf("age=%d", v), indexRefsDocIDs(refs), want)
		lo := int32(rng.Intn(50))
		hi := lo + int32(rng.Intn(20))
		loKey, _ := EncodeKey([]core.Value{int32Val(lo)})
		hiKey, _ := EncodeKey([]core.Value{int32Val(hi)})
		rangeRefs, err := aget.LookupRange(&loKey, &hiKey)
		if err != nil {
			t.Fatal(err)
		}
		wantRange := fullScanDocs(t, src, fmt.Sprintf(`{"age":{"$gte":%d,"$lte":%d}}`, lo, hi))
		assertSameSet(t, fmt.Sprintf("age range %d..%d", lo, hi), indexRefsDocIDs(rangeRefs), wantRange)
	}
	// Compound (status Asc, score Desc).
	compound, _ := mgr.GetIndex("status_score")
	for _, status := range statuses {
		lo := int32(rng.Intn(60))
		hi := lo + int32(rng.Intn(40))
		loKey, err := EncodeTuple([]core.Value{strVal(status), int32Val(hi)}, []SortDir{Asc, Desc})
		if err != nil {
			t.Fatal(err)
		}
		hiKey, err := EncodeTuple([]core.Value{strVal(status), int32Val(lo)}, []SortDir{Asc, Desc})
		if err != nil {
			t.Fatal(err)
		}
		refs, err := compound.LookupRange(&loKey, &hiKey)
		if err != nil {
			t.Fatal(err)
		}
		want := fullScanDocs(t, src, fmt.Sprintf(`{"status":%q,"score":{"$gte":%d,"$lte":%d}}`, status, lo, hi))
		assertSameSet(t, fmt.Sprintf("compound %s %d..%d", status, lo, hi), indexRefsDocIDs(refs), want)
	}
	// Multikey tag lookups.
	multi, _ := mgr.GetIndex("tags_multi")
	for _, tag := range tagPool {
		key, _ := EncodeKey([]core.Value{strVal(tag)})
		refs, err := multi.LookupEq(key)
		if err != nil {
			t.Fatal(err)
		}
		want := fullScanDocs(t, src, fmt.Sprintf(`{"tags":%q}`, tag))
		assertSameSet(t, "tag="+tag, indexRefsDocIDs(refs), want)
	}
	// Partial index only contains active documents.
	partial, _ := mgr.GetIndex("active_status")
	for _, status := range statuses {
		key, _ := EncodeKey([]core.Value{strVal(status)})
		refs, err := partial.LookupEq(key)
		if err != nil {
			t.Fatal(err)
		}
		want := fullScanDocs(t, src, fmt.Sprintf(`{"active":true,"status":%q}`, status))
		assertSameSet(t, "active_status="+status, indexRefsDocIDs(refs), want)
	}
	// Hash equality.
	h, _ := mgr.GetIndex("email_hash")
	src.mu.Lock()
	var emails []string
	for _, rec := range src.docs {
		if rec.Deleted {
			continue
		}
		d, err := codec.DecodeBSON(rec.Bytes)
		if err != nil {
			continue
		}
		if ev, ok := codec.Get(d, "email"); ok && ev.Kind == core.KindString {
			emails = append(emails, ev.Str)
		}
	}
	src.mu.Unlock()
	if len(emails) > 0 {
		email := emails[rng.Intn(len(emails))]
		key, _ := EncodeKey([]core.Value{strVal(email)})
		refs, err := h.LookupEq(key)
		if err != nil {
			t.Fatal(err)
		}
		want := fullScanDocs(t, src, fmt.Sprintf(`{"email":%q}`, email))
		assertSameSet(t, "email="+email, indexRefsDocIDs(refs), want)
	}
}

// Benchmark hooks for index write overhead and lookup/differential workloads.
func BenchmarkIndexApplyChangeWriteOverhead(b *testing.B) {
	src := newDiffSource()
	mgr, err := OpenManager("bench.docs", b.TempDir(), src)
	if err != nil {
		b.Fatal(err)
	}
	specs := []IndexSpec{
		{Name: "age_1", Kind: KindBTree, Keys: []IndexField{{Path: "age"}}},
		{Name: "status_score", Kind: KindBTree, Keys: []IndexField{{Path: "status"}, {Path: "score", Dir: Desc}}},
		{Name: "tags_multi", Kind: KindMultikey, Keys: []IndexField{{Path: "tags"}}},
		{Name: "active_status", Kind: KindBTree, Keys: []IndexField{{Path: "status"}}, PartialFilter: `{"active":true}`},
	}
	for _, s := range specs {
		if err := mgr.CreateIndex(s); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := core.DocID(i + 1)
		before := makeDiffDoc(i, int32(i%60), int32((i*7)%101), "a", true, []string{"x"}, fmt.Sprintf("u%d@example.com", i), "", 0)
		after := makeDiffDoc(i, int32((i+1)%60), int32((i*11)%101), "b", true, []string{"x", "y"}, fmt.Sprintf("u%d@example.com", i), "relocated", 0)
		if i == 0 {
			if err := mgr.ApplyChange(doc.DocumentChange{Collection: "bench.docs", DocID: id, Version: 1, After: before}, func() error {
				return src.upsert(id, 1, before, false)
			}); err != nil {
				b.Fatal(err)
			}
			continue
		}
		if err := mgr.ApplyChange(doc.DocumentChange{Collection: "bench.docs", DocID: id, Version: 1, After: before}, func() error {
			return src.upsert(id, 1, before, false)
		}); err != nil {
			b.Fatal(err)
		}
		if err := mgr.ApplyChange(doc.DocumentChange{Collection: "bench.docs", DocID: id, Version: 2, Before: before, After: after}, func() error {
			return src.upsert(id, 2, after, false)
		}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkIndexDifferentialLookup(b *testing.B) {
	src := newDiffSource()
	mgr, err := OpenManager("bench.docs", b.TempDir(), src)
	if err != nil {
		b.Fatal(err)
	}
	spec := IndexSpec{Name: "age_1", Kind: KindBTree, Keys: []IndexField{{Path: "age"}}}
	if err := mgr.CreateIndex(spec); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		id := core.DocID(i + 1)
		d := makeDiffDoc(i, int32(i%60), int32(i%101), "a", true, []string{"x"}, fmt.Sprintf("u%d@example.com", i), "", 1)
		if err := mgr.ApplyChange(doc.DocumentChange{Collection: "bench.docs", DocID: id, Version: 1, After: d}, func() error {
			return src.upsert(id, 1, d, false)
		}); err != nil {
			b.Fatal(err)
		}
	}
	idx, _ := mgr.GetIndex("age_1")
	key, _ := EncodeKey([]core.Value{int32Val(30)})
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		refs, err := idx.LookupEq(key)
		if err != nil || len(refs) == 0 {
			b.Fatalf("lookup: %v", err)
		}
	}
}
