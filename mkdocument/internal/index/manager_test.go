package index

import (
	"errors"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

func TestManagerPreflightAndSnapshot(t *testing.T) {
	manager, err := OpenManager("app.docs", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	unique := SimpleIndexSpec("unique", "email")
	unique.Unique = true
	if err = manager.CreateIndex(unique); err != nil {
		t.Fatal(err)
	}
	partial := SimpleIndexSpec("active", "name")
	partial.PartialFilter = `{"active":true}`
	partial.Hidden = true
	if err = manager.CreateIndex(partial); err != nil {
		t.Fatal(err)
	}
	row := func(email, name string, active bool) core.Document {
		return core.Document{{Key: "email", Value: core.Value{Kind: core.KindString, Str: email}},
			{Key: "name", Value: core.Value{Kind: core.KindString, Str: name}},
			{Key: "active", Value: core.Value{Kind: core.KindBool, Bool: active}}}
	}
	before := row("a@example", "Alice", false)
	if err = manager.ApplyChange(doc.DocumentChange{Collection: "app.docs", DocID: 1, Version: 1, After: before}, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	applied := false
	if err = manager.ApplyChange(doc.DocumentChange{Collection: "app.docs", DocID: 2, Version: 2, After: row("a@example", "Bob", true)}, func() error { applied = true; return nil }); !core.IsKind(err, core.KindDuplicateKey) || applied {
		t.Fatalf("unique preflight %t %v", applied, err)
	}
	active, _ := manager.GetIndex("active")
	if active.Stats().Entries != 0 || !active.Spec().Hidden {
		t.Fatalf("partial index %+v", active.Stats())
	}
	after := row("b@example", "Alice", true)
	change := doc.DocumentChange{Collection: "app.docs", DocID: 1, Version: 3, Before: before, After: after}
	diskErr := errors.New("write failed")
	if err = manager.ApplyChange(change, func() error { return diskErr }); !errors.Is(err, diskErr) || active.Stats().Entries != 0 {
		t.Fatalf("failed write leaked index entries: %v %+v", err, active.Stats())
	}
	if err = manager.ApplyChange(change, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	idx, _ := manager.GetIndex("unique")
	old, err := EncodeKey([]core.Value{{Kind: core.KindString, Str: "a@example"}})
	if err != nil {
		t.Fatal(err)
	}
	refs, err := idx.LookupEq(old)
	if err != nil || len(refs) != 0 {
		t.Fatalf("current refs %+v %v", refs, err)
	}
	var historical []DocRef
	err = idx.(*managedIndex).ScanRangeAt(&old, &old, false, 1, func(_ IndexKey, r DocRef) error { historical = append(historical, r); return nil })
	if err != nil || len(historical) != 1 || historical[0].DocID != 1 {
		t.Fatalf("historical refs %+v %v", historical, err)
	}
	if err = manager.DropIndex("active"); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenManager("app.docs", manager.path[:len(manager.path)-len("/indexes.json")], nil)
	if err != nil || len(reopened.ListIndexes()) != 1 {
		t.Fatalf("catalog after reopen %v", err)
	}
}

func TestManagerSparseHiddenValidationReplayAndConcurrentReads(t *testing.T) {
	manager, err := OpenManager("app.docs", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = manager.CreateIndex(IndexSpec{}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty spec %v", err)
	}
	sparse := SimpleIndexSpec("sparse", "email")
	sparse.Sparse = true
	if err = manager.CreateIndex(sparse); err != nil {
		t.Fatal(err)
	}
	if err = manager.CreateIndex(sparse); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("duplicate name %v", err)
	}
	partialSparse := SimpleIndexSpec("both", "email")
	partialSparse.Sparse = true
	partialSparse.PartialFilter = `{"active":true}`
	if err = manager.CreateIndex(partialSparse); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("sparse+partial %v", err)
	}
	hidden := SimpleIndexSpec("hidden", "name")
	hidden.Hidden = true
	if err = manager.CreateIndex(hidden); err != nil {
		t.Fatal(err)
	}
	ttl := SimpleIndexSpec("ttl", "created")
	expire := int64(60)
	ttl.ExpireAfterSecs = &expire
	if err = manager.CreateIndex(ttl); err != nil {
		t.Fatal(err)
	}
	if specs := manager.TTLIndexes(); len(specs) != 1 || specs[0].Name != "ttl" {
		t.Fatalf("ttl mapping %+v", specs)
	}

	var captured []wal.IndexOpPayload
	manager.WALCommit = func(_ doc.DocumentChange, deltas []wal.IndexOpPayload, commit func() error) error {
		captured = append(captured, deltas...)
		return commit()
	}
	withEmail := core.Document{{Key: "email", Value: core.Value{Kind: core.KindString, Str: "a@example"}}, {Key: "name", Value: core.Value{Kind: core.KindString, Str: "Ada"}}, {Key: "created", Value: core.Value{Kind: core.KindDateTime, TimeMs: 10}}}
	withoutEmail := core.Document{{Key: "name", Value: core.Value{Kind: core.KindString, Str: "Bob"}}, {Key: "created", Value: core.Value{Kind: core.KindDateTime, TimeMs: 11}}}
	if err = manager.ApplyChange(doc.DocumentChange{Collection: "app.docs", DocID: 1, Version: 1, After: withEmail}, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err = manager.ApplyChange(doc.DocumentChange{Collection: "app.docs", DocID: 2, Version: 2, After: withoutEmail}, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	idx, _ := manager.GetIndex("sparse")
	if idx.Stats().Entries != 1 {
		t.Fatalf("sparse entries %+v", idx.Stats())
	}
	hiddenIdx, _ := manager.GetIndex("hidden")
	if !hiddenIdx.Spec().Hidden || hiddenIdx.Stats().Entries != 2 {
		t.Fatalf("hidden %+v %+v", hiddenIdx.Spec(), hiddenIdx.Stats())
	}

	replay, err := OpenManager("app.docs", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = replay.CreateIndex(sparse); err != nil {
		t.Fatal(err)
	}
	if err = replay.CreateIndex(hidden); err != nil {
		t.Fatal(err)
	}
	if err = replay.CreateIndex(ttl); err != nil {
		t.Fatal(err)
	}
	for _, op := range captured {
		if err = replay.ReplayIndexOp(op); err != nil {
			t.Fatal(err)
		}
	}
	key, err := EncodeKey([]core.Value{{Kind: core.KindString, Str: "a@example"}})
	if err != nil {
		t.Fatal(err)
	}
	refs, err := replay.mustIndex(t, "sparse").LookupEq(key)
	if err != nil || len(refs) != 1 || refs[0].DocID != 1 {
		t.Fatalf("replay %+v %v", refs, err)
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := idx.LookupEq(key); err != nil {
				t.Errorf("concurrent lookup %v", err)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		updated := core.Document{{Key: "email", Value: core.Value{Kind: core.KindString, Str: "c@example"}}, {Key: "name", Value: core.Value{Kind: core.KindString, Str: "Ada"}}, {Key: "created", Value: core.Value{Kind: core.KindDateTime, TimeMs: 12}}}
		if err := manager.ApplyChange(doc.DocumentChange{Collection: "app.docs", DocID: 1, Version: 3, Before: withEmail, After: updated}, func() error { return nil }); err != nil {
			t.Errorf("update %v", err)
		}
	}()
	wg.Wait()
}

func (m *Manager) mustIndex(t *testing.T, name string) Index {
	t.Helper()
	idx, ok := m.GetIndex(name)
	if !ok {
		t.Fatalf("missing index %q", name)
	}
	return idx
}
