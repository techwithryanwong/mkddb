package index

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func TestIndexUniqueConstraintStressConcurrentWriters(t *testing.T) {
	mgr, err := OpenManager("app.users", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	spec := SimpleIndexSpec("email_unique", "email")
	spec.Unique = true
	if err := mgr.CreateIndex(spec); err != nil {
		t.Fatal(err)
	}
	const workers = 16
	const perWorker = 40
	var hotWinners atomic.Int64
	var uniqueFailures atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			// All workers race for the same hot key; exactly one must win.
			id := core.DocID(100000 + w)
			d := core.Document{{Key: "_id", Value: strVal(fmt.Sprintf("hot-%d", w))}, {Key: "email", Value: strVal("hot@example.com")}}
			err := mgr.ApplyChange(doc.DocumentChange{Collection: "app.users", DocID: id, Version: 1, After: d}, func() error { return nil })
			if err == nil {
				hotWinners.Add(1)
			} else if !core.IsKind(err, core.KindDuplicateKey) {
				t.Errorf("hot key error = %v", err)
			}
			// Per-worker unique keys must all succeed.
			for i := 0; i < perWorker; i++ {
				id := core.DocID(w*1000 + i + 1)
				email := fmt.Sprintf("w%d-u%d@example.com", w, i)
				d := core.Document{{Key: "_id", Value: strVal(fmt.Sprintf("u-%d-%d", w, i))}, {Key: "email", Value: strVal(email)}}
				if err := mgr.ApplyChange(doc.DocumentChange{Collection: "app.users", DocID: id, Version: 1, After: d}, func() error { return nil }); err != nil {
					uniqueFailures.Add(1)
					t.Errorf("unique key %s failed: %v", email, err)
				}
			}
		}(w)
	}
	close(start)
	wg.Wait()
	if hotWinners.Load() != 1 {
		t.Fatalf("hot key winners = %d want 1", hotWinners.Load())
	}
	if uniqueFailures.Load() != 0 {
		t.Fatalf("unique failures = %d", uniqueFailures.Load())
	}
	idx, _ := mgr.GetIndex("email_unique")
	// Every indexed email must map to at most one live DocID.
	keys := []string{"hot@example.com"}
	for w := 0; w < workers; w++ {
		for i := 0; i < perWorker; i++ {
			keys = append(keys, fmt.Sprintf("w%d-u%d@example.com", w, i))
		}
	}
	for _, email := range keys {
		key, err := EncodeKey([]core.Value{strVal(email)})
		if err != nil {
			t.Fatal(err)
		}
		refs, err := idx.LookupEq(key)
		if err != nil {
			t.Fatal(err)
		}
		if len(refs) != 1 {
			t.Fatalf("email %s refs = %d want 1", email, len(refs))
		}
	}
	// A failed commit must not leak the unique reservation/entry.
	beforeMatch := doc.DocumentChange{
		Collection: "app.users", DocID: 500001, Version: 1,
		After: core.Document{{Key: "email", Value: strVal("rollback@example.com")}},
	}
	boom := fmt.Errorf("commit failed")
	if err := mgr.ApplyChange(beforeMatch, func() error { return boom }); err == nil {
		t.Fatal("expected commit failure")
	}
	key, _ := EncodeKey([]core.Value{strVal("rollback@example.com")})
	if refs, err := idx.LookupEq(key); err != nil || len(refs) != 0 {
		t.Fatalf("failed commit leaked unique entry: %v %v", refs, err)
	}
	if err := mgr.ApplyChange(beforeMatch, func() error { return nil }); err != nil {
		t.Fatalf("re-insert after failed commit: %v", err)
	}
}

type rebuildScanAdapter struct {
	src  *diffSource
	spec IndexSpec
}

func (a *rebuildScanAdapter) ScanAfter(after uint64, limit int, fn func(DocRef, core.Document) error) (uint64, bool, error) {
	a.src.mu.Lock()
	ids := make([]core.DocID, 0, len(a.src.docs))
	for id, rec := range a.src.docs {
		if !rec.Deleted && uint64(id) > after {
			ids = append(ids, id)
		}
	}
	a.src.mu.Unlock()
	sortDocIDs(ids)
	if limit <= 0 {
		limit = len(ids)
	}
	visited := 0
	var last uint64 = after
	for i, id := range ids {
		if visited >= limit {
			return last, false, nil
		}
		a.src.mu.Lock()
		rec := a.src.docs[id]
		a.src.mu.Unlock()
		if rec.Deleted {
			continue
		}
		d, err := codec.DecodeBSON(rec.Bytes)
		if err != nil {
			return last, false, err
		}
		if err := fn(DocRef{DocID: uint64(id), Version: rec.Version}, d); err != nil {
			return last, false, err
		}
		visited++
		last = uint64(id)
		if i == len(ids)-1 {
			return last, true, nil
		}
	}
	return last, true, nil
}

func sortDocIDs(ids []core.DocID) {
	for i := 1; i < len(ids); i++ {
		for j := i; j > 0 && ids[j] < ids[j-1]; j-- {
			ids[j], ids[j-1] = ids[j-1], ids[j]
		}
	}
}

func TestIndexRebuildAfterTornPageAndManifestCrash(t *testing.T) {
	src := newDiffSource()
	for i := 1; i <= 150; i++ {
		id := core.DocID(i)
		age := int32(i % 60)
		status := []string{"a", "b", "c"}[i%3]
		d := makeDiffDoc(i, age, int32((i*7)%101), status, i%2 == 0, []string{"x", "y"}, fmt.Sprintf("u%d@example.com", i), "note", 1)
		if err := src.upsert(id, 1, d, false); err != nil {
			t.Fatal(err)
		}
	}
	spec := IndexSpec{Name: "age_idx", Kind: KindBTree, Keys: []IndexField{{Path: "age", Dir: Asc}}}
	collectionDir := filepath.Join(t.TempDir(), "collection")
	indexPath := IndexFilePath(collectionDir, spec.Name)
	adapter := &rebuildScanAdapter{src: src, spec: spec}
	res, err := RebuildIndexFile(spec, indexPath, adapter, RebuildOptions{Collection: "app.docs", Epoch: 3, ChunkSize: 20})
	if err != nil {
		t.Fatalf("initial rebuild: %v", err)
	}
	wantEntries := res.Entries
	original, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	// Deterministic rebuild produces byte-identical index file.
	indexPath2 := IndexFilePath(filepath.Join(t.TempDir(), "collection2"), spec.Name)
	if _, err := RebuildIndexFile(spec, indexPath2, adapter, RebuildOptions{Collection: "app.docs", Epoch: 3, ChunkSize: 17}); err != nil {
		t.Fatal(err)
	}
	rebuilt2, err := os.ReadFile(indexPath2)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(original, rebuilt2) {
		t.Fatal("deterministic rebuild produced different bytes")
	}
	// Simulated torn page: truncate file mid-page -> VerifyOrRebuild returns corrupt.
	tornPath := IndexFilePath(filepath.Join(t.TempDir(), "torn"), spec.Name)
	if err := os.MkdirAll(filepath.Dir(tornPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tornPath, original[:len(original)-100], 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyOrRebuild(spec, tornPath, nil); err == nil || !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("torn page verify error = %v", err)
	}
	vr, err := VerifyOrRebuild(spec, tornPath, func() error {
		_, err := RebuildIndexFile(spec, tornPath, adapter, RebuildOptions{Collection: "app.docs", Epoch: 3})
		return err
	})
	if err != nil || !vr.Rebuilt || vr.Entries != wantEntries {
		t.Fatalf("torn page rebuild = %+v err=%v want entries %d", vr, err, wantEntries)
	}
	// Flip a body byte to simulate bit rot.
	corruptPath := IndexFilePath(filepath.Join(t.TempDir(), "corrupt"), spec.Name)
	if err := os.MkdirAll(filepath.Dir(corruptPath), 0o755); err != nil {
		t.Fatal(err)
	}
	bad := append([]byte(nil), original...)
	bad[len(bad)/2] ^= 0xff
	if err := os.WriteFile(corruptPath, bad, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyOrRebuild(spec, corruptPath, nil); err == nil || !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("bit-rot verify error = %v", err)
	}
	if _, err := VerifyOrRebuild(spec, corruptPath, func() error {
		_, err := RebuildIndexFile(spec, corruptPath, adapter, RebuildOptions{Collection: "app.docs", Epoch: 3})
		return err
	}); err != nil {
		t.Fatalf("bit-rot rebuild: %v", err)
	}
	// Missing index file rebuild.
	missingPath := IndexFilePath(filepath.Join(t.TempDir(), "missing"), spec.Name)
	if _, err := VerifyOrRebuild(spec, missingPath, nil); err == nil || !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("missing file verify error = %v", err)
	}
	vr, err = VerifyOrRebuild(spec, missingPath, func() error {
		_, err := RebuildIndexFile(spec, missingPath, adapter, RebuildOptions{Collection: "app.docs", Epoch: 3})
		return err
	})
	if err != nil || !vr.Rebuilt || vr.Entries != wantEntries {
		t.Fatalf("missing rebuild = %+v err=%v", vr, err)
	}

	// Manifest crash: corrupt manifest on disk is detected; index recovery hook
	// repairs a stale/missing index inventory entry from collection data.
	manifest := &storage.Manifest{
		FormatVersion: 1, CollectionID: 9, Name: "app.docs",
		Files: []storage.ManifestFile{{Kind: "index", Name: spec.Name, Generation: 7}},
	}
	if err := manifest.StoreAtomic(collectionDir); err != nil {
		t.Fatal(err)
	}
	// Create an old-epoch index file at the canonical path; the hook must
	// rebuild it for the manifest epoch and refresh the inventory.
	oldPath := IndexFilePath(collectionDir, spec.Name)
	if _, err := RebuildIndexFile(spec, oldPath, adapter, RebuildOptions{Collection: "app.docs", Epoch: 2}); err != nil {
		t.Fatal(err)
	}
	hook := NewIndexRecoveryHook(RecoveryHookConfig{
		Specs: func(collection string) []IndexSpec {
			if collection == "app.docs" {
				return []IndexSpec{spec}
			}
			return nil
		},
		Rebuild: func(collection string, s IndexSpec, indexPath string, epoch uint64) error {
			_, err := RebuildIndexFile(s, indexPath, adapter, RebuildOptions{Collection: collection, Epoch: epoch})
			return err
		},
	})
	if err := hook.RecoverIndexes("app.docs", collectionDir, manifest); err != nil {
		t.Fatalf("RecoverIndexes: %v", err)
	}
	f, err := ReadIndexFile(oldPath)
	if err != nil {
		t.Fatal(err)
	}
	if f.Header.Epoch != 7 || uint64(len(f.Entries)) != wantEntries {
		t.Fatalf("recovered index header epoch=%d entries=%d want epoch 7 entries %d", f.Header.Epoch, len(f.Entries), wantEntries)
	}
	foundInventory := false
	for _, mf := range manifest.Files {
		if mf.Kind == "index" && mf.Name == spec.Name && mf.Generation == 7 && mf.Path != "" && mf.SizeBytes > 0 {
			foundInventory = true
		}
	}
	if !foundInventory {
		t.Fatalf("manifest inventory not refreshed: %+v", manifest.Files)
	}
	// Simulated torn manifest write is detected as corrupt.
	manifestPath := storage.ManifestPath(collectionDir)
	if err := os.WriteFile(manifestPath, []byte(`{"magic":"MKDOCUMENT_MANIFEST"`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := storage.LoadManifest(collectionDir); err == nil || !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("torn manifest load error = %v", err)
	}
}

func TestUniqueReservationConcurrentSafety(t *testing.T) {
	m := NewUniqueReservationManager()
	res := UniqueReservation{Collection: "c", Key: IndexKey{Bytes: []byte("k")}, DocID: 1, TxnID: 1}
	if err := m.Reserve(res); err != nil {
		t.Fatal(err)
	}
	res2 := res
	res2.TxnID = 2
	if err := m.Reserve(res2); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("second reserve error = %v", err)
	}
	if !m.IsReserved("c|k", 1) || m.IsReserved("c|k", 2) {
		t.Fatal("reservation ownership wrong")
	}
	if err := m.Release(res); err != nil {
		t.Fatal(err)
	}
	if err := m.Reserve(res2); err != nil {
		t.Fatalf("reserve after release: %v", err)
	}
	if err := m.Promote(res2); err != nil {
		t.Fatal(err)
	}
	res3 := res
	res3.TxnID = 3
	if err := m.Reserve(res3); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("reserve after promote error = %v", err)
	}
	// Concurrent reservations for distinct keys all succeed.
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r := UniqueReservation{Collection: "c", Key: IndexKey{Bytes: []byte(fmt.Sprintf("k-%d", i))}, DocID: uint64(i + 10), TxnID: uint64(i + 10)}
			if err := m.Reserve(r); err != nil {
				t.Errorf("distinct reserve %d: %v", i, err)
			}
		}(i)
	}
	wg.Wait()
}
