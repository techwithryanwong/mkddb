package index

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

type memRebuildSource struct {
	mu         sync.Mutex
	docs       map[uint64]BuildDoc
	failOnCall int
	calls      int
}

func newMemRebuildSource(docs map[uint64]BuildDoc) *memRebuildSource {
	return &memRebuildSource{docs: docs}
}

func (s *memRebuildSource) ScanAfter(afterDocID uint64, limit int, fn func(DocRef, core.Document) error) (uint64, bool, error) {
	s.mu.Lock()
	s.calls++
	if s.failOnCall > 0 && s.calls == s.failOnCall {
		s.mu.Unlock()
		return 0, false, errors.New("injected scan failure")
	}
	var ids []uint64
	for id := range s.docs {
		if id > afterDocID {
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
		batch = append(batch, s.docs[id])
	}
	next := ids[n-1]
	done := n == len(ids)
	s.mu.Unlock()
	for _, d := range batch {
		if err := fn(d.Ref, d.Doc); err != nil {
			return 0, false, err
		}
	}
	return next, done, nil
}

func makeRecoveryDocs(n int) map[uint64]BuildDoc {
	docs := make(map[uint64]BuildDoc, n)
	for i := 1; i <= n; i++ {
		id := uint64(i)
		docs[id] = BuildDoc{
			Ref: DocRef{DocID: id, Version: uint64(i)},
			Doc: makeBuildDoc(i, i%11, i%29),
		}
	}
	return docs
}

func entriesForDocs(t *testing.T, spec IndexSpec, docs map[uint64]BuildDoc) []IndexEntry {
	t.Helper()
	var out []IndexEntry
	for _, d := range docs {
		es, err := BuildDocKeys(spec, d.Ref, d.Doc)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, es...)
	}
	return NormalizeIndexEntries(out)
}

func TestIndexFileVerifyOrRebuild(t *testing.T) {
	spec := testBuildSpec()
	path := IndexFilePath(t.TempDir(), spec.Name)
	docs := makeRecoveryDocs(10)
	entries := entriesForDocs(t, spec, docs)
	f, err := WriteIndexFileAtomic(path, "coll", spec.Name, 3, entries)
	if err != nil {
		t.Fatal(err)
	}
	if f.Header.EntryCount != uint64(len(entries)) || f.Header.Epoch != 3 || f.Header.Collection != "coll" || f.Header.FormatVersion != IndexFileFormatVersion {
		t.Fatalf("header=%+v", f.Header)
	}
	res, err := VerifyOrRebuild(spec, path, func() error { t.Fatal("rebuild should not be called"); return nil })
	if err != nil || res.Rebuilt || res.Entries != uint64(len(entries)) {
		t.Fatalf("verify=%+v err=%v", res, err)
	}
	// Deterministic encoding.
	img, _ := EncodeIndexFile("coll", spec.Name, 3, entries)
	img2, _ := EncodeIndexFile("coll", spec.Name, 3, append([]IndexEntry(nil), entries...))
	if string(img) != string(img2) {
		t.Fatal("index file encoding not deterministic")
	}
	if _, err := ParseIndexFile(img[:len(img)/2]); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("truncated parse err=%v", err)
	}
	// Corrupt body byte -> checksum error.
	bad := append([]byte(nil), img...)
	bad[len(bad)/2] ^= 0xff
	if _, err := ParseIndexFile(bad); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("corrupt body err=%v", err)
	}
	if err := os.WriteFile(path, bad, 0o600); err != nil {
		t.Fatal(err)
	}
	rebuilds := 0
	rebuild := func() error {
		rebuilds++
		_, werr := WriteIndexFileAtomic(path, "coll", spec.Name, 3, entries)
		return werr
	}
	res, err = VerifyOrRebuild(spec, path, rebuild)
	if err != nil || !res.Rebuilt || res.Entries != uint64(len(entries)) || rebuilds != 1 {
		t.Fatalf("rebuild corrupt=%+v err=%v rebuilds=%d", res, err, rebuilds)
	}
	// Missing file -> rebuild.
	missing := filepath.Join(t.TempDir(), "missing.idx")
	rebuildCalls := 0
	res, err = VerifyOrRebuild(spec, missing, func() error {
		rebuildCalls++
		_, werr := WriteIndexFileAtomic(missing, "coll", spec.Name, 1, entries)
		return werr
	})
	if err != nil || !res.Rebuilt || rebuildCalls != 1 {
		t.Fatalf("missing rebuild=%+v err=%v calls=%d", res, err, rebuildCalls)
	}
	// Missing file without rebuild -> error.
	if _, err := VerifyOrRebuild(spec, filepath.Join(t.TempDir(), "none.idx"), nil); err == nil {
		t.Fatal("expected error for missing file without rebuild")
	}
	// Header name mismatch -> rebuild.
	wrong := IndexFilePath(t.TempDir(), "other")
	if _, err := WriteIndexFileAtomic(wrong, "coll", "other", 1, entries); err != nil {
		t.Fatal(err)
	}
	rebuiltWrong := false
	res, err = VerifyOrRebuild(spec, wrong, func() error {
		rebuiltWrong = true
		_, werr := WriteIndexFileAtomic(wrong, "coll", spec.Name, 1, entries)
		return werr
	})
	if err != nil || !res.Rebuilt || !rebuiltWrong {
		t.Fatalf("name mismatch rebuild=%+v err=%v rebuilt=%v", res, err, rebuiltWrong)
	}
	// Rebuild error propagates.
	if _, err := VerifyOrRebuild(spec, path+"-x", func() error { return errors.New("rebuild failed") }); err == nil || err.Error() != "rebuild failed" {
		t.Fatalf("rebuild error=%v", err)
	}
	// Unsupported format version detected.
	fb := append([]byte(nil), img...)
	// Re-encode with bad format by manipulating parsed bytes is CRC protected;
	// instead verify ParseIndexFile rejects bad magic.
	badMagic := append([]byte(nil), img...)
	copy(badMagic[:8], []byte("BADMAGIC"))
	if _, err := ParseIndexFile(badMagic); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("bad magic err=%v", err)
	}
	_ = fb
}

type fakeDeltaReader struct {
	mu   sync.Mutex
	ops  []IndexDelta
	err  error
	seen []core.LSN
}

func (r *fakeDeltaReader) IndexOpsAfter(collection string, after core.LSN) ([]IndexDelta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seen = append(r.seen, after)
	if r.err != nil {
		return nil, r.err
	}
	var out []IndexDelta
	for _, d := range r.ops {
		if d.LSN > after {
			out = append(out, d)
		}
	}
	return out, nil
}

func TestWALReplayIdempotentStaleAndTornPage(t *testing.T) {
	spec := testBuildSpec()
	dir := t.TempDir()
	path := IndexFilePath(dir, spec.Name)

	docs := makeRecoveryDocs(16)
	// Initial index contains docs 1..15.
	initial := map[uint64]BuildDoc{}
	for id := 1; id <= 15; id++ {
		initial[uint64(id)] = docs[uint64(id)]
	}
	initialEntries := entriesForDocs(t, spec, initial)
	if _, err := WriteIndexFileAtomic(path, "coll", spec.Name, 7, initialEntries); err != nil {
		t.Fatal(err)
	}

	// Final collection state: doc 5 deleted, doc 2 and doc 3 updated, doc 16
	// inserted.
	finalDocs := map[uint64]BuildDoc{}
	for id, d := range initial {
		finalDocs[id] = d
	}
	delete(finalDocs, 5)
	finalDocs[2] = BuildDoc{Ref: DocRef{DocID: 2, Version: 11}, Doc: makeBuildDoc(2, 4, 44)}
	finalDocs[3] = BuildDoc{Ref: DocRef{DocID: 3, Version: 13}, Doc: makeBuildDoc(3, 9, 99)}
	finalDocs[16] = BuildDoc{Ref: DocRef{DocID: 16, Version: 20}, Doc: makeBuildDoc(16, 7, 77)}
	ref := entriesForDocs(t, spec, finalDocs)

	keyFor := func(d BuildDoc) IndexKey {
		keys, err := ComputeDocKeys(spec, d.Doc)
		if err != nil || len(keys) != 1 {
			t.Fatalf("keys=%v err=%v", keys, err)
		}
		return keys[0]
	}
	old2 := keyFor(docs[2])
	new2 := keyFor(finalDocs[2])
	old3 := keyFor(docs[3])
	new3 := keyFor(finalDocs[3])
	old5 := keyFor(docs[5])
	new16 := keyFor(finalDocs[16])

	reader := &fakeDeltaReader{ops: []IndexDelta{
		{LSN: 1, Payload: NewIndexOpInsert(1, 16, 20, new16)},    // <= checkpoint, ignored
		{LSN: 10, Payload: NewIndexOpInsert(1, 16, 20, new16)},   // insert doc16
		{LSN: 11, Payload: NewIndexOpDelete(1, 2, 11, old2)},     // update doc2: remove old
		{LSN: 12, Payload: NewIndexOpInsert(1, 2, 11, new2)},     // update doc2: add new
		{LSN: 13, Payload: NewIndexOpDelete(1, 5, 12, old5)},     // delete doc5
		{LSN: 14, Payload: NewIndexOpDelete(1, 3, 13, old3)},     // update doc3 old
		{LSN: 15, Payload: NewIndexOpInsert(1, 3, 13, new3)},     // update doc3 new
		{LSN: 16, Payload: NewIndexOpInsert(1, 2, 1, old2)},      // stale insert (older ver) ignored-ish
		{LSN: 17, Payload: NewIndexOpDelete(1, 16, 19, new16)},   // stale delete (older ver) ignored
		{LSN: 18, Payload: NewIndexOpInsert(999, 16, 20, new16)}, // different index id ignored
	}}
	res, err := ReplayIndexWAL(path, 1, reader, "coll", 5, spec)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Replayed || res.Entries != uint64(len(ref)) {
		t.Fatalf("replay=%+v want entries=%d", res, len(ref))
	}
	f1, err := ReadIndexFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !IndexEntriesEqual(f1.Entries, ref) {
		t.Fatalf("replayed entries (%d) != reference (%d)", len(f1.Entries), len(ref))
	}
	if f1.Header.Epoch != 7 {
		t.Fatalf("replay changed epoch: %d", f1.Header.Epoch)
	}
	// Idempotent replay: replay the same deltas again from 0.
	if _, err := ReplayIndexWAL(path, 1, reader, "coll", 0, spec); err != nil {
		t.Fatal(err)
	}
	f2, err := ReadIndexFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !IndexEntriesEqual(f2.Entries, ref) || len(f2.Entries) != len(f1.Entries) {
		t.Fatal("replay not idempotent")
	}

	// ApplyIndexDeltas version semantics: delete older version doesn't remove.
	cur := []IndexEntry{{Key: new16, DocID: 16, Version: 20}}
	out := ApplyIndexDeltas(cur, []IndexDelta{{LSN: 1, Payload: NewIndexOpDelete(1, 16, 5, new16)}}, 1)
	if len(out) != 1 {
		t.Fatalf("stale delete removed entry: %+v", out)
	}
	out = ApplyIndexDeltas(cur, []IndexDelta{{LSN: 2, Payload: NewIndexOpInsert(1, 16, 10, new16)}}, 1)
	if len(out) != 1 || out[0].Version != 20 {
		t.Fatalf("stale insert regressed version: %+v", out)
	}

	// Torn index page -> corrupt; verify-or-rebuild from source produces the
	// same entries deterministically.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)/2] ^= 0x55
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadIndexFile(path); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("torn page err=%v", err)
	}
	src := newMemRebuildSource(finalDocs)
	rebuild := func() error {
		_, rerr := RebuildIndexFile(spec, path, src, RebuildOptions{Collection: "coll", Epoch: 7, ChunkSize: 4})
		return rerr
	}
	vr, err := VerifyOrRebuild(spec, path, rebuild)
	if err != nil || !vr.Rebuilt || vr.Entries != uint64(len(ref)) {
		t.Fatalf("verify-or-rebuild=%+v err=%v", vr, err)
	}
	f3, _ := ReadIndexFile(path)
	if !IndexEntriesEqual(f3.Entries, ref) {
		t.Fatal("rebuilt entries != reference")
	}
	// Deterministic rebuild: second rebuild produces byte-identical file.
	img1, _ := EncodeIndexFile("coll", spec.Name, 7, f3.Entries)
	if _, err := RebuildIndexFile(spec, path, newMemRebuildSource(finalDocs), RebuildOptions{Collection: "coll", Epoch: 7, ChunkSize: 3}); err != nil {
		t.Fatal(err)
	}
	f4, _ := ReadIndexFile(path)
	img2, _ := EncodeIndexFile("coll", spec.Name, 7, f4.Entries)
	if string(img1) != string(img2) {
		t.Fatal("rebuild not deterministic")
	}

	// Replay with no reader / empty deltas leaves file unchanged.
	if res, err := ReplayIndexWAL(path, 1, &fakeDeltaReader{}, "coll", 0, spec); err != nil || res.Replayed {
		t.Fatalf("empty replay res=%+v err=%v", res, err)
	}
}

type realWALReader struct {
	wal *wal.WAL
}

func (r *realWALReader) IndexOpsAfter(collection string, after core.LSN) ([]IndexDelta, error) {
	since := after + 1
	if since == 0 {
		since = 1
	}
	it := r.wal.Iterator(since)
	defer it.Close()
	var out []IndexDelta
	for {
		rec, err := it.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if rec.Type != wal.RecIndexOp {
			continue
		}
		p, err := wal.DecodeIndexOpPayload(rec.Payload)
		if err != nil {
			return nil, err
		}
		out = append(out, IndexDelta{LSN: rec.LSN, Payload: p})
	}
	return out, nil
}

func TestWALIndexOpCommitProtocolRecovery(t *testing.T) {
	spec := testBuildSpec()
	dir := t.TempDir()
	wlog, err := wal.Open(dir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	path := IndexFilePath(dir, spec.Name)
	// Initial index: docs 1..5.
	docs := makeRecoveryDocs(8)
	initial := map[uint64]BuildDoc{}
	for id := 1; id <= 5; id++ {
		initial[uint64(id)] = docs[uint64(id)]
	}
	if _, err := WriteIndexFileAtomic(path, "coll", spec.Name, 1, entriesForDocs(t, spec, initial)); err != nil {
		t.Fatal(err)
	}
	// Index deltas in the same node-level WAL as data mutations:
	//   insert doc6, delete doc2, plus interspersed data records to check
	//   filtering by record type.
	appendRec := func(typ wal.RecordType, payload []byte) {
		t.Helper()
		rec := wal.NewRecord(0, 1, 42, true, typ, payload)
		if _, err := wlog.Append(rec); err != nil {
			t.Fatal(err)
		}
	}
	d6 := docs[6]
	k6, _ := ComputeDocKeys(spec, d6.Doc)
	k2Keys, _ := ComputeDocKeys(spec, docs[2].Doc)
	k2 := k2Keys[0]
	ins6 := NewIndexOpInsert(7, 6, 9, k6[0])
	appendRec(wal.RecInsert, wal.EncodeInsertPayload(wal.InsertPayload{DocID: 6, Version: 9, Data: []byte("x")}))
	appendRec(wal.RecIndexOp, ins6.EncodePayload())
	appendRec(wal.RecDelete, wal.EncodeDeletePayload(wal.DeletePayload{DocID: 2, Version: 10}))
	appendRec(wal.RecIndexOp, NewIndexOpDelete(7, 2, 10, k2).EncodePayload())
	if err := wlog.Sync(); err != nil {
		t.Fatal(err)
	}

	// Expected final entries.
	final := map[uint64]BuildDoc{}
	for id := 1; id <= 5; id++ {
		final[uint64(id)] = docs[uint64(id)]
	}
	final[6] = BuildDoc{Ref: DocRef{DocID: 6, Version: 9}, Doc: d6.Doc}
	delete(final, 2)
	ref := entriesForDocs(t, spec, final)

	// Replay from a checkpoint after the first index op? Simulate checkpoint
	// LSN 0 (no checkpoint): all records are replayed, data records skipped.
	reader := &realWALReader{wal: wlog}
	res, err := ReplayIndexWAL(path, 7, reader, "coll", 0, spec)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Replayed || res.Entries != uint64(len(ref)) {
		t.Fatalf("WAL replay res=%+v want=%d", res, len(ref))
	}
	f, err := ReadIndexFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !IndexEntriesEqual(f.Entries, ref) {
		t.Fatal("real WAL replay entries != reference")
	}
	// Replay only records after a checkpoint LSN beyond all index records ->
	// no change.
	if _, err := ReplayIndexWAL(path, 7, reader, "coll", 100, spec); err != nil {
		t.Fatal(err)
	}
	fAfter, _ := ReadIndexFile(path)
	if !IndexEntriesEqual(fAfter.Entries, ref) {
		t.Fatal("after-checkpoint replay changed entries")
	}
	// WAL payload encoding roundtrip.
	raw := wal.EncodeIndexOpPayload(ins6)
	dec, err := wal.DecodeIndexOpPayload(raw)
	if err != nil || dec.IndexID != 7 || dec.DocID != 6 || dec.Version != 9 || dec.Op != IndexDeltaInsert || string(dec.Key) != string(k6[0].Bytes) {
		t.Fatalf("payload roundtrip=%+v err=%v", dec, err)
	}
	if err := wlog.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestRebuildIndexResumable(t *testing.T) {
	spec := testBuildSpec()
	dir := t.TempDir()
	docs := makeRecoveryDocs(40)
	// Fresh reference rebuild.
	freshPath := IndexFilePath(dir, "fresh")
	freshRes, err := RebuildIndexFile(spec, freshPath, newMemRebuildSource(docs), RebuildOptions{Collection: "coll", Epoch: 2, ChunkSize: 7})
	if err != nil {
		t.Fatal(err)
	}
	freshFile, err := ReadIndexFile(freshPath)
	if err != nil {
		t.Fatal(err)
	}
	if freshRes.Entries != freshFile.Header.EntryCount {
		t.Fatalf("res entries=%d header=%d", freshRes.Entries, freshFile.Header.EntryCount)
	}
	// Interrupted rebuild: fail during the 3rd chunk; state file survives.
	resumePath := IndexFilePath(dir, "resumed")
	statePath := filepath.Join(dir, "resumed.rebuild.state")
	src := newMemRebuildSource(docs)
	src.failOnCall = 3
	if _, err := RebuildIndexFile(spec, resumePath, src, RebuildOptions{Collection: "coll", Epoch: 2, ChunkSize: 7, StatePath: statePath}); err == nil {
		t.Fatal("expected interrupted rebuild error")
	}
	if _, err := os.Stat(statePath); err != nil {
		t.Fatalf("rebuild state not saved: %v", err)
	}
	if _, err := os.Stat(resumePath); err == nil {
		t.Fatal("partial rebuild must not publish the index file")
	}
	// Resume from saved progress producing the same entries as fresh.
	src2 := newMemRebuildSource(docs)
	res, err := RebuildIndexFile(spec, resumePath, src2, RebuildOptions{Collection: "coll", Epoch: 2, ChunkSize: 7, StatePath: statePath, Resume: true})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Rebuilt || res.Entries != freshRes.Entries {
		t.Fatalf("resumed rebuild=%+v want entries=%d", res, freshRes.Entries)
	}
	resumedFile, err := ReadIndexFile(resumePath)
	if err != nil {
		t.Fatal(err)
	}
	if !IndexEntriesEqual(resumedFile.Entries, freshFile.Entries) {
		t.Fatal("resumed rebuild entries != fresh rebuild")
	}
	if _, err := os.Stat(statePath); !os.IsNotExist(err) {
		t.Fatalf("rebuild state should be removed after completion: %v", err)
	}
}

func TestIndexRecoveryHookEpochsManifestAndReplay(t *testing.T) {
	spec := testBuildSpec()
	dir := t.TempDir()
	docs := makeRecoveryDocs(12)
	initial := map[uint64]BuildDoc{}
	for id := 1; id <= 8; id++ {
		initial[uint64(id)] = docs[uint64(id)]
	}
	initialEntries := entriesForDocs(t, spec, initial)

	reader := &fakeDeltaReader{}
	// New epoch (2) index starts with docs 1..8, then WAL tail inserts doc 9
	// and deletes doc 3 after checkpoint LSN 50.
	k9, _ := ComputeDocKeys(spec, docs[9].Doc)
	k3, _ := ComputeDocKeys(spec, docs[3].Doc)
	reader.ops = []IndexDelta{
		{LSN: 60, Payload: NewIndexOpInsert(5, 9, 30, k9[0])},
		{LSN: 61, Payload: NewIndexOpDelete(5, 3, 31, k3[0])},
	}
	rebuildCalls := 0
	hook := NewIndexRecoveryHook(RecoveryHookConfig{
		Specs: func(collection string) []IndexSpec {
			if collection == "coll" {
				return []IndexSpec{spec}
			}
			return nil
		},
		Reader:  reader,
		IndexID: func(collection, indexName string) uint32 { return 5 },
		Rebuild: func(collection string, s IndexSpec, indexPath string, epoch uint64) error {
			rebuildCalls++
			// Rebuild from snapshot state (docs 1..8); WAL deltas are replayed
			// afterwards by the hook.
			_, err := RebuildIndexFile(s, indexPath, newMemRebuildSource(initial), RebuildOptions{Collection: collection, Epoch: epoch, ChunkSize: 4})
			return err
		},
	})

	// Case 1: missing index file + manifest inventory epoch 2.
	manifest := &storage.Manifest{
		Name: "coll",
		Files: []storage.ManifestFile{
			{Kind: "index", Name: spec.Name, Generation: 2},
		},
		CheckpointLSN: 50,
	}
	if err := hook.RecoverIndexes("coll", dir, manifest); err != nil {
		t.Fatal(err)
	}
	if rebuildCalls != 1 {
		t.Fatalf("rebuild calls=%d want 1", rebuildCalls)
	}
	f, err := ReadIndexFile(IndexFilePath(dir, spec.Name))
	if err != nil {
		t.Fatal(err)
	}
	if f.Header.Epoch != 2 {
		t.Fatalf("epoch=%d want 2", f.Header.Epoch)
	}
	expected := map[uint64]BuildDoc{}
	for id := 1; id <= 8; id++ {
		expected[uint64(id)] = docs[uint64(id)]
	}
	expected[9] = BuildDoc{Ref: DocRef{DocID: 9, Version: 30}, Doc: docs[9].Doc}
	delete(expected, 3)
	ref := entriesForDocs(t, spec, expected)
	if !IndexEntriesEqual(f.Entries, ref) {
		t.Fatalf("hook entries (%d) != reference (%d)", len(f.Entries), len(ref))
	}
	// Manifest inventory refreshed.
	var inv *storage.ManifestFile
	for i := range manifest.Files {
		if manifest.Files[i].Kind == "index" && manifest.Files[i].Name == spec.Name {
			inv = &manifest.Files[i]
		}
	}
	if inv == nil || inv.Generation != 2 || inv.SizeBytes <= 0 || inv.Checksum == 0 || inv.Path == "" {
		t.Fatalf("manifest inventory not updated: %+v", inv)
	}
	if inv.Checksum != f.FileCRC || inv.SizeBytes != int64(len(mustEncodeIndexFile("coll", spec.Name, f.Header.Epoch, f.Entries))) {
		t.Fatalf("manifest inventory mismatch: %+v vs file crc=%d", inv, f.FileCRC)
	}

	// Case 2: valid file with correct epoch but still => WAL replay is
	// idempotent and rebuild not triggered (calls stay the same).
	if err := hook.RecoverIndexes("coll", dir, manifest); err != nil {
		t.Fatal(err)
	}
	if rebuildCalls != 1 {
		t.Fatalf("unexpected rebuild on valid recovered index: %d", rebuildCalls)
	}

	// Case 3: stale epoch (file epoch 1 vs manifest generation 2) => rebuild.
	if _, err := WriteIndexFileAtomic(IndexFilePath(dir, spec.Name), "coll", spec.Name, 1, initialEntries); err != nil {
		t.Fatal(err)
	}
	if err := hook.RecoverIndexes("coll", dir, manifest); err != nil {
		t.Fatal(err)
	}
	if rebuildCalls != 2 {
		t.Fatalf("stale epoch rebuild calls=%d want 2", rebuildCalls)
	}
	f, _ = ReadIndexFile(IndexFilePath(dir, spec.Name))
	if f.Header.Epoch != 2 {
		t.Fatalf("after stale rebuild epoch=%d", f.Header.Epoch)
	}
	if !IndexEntriesEqual(f.Entries, ref) {
		t.Fatal("stale rebuild entries mismatch")
	}

	// Case 4: corrupt index file => rebuilt.
	badData, err := os.ReadFile(IndexFilePath(dir, spec.Name))
	if err != nil {
		t.Fatal(err)
	}
	badData[len(badData)/2] ^= 0x42
	if err := os.WriteFile(IndexFilePath(dir, spec.Name), badData, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := hook.RecoverIndexes("coll", dir, manifest); err != nil {
		t.Fatal(err)
	}
	if rebuildCalls != 3 {
		t.Fatalf("corrupt rebuild calls=%d want 3", rebuildCalls)
	}
	f, err = ReadIndexFile(IndexFilePath(dir, spec.Name))
	if err != nil || !IndexEntriesEqual(f.Entries, ref) {
		t.Fatalf("corrupt recovery: err=%v equal=%v", err, err == nil && IndexEntriesEqual(f.Entries, ref))
	}

	// Case 5: reader failure propagates (except corrupt), and nil specs no-op.
	reader.err = errors.New("wal read failure")
	if err := hook.RecoverIndexes("coll", dir, manifest); err == nil {
		t.Fatal("expected WAL reader error")
	}
	reader.err = nil
	if err := hook.RecoverIndexes("unknown", dir, manifest); err != nil {
		t.Fatalf("unknown collection should be no-op: %v", err)
	}
}
