package repl

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func snapStrVal(s string) core.Value { return core.Value{Kind: core.KindString, Str: s} }

func snapDocBytes(t *testing.T, pairs ...string) []byte {
	t.Helper()
	d := make(core.Document, 0, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		d = append(d, core.Field{Key: pairs[i], Value: snapStrVal(pairs[i+1])})
	}
	raw, err := codec.EncodeBSON(d)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func snapApplyCmd(t *testing.T, sm *DirStateMachine, idx LogIndex, term Term, cmd StateCommand) {
	t.Helper()
	raw, err := EncodeStateCommand(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if err := sm.Apply(idx, term, raw); err != nil {
		t.Fatalf("apply index %d op %s: %v", idx, cmd.Op, err)
	}
}

type snapDocState struct {
	data    []byte
	version uint64
	deleted bool
}

func snapScanDocs(t *testing.T, sm *DirStateMachine, coll string) map[core.DocID]snapDocState {
	t.Helper()
	eng := sm.Engine()
	out := make(map[core.DocID]snapDocState)
	if err := eng.ScanDocs(coll, storage.SnapshotTS(^uint64(0)), func(r storage.DocRecord) error {
		out[r.DocID] = snapDocState{data: append([]byte(nil), r.Bytes...), version: r.Version}
		return nil
	}); err != nil {
		t.Fatalf("scan docs: %v", err)
	}
	for id := core.DocID(1); id <= 16; id++ {
		rec, ok, err := eng.GetDoc(coll, id, storage.SnapshotTS(^uint64(0)))
		if err != nil {
			t.Fatal(err)
		}
		if ok && rec.Deleted {
			out[id] = snapDocState{version: rec.Version, deleted: true}
		}
	}
	return out
}

func snapCompareDocs(t *testing.T, got, want map[core.DocID]snapDocState) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("doc count differs: got %d want %d\ngot=%v\nwant=%v", len(got), len(want), got, want)
	}
	for id, w := range want {
		g, ok := got[id]
		if !ok {
			t.Fatalf("doc %d missing", id)
		}
		if g.version != w.version || g.deleted != w.deleted || !bytes.Equal(g.data, w.data) {
			t.Fatalf("doc %d differs: got %+v want %+v", id, g, w)
		}
	}
}

func snapIndexFiles(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	idxDir := filepath.Join(dir, "default", "docs", "index")
	out := make(map[string][]byte)
	entries, err := os.ReadDir(idxDir)
	if err != nil {
		if os.IsNotExist(err) {
			return out
		}
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(idxDir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		out[e.Name()] = data
	}
	return out
}

func snapEqualFiles(a, b map[string][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || !bytes.Equal(av, bv) {
			return false
		}
	}
	return true
}

func snapRefs(t *testing.T, sm *DirStateMachine, indexName, field, value string) []index.DocRef {
	t.Helper()
	mgr := sm.managers["docs"]
	if mgr == nil {
		t.Fatal("docs manager missing")
	}
	idx, ok := mgr.GetIndex(indexName)
	if !ok {
		t.Fatalf("index %q missing", indexName)
	}
	key, err := index.EncodeKey([]core.Value{snapStrVal(value)})
	if err != nil {
		t.Fatal(err)
	}
	refs, err := idx.LookupEq(key)
	if err != nil {
		t.Fatal(err)
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].DocID < refs[j].DocID })
	return refs
}

func TestSnapshotBundleCodecTrackingAndCorruption(t *testing.T) {
	membership := RaftMembership{Voters: []NodeID{1, 2, 3}, Learners: []NodeID{4}}
	files := []SnapshotFile{
		{Path: "a/b.txt", Data: []byte("hello")},
		{Path: "c.bin", Data: []byte{0, 1, 2, 3}},
	}
	data := EncodeSnapshotFiles(files)
	decoded, err := DecodeSnapshotFiles(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != 2 || decoded[0].Path != "a/b.txt" || decoded[1].Path != "c.bin" || !bytes.Equal(decoded[0].Data, []byte("hello")) {
		t.Fatalf("file map roundtrip = %+v", decoded)
	}
	// Invalid paths and malformed archives are rejected.
	badFiles := []SnapshotFile{{Path: "../escape", Data: []byte("x")}}
	if _, err := DecodeSnapshotFiles(EncodeSnapshotFiles(badFiles)); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("path traversal err = %v", err)
	}
	for _, raw := range [][]byte{nil, {0, 1}, append(append([]byte(nil), data...), 0)} {
		if _, err := DecodeSnapshotFiles(raw); err == nil {
			t.Errorf("malformed file map accepted: %v", raw)
		}
	}
	dup := appendSnapshotU32(nil, 2)
	dup = appendSnapshotBytes(dup, []byte("x"))
	dup = appendSnapshotBytes(dup, []byte("a"))
	dup = appendSnapshotBytes(dup, []byte("x"))
	dup = appendSnapshotBytes(dup, []byte("b"))
	if _, err := DecodeSnapshotFiles(dup); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("duplicate path err = %v", err)
	}

	bundle := &SnapshotBundle{
		LastIncludedIndex: 77,
		LastIncludedTerm:  9,
		Membership:        membership,
		Config:            []byte(`{"election":"300ms"}`),
		CheckpointLSN:     55,
		Manifest:          EncodeSnapshotFiles([]SnapshotFile{{Path: "default/docs/manifest.json", Data: []byte("{}")}}),
		IndexManifest:     []byte(`{"docs":[]}`),
		IndexRebuild:      true,
		Data:              data,
	}
	raw := bundle.Encode()
	got, err := DecodeSnapshotBundle(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.LastIncludedIndex != 77 || got.LastIncludedTerm != 9 || got.CheckpointLSN != 55 ||
		!reflect.DeepEqual(got.Membership, membership) || !bytes.Equal(got.Config, bundle.Config) ||
		!got.IndexRebuild || !bytes.Equal(got.Manifest, bundle.Manifest) || !bytes.Equal(got.Data, data) {
		t.Fatalf("bundle roundtrip mismatch: %+v", got)
	}
	if meta := got.Meta(); meta.Index != 77 || meta.Term != 9 {
		t.Fatalf("meta = %+v", meta)
	}
	if string(raw) != string(bundle.Encode()) {
		t.Fatal("bundle encoding is not deterministic")
	}

	// Corruption matrix: every mutation must be rejected as KindCorrupt.
	corrupt := func(mutate func([]byte) []byte) {
		t.Helper()
		m := mutate(append([]byte(nil), raw...))
		if _, err := DecodeSnapshotBundle(m); !core.IsKind(err, core.KindCorrupt) {
			t.Errorf("corrupt bundle err = %v, want corrupt", err)
		}
	}
	corrupt(func(b []byte) []byte { b[len(b)-1] ^= 0xff; return b })
	corrupt(func(b []byte) []byte { b[0] ^= 0x01; return b })
	corrupt(func(b []byte) []byte { return b[:len(b)/2] })
	corrupt(func(b []byte) []byte { return append(b, 0) })
	// Valid checksum but unsupported version.
	badVersion := append([]byte(nil), raw...)
	// Re-encode a bundle with an invalid format version by patching header and
	// recomputing the trailing CRC.
	body := append([]byte(nil), badVersion[:len(badVersion)-4]...)
	body[len("MKSNP001")] = 99
	body = append(body, 0, 0, 0, 0)
	crc := crc32Checksum(body[:len(body)-4])
	var crcBuf [4]byte
	binary.LittleEndian.PutUint32(crcBuf[:], crc)
	body = append(body[:len(body)-4], crcBuf[:]...)
	if _, err := DecodeSnapshotBundle(body); err == nil {
		t.Fatal("unsupported snapshot version accepted")
	}
	if _, err := DecodeSnapshotBundle(nil); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("nil bundle err = %v", err)
	}
	// Invalid membership duplicated/zero id in a structurally valid bundle.
	badMembership := *bundle
	badMembership.Membership = RaftMembership{Voters: []NodeID{1, 1}}
	if err := badMembership.Validate(); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("duplicate voter err = %v", err)
	}

	// ApplyTracker idempotency and persistence.
	trackerPath := filepath.Join(t.TempDir(), "applied.json")
	tracker, err := NewApplyTracker(trackerPath)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	ran, err := tracker.ApplyOnce(5, 1, func() error { calls++; return nil })
	if err != nil || !ran || calls != 1 {
		t.Fatalf("first ApplyOnce ran=%v calls=%d err=%v", ran, calls, err)
	}
	ran, err = tracker.ApplyOnce(5, 1, func() error { calls++; return nil })
	if err != nil || ran || calls != 1 {
		t.Fatalf("duplicate ApplyOnce ran=%v calls=%d err=%v", ran, calls, err)
	}
	ran, err = tracker.ApplyOnce(3, 1, func() error { calls++; return nil })
	if err != nil || ran || calls != 1 {
		t.Fatalf("stale ApplyOnce ran=%v calls=%d err=%v", ran, calls, err)
	}
	if _, err := tracker.ApplyOnce(6, 2, func() error { return core.Newf(core.KindIO, "boom") }); err == nil {
		t.Fatal("ApplyOnce swallowed fn error")
	}
	if idx, term := tracker.LastApplied(); idx != 5 || term != 1 {
		t.Fatalf("failed ApplyOnce advanced watermark to %d/%d", idx, term)
	}
	reloaded, err := NewApplyTracker(trackerPath)
	if err != nil {
		t.Fatal(err)
	}
	if idx, term := reloaded.LastApplied(); idx != 5 || term != 1 {
		t.Fatalf("reloaded tracker = %d/%d, want 5/1", idx, term)
	}
	if err := reloaded.Reset(10, 3); err != nil {
		t.Fatal(err)
	}
	reloaded2, err := NewApplyTracker(trackerPath)
	if err != nil || func() bool { i, t := reloaded2.LastApplied(); return i != 10 || t != 3 }() {
		t.Fatalf("Reset persistence failed: %v", err)
	}
	if err := os.WriteFile(trackerPath, []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewApplyTracker(trackerPath); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("corrupt tracker err = %v", err)
	}
}

// crc32Checksum is a tiny test helper matching snapshot.go's table.
func crc32Checksum(data []byte) uint32 {
	return crc32.Checksum(data, snapshotCRC)
}

func TestDirStateMachineSnapshotMidWriteRestartAndTail(t *testing.T) {
	leaderDir := t.TempDir()
	cfg := DirStateMachineConfig{
		Membership:     RaftMembership{Voters: []NodeID{1, 2, 3}},
		Config:         []byte(`{"election_ms":300}`),
		RebuildIndexes: false,
	}
	leader, err := OpenDirStateMachine(leaderDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	snapApplyCmd(t, leader, 1, 1, StateCommand{Op: "create_collection", Collection: "docs"})
	snapApplyCmd(t, leader, 2, 1, StateCommand{Op: "put", Collection: "docs", DocID: 1, Version: 1, Doc: snapDocBytes(t, "_id", "d1", "status", "open")})
	snapApplyCmd(t, leader, 3, 1, StateCommand{Op: "put", Collection: "docs", DocID: 2, Version: 1, Doc: snapDocBytes(t, "_id", "d2", "status", "open")})
	snapApplyCmd(t, leader, 4, 1, StateCommand{Op: "create_index", Collection: "docs", Index: index.IndexSpec{
		Name: "idx_status", Keys: []index.IndexField{{Path: "status", Dir: index.Asc}}, Kind: index.KindBTree,
	}})
	snapApplyCmd(t, leader, 5, 1, StateCommand{Op: "put", Collection: "docs", DocID: 3, Version: 1, Doc: snapDocBytes(t, "_id", "d3", "status", "closed")})

	expectedAt5 := snapScanDocs(t, leader, "docs")
	snapRaw, err := leader.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := DecodeSnapshotBundle(snapRaw)
	if err != nil {
		t.Fatal(err)
	}
	if bundle.LastIncludedIndex != 5 || bundle.LastIncludedTerm != 1 {
		t.Fatalf("snapshot index/term = %d/%d", bundle.LastIncludedIndex, bundle.LastIncludedTerm)
	}
	if bundle.CheckpointLSN != 5 {
		t.Fatalf("snapshot checkpoint LSN = %d, want 5", bundle.CheckpointLSN)
	}
	if !reflect.DeepEqual(bundle.Membership, cfg.Membership) || !bytes.Equal(bundle.Config, cfg.Config) {
		t.Fatalf("membership/config not captured: %+v %q", bundle.Membership, bundle.Config)
	}
	manifestFiles, err := DecodeSnapshotFiles(bundle.Manifest)
	if err != nil || len(manifestFiles) == 0 {
		t.Fatalf("snapshot manifest files = %d err=%v", len(manifestFiles), err)
	}
	foundManifest := false
	for _, f := range manifestFiles {
		if f.Path == "default/docs/manifest.json" {
			foundManifest = true
		}
	}
	if !foundManifest {
		t.Fatalf("collection manifest missing from snapshot Manifest: %+v", manifestFiles)
	}
	var idxSpecs map[string][]index.IndexSpec
	if err := json.Unmarshal(bundle.IndexManifest, &idxSpecs); err != nil {
		t.Fatal(err)
	}
	if len(idxSpecs["docs"]) != 1 || idxSpecs["docs"][0].Name != "idx_status" {
		t.Fatalf("index manifest = %+v", idxSpecs)
	}
	dataFiles, err := DecodeSnapshotFiles(bundle.Data)
	if err != nil || len(dataFiles) == 0 {
		t.Fatalf("data files = %d err=%v", len(dataFiles), err)
	}
	hasIndexFile := false
	for _, f := range dataFiles {
		if len(f.Path) > 0 && f.Path == "default/docs/index/"+snapIndexFileName(t, leaderDir, "idx_status") {
			hasIndexFile = true
		}
	}
	if !hasIndexFile {
		t.Fatal("non-rebuild snapshot did not include index snapshot files")
	}

	// Leader keeps writing after the snapshot (mid-write), producing tail
	// entries 6..8.
	tail := []struct {
		idx LogIndex
		cmd StateCommand
	}{
		{6, StateCommand{Op: "put", Collection: "docs", DocID: 1, Version: 2, Doc: snapDocBytes(t, "_id", "d1", "status", "open", "n", "2")}},
		{7, StateCommand{Op: "put", Collection: "docs", DocID: 4, Version: 1, Doc: snapDocBytes(t, "_id", "d4", "status", "closed")}},
		{8, StateCommand{Op: "delete", Collection: "docs", DocID: 2, Version: 3}},
	}
	tailBytes := make([][]byte, len(tail))
	for i, e := range tail {
		raw, err := EncodeStateCommand(e.cmd)
		if err != nil {
			t.Fatal(err)
		}
		tailBytes[i] = raw
		if err := leader.Apply(e.idx, 1, raw); err != nil {
			t.Fatalf("leader apply %d: %v", e.idx, err)
		}
	}
	expectedFinal := snapScanDocs(t, leader, "docs")

	// Follower starts with unrelated/stale state (applied index 102).
	followerDir := t.TempDir()
	follower, err := OpenDirStateMachine(followerDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	snapApplyCmd(t, follower, 100, 9, StateCommand{Op: "create_collection", Collection: "docs"})
	snapApplyCmd(t, follower, 101, 9, StateCommand{Op: "put", Collection: "docs", DocID: 99, Version: 9, Doc: snapDocBytes(t, "_id", "stale", "status", "stale")})
	snapApplyCmd(t, follower, 102, 9, StateCommand{Op: "put", Collection: "docs", DocID: 1, Version: 8, Doc: snapDocBytes(t, "_id", "d1", "status", "stale")})

	// Install the snapshot through the chunked installer (tiny chunks exercise
	// multi-chunk streaming and backpressure).
	tempDir := t.TempDir()
	if err := InstallSnapshotBytes(context.Background(), follower, tempDir, bundle.LastIncludedIndex, bundle.LastIncludedTerm, snapRaw, 128); err != nil {
		t.Fatalf("install snapshot: %v", err)
	}
	if entries, _ := os.ReadDir(tempDir); len(entries) != 0 {
		t.Fatalf("chunk installer left temp files: %v", entries)
	}
	if idx, term := follower.Applied(); idx != 5 || term != 1 {
		t.Fatalf("follower applied after install = %d/%d, want 5/1", idx, term)
	}
	// State machine exactly matches the snapshot point (stale state gone).
	snapCompareDocs(t, snapScanDocs(t, follower, "docs"), expectedAt5)
	if refs := snapRefs(t, follower, "idx_status", "status", "open"); len(refs) != 2 {
		t.Fatalf("follower index open refs after install = %d, want 2", len(refs))
	}

	// Apply the tail entries; follower matches leader final state.
	for i, e := range tail {
		if err := follower.Apply(e.idx, 1, tailBytes[i]); err != nil {
			t.Fatalf("follower apply tail %d: %v", e.idx, err)
		}
	}
	snapCompareDocs(t, snapScanDocs(t, follower, "docs"), expectedFinal)
	if idx, term := follower.Applied(); idx != 8 || term != 1 {
		t.Fatalf("follower applied after tail = %d/%d", idx, term)
	}
	if err := follower.Close(); err != nil {
		t.Fatal(err)
	}

	// Restart with snapshot + tail: replaying indices 5..8 applies once only.
	reopened, err := OpenDirStateMachine(followerDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if idx, term := reopened.Applied(); idx != 8 || term != 1 {
		t.Fatalf("reopened applied = %d/%d, want 8/1", idx, term)
	}
	beforeReplay := snapScanDocs(t, reopened, "docs")
	// Replay the snapshot index and all tail entries.
	if err := reopened.Apply(5, 1, tailBytes[0]); err != nil {
		t.Fatalf("replay snapshot index: %v", err)
	}
	for i, e := range tail {
		if err := reopened.Apply(e.idx, 1, tailBytes[i]); err != nil {
			t.Fatalf("replay tail %d: %v", e.idx, err)
		}
	}
	snapCompareDocs(t, snapScanDocs(t, reopened, "docs"), beforeReplay)
	snapCompareDocs(t, snapScanDocs(t, reopened, "docs"), expectedFinal)
	if idx, _ := reopened.Applied(); idx != 8 {
		t.Fatalf("replay advanced applied index to %d", idx)
	}

	// Corrupt/partial snapshots are rejected without disturbing live state.
	liveBefore := snapScanDocs(t, reopened, "docs")
	bad := append([]byte(nil), snapRaw...)
	bad[len(bad)/2] ^= 0xff
	if err := reopened.RestoreSnapshot(bad); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("corrupt restore err = %v", err)
	}
	if err := reopened.RestoreSnapshot(snapRaw[:len(snapRaw)/2]); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("partial restore err = %v", err)
	}
	if idx, _ := reopened.Applied(); idx != 8 {
		t.Fatalf("failed restore changed applied index to %d", idx)
	}
	snapCompareDocs(t, snapScanDocs(t, reopened, "docs"), liveBefore)
}

func snapIndexFileName(t *testing.T, dataDir, indexName string) string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dataDir, "default", "docs", "index"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !e.IsDir() && len(indexName) > 0 {
			return e.Name()
		}
	}
	t.Fatal("no index snapshot file found")
	return ""
}

func TestDirStateMachineIndexRebuildMatchesLeader(t *testing.T) {
	applyState := func(t *testing.T, sm *DirStateMachine) {
		t.Helper()
		snapApplyCmd(t, sm, 1, 1, StateCommand{Op: "create_collection", Collection: "docs"})
		snapApplyCmd(t, sm, 2, 1, StateCommand{Op: "put", Collection: "docs", DocID: 1, Version: 100, Doc: snapDocBytes(t, "_id", "a", "status", "open", "amount", "10")})
		snapApplyCmd(t, sm, 3, 1, StateCommand{Op: "put", Collection: "docs", DocID: 2, Version: 101, Doc: snapDocBytes(t, "_id", "b", "status", "open", "amount", "20")})
		snapApplyCmd(t, sm, 4, 1, StateCommand{Op: "put", Collection: "docs", DocID: 3, Version: 102, Doc: snapDocBytes(t, "_id", "c", "status", "closed", "amount", "30")})
		snapApplyCmd(t, sm, 5, 1, StateCommand{Op: "create_index", Collection: "docs", Index: index.IndexSpec{
			Name: "idx_status", Keys: []index.IndexField{{Path: "status", Dir: index.Asc}}, Kind: index.KindBTree,
		}})
		snapApplyCmd(t, sm, 6, 1, StateCommand{Op: "create_index", Collection: "docs", Index: index.IndexSpec{
			Name: "idx_amount", Keys: []index.IndexField{{Path: "amount", Dir: index.Asc}}, Kind: index.KindHash,
		}})
	}

	// Leader A uses rebuild markers (index files omitted from its snapshot).
	leaderA, err := OpenDirStateMachine(t.TempDir(), DirStateMachineConfig{RebuildIndexes: true})
	if err != nil {
		t.Fatal(err)
	}
	defer leaderA.Close()
	applyState(t, leaderA)
	rebuildRaw, err := leaderA.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	rebuildBundle, err := DecodeSnapshotBundle(rebuildRaw)
	if err != nil {
		t.Fatal(err)
	}
	if !rebuildBundle.IndexRebuild {
		t.Fatal("rebuild snapshot missing IndexRebuild marker")
	}
	rbFiles, err := DecodeSnapshotFiles(rebuildBundle.Data)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range rbFiles {
		if filepath.Base(filepath.Dir(f.Path)) == "index" {
			t.Fatalf("rebuild snapshot still contains index file %q", f.Path)
		}
	}
	var specs map[string][]index.IndexSpec
	if err := json.Unmarshal(rebuildBundle.IndexManifest, &specs); err != nil || len(specs["docs"]) != 2 {
		t.Fatalf("rebuild snapshot index manifest = %v err=%v", specs, err)
	}

	// Reference leader B keeps index files in its snapshot.
	leaderBDir := t.TempDir()
	leaderB, err := OpenDirStateMachine(leaderBDir, DirStateMachineConfig{RebuildIndexes: false})
	if err != nil {
		t.Fatal(err)
	}
	defer leaderB.Close()
	applyState(t, leaderB)
	normalRaw, err := leaderB.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	normalBundle, err := DecodeSnapshotBundle(normalRaw)
	if err != nil {
		t.Fatal(err)
	}
	if normalBundle.IndexRebuild {
		t.Fatal("normal snapshot unexpectedly marked rebuild")
	}
	normalIndexFiles := snapIndexFiles(t, leaderBDir)
	if len(normalIndexFiles) == 0 {
		t.Fatal("leader B wrote no index snapshot files")
	}

	// Follower installs the rebuild-marker snapshot and deterministically
	// rebuilds indexes from documents.
	followerRebuildDir := t.TempDir()
	followerRebuild, err := OpenDirStateMachine(followerRebuildDir, DirStateMachineConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer followerRebuild.Close()
	if err := InstallSnapshotBytes(context.Background(), followerRebuild, t.TempDir(), rebuildBundle.LastIncludedIndex, rebuildBundle.LastIncludedTerm, rebuildRaw, 256); err != nil {
		t.Fatalf("install rebuild snapshot: %v", err)
	}
	rebuiltFiles := snapIndexFiles(t, followerRebuildDir)
	if len(rebuiltFiles) == 0 {
		t.Fatal("follower did not rebuild index files")
	}
	if !snapEqualFiles(rebuiltFiles, normalIndexFiles) {
		t.Fatalf("follower rebuilt index files differ from leader:\nrebuilt=%v\nleader=%v", snapFileKeys(rebuiltFiles), snapFileKeys(normalIndexFiles))
	}
	for _, tc := range []struct {
		indexName, field, value string
	}{
		{"idx_status", "status", "open"},
		{"idx_status", "status", "closed"},
		{"idx_amount", "amount", "20"},
	} {
		wantRefs := snapRefs(t, leaderB, tc.indexName, tc.field, tc.value)
		gotRefs := snapRefs(t, followerRebuild, tc.indexName, tc.field, tc.value)
		if !reflect.DeepEqual(gotRefs, wantRefs) {
			t.Fatalf("index %s lookup %s=%s: follower %+v != leader %+v", tc.indexName, tc.field, tc.value, gotRefs, wantRefs)
		}
	}

	// Follower installing a normal snapshot restores the same index files and
	// lookups without rebuilding.
	followerNormalDir := t.TempDir()
	followerNormal, err := OpenDirStateMachine(followerNormalDir, DirStateMachineConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer followerNormal.Close()
	if err := InstallSnapshotBytes(context.Background(), followerNormal, t.TempDir(), normalBundle.LastIncludedIndex, normalBundle.LastIncludedTerm, normalRaw, 256); err != nil {
		t.Fatalf("install normal snapshot: %v", err)
	}
	if got := snapIndexFiles(t, followerNormalDir); !snapEqualFiles(got, normalIndexFiles) {
		t.Fatalf("normal snapshot index files differ: got=%v want=%v", snapFileKeys(got), snapFileKeys(normalIndexFiles))
	}
	if got, want := snapRefs(t, followerNormal, "idx_status", "status", "open"), snapRefs(t, leaderB, "idx_status", "status", "open"); !reflect.DeepEqual(got, want) {
		t.Fatalf("normal follower lookup = %+v want %+v", got, want)
	}
}

func snapFileKeys(m map[string][]byte) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

type snapFakeSM struct {
	mu         sync.Mutex
	data       []byte
	restores   int
	restoreErr error
	applyErr   error
}

func (f *snapFakeSM) Apply(LogIndex, Term, []byte) error { return f.applyErr }
func (f *snapFakeSM) Snapshot() ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]byte(nil), f.data...), nil
}
func (f *snapFakeSM) RestoreSnapshot(b []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.restoreErr != nil {
		return f.restoreErr
	}
	f.data = append([]byte(nil), b...)
	f.restores++
	return nil
}

func snapRandomPattern(n int, seed uint32) []byte {
	out := make([]byte, n)
	x := seed
	if x == 0 {
		x = 1
	}
	for i := range out {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		out[i] = byte(x)
	}
	return out
}

func snapPattern(n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte((i*31 + 7) % 251)
	}
	return out
}

func TestChunkedInstallerBoundedMemoryAndFailureCleanup(t *testing.T) {
	ctx := context.Background()
	const chunkSize = 4096
	payload := snapPattern(1<<20 + 123)

	// Success through the manual installer, verifying streaming to disk and
	// bounded in-memory buffering at every chunk.
	fake := &snapFakeSM{}
	tempDir := t.TempDir()
	installer := NewSnapshotInstaller(fake, tempDir, chunkSize)
	total := len(payload)
	maxBuffered := 0
	for offset := 0; offset < total; offset += chunkSize {
		end := min(offset+chunkSize, total)
		chunk := SnapshotChunk{Index: 9, Term: 2, Offset: offset, Total: total, Data: payload[offset:end]}
		done, err := installer.ApplyChunk(chunk)
		if err != nil {
			t.Fatalf("chunk offset %d: %v", offset, err)
		}
		if b := installer.BufferedBytes(); b > maxBuffered {
			maxBuffered = b
		}
		if maxBuffered > chunkSize {
			t.Fatalf("installer buffered %d bytes in memory, exceeds chunk size %d", maxBuffered, chunkSize)
		}
		if offset+len(chunk.Data) < total && done {
			t.Fatal("installer committed before final chunk")
		}
		if offset+len(chunk.Data) == total && !done {
			t.Fatal("installer did not commit on final chunk")
		}
		if offset+len(chunk.Data) < total && installer.WrittenBytes() != offset+len(chunk.Data) {
			t.Fatalf("written = %d want %d", installer.WrittenBytes(), offset+len(chunk.Data))
		}
	}
	if installer.Active() {
		t.Fatal("installer still active after commit")
	}
	if fake.restores != 1 || !bytes.Equal(fake.data, payload) {
		t.Fatalf("fake restore count=%d dataEqual=%v", fake.restores, bytes.Equal(fake.data, payload))
	}
	if entries, _ := os.ReadDir(tempDir); len(entries) != 0 {
		t.Fatalf("temp files left after success: %v", entries)
	}

	// InstallSnapshotBytes convenience + backpressure works on a large payload.
	fake2 := &snapFakeSM{}
	temp2 := t.TempDir()
	if err := InstallSnapshotBytes(ctx, fake2, temp2, 12, 3, payload, chunkSize); err != nil {
		t.Fatalf("InstallSnapshotBytes: %v", err)
	}
	if fake2.restores != 1 || !bytes.Equal(fake2.data, payload) {
		t.Fatal("InstallSnapshotBytes payload mismatch")
	}
	if entries, _ := os.ReadDir(temp2); len(entries) != 0 {
		t.Fatalf("InstallSnapshotBytes left temp files: %v", entries)
	}

	// Offset gap, metadata mismatch, and oversize chunks abort and clean up.
	for _, tc := range []struct {
		name  string
		chunk SnapshotChunk
	}{
		{"offset gap", SnapshotChunk{Index: 1, Term: 1, Offset: 20, Total: 100, Data: []byte("abcdefghij")}},
		{"meta mismatch", SnapshotChunk{Index: 2, Term: 1, Offset: 10, Total: 100, Data: []byte("abcdefghij")}},
		{"total mismatch", SnapshotChunk{Index: 1, Term: 1, Offset: 10, Total: 200, Data: []byte("abcdefghij")}},
		{"chunk too large", SnapshotChunk{Index: 1, Term: 1, Offset: 10, Total: 100, Data: make([]byte, chunkSize+1)}},
		{"zero term", SnapshotChunk{Index: 1, Term: 0, Offset: 0, Total: 100, Data: []byte("abc")}},
	} {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			sm := &snapFakeSM{}
			tmp := t.TempDir()
			inst := NewSnapshotInstaller(sm, tmp, chunkSize)
			if _, err := inst.ApplyChunk(SnapshotChunk{Index: 1, Term: 1, Offset: 0, Total: 100, Data: make([]byte, 10)}); err != nil {
				t.Fatalf("setup chunk: %v", err)
			}
			if !inst.Active() {
				t.Fatal("installer not active after first chunk")
			}
			if entries, _ := os.ReadDir(tmp); len(entries) != 1 {
				t.Fatalf("expected one partial temp file, got %v", entries)
			}
			if done, err := inst.ApplyChunk(tc.chunk); err == nil {
				t.Fatalf("invalid chunk accepted (done=%v)", done)
			}
			if inst.Active() {
				t.Fatal("installer still active after rejected chunk")
			}
			if entries, _ := os.ReadDir(tmp); len(entries) != 0 {
				t.Fatalf("partial temp file not cleaned up: %v", entries)
			}
			if sm.restores != 0 {
				t.Fatal("restore called on invalid transfer")
			}
		})
	}

	// Partial transfer aborted (simulated connection drop) cleans up.
	tmpAbort := t.TempDir()
	instAbort := NewSnapshotInstaller(&snapFakeSM{}, tmpAbort, chunkSize)
	if _, err := instAbort.ApplyChunk(SnapshotChunk{Index: 1, Term: 1, Offset: 0, Total: 5000, Data: make([]byte, chunkSize)}); err != nil {
		t.Fatal(err)
	}
	instAbort.Abort()
	if instAbort.Active() {
		t.Fatal("abort left installer active")
	}
	if entries, _ := os.ReadDir(tmpAbort); len(entries) != 0 {
		t.Fatalf("abort left temp files: %v", entries)
	}

	// RestoreSnapshot failure during commit cleans up the temp file too.
	restoreFail := &snapFakeSM{restoreErr: core.Newf(core.KindCorrupt, "bad snapshot")}
	tmpFail := t.TempDir()
	instFail := NewSnapshotInstaller(restoreFail, tmpFail, chunkSize)
	done, err := instFail.ApplyChunk(SnapshotChunk{Index: 1, Term: 1, Offset: 0, Total: 20, Data: snapPattern(20)})
	if err == nil || done {
		t.Fatalf("restore failure returned done=%v err=%v", done, err)
	}
	if instFail.Active() {
		t.Fatal("installer active after restore failure")
	}
	if entries, _ := os.ReadDir(tmpFail); len(entries) != 0 {
		t.Fatalf("restore failure left temp files: %v", entries)
	}
	if restoreFail.restores != 0 {
		t.Fatal("restore count changed on failure")
	}

	// Stream cancellation returns KindTimeout.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	ch := make(chan SnapshotChunk, 1)
	if err := StreamSnapshot(canceled, 1, 1, payload, chunkSize, ch); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("canceled stream err = %v", err)
	}
	// Cancellation after the first chunk with a tiny channel window.
	live, cancelLive := context.WithCancel(ctx)
	ch2 := make(chan SnapshotChunk, 1)
	errCh := make(chan error, 1)
	go func() {
		errCh <- StreamSnapshot(live, 1, 1, payload, chunkSize, ch2)
		close(ch2)
	}()
	first := <-ch2
	cancelLive()
	// Drain until the channel closes; sender must stop quickly.
	for range ch2 {
	}
	if err := <-errCh; err == nil || !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("stream cancel err = %v", err)
	}
	if len(first.Data) != chunkSize {
		t.Fatalf("first chunk len = %d", len(first.Data))
	}
}

func TestDirStateMachineLargeSnapshotChunkedBounded(t *testing.T) {
	leader, err := OpenDirStateMachine(t.TempDir(), DirStateMachineConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	snapApplyCmd(t, leader, 1, 1, StateCommand{Op: "create_collection", Collection: "docs"})
	big := snapRandomPattern(1<<20, 0x12345678)
	bigDoc, err := codec.EncodeBSON(core.Document{
		{Key: "_id", Value: snapStrVal("big")},
		{Key: "blob", Value: core.Value{Kind: core.KindBinary, Bytes: big, Subtype: 0}},
	})
	if err != nil {
		t.Fatal(err)
	}
	snapApplyCmd(t, leader, 2, 1, StateCommand{Op: "put", Collection: "docs", DocID: 1, Version: 1, Doc: bigDoc})
	raw, err := leader.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) < 1<<20 {
		t.Fatalf("snapshot size = %d, want >= 1MiB", len(raw))
	}
	leaderDocs := snapScanDocs(t, leader, "docs")

	followerDir := t.TempDir()
	follower, err := OpenDirStateMachine(followerDir, DirStateMachineConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	tempDir := t.TempDir()
	const cs = 32 << 10
	// Manual chunked loop to verify bounded installer buffering for the large
	// real state-machine snapshot.
	inst := NewSnapshotInstaller(follower, tempDir, cs)
	installed := false
	for offset := 0; offset < len(raw); offset += cs {
		end := min(offset+cs, len(raw))
		done, err := inst.ApplyChunk(SnapshotChunk{Index: 2, Term: 1, Offset: offset, Total: len(raw), Data: raw[offset:end]})
		if err != nil {
			t.Fatalf("large chunk %d: %v", offset, err)
		}
		if inst.BufferedBytes() > cs {
			t.Fatalf("buffered bytes %d exceed chunk size", inst.BufferedBytes())
		}
		if offset+len(raw[offset:end]) < len(raw) && inst.WrittenBytes() != end {
			t.Fatalf("written bytes = %d want %d", inst.WrittenBytes(), end)
		}
		if done {
			installed = true
			if end != len(raw) {
				t.Fatal("committed before final large chunk")
			}
		}
	}
	if !installed || inst.Active() {
		t.Fatal("large snapshot not installed")
	}
	if entries, _ := os.ReadDir(tempDir); len(entries) != 0 {
		t.Fatalf("large install left temp files: %v", entries)
	}
	if idx, term := follower.Applied(); idx != 2 || term != 1 {
		t.Fatalf("large snapshot applied = %d/%d", idx, term)
	}
	snapCompareDocs(t, snapScanDocs(t, follower, "docs"), leaderDocs)
}
