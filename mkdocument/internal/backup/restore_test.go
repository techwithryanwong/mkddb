package backup

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

type restoreDoc struct {
	data    []byte
	version uint64
	deleted bool
}

func newRestoreEngine(t *testing.T, dir string) *storage.DiskEngine {
	t.Helper()
	cfg := core.DefaultConfig()
	cfg.DataDir = dir
	cfg.ReservedDiskBytes = 0
	cfg.BackgroundMaintenance = false
	eng, err := storage.OpenDiskEngine(cfg)
	if err != nil {
		t.Fatalf("open disk engine %s: %v", dir, err)
	}
	return eng
}

func snapshotRestore(t *testing.T, dir, coll string) map[core.DocID]restoreDoc {
	t.Helper()
	eng := newRestoreEngine(t, dir)
	defer eng.Close()
	out := make(map[core.DocID]restoreDoc)
	if err := eng.ScanDocs(coll, storage.SnapshotTS(^uint64(0)), func(r storage.DocRecord) error {
		out[r.DocID] = restoreDoc{data: append([]byte(nil), r.Bytes...), version: r.Version}
		return nil
	}); err != nil {
		t.Fatalf("scan docs: %v", err)
	}
	ids, err := eng.ListCollections()
	if err != nil {
		t.Fatal(err)
	}
	_ = ids
	// Probe low DocIDs for tombstones as well.
	for id := core.DocID(1); id <= 16; id++ {
		rec, ok, err := eng.GetDoc(coll, id, storage.SnapshotTS(^uint64(0)))
		if err != nil {
			t.Fatal(err)
		}
		if ok && rec.Deleted {
			out[id] = restoreDoc{version: rec.Version, deleted: true}
		}
	}
	return out
}

func compareRestoreStates(t *testing.T, got, want map[core.DocID]restoreDoc) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("state sizes differ: got %d want %d\ngot=%v\nwant=%v", len(got), len(want), got, want)
	}
	for id, w := range want {
		g, ok := got[id]
		if !ok {
			t.Fatalf("doc %d missing in restored state", id)
		}
		if g.version != w.version || g.deleted != w.deleted || !bytes.Equal(g.data, w.data) {
			t.Fatalf("doc %d differs: got %+v want %+v", id, g, w)
		}
	}
}

func makeRestoreDataDir(t *testing.T, coll string, versions []uint64) (string, []core.DocID, []core.Document) {
	t.Helper()
	dir := t.TempDir()
	eng := newRestoreEngine(t, dir)
	defer eng.Close()
	if err := eng.CreateCollection(storage.DefaultCollectionOptions(coll)); err != nil {
		t.Fatal(err)
	}
	var ids []core.DocID
	var docs []core.Document
	for i, ver := range versions {
		id := core.Value{Kind: core.KindString, Str: "doc" + string(rune('a'+i))}
		d := core.Document{{Key: "_id", Value: id}, {Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: int32(i)}}}
		raw, err := codec.EncodeBSON(d)
		if err != nil {
			t.Fatal(err)
		}
		did, err := eng.PutDoc(coll, nil, raw, ver)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, did)
		docs = append(docs, d)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	return dir, ids, docs
}

func TestVerifyDetectsCorruptManifestFilesAndPurgeLog(t *testing.T) {
	dir, ids, _ := makeRestoreDataDir(t, "docs", []uint64{10, 11, 12})
	if err := AppendPurgeRecord(dir, PurgeRecord{Collection: "docs", DocID: ids[0], AtMS: 1000, Reason: "gdpr"}); err != nil {
		t.Fatal(err)
	}
	backupDir := t.TempDir()
	m, err := Create(dir, backupDir, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := Verify(backupDir); err != nil {
		t.Fatalf("fresh backup verify: %v", err)
	}
	if m.PurgeLogOffset == 0 || isZeroSHA(m.PurgeLogSHA256) {
		t.Fatalf("manifest missing purge log checksum: offset=%d sha=%x", m.PurgeLogOffset, m.PurgeLogSHA256)
	}

	// Missing manifest.
	empty := t.TempDir()
	if err := Verify(empty); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("missing manifest err = %v", err)
	}
	// Tampered manifest envelope.
	manifestPath := filepath.Join(backupDir, "manifest.json")
	origManifest, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	var env manifestEnvelope
	if err := json.Unmarshal(origManifest, &env); err != nil {
		t.Fatal(err)
	}
	env.Manifest = bytes.Replace(env.Manifest, []byte(`"cluster_time":`), []byte(`"cluster_time":9`), 1)
	badEnv, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifestPath, badEnv, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Verify(backupDir); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("tampered manifest err = %v", err)
	}
	if err := os.WriteFile(manifestPath, origManifest, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Verify(backupDir); err != nil {
		t.Fatalf("restored manifest verify: %v", err)
	}

	// Find a backed-up payload file for file corruption tests.
	var victim string
	entries, err := os.ReadDir(filepath.Join(backupDir, backupFilesDir))
	if err != nil {
		t.Fatal(err)
	}
	_ = entries
	if err := filepath.WalkDir(filepath.Join(backupDir, backupFilesDir), func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || victim != "" {
			return nil
		}
		if info, ierr := d.Info(); ierr == nil && info.Size() > 0 {
			victim = path
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if victim == "" {
		t.Fatal("no payload file found in backup")
	}
	victimData, err := os.ReadFile(victim)
	if err != nil {
		t.Fatal(err)
	}
	// Size mismatch.
	if err := os.WriteFile(victim, append(append([]byte(nil), victimData...), 'x'), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Verify(backupDir); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("size mismatch err = %v", err)
	}
	// Same-size checksum mismatch.
	flipped := append([]byte(nil), victimData...)
	if len(flipped) > 0 {
		flipped[len(flipped)/2] ^= 0xff
	}
	if err := os.WriteFile(victim, flipped, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Verify(backupDir); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("checksum mismatch err = %v", err)
	}
	if err := os.WriteFile(victim, victimData, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Verify(backupDir); err != nil {
		t.Fatalf("restored victim verify: %v", err)
	}

	// Corrupt payload refuses restore into a fresh directory without creating it.
	if err := os.WriteFile(victim, flipped, 0o600); err != nil {
		t.Fatal(err)
	}
	fresh := filepath.Join(t.TempDir(), "restored")
	if err := Restore(backupDir, fresh); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("restore corrupt backup err = %v", err)
	}
	if _, err := os.Stat(fresh); !os.IsNotExist(err) {
		t.Fatalf("failed restore created target dir: %v", err)
	}
	if err := os.WriteFile(victim, victimData, 0o600); err != nil {
		t.Fatal(err)
	}

	// Missing payload file.
	if err := os.Remove(victim); err != nil {
		t.Fatal(err)
	}
	if err := Verify(backupDir); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("missing payload err = %v", err)
	}
	if err := os.WriteFile(victim, victimData, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Verify(backupDir); err != nil {
		t.Fatalf("verify after restoring payload: %v", err)
	}

	// Corrupt purge log is detected.
	purgePath := filepath.Join(backupDir, "purge.log")
	purgeData, err := os.ReadFile(purgePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(purgePath, append(append([]byte(nil), purgeData...), '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Verify(backupDir); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("purge log size corruption err = %v", err)
	}
	badPurge := append([]byte(nil), purgeData...)
	badPurge[0] ^= 0x01
	if err := os.WriteFile(purgePath, badPurge, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Verify(backupDir); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("purge log checksum corruption err = %v", err)
	}
}

func TestRestoreOverwriteProtectionForceAndCrashSafety(t *testing.T) {
	dir, ids, _ := makeRestoreDataDir(t, "docs", []uint64{10, 11, 12})
	live := snapshotRestore(t, dir, "docs")
	backupDir := t.TempDir()
	if _, err := Create(dir, backupDir, false, false); err != nil {
		t.Fatal(err)
	}

	// Overwrite protection.
	target := t.TempDir()
	sentinel := filepath.Join(target, "keep.txt")
	if err := os.WriteFile(sentinel, []byte("user data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Restore(backupDir, target); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("restore over non-empty err = %v", err)
	}
	if data, err := os.ReadFile(sentinel); err != nil || string(data) != "user data" {
		t.Fatalf("non-empty target was modified: %v %q", err, data)
	}

	// Restore with purge-replay failure mid-staging must leave the target
	// untouched and clean up the staging directory (crash safety).
	if err := AppendPurgeRecord(backupDir, PurgeRecord{Collection: "docs", DocID: ids[0], AtMS: 500, Reason: "gdpr"}); err != nil {
		t.Fatal(err)
	}
	if err := Verify(backupDir); err != nil {
		t.Fatalf("verify after purge append: %v", err)
	}
	hookErr := core.Newf(core.KindIO, "simulated crash during restore")
	parent := t.TempDir()
	crashTarget := filepath.Join(parent, "data")
	if err := os.MkdirAll(crashTarget, 0o755); err != nil {
		t.Fatal(err)
	}
	crashSentinel := filepath.Join(crashTarget, "keep.txt")
	if err := os.WriteFile(crashSentinel, []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := RestoreWithOptions(backupDir, crashTarget, RestoreOptions{Force: true, PurgeReplay: func(PurgeRecord) error {
		return hookErr
	}}); err == nil {
		t.Fatal("restore with failing purge hook succeeded")
	}
	if data, err := os.ReadFile(crashSentinel); err != nil || string(data) != "original" {
		t.Fatalf("failed restore changed target: %v %q", err, data)
	}
	entries, err := os.ReadDir(parent)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".mkdocument-restore-") {
			t.Fatalf("staging directory left behind after failed restore: %s", e.Name())
		}
	}

	// Simulated crash between swap renames: old target moved aside and target
	// missing. Recovery restores the old target before protection checks.
	crashDir := filepath.Join(parent, "swaptarget")
	if err := os.MkdirAll(crashDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(crashDir, "old.txt"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	oldMoved := crashDir + ".old-999"
	if err := os.Rename(crashDir, oldMoved); err != nil {
		t.Fatal(err)
	}
	if err := Restore(backupDir, crashDir); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("recovered non-empty target should refuse without force: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(crashDir, "old.txt")); err != nil || string(data) != "old" {
		t.Fatalf("interrupted swap recovery failed: %v %q", err, data)
	}
	if _, err := os.Stat(oldMoved); !os.IsNotExist(err) {
		t.Fatalf("stale old-target dir not cleaned: %v", err)
	}

	// Force restore replaces the target atomically with the backed-up state.
	if err := RestoreWithOptions(backupDir, target, RestoreOptions{Force: true}); err != nil {
		t.Fatalf("force restore: %v", err)
	}
	if _, err := os.Stat(sentinel); !os.IsNotExist(err) {
		t.Fatalf("force restore kept stale file: %v", err)
	}
	// Purge record was replayed: id 1 is tombstoned, other live docs match live state.
	restored := snapshotRestore(t, target, "docs")
	if got := restored[ids[0]]; !got.deleted {
		t.Fatalf("purged doc not tombstoned after restore: %+v", got)
	}
	delete(live, ids[0])
	gotLive := make(map[core.DocID]restoreDoc)
	for id, st := range restored {
		if !st.deleted {
			gotLive[id] = st
		}
	}
	compareRestoreStates(t, gotLive, live)
	// Purge hook receives the replayed record.
	var seen []PurgeRecord
	outHook := filepath.Join(t.TempDir(), "hooked")
	if err := RestoreWithOptions(backupDir, outHook, RestoreOptions{PurgeReplay: func(rec PurgeRecord) error {
		seen = append(seen, rec)
		return nil
	}}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 1 || seen[0].DocID != ids[0] || seen[0].Collection != "docs" {
		t.Fatalf("purge hook records = %+v", seen)
	}
	if st := snapshotRestore(t, outHook, "docs"); !st[ids[0]].deleted {
		t.Fatalf("purged doc not deleted in hooked restore: %+v", st)
	}
}

func TestRestoreEqualsLiveSnapshotDataEquivalent(t *testing.T) {
	dir, _, _ := makeRestoreDataDir(t, "docs", []uint64{100, 200, 300, 400})
	eng := newRestoreEngine(t, dir)
	// Mutate and delete to exercise versions/tombstones.
	raw, _ := codec.EncodeBSON(core.Document{{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "docb"}}, {Key: "x", Value: core.Value{Kind: core.KindInt32, Int32: 99}}})
	if _, err := eng.PutDoc("docs", ptrDocID(2), raw, 500); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.DeleteDoc("docs", 3, 600); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}
	live := snapshotRestore(t, dir, "docs")
	backupDir := t.TempDir()
	if _, err := Create(dir, backupDir, true, false); err != nil {
		t.Fatal(err)
	}
	restored := filepath.Join(t.TempDir(), "restored")
	if err := Restore(backupDir, restored); err != nil {
		t.Fatal(err)
	}
	got := snapshotRestore(t, restored, "docs")
	compareRestoreStates(t, got, live)
	// The restored directory opens cleanly and is writable.
	reng := newRestoreEngine(t, restored)
	defer reng.Close()
	rawNew, _ := codec.EncodeBSON(core.Document{{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "post-restore"}}})
	if _, err := reng.PutDoc("docs", nil, rawNew, 700); err != nil {
		t.Fatalf("write after restore: %v", err)
	}
	if err := reng.Flush(); err != nil {
		t.Fatal(err)
	}
}

func ptrDocID(id core.DocID) *core.DocID { return &id }

func TestRestoreDeterministicIndexRebuild(t *testing.T) {
	dir := t.TempDir()
	eng := newRestoreEngine(t, dir)
	if err := eng.CreateCollection(storage.DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}
	docs := []core.Document{
		{{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "a"}}, {Key: "status", Value: core.Value{Kind: core.KindString, Str: "open"}}},
		{{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "b"}}, {Key: "status", Value: core.Value{Kind: core.KindString, Str: "open"}}},
		{{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "c"}}, {Key: "status", Value: core.Value{Kind: core.KindString, Str: "closed"}}},
	}
	for i, d := range docs {
		raw, err := codec.EncodeBSON(d)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := eng.PutDoc("docs", nil, raw, uint64(100+i)); err != nil {
			t.Fatal(err)
		}
	}
	collDir, err := eng.CollectionDir("docs")
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := index.OpenManager("docs", collDir, eng)
	if err != nil {
		t.Fatal(err)
	}
	spec := index.IndexSpec{Name: "idx_status", Keys: []index.IndexField{{Path: "status", Dir: index.Asc}}, Kind: index.KindBTree}
	if err := mgr.CreateIndex(spec); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}
	indexFiles := snapshotIndexFiles(t, collDir)
	if len(indexFiles) == 0 {
		t.Fatal("live collection has no index snapshot files")
	}

	backupNoIdx := t.TempDir()
	if _, err := CreateWithOptions(dir, backupNoIdx, CreateOptions{IncludeIndexes: false}); err != nil {
		t.Fatal(err)
	}
	backupWithIdx := t.TempDir()
	if _, err := CreateWithOptions(dir, backupWithIdx, CreateOptions{IncludeIndexes: true}); err != nil {
		t.Fatal(err)
	}
	if containsIndexPath(t, filepath.Join(backupNoIdx, backupFilesDir)) {
		t.Fatal("includeIndexes=false backup still contains index files")
	}
	if !containsIndexPath(t, filepath.Join(backupWithIdx, backupFilesDir)) {
		t.Fatal("includeIndexes=true backup omitted index files")
	}

	// Backup with indexes restores the exact index snapshot.
	outWithIdx := filepath.Join(t.TempDir(), "with-idx")
	if err := RestoreWithOptions(backupWithIdx, outWithIdx, RestoreOptions{}); err != nil {
		t.Fatal(err)
	}
	withIdxDir := filepath.Join(outWithIdx, "default", "docs")
	if got := snapshotIndexFiles(t, withIdxDir); !equalFileMaps(got, indexFiles) {
		t.Fatalf("index snapshot from included backup differs: got %v want %v", fileKeys(got), fileKeys(indexFiles))
	}

	// Backup without indexes automatically rebuilds deterministic index files.
	outNoIdx := filepath.Join(t.TempDir(), "no-idx")
	if err := RestoreWithOptions(backupNoIdx, outNoIdx, RestoreOptions{}); err != nil {
		t.Fatal(err)
	}
	rebuiltDir := filepath.Join(outNoIdx, "default", "docs")
	rebuiltFiles := snapshotIndexFiles(t, rebuiltDir)
	if len(rebuiltFiles) == 0 {
		t.Fatal("restore did not rebuild missing index files")
	}
	if !equalFileMaps(rebuiltFiles, indexFiles) {
		t.Fatalf("rebuilt index snapshot not deterministic/identical:\nrebuilt=%v\nlive=%v", fileKeys(rebuiltFiles), fileKeys(indexFiles))
	}
	// Explicit RebuildIndexes produces the same bytes.
	outRebuild := filepath.Join(t.TempDir(), "rebuild")
	if err := RestoreWithOptions(backupNoIdx, outRebuild, RestoreOptions{RebuildIndexes: true}); err != nil {
		t.Fatal(err)
	}
	if got := snapshotIndexFiles(t, filepath.Join(outRebuild, "default", "docs")); !equalFileMaps(got, indexFiles) {
		t.Fatalf("explicit rebuild differs: got %v want %v", fileKeys(got), fileKeys(indexFiles))
	}

	// Query the restored/rebuild index through the index manager.
	verifyRestoredIndex := func(dataDir string) {
		t.Helper()
		reng := newRestoreEngine(t, dataDir)
		defer reng.Close()
		cdir, err := reng.CollectionDir("docs")
		if err != nil {
			t.Fatal(err)
		}
		rmgr, err := index.OpenManager("docs", cdir, reng)
		if err != nil {
			t.Fatal(err)
		}
		idx, ok := rmgr.GetIndex("idx_status")
		if !ok {
			t.Fatal("restored index missing")
		}
		key, err := index.EncodeKey([]core.Value{core.Value{Kind: core.KindString, Str: "open"}})
		if err != nil {
			t.Fatal(err)
		}
		refs, err := idx.LookupEq(key)
		if err != nil {
			t.Fatal(err)
		}
		if len(refs) != 2 {
			t.Fatalf("restored index lookup refs = %d, want 2", len(refs))
		}
	}
	verifyRestoredIndex(outNoIdx)
	verifyRestoredIndex(outWithIdx)

	// A backup whose index payload is corrupt but checksum-valid is repaired by
	// the deterministic rebuild option.
	corruptBackup := t.TempDir()
	if _, err := CreateWithOptions(dir, corruptBackup, CreateOptions{IncludeIndexes: true}); err != nil {
		t.Fatal(err)
	}
	cm, err := LoadManifest(corruptBackup)
	if err != nil {
		t.Fatal(err)
	}
	corrupted := false
	for i := range cm.Files {
		if strings.Contains(cm.Files[i].Path, "/index/") {
			p := filepath.Join(corruptBackup, backupFilesDir, filepath.FromSlash(cm.Files[i].Path))
			garbage := []byte(`{"checksum":0,"data":"Z2FyYmFnZQ=="}`)
			if err := os.WriteFile(p, garbage, 0o600); err != nil {
				t.Fatal(err)
			}
			cm.Files[i].Size = int64(len(garbage))
			cm.Files[i].SHA256 = sha256.Sum256(garbage)
			corrupted = true
			break
		}
	}
	if !corrupted {
		t.Fatal("no index file in backup to corrupt")
	}
	if err := writeManifest(corruptBackup, cm); err != nil {
		t.Fatal(err)
	}
	if err := Verify(corruptBackup); err != nil {
		t.Fatalf("checksum-valid corrupt index backup verify: %v", err)
	}
	repaired := filepath.Join(t.TempDir(), "repaired")
	if err := RestoreWithOptions(corruptBackup, repaired, RestoreOptions{RebuildIndexes: true}); err != nil {
		t.Fatalf("restore with corrupt index rebuild: %v", err)
	}
	if got := snapshotIndexFiles(t, filepath.Join(repaired, "default", "docs")); !equalFileMaps(got, indexFiles) {
		t.Fatalf("repaired index differs from live index: got %v", fileKeys(got))
	}
	verifyRestoredIndex(repaired)
}

func snapshotIndexFiles(t *testing.T, collDir string) map[string][]byte {
	t.Helper()
	idxDir := filepath.Join(collDir, "index")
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

func containsIndexPath(t *testing.T, root string) bool {
	t.Helper()
	found := false
	if err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			rel, _ := filepath.Rel(root, path)
			if strings.Contains(filepath.ToSlash(rel), "/index/") {
				found = true
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return found
}

func equalFileMaps(a, b map[string][]byte) bool {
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

func fileKeys(m map[string][]byte) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func TestBackupRotationAndLegalHold(t *testing.T) {
	dir, _, _ := makeRestoreDataDir(t, "docs", []uint64{10, 11})
	root := t.TempDir()
	makeBackup := func(name string, createdAt int64, hold bool, reason string) string {
		t.Helper()
		b := filepath.Join(root, name)
		if _, err := CreateWithOptions(dir, b, CreateOptions{LegalHold: hold, LegalHoldReason: reason}); err != nil {
			t.Fatal(err)
		}
		m, err := LoadManifest(b)
		if err != nil {
			t.Fatal(err)
		}
		m.CreatedAtMS = createdAt
		if err := writeManifest(b, m); err != nil {
			t.Fatal(err)
		}
		return b
	}
	b1 := makeBackup("b1", 1000, false, "")
	b2 := makeBackup("b2", 2000, false, "")
	b3 := makeBackup("b3", 3000, true, "litigation hold")
	b4 := makeBackup("b4", 4000, false, "")

	// Legal hold policy is recorded in the manifest, and can be toggled.
	held, err := LoadManifest(b3)
	if err != nil {
		t.Fatal(err)
	}
	if !held.LegalHold || held.LegalHoldReason != "litigation hold" {
		t.Fatalf("legal hold not recorded: %+v", held)
	}
	if err := SetLegalHold(b1, true, "audit"); err != nil {
		t.Fatal(err)
	}
	if m, err := LoadManifest(b1); err != nil || !m.LegalHold || m.LegalHoldReason != "audit" {
		t.Fatalf("SetLegalHold true: %+v err=%v", m, err)
	}
	if err := SetLegalHold(b1, false, ""); err != nil {
		t.Fatal(err)
	}
	if m, err := LoadManifest(b1); err != nil || m.LegalHold || m.LegalHoldReason != "" {
		t.Fatalf("SetLegalHold false: %+v err=%v", m, err)
	}
	if err := Verify(b3); err != nil {
		t.Fatalf("verify held backup after manifest rewrite: %v", err)
	}

	// Count retention keeps the newest N but never drops a legal hold.
	dropped, err := RotateBackups([]string{b1, b2, b3, b4}, RotationPolicy{KeepCount: 1, NowMS: 10000})
	if err != nil {
		t.Fatal(err)
	}
	if len(dropped) != 2 {
		t.Fatalf("rotation dropped %v, want b1+b2", dropped)
	}
	for _, keep := range []string{b3, b4} {
		if _, err := LoadManifest(keep); err != nil {
			t.Fatalf("kept backup %s missing: %v", keep, err)
		}
	}
	for _, gone := range []string{b1, b2} {
		if _, err := os.Stat(gone); !os.IsNotExist(err) {
			t.Fatalf("dropped backup %s still exists", gone)
		}
	}

	// Age retention also respects legal hold; toggling hold off allows drop.
	b5 := makeBackup("b5", 5000, false, "")
	b6 := makeBackup("b6", 5001, true, "hold")
	dropped, err = RotateBackups([]string{b3, b5, b6}, RotationPolicy{MaxAgeMS: 100, NowMS: 10000})
	if err != nil {
		t.Fatal(err)
	}
	// b3 age 7000 (held) kept; b5 age 5000 dropped; b6 age 4999 (held) kept.
	if len(dropped) != 1 || dropped[0] != b5 {
		t.Fatalf("age rotation dropped %v, want only b5", dropped)
	}
	if err := SetLegalHold(b6, false, ""); err != nil {
		t.Fatal(err)
	}
	dropped, err = RotateBackups([]string{b6}, RotationPolicy{MaxAgeMS: 100, NowMS: 10000})
	if err != nil || len(dropped) != 1 {
		t.Fatalf("dropped after clearing hold = %v err=%v", dropped, err)
	}

	// Purge-based retention drops backups containing purged data older than the
	// configured purge retention window, while keeping recent purge backups.
	pOld := makeBackup("pold", 10000, false, "")
	if err := AppendPurgeRecord(pOld, PurgeRecord{Collection: "docs", DocID: 1, AtMS: 1000, Reason: "gdpr"}); err != nil {
		t.Fatal(err)
	}
	pNew := makeBackup("pnew", 10000, false, "")
	if err := AppendPurgeRecord(pNew, PurgeRecord{Collection: "docs", DocID: 1, AtMS: 9900, Reason: "gdpr"}); err != nil {
		t.Fatal(err)
	}
	plainOld := makeBackup("plainold", 10000, false, "")
	dropped, err = RotateBackups([]string{pOld, pNew, plainOld}, RotationPolicy{PurgeRetentionMS: 500, NowMS: 10000})
	if err != nil {
		t.Fatal(err)
	}
	if len(dropped) != 1 || dropped[0] != pOld {
		t.Fatalf("purge retention dropped %v, want only pOld", dropped)
	}
	if _, err := LoadManifest(pNew); err != nil {
		t.Fatalf("recent purge backup dropped: %v", err)
	}
	if _, err := LoadManifest(plainOld); err != nil {
		t.Fatalf("plain backup dropped by purge rule: %v", err)
	}
	// Verify still passes on backups after purge records were appended.
	if err := Verify(pNew); err != nil {
		t.Fatalf("verify recent purge backup: %v", err)
	}
}
