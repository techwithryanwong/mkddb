package backup

import (
	"bytes"
	"crypto/sha256"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func backupDocJSON(t *testing.T, id string, step int) []byte {
	t.Helper()
	d := core.Document{
		{Key: "_id", Value: core.Value{Kind: core.KindString, Str: id}},
		{Key: "step", Value: core.Value{Kind: core.KindInt32, Int32: int32(step)}},
		{Key: "double", Value: core.Value{Kind: core.KindInt32, Int32: int32(step * 2)}},
	}
	raw, err := codec.EncodeBSON(d)
	if err != nil {
		t.Fatalf("encode doc: %v", err)
	}
	return raw
}

func backupOpenEngine(t *testing.T, dir string) *storage.DiskEngine {
	t.Helper()
	cfg := core.DefaultConfig()
	cfg.DataDir = dir
	cfg.ReservedDiskBytes = 0
	cfg.BackgroundMaintenance = false
	eng, err := storage.OpenDiskEngine(cfg)
	if err != nil {
		t.Fatalf("open engine %s: %v", dir, err)
	}
	return eng
}

func backupCreateData(t *testing.T, coll string, steps ...int) (string, core.DocID) {
	t.Helper()
	dir := t.TempDir()
	eng := backupOpenEngine(t, dir)
	defer eng.Close()
	if err := eng.CreateCollection(storage.DefaultCollectionOptions(coll)); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	var id core.DocID
	for i, step := range steps {
		raw := backupDocJSON(t, "d1", step)
		if i == 0 {
			var err error
			id, err = eng.PutDoc(coll, nil, raw, uint64(step))
			if err != nil {
				t.Fatalf("put doc: %v", err)
			}
		} else {
			if _, err := eng.PutDoc(coll, &id, raw, uint64(step)); err != nil {
				t.Fatalf("update doc: %v", err)
			}
		}
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}
	return dir, id
}

func backupMutateDoc(t *testing.T, dir, coll string, id core.DocID, step int) {
	t.Helper()
	eng := backupOpenEngine(t, dir)
	defer eng.Close()
	if _, err := eng.PutDoc(coll, &id, backupDocJSON(t, "d1", step), uint64(step)); err != nil {
		t.Fatalf("mutate doc: %v", err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("flush mutate: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("close mutate: %v", err)
	}
}

func backupReadDoc(t *testing.T, dir, coll string, id core.DocID) core.Document {
	t.Helper()
	eng := backupOpenEngine(t, dir)
	defer eng.Close()
	rec, ok, err := eng.GetDoc(coll, id, storage.SnapshotTS(^uint64(0)))
	if err != nil || !ok {
		t.Fatalf("get restored doc: ok=%v err=%v", ok, err)
	}
	d, err := codec.DecodeBSON(rec.Bytes)
	if err != nil {
		t.Fatalf("restored doc corrupt: %v", err)
	}
	return d
}

func backupCheckManifestComplete(t *testing.T, backupDir string, m *Manifest) {
	t.Helper()
	for _, f := range m.Files {
		p := filepath.Join(backupDir, backupFilesDir, filepath.FromSlash(f.Path))
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("manifest file %s missing: %v", f.Path, err)
		}
		if int64(len(data)) != f.Size {
			t.Fatalf("file %s size=%d manifest=%d", f.Path, len(data), f.Size)
		}
		sum := sha256.Sum256(data)
		if sum != f.SHA256 {
			t.Fatalf("file %s checksum mismatch", f.Path)
		}
	}
}

func TestBackupFullManifestChecksumsIndexesAndCleanOpen(t *testing.T) {
	dir, id := backupCreateData(t, "docs", 10, 11)
	if err := os.WriteFile(filepath.Join(dir, "static.txt"), []byte("static-content"), 0o644); err != nil {
		t.Fatal(err)
	}
	idxDir := filepath.Join(dir, "default", "docs", "index")
	if err := os.MkdirAll(idxDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(idxDir, "hot.idx"), []byte("idx"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Full backup without indexes.
	backupDir := t.TempDir()
	m, err := Create(dir, backupDir, false, false)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if m.FormatVersion != BackupFormatVersion || m.BackupID == "" || m.CreatedAtMS <= 0 || m.Incremental {
		t.Fatalf("manifest header %+v", m)
	}
	if m.IncludeIndexes {
		t.Fatalf("include_indexes true unexpectedly")
	}
	if len(m.Files) == 0 {
		t.Fatalf("backup has no files")
	}
	hasStatic := false
	for _, f := range m.Files {
		if f.Path == "static.txt" {
			hasStatic = true
		}
		if strings.Contains(f.Path, "/index/") || strings.HasPrefix(f.Path, "index/") {
			t.Fatalf("index file included when includeIndexes=false: %s", f.Path)
		}
	}
	if !hasStatic {
		t.Fatalf("static data file missing from full backup")
	}
	if err := Verify(backupDir); err != nil {
		t.Fatalf("Verify full backup: %v", err)
	}
	loaded, err := LoadManifest(backupDir)
	if err != nil || loaded.BackupID != m.BackupID {
		t.Fatalf("LoadManifest %+v err=%v", loaded, err)
	}
	backupCheckManifestComplete(t, backupDir, loaded)

	// Backup restores and opens cleanly with the latest document state.
	restored := filepath.Join(t.TempDir(), "restored")
	if err := Restore(backupDir, restored); err != nil {
		t.Fatalf("Restore full: %v", err)
	}
	d := backupReadDoc(t, restored, "docs", id)
	if v, _ := codec.Get(d, "step"); v.Int32 != 11 {
		t.Fatalf("restored doc step=%+v want 11", v)
	}
	if got, err := os.ReadFile(filepath.Join(restored, "static.txt")); err != nil || string(got) != "static-content" {
		t.Fatalf("static file not restored: %q err=%v", got, err)
	}

	// Full backup with indexes includes index files.
	backupIdx := t.TempDir()
	mIdx, err := Create(dir, backupIdx, true, false)
	if err != nil {
		t.Fatalf("Create with indexes: %v", err)
	}
	foundIdx := false
	for _, f := range mIdx.Files {
		if strings.HasSuffix(f.Path, "index/hot.idx") {
			foundIdx = true
		}
	}
	if !mIdx.IncludeIndexes || !foundIdx {
		t.Fatalf("index file not included: include=%v files=%+v", mIdx.IncludeIndexes, mIdx.Files)
	}
	if err := Verify(backupIdx); err != nil {
		t.Fatalf("Verify index backup: %v", err)
	}

	// Tampering with manifest checksum or payload is detected.
	manifestPath := filepath.Join(backupDir, "manifest.json")
	rawManifest, _ := os.ReadFile(manifestPath)
	tampered := bytes.Replace(rawManifest, []byte(`"format_version":1`), []byte(`"format_version":1`), 1)
	if err := os.WriteFile(manifestPath, tampered, 0o600); err != nil {
		t.Fatal(err)
	}
	// Directly corrupt the checksum field.
	corrupt := bytes.Replace(rawManifest, []byte(`"magic":"MKBACKUP1"`), []byte(`"magic":"MKBACKUPX"`), 1)
	if err := os.WriteFile(manifestPath, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Verify(backupDir); err == nil {
		t.Fatalf("corrupt manifest magic not detected")
	}
	_ = os.WriteFile(manifestPath, rawManifest, 0o600)
	payload := filepath.Join(backupDir, backupFilesDir, "static.txt")
	if err := os.WriteFile(payload, []byte("tampered"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Verify(backupDir); err == nil {
		t.Fatalf("corrupt backup payload not detected")
	}

	// Crash/failure mid-backup leaves no manifest (no invalid partial backup).
	failData := t.TempDir()
	if err := os.MkdirAll(filepath.Join(failData, "c"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(failData, "c", "a.txt"), []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(failData, "c", "a.txt"), filepath.Join(failData, "c", "link")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	failBackup := t.TempDir()
	if _, err := Create(failData, failBackup, false, false); err == nil {
		t.Fatalf("backup with symlink should fail")
	}
	if _, err := os.Stat(filepath.Join(failBackup, "manifest.json")); err == nil {
		t.Fatalf("partial failed backup left a manifest")
	}
	if _, err := LoadManifest(failBackup); err == nil {
		t.Fatalf("partial backup opened as valid")
	}
}

func TestBackupIncrementalChangedFilesAndBaseChainRestore(t *testing.T) {
	dir, id := backupCreateData(t, "docs", 10)
	if err := os.WriteFile(filepath.Join(dir, "static.txt"), []byte("unchanged"), 0o644); err != nil {
		t.Fatal(err)
	}
	baseDir := t.TempDir()
	baseManifest, err := Create(dir, baseDir, true, false)
	if err != nil {
		t.Fatalf("base Create: %v", err)
	}
	backupCheckManifestComplete(t, baseDir, baseManifest)

	// Mutate data: update the doc to step 20, add another doc, keep static.
	backupMutateDoc(t, dir, "docs", id, 20)
	if err := os.WriteFile(filepath.Join(dir, "new.txt"), []byte("new-file"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Incremental without base dir must fail validation.
	if _, err := CreateWithOptions(dir, t.TempDir(), CreateOptions{Incremental: true}); err == nil {
		t.Fatalf("incremental without base accepted")
	}

	inc1Dir := t.TempDir()
	inc1, err := CreateWithOptions(dir, inc1Dir, CreateOptions{Incremental: true, BaseBackupDir: baseDir, IncludeIndexes: true})
	if err != nil {
		t.Fatalf("incremental Create: %v", err)
	}
	if !inc1.Incremental || inc1.BaseBackupID != baseManifest.BackupID {
		t.Fatalf("incremental manifest header %+v", inc1)
	}
	if inc1.BaseBackupDir == "" {
		t.Fatalf("incremental manifest missing base backup dir")
	}
	for _, f := range inc1.Files {
		if f.Path == "static.txt" {
			t.Fatalf("unchanged file copied into incremental backup")
		}
	}
	if _, err := os.Stat(filepath.Join(inc1Dir, backupFilesDir, "static.txt")); err == nil {
		t.Fatalf("unchanged file payload written to incremental files dir")
	}
	if len(inc1.Files) == 0 || len(inc1.Files) >= len(baseManifest.Files) {
		t.Fatalf("incremental did not restrict changed files: base=%d inc=%d", len(baseManifest.Files), len(inc1.Files))
	}
	if err := Verify(inc1Dir); err != nil {
		t.Fatalf("Verify incremental: %v", err)
	}

	// Second incremental layered on the first.
	backupMutateDoc(t, dir, "docs", id, 30)
	inc2Dir := t.TempDir()
	inc2, err := CreateWithOptions(dir, inc2Dir, CreateOptions{Incremental: true, BaseBackupDir: inc1Dir, IncludeIndexes: true})
	if err != nil {
		t.Fatalf("second incremental Create: %v", err)
	}
	if inc2.BaseBackupID != inc1.BackupID {
		t.Fatalf("inc2 base id=%q want %q", inc2.BaseBackupID, inc1.BackupID)
	}
	if err := Verify(inc2Dir); err != nil {
		t.Fatalf("Verify inc2: %v", err)
	}

	// Restore from the incremental chain resolves base + inc1 + inc2.
	restored := filepath.Join(t.TempDir(), "restored")
	if err := Restore(inc2Dir, restored); err != nil {
		t.Fatalf("Restore incremental chain: %v", err)
	}
	d := backupReadDoc(t, restored, "docs", id)
	if v, _ := codec.Get(d, "step"); v.Int32 != 30 {
		t.Fatalf("restored chain step=%+v want 30", v)
	}
	if got, err := os.ReadFile(filepath.Join(restored, "static.txt")); err != nil || string(got) != "unchanged" {
		t.Fatalf("base static file missing after incremental restore: %q err=%v", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(restored, "new.txt")); err != nil || string(got) != "new-file" {
		t.Fatalf("new file missing after incremental restore: %q err=%v", got, err)
	}
	// Restoring inc1 alone yields step 20 state.
	restored1 := filepath.Join(t.TempDir(), "restored1")
	if err := Restore(inc1Dir, restored1); err != nil {
		t.Fatalf("Restore inc1: %v", err)
	}
	d1 := backupReadDoc(t, restored1, "docs", id)
	if v, _ := codec.Get(d1, "step"); v.Int32 != 20 {
		t.Fatalf("restored inc1 step=%+v want 20", v)
	}
}

func TestBackupConcurrentWritersDoNotCorruptBackup(t *testing.T) {
	dir, id := backupCreateData(t, "docs", 1)
	eng, err := func() (*storage.DiskEngine, error) {
		cfg := core.DefaultConfig()
		cfg.DataDir = dir
		cfg.ReservedDiskBytes = 0
		cfg.BackgroundMaintenance = false
		return storage.OpenDiskEngine(cfg)
	}()
	if err != nil {
		t.Fatalf("open writer engine: %v", err)
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	var writes atomic.Int64
	errCh := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		step := 2
		for !stop.Load() {
			rec, ok, err := eng.GetDoc("docs", id, storage.SnapshotTS(^uint64(0)))
			if err != nil {
				errCh <- err
				return
			}
			nextVersion := uint64(step)
			if ok {
				nextVersion = rec.Version + 1
			}
			if _, err := eng.PutDoc("docs", &id, backupDocJSON(t, "d1", step), nextVersion); err != nil {
				errCh <- err
				return
			}
			writes.Add(1)
			step++
			time.Sleep(2 * time.Millisecond)
		}
	}()
	// Let the writer get going before taking the backup.
	time.Sleep(5 * time.Millisecond)
	backupDir := t.TempDir()
	m, err := Create(dir, backupDir, true, false)
	stop.Store(true)
	wg.Wait()
	select {
	case werr := <-errCh:
		t.Fatalf("writer error: %v", werr)
	default:
	}
	if err != nil {
		t.Fatalf("Create during concurrent writes: %v", err)
	}
	if writes.Load() == 0 {
		t.Fatalf("writer made no progress")
	}
	if err := Verify(backupDir); err != nil {
		t.Fatalf("concurrent-writer backup failed Verify: %v", err)
	}
	backupCheckManifestComplete(t, backupDir, m)
	restored := filepath.Join(t.TempDir(), "restored")
	if err := Restore(backupDir, restored); err != nil {
		t.Fatalf("restore concurrent backup: %v", err)
	}
	d := backupReadDoc(t, restored, "docs", id)
	stepV, ok1 := codec.Get(d, "step")
	doubleV, ok2 := codec.Get(d, "double")
	if !ok1 || !ok2 {
		t.Fatalf("restored doc missing fields: %+v", d)
	}
	if doubleV.Int32 != stepV.Int32*2 {
		t.Fatalf("restored doc internally inconsistent: step=%d double=%d", stepV.Int32, doubleV.Int32)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("close writer engine: %v", err)
	}
}
