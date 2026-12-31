package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestWarmRelocationCrashBeforeLocator(t *testing.T) {
	raw, err := codec.EncodeBSON(core.Document{{Key: "data", Value: core.Value{Kind: core.KindString, Str: strings.Repeat("a", 20000)}}})
	if err != nil {
		t.Fatal(err)
	}
	for step := int64(0); step < 9; step++ {
		vfs := NewMemVFS()
		fault := &killVFS{VFS: vfs}
		disk := openMemDiskEngine(t, fault, DiskEngineOptions{})
		if err = disk.CreateCollection(DefaultCollectionOptions("things")); err != nil {
			t.Fatal(err)
		}
		id, err := disk.PutDoc("things", nil, []byte("old"), 1)
		if err != nil {
			t.Fatal(err)
		}
		fault.arm(step)
		_, writeErr := disk.PutDoc("things", &id, raw, 2)
		fault.disarm()
		recovered := openMemDiskEngine(t, vfs, DiskEngineOptions{})
		current, ok, err := recovered.GetDoc("things", id, 2)
		if err != nil || !ok {
			t.Fatalf("step %d: %t %v", step, ok, err)
		}
		if !bytes.Equal(current.Bytes, raw) && !bytes.Equal(current.Bytes, []byte("old")) {
			t.Fatalf("unexpected bytes at %d", step)
		}
		if writeErr == nil && current.Version != 2 {
			t.Fatalf("lost acknowledged write at %d", step)
		}
		previous, ok, err := recovered.GetDoc("things", id, 1)
		if err != nil || !ok || string(previous.Bytes) != "old" {
			t.Fatalf("snapshot at %d: %+v %t %v", step, previous, ok, err)
		}
		if err = recovered.Close(); err != nil {
			t.Fatal(err)
		}
		_ = disk.Close()
	}
}

func TestStorageCrashMatrixKillAndFsync(t *testing.T) {
	for _, op := range []string{"insert", "update", "delete"} {
		t.Run(op, func(t *testing.T) {
			for step := int64(0); step < 8; step++ {
				vfs := NewMemVFS()
				fault := &killVFS{VFS: vfs}
				disk := openMemDiskEngine(t, fault, DiskEngineOptions{})
				if err := disk.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
					t.Fatal(err)
				}
				id, err := disk.PutDoc("docs", nil, []byte("v1"), 1)
				if err != nil {
					t.Fatal(err)
				}
				fault.arm(step)
				var writeErr error
				switch op {
				case "insert":
					_, writeErr = disk.PutDoc("docs", nil, []byte("inserted"), 2)
				case "update":
					_, writeErr = disk.PutDoc("docs", &id, []byte("v2-longer"), 2)
				case "delete":
					_, writeErr = disk.DeleteDoc("docs", id, 2)
				}
				fault.disarm()
				recovered := openMemDiskEngine(t, vfs, DiskEngineOptions{})
				rec, ok, err := recovered.GetDoc("docs", id, 100)
				if err != nil {
					t.Fatalf("step %d recover %v", step, err)
				}
				switch op {
				case "update":
					if !ok || rec.Deleted || (string(rec.Bytes) != "v1" && string(rec.Bytes) != "v2-longer") {
						t.Fatalf("step %d torn update left %+v %t", step, rec, ok)
					}
					if writeErr == nil && string(rec.Bytes) != "v2-longer" {
						t.Fatalf("step %d lost update %+v", step, rec)
					}
				case "delete":
					if !ok || (!rec.Deleted && string(rec.Bytes) != "v1") {
						t.Fatalf("step %d torn delete left %+v %t", step, rec, ok)
					}
					if writeErr == nil && !rec.Deleted {
						t.Fatalf("step %d lost delete %+v", step, rec)
					}
				case "insert":
					prev, prevOK, prevErr := recovered.GetDoc("docs", id, 100)
					if prevErr != nil || !prevOK || string(prev.Bytes) != "v1" {
						t.Fatalf("step %d lost original %+v %t %v", step, prev, prevOK, prevErr)
					}
				}
				_ = recovered.Close()
				_ = disk.Close()
			}
		})
	}
}

type syncFailVFS struct {
	VFS
	failAfter atomic.Int64
	syncs     atomic.Int64
}

func (v *syncFailVFS) Open(name string, flag int, perm os.FileMode) (File, error) {
	f, err := v.VFS.Open(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return &syncFailFile{File: f, vfs: v}, nil
}

func (v *syncFailVFS) Create(name string) (File, error) {
	f, err := v.VFS.Create(name)
	if err != nil {
		return nil, err
	}
	return &syncFailFile{File: f, vfs: v}, nil
}

func (v *syncFailVFS) SyncDir(name string) error {
	if v.failAfter.Load() >= 0 && v.syncs.Add(1) > v.failAfter.Load() {
		return errors.New("injected directory fsync failure")
	}
	return v.VFS.SyncDir(name)
}

type syncFailFile struct {
	File
	vfs *syncFailVFS
}

func (f *syncFailFile) Sync() error {
	if f.vfs.failAfter.Load() >= 0 && f.vfs.syncs.Add(1) > f.vfs.failAfter.Load() {
		return errors.New("injected fsync failure")
	}
	return f.File.Sync()
}

func TestStorageFsyncFailureAndDisabledSync(t *testing.T) {
	for step := int64(0); step < 6; step++ {
		base := NewMemVFS()
		vfs := &syncFailVFS{VFS: base}
		vfs.failAfter.Store(-1)
		disk := openMemDiskEngine(t, vfs, DiskEngineOptions{})
		if err := disk.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
			t.Fatal(err)
		}
		id, err := disk.PutDoc("docs", nil, []byte("stable"), 1)
		if err != nil {
			t.Fatal(err)
		}
		if err = disk.Flush(); err != nil {
			t.Fatal(err)
		}
		if _, err = disk.PutDoc("docs", &id, []byte("after-fsync-fail"), 2); err != nil {
			t.Fatal(err)
		}
		vfs.failAfter.Store(vfs.syncs.Load() + step)
		flushErr := disk.Flush()
		vfs.failAfter.Store(-1)
		recovered := openMemDiskEngine(t, base, DiskEngineOptions{})
		rec, ok, err := recovered.GetDoc("docs", id, 100)
		if err != nil || !ok || (string(rec.Bytes) != "stable" && string(rec.Bytes) != "after-fsync-fail") {
			t.Fatalf("step %d fsync recovery %+v %t %v flush %v", step, rec, ok, err, flushErr)
		}
		if flushErr == nil && string(rec.Bytes) != "after-fsync-fail" {
			t.Fatalf("step %d lost flushed write", step)
		}
		_ = recovered.Close()
		_ = disk.Close()
	}

	disabled := NewMemVFS()
	engine := openMemDiskEngine(t, disabled, DiskEngineOptions{})
	if err := engine.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}
	id, err := engine.PutDoc("docs", nil, []byte("nosync"), 1)
	if err != nil {
		t.Fatal(err)
	}
	reopened := openMemDiskEngine(t, disabled, DiskEngineOptions{})
	defer reopened.Close()
	rec, ok, err := reopened.GetDoc("docs", id, 1)
	if err != nil || !ok || string(rec.Bytes) != "nosync" {
		t.Fatalf("disabled fsync reopen %+v %t %v", rec, ok, err)
	}
	_ = engine.Close()
}

func vfsBytes(t *testing.T, vfs VFS, path string) []byte {
	t.Helper()
	f, err := vfs.Open(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, info.Size())
	if _, err = f.ReadAt(buf, 0); err != nil && info.Size() > 0 {
		t.Fatal(err)
	}
	return buf
}

func firstHotFile(t *testing.T, vfs VFS, dir string) string {
	t.Helper()
	entries, err := vfs.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, "hot-") && strings.HasSuffix(name, ".dat") {
			return filepath.Join(dir, name)
		}
	}
	t.Fatal("hot file missing")
	return ""
}

func TestTornHotTailAndPartialPageRejected(t *testing.T) {
	vfs := NewMemVFS()
	disk := openMemDiskEngine(t, vfs, DiskEngineOptions{})
	if err := disk.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}
	id, err := disk.PutDoc("docs", nil, []byte("payload"), 1)
	if err != nil {
		t.Fatal(err)
	}
	if err = disk.Close(); err != nil {
		t.Fatal(err)
	}
	dir, err := disk.CollectionDir("docs")
	if err != nil {
		t.Fatal(err)
	}
	hot := firstHotFile(t, vfs, dir)
	original := vfsBytes(t, vfs, hot)

	f, err := vfs.Open(hot, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.Truncate(int64(len(original) - 7)); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	torn, err := OpenDiskEngineWithOptions(testDiskConfig("/data"), DiskEngineOptions{VFS: vfs})
	if err == nil {
		_, _, getErr := torn.GetDoc("docs", id, 1)
		_ = torn.Close()
		if getErr == nil {
			t.Fatal("torn hot tail was accepted")
		}
	}

	vfs = NewMemVFS()
	disk = openMemDiskEngine(t, vfs, DiskEngineOptions{})
	if err = disk.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}
	id, err = disk.PutDoc("docs", nil, []byte("payload"), 1)
	if err != nil {
		t.Fatal(err)
	}
	if err = disk.Close(); err != nil {
		t.Fatal(err)
	}
	dir, err = disk.CollectionDir("docs")
	if err != nil {
		t.Fatal(err)
	}
	hot = firstHotFile(t, vfs, dir)
	f, err = vfs.Open(hot, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	page := make([]byte, PageSize)
	if _, err = f.ReadAt(page, 0); err != nil {
		t.Fatal(err)
	}
	page[64] ^= 0xff
	if _, err = f.WriteAt(page[:128], 0); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	partial, err := OpenDiskEngineWithOptions(testDiskConfig("/data"), DiskEngineOptions{VFS: vfs})
	if err == nil {
		_, _, getErr := partial.GetDoc("docs", id, 1)
		_ = partial.Close()
		if getErr == nil {
			t.Fatal("partial page corruption was accepted")
		}
		if !core.IsKind(getErr, core.KindCorrupt) && getErr != nil {
			t.Fatalf("partial page error %v", getErr)
		}
	} else if !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("partial page open %v", err)
	}
}

func TestConcurrentInsertUpdateDeleteStress(t *testing.T) {
	disk := openMemDiskEngine(t, NewMemVFS(), DiskEngineOptions{})
	defer disk.Close()
	if err := disk.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}
	const workers = 8
	const perWorker = 25
	var wg sync.WaitGroup
	ids := make([]core.DocID, workers*perWorker)
	var mu sync.Mutex
	for w := range workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range perWorker {
				id, err := disk.PutDoc("docs", nil, []byte{byte(worker), byte(i)}, uint64(worker*perWorker+i+1))
				if err != nil {
					t.Errorf("insert %v", err)
					return
				}
				mu.Lock()
				ids[worker*perWorker+i] = id
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	for i, id := range ids {
		if id == 0 {
			t.Fatalf("missing id %d", i)
		}
		if _, err := disk.PutDoc("docs", &id, []byte("updated"), uint64(1000+i)); err != nil {
			t.Fatal(err)
		}
	}
	var live int
	if err := disk.ScanDocs("docs", 100000, func(rec DocRecord) error {
		if !rec.Deleted {
			live++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if live != len(ids) {
		t.Fatalf("live %d want %d", live, len(ids))
	}
	for i, id := range ids {
		if i%2 == 0 {
			if ok, err := disk.DeleteDoc("docs", id, uint64(2000+i)); err != nil || !ok {
				t.Fatalf("delete %t %v", ok, err)
			}
		}
	}
	live = 0
	if err := disk.ScanDocs("docs", 100000, func(rec DocRecord) error {
		if !rec.Deleted {
			live++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if live != len(ids)/2 {
		t.Fatalf("after delete live %d", live)
	}
}

func TestRelocationPreservesDocID(t *testing.T) {
	disk := openMemDiskEngine(t, NewMemVFS(), DiskEngineOptions{})
	defer disk.Close()
	opts := DefaultCollectionOptions("docs")
	opts.HotMaxBytes = 128
	if err := disk.CreateCollection(opts); err != nil {
		t.Fatal(err)
	}
	id, err := disk.PutDoc("docs", nil, []byte("small"), 1)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := codec.EncodeBSON(core.Document{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 7}}, {Key: "v", Value: core.Value{Kind: core.KindString, Str: strings.Repeat("z", 4000)}}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := disk.PutDoc("docs", &id, raw, 2)
	if err != nil || got != id {
		t.Fatalf("relocation changed id %d -> %d %v", id, got, err)
	}
	loc, ok, err := disk.DocLocator("docs", id)
	if err != nil || !ok || loc.Tier != TierWarm {
		t.Fatalf("locator %+v %t %v", loc, ok, err)
	}
	rec, ok, err := disk.GetDoc("docs", id, 2)
	if err != nil || !ok || !bytes.Equal(rec.Bytes, raw) || rec.DocID != id {
		t.Fatalf("relocated read %+v %t %v", rec, ok, err)
	}
}

func TestCompactionCrashRestartResumes(t *testing.T) {
	for step := int64(0); step < 400; step++ {
		base := NewMemVFS()
		kv := &killVFS{VFS: base}
		engine := openMemDiskEngine(t, kv, DiskEngineOptions{})
		if err := engine.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
			t.Fatal(err)
		}
		live := map[core.DocID]string{}
		var updated core.DocID
		for i := 0; i < 8; i++ {
			id, err := engine.PutDoc("docs", nil, []byte(strings.Repeat("d", 8+i*3)), uint64(i+1))
			if err != nil {
				t.Fatal(err)
			}
			live[id] = strings.Repeat("d", 8+i*3)
			if i == 0 {
				updated = id
			}
		}
		if _, err := engine.PutDoc("docs", &updated, []byte("updated-document-value"), 50); err != nil {
			t.Fatal(err)
		}
		live[updated] = "updated-document-value"
		for _, id := range []core.DocID{2, 5} {
			if deleted, err := engine.DeleteDoc("docs", id, 60); err != nil || !deleted {
				t.Fatal(err)
			}
			delete(live, id)
		}
		kv.arm(step)
		compactErr := engine.CompactHot()
		kv.disarm()
		recovered := openMemDiskEngine(t, base, DiskEngineOptions{})
		verify := func(e *DiskEngine) {
			t.Helper()
			for id, want := range live {
				rec, ok, err := e.GetDoc("docs", id, 1<<60)
				if err != nil || !ok || rec.Deleted || string(rec.Bytes) != want {
					t.Fatalf("step %d doc %d: %+v ok=%v err=%v", step, id, rec, ok, err)
				}
			}
			for _, id := range []core.DocID{2, 5} {
				rec, ok, err := e.GetDoc("docs", id, 1<<60)
				if err != nil {
					t.Fatalf("step %d deleted doc %d: %v", step, id, err)
				}
				if ok && !rec.Deleted {
					t.Fatalf("step %d deleted doc %d resurrected: %+v", step, id, rec)
				}
			}
			old, ok, err := e.GetDoc("docs", updated, 1)
			if err != nil || !ok || string(old.Bytes) != strings.Repeat("d", 8) {
				t.Fatalf("step %d updated history snapshot: %+v ok=%v err=%v", step, old, ok, err)
			}
		}
		verify(recovered)
		if err := recovered.CompactHot(); err != nil {
			t.Fatalf("step %d resumed compaction: %v", step, err)
		}
		verify(recovered)
		_ = recovered.Close()
		_ = engine.Close()
		if compactErr == nil {
			return
		}
	}
	t.Fatal("compaction never completed within kill matrix")
}

func TestVacuumCrashPreservesSnapshotsAndResumes(t *testing.T) {
	for step := int64(0); step < 80; step++ {
		base := NewMemVFS()
		kv := &killVFS{VFS: base}
		engine := openMemDiskEngine(t, kv, DiskEngineOptions{})
		if err := engine.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
			t.Fatal(err)
		}
		id, err := engine.PutDoc("docs", nil, []byte("v1"), 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := engine.PutDoc("docs", &id, []byte("v2"), 2); err != nil {
			t.Fatal(err)
		}
		if deleted, err := engine.DeleteDoc("docs", id, 3); err != nil || !deleted {
			t.Fatal(err)
		}
		kv.arm(step)
		_, vacErr := engine.VacuumTombstones()
		kv.disarm()
		recovered := openMemDiskEngine(t, base, DiskEngineOptions{})
		check := func(e *DiskEngine) {
			t.Helper()
			rec, ok, err := e.GetDoc("docs", id, 1)
			if err != nil || !ok || string(rec.Bytes) != "v1" {
				t.Fatalf("step %d snapshot 1: %+v ok=%v err=%v", step, rec, ok, err)
			}
			rec, ok, err = e.GetDoc("docs", id, 2)
			if err != nil || !ok || string(rec.Bytes) != "v2" {
				t.Fatalf("step %d snapshot 2: %+v ok=%v err=%v", step, rec, ok, err)
			}
			rec, ok, err = e.GetDoc("docs", id, 3)
			if err != nil || !ok || !rec.Deleted {
				t.Fatalf("step %d snapshot 3 tombstone: %+v ok=%v err=%v", step, rec, ok, err)
			}
		}
		check(recovered)
		if _, err := recovered.VacuumTombstones(); err != nil {
			t.Fatalf("step %d resume vacuum: %v", step, err)
		}
		check(recovered)
		_ = recovered.Close()
		_ = engine.Close()
		if vacErr == nil {
			return
		}
	}
	t.Fatal("vacuum never completed within crash matrix")
}

func TestWriteBatchCrashRestoresPreBatchState(t *testing.T) {
	for _, oldCount := range []int{1, 16} {
		for step := int64(1); step <= 32; step++ {
			base := NewMemVFS()
			kv := &killVFS{VFS: base}
			engine := openMemDiskEngine(t, kv, DiskEngineOptions{})
			if err := engine.CreateCollection(DefaultCollectionOptions("batch")); err != nil {
				t.Fatal(err)
			}
			var oldID core.DocID
			for i := 0; i < oldCount; i++ {
				id, err := engine.PutDoc("batch", nil, []byte(strings.Repeat("o", 100)), uint64(i+1))
				if err != nil {
					t.Fatal(err)
				}
				oldID = id
			}
			engine.BeginWriteBatch()
			kv.arm(step)
			for i := 0; i < 8; i++ {
				_, err := engine.PutDoc("batch", nil, []byte(strings.Repeat("n", 100)), uint64(oldCount+i+2))
				if err != nil {
					break
				}
			}
			kv.disarm()
			// Simulate process death: abandon engine, reopen over the same VFS.
			recovered := openMemDiskEngine(t, base, DiskEngineOptions{})
			rec, ok, err := recovered.GetDoc("batch", oldID, 100)
			if err != nil || !ok || string(rec.Bytes) != strings.Repeat("o", 100) || rec.Deleted {
				t.Fatalf("oldCount=%d step %d: old doc after batch crash = %+v ok=%v err=%v", oldCount, step, rec, ok, err)
			}
			if _, err := recovered.PutDoc("batch", nil, []byte("after"), 999); err != nil {
				t.Fatalf("oldCount=%d step %d: post-recovery insert failed: %v", oldCount, step, err)
			}
			_ = recovered.Close()
			_ = engine.Close()
		}
	}
}
