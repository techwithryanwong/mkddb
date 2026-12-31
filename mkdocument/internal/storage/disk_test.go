package storage

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func testDiskConfig(dataDir string) core.Config {
	cfg := core.DefaultConfig()
	cfg.DataDir = dataDir
	cfg.ReservedDiskBytes = 0
	return cfg
}

func openMemDiskEngine(t *testing.T, vfs VFS, opts DiskEngineOptions) *DiskEngine {
	t.Helper()
	if vfs == nil {
		vfs = NewMemVFS()
	}
	opts.VFS = vfs
	e, err := OpenDiskEngineWithOptions(testDiskConfig("/data"), opts)
	if err != nil {
		t.Fatalf("OpenDiskEngineWithOptions: %v", err)
	}
	return e
}

func TestDiskEngineCollectionLayoutLifecycleAndManifest(t *testing.T) {
	vfs := NewMemVFS()
	engine := openMemDiskEngine(t, vfs, DiskEngineOptions{})
	defer engine.Close()

	if err := engine.CreateCollection(DefaultCollectionOptions("users")); err != nil {
		t.Fatal(err)
	}
	orders := DefaultCollectionOptions("shop.orders")
	orders.HotMaxBytes = 1024
	if err := engine.CreateCollection(orders); err != nil {
		t.Fatal(err)
	}
	// Creating an existing collection is idempotent; options remain the originals.
	if err := engine.CreateCollection(orders); err != nil {
		t.Fatalf("duplicate create: %v", err)
	}

	names, err := engine.ListCollections()
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 2 || names[0] != "shop.orders" || names[1] != "users" {
		t.Fatalf("unexpected collections: %v", names)
	}
	ok, err := engine.CollectionExists("shop.orders")
	if err != nil || !ok {
		t.Fatalf("CollectionExists: %v %v", ok, err)
	}
	ok, err = engine.CollectionExists("missing")
	if err != nil || ok {
		t.Fatalf("CollectionExists(missing): %v %v", ok, err)
	}

	// Layout: <data>/<db>/<collection>/manifest.json
	usersDir, err := engine.CollectionDir("users")
	if err != nil {
		t.Fatal(err)
	}
	if usersDir != filepath.Join("/data", DefaultDatabase, "users") {
		t.Fatalf("users dir = %q", usersDir)
	}
	ordersDir, err := engine.CollectionDir("shop.orders")
	if err != nil {
		t.Fatal(err)
	}
	if ordersDir != filepath.Join("/data", "shop", "orders") {
		t.Fatalf("orders dir = %q", ordersDir)
	}
	if _, err := vfs.Stat(filepath.Join(usersDir, "manifest.json")); err != nil {
		t.Fatalf("manifest missing: %v", err)
	}
	if _, err := vfs.Stat(filepath.Join(ordersDir, "manifest.json")); err != nil {
		t.Fatalf("manifest missing: %v", err)
	}

	// Write a document so tracked files exist, then flush and inspect manifest.
	id, err := engine.PutDoc("shop.orders", nil, []byte("payload"), 1)
	if err != nil {
		t.Fatal(err)
	}
	if id != 1 {
		t.Fatalf("first DocID = %d, want 1", id)
	}
	m, err := loadManifestVFS(vfs, ordersDir)
	if err != nil {
		t.Fatal(err)
	}
	if m == nil || m.Name != "shop.orders" || m.FormatVersion != ManifestFormatVersion {
		t.Fatalf("unexpected manifest: %+v", m)
	}
	if m.CollectionID == 0 {
		t.Fatal("manifest missing collection id")
	}
	if err := engine.Flush(); err != nil {
		t.Fatal(err)
	}
	m2, err := loadManifestVFS(vfs, ordersDir)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, f := range m2.Files {
		seen[f.Kind] = true
	}
	if !seen["hot"] || !seen["history"] || !seen["locator"] {
		t.Fatalf("manifest file inventory incomplete: %+v", m2.Files)
	}

	// Unique collection IDs across collections.
	uManifest, err := loadManifestVFS(vfs, usersDir)
	if err != nil {
		t.Fatal(err)
	}
	if uManifest.CollectionID == m2.CollectionID {
		t.Fatalf("collection IDs collide: %d", uManifest.CollectionID)
	}

	// Drop removes the directory and is idempotent for missing names.
	if err := engine.DropCollection("shop.orders"); err != nil {
		t.Fatal(err)
	}
	if _, err := vfs.Stat(ordersDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("orders dir still present: %v", err)
	}
	if err := engine.DropCollection("missing"); err != nil {
		t.Fatalf("drop missing: %v", err)
	}
	names, _ = engine.ListCollections()
	if len(names) != 1 || names[0] != "users" {
		t.Fatalf("after drop: %v", names)
	}

	// Reopen restores remaining collections and IDs keep increasing.
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	engine2 := openMemDiskEngine(t, vfs, DiskEngineOptions{})
	defer engine2.Close()
	names, _ = engine2.ListCollections()
	if len(names) != 1 || names[0] != "users" {
		t.Fatalf("after reopen: %v", names)
	}
	if err := engine2.CreateCollection(DefaultCollectionOptions("orders2")); err != nil {
		t.Fatal(err)
	}
	dir2, _ := engine2.CollectionDir("orders2")
	m3, err := loadManifestVFS(vfs, dir2)
	if err != nil {
		t.Fatal(err)
	}
	if m3.CollectionID <= uManifest.CollectionID {
		t.Fatalf("collection id not monotonic: %d <= %d", m3.CollectionID, uManifest.CollectionID)
	}
}

func TestDiskEngineInvalidOptionsAndMissingCollection(t *testing.T) {
	engine := openMemDiskEngine(t, nil, DiskEngineOptions{})
	defer engine.Close()

	bad := []CollectionOptions{
		{Name: ""},
		{Name: "../escape"},
		{Name: "a/b"},
		{Name: "c", HotMaxBytes: 100, DocMaxBytes: 50},
		{Name: "d", Durability: core.DurabilityLevel("bogus")},
		{Name: "e", DocMaxBytes: core.MaxDocumentBytes + 1},
	}
	for _, opts := range bad {
		if err := engine.CreateCollection(opts); !core.IsKind(err, core.KindValidation) {
			t.Errorf("CreateCollection(%+v) err = %v, want validation", opts, err)
		}
	}
	if _, _, err := engine.Get("missing", 0, 0); !core.IsKind(err, core.KindNotFound) {
		t.Errorf("Get missing err = %v", err)
	}
	if _, err := engine.Put("missing", nil, []byte("x")); !core.IsKind(err, core.KindNotFound) {
		t.Errorf("Put missing err = %v", err)
	}
	if _, _, err := engine.GetDoc("missing", 1, 0); !core.IsKind(err, core.KindNotFound) {
		t.Errorf("GetDoc missing err = %v", err)
	}
	if _, err := engine.PutDoc("missing", nil, []byte("x"), 1); !core.IsKind(err, core.KindNotFound) {
		t.Errorf("PutDoc missing err = %v", err)
	}
	if _, err := engine.DeleteDoc("missing", 1, 1); !core.IsKind(err, core.KindNotFound) {
		t.Errorf("DeleteDoc missing err = %v", err)
	}
}

func TestDiskEngineLowLevelSlotCRUDAndScan(t *testing.T) {
	engine := openMemDiskEngine(t, nil, DiskEngineOptions{})
	defer engine.Close()
	if err := engine.CreateCollection(DefaultCollectionOptions("c")); err != nil {
		t.Fatal(err)
	}

	slot, err := engine.Put("c", nil, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := engine.Get("c", slot, 0)
	if err != nil || !ok || string(got) != "hello" {
		t.Fatalf("Get: %q %v %v", got, ok, err)
	}
	// Replace in place when it fits.
	slot2, err := engine.Put("c", &slot, []byte("hello world"))
	if err != nil || slot2 != slot {
		t.Fatalf("replace: slot %d != %d err %v", slot2, slot, err)
	}
	// Growth relocates to a larger class; old slot is tombstoned.
	big := []byte(strings.Repeat("x", 500))
	slot3, err := engine.Put("c", &slot, big)
	if err != nil {
		t.Fatal(err)
	}
	if slot3 == slot {
		t.Fatal("expected a relocated slot id for growth")
	}
	if _, ok, err := engine.Get("c", slot, 0); err != nil || ok {
		t.Fatalf("old slot should be tombstoned: ok=%v err=%v", ok, err)
	}
	got, ok, err = engine.Get("c", slot3, 0)
	if err != nil || !ok || string(got) != string(big) {
		t.Fatalf("new slot read: ok=%v len=%d err=%v", ok, len(got), err)
	}
	scan, err := engine.Scan("c", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(scan) != 1 || scan[0].Slot != slot3 || string(scan[0].Bytes) != string(big) {
		t.Fatalf("scan = %+v", scan)
	}
	stats := engine.Stats()
	if stats.Collections != 1 || stats.Docs != 1 || stats.HotBytes != uint64(len(big)) {
		t.Fatalf("stats = %+v", stats)
	}
	deleted, err := engine.Delete("c", slot3)
	if err != nil || !deleted {
		t.Fatalf("delete: %v %v", deleted, err)
	}
	deleted, err = engine.Delete("c", slot3)
	if err != nil || deleted {
		t.Fatalf("second delete: %v %v", deleted, err)
	}
	scan, _ = engine.Scan("c", 0)
	if len(scan) != 0 {
		t.Fatalf("scan after delete: %+v", scan)
	}

	// Oversized documents are rejected in M1 (warm tier not yet available).
	oversize := []byte(strings.Repeat("z", DefaultCollectionOptions("c").HotMaxBytes+1))
	if _, err := engine.Put("c", nil, oversize); !core.IsKind(err, core.KindValidation) ||
		!strings.Contains(err.Error(), "exceeds hot tier; warm tier not yet available") {
		t.Fatalf("oversized Put err = %v", err)
	}
	if _, err := engine.Put("c", nil, make([]byte, core.MaxDocumentBytes+1)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("doc max Put err = %v", err)
	}
}

func TestDiskEngineReopenPersistenceCheckpointAndStats(t *testing.T) {
	vfs := NewMemVFS()
	engine := openMemDiskEngine(t, vfs, DiskEngineOptions{})
	if err := engine.CreateCollection(DefaultCollectionOptions("c")); err != nil {
		t.Fatal(err)
	}
	var slots []SlotID
	for i := 0; i < 5; i++ {
		slot, err := engine.Put("c", nil, []byte("doc-"+strings.Repeat("a", i*10)))
		if err != nil {
			t.Fatal(err)
		}
		slots = append(slots, slot)
	}
	if err := engine.FlushUpTo(77); err != nil {
		t.Fatal(err)
	}
	if got := engine.LastCheckpoint(); got != 77 {
		t.Fatalf("LastCheckpoint = %d, want 77", got)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}

	engine2 := openMemDiskEngine(t, vfs, DiskEngineOptions{})
	defer engine2.Close()
	if got := engine2.LastCheckpoint(); got != 77 {
		t.Fatalf("reopened LastCheckpoint = %d, want 77", got)
	}
	for i, slot := range slots {
		got, ok, err := engine2.Get("c", slot, 0)
		want := []byte("doc-" + strings.Repeat("a", i*10))
		if err != nil || !ok || string(got) != string(want) {
			t.Fatalf("slot %d after reopen: %q ok=%v err=%v", i, got, ok, err)
		}
	}
	stats := engine2.Stats()
	if stats.Collections != 1 || stats.Docs != 5 {
		t.Fatalf("reopened stats = %+v", stats)
	}
	// WAL directory exists under dataDir/wal.
	walDir := engine2.WALDir()
	if walDir != filepath.Join("/data", WALDirName) {
		t.Fatalf("WALDir = %q", walDir)
	}
	if fi, err := vfs.Stat(walDir); err != nil || !fi.IsDir() {
		t.Fatalf("wal dir: %v %v", fi, err)
	}
}

func TestDiskEngineRecoveryHooksAndOrder(t *testing.T) {
	vfs := NewMemVFS()
	// Pre-create collections so index recovery sees loaded collections.
	setup := openMemDiskEngine(t, vfs, DiskEngineOptions{})
	if err := setup.CreateCollection(DefaultCollectionOptions("a")); err != nil {
		t.Fatal(err)
	}
	if err := setup.CreateCollection(DefaultCollectionOptions("b")); err != nil {
		t.Fatal(err)
	}
	if err := setup.Close(); err != nil {
		t.Fatal(err)
	}

	var (
		order     []string
		engineRef *DiskEngine
	)
	walHook := WALRecoveryFunc(func(e *DiskEngine) error {
		engineRef = e
		order = append(order, "wal")
		// The engine is usable from the hook: DocStore writes succeed and are
		// visible to index recovery below.
		_, err := e.PutDoc("a", nil, []byte("replayed"), 1)
		return err
	})
	idxHook := IndexRecoveryFunc(func(collection, dir string, m *Manifest) error {
		order = append(order, "index:"+collection)
		if m == nil || dir == "" {
			return core.Newf(core.KindInternal, "index hook missing manifest/dir for %s", collection)
		}
		if collection == "a" {
			if engineRef == nil {
				return core.Newf(core.KindInternal, "engine not set")
			}
			rec, ok, err := engineRef.GetDoc("a", 1, 1)
			if err != nil || !ok || string(rec.Bytes) != "replayed" {
				return core.Newf(core.KindInternal, "WAL replay not visible during index recovery: ok=%v err=%v", ok, err)
			}
		}
		return nil
	})
	eng, err := OpenDiskEngineWithOptions(testDiskConfig("/data"), DiskEngineOptions{
		VFS:           vfs,
		WALRecovery:   walHook,
		IndexRecovery: idxHook,
	})
	if err != nil {
		t.Fatalf("Open with hooks: %v", err)
	}
	defer eng.Close()
	if len(order) != 3 || order[0] != "wal" || order[1] != "index:a" || order[2] != "index:b" {
		t.Fatalf("recovery order = %v", order)
	}
}

func TestDiskEngineSpaceGuardInjectionAndFailure(t *testing.T) {
	guardDir := t.TempDir()
	var free atomic.Int64
	free.Store(100_000)
	guard, err := NewSpaceGuardWithProbe(guardDir, 2_000, func() (int64, error) {
		return free.Load(), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	vfs := NewMemVFS()
	engine := openMemDiskEngine(t, vfs, DiskEngineOptions{SpaceGuard: guard})
	defer engine.Close()

	if err := engine.CreateCollection(DefaultCollectionOptions("c")); err != nil {
		t.Fatal(err)
	}
	// Shrink available space below headroom so the next write fails before I/O.
	free.Store(500)
	if _, err := engine.PutDoc("c", nil, []byte("blocked"), 1); !core.IsKind(err, core.KindStorageFull) {
		t.Fatalf("PutDoc under low space err = %v, want storage full", err)
	}
	// Failed reservation must not have written anything.
	if _, ok, err := engine.GetDoc("c", 1, 1); err != nil || ok {
		t.Fatalf("failed write became visible: ok=%v err=%v", ok, err)
	}
	if m := guard.Metrics(); m.Reserved != 0 || m.ReserveFails == 0 {
		t.Fatalf("guard metrics after failure = %+v", m)
	}
	free.Store(100_000)
	id, err := engine.PutDoc("c", nil, []byte("ok"), 1)
	if err != nil {
		t.Fatalf("PutDoc after space freed: %v", err)
	}
	if id != 1 {
		t.Fatalf("id = %d", id)
	}
	if m := guard.Metrics(); m.Reserved != 0 {
		t.Fatalf("reservation leaked: %+v", m)
	}
}

func TestDiskEngineOpenOSVFSReopen(t *testing.T) {
	dir := t.TempDir()
	cfg := testDiskConfig(dir)
	e, err := OpenDiskEngine(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}
	id, err := e.PutDoc("docs", nil, []byte("persisted"), 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	// Verify the on-disk layout uses <db>/<collection>.
	if _, err := os.Stat(filepath.Join(dir, DefaultDatabase, "docs", "manifest.json")); err != nil {
		t.Fatalf("manifest path: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "wal")); err != nil {
		t.Fatalf("wal dir: %v", err)
	}

	e2, err := OpenDiskEngine(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	rec, ok, err := e2.GetDoc("docs", id, 1)
	if err != nil || !ok || string(rec.Bytes) != "persisted" {
		t.Fatalf("reopen OS read: %+v ok=%v err=%v", rec, ok, err)
	}
}

func TestMemEngineStillSatisfiesStorageEngine(t *testing.T) {
	m := NewMemEngine()
	if err := m.CreateCollection(DefaultCollectionOptions("c")); err != nil {
		t.Fatal(err)
	}
	slot, err := m.Put("c", nil, []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	b, ok, err := m.Get("c", slot, 0)
	if err != nil || !ok || string(b) != "x" {
		t.Fatalf("MemEngine Get: %q %v %v", b, ok, err)
	}
	var _ StorageEngine = m
}

// killVFS wraps a VFS and fails writes after an injected kill point.
type killVFS struct {
	VFS
	mu      sync.Mutex
	enabled bool
	after   int64
	writes  int64
	killed  bool
}

var errInjectedKill = errors.New("injected process kill")

func (k *killVFS) arm(after int64) {
	k.mu.Lock()
	k.enabled = true
	k.after = after
	k.writes = 0
	k.killed = false
	k.mu.Unlock()
}

func (k *killVFS) disarm() {
	k.mu.Lock()
	k.enabled = false
	k.killed = false
	k.mu.Unlock()
}

func (k *killVFS) failWrite() error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if !k.enabled {
		return nil
	}
	k.writes++
	if k.writes > k.after {
		k.killed = true
		return errInjectedKill
	}
	return nil
}

func (k *killVFS) Open(name string, flag int, perm os.FileMode) (File, error) {
	f, err := k.VFS.Open(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return &killFile{File: f, vfs: k}, nil
}

type killFile struct {
	File
	vfs *killVFS
}

func (f *killFile) WriteAt(p []byte, off int64) (int, error) {
	if err := f.vfs.failWrite(); err != nil {
		return 0, err
	}
	return f.File.WriteAt(p, off)
}

func (f *killFile) Sync() error {
	f.vfs.mu.Lock()
	killed := f.vfs.killed
	f.vfs.mu.Unlock()
	if killed {
		return errInjectedKill
	}
	return f.File.Sync()
}

func TestDiskEngineKillInjectionCrashRecovery(t *testing.T) {
	// Part 1: kill right at the start of an update/delete (history append)
	// must leave the previous committed state intact after reopen.
	for _, op := range []string{"update", "delete"} {
		t.Run(op, func(t *testing.T) {
			base := NewMemVFS()
			kv := &killVFS{VFS: base}
			engine := openMemDiskEngine(t, kv, DiskEngineOptions{})
			if err := engine.CreateCollection(DefaultCollectionOptions("c")); err != nil {
				t.Fatal(err)
			}
			id, err := engine.PutDoc("c", nil, []byte("v1"), 1)
			if err != nil {
				t.Fatal(err)
			}
			// Kill on the very first write of the next mutating operation.
			kv.arm(0)
			if op == "update" {
				if _, err := engine.PutDoc("c", &id, []byte("v2-longer-payload"), 2); err == nil {
					t.Fatal("expected injected failure on update")
				}
			} else {
				if _, err := engine.DeleteDoc("c", id, 2); err == nil {
					t.Fatal("expected injected failure on delete")
				}
			}
			// Simulate the process dying: do not Close the killed engine.
			recovered := openMemDiskEngine(t, base, DiskEngineOptions{})
			defer recovered.Close()
			rec, ok, err := recovered.GetDoc("c", id, 1)
			if err != nil || !ok || string(rec.Bytes) != "v1" || rec.Version != 1 || rec.Deleted {
				t.Fatalf("after crash snapshot 1: %+v ok=%v err=%v", rec, ok, err)
			}
			rec, ok, err = recovered.GetDoc("c", id, 100)
			if err != nil || !ok || string(rec.Bytes) != "v1" || rec.Version != 1 || rec.Deleted {
				t.Fatalf("after crash latest: %+v ok=%v err=%v", rec, ok, err)
			}
			// Retry the operation on the recovered engine succeeds.
			kv.disarm()
			if op == "update" {
				if _, err := recovered.PutDoc("c", &id, []byte("v2"), 2); err != nil {
					t.Fatal(err)
				}
			} else {
				if deleted, err := recovered.DeleteDoc("c", id, 2); err != nil || !deleted {
					t.Fatalf("retry delete: %v %v", deleted, err)
				}
			}
		})
	}

	// Part 2: a process killed after acknowledged writes without Close/Flush
	// still recovers all committed versions, locators and history on reopen.
	t.Run("abandon without close", func(t *testing.T) {
		base := NewMemVFS()
		engine := openMemDiskEngine(t, base, DiskEngineOptions{})
		if err := engine.CreateCollection(DefaultCollectionOptions("c")); err != nil {
			t.Fatal(err)
		}
		id, err := engine.PutDoc("c", nil, []byte("small"), 10)
		if err != nil {
			t.Fatal(err)
		}
		big := []byte(strings.Repeat("g", 3000)) // forces relocation across classes
		if _, err := engine.PutDoc("c", &id, big, 20); err != nil {
			t.Fatal(err)
		}
		if _, err := engine.DeleteDoc("c", id, 30); err != nil {
			t.Fatal(err)
		}
		// No Close, no Flush: process disappears here.

		recovered := openMemDiskEngine(t, base, DiskEngineOptions{})
		defer recovered.Close()
		rec, ok, err := recovered.GetDoc("c", id, 5)
		if err != nil || ok {
			t.Fatalf("snapshot before insert: %+v ok=%v err=%v", rec, ok, err)
		}
		rec, ok, err = recovered.GetDoc("c", id, 10)
		if err != nil || !ok || string(rec.Bytes) != "small" {
			t.Fatalf("snapshot 10: %+v ok=%v err=%v", rec, ok, err)
		}
		rec, ok, err = recovered.GetDoc("c", id, 20)
		if err != nil || !ok || string(rec.Bytes) != string(big) {
			t.Fatalf("snapshot 20: ok=%v len=%d err=%v", ok, len(rec.Bytes), err)
		}
		rec, ok, err = recovered.GetDoc("c", id, 30)
		if err != nil || !ok || !rec.Deleted || rec.Version != 30 {
			t.Fatalf("snapshot 30 tombstone: %+v ok=%v err=%v", rec, ok, err)
		}
	})
}

func TestDiskEngineConcurrentCRUDRace(t *testing.T) {
	engine := openMemDiskEngine(t, nil, DiskEngineOptions{})
	defer engine.Close()
	if err := engine.CreateCollection(DefaultCollectionOptions("c")); err != nil {
		t.Fatal(err)
	}
	const workers = 8
	const perWorker = 40
	var wg sync.WaitGroup
	ids := make(chan core.DocID, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				data := []byte(strings.Repeat("abcd", (w+i)%50+1))
				id, err := engine.PutDoc("c", nil, data, uint64(w*perWorker+i+1))
				if err != nil {
					t.Errorf("PutDoc: %v", err)
					return
				}
				ids <- id
				rec, ok, err := engine.GetDoc("c", id, SnapshotTS(1<<62))
				if err != nil || !ok || string(rec.Bytes) != string(data) {
					t.Errorf("GetDoc %d: ok=%v len=%d err=%v", id, ok, len(rec.Bytes), err)
					return
				}
				if _, _, err := engine.DocLocator("c", id); err != nil {
					t.Errorf("DocLocator: %v", err)
					return
				}
			}
		}(w)
	}
	// Concurrent readers/scans/stats while writers run.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 30; i++ {
				if err := engine.ScanDocs("c", SnapshotTS(1<<62), func(DocRecord) error { return nil }); err != nil {
					t.Errorf("ScanDocs: %v", err)
					return
				}
				_ = engine.Stats()
				if _, err := engine.ListCollections(); err != nil {
					t.Errorf("ListCollections: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(ids)
	seen := map[core.DocID]bool{}
	for id := range ids {
		if seen[id] {
			t.Fatalf("duplicate DocID %d", id)
		}
		seen[id] = true
	}
	if len(seen) != workers*perWorker {
		t.Fatalf("allocated %d ids, want %d", len(seen), workers*perWorker)
	}
	stats := engine.Stats()
	if stats.Docs != workers*perWorker {
		t.Fatalf("stats docs = %d, want %d", stats.Docs, workers*perWorker)
	}
}
