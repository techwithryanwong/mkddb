package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// DiskEngine is the durable storage engine over the hot tier, LocatorTable and
// HistoryLog head. The node-level WAL lives at <data_dir>/wal (D27); because
// internal/wal imports internal/storage, the WAL open/recovery step enters
// through the injected WALRecoveryHook seam instead of an import.
//
// On-disk layout (ARCHITECTURE.md §3.4):
//
//	<data_dir>/wal/                    node-level WAL (owned by internal/wal)
//	<data_dir>/<db>/<collection>/
//	  manifest.json                    checksummed metadata envelope
//	  locators.dat                     DocID -> Locator table
//	  hot-<width>.dat (+ .crc)
//	  used-<width>.bits
//	  history.NNNNNN.dat
//	  index/                           (index subsystem, M3)
//
// A collection name is either "<collection>" (stored under the default
// database "default") or "<db>.<collection>" (stored under <db>/<collection>).
// All file I/O goes through VFS; writes consult the injected SpaceGuard.
const (
	// DefaultDatabase is the database directory used for unqualified
	// collection names passed through the flat StorageEngine/DocStore API.
	DefaultDatabase = "default"
	// WALDirName is the node-level WAL directory under the data dir.
	WALDirName = "wal"
	// LocatorFileName is the collection's locator table file.
	LocatorFileName = "locators.dat"
)

// DiskEngineOptions injects the VFS, space guard and startup recovery hooks.
type DiskEngineOptions struct {
	VFS           VFS
	SpaceGuard    *SpaceGuard
	WALRecovery   WALRecoveryHook
	IndexRecovery IndexRecoveryHook
	// Encryption enables at-rest encryption for hot-tier pages and warm blocks.
	Encryption *EncryptionOptions
	// Metrics receives storage operation counters/latency histograms.
	Metrics core.Metrics
	// SafeGCTs supplies the oldest active snapshot version for history GC.
	// CompactHistory never reclaims versions at or above this floor.
	SafeGCTs func() uint64
	// MaintenanceThrottle yields between maintenance work units.
	MaintenanceThrottle time.Duration
}

// WALRecoveryHook is invoked once during OpenDiskEngineWithOptions after all
// collection handles are loaded and before index recovery, so the server/txn
// layer can open the node-level WAL and replay committed records into the
// engine. Storage cannot import internal/wal (wal imports storage), making this
// the seam for WAL open + recovery.
type WALRecoveryHook interface {
	RecoverWAL(engine *DiskEngine) error
}

// WALRecoveryFunc adapts a function to WALRecoveryHook.
type WALRecoveryFunc func(engine *DiskEngine) error

// RecoverWAL calls f, treating a nil func as a no-op.
func (f WALRecoveryFunc) RecoverWAL(engine *DiskEngine) error {
	if f == nil {
		return nil
	}
	return f(engine)
}

// IndexRecoveryHook is invoked for each loaded collection after WAL recovery
// (M3-10 implements verify-or-replay-or-rebuild).
type IndexRecoveryHook interface {
	RecoverIndexes(collection string, collectionDir string, manifest *Manifest) error
}

// IndexRecoveryFunc adapts a function to IndexRecoveryHook.
type IndexRecoveryFunc func(collection string, collectionDir string, manifest *Manifest) error

// RecoverIndexes calls f, treating a nil func as a no-op.
func (f IndexRecoveryFunc) RecoverIndexes(collection string, collectionDir string, manifest *Manifest) error {
	if f == nil {
		return nil
	}
	return f(collection, collectionDir, manifest)
}

// DiskEngine implements StorageEngine and DocStore over VFS-backed collection
// directories. Collection DDL and handle lookups are serialized by the engine
// mutex; per-collection state is serialized by a per-collection RWMutex.
// HotTier itself is not goroutine-safe, so every HotTier access happens under
// the collection lock.
type DiskEngine struct {
	cfg        core.Config
	vfs        VFS
	dataDir    string
	guard      *SpaceGuard
	walHook    WALRecoveryHook
	idxHook    IndexRecoveryHook
	warmCache  *PageCache
	encryption *EncryptionOptions
	metrics    core.Metrics

	mu               sync.RWMutex
	collections      map[string]*diskCollection
	nextCollectionID uint64
	lastCheckpoint   core.LSN
	closed           bool

	safeGCTs            func() uint64
	maintenanceThrottle time.Duration
	maintMu             sync.Mutex
	maintScheduler      *MaintenanceScheduler

	batchDepth       atomic.Int32
	batchMu          sync.Mutex
	batchLifecycleMu sync.Mutex
	dirtyCols        map[string]bool
	colBatchDepth    map[string]int
	fastDurability   atomic.Bool
}

// SetFastDurability controls whether hot-tier page writes skip fsyncs
// (durability=fast/ephemeral: OS page cache only).
func (d *DiskEngine) SetFastDurability(v bool) { d.fastDurability.Store(v) }

func (d *DiskEngine) markDirty(coll string) {
	if d.batchDepth.Load() <= 0 {
		return
	}
	d.batchMu.Lock()
	if d.dirtyCols == nil {
		d.dirtyCols = make(map[string]bool)
	}
	d.dirtyCols[coll] = true
	d.batchMu.Unlock()
}

type diskCollection struct {
	engine       *DiskEngine
	name         string
	db           string
	collectionID core.CollectionID
	dir          string
	manifest     *Manifest
	opts         CollectionOptions

	mu               sync.RWMutex
	flushMu          sync.Mutex
	hotMu            sync.RWMutex
	warmMu           sync.RWMutex
	closed           bool
	hot              map[int]*HotTier // keyed by slot width
	locator          *LocatorTable
	history          *HistoryLog
	historyDirty     atomic.Bool
	versionHighWater atomic.Uint64
	warm             *WarmTier
}

func (cp *diskCollection) noteVersion(version uint64) {
	if version == 0 {
		return
	}
	for {
		cur := cp.versionHighWater.Load()
		if version <= cur || cp.versionHighWater.CompareAndSwap(cur, version) {
			return
		}
	}
}

const (
	defaultDiskMode = 0o755
)

// OpenDiskEngine opens or creates the data directory, loads collection
// manifests and collection handles, and invokes WAL recovery (if configured).
func OpenDiskEngine(cfg core.Config) (*DiskEngine, error) {
	return OpenDiskEngineWithOptions(cfg, DiskEngineOptions{})
}

// OpenDiskEngineWithOptions is OpenDiskEngine with VFS/SpaceGuard/recovery
// hook injection.
func OpenDiskEngineWithOptions(cfg core.Config, opts DiskEngineOptions) (*DiskEngine, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	vfs := opts.VFS
	if vfs == nil {
		vfs = DefaultVFS
	}
	dataDir := filepath.Clean(cfg.DataDir)
	if dataDir == "" || dataDir == "." {
		return nil, core.Newf(core.KindValidation, "data dir must not be empty")
	}
	if err := vfs.MkdirAll(dataDir, defaultDiskMode); err != nil {
		return nil, MapStorageError(core.Wrap(core.KindIO, err, "create data directory %q", dataDir))
	}
	walDir := filepath.Join(dataDir, WALDirName)
	if err := vfs.MkdirAll(walDir, 0o700); err != nil {
		return nil, MapStorageError(core.Wrap(core.KindIO, err, "create WAL directory %q", walDir))
	}
	if err := vfs.SyncDir(dataDir); err != nil {
		return nil, MapStorageError(core.Wrap(core.KindIO, err, "sync data directory %q", dataDir))
	}

	guard := opts.SpaceGuard
	if guard == nil && cfg.ReservedDiskBytes > 0 {
		// Only the OS VFS can be probed with the default df-based SpacesGuard.
		if _, ok := vfs.(OSVFS); ok {
			g, err := NewSpaceGuard(dataDir, cfg.ReservedDiskBytes)
			if err != nil {
				return nil, err
			}
			guard = g
		}
	}

	if err := opts.Encryption.validate(); err != nil {
		return nil, err
	}
	engine := &DiskEngine{
		cfg:                 cfg,
		vfs:                 vfs,
		dataDir:             dataDir,
		guard:               guard,
		walHook:             opts.WALRecovery,
		idxHook:             opts.IndexRecovery,
		warmCache:           NewPageCache(max(0, cfg.MemoryBudgetBytes/4)),
		encryption:          opts.Encryption,
		metrics:             opts.Metrics,
		safeGCTs:            opts.SafeGCTs,
		maintenanceThrottle: opts.MaintenanceThrottle,
		collections:         make(map[string]*diskCollection),
		colBatchDepth:       make(map[string]int),
	}
	if err := engine.loadCollections(); err != nil {
		engine.closeAllLocked()
		return nil, err
	}

	if engine.walHook != nil {
		if err := engine.walHook.RecoverWAL(engine); err != nil {
			engine.closeAllLocked()
			return nil, err
		}
	}
	if engine.idxHook != nil {
		names := engine.collectionNames() // engine not closed yet; direct snapshot
		for _, name := range names {
			cp := engine.collections[name]
			if cp == nil {
				continue
			}
			if err := engine.idxHook.RecoverIndexes(name, cp.dir, cp.manifest); err != nil {
				engine.closeAllLocked()
				return nil, err
			}
		}
	}
	return engine, nil
}

func (d *DiskEngine) collectionNames() []string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	names := make([]string, 0, len(d.collections))
	for name := range d.collections {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (d *DiskEngine) loadCollections() error {
	entries, err := d.vfs.ReadDir(d.dataDir)
	if err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "read data directory %q", d.dataDir))
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	var minCheckpoint core.LSN
	haveCheckpoint := false
	for _, dbEntry := range entries {
		if !dbEntry.IsDir() {
			continue
		}
		dbName := dbEntry.Name()
		if dbName == WALDirName || dbName == "tmp" || strings.HasPrefix(dbName, ".") {
			continue
		}
		dbDir := filepath.Join(d.dataDir, dbName)
		collEntries, err := d.vfs.ReadDir(dbDir)
		if err != nil {
			return MapStorageError(core.Wrap(core.KindIO, err, "read database directory %q", dbDir))
		}
		sort.Slice(collEntries, func(i, j int) bool { return collEntries[i].Name() < collEntries[j].Name() })
		for _, collEntry := range collEntries {
			if !collEntry.IsDir() || strings.HasPrefix(collEntry.Name(), ".") {
				continue
			}
			collDir := filepath.Join(dbDir, collEntry.Name())
			m, err := loadManifestVFS(d.vfs, collDir)
			if err != nil {
				return err
			}
			if m == nil {
				// Incomplete create (crash before manifest rename) or orphan:
				// ignore until DDL recovery (M2-17) cleans it up.
				continue
			}
			opts := DefaultCollectionOptions(m.Name)
			if len(m.Options) > 0 {
				if err := json.Unmarshal(m.Options, &opts); err != nil {
					return core.Wrap(core.KindCorrupt, err, "decode options for collection %q", m.Name)
				}
			}
			opts.Name = m.Name
			opts, err = normalizeCollectionOptions(opts)
			if err != nil {
				return err
			}
			wantDB, wantColl, err := splitCollectionName(m.Name)
			if err != nil {
				return err
			}
			if filepath.Clean(filepath.Join(d.dataDir, wantDB, wantColl)) != filepath.Clean(collDir) {
				return core.Newf(core.KindCorrupt, "manifest collection %q does not match directory %q", m.Name, collDir)
			}
			if _, dup := d.collections[m.Name]; dup {
				return core.Newf(core.KindCorrupt, "duplicate collection manifest %q", m.Name)
			}
			cp, err := d.newDiskCollection(m, opts, collDir)
			if err != nil {
				return err
			}
			d.collections[m.Name] = cp
			if m.CollectionID > d.nextCollectionID {
				d.nextCollectionID = m.CollectionID
			}
			if !haveCheckpoint || m.CheckpointLSN < minCheckpoint {
				minCheckpoint = m.CheckpointLSN
				haveCheckpoint = true
			}
		}
	}
	if haveCheckpoint {
		d.lastCheckpoint = minCheckpoint
	}
	return nil
}

func (d *DiskEngine) newDiskCollection(m *Manifest, opts CollectionOptions, dir string) (*diskCollection, error) {
	db, _, err := splitCollectionName(opts.Name)
	if err != nil {
		return nil, err
	}
	cp := &diskCollection{
		engine:       d,
		name:         opts.Name,
		db:           db,
		collectionID: core.CollectionID(m.CollectionID),
		dir:          dir,
		manifest:     m,
		opts:         opts,
		hot:          make(map[int]*HotTier),
	}
	cp.versionHighWater.Store(m.DocVersionHighWater)
	budget := d.cfg.MemoryBudgetBytes / 16
	if budget <= 0 || budget > defaultLocatorCacheBytes {
		budget = defaultLocatorCacheBytes
	}
	if budget < int64(locatorCacheShards*LocatorRecordSize) {
		budget = int64(locatorCacheShards * LocatorRecordSize)
	}
	locator, err := OpenLocatorTableWithCache(d.vfs, filepath.Join(dir, LocatorFileName), budget)
	if err != nil {
		return nil, err
	}
	cp.locator = locator
	history, err := OpenHistoryLogWithVFS(d.vfs, dir)
	if err == nil {
		history.noSync = &d.fastDurability
	}
	if err != nil {
		_ = locator.Close()
		return nil, err
	}
	cp.history = history
	if _, err := d.vfs.Stat(filepath.Join(dir, "warm")); err == nil {
		if err := cp.openWarmLocked(); err != nil {
			_ = cp.closeHandlesLocked()
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		_ = cp.closeHandlesLocked()
		return nil, MapStorageError(err)
	}
	entries, err := d.vfs.ReadDir(dir)
	if err != nil {
		_ = history.Close()
		_ = locator.Close()
		return nil, MapStorageError(core.Wrap(core.KindIO, err, "read collection directory %q", dir))
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		width, ok := parseHotFileName(e.Name())
		if !ok {
			continue
		}
		t, err := OpenHotTier(filepath.Join(dir, e.Name()), SizeClass{Width: width}, HotTierOptions{VFS: d.vfs, Cache: d.warmCache, Encryption: d.encryption})
		if err != nil {
			cp.closeHandlesLocked()
			return nil, err
		}
		t.noSync = &d.fastDurability
		cp.hot[width] = t
	}
	if err := cp.resumeCompactionLocked(); err != nil {
		_ = cp.closeHandlesLocked()
		return nil, err
	}
	return cp, nil
}

func parseHotFileName(name string) (int, bool) {
	if !strings.HasPrefix(name, "hot-") || !strings.HasSuffix(name, ".dat") {
		return 0, false
	}
	mid := name[len("hot-") : len(name)-len(".dat")]
	width, err := strconv.Atoi(mid)
	if err != nil {
		return 0, false
	}
	for _, w := range SizeClasses {
		if w == width {
			return width, true
		}
	}
	return 0, false
}

func validSizeClassWidth(width int) bool {
	for _, w := range SizeClasses {
		if w == width {
			return true
		}
	}
	return false
}

func classIndexForWidth(width int) (int, bool) {
	for i, w := range SizeClasses {
		if w == width {
			return i, true
		}
	}
	return 0, false
}

// CollectionDir returns the on-disk directory for collection name.
func (d *DiskEngine) CollectionDir(name string) (string, error) {
	db, coll, err := splitCollectionName(name)
	if err != nil {
		return "", err
	}
	return filepath.Join(d.dataDir, db, coll), nil
}

// DataDir returns the engine's data directory.
func (d *DiskEngine) DataDir() string { return d.dataDir }

// WALDir returns the node-level WAL directory (<data_dir>/wal).
func (d *DiskEngine) WALDir() string { return filepath.Join(d.dataDir, WALDirName) }

// SpaceGuard returns the injected SpaceGuard, or nil when writes are not
// guarded (Memory VFS/tests).
func (d *DiskEngine) SpaceGuard() *SpaceGuard { return d.guard }

func (d *DiskEngine) reserve(n int64) (func(), error) {
	if d.guard == nil || n <= 0 {
		return func() {}, nil
	}
	if err := d.guard.Reserve(n); err != nil {
		return nil, err
	}
	return func() { d.guard.Release(n) }, nil
}

func (d *DiskEngine) getCollection(name string) (*diskCollection, error) {
	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return nil, core.Newf(core.KindIO, "disk engine is closed")
	}
	cp := d.collections[name]
	d.mu.RUnlock()
	if cp == nil {
		return nil, core.Newf(core.KindNotFound, "collection %q not found", name).WithCollection(name)
	}
	return cp, nil
}

func (d *DiskEngine) hotTierLocked(cp *diskCollection, width int, create bool) (*HotTier, error) {
	if width <= 0 || !validSizeClassWidth(width) {
		return nil, core.Newf(core.KindValidation, "invalid hot tier class %d", width)
	}
	cp.hotMu.RLock()
	t := cp.hot[width]
	cp.hotMu.RUnlock()
	if t != nil {
		return t, nil
	}
	if !create {
		return nil, core.Newf(core.KindCorrupt, "collection %q is missing hot tier file for class %d", cp.name, width)
	}
	cp.hotMu.Lock()
	defer cp.hotMu.Unlock()
	if t := cp.hot[width]; t != nil {
		return t, nil
	}
	path := filepath.Join(cp.dir, fmt.Sprintf("hot-%d.dat", width))
	t, err := OpenHotTier(path, SizeClass{Width: width}, HotTierOptions{VFS: d.vfs, Cache: d.warmCache, Encryption: d.encryption})
	if err != nil {
		return nil, err
	}
	t.noSync = &d.fastDurability
	d.batchMu.Lock()
	active := d.batchDepth.Load() > 0 || d.colBatchDepth[cp.name] > 0
	d.batchMu.Unlock()
	if active {
		t.beginBatch()
	}
	cp.hot[width] = t
	return t, nil
}

func splitCollectionName(name string) (db, coll string, err error) {
	if strings.TrimSpace(name) == "" {
		return "", "", core.Newf(core.KindValidation, "collection name must not be empty")
	}
	db, coll = DefaultDatabase, name
	if i := strings.IndexByte(name, '.'); i >= 0 {
		db, coll = name[:i], name[i+1:]
	}
	if !validPathSegment(db) || !validPathSegment(coll) {
		return "", "", core.Newf(core.KindValidation, "invalid collection name %q", name)
	}
	return db, coll, nil
}

func validPathSegment(seg string) bool {
	if seg == "" || seg == "." || seg == ".." || len(seg) > core.MaxCollectionNameBytes {
		return false
	}
	for i := 0; i < len(seg); i++ {
		switch seg[i] {
		case '/', '\\', 0:
			return false
		}
	}
	return true
}

func normalizeCollectionOptions(opts CollectionOptions) (CollectionOptions, error) {
	if strings.TrimSpace(opts.Name) == "" {
		return CollectionOptions{}, core.Newf(core.KindValidation, "collection name must not be empty")
	}
	if _, _, err := splitCollectionName(opts.Name); err != nil {
		return CollectionOptions{}, err
	}
	def := DefaultCollectionOptions(opts.Name)
	if opts.HotMaxBytes == 0 {
		opts.HotMaxBytes = def.HotMaxBytes
	}
	if opts.DocMaxBytes == 0 {
		opts.DocMaxBytes = def.DocMaxBytes
	}
	if opts.Durability == "" {
		opts.Durability = def.Durability
	}
	if opts.HotMaxBytes < 0 || opts.DocMaxBytes < 0 {
		return CollectionOptions{}, core.Newf(core.KindValidation, "collection size limits must be >= 0")
	}
	if opts.HotMaxBytes > opts.DocMaxBytes {
		return CollectionOptions{}, core.Newf(core.KindValidation, "hot_max_bytes (%d) must be <= doc_max_bytes (%d)", opts.HotMaxBytes, opts.DocMaxBytes)
	}
	if opts.DocMaxBytes > core.MaxDocumentBytes {
		return CollectionOptions{}, core.Newf(core.KindValidation, "doc_max_bytes (%d) must be <= %d", opts.DocMaxBytes, core.MaxDocumentBytes)
	}
	if !opts.Durability.Valid() {
		return CollectionOptions{}, core.Newf(core.KindValidation, "invalid durability level %q", string(opts.Durability))
	}
	return opts, nil
}

// CreateCollection creates the collection directory, manifest and metadata
// files. Creating an existing collection is a no-op (matching MemEngine).
func (d *DiskEngine) CreateCollection(opts CollectionOptions) error {
	opts, err := normalizeCollectionOptions(opts)
	if err != nil {
		return err
	}
	db, coll, err := splitCollectionName(opts.Name)
	if err != nil {
		return err
	}
	dir := filepath.Join(d.dataDir, db, coll)

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return core.Newf(core.KindIO, "disk engine is closed")
	}
	if _, exists := d.collections[opts.Name]; exists {
		return nil
	}
	release, err := d.reserve(16 * 1024)
	if err != nil {
		return err
	}
	defer release()

	// Verify there is no stray manifest for this name that was not loaded.
	if m, err := loadManifestVFS(d.vfs, dir); err != nil {
		return err
	} else if m != nil {
		return core.Newf(core.KindValidation, "collection %q already exists on disk", opts.Name)
	}
	if err := d.vfs.MkdirAll(dir, defaultDiskMode); err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "create collection directory %q", dir))
	}
	dbDir := filepath.Join(d.dataDir, db)
	if err := d.vfs.SyncDir(dbDir); err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "sync database directory %q", dbDir))
	}
	if err := d.vfs.SyncDir(d.dataDir); err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "sync data directory %q", d.dataDir))
	}
	optionsJSON, err := json.Marshal(opts)
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode collection options")
	}
	id := d.nextCollectionID + 1
	if id == 0 {
		id = 1
	}
	m := &Manifest{
		FormatVersion: ManifestFormatVersion,
		CollectionID:  id,
		Name:          opts.Name,
		Options:       optionsJSON,
		CatalogEpoch:  1,
	}
	cp, err := d.newDiskCollection(m, opts, dir)
	if err != nil {
		_ = removeTreeVFS(d.vfs, dir)
		return err
	}
	// Persist the manifest last so a crash mid-create leaves only an orphan
	// directory (ignored on open) rather than a visible half-collection.
	if err := storeManifestVFS(d.vfs, dir, m); err != nil {
		cp.closeHandlesLocked()
		_ = removeTreeVFS(d.vfs, dir)
		return err
	}
	d.nextCollectionID = id
	d.collections[opts.Name] = cp
	return nil
}

// DropCollection closes and removes a collection directory. Dropping a missing
// collection is a no-op (matching MemEngine).
func (d *DiskEngine) DropCollection(name string) error {
	db, coll, err := splitCollectionName(name)
	if err != nil {
		return err
	}
	dir := filepath.Join(d.dataDir, db, coll)

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return core.Newf(core.KindIO, "disk engine is closed")
	}
	cp := d.collections[name]
	if cp == nil {
		return nil
	}
	delete(d.collections, name)
	cp.flushMu.Lock()
	defer cp.flushMu.Unlock()
	cp.mu.Lock()
	defer cp.mu.Unlock()
	cp.closed = true
	closeErr := cp.closeHandlesLocked()
	// Remove the manifest first so a crash mid-drop never leaves a manifest
	// pointing at deleted data files.
	rmErr := removeIfExists(d.vfs, ManifestPath(dir))
	rmErr = errors.Join(rmErr, removeTreeVFS(d.vfs, dir))
	dbDir := filepath.Join(d.dataDir, db)
	if entries, err := d.vfs.ReadDir(dbDir); err == nil && len(entries) == 0 {
		_ = d.vfs.Remove(dbDir)
		_ = d.vfs.SyncDir(d.dataDir)
	}
	return errors.Join(closeErr, rmErr)
}

// ListCollections returns the sorted collection names.
func (d *DiskEngine) ListCollections() ([]string, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return nil, core.Newf(core.KindIO, "disk engine is closed")
	}
	out := make([]string, 0, len(d.collections))
	for name := range d.collections {
		out = append(out, name)
	}
	sort.Strings(out)
	return out, nil
}

// CollectionExists reports whether a collection is open in the engine.
func (d *DiskEngine) CollectionExists(name string) (bool, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return false, core.Newf(core.KindIO, "disk engine is closed")
	}
	_, ok := d.collections[name]
	return ok, nil
}

// --- low-level slot operations (StorageEngine) ---

// SlotID encoding for DiskEngine: the high byte is the size-class index in
// SizeClasses and the low 56 bits are the slot number in that class file.
const (
	slotIDClassShift = 56
	slotIDSlotMask   = uint64(1)<<slotIDClassShift - 1
)

func encodeSlotID(classIdx int, slot uint64) SlotID {
	return SlotID(uint64(classIdx)<<slotIDClassShift | (slot & slotIDSlotMask))
}

func decodeSlotID(id SlotID) (classIdx int, slot uint64, err error) {
	v := uint64(id)
	classIdx = int(v >> slotIDClassShift)
	if classIdx < 0 || classIdx >= len(SizeClasses) {
		return 0, 0, core.Newf(core.KindValidation, "invalid slot id %d: class index %d out of range", id, classIdx)
	}
	return classIdx, v & slotIDSlotMask, nil
}

// Get reads the current payload of slot (snapshot is ignored at this low
// level; DocStore implements MVCC snapshot reads).
func (d *DiskEngine) Get(coll string, slot SlotID, _ SnapshotTS) ([]byte, bool, error) {
	cp, err := d.getCollection(coll)
	if err != nil {
		return nil, false, err
	}
	idx, slotNum, err := decodeSlotID(slot)
	if err != nil {
		return nil, false, err
	}
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	if cp.closed {
		return nil, false, core.Newf(core.KindNotFound, "collection %q is closed", coll)
	}
	width := SizeClasses[idx]
	cp.hotMu.RLock()
	tier, ok := cp.hot[width]
	cp.hotMu.RUnlock()
	if !ok {
		return nil, false, nil
	}
	data, live, err := tier.ReadSlot(slotNum)
	if err != nil || !live {
		return nil, false, err
	}
	return append([]byte(nil), data...), true, nil
}

// Put allocates a new slot (slot == nil) or replaces an existing slot. Growing
// past the slot's class relocates to a new class and tombstones the old slot.
func (d *DiskEngine) Put(coll string, slot *SlotID, data []byte) (SlotID, error) {
	cp, err := d.getCollection(coll)
	if err != nil {
		return 0, err
	}
	if err := validateDocumentSize(cp.opts, len(data)); err != nil {
		return 0, err
	}
	cp.mu.Lock()
	defer cp.mu.Unlock()
	if cp.closed {
		return 0, core.Newf(core.KindNotFound, "collection %q is closed", coll)
	}
	reserveBytes := int64(len(data)) + SlotHeaderBytes + PageSize
	if class, ok := SizeClassForLen(len(data)); ok {
		reserveBytes = int64(class.Width) + PageSize
	}
	release, err := d.reserve(reserveBytes)
	if err != nil {
		return 0, err
	}
	defer release()

	if slot == nil {
		class, ok := SizeClassForLen(len(data))
		if !ok {
			return 0, oversizeError(len(data), cp.opts.HotMaxBytes)
		}
		tier, err := d.hotTierLocked(cp, class.Width, true)
		if err != nil {
			return 0, err
		}
		slotNum, err := tier.WriteSlotWithHeader(nil, SlotHeader{Status: SlotLive}, data)
		if err != nil {
			return 0, err
		}
		idx, _ := classIndexForWidth(class.Width)
		return encodeSlotID(idx, slotNum), nil
	}

	idx, oldSlot, err := decodeSlotID(*slot)
	if err != nil {
		return 0, err
	}
	oldWidth := SizeClasses[idx]
	oldTier, ok := cp.hot[oldWidth]
	if !ok {
		return 0, core.Newf(core.KindNotFound, "slot %d has no hot tier file", oldSlot)
	}
	if len(data) <= oldWidth-SlotHeaderBytes {
		if _, err := oldTier.WriteSlot(&oldSlot, data); err != nil {
			return 0, err
		}
		return encodeSlotID(idx, oldSlot), nil
	}
	// Grow: allocate in the right class and tombstone the old slot.
	class, ok := SizeClassForLen(len(data))
	if !ok {
		return 0, oversizeError(len(data), cp.opts.HotMaxBytes)
	}
	tier, err := d.hotTierLocked(cp, class.Width, true)
	if err != nil {
		return 0, err
	}
	newSlot, err := tier.WriteSlotWithHeader(nil, SlotHeader{Status: SlotLive}, data)
	if err != nil {
		return 0, err
	}
	if _, err := oldTier.DeleteSlot(oldSlot); err != nil {
		return 0, err
	}
	newIdx, _ := classIndexForWidth(class.Width)
	return encodeSlotID(newIdx, newSlot), nil
}

// Delete deletes a document slot, returning whether it was live.
func (d *DiskEngine) Delete(coll string, slot SlotID) (bool, error) {
	cp, err := d.getCollection(coll)
	if err != nil {
		return false, err
	}
	idx, slotNum, err := decodeSlotID(slot)
	if err != nil {
		return false, err
	}
	cp.mu.Lock()
	defer cp.mu.Unlock()
	if cp.closed {
		return false, core.Newf(core.KindNotFound, "collection %q is closed", coll)
	}
	tier, ok := cp.hot[SizeClasses[idx]]
	if !ok {
		return false, nil
	}
	return tier.DeleteSlot(slotNum)
}

// Scan returns all live low-level slot documents in class/slot order.
func (d *DiskEngine) Scan(coll string, _ SnapshotTS) ([]SlotDoc, error) {
	cp, err := d.getCollection(coll)
	if err != nil {
		return nil, err
	}
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	if cp.closed {
		return nil, core.Newf(core.KindNotFound, "collection %q is closed", coll)
	}
	out := make([]SlotDoc, 0)
	for idx, width := range SizeClasses {
		cp.hotMu.RLock()
		tier, ok := cp.hot[width]
		cp.hotMu.RUnlock()
		if !ok {
			continue
		}
		if err := tier.ScanSlots(func(slot uint64, header SlotHeader, payload []byte) error {
			if header.Status != SlotLive {
				return nil
			}
			cp := make([]byte, len(payload))
			copy(cp, payload)
			out = append(out, SlotDoc{Slot: encodeSlotID(idx, slot), Bytes: cp})
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// --- checkpoint / flush integration ---

func (d *DiskEngine) collectionSnapshot() ([]*diskCollection, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return nil, core.Newf(core.KindIO, "disk engine is closed")
	}
	cps := make([]*diskCollection, 0, len(d.collections))
	for _, cp := range d.collections {
		cps = append(cps, cp)
	}
	sort.Slice(cps, func(i, j int) bool { return cps[i].name < cps[j].name })
	return cps, nil
}

func (cp *diskCollection) flush(lsn *core.LSN) error {
	cp.flushMu.Lock()
	defer cp.flushMu.Unlock()
	cp.mu.RLock()
	if cp.closed {
		cp.mu.RUnlock()
		return nil
	}
	hot := make([]*HotTier, 0, len(cp.hot))
	for _, t := range cp.hot {
		if t != nil {
			hot = append(hot, t)
		}
	}
	locator := cp.locator
	history := cp.history
	manifest := *cp.manifest
	cp.mu.RUnlock()

	// Sync file contents without holding cp.mu so foreground reads/writes can
	// continue; durability of mutations newer than the checkpoint target is
	// covered by the WAL.
	var errs []error
	for _, t := range hot {
		if err := t.Sync(); err != nil {
			errs = append(errs, err)
		}
	}
	if locator != nil && !cp.engine.fastDurability.Load() {
		if err := locator.Sync(); err != nil {
			errs = append(errs, err)
		}
	}
	if history != nil {
		if err := history.Sync(); err != nil {
			errs = append(errs, err)
		}
	}

	cp.mu.RLock()
	if cp.closed {
		cp.mu.RUnlock()
		return errors.Join(errs...)
	}
	updated := manifest
	updated.Files = cp.engine.manifestFilesLocked(cp)
	if cp.history != nil {
		updated.HistoryStartVersion = cp.history.HistoryStartVersion()
	}
	updated.DocVersionHighWater = cp.versionHighWater.Load()
	cp.mu.RUnlock()
	if lsn != nil && *lsn > updated.CheckpointLSN {
		updated.CheckpointLSN = *lsn
	}
	if err := storeManifestVFSWithSync(cp.engine.vfs, cp.dir, &updated, !cp.engine.fastDurability.Load()); err != nil {
		errs = append(errs, err)
	} else {
		cp.mu.Lock()
		if !cp.closed {
			cp.manifest = &updated
		}
		cp.mu.Unlock()
	}
	return errors.Join(errs...)
}

// flushLocked is the legacy flush path for callers that already hold cp.mu.
func (cp *diskCollection) flushLocked(lsn *core.LSN) error {
	if cp.closed {
		return nil
	}
	var errs []error
	for _, width := range SizeClasses {
		if t, ok := cp.hot[width]; ok {
			if err := t.Sync(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	if cp.locator != nil && !cp.engine.fastDurability.Load() {
		if err := cp.locator.Sync(); err != nil {
			errs = append(errs, err)
		}
	}
	if cp.history != nil {
		if err := cp.history.Sync(); err != nil {
			errs = append(errs, err)
		}
	}
	updated := *cp.manifest
	updated.Files = cp.engine.manifestFilesLocked(cp)
	if cp.history != nil {
		updated.HistoryStartVersion = cp.history.HistoryStartVersion()
	}
	updated.DocVersionHighWater = cp.versionHighWater.Load()
	if lsn != nil && *lsn > updated.CheckpointLSN {
		updated.CheckpointLSN = *lsn
	}
	if err := storeManifestVFSWithSync(cp.engine.vfs, cp.dir, &updated, !cp.engine.fastDurability.Load()); err != nil {
		errs = append(errs, err)
	} else {
		cp.manifest = &updated
	}
	return errors.Join(errs...)
}

func (d *DiskEngine) manifestFilesLocked(cp *diskCollection) []ManifestFile {
	entries, err := d.vfs.ReadDir(cp.dir)
	if err != nil {
		return nil
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		names = append(names, e.Name())
	}
	sort.Strings(names)
	files := make([]ManifestFile, 0, len(names))
	for _, name := range names {
		kind := ""
		switch {
		case strings.HasPrefix(name, "hot-") && strings.HasSuffix(name, ".dat"):
			kind = "hot"
		case strings.HasPrefix(name, "history.") && strings.HasSuffix(name, ".dat"):
			kind = "history"
		case name == LocatorFileName:
			kind = "locator"
		default:
			continue
		}
		fi, err := d.vfs.Stat(filepath.Join(cp.dir, name))
		if err != nil {
			continue
		}
		files = append(files, ManifestFile{Kind: kind, Name: name, SizeBytes: fi.Size(), Path: name})
	}
	if cp.warm != nil {
		if entries, err := d.vfs.ReadDir(filepath.Join(cp.dir, "warm")); err == nil {
			for _, entry := range entries {
				name := entry.Name()
				if entry.IsDir() || !strings.HasPrefix(name, "warm-") ||
					!(strings.HasSuffix(name, ".blk") || strings.HasSuffix(name, ".blk.version")) {
					continue
				}
				rel := filepath.Join("warm", name)
				if info, err := d.vfs.Stat(filepath.Join(cp.dir, rel)); err == nil {
					files = append(files, ManifestFile{Kind: "warm", Name: name, Path: rel, SizeBytes: info.Size()})
				}
			}
			sort.Slice(files, func(i, j int) bool { return files[i].Path < files[j].Path })
		}
	}
	return files
}

// Flush syncs every collection's tiers/locator/history and persists its
// manifest (file inventory + history start version).
// BeginWriteBatchFor starts a batched mutation window scoped to one collection.
// Different collections can run write batches concurrently.
func (d *DiskEngine) BeginWriteBatchFor(name string) {
	d.batchLifecycleMu.Lock()
	defer d.batchLifecycleMu.Unlock()
	d.batchMu.Lock()
	d.colBatchDepth[name]++
	first := d.colBatchDepth[name] == 1
	d.batchMu.Unlock()
	if !first {
		return
	}
	cp, err := d.getCollection(name)
	if err != nil {
		return
	}
	cp.mu.Lock()
	if cp.history != nil {
		cp.history.SetDeferSync(!d.fastDurability.Load())
	}
	if cp.locator != nil {
		cp.locator.BeginBatch()
	}
	for _, t := range cp.hot {
		t.beginBatch()
	}
	cp.mu.Unlock()
}

// EndWriteBatchFor finishes a one-collection write batch. When noSync is true
// (durability=fast), file syncs are skipped while undo state is cleared.
func (d *DiskEngine) EndWriteBatchFor(name string, noSync bool) error {
	d.batchLifecycleMu.Lock()
	defer d.batchLifecycleMu.Unlock()
	d.batchMu.Lock()
	if d.colBatchDepth[name] <= 0 {
		d.batchMu.Unlock()
		return core.Newf(core.KindInternal, "EndWriteBatchFor called without BeginWriteBatchFor")
	}
	d.colBatchDepth[name]--
	last := d.colBatchDepth[name] == 0
	d.batchMu.Unlock()
	if !last {
		return nil
	}
	cp, err := d.getCollection(name)
	if err != nil {
		return nil
	}
	cp.mu.Lock()
	defer cp.mu.Unlock()
	var errs error
	touched := false
	var syncedTiers []*HotTier
	for _, t := range cp.hot {
		if t.dirty.Swap(false) {
			touched = true
			syncedTiers = append(syncedTiers, t)
		}
	}
	if !noSync {
		// Durability ordering: sync the batch undo image before fsyncing the
		// data/CRC/bitmap files it protects.
		for _, t := range syncedTiers {
			errs = errors.Join(errs, t.syncBatchUndo())
		}
		for _, t := range syncedTiers {
			errs = errors.Join(errs, t.Sync())
		}
		if cp.historyDirty.Swap(false) && cp.history != nil {
			errs = errors.Join(errs, cp.history.Sync())
		}
		if touched && cp.locator != nil {
			errs = errors.Join(errs, cp.locator.Sync())
		}
	}
	if cp.locator != nil {
		errs = errors.Join(errs, cp.locator.EndBatch())
	}
	for _, t := range cp.hot {
		errs = errors.Join(errs, t.endBatch())
	}
	if cp.history != nil {
		cp.history.SetDeferSync(false)
	}
	return errs
}

// BeginWriteBatch starts a batched mutation window. Hot-tier page images are
// journaled once per touched pre-existing page for the whole window instead of
// once per document, which removes per-document undo fsyncs from bulk inserts.
// EndWriteBatch syncs data and locator files before clearing the batch undo.
func (d *DiskEngine) BeginWriteBatch() {
	if d.batchDepth.Add(1) > 1 {
		return
	}
	d.batchMu.Lock()
	d.dirtyCols = make(map[string]bool)
	d.batchMu.Unlock()
	d.mu.RLock()
	cps := make([]*diskCollection, 0, len(d.collections))
	for _, cp := range d.collections {
		cps = append(cps, cp)
	}
	d.mu.RUnlock()
	for _, cp := range cps {
		cp.mu.Lock()
		for _, t := range cp.hot {
			t.beginBatch()
		}
		cp.mu.Unlock()
	}
}

// EndWriteBatchNoSync finishes the outermost batch without syncing files to
// stable storage (durability=fast / ephemeral: OS page cache only).
func (d *DiskEngine) EndWriteBatchNoSync() error {
	depth := d.batchDepth.Add(-1)
	if depth > 0 {
		return nil
	}
	if depth < 0 {
		d.batchDepth.Store(0)
		return core.Newf(core.KindInternal, "EndWriteBatch called without BeginWriteBatch")
	}
	d.batchMu.Lock()
	d.dirtyCols = make(map[string]bool)
	d.batchMu.Unlock()
	d.mu.RLock()
	cps := make([]*diskCollection, 0, len(d.collections))
	for _, cp := range d.collections {
		cps = append(cps, cp)
	}
	d.mu.RUnlock()
	var err error
	for _, cp := range cps {
		cp.mu.Lock()
		for _, t := range cp.hot {
			t.dirty.Store(false)
			err = errors.Join(err, t.endBatch())
		}
		cp.mu.Unlock()
	}
	return err
}

// EndWriteBatch finishes the outermost batch started by BeginWriteBatch.
func (d *DiskEngine) EndWriteBatch() error {
	depth := d.batchDepth.Add(-1)
	if depth > 0 {
		return nil
	}
	if depth < 0 {
		d.batchDepth.Store(0)
		return core.Newf(core.KindInternal, "EndWriteBatch called without BeginWriteBatch")
	}
	d.batchMu.Lock()
	dirty := d.dirtyCols
	d.dirtyCols = make(map[string]bool)
	d.batchMu.Unlock()
	d.mu.RLock()
	cps := make([]*diskCollection, 0, len(d.collections))
	for _, cp := range d.collections {
		cps = append(cps, cp)
	}
	d.mu.RUnlock()
	var err error
	for _, cp := range cps {
		if !dirty[cp.name] {
			continue
		}
		cp.mu.Lock()
		touched := false
		for _, t := range cp.hot {
			if t.dirty.Swap(false) {
				touched = true
				err = errors.Join(err, t.Sync())
			}
		}
		if touched && cp.locator != nil {
			err = errors.Join(err, cp.locator.Sync())
		}
		for _, t := range cp.hot {
			err = errors.Join(err, t.endBatch())
		}
		cp.mu.Unlock()
	}
	return err
}

func (d *DiskEngine) Flush() error {
	cps, err := d.collectionSnapshot()
	if err != nil {
		return err
	}
	var errs []error
	for _, cp := range cps {
		errs = append(errs, cp.flush(nil))
	}
	return errors.Join(errs...)
}

// FlushUpTo flushes every collection and persists lsn as each collection
// manifest's checkpoint_lsn. It is the storage side of the checkpoint
// coordinator (M1-15). Node-level WAL segment deletion (M1-25) must use
// MinCollectionCheckpoint/LastCheckpoint so a lagging collection retains the
// segments it still needs.
func (d *DiskEngine) FlushUpTo(lsn core.LSN) error {
	cps, err := d.collectionSnapshot()
	if err != nil {
		return err
	}
	var errs []error
	for _, cp := range cps {
		target := lsn
		errs = append(errs, cp.flush(&target))
	}
	// Even on a partial failure, track the minimum persisted checkpoint so
	// WAL retention never advances past a lagging collection.
	minCP := d.MinCollectionCheckpoint()
	d.mu.Lock()
	if !d.closed {
		if len(cps) == 0 {
			if lsn > d.lastCheckpoint {
				d.lastCheckpoint = lsn
			}
		} else {
			d.lastCheckpoint = minCP
		}
	}
	d.mu.Unlock()
	return errors.Join(errs...)
}

// FlushCollectionUpTo flushes one collection and advances only its manifest
// checkpoint_lsn. Other collections may lag; global WAL pruning uses the
// minimum across all collection manifests.
func (d *DiskEngine) FlushCollectionUpTo(name string, lsn core.LSN) error {
	cp, err := d.getCollection(name)
	if err != nil {
		return err
	}
	cp.mu.RLock()
	closed := cp.closed
	cp.mu.RUnlock()
	if closed {
		return core.Newf(core.KindNotFound, "collection %q is closed", name).WithCollection(name)
	}
	target := lsn
	return cp.flush(&target)
}

// LastCheckpoint returns the highest LSN durably persisted in every loaded
// collection manifest (the minimum per-collection checkpoint_lsn). It is zero
// when a collection has never checkpointed or when no collection has persisted
// a checkpoint.
func (d *DiskEngine) LastCheckpoint() core.LSN {
	cps, err := d.collectionSnapshot()
	if err != nil {
		return 0
	}
	if len(cps) == 0 {
		d.mu.RLock()
		defer d.mu.RUnlock()
		if d.closed {
			return 0
		}
		return d.lastCheckpoint
	}
	var minCP core.LSN
	first := true
	for _, cp := range cps {
		cp.mu.RLock()
		var v core.LSN
		if cp.manifest != nil {
			v = cp.manifest.CheckpointLSN
		}
		cp.mu.RUnlock()
		if first || v < minCP {
			minCP = v
			first = false
		}
	}
	return minCP
}

// CollectionID returns the durable collection id for name.
func (d *DiskEngine) CollectionID(name string) (core.CollectionID, error) {
	cp, err := d.getCollection(name)
	if err != nil {
		return 0, err
	}
	return cp.collectionID, nil
}

// CollectionNameByID resolves a collection id from the collection manifests.
func (d *DiskEngine) CollectionNameByID(id core.CollectionID) (string, bool) {
	cps, err := d.collectionSnapshot()
	if err != nil {
		return "", false
	}
	for _, cp := range cps {
		if cp.collectionID == id {
			return cp.name, true
		}
	}
	return "", false
}

// CollectionCheckpoints returns a snapshot of every collection's persisted
// manifest checkpoint_lsn.
func (d *DiskEngine) CollectionCheckpoints() map[string]core.LSN {
	out := make(map[string]core.LSN)
	cps, err := d.collectionSnapshot()
	if err != nil {
		return out
	}
	for _, cp := range cps {
		cp.mu.RLock()
		if !cp.closed && cp.manifest != nil {
			out[cp.name] = cp.manifest.CheckpointLSN
		}
		cp.mu.RUnlock()
	}
	return out
}

// CollectionCheckpoint returns one collection's persisted manifest checkpoint.
func (d *DiskEngine) CollectionCheckpoint(name string) (core.LSN, error) {
	cp, err := d.getCollection(name)
	if err != nil {
		return 0, err
	}
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	if cp.closed {
		return 0, core.Newf(core.KindNotFound, "collection %q is closed", name).WithCollection(name)
	}
	if cp.manifest == nil {
		return 0, nil
	}
	return cp.manifest.CheckpointLSN, nil
}

// MinCollectionCheckpoint returns the lowest manifest checkpoint_lsn among
// all loaded collections. A zero result means at least one collection (or the
// absence of collections) cannot safely cover any WAL segment.
func (d *DiskEngine) MinCollectionCheckpoint() core.LSN {
	checkpoints := d.CollectionCheckpoints()
	if len(checkpoints) == 0 {
		return 0
	}
	var minCP core.LSN
	first := true
	for _, v := range checkpoints {
		if first || v < minCP {
			minCP = v
			first = false
		}
	}
	return minCP
}

// Stats reports collection/doc/byte counters for the engine.
func (d *DiskEngine) Stats() EngineStats {
	cps, err := d.collectionSnapshot()
	if err != nil {
		return EngineStats{}
	}
	stats := EngineStats{Collections: uint64(len(cps))}
	for _, cp := range cps {
		cp.mu.RLock()
		if !cp.closed {
			cp.hotMu.RLock()
			tiers := make([]*HotTier, 0, len(cp.hot))
			for _, width := range SizeClasses {
				if tier, ok := cp.hot[width]; ok {
					tiers = append(tiers, tier)
				}
			}
			cp.hotMu.RUnlock()
			for _, tier := range tiers {
				_ = tier.ScanSlots(func(_ uint64, header SlotHeader, _ []byte) error {
					if header.Status == SlotLive {
						stats.Docs++
						stats.HotBytes += uint64(header.PayloadLen)
					}
					return nil
				})
			}
			if cp.warm != nil {
				cp.warm.mu.RLock()
				for _, block := range cp.warm.blocks {
					stats.WarmBytes += uint64(block.meta.CompressedLen)
				}
				cp.warm.mu.RUnlock()
				for pos := uint64(1); pos <= cp.locator.Slots(); pos++ {
					if loc, ok, _ := cp.locator.Lookup(core.DocID(pos)); ok && loc.Tier == TierWarm {
						stats.Docs++
					}
				}
			}
		}
		cp.mu.RUnlock()
	}
	if entries, err := d.vfs.ReadDir(d.WALDir()); err == nil {
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			if fi, err := d.vfs.Stat(filepath.Join(d.WALDir(), e.Name())); err == nil {
				stats.WALBytes += uint64(fi.Size())
			}
		}
	}
	return stats
}

// Close flushes and closes all collection handles. It is idempotent.
func (d *DiskEngine) Close() error {
	d.StopMaintenance()
	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return nil
	}
	d.mu.RUnlock()
	var errs []error
	errs = append(errs, d.Flush())
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return errors.Join(errs...)
	}
	d.closed = true
	for name, cp := range d.collections {
		cp.flushMu.Lock()
		cp.mu.Lock()
		if !cp.closed {
			cp.closed = true
			errs = append(errs, cp.closeHandlesLocked())
		}
		cp.mu.Unlock()
		cp.flushMu.Unlock()
		delete(d.collections, name)
	}
	d.mu.Unlock()
	return errors.Join(errs...)
}

func (cp *diskCollection) closeHandlesLocked() error {
	var errs []error
	widths := make([]int, 0, len(cp.hot))
	for width := range cp.hot {
		widths = append(widths, width)
	}
	sort.Ints(widths)
	for _, width := range widths {
		t := cp.hot[width]
		if t != nil {
			errs = append(errs, t.Sync(), t.Close())
		}
	}
	cp.hot = make(map[int]*HotTier)
	if cp.warm != nil {
		errs = append(errs, cp.warm.Close())
		cp.warm = nil
	}
	if cp.locator != nil {
		errs = append(errs, cp.locator.Close())
		cp.locator = nil
	}
	if cp.history != nil {
		errs = append(errs, cp.history.Close())
		cp.history = nil
	}
	return errors.Join(errs...)
}

func (d *DiskEngine) closeAllLocked() {
	for name, cp := range d.collections {
		cp.flushMu.Lock()
		cp.mu.Lock()
		if !cp.closed {
			cp.closed = true
			_ = cp.closeHandlesLocked()
		}
		cp.mu.Unlock()
		cp.flushMu.Unlock()
		delete(d.collections, name)
	}
}

func oversizeError(n, hotMax int) error {
	return core.Newf(core.KindValidation, "document exceeds hot tier; warm tier not yet available (size %d, hot_max_bytes %d)", n, hotMax)
}

func validateDocumentSize(opts CollectionOptions, n int) error {
	if n < 0 {
		return core.Newf(core.KindValidation, "document size must be >= 0")
	}
	if n > opts.DocMaxBytes {
		return core.Newf(core.KindValidation, "document size %d exceeds doc_max_bytes %d", n, opts.DocMaxBytes)
	}
	if n > opts.HotMaxBytes {
		return oversizeError(n, opts.HotMaxBytes)
	}
	if _, ok := SizeClassForLen(n); !ok {
		return oversizeError(n, opts.HotMaxBytes)
	}
	return nil
}

// --- VFS-aware manifest and file helpers (M1-20 requires all I/O via VFS) ---

func loadManifestVFS(vfs VFS, collectionDir string) (*Manifest, error) {
	if collectionDir == "" {
		return nil, core.Newf(core.KindValidation, "collection directory must not be empty")
	}
	path := ManifestPath(collectionDir)
	f, err := vfs.Open(path, os.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, MapStorageError(core.Wrap(core.KindIO, err, "open manifest %q", path))
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "stat manifest %q", path)
	}
	if fi.Size() < 0 || fi.Size() > 64<<20 {
		return nil, core.Newf(core.KindCorrupt, "manifest %q has invalid size %d", path, fi.Size())
	}
	data := make([]byte, fi.Size())
	if len(data) > 0 {
		if _, err := readFullAt(f, data, 0); err != nil {
			if err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, core.Newf(core.KindCorrupt, "manifest %q is truncated", path)
			}
			return nil, MapStorageError(core.Wrap(core.KindIO, err, "read manifest %q", path))
		}
	}
	return UnmarshalManifest(data)
}

func storeManifestVFS(vfs VFS, collectionDir string, m *Manifest) error {
	return storeManifestVFSWithSync(vfs, collectionDir, m, true)
}

func storeManifestVFSWithSync(vfs VFS, collectionDir string, m *Manifest, syncFile bool) error {
	if m == nil {
		return core.Newf(core.KindValidation, "nil manifest")
	}
	if collectionDir == "" {
		return core.Newf(core.KindValidation, "collection directory must not be empty")
	}
	if m.FormatVersion == 0 {
		m.FormatVersion = ManifestFormatVersion
	}
	if err := m.Validate(); err != nil {
		return err
	}
	data, err := MarshalManifest(m)
	if err != nil {
		return err
	}
	finalPath := ManifestPath(collectionDir)
	tmpPath := finalPath + ".tmp"
	f, err := vfs.Open(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "create manifest temp %q", tmpPath))
	}
	cleanup := func() {
		_ = f.Close()
		_ = vfs.Remove(tmpPath)
	}
	if err := writeFullAt(f, data, 0); err != nil {
		cleanup()
		return MapStorageError(core.Wrap(core.KindIO, err, "write manifest temp %q", tmpPath))
	}
	if syncFile {
		if err := f.Sync(); err != nil {
			cleanup()
			return MapStorageError(core.Wrap(core.KindIO, err, "sync manifest temp %q", tmpPath))
		}
	}
	if err := f.Close(); err != nil {
		_ = vfs.Remove(tmpPath)
		return MapStorageError(core.Wrap(core.KindIO, err, "close manifest temp %q", tmpPath))
	}
	if err := vfs.Rename(tmpPath, finalPath); err != nil {
		_ = vfs.Remove(tmpPath)
		return MapStorageError(core.Wrap(core.KindIO, err, "rename manifest temp %q to %q", tmpPath, finalPath))
	}
	if syncFile {
		if err := vfs.SyncDir(collectionDir); err != nil {
			return MapStorageError(core.Wrap(core.KindIO, err, "sync collection directory %q", collectionDir))
		}
	}
	return nil
}

func removeIfExists(vfs VFS, path string) error {
	err := vfs.Remove(path)
	if err == nil || errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return MapStorageError(core.Wrap(core.KindIO, err, "remove %q", path))
}

func removeTreeVFS(vfs VFS, path string) error {
	entries, err := vfs.ReadDir(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return MapStorageError(core.Wrap(core.KindIO, err, "read directory %q", path))
	}
	var errs []error
	for _, e := range entries {
		child := filepath.Join(path, e.Name())
		if e.IsDir() {
			errs = append(errs, removeTreeVFS(vfs, child))
		} else {
			errs = append(errs, removeIfExists(vfs, child))
		}
	}
	if err := vfs.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		errs = append(errs, MapStorageError(core.Wrap(core.KindIO, err, "remove directory %q", path)))
	}
	return errors.Join(errs...)
}

var (
	_ StorageEngine = (*DiskEngine)(nil)
)

// AttachCollection opens a manifest already installed by the catalog.
// Callers serialize catalog changes with storage operations.
func (d *DiskEngine) AttachCollection(name string) error {
	db, coll, err := splitCollectionName(name)
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return os.ErrClosed
	}
	if d.collections[name] != nil {
		return nil
	}
	dir := filepath.Join(d.dataDir, db, coll)
	m, err := loadManifestVFS(d.vfs, dir)
	if err != nil {
		return err
	}
	if m == nil || m.Name != name {
		return core.Newf(core.KindNotFound, "missing manifest for %q", name)
	}
	opts := DefaultCollectionOptions(name)
	if len(m.Options) > 0 {
		if err = json.Unmarshal(m.Options, &opts); err != nil {
			return core.Wrap(core.KindCorrupt, err, "invalid collection options")
		}
	}
	opts.Name = name
	opts, err = normalizeCollectionOptions(opts)
	if err != nil {
		return err
	}
	cp, err := d.newDiskCollection(m, opts, dir)
	if err != nil {
		return err
	}
	d.collections[name] = cp
	d.nextCollectionID = max(d.nextCollectionID, m.CollectionID)
	return nil
}

// StoreIndexSpecs updates the authoritative index definitions without racing a
// storage checkpoint or replacing the rest of the collection manifest.
func (d *DiskEngine) StoreIndexSpecs(name string, encoded []byte) error {
	cp, err := d.getCollection(name)
	if err != nil {
		return err
	}
	cp.mu.Lock()
	defer cp.mu.Unlock()
	if cp.closed {
		return os.ErrClosed
	}
	updated := *cp.manifest
	updated.IndexSpecs = append(json.RawMessage(nil), encoded...)
	if err = storeManifestVFS(d.vfs, cp.dir, &updated); err != nil {
		return err
	}
	cp.manifest = &updated
	return nil
}
