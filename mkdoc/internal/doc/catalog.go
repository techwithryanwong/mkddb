package doc

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/storage"
)

// CatalogEntry is one persisted collection entry.
type CatalogEntry struct {
	Database string            `json:"db"`
	Name     string            `json:"name"`
	ID       uint64            `json:"id"`
	Epoch    uint64            `json:"epoch"`
	Options  CollectionOptions `json:"options"`
	Manifest string            `json:"manifest,omitempty"`
}

// catalogFile is the on-disk catalog envelope.
type catalogFile struct {
	Version   int            `json:"version"`
	Entries   []CatalogEntry `json:"entries"`
	Epoch     uint64         `json:"epoch"`
	Databases []string       `json:"databases,omitempty"`
	NextID    uint64         `json:"next_id"`
}

const catalogVersion = 1

// Catalog manages databases and collections for a data directory.
type Catalog struct {
	mu         sync.RWMutex
	dataDir    string
	entries    map[string]*CatalogEntry // key: db + "\x00" + name
	dbs        map[string]bool
	nextID     uint64
	epoch      uint64
	timeSeries map[string]*TimeSeriesCollection
}

// OpenCatalog loads or creates a catalog.
func OpenCatalog(dataDir string) (*Catalog, error) {
	if dataDir == "" {
		return nil, core.Newf(core.KindValidation, "dataDir required")
	}
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, core.Newf(core.KindIO, "mkdir data dir: %v", err)
	}
	c := newCatalog(dataDir)
	unlock, err := c.lockDDL()
	if err != nil {
		return nil, err
	}
	defer unlock()
	if _, err = c.loadAndReconcile(); err != nil {
		return nil, err
	}
	return c, nil
}

func newCatalog(dataDir string) *Catalog {
	return &Catalog{dataDir: dataDir, entries: make(map[string]*CatalogEntry), dbs: make(map[string]bool), nextID: 1}
}

func (c *Catalog) lockDDL() (func() error, error) {
	return storage.DefaultVFS.Lock(filepath.Join(c.dataDir, ".catalog.lock"))
}

func (c *Catalog) loadAndReconcile() (DDLCrashRecoveryReport, error) {
	loadErr := c.load()
	if loadErr != nil && !core.IsKind(loadErr, core.KindCorrupt) {
		return DDLCrashRecoveryReport{}, loadErr
	}
	report, err := c.reconcile()
	if err != nil {
		return report, err
	}
	if loadErr != nil && c.epoch == 0 {
		return report, loadErr
	}
	return report, nil
}

func (c *Catalog) path() string { return filepath.Join(c.dataDir, "catalog.json") }

func (c *Catalog) key(db, name string) string { return db + "\x00" + name }

// timeSeriesForLocked returns (creating if needed) the shared time-series
// runtime for a collection. Caller holds c.mu.
func (c *Catalog) timeSeriesForLocked(key string, opts CollectionOptions) (*TimeSeriesCollection, error) {
	if opts.TimeSeries == nil {
		return nil, nil
	}
	if c.timeSeries == nil {
		c.timeSeries = make(map[string]*TimeSeriesCollection)
	}
	if ts := c.timeSeries[key]; ts != nil {
		return ts, nil
	}
	ts, err := newTimeSeriesCollection(opts)
	if err != nil {
		return nil, err
	}
	c.timeSeries[key] = ts
	return ts, nil
}

func (c *Catalog) load() error {
	b, err := os.ReadFile(c.path())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return core.Newf(core.KindIO, "read catalog: %v", err)
	}
	var cf catalogFile
	if err := json.Unmarshal(b, &cf); err != nil {
		return core.Newf(core.KindCorrupt, "parse catalog: %v", err)
	}
	if err := validateCatalogImage(cf); err != nil {
		return err
	}
	c.applyImage(cf)
	return nil
}

func (c *Catalog) applyImage(cf catalogFile) {
	c.entries = make(map[string]*CatalogEntry, len(cf.Entries))
	c.dbs = make(map[string]bool, len(cf.Databases))
	c.epoch = cf.Epoch
	c.nextID = max(1, cf.NextID)
	for _, db := range cf.Databases {
		c.dbs[db] = true
	}
	for _, e := range cf.Entries {
		c.entries[c.key(e.Database, e.Name)] = &e
		c.dbs[e.Database] = true
		c.epoch = max(c.epoch, e.Epoch)
		c.nextID = max(c.nextID, e.ID+1)
	}
}

func (c *Catalog) image() catalogFile {
	cf := catalogFile{Version: catalogVersion, NextID: c.nextID, Epoch: c.epoch}
	for db := range c.dbs {
		cf.Databases = append(cf.Databases, db)
	}
	sort.Strings(cf.Databases)
	for _, e := range c.entries {
		cf.Entries = append(cf.Entries, *e)
	}
	sort.Slice(cf.Entries, func(i, j int) bool {
		if cf.Entries[i].Database != cf.Entries[j].Database {
			return cf.Entries[i].Database < cf.Entries[j].Database
		}
		return cf.Entries[i].Name < cf.Entries[j].Name
	})
	return cf
}

func (c *Catalog) persist(previous catalogFile) error {
	unlock, err := c.lockDDL()
	if err != nil {
		c.applyImage(previous)
		return err
	}
	defer unlock()
	current := newCatalog(c.dataDir)
	if _, err = current.loadAndReconcile(); err != nil {
		c.applyImage(previous)
		return err
	}
	if current.epoch != previous.Epoch {
		c.applyImage(current.image())
		return core.Newf(core.KindConflict, "catalog changed before DDL commit")
	}
	c.epoch++
	image := c.image()
	if err := validateCatalogImage(image); err != nil {
		c.applyImage(previous)
		return err
	}
	data, err := json.MarshalIndent(image, "", "  ")
	if err != nil {
		c.applyImage(previous)
		return err
	}
	if err = appendCatalogDDL(c.dataDir, data); err != nil {
		c.applyImage(previous)
		return err
	}
	known := make(map[string]CatalogEntry, len(previous.Entries)+len(image.Entries))
	for _, e := range previous.Entries {
		known[c.key(e.Database, e.Name)] = e
	}
	for _, e := range image.Entries {
		known[c.key(e.Database, e.Name)] = e
	}
	if _, err = c.reconcileImage(image, known); err != nil {
		c.applyImage(previous)
		return err
	}
	if err = writeCatalogImage(c.path(), data); err != nil {
		c.applyImage(previous)
	}
	return err
}

func writeCatalogImage(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = os.Rename(tmp, path); err != nil {
		return err
	}
	return storage.DefaultVFS.SyncDir(filepath.Dir(path))
}

// CreateDatabase creates a database namespace.
func (c *Catalog) CreateDatabase(db string) error {
	if err := core.ValidateDatabaseName(db); err != nil {
		return err
	}
	if core.IsReservedDatabase(db) {
		// allow internal creation via separate API; user DDL protected
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	previous := c.image()
	c.dbs[db] = true
	return c.persist(previous)
}

// DropDatabase removes a database and all its collections.
func (c *Catalog) DropDatabase(db string) error {
	if err := core.ValidateDatabaseName(db); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	previous := c.image()
	for k, e := range c.entries {
		if e.Database == db {
			delete(c.entries, k)
			delete(c.timeSeries, k)
		}
	}
	delete(c.dbs, db)
	return c.persist(previous)
}

// ListDatabases returns sorted database names.
func (c *Catalog) ListDatabases() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]string, 0, len(c.dbs))
	for db := range c.dbs {
		out = append(out, db)
	}
	sort.Strings(out)
	return out
}

// CreateCollection creates a collection.
func (c *Catalog) CreateCollection(db, coll string, opts CollectionOptions) (*Collection, error) {
	if err := core.ValidateNamespace(db, coll); err != nil {
		return nil, err
	}
	opts.Name = coll
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if opts.Durability == "" {
		opts.Durability = core.DurabilityBalanced
	}
	if opts.ConflictPolicy == "" {
		opts.ConflictPolicy = ConflictReject
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	previous := c.image()
	if _, ok := c.entries[c.key(db, coll)]; ok {
		return nil, core.Newf(core.KindDuplicateKey, "collection %s.%s already exists", db, coll)
	}
	// ensure db exists
	c.dbs[db] = true
	id := c.nextID
	c.nextID++
	entry := &CatalogEntry{Database: db, Name: coll, ID: id, Epoch: c.epoch + 1, Options: opts}
	c.entries[c.key(db, coll)] = entry
	if err := c.persist(previous); err != nil {
		return nil, err
	}
	ts, err := c.timeSeriesForLocked(c.key(db, coll), opts)
	if err != nil {
		delete(c.entries, c.key(db, coll))
		return nil, err
	}
	col := &Collection{ID: id, DB: db, DataDir: c.dataDir, Options: opts, EpochVal: entry.Epoch, ts: ts}
	return col, nil
}

// CreateSystemCollection creates a reserved system collection (internal use).
func (c *Catalog) CreateSystemCollection(db, coll string, opts CollectionOptions) (*Collection, error) {
	opts.Name = coll
	c.mu.Lock()
	defer c.mu.Unlock()
	previous := c.image()
	c.dbs[db] = true
	if _, ok := c.entries[c.key(db, coll)]; ok {
		// return existing
		e := c.entries[c.key(db, coll)]
		ts, terr := c.timeSeriesForLocked(c.key(db, coll), e.Options)
		if terr != nil {
			return nil, terr
		}
		col := &Collection{ID: e.ID, DB: db, DataDir: c.dataDir, Options: e.Options, EpochVal: e.Epoch, ts: ts}
		return col, nil
	}
	id := c.nextID
	c.nextID++
	entry := &CatalogEntry{Database: db, Name: coll, ID: id, Epoch: c.epoch + 1, Options: opts}
	c.entries[c.key(db, coll)] = entry
	if err := c.persist(previous); err != nil {
		return nil, err
	}
	ts, err := c.timeSeriesForLocked(c.key(db, coll), opts)
	if err != nil {
		delete(c.entries, c.key(db, coll))
		return nil, err
	}
	col := &Collection{ID: id, DB: db, DataDir: c.dataDir, Options: opts, EpochVal: entry.Epoch, ts: ts}
	return col, nil
}

// DropCollection drops a collection.
func (c *Catalog) DropCollection(db, coll string) error {
	if err := core.ValidateNamespace(db, coll); err != nil {
		// allow reserved? user DDL protected already
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	previous := c.image()
	if _, ok := c.entries[c.key(db, coll)]; !ok {
		return core.Newf(core.KindNotFound, "collection %s.%s not found", db, coll)
	}
	delete(c.entries, c.key(db, coll))
	delete(c.timeSeries, c.key(db, coll))
	return c.persist(previous)
}

// RenameCollection renames a collection.
func (c *Catalog) RenameCollection(db, oldName, newName string) error {
	if err := core.ValidateNamespace(db, newName); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	previous := c.image()
	e, ok := c.entries[c.key(db, oldName)]
	if !ok {
		return core.Newf(core.KindNotFound, "collection %s.%s not found", db, oldName)
	}
	if _, ok := c.entries[c.key(db, newName)]; ok {
		return core.Newf(core.KindDuplicateKey, "collection %s.%s already exists", db, newName)
	}
	delete(c.entries, c.key(db, oldName))
	if ts := c.timeSeries[c.key(db, oldName)]; ts != nil {
		delete(c.timeSeries, c.key(db, oldName))
		c.timeSeries[c.key(db, newName)] = ts
	}
	e.Name = newName
	e.Options.Name = newName
	e.Epoch = c.epoch + 1
	c.entries[c.key(db, newName)] = e
	return c.persist(previous)
}

// CollMod modifies collection options.
func (c *Catalog) CollMod(db, coll string, opts *CollectionOptions) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	previous := c.image()
	e, ok := c.entries[c.key(db, coll)]
	if !ok {
		return core.Newf(core.KindNotFound, "collection %s.%s not found", db, coll)
	}
	if opts != nil {
		opts.Name = coll
		if err := opts.Validate(); err != nil {
			return err
		}
		if opts.SchemaVersion < e.Options.SchemaVersion {
			return core.Newf(core.KindValidation, "schema version cannot decrease")
		}
		if e.Options.TimeSeries != nil && opts.TimeSeries != nil {
			if e.Options.TimeSeries.TimeField != opts.TimeSeries.TimeField || e.Options.TimeSeries.MetaField != opts.TimeSeries.MetaField {
				return core.Newf(core.KindValidation, "time-series timeField/metaField are immutable")
			}
		} else if (e.Options.TimeSeries == nil) != (opts.TimeSeries == nil) {
			return core.Newf(core.KindValidation, "cannot convert a collection between regular and time-series")
		}
		if opts.TimeSeries != nil {
			ts, err := c.timeSeriesForLocked(c.key(db, coll), *opts)
			if err != nil {
				return err
			}
			if err = ts.Configure(*opts); err != nil {
				return err
			}
		} else {
			delete(c.timeSeries, c.key(db, coll))
		}
		e.Options = *opts
	}
	e.Epoch = c.epoch + 1
	return c.persist(previous)
}

// GetCollection returns a Collection handle.
func (c *Catalog) GetCollection(db, coll string) (*Collection, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[c.key(db, coll)]
	if !ok {
		return nil, core.Newf(core.KindNotFound, "collection %s.%s not found", db, coll)
	}
	ts, err := c.timeSeriesForLocked(c.key(db, coll), e.Options)
	if err != nil {
		return nil, err
	}
	col := &Collection{ID: e.ID, DB: db, DataDir: c.dataDir, Options: e.Options, EpochVal: e.Epoch, ts: ts}
	return col, nil
}

// ListCollections returns collection names for a db.
func (c *Catalog) ListCollections(db string) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var out []string
	for _, e := range c.entries {
		if e.Database == db {
			out = append(out, e.Name)
		}
	}
	sort.Strings(out)
	return out
}

// Collections returns all entries.
func (c *Catalog) Collections() []*CatalogEntry {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]*CatalogEntry, 0, len(c.entries))
	for _, e := range c.entries {
		cp := *e
		out = append(out, &cp)
	}
	return out
}

// Epoch returns current global epoch (max).
func (c *Catalog) GlobalEpoch() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.epoch
}

// Internal helpers for reserved collections: allow creating even if reserved.
func (c *Catalog) CreateReservedCollection(db, coll string, opts CollectionOptions) (*Collection, error) {
	opts.Name = coll
	c.mu.Lock()
	defer c.mu.Unlock()
	previous := c.image()
	c.dbs[db] = true
	if e, ok := c.entries[c.key(db, coll)]; ok {
		ts, terr := c.timeSeriesForLocked(c.key(db, coll), e.Options)
		if terr != nil {
			return nil, terr
		}
		col := &Collection{ID: e.ID, DB: db, DataDir: c.dataDir, Options: e.Options, EpochVal: e.Epoch, ts: ts}
		return col, nil
	}
	id := c.nextID
	c.nextID++
	entry := &CatalogEntry{Database: db, Name: coll, ID: id, Epoch: c.epoch + 1, Options: opts}
	c.entries[c.key(db, coll)] = entry
	if err := c.persist(previous); err != nil {
		return nil, err
	}
	ts, err := c.timeSeriesForLocked(c.key(db, coll), opts)
	if err != nil {
		delete(c.entries, c.key(db, coll))
		return nil, err
	}
	col := &Collection{ID: id, DB: db, DataDir: c.dataDir, Options: opts, EpochVal: entry.Epoch, ts: ts}
	return col, nil
}
