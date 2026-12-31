package doc

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

// Catalog transactions store the entire catalog image in one standalone WAL
// record. The catalog file and manifests are projections of the latest image.
const catalogDDLAction uint16 = 0x4d43

type DDLCrashRecoveryReport struct {
	Completed      int
	RolledBack     int
	OrphansRemoved int
}

func ReconcileDDL(dataDir string) (DDLCrashRecoveryReport, error) {
	c := newCatalog(dataDir)
	if _, err := os.Stat(dataDir); os.IsNotExist(err) {
		return DDLCrashRecoveryReport{}, nil
	}
	unlock, err := c.lockDDL()
	if err != nil {
		return DDLCrashRecoveryReport{}, err
	}
	defer unlock()
	return c.loadAndReconcile()
}

func appendCatalogDDL(dir string, data []byte) error {
	log, err := wal.Open(dir, wal.Options{})
	if err != nil {
		return err
	}
	_, err = log.Append(&wal.Record{Type: wal.RecDDL, Payload: wal.EncodeDDLPayload(wal.DDLPayload{Action: catalogDDLAction, Name: "catalog", Body: data})})
	return errors.Join(err, log.Close())
}

func (c *Catalog) reconcile() (DDLCrashRecoveryReport, error) {
	var report DDLCrashRecoveryReport
	known := make(map[string]CatalogEntry)
	for _, e := range c.entries {
		known[c.key(e.Database, e.Name)] = *e
	}
	var latest catalogFile
	var data []byte
	dir := filepath.Join(c.dataDir, storage.WALDirName)
	if _, err := os.Stat(dir); err == nil {
		_, err = wal.Recover(dir, 0, func(record *wal.Record) error {
			if record.Type != wal.RecDDL {
				return nil
			}
			ddl, err := wal.DecodeDDLPayload(record.Payload)
			if err != nil {
				return err
			}
			if ddl.Action != catalogDDLAction || ddl.Name != "catalog" {
				return nil
			}
			var state catalogFile
			if err = json.Unmarshal(ddl.Body, &state); err != nil {
				return core.Wrap(core.KindCorrupt, err, "read catalog WAL image")
			}
			if err = validateCatalogImage(state); err != nil {
				return err
			}
			for _, e := range state.Entries {
				known[c.key(e.Database, e.Name)] = e
			}
			if state.Epoch > latest.Epoch {
				latest, data = state, ddl.Body
			}
			return nil
		})
		if err != nil {
			return report, err
		}
	} else if !os.IsNotExist(err) {
		return report, err
	}
	if data != nil && latest.Epoch >= c.epoch {
		report, err := c.reconcileImage(latest, known)
		if err != nil {
			return report, err
		}
		n, err := c.cleanOrphanCollections(latest, known)
		if err != nil {
			return report, err
		}
		report.OrphansRemoved += n
		if latest.Epoch > c.epoch {
			if err = writeCatalogImage(c.path(), data); err != nil {
				return report, err
			}
			c.applyImage(latest)
			report.Completed++
		}
		if err := removeCatalogTemp(c.path() + ".tmp"); err != nil {
			return report, err
		}
		return report, c.cleanStagedDDL()
	}
	if _, err := os.Stat(c.path() + ".tmp"); err == nil {
		if err = removeCatalogTemp(c.path() + ".tmp"); err != nil {
			return report, err
		}
		report.RolledBack++
	}
	return report, nil
}

func validateCatalogImage(image catalogFile) error {
	if image.Version != catalogVersion {
		return core.Newf(core.KindCorrupt, "unsupported catalog version %d", image.Version)
	}
	ids := make(map[uint64]bool, len(image.Entries))
	names := make(map[string]bool, len(image.Entries))
	for _, e := range image.Entries {
		name := e.Database + "." + e.Name
		if !safeCatalogSegment(e.Database) || !safeCatalogSegment(e.Name) || e.ID == 0 || ids[e.ID] || names[name] {
			return core.Newf(core.KindCorrupt, "invalid catalog entry %s", name)
		}
		ids[e.ID], names[name] = true, true
	}
	return nil
}

func safeCatalogSegment(s string) bool {
	return s != "" && s != "." && s != ".." && filepath.Base(s) == s && !strings.ContainsAny(s, "\\/\x00")
}

func (c *Catalog) databaseDir(db string) (string, error) {
	if !safeCatalogSegment(db) || db == storage.WALDirName {
		return "", core.Newf(core.KindValidation, "invalid catalog database path %q", db)
	}
	path := filepath.Join(c.dataDir, db)
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return path, nil
	}
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", core.Newf(core.KindCorrupt, "invalid catalog database directory %q", db)
	}
	return path, nil
}

func (c *Catalog) reconcileImage(image catalogFile, known map[string]CatalogEntry) (DDLCrashRecoveryReport, error) {
	var report DDLCrashRecoveryReport
	if err := validateCatalogImage(image); err != nil {
		return report, err
	}
	final := make(map[string]CatalogEntry, len(image.Entries))
	byID := make(map[uint64]CatalogEntry, len(image.Entries))
	for _, e := range image.Entries {
		final[c.key(e.Database, e.Name)], byID[e.ID] = e, e
	}
	for k, e := range known {
		if !safeCatalogSegment(e.Database) || !safeCatalogSegment(e.Name) {
			return report, core.Newf(core.KindCorrupt, "invalid catalog path")
		}
		parent, err := c.databaseDir(e.Database)
		if err != nil {
			return report, err
		}
		path := filepath.Join(parent, e.Name)
		// Lstat avoids following a collection symlink into an unrelated tree.
		fi, err := os.Lstat(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return report, err
		}
		if !fi.IsDir() {
			return report, core.Newf(core.KindCorrupt, "collection directory invalid: %s", path)
		}
		m, err := storage.LoadManifest(path)
		if err != nil {
			return report, err
		}
		target, keep := final[k]
		if keep && (m == nil || m.CollectionID == target.ID) {
			continue
		}
		if m != nil {
			if _, live := byID[m.CollectionID]; live {
				staged := c.stagedDDL(m.CollectionID)
				if err := os.Rename(path, staged); err != nil {
					return report, err
				}
				if err := errors.Join(storage.DefaultVFS.SyncDir(filepath.Dir(path)), storage.DefaultVFS.SyncDir(c.dataDir)); err != nil {
					return report, err
				}
				continue
			}
		}
		if err := os.RemoveAll(path); err != nil {
			return report, err
		}
		if err := storage.DefaultVFS.SyncDir(filepath.Dir(path)); err != nil {
			return report, err
		}
		report.OrphansRemoved++
	}
	for _, e := range image.Entries {
		parent, err := c.databaseDir(e.Database)
		if err != nil {
			return report, err
		}
		path := filepath.Join(parent, e.Name)
		if err := os.MkdirAll(parent, 0755); err != nil {
			return report, err
		}
		staged := c.stagedDDL(e.ID)
		if _, err := os.Stat(staged); err == nil {
			if _, err := os.Stat(path); err == nil {
				return report, core.Newf(core.KindCorrupt, "duplicate collection directory for ID %d", e.ID)
			} else if !os.IsNotExist(err) {
				return report, err
			}
			if err = os.Rename(staged, path); err != nil {
				return report, err
			}
		} else if !os.IsNotExist(err) {
			return report, err
		}
		m, err := storage.LoadManifest(path)
		if err != nil {
			return report, err
		}
		name := e.Database + "." + e.Name
		if m == nil {
			m = &storage.Manifest{CollectionID: e.ID}
		}
		if m.CollectionID != e.ID {
			return report, core.Newf(core.KindCorrupt, "collection manifest ID mismatch at %s", path)
		}
		if m.Name != name || m.CatalogEpoch != e.Epoch || m.SchemaVersion != uint64(e.Options.SchemaVersion) {
			m.Name, m.CatalogEpoch, m.SchemaVersion = name, e.Epoch, uint64(e.Options.SchemaVersion)
			m.Options, err = json.Marshal(e.Options)
			if err != nil {
				return report, err
			}
			if err = m.StoreAtomic(path); err != nil {
				return report, err
			}
			if err = errors.Join(storage.DefaultVFS.SyncDir(parent), storage.DefaultVFS.SyncDir(c.dataDir)); err != nil {
				return report, err
			}
			report.Completed++
		}
		if err = removeCatalogTemp(storage.ManifestPath(path) + ".tmp"); err != nil {
			return report, err
		}
	}
	return report, nil
}

func (c *Catalog) stagedDDL(id uint64) string {
	return filepath.Join(c.dataDir, ".ddl-"+strconv.FormatUint(id, 10))
}

func (c *Catalog) cleanStagedDDL() error {
	entries, err := filepath.Glob(filepath.Join(c.dataDir, ".ddl-*"))
	if err != nil {
		return err
	}
	for _, path := range entries {
		if _, err = strconv.ParseUint(filepath.Base(path)[len(".ddl-"):], 10, 64); err != nil {
			continue
		}
		if err = os.RemoveAll(path); err != nil {
			return err
		}
	}
	if len(entries) > 0 {
		return storage.DefaultVFS.SyncDir(c.dataDir)
	}
	return nil
}

func removeCatalogTemp(path string) error {
	if err := os.Remove(path); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	return storage.DefaultVFS.SyncDir(filepath.Dir(path))
}

func (c *Catalog) cleanOrphanCollections(image catalogFile, known map[string]CatalogEntry) (int, error) {
	dbs := make(map[string]bool)
	for _, e := range known {
		dbs[e.Database] = true
	}
	for _, db := range image.Databases {
		if safeCatalogSegment(db) {
			dbs[db] = true
		}
	}
	live := make(map[string]bool, len(image.Entries))
	for _, e := range image.Entries {
		live[c.key(e.Database, e.Name)] = true
	}
	removed := 0
	for db := range dbs {
		parent, err := c.databaseDir(db)
		if err != nil {
			return removed, err
		}
		entries, err := os.ReadDir(parent)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return removed, err
		}
		dirty := false
		for _, entry := range entries {
			if !entry.IsDir() || live[c.key(db, entry.Name())] {
				continue
			}
			path := filepath.Join(parent, entry.Name())
			manifest, err := storage.LoadManifest(path)
			if err != nil {
				return removed, err
			}
			if manifest == nil {
				_, err := os.Stat(storage.ManifestPath(path) + ".tmp")
				if os.IsNotExist(err) {
					_, err = os.Stat(filepath.Join(path, storage.LocatorFileName))
				}
				if os.IsNotExist(err) {
					continue
				}
				if err != nil {
					return removed, err
				}
			} else if manifest.Name != db+"."+entry.Name() {
				continue
			}
			if err = os.RemoveAll(path); err != nil {
				return removed, err
			}
			dirty = true
			removed++
		}
		if dirty {
			if err = storage.DefaultVFS.SyncDir(parent); err != nil {
				return removed, err
			}
		}
	}
	return removed, nil
}
