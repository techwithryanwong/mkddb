package mkddb

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

func (db *DB) tempStorageDir() string {
	return filepath.Join(db.dir, "tmp", fmt.Sprintf("%d", db.ownerID))
}

func (db *DB) tableOrNil(name string) *Table {
	n := strings.ToLower(strings.TrimSpace(name))
	if i := strings.LastIndexByte(n, '.'); i >= 0 {
		n = n[i+1:]
	}
	if db.tempTables != nil {
		if t, ok := db.tempTables[n]; ok {
			return t
		}
	}
	if db.snapshotPinned {
		base := db.tables[n]
		if base == nil {
			return nil
		}
		if db.pinMu == nil {
			db.pinMu = &sync.Mutex{}
		}
		db.pinMu.Lock()
		defer db.pinMu.Unlock()
		if db.pinTables == nil {
			db.pinTables = map[string]*Table{}
		}
		if w := db.pinTables[n]; w != nil {
			return w
		}
		w := base.snapshotClone(db.pinnedVersion)
		db.pinTables[n] = w
		return w
	}
	return db.tables[n]
}

func (db *DB) lookupSchemaLocked(name string) (*Schema, bool) {
	n := strings.ToLower(strings.TrimSpace(name))
	if i := strings.LastIndexByte(n, '.'); i >= 0 {
		n = n[i+1:]
	}
	if db.tempSchemas != nil {
		if s, ok := db.tempSchemas[n]; ok {
			return s, true
		}
	}
	if s, ok := db.cat.Tables[n]; ok {
		return s, true
	}
	return nil, false
}

func (db *DB) indexesForTable(name string) map[string]*HashIndex {
	n := strings.ToLower(strings.TrimSpace(name))
	if i := strings.LastIndexByte(n, '.'); i >= 0 {
		n = n[i+1:]
	}
	if db.tempIndexes != nil {
		if m, ok := db.tempIndexes[n]; ok {
			return m
		}
	}
	return db.indexes[n]
}

func (db *DB) isTempTable(name string) bool {
	if db.tempTables == nil {
		return false
	}
	_, ok := db.tempTables[strings.ToLower(strings.TrimSpace(name))]
	return ok
}

func (db *DB) createTempTableLocked(schema *Schema) error {
	name := strings.ToLower(schema.Name)
	if db.tempTables == nil {
		db.tempTables = map[string]*Table{}
	}
	if db.tempSchemas == nil {
		db.tempSchemas = map[string]*Schema{}
	}
	if db.tempIndexes == nil {
		db.tempIndexes = map[string]map[string]*HashIndex{}
	}
	if _, exists := db.tempTables[name]; exists {
		return fmt.Errorf("table %q already exists", schema.Name)
	}
	dir := db.tempStorageDir()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if err := CreateTableFile(dir, schema); err != nil {
		return err
	}
	t, err := openTableWithOptions(dir, schema, db.core.historyDisabled)
	if err != nil {
		_ = os.Remove(filepath.Join(dir, fileBase(name)+".fdb"))
		return err
	}
	db.configureTableHistory(t)
	t.asyncWAL.Store(db.asyncWALEnabled)
	t.compressWAL.Store(db.compressWAL)
	t.useIOUring.Store(db.useIOUring)
	t.perfCore = db.core
	t.startFlusher()
	db.tempTables[name] = t
	db.tempSchemas[name] = schema
	idxMap := map[string]*HashIndex{}
	for _, col := range indexedColumns(schema) {
		idxMap[col.Name] = newHashIndex(dir, schema, col)
	}
	db.tempIndexes[name] = idxMap
	return nil
}

func (db *DB) dropTempTableLocked(name string) (bool, error) {
	n := strings.ToLower(strings.TrimSpace(name))
	if i := strings.LastIndexByte(n, '.'); i >= 0 {
		n = n[i+1:]
	}
	if db.tempTables == nil {
		return false, nil
	}
	t, ok := db.tempTables[n]
	if !ok {
		return false, nil
	}
	for _, idx := range db.tempIndexes[n] {
		_ = os.Remove(idx.path)
	}
	if err := t.Close(); err != nil {
		return true, err
	}
	delete(db.tempTables, n)
	delete(db.tempSchemas, n)
	delete(db.tempIndexes, n)
	dir := db.tempStorageDir()
	for _, ext := range []string{".fdb", ".wal", ".lock", ".hist", ".used"} {
		_ = os.Remove(filepath.Join(dir, fileBase(n)+ext))
	}
	return true, nil
}

func (db *DB) tempTableNames() []string {
	if len(db.tempTables) == 0 {
		return nil
	}
	out := make([]string, 0, len(db.tempTables))
	for n := range db.tempTables {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}
