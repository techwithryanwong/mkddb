package mkddb

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"world.local/playground/internal/mkddb/query"
)

// SnapshotVersion returns the latest committed MVCC version.
func (db *DB) SnapshotVersion() uint64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.versionSnapshot()
}

// SnapshotView returns a read-only DB view whose table scans reconstruct rows
// as of version. Committed writers can continue while the snapshot is queried;
// row history is consulted on every read for slots changed after version.
func (db *DB) SnapshotView(version uint64) *DB {
	db.catMu.RLock()
	defer db.catMu.RUnlock()
	return db.snapshotViewLocked(version)
}

func (db *DB) registerSnapshotLocked(version uint64) uint64 {
	st := db.snapState
	if st == nil {
		return 0
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.active == nil {
		st.active = map[uint64]uint64{}
	}
	st.next++
	id := st.next
	st.active[id] = version
	return id
}

func (db *DB) snapshotViewLocked(version uint64) *DB {
	id := db.registerSnapshotLocked(version)
	tables := make(map[string]*Table, len(db.tables))
	for name, t := range db.tables {
		tables[name] = t.snapshotClone(version)
	}
	views := make(map[string]*ViewDef, len(db.views))
	for k, v := range db.views {
		views[k] = v
	}
	routines := make(map[string]*RoutineDef, len(db.routines))
	for k, v := range db.routines {
		routines[k] = v
	}
	db.core.genMu.RLock()
	tableGen := make(map[string]uint64, len(db.tableGen))
	for k, v := range db.tableGen {
		tableGen[k] = v
	}
	db.core.genMu.RUnlock()
	return &DB{
		dir:             db.dir,
		mu:              &sync.RWMutex{},
		catMu:           db.catMu,
		core:            db.core,
		root:            db.root,
		locks:           db.locks,
		ownerID:         db.ownerID,
		cat:             db.cat,
		tables:          tables,
		indexes:         map[string]map[string]*HashIndex{},
		views:           views,
		routines:        routines,
		triggers:        db.triggers,
		events:          db.events,
		prepared:        map[string]string{},
		userVars:        map[string]any{},
		stmtCacheMu:     &sync.Mutex{},
		stmtCache:       map[string]*query.Statement{},
		planCacheMu:     db.planCacheMu,
		planCache:       db.planCache,
		astSelects:      db.astSelects,
		queryCacheMu:    &sync.Mutex{},
		queryCache:      map[string]*queryCacheEntry{},
		queryCacheLimit: 0,
		tableGen:        tableGen,
		secIdxMu:        db.secIdxMu,
		secIdx:          nil,
		ftIdxMu:         db.ftIdxMu,
		ftIdx:           db.ftIdx,
		spIdxMu:         db.spIdxMu,
		connectAttrs:    db.connectAttrs,
		lastSQL:         db.lastSQL,
		lastCommand:     db.lastCommand,
		spIdx:           db.spIdx,
		authz:           db.authz,
		sqlMode:         db.sqlMode,
		sqlModeBits:     db.sqlModeBits,
		collationConn:   db.collationConn,
		snapState:       db.snapState,
		readOnly:        true,
		snapshotID:      id,
		sessionVars:     db.sessionVars,
		optimizerTrace:  db.optimizerTrace,
	}
}

// pinnedSnapshotViewLocked records the commit version once and shares the
// immutable catalog/table maps with the parent DB. Per-table snapshot wrappers
// are created lazily by tableOrNil only for tables the query actually scans.
func (db *DB) pinnedSnapshotViewLocked(version uint64) *DB {
	id := db.registerSnapshotLocked(version)
	return &DB{
		dir:             db.dir,
		mu:              &sync.RWMutex{},
		catMu:           db.catMu,
		core:            db.core,
		root:            db.root,
		locks:           db.locks,
		ownerID:         db.ownerID,
		cat:             db.cat,
		tables:          db.tables,
		indexes:         map[string]map[string]*HashIndex{},
		views:           db.views,
		routines:        db.routines,
		triggers:        db.triggers,
		events:          db.events,
		prepared:        map[string]string{},
		userVars:        map[string]any{},
		stmtCacheMu:     &sync.Mutex{},
		stmtCache:       map[string]*query.Statement{},
		planCacheMu:     db.planCacheMu,
		planCache:       db.planCache,
		astSelects:      db.astSelects,
		queryCacheMu:    &sync.Mutex{},
		queryCache:      map[string]*queryCacheEntry{},
		queryCacheLimit: 0,
		tableGen:        db.tableGen,
		secIdxMu:        db.secIdxMu,
		secIdx:          db.secIdx,
		ftIdxMu:         db.ftIdxMu,
		ftIdx:           db.ftIdx,
		spIdxMu:         db.spIdxMu,
		spIdx:           db.spIdx,
		connectAttrs:    nil,
		authz:           db.authz,
		sqlMode:         db.sqlMode,
		sqlModeBits:     db.sqlModeBits,
		collationConn:   db.collationConn,
		snapState:       db.snapState,
		readOnly:        true,
		snapshotID:      id,
		snapshotPinned:  true,
		pinnedVersion:   version,
		pinMu:           &sync.Mutex{},
		pinTables:       map[string]*Table{},
		pinSecCache:     map[string]*secondaryIndexCache{},
		sessionVars:     db.sessionVars,
		optimizerTrace:  db.optimizerTrace,
		stats:           db.stats,
	}
}

// ReleaseSnapshot unregisters a snapshot returned by SnapshotView and prunes
// row-version history that no remaining active snapshot can need. Idempotent;
// safe to call on non-snapshot DB handles (no-op).
func (db *DB) ReleaseSnapshot() {
	if db == nil || db.snapshotID == 0 {
		return
	}
	id := db.snapshotID
	db.snapshotID = 0
	db.catMu.RLock()
	defer db.catMu.RUnlock()
	st := db.snapState
	if st == nil {
		return
	}
	st.mu.Lock()
	delete(st.active, id)
	minVersion := st.latest
	if len(st.active) > 0 {
		first := true
		for _, v := range st.active {
			if first || v < minVersion {
				minVersion = v
				first = false
			}
		}
	}
	st.mu.Unlock()
	for _, t := range db.tables {
		if t.snapshotBase != nil {
			t.snapshotBase.pruneRowHistory(minVersion)
		} else {
			t.pruneRowHistory(minVersion)
		}
	}
}

func (db *DB) releaseSnapshotWithoutLock(id uint64) {
	if id == 0 || db.snapState == nil {
		return
	}
	db.snapState.mu.Lock()
	delete(db.snapState.active, id)
	db.snapState.mu.Unlock()
}

// QuerySnapshot is a convenience wrapper that snapshots the current version and
// runs one read-only query against it.
func (db *DB) QuerySnapshot(sql string, args ...any) (*ResultSet, error) {
	snap := db.SnapshotView(db.SnapshotVersion())
	defer snap.ReleaseSnapshot()
	return snap.Query(sql, args...)
}

// SnapshotQueryCurrent runs a query against a snapshot of the current committed
// version while holding the DB read lock, so DDL/close cannot race with the
// snapshot's table mappings. It is used by the MySQL wire read path.
func (db *DB) SnapshotQueryCurrent(qctx context.Context, st *query.Statement, sql string, params ...any) (*ResultSet, error) {
	start := time.Now()
	defer func() { db.logSlowQuery(sql, time.Since(start)) }()
	db.catMu.RLock()
	snap := db.pinnedSnapshotViewLocked(db.versionSnapshot())
	// The outer catMu.RLock is held for the duration of this query; tell the
	// snapshot's query path not to re-acquire catMu (Go RWMutex is not
	// recursively read-lockable when a writer is queued).
	snap.catReadHeld = true
	if qctx == nil {
		qctx = context.Background()
	}
	// QueryStatementContext acquires snap.mu, independent of db.mu.
	rs, err := snap.QueryStatementContext(qctx, st, sql, params...)
	id := snap.snapshotID
	snap.snapshotID = 0
	db.catMu.RUnlock()
	db.releaseSnapshotWithoutLock(id)
	return rs, err
}

// SnapshotAtVersion runs a read-only query at a previously captured version.
func (db *DB) SnapshotAtVersion(version uint64, sql string, args ...any) (*ResultSet, error) {
	snap := db.SnapshotView(version)
	defer snap.ReleaseSnapshot()
	return snap.Query(sql, args...)
}

// SnapshotTableNames returns the table names visible in the underlying catalog.
func (db *DB) SnapshotTableNames() []string {
	db.catMu.RLock()
	defer db.catMu.RUnlock()
	names := make([]string, 0, len(db.tables))
	for name := range db.tables {
		names = append(names, strings.ToLower(name))
	}
	return names
}

// SnapshotRowVersion returns the commit version recorded for the latest history
// entry of table/slot, or 0 when no overwrite history exists. Useful for tests
// and diagnostics.
func (db *DB) SnapshotRowVersion(table string, slot uint64) (uint64, error) {
	db.mu.RLock()
	t, ok := db.tables[strings.ToLower(table)]
	db.mu.RUnlock()
	if !ok {
		return 0, fmt.Errorf("table %q does not exist", table)
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	h := t.rowHist[slot]
	if len(h) == 0 {
		return 0, nil
	}
	return h[len(h)-1].version, nil
}
