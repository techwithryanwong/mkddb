package mkddb

import (
	"fmt"
	"os"
	"strings"
	"time"
)

type txUndoEntry struct {
	table  string
	slot   uint64
	hadRow bool
	oldRow []byte
}

type txSavepoint struct {
	undoLen int
	histLen int
}

func (db *DB) BeginTransaction() error {
	if db.txActive {
		if err := db.CommitTransaction(); err != nil {
			return err
		}
	}
	db.txActive = true
	if db.core != nil {
		db.core.activeTx.Add(1)
	}
	db.txSnapVersion = db.versionSnapshot()
	db.txUndo = nil
	db.txSavepoints = map[string]txSavepoint{}
	db.txPendingSync = map[*Table]bool{}
	db.txVersion = 0
	db.txHist = nil
	db.txID = fmt.Sprintf("%d-%d", time.Now().UnixNano(), db.ownerID)
	db.recordPerfTx("ACTIVE")
	return nil
}

func (db *DB) persistVersionLocked() {
	if db.core == nil || db.core.versionFile == nil {
		return
	}
	var buf [8]byte
	binaryLittleEndianPutUint64(buf[:], db.core.version)
	_, _ = db.core.versionFile.WriteAt(buf[:], 0)
	db.core.versionFileSeq.Add(1)
}

// assignStatementVersion gives each statement commit a monotonic version used
// by the MVCC row-version history. Explicit transactions record pending
// pre-images (patched to the final commit version at COMMIT) so concurrent
// snapshots never see uncommitted rows.
func (db *DB) assignAutocommitVersionLocked(tx *Txn) {
	db.core.version++
	tx.commitVersion = db.core.version
	if db.snapState != nil {
		db.snapState.mu.Lock()
		db.snapState.latest = db.core.version
		db.snapState.mu.Unlock()
	}
	db.persistVersionLocked()
}

func (db *DB) assignStatementVersion(tx *Txn) {
	if db.txActive {
		if db.txVersion == 0 {
			db.core.versionMu.Lock()
			db.txVersion = db.core.version + 1
			db.core.versionMu.Unlock()
		}
		tx.commitVersion = db.txVersion
		return
	}
	db.core.versionMu.Lock()
	db.assignAutocommitVersionLocked(tx)
	db.core.versionMu.Unlock()
}

// commitDataTxn commits a table WAL transaction for a DML statement.
//
// Inside an explicit transaction, WAL fsync is deferred to COMMIT, pre-images
// are recorded with pending history IDs and undo frames are written for crash
// rollback. In autocommit full-sync mode the WAL fsync is deferred to a group
// commit barrier outside DB.mu (db.stmtSync), preserving durability while
// coalescing concurrent commits.
func (db *DB) commitDataTxn(tx *Txn) error {
	if db.txActive {
		db.assignStatementVersion(tx)
		tx.deferSync = true
		tx.pendingID = db.core.nextPendingHistID + 1
		db.core.nextPendingHistID++
		if db.txPendingSync == nil {
			db.txPendingSync = map[*Table]bool{}
		}
		db.txPendingSync[tx.t] = true
		if err := tx.Commit(); err != nil {
			return err
		}
		for _, slot := range tx.changedSlots {
			db.txHist = append(db.txHist, txHistRef{table: tx.t.Schema.Name, slot: slot, pendingID: tx.pendingID})
		}
		return nil
	}
	// Autocommit: hold versionMu across version publish + apply so concurrent
	// snapshot readers never observe a new version before its rows/history are
	// applied. The WAL fsync/fdatasync still happens later outside DB.mu via the
	// group-commit barrier.
	db.core.versionMu.Lock()
	defer db.core.versionMu.Unlock()
	db.assignAutocommitVersionLocked(tx)
	if !tx.t.asyncWAL.Load() && db.deferGroupSync {
		tx.deferSync = true
		if err := tx.Commit(); err != nil {
			return err
		}
		db.stmtSync = append(db.stmtSync, walSyncReq{table: tx.t, bytes: tx.end, grace: db.stmtSyncGrace})
		return nil
	}
	return tx.Commit()
}

func (db *DB) syncPendingTxLocked(ends map[*Table]int64) error {
	if db.core != nil && db.core.walGroup != nil && len(ends) > 0 {
		tables := make([]*Table, 0, len(ends))
		targets := make([]int64, 0, len(ends))
		mirrored := true
		for t, end := range ends {
			if t.asyncWAL.Load() {
				continue
			}
			target, ok := t.mirrorTargetFor(end)
			if !ok {
				mirrored = false
				break
			}
			tables = append(tables, t)
			targets = append(targets, target)
		}
		if mirrored && len(tables) > 0 {
			return db.core.walGroup.waitTargets(tables, targets)
		}
	}
	var firstErr error
	for t, end := range ends {
		if t.asyncWAL.Load() {
			continue
		}
		if err := t.WaitSyncedBytes(end); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// checkFirstCommitterWinsLocked aborts a stale writer under REPEATABLE-READ /
// SERIALIZABLE isolation when another transaction committed a newer version of
// a row this transaction is about to commit.
func (db *DB) checkFirstCommitterWinsLocked() error {
	if db == nil || len(db.txHist) == 0 || !db.firstCommitterWinsEnabled() {
		return nil
	}
	type tableSlot struct {
		table string
		slot  uint64
	}
	checked := map[tableSlot]bool{}
	for _, ref := range db.txHist {
		key := tableSlot{table: ref.table, slot: ref.slot}
		if checked[key] {
			continue
		}
		checked[key] = true
		t := db.tableOrNil(ref.table)
		if t == nil {
			continue
		}
		t.mu.RLock()
		entries := t.rowHist[ref.slot]
		conflict := false
		for _, h := range entries {
			if h.pendingID != 0 {
				continue
			}
			if h.version > db.txSnapVersion {
				conflict = true
				break
			}
		}
		t.mu.RUnlock()
		if conflict {
			return &mysqlDiagnosticError{code: 1213, state: "40001", message: "Deadlock found when trying to get row lock; first-committer-wins aborted stale writer"}
		}
	}
	return nil
}

func (db *DB) CommitTransaction() error {
	if !db.txActive {
		db.clearTxLocked()
		return nil
	}
	commitStart := time.Now()
	if db.core != nil {
		db.core.statCommits.Add(1)
	}
	// 0. Commit-time first-committer-wins validation (REPEATABLE-READ and
	// SERIALIZABLE). Must happen before any durable commit decision frame.
	if err := db.checkFirstCommitterWinsLocked(); err != nil {
		if !db.catWriteHeld {
			db.catMu.Lock()
			_ = db.rollbackTransactionLocked()
			db.catMu.Unlock()
		} else {
			_ = db.rollbackTransactionLocked()
		}
		db.ClearQueryCache()
		db.recordPerfTx("ROLLED BACK")
		return err
	}
	hasWrites := len(db.txHist) > 0 || len(db.txPendingSync) > 0
	// 1. Append one durable commit-decision frame (walTxCommit) per table WAL,
	// then make all statement frames plus the decision frames durable with a
	// single group sync barrier per table (txcommit.log stays legacy-only).
	if hasWrites {
		ends := make(map[*Table]int64, len(db.txPendingSync))
		for t := range db.txPendingSync {
			end, err := t.appendTxCommitFrame(db.txID)
			if err != nil {
				return err
			}
			ends[t] = end
		}
		if err := db.syncPendingTxLocked(ends); err != nil {
			return err
		}
	}
	// 3. Publish a fresh monotonic commit version and patch pending pre-images.
	if len(db.txHist) > 0 {
		db.core.versionMu.Lock()
		db.core.version++
		commitVersion := db.core.version
		if db.snapState != nil {
			db.snapState.mu.Lock()
			db.snapState.latest = commitVersion
			db.snapState.mu.Unlock()
		}
		db.persistVersionLocked()
		db.core.versionMu.Unlock()
		for _, ref := range db.txHist {
			t := db.tableOrNil(ref.table)
			if t == nil {
				continue
			}
			if err := t.patchPendingHistory(ref.slot, ref.pendingID, commitVersion); err != nil {
				db.clearTxLocked()
				return err
			}
		}
	}
	db.releaseRowLocks()
	// Bump per-table query-cache generations for tables written by the
	// transaction. Statements bump eagerly, but a concurrent reader may cache
	// a pre-commit result between a statement bump and the commit; bumping at
	// commit guarantees those entries are invalidated.
	func() {
		if db.core == nil {
			return
		}
		db.core.genMu.Lock()
		defer db.core.genMu.Unlock()
		bumped := map[string]bool{}
		for _, ref := range db.txHist {
			if !bumped[ref.table] {
				bumped[ref.table] = true
				db.tableGen[ref.table]++
			}
		}
		for _, item := range db.txBinlog {
			for t := range item.tabs {
				if !bumped[t] {
					bumped[t] = true
					db.tableGen[t]++
				}
			}
		}
	}()
	touchedTables := len(db.txPendingSync)
	db.flushTxBinlogLocked()
	db.clearTxLocked()
	db.recordPerfTx("COMMITTED")
	if db.core != nil {
		db.core.noteCommit(time.Since(commitStart), touchedTables)
	}
	return nil
}

func (db *DB) clearTxLocked() {
	if db.txActive && db.core != nil {
		db.core.activeTx.Add(-1)
	}
	db.txActive = false
	db.txSnapVersion = 0
	db.txUndo = nil
	db.txSavepoints = nil
	db.txPendingSync = nil
	db.txVersion = 0
	db.txHist = nil
	db.txID = ""
	db.txIsolation = ""
	db.txBinlog = nil
}

func (db *DB) RollbackTransaction() error {
	if !db.txActive {
		return nil
	}
	if db.core != nil {
		db.core.statRollbacks.Add(1)
	}
	if !db.catWriteHeld {
		// Direct callers (wire cleanup, reset, replication) need the catalog
		// write latch because replayUndoLocked rebuilds db.indexes.
		db.catMu.Lock()
		err := db.rollbackTransactionLocked()
		db.catMu.Unlock()
		if err != nil {
			return err
		}
		db.ClearQueryCache()
		db.recordPerfTx("ROLLED BACK")
		return nil
	}
	if err := db.rollbackTransactionLocked(); err != nil {
		return err
	}
	db.ClearQueryCache()
	db.recordPerfTx("ROLLED BACK")
	return nil
}

// withTxnStateLock runs fn under the catalog write latch and db.mu, marking
// catalog write ownership for nested rollback/index-rebuild paths.
func (db *DB) withTxnStateLock(fn func() error) error {
	db.catMu.Lock()
	defer db.catMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()
	prev := db.catWriteHeld
	db.catWriteHeld = true
	defer func() { db.catWriteHeld = prev }()
	return fn()
}

func (db *DB) rollbackTransactionLocked() error {
	// Remove pending MVCC pre-images and revert live rows via undo images.
	for _, ref := range db.txHist {
		if t := db.tableOrNil(ref.table); t != nil {
			t.removePendingHistory(ref.slot, ref.pendingID)
		}
	}
	err := db.replayUndoLocked(db.txUndo)
	db.releaseRowLocks()
	db.clearTxLocked()
	return err
}

func (db *DB) RollbackToSavepoint(name string) error {
	if !db.txActive {
		return nil
	}
	if !db.catWriteHeld {
		db.catMu.Lock()
		defer db.catMu.Unlock()
	}
	name = strings.ToLower(strings.TrimSpace(name))
	sp, ok := db.txSavepoints[name]
	if !ok {
		return nil
	}
	toReplay := append([]txUndoEntry(nil), db.txUndo[sp.undoLen:]...)
	// Remove pending history entries recorded after the savepoint.
	if sp.histLen < len(db.txHist) {
		for _, ref := range db.txHist[sp.histLen:] {
			if t := db.tableOrNil(ref.table); t != nil {
				t.removePendingHistory(ref.slot, ref.pendingID)
			}
		}
		db.txHist = db.txHist[:sp.histLen]
	}
	if err := db.replayUndoLocked(toReplay); err != nil {
		return err
	}
	db.txUndo = db.txUndo[:sp.undoLen]
	for k, v := range db.txSavepoints {
		if v.undoLen > sp.undoLen {
			delete(db.txSavepoints, k)
		}
	}
	db.ClearQueryCache()
	return nil
}

func (db *DB) Savepoint(name string) error {
	if !db.txActive {
		return nil
	}
	if db.txSavepoints == nil {
		db.txSavepoints = map[string]txSavepoint{}
	}
	db.txSavepoints[strings.ToLower(strings.TrimSpace(name))] = txSavepoint{undoLen: len(db.txUndo), histLen: len(db.txHist)}
	return nil
}

func (db *DB) ReleaseSavepoint(name string) {
	if !db.txActive || db.txSavepoints == nil {
		return
	}
	delete(db.txSavepoints, strings.ToLower(strings.TrimSpace(name)))
}

func (db *DB) replayUndoLocked(entries []txUndoEntry) error {
	if len(entries) == 0 {
		return nil
	}
	byTable := map[string][]txUndoEntry{}
	for _, e := range entries {
		byTable[e.table] = append(byTable[e.table], e)
	}
	for name, list := range byTable {
		t := db.tableOrNil(name)
		if t == nil {
			continue
		}
		schema := t.Schema
		tx, err := t.Begin()
		if err != nil {
			return err
		}
		tx.noHistory = true
		tx.commitVersion = 0
		var freed []uint64
		for i := len(list) - 1; i >= 0; i-- {
			e := list[i]
			row := e.oldRow
			if !e.hadRow || len(row) == 0 {
				row = make([]byte, schema.RowWidth)
				row[0] = StatusEmpty
			}
			if err := tx.Put(e.slot, row); err != nil {
				_ = tx.Rollback()
				return err
			}
			if len(row) == 0 || row[0] != StatusLive {
				freed = append(freed, e.slot)
			}
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		if len(freed) > 0 {
			t.noteSlotsFreed(freed)
		}
	}
	return db.rebuildAllIndexesLocked()
}

func (db *DB) rebuildAllIndexesLocked() error {
	db.closeAllCompositeIndexesLocked()
	for name, t := range db.tables {
		idxMap := map[string]*HashIndex{}
		for _, col := range indexedColumns(t.Schema) {
			for _, old := range db.indexes[name] {
				_ = os.Remove(old.path)
				break
			}
			idx, err := buildIndexFromTable(t, t.Schema, col)
			if err != nil {
				return err
			}
			idxMap[col.Name] = idx
		}
		db.indexes[name] = idxMap
	}
	for name, t := range db.tempTables {
		idxMap := map[string]*HashIndex{}
		for _, col := range indexedColumns(t.Schema) {
			if old := db.tempIndexes[name][col.Name]; old != nil {
				_ = os.Remove(old.path)
			}
			idx, err := buildIndexFromTable(t, t.Schema, col)
			if err != nil {
				return err
			}
			idxMap[col.Name] = idx
		}
		if db.tempIndexes == nil {
			db.tempIndexes = map[string]map[string]*HashIndex{}
		}
		db.tempIndexes[name] = idxMap
	}
	return nil
}

// putRowUndoLocked records an undo image before writing a fixed-row change.
func (db *DB) putRowUndoLocked(t *Table, tx *Txn, slot uint64, newRow []byte) error {
	t.noteOnlineRowWrite(slot)
	needTrigger := len(db.triggers) > 0 && db.triggerDepth < 8
	needRowChange := db.writeEval && db.core != nil && !db.replicaApplying
	if !db.txActive && !needTrigger && !needRowChange {
		// Common path: the transaction captures the pre-image once for both
		// the WAL undo/history frame and the applied history entry.
		return tx.Put(slot, newRow)
	}
	oldRaw, err := tx.readPreimageCopy(slot)
	if err != nil {
		return err
	}
	if needTrigger {
		db.queueTriggerEventLocked(t, oldRaw, newRow)
	}
	if needRowChange {
		db.recordRowChange(t.Schema, oldRaw, newRow)
	}
	if db.txActive {
		e := txUndoEntry{table: t.Schema.Name, slot: slot}
		if slot < t.SlotCount() {
			e.hadRow = true
			e.oldRow = oldRaw
		}
		db.txUndo = append(db.txUndo, e)
		tx.pendingOwner = db.ownerID
		return tx.PutWithUndo(db.txID, slot, newRow, oldRaw)
	}
	return tx.PutWithPreimage(slot, newRow, oldRaw)
}

// putRowUndoRawLocked records a row change whose pre-image the caller already
// captured, avoiding a second old-row read and copy during commit/apply.
func (db *DB) putRowUndoRawLocked(t *Table, tx *Txn, slot uint64, newRow, oldRaw []byte) error {
	t.noteOnlineRowWrite(slot)
	if len(db.triggers) > 0 && db.triggerDepth < 8 {
		db.queueTriggerEventLocked(t, oldRaw, newRow)
	}
	if db.writeEval && db.core != nil && !db.replicaApplying {
		db.recordRowChange(t.Schema, oldRaw, newRow)
	}
	if db.txActive {
		e := txUndoEntry{table: t.Schema.Name, slot: slot}
		if oldRaw != nil && slot < t.SlotCount() {
			e.hadRow = true
			e.oldRow = oldRaw
		}
		db.txUndo = append(db.txUndo, e)
		tx.pendingOwner = db.ownerID
		oldForUndo := oldRaw
		if oldForUndo == nil {
			oldForUndo = t.emptyRow
		}
		return tx.PutWithUndo(db.txID, slot, newRow, oldForUndo)
	}
	return tx.PutWithPreimage(slot, newRow, oldRaw)
}
