package mkddb

import "strings"

// effectiveIsolation returns the normalized session/transaction isolation level.
// Empty means legacy default behavior (READ-COMMITTED write semantics with
// snapshot-version visibility inside explicit transactions).
func (db *DB) effectiveIsolation() string {
	if db == nil {
		return ""
	}
	lvl := strings.TrimSpace(db.txIsolation)
	if lvl == "" && db.sessionVars != nil {
		lvl = db.sessionVars["transaction_isolation"]
		if lvl == "" {
			lvl = db.sessionVars["tx_isolation"]
		}
	}
	if lvl == "" && db.core != nil {
		db.core.varsMu.Lock()
		if db.core.globalVars != nil {
			lvl = strings.TrimSpace(db.core.globalVars["transaction_isolation"])
			if lvl == "" {
				lvl = strings.TrimSpace(db.core.globalVars["tx_isolation"])
			}
		}
		db.core.varsMu.Unlock()
	}
	if lvl == "" {
		return ""
	}
	lvl = strings.ToUpper(lvl)
	lvl = strings.NewReplacer("-", " ", "_", " ").Replace(lvl)
	return strings.Join(strings.Fields(lvl), " ")
}

func (db *DB) firstCommitterWinsEnabled() bool {
	switch db.effectiveIsolation() {
	case "REPEATABLE READ", "SERIALIZABLE":
		return true
	}
	return false
}

// readSnapshotVersion returns the version used for visibility on this
// session: its transaction snapshot when inside an explicit transaction, or
// the latest committed version otherwise.
func (db *DB) readSnapshotVersion() uint64 {
	if db == nil {
		return 0
	}
	if db.txActive && db.txSnapVersion != 0 && !db.writeEval {
		switch db.effectiveIsolation() {
		case "READ COMMITTED", "READ UNCOMMITTED":
			// Read-committed sessions use the latest committed version.
		default:
			return db.txSnapVersion
		}
	}
	if db.core != nil {
		db.core.versionMu.Lock()
		v := db.core.version
		db.core.versionMu.Unlock()
		return v
	}
	return 0
}

func (db *DB) activeTxCount() int32 {
	if db == nil || db.core == nil {
		return 0
	}
	return db.core.activeTx.Load()
}

// visibleRawLocked returns the row image visible to this session given the
// current live row plus persisted version history. Own pending writes are
// visible; other sessions' uncommitted pending writes and commits newer than
// this session's snapshot are hidden behind their pre-images.
func (db *DB) visibleRawLocked(t *Table, slot uint64, raw []byte) []byte {
	if db == nil || db.core == nil || t.snapshotBase != nil {
		return raw
	}
	if len(t.rowHist) == 0 {
		return raw
	}
	entries := t.rowHist[slot]
	if len(entries) == 0 {
		return raw
	}
	snapV := db.readSnapshotVersion()
	for _, h := range entries {
		if h.pendingID != 0 {
			if h.owner != 0 && h.owner == db.ownerID {
				continue
			}
			return h.old
		}
		if h.version > snapV {
			return h.old
		}
	}
	return raw
}

func (db *DB) readVisibleRow(t *Table, slot uint64) ([]byte, error) {
	if db == nil || db.core == nil || t.snapshotBase != nil || (db.activeTxCount() == 0) {
		return t.ReadRow(slot)
	}
	var out []byte
	err := t.WithRawRow(slot, func(raw []byte) error {
		vis := db.visibleRawLocked(t, slot, raw)
		out = make([]byte, len(vis))
		copy(out, vis)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// scanVisibleTable scans rows of t applying session visibility rules.
func (db *DB) scanVisibleTable(t *Table, fn func(slot uint64, raw []byte) error) error {
	if db == nil || db.core == nil || t.snapshotBase != nil || db.activeTxCount() == 0 {
		return t.Scan(fn)
	}
	t.ensureUsedReady()
	t.mu.RLock()
	defer t.mu.RUnlock()
	var scanned int64
	err := t.scanRangeLocked(0, t.slotCount, func(slot uint64, raw []byte) error {
		scanned++
		return fn(slot, db.visibleRawLocked(t, slot, raw))
	})
	if db.core.readDepth.Load() > 0 {
		db.core.noteRowsScanned(scanned)
	}
	return err
}
