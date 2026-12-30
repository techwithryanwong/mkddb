package mkddb

import (
	"errors"
	"fmt"
	"math/bits"
	"os"
	"sort"
	"time"
)

// ErrorCode extracts a MySQL error code and SQLSTATE from a diagnostic error,
// returning 0 and "" when the error carries no MySQL diagnostic metadata.
func ErrorCode(err error) (int, string) {
	var diag *mysqlDiagnosticError
	if errors.As(err, &diag) {
		return diag.code, diag.state
	}
	var coder interface{ MySQLCode() int }
	if errors.As(err, &coder) {
		return coder.MySQLCode(), ""
	}
	return 0, ""
}

// ViewNames returns all stored view names sorted.
func (db *DB) ViewNames() []string {
	if db == nil {
		return nil
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	names := make([]string, 0, len(db.views))
	for n := range db.views {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func (db *DB) configureTableHistory(t *Table) {
	if db == nil || t == nil || db.core == nil {
		return
	}
	t.historyMaxBytes = db.core.historyMaxBytes
	t.snapState = db.core.snapState
	t.historyDisabled.Store(db.core.historyDisabled)
	t.historyAuto.Store(db.core.historyAuto)
}

// TableFilePaths returns the data, WAL and history file paths for a table schema.
func TableFilePaths(dir string, schema *Schema) (dataPath, walPath, histPath string) {
	dataPath, walPath, _ = tablePaths(dir, schema)
	return dataPath, walPath, tableHistPath(dir, schema)
}

// HistoryDisabled reports whether persisted MVCC pre-image history is disabled
// for this database handle.
func (db *DB) HistoryDisabled() bool {
	return db != nil && db.core != nil && db.core.historyDisabled
}

// ClearHistory drops in-memory and on-disk MVCC pre-image history for all
// tables. Active snapshots are not consulted; use only from maintenance paths.
func (db *DB) ClearHistory() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	var firstErr error
	for _, t := range db.tables {
		t.mu.Lock()
		t.rowHist = map[uint64][]rowVersionEntry{}
		t.histSize = 0
		t.histMaxVersion = 0
		t.histBuf = t.histBuf[:0]
		t.histFlushOff = 0
		t.histVersion = histFormatV2
		t.histBufSince = time.Time{}
		if t.histFile != nil {
			if err := t.histFile.Truncate(0); err != nil && firstErr == nil {
				firstErr = err
			}
			_ = t.histFile.Sync()
		}
		t.mu.Unlock()
	}
	return firstErr
}

// Compact checkpoints all tables (emptying WALs), clears persisted MVCC
// history, optionally resets binary logs and GTID state, and — when the
// truncaterow_on_compact setting is on — compacts every table's row slots.
func (db *DB) Compact(resetBinlog bool) error {
	if err := db.ClearHistory(); err != nil {
		return err
	}
	if resetBinlog && db.core != nil {
		db.core.binlogMu.Lock()
		err := db.core.resetBinlogLocked(db.dir)
		db.core.binlogMu.Unlock()
		if err != nil {
			return err
		}
	}
	if db.TruncateRowOnCompactEnabled() {
		names := db.TableNames()
		sort.Strings(names)
		for _, name := range names {
			if db.isTempTable(name) {
				continue
			}
			if _, err := db.TruncateRow(name); err != nil {
				return err
			}
		}
	}
	return db.CheckpointAllParallel()
}

// VacuumTombstones rewrites StatusDeleted slots to StatusEmpty in place,
// preserving slot numbers (and therefore rowid primary keys), then rebuilds
// the used-slot sidecar and affected index caches. Slots whose pre-image is
// still required by an active snapshot view are left untouched (pruned pass).
func (db *DB) VacuumTombstones(table string) (int64, error) {
	if db == nil {
		return 0, fmt.Errorf("nil database")
	}
	db.catMu.Lock()
	defer db.catMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()
	clean := cleanTableToken(table)
	t := db.tableOrNil(clean)
	if t == nil {
		return 0, fmt.Errorf("table %q does not exist", clean)
	}
	hasActive := false
	var minActive uint64
	if db.snapState != nil {
		db.snapState.mu.Lock()
		for _, v := range db.snapState.active {
			if !hasActive || v < minActive {
				minActive = v
				hasActive = true
			}
		}
		db.snapState.mu.Unlock()
	}
	t.mu.Lock()
	t.ensureUsedReadyLocked()
	rowWidth := t.Schema.RowWidth
	var vacuumed int64
	var fallbackBuf []byte
	zeroRow := make([]byte, rowWidth)
	for wi, w := range t.usedWords {
		for w != 0 {
			bit := uint64(bits.TrailingZeros64(w))
			w &= w - 1
			slot := (uint64(wi) << 6) + bit
			if slot >= t.slotCount {
				break
			}
			off := t.SlotOffset(slot)
			var raw []byte
			if t.mmapOK && int(off)+rowWidth <= t.mmapLen {
				raw = t.mmap[off : int(off)+rowWidth]
			} else {
				if fallbackBuf == nil {
					fallbackBuf = make([]byte, rowWidth)
				}
				var err error
				raw, err = t.readRawAtLocked(slot, fallbackBuf)
				if err != nil {
					continue
				}
			}
			if len(raw) == 0 || raw[0] != StatusDeleted {
				continue
			}
			if hasActive {
				needed := len(t.rowHist[slot]) == 0
				for _, h := range t.rowHist[slot] {
					if h.pendingID != 0 || h.version > minActive {
						needed = true
						break
					}
				}
				if needed {
					continue
				}
			}
			if t.mmapOK && int(off)+rowWidth <= t.mmapLen {
				copy(t.mmap[off:int(off)+rowWidth], zeroRow)
				t.addDirtyRangeLocked(off, rowWidth)
			} else {
				if _, err := t.dataFile.WriteAt(zeroRow, off); err != nil {
					t.mu.Unlock()
					return vacuumed, err
				}
			}
			t.noteSlotFreed(slot)
			vacuumed++
		}
	}
	if vacuumed > 0 {
		t.writeSeq.Add(1)
	}
	t.mu.Unlock()
	if vacuumed > 0 {
		if err := t.saveUsedBitmap(); err != nil {
			return vacuumed, err
		}
		if err := db.rebuildIndexesAfterVacuumLocked(t); err != nil {
			return vacuumed, err
		}
	}
	return vacuumed, nil
}

func (db *DB) rebuildIndexesAfterVacuumLocked(t *Table) error {
	name := t.Schema.Name
	db.closeAllCompositeIndexesLocked()
	if db.secIdxMu != nil {
		db.secIdxMu.Lock()
		if m := db.secIdx[name]; m != nil {
			for _, c := range m {
				c.close()
			}
			delete(db.secIdx, name)
		}
		db.secIdxMu.Unlock()
	}
	idxMap := map[string]*HashIndex{}
	oldIndexes := db.indexes[name]
	removed := false
	for _, col := range indexedColumns(t.Schema) {
		if !removed {
			for _, old := range oldIndexes {
				_ = os.Remove(old.path)
				removed = true
				break
			}
		}
		idx, err := buildIndexFromTable(t, t.Schema, col)
		if err != nil {
			return err
		}
		idxMap[col.Name] = idx
	}
	db.indexes[name] = idxMap
	if db.core != nil {
		db.core.genMu.Lock()
		db.tableGen[name]++
		db.core.genMu.Unlock()
	}
	return nil
}
