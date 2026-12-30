package mkddb

import (
	"fmt"
	"os"
)

// TableSlotStats summarizes slot occupancy for a table.
type TableSlotStats struct {
	Table      string `json:"table"`
	Slots      uint64 `json:"slots"`
	Live       int64  `json:"live"`
	Deleted    int64  `json:"deleted"`
	Empty      int64  `json:"empty"`
	Free       uint64 `json:"free"`
	FreeCursor uint64 `json:"free_cursor"`
	RowWidth   int    `json:"row_width"`
	DataBytes  int64  `json:"data_bytes"`
}

func (t *Table) freeCursorHint() uint64 {
	return t.freeCursor.Load()
}

func (t *Table) storeFreeCursor(v uint64) {
	t.freeCursor.Store(v)
}

// noteSlotFreed resets the backfill cursor so a newly deleted slot is the next
// free row considered by future inserts.
func (t *Table) noteSlotFreed(slot uint64) {
	for {
		cur := t.freeCursor.Load()
		if slot >= cur {
			return
		}
		if t.freeCursor.CompareAndSwap(cur, slot) {
			return
		}
	}
}

func (t *Table) noteSlotsFreed(slots []uint64) {
	for _, s := range slots {
		t.noteSlotFreed(s)
	}
}

// SlotStats scans the table's slots and reports live/deleted/empty counts.
func (t *Table) SlotStats() TableSlotStats {
	stats := TableSlotStats{
		Table:      t.Schema.Name,
		Slots:      t.SlotCount(),
		FreeCursor: t.freeCursorHint(),
		RowWidth:   t.Schema.RowWidth,
	}
	_ = t.Scan(func(slot uint64, raw []byte) error {
		if len(raw) == 0 {
			stats.Empty++
			return nil
		}
		switch raw[0] {
		case StatusLive:
			stats.Live++
		case StatusDeleted:
			stats.Deleted++
		default:
			stats.Empty++
		}
		return nil
	})
	stats.Free = uint64(stats.Deleted + stats.Empty)
	if dataPath, _, _ := tablePaths(t.dir, t.Schema); dataPath != "" {
		if st, err := os.Stat(dataPath); err == nil {
			stats.DataBytes = st.Size()
		}
	}
	return stats
}

// TableSlotStats returns slot occupancy statistics for one table.
func (db *DB) TableSlotStats(name string) (*TableSlotStats, error) {
	if db == nil {
		return nil, fmt.Errorf("nil database")
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	clean := cleanTableToken(name)
	t := db.tableOrNil(clean)
	if t == nil {
		return nil, fmt.Errorf("table %q does not exist", clean)
	}
	stats := t.SlotStats()
	return &stats, nil
}

// TableBackfillRowInfo reports the per-table BACKFILL_ROW override (nil means
// inherit), the effective value, and the current global value.
func (db *DB) TableBackfillRowInfo(name string) (override *bool, effective bool, global bool, err error) {
	if db == nil {
		return nil, false, false, fmt.Errorf("nil database")
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	s, err := db.tableSchemaLocked(cleanTableToken(name))
	if err != nil {
		return nil, false, false, err
	}
	override = cloneBoolPtr(s.BackfillRow)
	global = db.BackfillRowGlobalEnabled()
	effective = global
	if override != nil {
		effective = *override
	}
	return override, effective, global, nil
}

// slotAllocator picks free fixed-width slots for insert paths. When backfill is
// enabled it reuses the lowest deleted/empty slot starting at the persisted
// cursor before appending at the end.
type slotAllocator struct {
	t          *Table
	backfill   bool
	cursor     uint64
	realSlots  uint64
	nextAppend uint64
	reserved   map[uint64]bool
}

func newSlotAllocator(t *Table, backfill bool) *slotAllocator {
	realSlots := t.SlotCount()
	cursor := t.freeCursorHint()
	if cursor > realSlots {
		cursor = 0
	}
	return &slotAllocator{
		t:          t,
		backfill:   backfill,
		cursor:     cursor,
		realSlots:  realSlots,
		nextAppend: realSlots,
		reserved:   map[uint64]bool{},
	}
}

// reserve marks a slot as used by an explicit id or earlier row in the batch.
func (a *slotAllocator) reserve(slot uint64) {
	a.reserved[slot] = true
	if slot >= a.nextAppend {
		a.nextAppend = slot + 1
	}
}

func (a *slotAllocator) isReserved(slot uint64) bool {
	return a.reserved[slot]
}

// release returns a reservation that ended up not being written (e.g. an
// auto-increment slot consumed by ON DUPLICATE KEY UPDATE).
func (a *slotAllocator) release(slot uint64) {
	delete(a.reserved, slot)
	if a.backfill && slot < a.cursor {
		a.cursor = slot
	}
}

// take allocates the next slot: lowest free slot when backfill is on, otherwise
// the next append slot.
func (a *slotAllocator) take() (uint64, error) {
	if !a.backfill {
		slot := a.nextAppend
		a.nextAppend++
		a.reserved[slot] = true
		return slot, nil
	}
	scan := a.cursor
	if scan < a.realSlots {
		for slot := scan; slot < a.realSlots; slot++ {
			if a.reserved[slot] {
				continue
			}
			raw, err := a.t.ReadRow(slot)
			if err != nil {
				return 0, err
			}
			if len(raw) == 0 || raw[0] != StatusLive {
				a.cursor = slot + 1
				a.reserved[slot] = true
				return slot, nil
			}
		}
		a.cursor = a.realSlots
	}
	start := a.cursor
	if start < a.realSlots {
		start = a.realSlots
	}
	for slot := start; slot < a.nextAppend; slot++ {
		if a.reserved[slot] {
			continue
		}
		a.cursor = slot + 1
		a.reserved[slot] = true
		return slot, nil
	}
	slot := a.nextAppend
	a.nextAppend++
	a.reserved[slot] = true
	a.cursor = slot + 1
	return slot, nil
}

// commit persists the advanced free-slot cursor for backfill tables.
func (a *slotAllocator) commit() {
	if a.backfill && a.t != nil {
		a.t.storeFreeCursor(a.cursor)
	}
}
