package mkddb

import (
	"fmt"
	"os"
	"sort"
	"strings"
)

// TableCompactReport describes the result of TRUNCATEROW for one table.
type TableCompactReport struct {
	Table                 string `json:"table"`
	RowID                 bool   `json:"rowid"`
	LiveRows              int64  `json:"live_rows"`
	SlotsBefore           uint64 `json:"slots_before"`
	SlotsAfter            uint64 `json:"slots_after"`
	DeletedSlots          int64  `json:"deleted_slots"`
	EmptySlots            int64  `json:"empty_slots"`
	ReclaimedSlots        uint64 `json:"reclaimed_slots"`
	IDsRemapped           int64  `json:"ids_remapped"`
	ForeignKeyRowsUpdated int64  `json:"foreign_key_rows_updated,omitempty"`
	RowWidth              int    `json:"row_width"`
	DataBytesBefore       int64  `json:"data_bytes_before"`
	DataBytesAfter        int64  `json:"data_bytes_after"`
	BytesFreed            int64  `json:"bytes_freed"`
	Changed               bool   `json:"changed"`
	Applied               bool   `json:"applied"`
}

// TruncateRow compacts the table's live rows into contiguous slots starting at
// slot 0, renumbers rowid integer primary keys to 1..N (and remaps referencing
// foreign-key columns), and truncates .fdb to 4096 + N*row_width.
func (db *DB) TruncateRow(table string) (*TableCompactReport, error) {
	if db == nil {
		return nil, fmt.Errorf("nil database")
	}
	name := cleanTableToken(table)
	if name == "" {
		return nil, fmt.Errorf("table name is required")
	}
	db.sessionMu.Lock()
	defer db.sessionMu.Unlock()
	db.catMu.Lock()
	defer db.catMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.isTempTable(name) {
		return nil, fmt.Errorf("cannot truncaterow temporary table %q", name)
	}
	if db.txActive || db.activeTxCount() > 0 {
		return nil, fmt.Errorf("cannot truncaterow while a transaction is active")
	}
	if db.readOnly {
		return nil, fmt.Errorf("database is read-only")
	}
	return db.truncateRowLocked(name)
}

func (db *DB) truncateRowLocked(name string) (*TableCompactReport, error) {
	name = cleanTableToken(name)
	schema, err := db.tableSchemaLocked(name)
	if err != nil {
		return nil, err
	}
	t := db.tables[schema.Name]
	if t == nil {
		return nil, fmt.Errorf("table %q does not exist", name)
	}
	report := &TableCompactReport{
		Table:    schema.Name,
		RowID:    schema.PKMode == "rowid" && schema.PrimaryKey != "",
		RowWidth: schema.RowWidth,
	}
	dataPath, _, _ := TableFilePaths(db.dir, schema)
	if st, serr := os.Stat(dataPath); serr == nil {
		report.DataBytesBefore = st.Size()
	}
	report.SlotsBefore = t.SlotCount()

	type compactRow struct {
		slot uint64
		vals map[string]any
	}
	var live []compactRow
	err = t.Scan(func(slot uint64, raw []byte) error {
		if len(raw) == 0 {
			report.EmptySlots++
			return nil
		}
		switch raw[0] {
		case StatusLive:
			m, derr := DecodeRow(schema, raw)
			if derr != nil {
				return derr
			}
			live = append(live, compactRow{slot: slot, vals: m})
		case StatusDeleted:
			report.DeletedSlots++
		default:
			report.EmptySlots++
		}
		return nil
	})
	if err != nil {
		return report, err
	}
	report.LiveRows = int64(len(live))
	if report.SlotsBefore > uint64(report.LiveRows+report.DeletedSlots) {
		report.EmptySlots = int64(report.SlotsBefore) - report.LiveRows - report.DeletedSlots
	}

	idMap := map[int64]int64{}
	if report.RowID {
		for i := range live {
			newID := int64(i + 1)
			oldID, ok := intSQL(live[i].vals[schema.PrimaryKey])
			if !ok || oldID < 1 {
				oldID = int64(live[i].slot + 1)
			}
			if oldID != newID {
				idMap[oldID] = newID
				report.IDsRemapped++
			}
			live[i].vals[schema.PrimaryKey] = newID
		}
		if len(idMap) > 0 {
			for _, fk := range schema.ForeignKeys {
				if strings.ToLower(fk.RefTable) != schema.Name {
					continue
				}
				refCols := fkRefColumns(fk, schema)
				for i, rc := range refCols {
					if i >= len(fk.Columns) || !strings.EqualFold(rc, schema.PrimaryKey) {
						continue
					}
					childCol := strings.ToLower(fk.Columns[i])
					if childCol == strings.ToLower(schema.PrimaryKey) {
						continue
					}
					for j := range live {
						if v, ok := intSQL(live[j].vals[childCol]); ok {
							if nv, found := idMap[v]; found && nv != v {
								live[j].vals[childCol] = nv
							}
						}
					}
				}
			}
		}
	}

	expectedBytes := int64(HeaderSize) + int64(report.LiveRows)*int64(schema.RowWidth)
	needRebuild := report.DeletedSlots > 0 || report.EmptySlots > 0 || report.IDsRemapped > 0 || report.DataBytesBefore != expectedBytes
	report.Changed = needRebuild
	if !needRebuild {
		report.SlotsAfter = report.SlotsBefore
		report.DataBytesAfter = report.DataBytesBefore
		return report, nil
	}

	rows := make([]map[string]any, len(live))
	for i := range live {
		rows[i] = live[i].vals
	}
	db.suppressFKCheck = true
	rebuildErr := db.rebuildTableWithSchemaLocked(schema.Name, schema, rows)
	db.suppressFKCheck = false
	if rebuildErr != nil {
		return report, rebuildErr
	}
	report.Applied = true
	report.SlotsAfter = uint64(len(rows))
	if report.SlotsBefore > report.SlotsAfter {
		report.ReclaimedSlots = report.SlotsBefore - report.SlotsAfter
	}
	if st, serr := os.Stat(dataPath); serr == nil {
		report.DataBytesAfter = st.Size()
	}
	report.BytesFreed = report.DataBytesBefore - report.DataBytesAfter

	if len(idMap) > 0 {
		parentPK := strings.ToLower(schema.PrimaryKey)
		remapped, rerr := db.remapForeignKeyChildrenLocked(schema.Name, map[string]map[int64]int64{parentPK: idMap})
		if rerr != nil {
			return report, rerr
		}
		report.ForeignKeyRowsUpdated = remapped
	}
	if len(db.pendingTriggers) > 0 {
		if err := db.firePendingTriggersLocked(); err != nil {
			return report, err
		}
	}
	return report, nil
}

func (db *DB) remapForeignKeyChildrenLocked(parent string, changedCols map[string]map[int64]int64) (int64, error) {
	if len(changedCols) == 0 {
		return 0, nil
	}
	type queueItem struct {
		table string
		cols  map[string]map[int64]int64
	}
	queue := []queueItem{{table: strings.ToLower(parent), cols: changedCols}}
	seenCol := map[string]bool{}
	var total int64
	db.suppressFKCheck = true
	defer func() { db.suppressFKCheck = false }()
	for len(queue) > 0 {
		item := queue[0]
		queue = queue[1:]
		names := make([]string, 0, len(db.cat.Tables))
		for n := range db.cat.Tables {
			names = append(names, n)
		}
		sort.Strings(names)
		for _, childName := range names {
			if childName == item.table {
				continue
			}
			childSchema := db.cat.Tables[childName]
			if childSchema == nil || childSchema.Name == "" {
				continue
			}
			parentSchema := db.cat.Tables[item.table]
			colMap := map[string]map[int64]int64{}
			for _, fk := range childSchema.ForeignKeys {
				if strings.ToLower(fk.RefTable) != item.table {
					continue
				}
				refCols := fkRefColumns(fk, parentSchema)
				for i, refCol := range refCols {
					if i >= len(fk.Columns) {
						break
					}
					m, ok := item.cols[strings.ToLower(refCol)]
					if !ok || len(m) == 0 {
						continue
					}
					childCol := strings.ToLower(fk.Columns[i])
					seenKey := childName + "\x00" + childCol
					if seenCol[seenKey] {
						continue
					}
					if colMap[childCol] == nil {
						colMap[childCol] = map[int64]int64{}
					}
					for oldV, newV := range m {
						colMap[childCol][oldV] = newV
					}
				}
			}
			if len(colMap) == 0 {
				continue
			}
			for col := range colMap {
				seenCol[childName+"\x00"+col] = true
			}
			// Include self-referencing FK columns of the child itself.
			applyMap := map[string]map[int64]int64{}
			for col, m := range colMap {
				applyMap[col] = m
			}
			for _, fk := range childSchema.ForeignKeys {
				if strings.ToLower(fk.RefTable) != childName {
					continue
				}
				refCols := fkRefColumns(fk, childSchema)
				for i, refCol := range refCols {
					if i >= len(fk.Columns) {
						break
					}
					m, ok := colMap[strings.ToLower(refCol)]
					if !ok {
						continue
					}
					target := strings.ToLower(fk.Columns[i])
					if _, exists := applyMap[target]; exists {
						continue
					}
					applyMap[target] = m
				}
			}
			rows, rerr := db.readRowsLocked(childName)
			if rerr != nil {
				return total, rerr
			}
			changedRows := int64(0)
			for _, row := range rows {
				rowChanged := false
				for col, m := range applyMap {
					v, ok := intSQL(row[col])
					if !ok {
						continue
					}
					if nv, found := m[v]; found && nv != v {
						row[col] = nv
						rowChanged = true
					}
				}
				if rowChanged {
					changedRows++
				}
			}
			if changedRows == 0 {
				continue
			}
			if err := db.rebuildTableWithSchemaLocked(childName, childSchema, rows); err != nil {
				return total, err
			}
			total += changedRows
			next := map[string]map[int64]int64{}
			for col, m := range applyMap {
				next[col] = m
			}
			queue = append(queue, queueItem{table: childName, cols: next})
		}
	}
	return total, nil
}
