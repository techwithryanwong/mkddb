package mkddb

import (
	"fmt"
	"strings"
)

type renamePlanEntry struct {
	oldName string
	newName string
	schema  *Schema
	rows    []map[string]any
}

func (db *DB) renameTablesAtomicLocked(pairs [][2]string) error {
	if len(pairs) == 0 {
		return nil
	}
	sourceSet := map[string]bool{}
	plans := make([]renamePlanEntry, 0, len(pairs))
	for _, p := range pairs {
		oldName := strings.ToLower(p[0])
		newName := strings.ToLower(p[1])
		if !validIdent(newName) {
			return fmt.Errorf("invalid table name %q", newName)
		}
		src, err := db.tableSchemaLocked(oldName)
		if err != nil {
			return err
		}
		rows, err := db.readRowsLocked(oldName)
		if err != nil {
			return err
		}
		sourceSet[oldName] = true
		plans = append(plans, renamePlanEntry{oldName: oldName, newName: newName, schema: src, rows: rows})
	}
	// New names may only collide with tables being renamed in this statement.
	for _, pl := range plans {
		if _, exists := db.cat.Tables[pl.newName]; exists && !sourceSet[pl.newName] {
			return fmt.Errorf("table %q already exists", pl.newName)
		}
	}
	// Remove all old tables first so swaps and chains work.
	removed := map[string]bool{}
	for _, pl := range plans {
		if removed[pl.oldName] {
			continue
		}
		if err := db.dropTableLocked(pl.oldName, false); err != nil {
			return err
		}
		removed[pl.oldName] = true
	}
	for _, pl := range plans {
		cp := cloneSchema(pl.schema)
		cp.Name = pl.newName
		cp.SchemaHash = ""
		h, err := cp.computeHash()
		if err != nil {
			return err
		}
		cp.SchemaHash = h
		if err := cp.Validate(); err != nil {
			return err
		}
		if err := db.createTableLocked(cp); err != nil {
			return err
		}
		if len(pl.rows) > 0 {
			if _, err := db.insertRowMapsLocked(cp, pl.rows, nil, false, nil); err != nil {
				_ = db.dropTableLocked(pl.newName, true)
				return err
			}
		}
	}
	return nil
}
