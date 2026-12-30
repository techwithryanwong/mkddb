package mkddb

import (
	"fmt"
	"strings"
)

// CompositeOrderedIndex is a persisted ordered B-tree over a composite
// PRIMARY KEY or UNIQUE column group. It reuses the fixed-width tuple encoding
// and delta-overlay cache engine from secondary indexes, so prefix equality
// and range scans read mapped B-tree pages plus a bounded delta rather than
// materializing an entry slice. Exact uniqueness checks remain O(1) via the
// separate CompositeHashIndex sidecar.
type CompositeOrderedIndex struct {
	db     *DB
	schema *Schema
	group  []string
	cols   []*Column
	cache  *secondaryIndexCache
}

func compositeGroupColumns(s *Schema, group []string) []*Column {
	if s == nil || len(group) == 0 {
		return nil
	}
	cols := make([]*Column, len(group))
	for i, name := range group {
		col := s.ColumnByName(strings.ToLower(strings.TrimSpace(name)))
		if col == nil {
			return nil
		}
		cols[i] = col
	}
	return cols
}

func (db *DB) compositeOrderedIndexForLocked(schema *Schema, group []string) (*CompositeOrderedIndex, error) {
	if db == nil || schema == nil || len(group) == 0 {
		return nil, nil
	}
	cols := compositeGroupColumns(schema, group)
	if cols == nil {
		return nil, fmt.Errorf("composite group %v references unknown columns", group)
	}
	cache, err := db.secondaryIndexForLocked(schema.Name, cols)
	if err != nil || cache == nil {
		return nil, err
	}
	return &CompositeOrderedIndex{
		db:     db,
		schema: schema,
		group:  append([]string(nil), group...),
		cols:   cols,
		cache:  cache,
	}, nil
}

// prefixEntries returns entries whose leading columns equal prefixVals in index
// order (or reversed).
func (oi *CompositeOrderedIndex) prefixEntries(prefixVals []any, reverse bool) ([]secondaryIndexEntry, error) {
	if oi == nil || oi.cache == nil {
		return nil, nil
	}
	if len(prefixVals) > len(oi.cols) {
		return nil, nil
	}
	var conds []indexCond
	if len(prefixVals) > 0 {
		var ok bool
		conds, ok = secondaryIndexEqualityConds(prefixVals)
		if !ok {
			return nil, nil
		}
		if len(conds) > len(oi.cols) {
			conds = conds[:len(oi.cols)]
		}
	}
	return oi.db.secondaryIndexQueryEntries(oi.cache, oi.cols, conds, nil, reverse)
}

// prefixSlots returns slots matching the leading-column equality prefix.
func (oi *CompositeOrderedIndex) prefixSlots(prefixVals []any) ([]uint64, error) {
	entries, err := oi.prefixEntries(prefixVals, false)
	if err != nil {
		return nil, err
	}
	return secondaryEntriesToSlots(entries), nil
}

// rangeEntries returns entries matching arbitrary leading-column conditions.
func (oi *CompositeOrderedIndex) rangeEntries(conds []indexCond, params []any, reverse bool) ([]secondaryIndexEntry, error) {
	if oi == nil || oi.cache == nil {
		return nil, nil
	}
	return oi.db.secondaryIndexQueryEntries(oi.cache, oi.cols, conds, params, reverse)
}

// rangeSlots returns slots matching leading-column conditions.
func (oi *CompositeOrderedIndex) rangeSlots(conds []indexCond, params []any, reverse bool) ([]uint64, error) {
	entries, err := oi.rangeEntries(conds, params, reverse)
	if err != nil {
		return nil, err
	}
	return secondaryEntriesToSlots(entries), nil
}

func secondaryEntriesToSlots(entries []secondaryIndexEntry) []uint64 {
	if len(entries) == 0 {
		return nil
	}
	slots := make([]uint64, len(entries))
	for i, e := range entries {
		slots[i] = e.slot
	}
	return slots
}
