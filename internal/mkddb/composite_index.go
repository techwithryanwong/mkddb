package mkddb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
)

const (
	compositeIndexMagic      = "MKCMPIX1"
	compositeIndexVersion    = uint32(1)
	compositeIndexHeaderSize = 128
	compositeMinCapacity     = 16
	compositeEmptyRowid      = uint64(0)
	compositeTombstoneRowid  = ^uint64(0)
)

// CompositeHashIndex is a fixed-key open-addressing unique index backed by a
// memory-mapped sidecar file. Rowids are stored as slot+1 so a freshly
// truncated zero-filled file is already entirely empty.
type CompositeHashIndex struct {
	mu         sync.RWMutex
	path       string
	keyLen     int
	capacity   int
	count      int
	tombstones int
	slots      []byte
	mapping    []byte
	file       *os.File
	schemaHash string
	groupKey   string
	closed     bool
}

func compositeUniqueGroups(s *Schema) [][]string {
	var groups [][]string
	if s == nil {
		return groups
	}
	if s.PKMode == "composite" && len(s.PrimaryColumns) > 0 {
		groups = append(groups, append([]string(nil), s.PrimaryColumns...))
	}
	for _, g := range s.UniqueGroups {
		if len(g) > 1 {
			groups = append(groups, append([]string(nil), g...))
		}
	}
	return groups
}

func compositeGroupKey(group []string) string {
	names := make([]string, len(group))
	for i, n := range group {
		names[i] = strings.ToLower(strings.TrimSpace(n))
	}
	return strings.Join(names, ",")
}

func compositeKeyLen(s *Schema, group []string) (int, error) {
	if len(group) == 0 {
		return 0, fmt.Errorf("empty composite key group")
	}
	n := len(group) - 1
	for _, name := range group {
		col := s.ColumnByName(strings.ToLower(name))
		if col == nil {
			return 0, fmt.Errorf("constraint column %q not found", name)
		}
		n += col.Type.Width()
	}
	if n <= 0 {
		return 0, fmt.Errorf("invalid composite key width %d", n)
	}
	return n, nil
}

func nextCompositeCapacity(want int) int {
	c := compositeMinCapacity
	for c < want {
		c <<= 1
	}
	return c
}

func (h *CompositeHashIndex) slotSize() int { return h.keyLen + 8 }

func compositeRowidAt(slots []byte, slot int, keyLen int) uint64 {
	off := slot*(keyLen+8) + keyLen
	return binary.LittleEndian.Uint64(slots[off : off+8])
}

func compositeSetRowid(slots []byte, slot int, keyLen int, rid uint64) {
	off := slot*(keyLen+8) + keyLen
	binary.LittleEndian.PutUint64(slots[off:off+8], rid)
}

func compositeKeyAt(slots []byte, slot int, keyLen int) []byte {
	off := slot * (keyLen + 8)
	return slots[off : off+keyLen]
}

func (h *CompositeHashIndex) writeHeaderLocked() {
	if len(h.mapping) < compositeIndexHeaderSize {
		return
	}
	hdr := h.mapping[:compositeIndexHeaderSize]
	for i := range hdr {
		hdr[i] = 0
	}
	copy(hdr[0:8], compositeIndexMagic)
	binary.LittleEndian.PutUint32(hdr[8:12], compositeIndexVersion)
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(h.keyLen))
	binary.LittleEndian.PutUint64(hdr[16:24], uint64(h.capacity))
	binary.LittleEndian.PutUint64(hdr[24:32], uint64(h.count))
	copy(hdr[32:96], []byte(h.schemaHash))
	binary.LittleEndian.PutUint64(hdr[96:104], fnv64a([]byte(h.groupKey)))
}

func createCompositeHashIndex(path string, keyLen int, capHint int, schemaHash, groupKey string) (*CompositeHashIndex, error) {
	if keyLen <= 0 {
		return nil, fmt.Errorf("invalid composite key length %d", keyLen)
	}
	want := capHint
	if want > 0 {
		want = want*10/7 + 1
	}
	cap := nextCompositeCapacity(want)
	slotSz := keyLen + 8
	size := compositeIndexHeaderSize + cap*slotSz
	if int64(size) != int64(compositeIndexHeaderSize)+int64(cap)*int64(slotSz) {
		return nil, fmt.Errorf("composite index size overflow")
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	if err := f.Truncate(int64(size)); err != nil {
		f.Close()
		os.Remove(path)
		return nil, err
	}
	mmap, err := syscall.Mmap(int(f.Fd()), 0, size, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		f.Close()
		os.Remove(path)
		return nil, fmt.Errorf("composite index mmap: %w", err)
	}
	h := &CompositeHashIndex{
		path:       path,
		keyLen:     keyLen,
		capacity:   cap,
		slots:      mmap[compositeIndexHeaderSize:],
		mapping:    mmap,
		file:       f,
		schemaHash: schemaHash,
		groupKey:   groupKey,
	}
	h.writeHeaderLocked()
	return h, nil
}

func (h *CompositeHashIndex) unmapped() bool {
	return h == nil || h.closed || h.slots == nil
}

func (h *CompositeHashIndex) Find(key []byte) (uint64, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.findLocked(key)
}

func (h *CompositeHashIndex) findLocked(key []byte) (uint64, bool) {
	if h.unmapped() || len(key) != h.keyLen {
		return 0, false
	}
	mask := h.capacity - 1
	base := int(fnv64a(key) & uint64(mask))
	for probe := 0; probe < h.capacity; probe++ {
		i := (base + probe) & mask
		rid := compositeRowidAt(h.slots, i, h.keyLen)
		if rid == compositeEmptyRowid {
			return 0, false
		}
		if rid == compositeTombstoneRowid {
			continue
		}
		if bytes.Equal(compositeKeyAt(h.slots, i, h.keyLen), key) {
			return rid - 1, true
		}
	}
	return 0, false
}

func (h *CompositeHashIndex) Insert(key []byte, slot uint64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.unmapped() {
		return fmt.Errorf("composite index closed")
	}
	if len(key) != h.keyLen {
		return fmt.Errorf("composite index key length %d != %d", len(key), h.keyLen)
	}
	if existing, found := h.findLocked(key); found {
		if existing != slot {
			return fmt.Errorf("duplicate composite key")
		}
		return nil
	}
	if capacity := hashCapacityAfterInsert(h.capacity, h.count, h.tombstones, compositeMinCapacity); capacity != 0 {
		if err := h.rehashLocked(capacity); err != nil {
			return err
		}
	}
	mask := h.capacity - 1
	base := int(fnv64a(key) & uint64(mask))
	firstTomb := -1
	for probe := 0; probe < h.capacity; probe++ {
		i := (base + probe) & mask
		rid := compositeRowidAt(h.slots, i, h.keyLen)
		if rid == compositeEmptyRowid {
			if firstTomb >= 0 {
				i = firstTomb
				h.tombstones--
			}
			copy(compositeKeyAt(h.slots, i, h.keyLen), key)
			compositeSetRowid(h.slots, i, h.keyLen, slot+1)
			h.count++
			return nil
		}
		if rid == compositeTombstoneRowid {
			if firstTomb < 0 {
				firstTomb = i
			}
			continue
		}
		if bytes.Equal(compositeKeyAt(h.slots, i, h.keyLen), key) {
			return fmt.Errorf("duplicate composite key")
		}
	}
	return fmt.Errorf("composite index full")
}

func (h *CompositeHashIndex) Delete(key []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.unmapped() || len(key) != h.keyLen {
		return
	}
	mask := h.capacity - 1
	base := int(fnv64a(key) & uint64(mask))
	for probe := 0; probe < h.capacity; probe++ {
		i := (base + probe) & mask
		rid := compositeRowidAt(h.slots, i, h.keyLen)
		if rid == compositeEmptyRowid {
			return
		}
		if rid == compositeTombstoneRowid {
			continue
		}
		if bytes.Equal(compositeKeyAt(h.slots, i, h.keyLen), key) {
			compositeSetRowid(h.slots, i, h.keyLen, compositeTombstoneRowid)
			h.count--
			h.tombstones++
			return
		}
	}
}

func (h *CompositeHashIndex) rehashLocked(newCap int) error {
	if newCap <= 0 || newCap > (int(^uint(0)>>1)-compositeIndexHeaderSize)/h.slotSize() {
		return fmt.Errorf("composite index capacity overflow")
	}
	slotSz := h.keyLen + 8
	newSize := compositeIndexHeaderSize + newCap*slotSz
	tmpPath := h.path + ".grow"
	nf, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if err := nf.Truncate(int64(newSize)); err != nil {
		nf.Close()
		os.Remove(tmpPath)
		return err
	}
	nmap, err := syscall.Mmap(int(nf.Fd()), 0, newSize, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		nf.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("composite index grow mmap: %w", err)
	}
	newSlots := nmap[compositeIndexHeaderSize:]
	newMask := newCap - 1
	newCount := 0
	for i := 0; i < h.capacity; i++ {
		rid := compositeRowidAt(h.slots, i, h.keyLen)
		if rid == compositeEmptyRowid || rid == compositeTombstoneRowid {
			continue
		}
		key := compositeKeyAt(h.slots, i, h.keyLen)
		base := int(fnv64a(key) & uint64(newMask))
		placed := false
		for probe := 0; probe < newCap; probe++ {
			j := (base + probe) & newMask
			if compositeRowidAt(newSlots, j, h.keyLen) == compositeEmptyRowid {
				copy(compositeKeyAt(newSlots, j, h.keyLen), key)
				compositeSetRowid(newSlots, j, h.keyLen, rid)
				newCount++
				placed = true
				break
			}
		}
		if !placed {
			syscall.Munmap(nmap)
			nf.Close()
			os.Remove(tmpPath)
			return fmt.Errorf("composite index grow failed")
		}
	}
	oldMap := h.mapping
	oldFile := h.file
	if err := os.Rename(tmpPath, h.path); err != nil {
		syscall.Munmap(nmap)
		nf.Close()
		os.Remove(tmpPath)
		return err
	}
	_ = syscall.Munmap(oldMap)
	if oldFile != nil {
		_ = oldFile.Close()
	}
	h.file = nf
	h.mapping = nmap
	h.slots = newSlots
	h.capacity = newCap
	h.count = newCount
	h.tombstones = 0
	h.writeHeaderLocked()
	return nil
}

func (h *CompositeHashIndex) Close() error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	h.closed = true
	var err error
	if h.mapping != nil {
		if uerr := syscall.Munmap(h.mapping); uerr != nil && err == nil {
			err = uerr
		}
		h.mapping = nil
		h.slots = nil
	}
	if h.file != nil {
		if cerr := h.file.Close(); cerr != nil && err == nil {
			err = cerr
		}
		h.file = nil
	}
	if h.path != "" {
		_ = os.Remove(h.path)
	}
	return err
}

func (db *DB) compositeIndexPath(schema *Schema, group []string) string {
	key := compositeGroupKey(group)
	return filepath.Join(db.dir, fmt.Sprintf("%s.%016x.cidx", fileBase(schema.Name), fnv64a([]byte(key))))
}

func (db *DB) lookupCompositeIndex(schema *Schema, group []string) *CompositeHashIndex {
	if db == nil || db.core == nil || schema == nil {
		return nil
	}
	key := compositeGroupKey(group)
	db.core.compIdxMu.Lock()
	if db.core.compIdx == nil {
		db.core.compIdxMu.Unlock()
		return nil
	}
	var stale *CompositeHashIndex
	var out *CompositeHashIndex
	if m := db.core.compIdx[strings.ToLower(schema.Name)]; m != nil {
		idx := m[key]
		if idx != nil {
			if idx.schemaHash == schema.SchemaHash {
				out = idx
			} else {
				stale = idx
				delete(m, key)
			}
		}
	}
	db.core.compIdxMu.Unlock()
	if stale != nil {
		_ = stale.Close()
	}
	return out
}

func (db *DB) compositeIndexForLocked(schema *Schema, group []string) (*CompositeHashIndex, error) {
	if db == nil || schema == nil || len(group) == 0 {
		return nil, nil
	}
	if db.isTempTable(schema.Name) {
		return nil, nil
	}
	key := compositeGroupKey(group)
	var stale *CompositeHashIndex
	db.core.compIdxMu.Lock()
	if db.core.compIdx != nil {
		if m := db.core.compIdx[strings.ToLower(schema.Name)]; m != nil {
			if idx := m[key]; idx != nil {
				if idx.schemaHash == schema.SchemaHash {
					db.core.compIdxMu.Unlock()
					return idx, nil
				}
				stale = idx
				delete(m, key)
			}
		}
	}
	db.core.compIdxMu.Unlock()
	if stale != nil {
		_ = stale.Close()
	}

	keyLen, err := compositeKeyLen(schema, group)
	if err != nil {
		return nil, err
	}
	t := db.tableOrNil(schema.Name)
	if t == nil {
		return nil, fmt.Errorf("table %q does not exist", schema.Name)
	}
	capHint := int(t.SlotCount())
	if capHint < 0 {
		capHint = 0
	}
	path := db.compositeIndexPath(schema, group)
	idx, err := createCompositeHashIndex(path, keyLen, capHint, schema.SchemaHash, key)
	if err != nil {
		return nil, err
	}
	groupCols := make([]int, len(group))
	for i, cn := range group {
		ci := schema.ColumnIndex(strings.ToLower(cn))
		if ci < 0 {
			_ = idx.Close()
			return nil, fmt.Errorf("constraint column %q not found", cn)
		}
		groupCols[i] = ci
	}
	vals := map[string]any{}
	err = t.Scan(func(slot uint64, raw []byte) error {
		if raw[0] != StatusLive {
			return nil
		}
		for k := range vals {
			delete(vals, k)
		}
		for i, ci := range groupCols {
			v, derr := DecodeColumn(schema, ci, raw)
			if derr != nil {
				return derr
			}
			if v == nil {
				return nil
			}
			vals[strings.ToLower(group[i])] = v
		}
		kb, kerr := keyValuesForGroup(schema, group, vals)
		if kerr != nil {
			return kerr
		}
		if kb == nil {
			return nil
		}
		if len(kb) != keyLen {
			return fmt.Errorf("composite key width %d != expected %d", len(kb), keyLen)
		}
		if ierr := idx.Insert(kb, slot); ierr != nil {
			return ierr
		}
		return nil
	})
	if err != nil {
		_ = idx.Close()
		return nil, fmt.Errorf("build composite index %s(%s): %w", schema.Name, key, err)
	}
	db.core.compIdxMu.Lock()
	if db.core.compIdx == nil {
		db.core.compIdx = map[string]map[string]*CompositeHashIndex{}
	}
	tname := strings.ToLower(schema.Name)
	if db.core.compIdx[tname] == nil {
		db.core.compIdx[tname] = map[string]*CompositeHashIndex{}
	}
	if existing := db.core.compIdx[tname][key]; existing != nil {
		db.core.compIdxMu.Unlock()
		_ = idx.Close()
		return existing, nil
	}
	db.core.compIdx[tname][key] = idx
	db.core.compIdxMu.Unlock()
	return idx, nil
}

func (db *DB) dropCompositeIndexesLocked(table string) {
	if db == nil || db.core == nil {
		return
	}
	tname := strings.ToLower(strings.TrimSpace(table))
	db.core.compIdxMu.Lock()
	var toClose []*CompositeHashIndex
	if db.core.compIdx != nil {
		if m := db.core.compIdx[tname]; m != nil {
			for _, idx := range m {
				toClose = append(toClose, idx)
			}
			delete(db.core.compIdx, tname)
		}
	}
	db.core.compIdxMu.Unlock()
	for _, idx := range toClose {
		_ = idx.Close()
	}
}

func (db *DB) closeAllCompositeIndexesLocked() {
	if db == nil || db.core == nil {
		return
	}
	db.core.compIdxMu.Lock()
	var toClose []*CompositeHashIndex
	for _, m := range db.core.compIdx {
		for _, idx := range m {
			toClose = append(toClose, idx)
		}
	}
	db.core.compIdx = nil
	db.core.compIdxMu.Unlock()
	for _, idx := range toClose {
		_ = idx.Close()
	}
}

func compositeUniqueGroupName(s *Schema, group []string) string {
	want := compositeGroupKey(group)
	if s != nil && s.PKMode == "composite" && compositeGroupKey(s.PrimaryColumns) == want {
		return "PRIMARY"
	}
	if s != nil {
		for _, idx := range s.Indexes {
			if idx.Unique && compositeGroupKey(idx.Columns) == want && idx.Name != "" {
				return idx.Name
			}
		}
	}
	return group[0]
}
