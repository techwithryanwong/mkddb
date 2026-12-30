package mkddb

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

const (
	indexHeaderSize = 128
	indexMagic      = "FIXIDX01"
	indexFormatVer  = uint32(1)
	hashMinCapacity = 1024
	emptyRowid      = ^uint64(0)
	tombstoneRowid  = ^uint64(0) - 1
)

// HashIndex is a fixed-width open-addressing hash index (key bytes + rowid).
type HashIndex struct {
	mu         sync.RWMutex
	path       string
	keyLen     int
	col        *Column
	schemaHash string
	capacity   int
	count      int
	tombstones int
	slots      []byte // capacity * (keyLen + 8)
}

func indexPath(dir string, schema *Schema, col *Column) string {
	return filepath.Join(dir, fmt.Sprintf("%s.%s.idx", fileBase(schema.Name), fileBase(col.Name)))
}

func newHashIndex(dir string, schema *Schema, col *Column) *HashIndex {
	capacity := hashMinCapacity
	idx := &HashIndex{
		path:       indexPath(dir, schema, col),
		keyLen:     col.Width,
		col:        col,
		schemaHash: schema.SchemaHash,
		capacity:   capacity,
		slots:      make([]byte, capacity*(col.Width+8)),
	}
	for i := 0; i < capacity; i++ {
		idx.setRowid(i, emptyRowid)
	}
	return idx
}

func (h *HashIndex) slotSize() int { return h.keyLen + 8 }
func (h *HashIndex) keyAt(i int) []byte {
	off := i * h.slotSize()
	return h.slots[off : off+h.keyLen]
}
func (h *HashIndex) rowidAt(i int) uint64 {
	off := i*h.slotSize() + h.keyLen
	return binary.LittleEndian.Uint64(h.slots[off : off+8])
}
func (h *HashIndex) setRowid(i int, rid uint64) {
	off := i*h.slotSize() + h.keyLen
	binary.LittleEndian.PutUint64(h.slots[off:off+8], rid)
}

func fnv64a(b []byte) uint64 {
	h := uint64(1469598103934665603)
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return h
}

func (h *HashIndex) Find(key []byte) (uint64, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.findLocked(key)
}

func (h *HashIndex) findLocked(key []byte) (uint64, bool) {
	if len(key) != h.keyLen {
		return 0, false
	}
	mask := h.capacity - 1
	base := int(fnv64a(key) & uint64(mask))
	for probe := 0; probe < h.capacity; probe++ {
		i := (base + probe) & mask
		rid := h.rowidAt(i)
		if rid == emptyRowid {
			return 0, false
		}
		if rid == tombstoneRowid {
			continue
		}
		if string(h.keyAt(i)) == string(key) {
			return rid, true
		}
	}
	return 0, false
}

func (h *HashIndex) Insert(key []byte, rowid uint64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.insertLocked(key, rowid)
}

func (h *HashIndex) insertLocked(key []byte, rowid uint64) error {
	if len(key) != h.keyLen {
		return fmt.Errorf("index key length %d != %d", len(key), h.keyLen)
	}
	if capacity := hashCapacityAfterInsert(h.capacity, h.count, h.tombstones, hashMinCapacity); capacity != 0 {
		h.rehash(capacity)
	}
	return h.insertSlot(key, rowid)
}

func (h *HashIndex) insertSlot(key []byte, rowid uint64) error {
	mask := h.capacity - 1
	base := int(fnv64a(key) & uint64(mask))
	firstTomb := -1
	for probe := 0; probe < h.capacity; probe++ {
		i := (base + probe) & mask
		rid := h.rowidAt(i)
		if rid == emptyRowid {
			if firstTomb >= 0 {
				i = firstTomb
				h.tombstones--
			}
			copy(h.keyAt(i), key)
			h.setRowid(i, rowid)
			h.count++
			return nil
		}
		if rid == tombstoneRowid {
			if firstTomb < 0 {
				firstTomb = i
			}
			continue
		}
		if string(h.keyAt(i)) == string(key) {
			return fmt.Errorf("duplicate key for column %s", h.col.Name)
		}
	}
	return fmt.Errorf("hash index full for column %s", h.col.Name)
}

func (h *HashIndex) Delete(key []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(key) != h.keyLen {
		return
	}
	mask := h.capacity - 1
	base := int(fnv64a(key) & uint64(mask))
	for probe := 0; probe < h.capacity; probe++ {
		i := (base + probe) & mask
		rid := h.rowidAt(i)
		if rid == emptyRowid {
			return
		}
		if rid == tombstoneRowid {
			continue
		}
		if string(h.keyAt(i)) == string(key) {
			h.setRowid(i, tombstoneRowid)
			h.count--
			h.tombstones++
			return
		}
	}
}

// Rehash when occupied slots reach 70%. Grow only when live keys need
// the room. Shrinking has a lower threshold to avoid resize oscillation.
func hashCapacityAfterInsert(capacity, live, tombstones, minimum int) int {
	if live+1 >= capacity*7/10 {
		return capacity * 2
	}
	if live+tombstones+1 >= capacity*7/10 {
		return hashShrinkCapacity(capacity, live+1, minimum)
	}
	return 0
}

func hashShrinkCapacity(capacity, live, minimum int) int {
	for capacity > minimum && live < capacity/4 {
		capacity /= 2
	}
	return capacity
}

func (h *HashIndex) rehash(newCap int) {
	oldSlots := h.slots
	oldCap := h.capacity
	h.capacity = newCap
	h.count = 0
	h.tombstones = 0
	h.slots = make([]byte, newCap*h.slotSize())
	for i := 0; i < newCap; i++ {
		h.setRowid(i, emptyRowid)
	}
	for i := 0; i < oldCap; i++ {
		off := i * (h.keyLen + 8)
		rid := binary.LittleEndian.Uint64(oldSlots[off+h.keyLen : off+h.keyLen+8])
		if rid == emptyRowid || rid == tombstoneRowid {
			continue
		}
		key := oldSlots[off : off+h.keyLen]
		_ = h.insertSlot(key, rid)
	}
}

func (h *HashIndex) Save() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	capacity := hashShrinkCapacity(h.capacity, h.count, hashMinCapacity)
	if capacity != h.capacity || h.count+h.tombstones >= h.capacity*7/10 {
		h.rehash(capacity)
	}
	if err := os.MkdirAll(filepath.Dir(h.path), 0o755); err != nil {
		return err
	}
	hdr := make([]byte, indexHeaderSize)
	copy(hdr[0:8], indexMagic)
	binary.LittleEndian.PutUint32(hdr[8:12], indexFormatVer)
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(h.keyLen))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(h.capacity))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(h.count))
	copy(hdr[24:88], []byte(h.schemaHash))
	binary.LittleEndian.PutUint32(hdr[88:92], crc32.Checksum(h.slots, crcTable))
	tmp := h.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(hdr); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if _, err := f.Write(h.slots); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := syncOrdered(f); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, h.path)
}

// loadHashIndex loads a persisted index if valid; otherwise returns nil,false.
func loadHashIndex(dir string, schema *Schema, col *Column) (*HashIndex, bool) {
	path := indexPath(dir, schema, col)
	f, err := os.Open(path)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || st.Size() < indexHeaderSize {
		return nil, false
	}
	hdr := make([]byte, indexHeaderSize)
	if _, err := io.ReadFull(f, hdr); err != nil {
		return nil, false
	}
	if string(hdr[0:8]) != indexMagic || binary.LittleEndian.Uint32(hdr[8:12]) != indexFormatVer {
		return nil, false
	}
	keyLen := int(binary.LittleEndian.Uint32(hdr[12:16]))
	cap := int(binary.LittleEndian.Uint32(hdr[16:20]))
	count := int(binary.LittleEndian.Uint32(hdr[20:24]))
	schemaHash := string(hdr[24:88])
	if keyLen != col.Width || cap <= 0 || cap&(cap-1) != 0 || schemaHash != schema.SchemaHash {
		return nil, false
	}
	slotBytes := int64(cap * (keyLen + 8))
	if st.Size() != indexHeaderSize+slotBytes {
		return nil, false
	}
	slots := make([]byte, slotBytes)
	if _, err := io.ReadFull(f, slots); err != nil {
		return nil, false
	}
	if crc32.Checksum(slots, crcTable) != binary.LittleEndian.Uint32(hdr[88:92]) {
		return nil, false
	}
	h := &HashIndex{path: path, keyLen: keyLen, col: col, schemaHash: schemaHash, capacity: cap, count: count, slots: slots}
	for i := 0; i < h.capacity; i++ {
		if h.rowidAt(i) == tombstoneRowid {
			h.tombstones++
		}
	}
	return h, true
}

// keyBytesForColumn encodes a non-null value as index key bytes.
func keyBytesForColumn(col *Column, v any) ([]byte, error) {
	if v == nil {
		return nil, fmt.Errorf("NULL is not allowed in unique index column %s", col.Name)
	}
	return encodeKeyPart(col, v)
}

func hexSchemaHash(s string) string {
	b, err := hex.DecodeString(s)
	if err == nil && len(b) == 32 {
		return s
	}
	return strings.ToLower(s)
}
