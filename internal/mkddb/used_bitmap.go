package mkddb

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/bits"
	"os"
	"path/filepath"
)

// Per-table derived used-slot bitmap sidecar (<table>.used).
//
// The bitmap has one bit per fixed-width slot. A set bit means the slot has
// ever been allocated (it may hold a live row, a deleted row whose pre-image is
// still needed by MVCC history, or an empty slot that was written earlier). It
// is intentionally conservative: bits are never cleared on ordinary DELETE, so
// snapshot visibility through the row-history path can still reach historical
// rows. Only TRUNCATEROW / table rebuild clears the bitmap, and missing or
// stale files are rebuilt lazily by one status scan.
//
// File layout:
//
//	0..8    magic "MKUSED01"
//	8..12   format version (1)
//	12..16  flags (bit 0 = cleanly persisted)
//	16..24  slot count
//	24..32  set-bit count
//	32..40  word count
//	40..104 schema hash (64 bytes, zero padded)
//	104..120 reserved
//	120..124 CRC32C over header[0:120] + words payload
//	128..   little-endian uint64 bitmap words
const (
	usedMagic      = "MKUSED01"
	usedVersion    = uint32(1)
	usedHeaderSize = 128
	usedFlagClean  = uint32(1)
)

func tableUsedPath(dir string, schema *Schema) string {
	return filepath.Join(dir, fileBase(schema.Name)+".used")
}

func (t *Table) usedPath() string {
	if t == nil || t.Schema == nil || t.dir == "" {
		return ""
	}
	return tableUsedPath(t.dir, t.Schema)
}

func usedWordCount(slotCount uint64) int {
	if slotCount == 0 {
		return 0
	}
	return int((slotCount + 63) / 64)
}

func usedEncodeHeader(slotCount, usedCount uint64, words []uint64, schemaHash string, clean bool) []byte {
	hdr := make([]byte, usedHeaderSize)
	copy(hdr[0:8], usedMagic)
	binary.LittleEndian.PutUint32(hdr[8:12], usedVersion)
	if clean {
		binary.LittleEndian.PutUint32(hdr[12:16], usedFlagClean)
	}
	binary.LittleEndian.PutUint64(hdr[16:24], slotCount)
	binary.LittleEndian.PutUint64(hdr[24:32], usedCount)
	binary.LittleEndian.PutUint64(hdr[32:40], uint64(len(words)))
	copy(hdr[40:104], []byte(schemaHash))
	h := crc32.New(crcTable)
	_, _ = h.Write(hdr[0:120])
	var wordBuf [8]byte
	for _, w := range words {
		binary.LittleEndian.PutUint64(wordBuf[:], w)
		_, _ = h.Write(wordBuf[:])
	}
	binary.LittleEndian.PutUint32(hdr[120:124], h.Sum32())
	return hdr
}

func saveUsedBitmapFile(path string, slotCount, usedCount uint64, words []uint64, schemaHash string) error {
	if path == "" {
		return nil
	}
	hdr := usedEncodeHeader(slotCount, usedCount, words, schemaHash, true)
	buf := make([]byte, usedHeaderSize+len(words)*8)
	copy(buf, hdr)
	off := usedHeaderSize
	for _, w := range words {
		binary.LittleEndian.PutUint64(buf[off:off+8], w)
		off += 8
	}
	return atomicWriteRebuildableFile(path, buf)
}

// loadUsedBitmapFile loads a clean bitmap whose slot count and schema hash
// match the current table. Any mismatch, dirty marker or checksum failure
// returns ok=false so the caller rebuilds lazily from the data file.
func loadUsedBitmapFile(path string, slotCount uint64, schemaHash string) ([]uint64, uint64, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, 0, false
	}
	if len(data) < usedHeaderSize {
		return nil, 0, false
	}
	if string(data[0:8]) != usedMagic {
		return nil, 0, false
	}
	if binary.LittleEndian.Uint32(data[8:12]) != usedVersion {
		return nil, 0, false
	}
	if binary.LittleEndian.Uint32(data[12:16])&usedFlagClean == 0 {
		return nil, 0, false
	}
	hdrSlots := binary.LittleEndian.Uint64(data[16:24])
	hdrUsed := binary.LittleEndian.Uint64(data[24:32])
	hdrWords := binary.LittleEndian.Uint64(data[32:40])
	hdrHash := string(trimZeroBytes(data[40:104]))
	if hdrSlots != slotCount || hdrHash != schemaHash {
		return nil, 0, false
	}
	wantWords := usedWordCount(slotCount)
	if hdrWords != uint64(wantWords) || hdrUsed > slotCount {
		return nil, 0, false
	}
	if len(data) != usedHeaderSize+wantWords*8 {
		return nil, 0, false
	}
	h := crc32.New(crcTable)
	_, _ = h.Write(data[0:120])
	_, _ = h.Write(data[usedHeaderSize:])
	if h.Sum32() != binary.LittleEndian.Uint32(data[120:124]) {
		return nil, 0, false
	}
	words := make([]uint64, wantWords)
	off := usedHeaderSize
	count := uint64(0)
	for i := range words {
		w := binary.LittleEndian.Uint64(data[off : off+8])
		words[i] = w
		count += uint64(bits.OnesCount64(w))
		off += 8
	}
	if count != hdrUsed {
		return nil, 0, false
	}
	return words, count, true
}

func trimZeroBytes(b []byte) []byte {
	end := len(b)
	for end > 0 && b[end-1] == 0 {
		end--
	}
	return b[:end]
}

// initUsedBitmapOnOpen loads a matching clean sidecar or leaves the bitmap
// unready so the first scan rebuilds it once from the row statuses.
// walHadFrames is true when the WAL file was non-empty before recovery.
func (t *Table) initUsedBitmapOnOpen(walHadFrames bool) {
	if walHadFrames {
		t.usedReady = false
		return
	}
	if t.slotCount == 0 {
		t.usedWords = nil
		t.usedCount = 0
		t.usedReady = true
		return
	}
	if words, count, ok := loadUsedBitmapFile(tableUsedPath(t.dir, t.Schema), t.slotCount, t.Schema.SchemaHash); ok {
		t.usedWords = words
		t.usedCount = count
		t.usedReady = true
		return
	}
	t.usedReady = false
}

// ensureUsedReady guarantees the bitmap is ready for read-locked scans.
func (t *Table) ensureUsedReady() {
	if t == nil {
		return
	}
	if t.snapshotBase != nil {
		t.snapshotBase.ensureUsedReady()
		return
	}
	t.mu.RLock()
	if t.usedReady {
		t.mu.RUnlock()
		return
	}
	t.mu.RUnlock()
	t.mu.Lock()
	t.ensureUsedReadyLocked()
	t.mu.Unlock()
}

func (t *Table) ensureUsedReadyLocked() {
	if t.usedReady {
		return
	}
	words := make([]uint64, usedWordCount(t.slotCount))
	var count uint64
	_ = t.scanRangeDirectLocked(0, t.slotCount, func(slot uint64, raw []byte) error {
		if len(raw) == 0 || raw[0] == StatusEmpty {
			return nil
		}
		idx := slot >> 6
		if idx >= uint64(len(words)) {
			return nil
		}
		bit := uint64(1) << (slot & 63)
		if words[idx]&bit == 0 {
			words[idx] |= bit
			count++
		}
		return nil
	})
	t.usedWords = words
	t.usedCount = count
	t.usedReady = true
	t.usedDirty = true
}

// markSlotUsedLocked sets the bit for slot. Callers hold t.mu for writing
// (WAL apply) or t.writeMu while the table is quiescent.
func (t *Table) markSlotUsedLocked(slot uint64) {
	if t == nil {
		return
	}
	if t.snapshotBase != nil {
		t.snapshotBase.markSlotUsedLocked(slot)
		return
	}
	if !t.usedReady {
		return
	}
	idx := slot >> 6
	if idx >= uint64(len(t.usedWords)) {
		grown := make([]uint64, idx+1)
		copy(grown, t.usedWords)
		t.usedWords = grown
	}
	bit := uint64(1) << (slot & 63)
	if t.usedWords[idx]&bit == 0 {
		t.usedWords[idx] |= bit
		t.usedCount++
	}
	t.usedDirty = true
}

// resetUsedBitmap clears the in-memory bitmap and removes the persisted file.
// Called after TRUNCATEROW / schema rebuild / table drop.
func (t *Table) resetUsedBitmap() {
	if t == nil {
		return
	}
	if t.snapshotBase != nil {
		t.snapshotBase.resetUsedBitmap()
		return
	}
	t.mu.Lock()
	t.usedWords = nil
	t.usedCount = 0
	t.usedReady = t.slotCount == 0
	t.usedDirty = false
	t.mu.Unlock()
	if p := t.usedPath(); p != "" {
		_ = os.Remove(p)
	}
}

// saveUsedBitmap persists a clean bitmap snapshot for later opens.
func (t *Table) saveUsedBitmap() error {
	if t == nil || t.snapshotBase != nil {
		return nil
	}
	path := t.usedPath()
	if path == "" {
		return nil
	}
	t.mu.Lock()
	t.ensureUsedReadyLocked()
	slotCount := t.slotCount
	usedCount := t.usedCount
	words := append([]uint64(nil), t.usedWords...)
	t.mu.Unlock()
	wantWords := usedWordCount(slotCount)
	if len(words) > wantWords {
		words = words[:wantWords]
	} else if len(words) < wantWords {
		padded := make([]uint64, wantWords)
		copy(padded, words)
		words = padded
	}
	if err := saveUsedBitmapFile(path, slotCount, usedCount, words, t.Schema.SchemaHash); err != nil {
		return err
	}
	t.mu.Lock()
	if t.usedCount == usedCount && t.slotCount == slotCount {
		t.usedDirty = false
	}
	t.mu.Unlock()
	return nil
}

// usedBitmapStats reports bitmap readiness and density for tests/stats.
func (t *Table) usedBitmapStats() (ready bool, slots, used uint64) {
	if t == nil {
		return false, 0, 0
	}
	if t.snapshotBase != nil {
		return t.snapshotBase.usedBitmapStats()
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.usedReady, t.slotCount, t.usedCount
}

func (t *Table) usedDenseLocked() bool {
	if t.slotCount == 0 {
		return true
	}
	return t.usedCount*10 >= t.slotCount*9
}

var errUsedBitmapUnavailable = errors.New("used bitmap unavailable")
