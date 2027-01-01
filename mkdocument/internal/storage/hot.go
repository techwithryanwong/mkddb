package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Hot tier: fixed-width inline slots in size-classed files.
//
// On-disk layout per collection (normative, see ARCHITECTURE.md "Storage format"):
//
//	<collection>/manifest.json
//	<collection>/hot-<width>.dat       one file per active slot width (64,256,1024,4096,16384,32768)
//	<collection>/used-<width>.bits     derived used-slot bitmap per class (rebuildable)
//	<collection>/history.dat           MVCC pre-images / version records
//	<collection>/index/<name>.{btree,hash,...}
//
// The storage WAL is node-level at <data_dir>/wal/ (D27), not per collection.
// Per-collection hot files also have a derived hot-<width>.crc sidecar
// (CRC32C per 4 KiB page; see task M1-04/M1-07).
//
// Layout of a hot-<width>.dat file:
//
//		4096-byte header: magic "MKDHOT01", class width, slot_count, free_cursor,
//		                  epoch, header_crc32c
//		slot s at 4096 + s*width:
//		  [status:1][flags:1][payload_len:2][version:8][history_offset:8][reserved:4]
//		  = 24-byte slot header, followed by payload bytes zero-padded to width-24
//
//	  status: 0=empty 1=live 2=tombstone 3=moved_to_warm
//	  history_offset: offset of the newest pre-image record in history.dat (0=none)
//
// Slots are written in place: an update that fits the same class overwrites the
// slot payload and appends the previous bytes to history.dat (MVCC). If the new
// document does not fit the class (growth), the document gets a new slot in the
// appropriate class/tier and the DocID->Locator table (locator.go) is updated;
// index entries and primary index references use the stable DocID, so they do
// NOT need rewriting on relocation (only the MVCC visibility of the new version
// is recorded).
//
// SizeClasses are the total slot widths (bytes) of hot tier files. The payload
// capacity of a class is width - SlotHeaderBytes.
var SizeClasses = [...]int{64, 256, 1024, 4096, 16384, 32768}

// SlotHeaderBytes is the per-slot fixed header size.
const SlotHeaderBytes = 24

// SizeClass is one hot-tier slot width.
type SizeClass struct {
	Width int
}

// SizeClassForLen picks the smallest class that fits len payload bytes.
// Returns ok=false when the document exceeds the largest class; callers must
// also enforce the configured hot payload cap (Config.HotMaxBytes, default
// 16 KiB) and route larger documents to the warm block store.
func SizeClassForLen(n int) (class SizeClass, ok bool) {
	if n < 0 || n > SizeClasses[len(SizeClasses)-1]-SlotHeaderBytes {
		return SizeClass{}, false
	}
	need := n + SlotHeaderBytes
	for _, w := range SizeClasses {
		if need <= w {
			return SizeClass{Width: w}, true
		}
	}
	return SizeClass{}, false
}

// SlotStatus is the first byte of every hot slot.
type SlotStatus uint8

const (
	SlotEmpty SlotStatus = iota
	SlotLive
	SlotTombstone
	SlotMovedToWarm
)

// SlotOffset returns the byte offset of slot inside its size-class file.
func SlotOffset(slot uint64, class SizeClass) uint64 {
	return 4096 + slot*uint64(class.Width)
}

// HotTierOptions supplies the filesystem used for data, checksums and bitmap.
type HotTierOptions struct {
	VFS        VFS
	Cache      *PageCache
	Encryption *EncryptionOptions
}

var hotCacheNamespace atomic.Uint64

// HotTier owns one size class. All calls, including reads, must be serialized
// by the caller. Tombstones become reusable only after ReclaimSlot.
type HotTier struct {
	class                   SizeClass
	cache                   *PageCache
	namespace               uint64
	vfs                     VFS
	path                    string
	data, crc, bitmap       *PagedFile
	capacity, cursor, epoch uint64
	free                    []uint64
	failed                  error

	// Write-batch state: while active, old page images are journaled once per
	// page (instead of once per slot write) and pages that only contain fresh
	// slots beyond batchStartCursor are not journaled at all. The undo file is
	// kept until EndWriteBatch syncs data and clears it.
	batchActive      bool
	batchStartCursor uint64
	batchOld         map[int64][]byte
	dirty            atomic.Bool
	noSync           *atomic.Bool
}

const hotUndoMagic = "MKDUND01"
const hotBatchUndoMagic = "MKDUBAT1"

func (h *HotTier) skipSync() bool { return h.noSync != nil && h.noSync.Load() }

func OpenHotTier(path string, class SizeClass, options ...HotTierOptions) (*HotTier, error) {
	valid := false
	for _, width := range SizeClasses {
		valid = valid || class.Width == width
	}
	if !valid || path == "" || len(options) > 1 {
		return nil, core.Newf(core.KindValidation, "invalid hot-tier class or options")
	}
	h := &HotTier{class: class, path: path, noSync: &atomic.Bool{}}
	vfs := DefaultVFS
	var enc *EncryptionOptions
	if len(options) == 1 {
		if options[0].VFS != nil {
			vfs = options[0].VFS
		}
		h.cache = options[0].Cache
		if h.cache != nil {
			h.namespace = hotCacheNamespace.Add(1)
		}
		enc = options[0].Encryption
	}
	h.vfs = vfs
	var err error
	openNew := func(pth string) (*PagedFile, error) {
		if enc != nil && enc.Enabled {
			return OpenPagedFileEncrypted(vfs, pth, *enc)
		}
		return OpenPagedFile(vfs, pth)
	}
	openExisting := func(pth string) (*PagedFile, error) {
		if enc != nil && enc.Enabled {
			return OpenPagedFileExistingEncrypted(vfs, pth, *enc)
		}
		return OpenPagedFileExisting(vfs, pth)
	}
	if h.data, err = openNew(path); err != nil {
		return nil, err
	}
	fail := func(err error) (*HotTier, error) { _ = h.Close(); return nil, err }
	size, err := h.data.Size()
	if err != nil {
		return fail(err)
	}
	crcPath := strings.TrimSuffix(path, ".dat") + ".crc"
	if size == 0 {
		h.crc, err = openNew(crcPath)
	} else {
		h.crc, err = openExisting(crcPath)
	}
	if err != nil {
		if size != 0 && errors.Is(err, os.ErrNotExist) {
			err = core.Wrap(core.KindCorrupt, err, "hot page checksum sidecar missing")
		}
		return fail(err)
	}
	bitmapPath := filepath.Join(filepath.Dir(path), fmt.Sprintf("used-%d.bits", class.Width))
	if h.bitmap, err = openNew(bitmapPath); err != nil {
		return fail(err)
	}
	if size == 0 {
		if err = h.crc.Truncate(0); err != nil {
			return fail(err)
		}
		if err = h.bitmap.Truncate(0); err != nil {
			return fail(err)
		}
		if err = h.grow(); err != nil {
			return fail(err)
		}
		if err = h.Sync(); err != nil {
			return fail(err)
		}
		if err = vfs.SyncDir(filepath.Dir(path)); err != nil {
			return fail(err)
		}
		return h, nil
	}
	if err = h.recoverUndo(); err != nil {
		return fail(err)
	}
	var header [FileHeaderSize]byte
	if size < FileHeaderSize {
		return fail(core.Newf(core.KindCorrupt, "hot header truncated"))
	}
	if err = h.readPage(0, header[:], true); err != nil {
		return fail(err)
	}
	le := binary.LittleEndian
	if string(header[:8]) != HotMagic || le.Uint64(header[8:]) != uint64(class.Width) || le.Uint32(header[40:]) != Checksum(header[:40]) {
		return fail(core.Newf(core.KindCorrupt, "hot header invalid"))
	}
	h.capacity, h.cursor, h.epoch = le.Uint64(header[16:]), le.Uint64(header[24:]), le.Uint64(header[32:])
	size, err = h.data.Size()
	if err != nil {
		return fail(err)
	}
	if h.capacity == 0 || h.capacity&(h.capacity-1) != 0 || h.cursor > h.capacity || h.capacity > uint64((math.MaxInt64-FileHeaderSize)/int64(class.Width)) || size != int64(SlotOffset(h.capacity, class)) {
		return fail(core.Newf(core.KindCorrupt, "hot file geometry invalid"))
	}
	// Empty slots below the persisted cursor are the durable free list.
	// A scan also restores the derived bitmap following a crash.
	if err = h.RebuildBitmap(); err != nil {
		return fail(err)
	}
	return h, nil
}

func (h *HotTier) readPage(off int64, page []byte, verify bool) error {
	if err := h.data.ReadFull(page, off); err != nil {
		return err
	}
	if !verify {
		return nil
	}
	var crc [4]byte
	if err := h.crc.ReadFull(crc[:], off/PageSize*4); err != nil {
		return core.Wrap(core.KindCorrupt, err, "hot page checksum missing")
	}
	if binary.LittleEndian.Uint32(crc[:]) != Checksum(page) {
		return core.Newf(core.KindCorrupt, "hot page checksum mismatch at %d", off)
	}
	return nil
}

func (h *HotTier) sealPage(off int64, page []byte) error {
	var crc [4]byte
	binary.LittleEndian.PutUint32(crc[:], Checksum(page))
	return h.crc.WriteFull(crc[:], off/PageSize*4)
}

func (h *HotTier) header() error {
	var buf [FileHeaderSize]byte
	le := binary.LittleEndian
	copy(buf[:], HotMagic)
	le.PutUint64(buf[8:], uint64(h.class.Width))
	le.PutUint64(buf[16:], h.capacity)
	le.PutUint64(buf[24:], h.cursor)
	le.PutUint64(buf[32:], h.epoch)
	le.PutUint32(buf[40:], Checksum(buf[:40]))
	if h.batchActive {
		if err := h.journalBatchPage(0, nil); err != nil {
			return err
		}
	} else if err := h.persistUndo([]int64{0}); err != nil {
		return err
	}
	if err := h.data.WriteFull(buf[:], 0); err != nil {
		return err
	}
	if err := h.sealPage(0, buf[:]); err != nil {
		return err
	}
	if h.batchActive {
		return nil
	}
	return h.clearUndo()
}

func (h *HotTier) grow() error {
	newCapacity := h.capacity * 2
	if h.capacity == 0 {
		newCapacity = uint64(max(1, PageSize/h.class.Width))
	}
	if newCapacity <= h.capacity || newCapacity > uint64((math.MaxInt64-FileHeaderSize)/int64(h.class.Width)) {
		return core.Newf(core.KindStorageFull, "hot tier capacity exhausted")
	}
	end := int64(SlotOffset(newCapacity, h.class))
	// Journal the old file header before growing so a crash after truncate but
	// before the new header is written can restore geometry on open.
	if h.batchActive {
		if err := h.journalBatchPage(0, nil); err != nil {
			return err
		}
	} else if err := h.persistUndo([]int64{0}); err != nil {
		return err
	}
	if err := h.data.Truncate(end); err != nil {
		return err
	}
	var page [PageSize]byte
	for off := int64(SlotOffset(h.capacity, h.class)); off < end; off += PageSize {
		if err := h.data.WriteFull(page[:], off); err != nil {
			return err
		}
		if err := h.sealPage(off, page[:]); err != nil {
			return err
		}
	}
	h.capacity = newCapacity
	return h.header()
}

func (h *HotTier) cacheKey(offset int64) PageKey {
	return PageKey{Collection: math.MaxUint64 - 1, FileID: h.namespace, PageNo: uint64(offset / PageSize)}
}

func (h *HotTier) readSlotPage(off int64, dst []byte) error {
	if h.cache == nil {
		return h.readPage(off, dst, true)
	}
	page, err := h.cache.GetOrLoad(h.cacheKey(off), func() ([]byte, error) {
		b := make([]byte, PageSize)
		return b, h.readPage(off, b, true)
	})
	if err != nil {
		return err
	}
	copy(dst, page)
	return nil
}

func (h *HotTier) slotBytes(slot uint64) ([]byte, error) {
	off := int64(SlotOffset(slot, h.class))
	first := off / PageSize * PageSize
	end := int64(SlotOffset(slot+1, h.class))
	pages := make([]byte, (end-first+PageSize-1)/PageSize*PageSize)
	for i := 0; i < len(pages); i += PageSize {
		if err := h.readSlotPage(first+int64(i), pages[i:i+PageSize]); err != nil {
			return nil, err
		}
	}
	return pages[off-first : end-first], nil
}

func (h *HotTier) ReadSlotHeader(slot uint64) (SlotHeader, error) {
	if h.failed != nil {
		return SlotHeader{}, h.failed
	}
	if slot >= h.cursor {
		return SlotHeader{}, nil
	}
	b, err := h.slotBytes(slot)
	if err != nil {
		return SlotHeader{}, err
	}
	return DecodeSlotHeader(b, h.class.Width)
}

func (h *HotTier) ReadSlot(slot uint64) ([]byte, bool, error) {
	if h.failed != nil {
		return nil, false, h.failed
	}
	if slot >= h.cursor {
		return nil, false, nil
	}
	b, err := h.slotBytes(slot)
	if err != nil {
		return nil, false, err
	}
	header, err := DecodeSlotHeader(b, h.class.Width)
	if err != nil || header.Status != SlotLive {
		return nil, false, err
	}
	return b[SlotHeaderBytes : SlotHeaderBytes+int(header.PayloadLen) : SlotHeaderBytes+int(header.PayloadLen)], true, nil
}

func (h *HotTier) WriteSlot(slot *uint64, b []byte) (uint64, error) {
	header := SlotHeader{Status: SlotLive}
	if slot != nil {
		existing, err := h.ReadSlotHeader(*slot)
		if err != nil {
			return 0, err
		}
		header = existing
		header.Status = SlotLive
	}
	return h.WriteSlotWithHeader(slot, header, b)
}

func (h *HotTier) WriteSlotWithHeader(slot *uint64, header SlotHeader, b []byte) (uint64, error) {
	if h.failed != nil {
		return 0, h.failed
	}
	if len(b) > h.class.Width-SlotHeaderBytes || header.Reserved != 0 || header.Status != SlotLive {
		return 0, core.Newf(core.KindValidation, "invalid hot slot payload or header")
	}
	target := h.cursor
	reuse := slot == nil && len(h.free) > 0
	if slot != nil {
		target = *slot
		if target >= h.cursor {
			return 0, core.Newf(core.KindNotFound, "hot slot %d unallocated", target)
		}
		old, err := h.ReadSlotHeader(target)
		if err != nil {
			return 0, err
		}
		if old.Status == SlotEmpty {
			return 0, core.Newf(core.KindNotFound, "hot slot %d reclaimed", target)
		}
	} else if reuse {
		target = h.free[len(h.free)-1]
	}
	if target == h.capacity {
		if err := h.grow(); err != nil {
			h.failed = err
			return 0, err
		}
	}
	header.PayloadLen = uint16(len(b))
	if err := h.write(target, header, b); err != nil {
		return 0, err
	}
	if reuse {
		h.free = h.free[:len(h.free)-1]
	}
	if target == h.cursor {
		h.cursor++
		if err := h.header(); err != nil {
			h.failed = err
			return 0, err
		}
	}
	h.dirty.Store(true)
	return target, nil
}

func (h *HotTier) write(slot uint64, header SlotHeader, payload []byte) (err error) {
	defer func() {
		if err != nil {
			h.failed = err
		}
	}()
	off := int64(SlotOffset(slot, h.class))
	first := off / PageSize * PageSize
	end := int64(SlotOffset(slot+1, h.class))
	pages := make([]byte, (end-first+PageSize-1)/PageSize*PageSize)
	for i := 0; i < len(pages); i += PageSize {
		if err := h.readPage(first+int64(i), pages[i:i+PageSize], true); err != nil {
			return err
		}
	}
	b := pages[off-first : end-first]
	clear(b)
	EncodeSlotHeaderTo(b, header)
	copy(b[SlotHeaderBytes:], payload)
	offsets := make([]int64, 0, len(pages)/PageSize)
	for i := 0; i < len(pages); i += PageSize {
		offsets = append(offsets, first+int64(i))
	}
	if h.batchActive {
		for i, pageOff := range offsets {
			if err := h.journalBatchPage(pageOff, pages[i*PageSize:(i+1)*PageSize]); err != nil {
				return err
			}
		}
	} else if err := h.persistUndo(offsets); err != nil {
		return err
	}
	if err := h.data.WriteFull(b, off); err != nil {
		return err
	}
	for i := 0; i < len(pages); i += PageSize {
		if err := h.sealPage(first+int64(i), pages[i:i+PageSize]); err != nil {
			return err
		}
		if h.cache != nil {
			h.cache.Insert(h.cacheKey(first+int64(i)), pages[i:i+PageSize])
		}
	}
	if !h.batchActive {
		if err := h.clearUndo(); err != nil {
			return err
		}
	}
	var bits [1]byte
	n, err := h.bitmap.Size()
	if err != nil {
		return err
	}
	if int64(slot/8) < n {
		if err := h.bitmap.ReadFull(bits[:], int64(slot/8)); err != nil {
			return err
		}
	}
	mask := byte(1 << (slot % 8))
	bits[0] &^= mask
	if header.Status == SlotLive {
		bits[0] |= mask
	}
	return h.bitmap.WriteFull(bits[:], int64(slot/8))
}

func (h *HotTier) DeleteSlot(slot uint64) (bool, error) {
	header, err := h.ReadSlotHeader(slot)
	if err != nil || header.Status != SlotLive {
		return false, err
	}
	header.Status, header.PayloadLen = SlotTombstone, 0
	err = h.write(slot, header, nil)
	return err == nil, err
}

func (h *HotTier) ReclaimSlot(slot uint64) error {
	header, err := h.ReadSlotHeader(slot)
	if err != nil {
		return err
	}
	if header.Status != SlotTombstone && header.Status != SlotMovedToWarm {
		return core.Newf(core.KindValidation, "slot is not reclaimable")
	}
	if err = h.write(slot, SlotHeader{}, nil); err != nil {
		return err
	}
	h.free = append(h.free, slot)
	return nil
}

// ScanSlots visits every allocated slot, including tombstones and reclaimed
// slots. The callback must not modify the tier.
func (h *HotTier) ScanSlots(visit func(uint64, SlotHeader, []byte) error) error {
	if h.failed != nil {
		return h.failed
	}
	// Retain pages shared by adjacent narrow slots during a scan.
	width := h.class.Width
	size := max(PageSize, width)
	page := make([]byte, size)
	for slot := uint64(0); slot < h.cursor; slot++ {
		off := int64(SlotOffset(slot, h.class)) - FileHeaderSize
		within := int(off % int64(size))
		if within == 0 {
			for i := 0; i < size; i += PageSize {
				if err := h.readPage(FileHeaderSize+off+int64(i), page[i:i+PageSize], true); err != nil {
					return err
				}
			}
		}
		b := page[within : within+width]
		header, err := DecodeSlotHeader(b, width)
		if err != nil {
			return err
		}
		if err = visit(slot, header, b[SlotHeaderBytes:SlotHeaderBytes+int(header.PayloadLen)]); err != nil {
			return err
		}
	}
	return nil
}

func (h *HotTier) RebuildBitmap() error {
	bits := make([]byte, (h.cursor+7)/8)
	var free []uint64
	if err := h.ScanSlots(func(slot uint64, header SlotHeader, _ []byte) error {
		if header.Status == SlotLive {
			bits[slot/8] |= 1 << (slot % 8)
		}
		if header.Status == SlotEmpty {
			free = append(free, slot)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := h.bitmap.Truncate(0); err != nil {
		return err
	}
	if len(bits) > 0 {
		if err := h.bitmap.WriteFull(bits, 0); err != nil {
			return err
		}
	}
	h.free = free
	return nil
}

func (h *HotTier) undoPath() string {
	return strings.TrimSuffix(h.path, ".dat") + ".undo"
}

func (h *HotTier) beginBatch() {
	h.batchActive = true
	h.batchStartCursor = h.cursor
	h.batchOld = make(map[int64][]byte)
}

func (h *HotTier) endBatch() error {
	if !h.batchActive {
		return nil
	}
	h.batchActive = false
	h.batchOld = nil
	return h.clearUndo()
}

// journalBatchPage records the pre-batch image of a page at most once per
// batch. Page 0 (file header) and any page covering slots that existed before
// the batch are journaled; pages consisting only of fresh slots beyond the
// batch-start cursor are skipped because restoring the header cursor makes
// them unreachable, and recoverBatchUndo repairs any torn tail pages.
func (h *HotTier) journalBatchPage(off int64, old []byte) error {
	if h.batchOld == nil {
		h.batchOld = make(map[int64][]byte)
	}
	if _, ok := h.batchOld[off]; ok {
		return nil
	}
	if off != 0 {
		width := uint64(h.class.Width)
		start := off - FileHeaderSize
		if start >= 0 {
			firstSlot := uint64(start) / width
			if firstSlot >= h.batchStartCursor {
				// Keep the batch undo file present (with the pre-batch file
				// header) before any fresh-tail page is modified, so crash
				// recovery can restore the cursor and repair torn tail pages.
				return h.journalBatchPage(0, nil)
			}
		}
	}
	page := old
	if page == nil {
		page = make([]byte, PageSize)
		if err := h.data.ReadFull(page, off); err != nil {
			clear(page)
		}
	} else {
		page = append([]byte(nil), page...)
	}
	h.batchOld[off] = page
	return h.persistBatchUndo()
}

func (h *HotTier) persistBatchUndo() error {
	if h.vfs == nil || h.path == "" || len(h.batchOld) == 0 {
		return nil
	}
	offsets := make([]int64, 0, len(h.batchOld))
	for off := range h.batchOld {
		offsets = append(offsets, off)
	}
	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })
	buf := make([]byte, 12+len(offsets)*(8+PageSize)+4)
	copy(buf[:8], hotBatchUndoMagic)
	binary.LittleEndian.PutUint32(buf[8:], uint32(len(offsets)))
	pos := 12
	for _, off := range offsets {
		binary.LittleEndian.PutUint64(buf[pos:], uint64(off))
		pos += 8
		copy(buf[pos:pos+PageSize], h.batchOld[off])
		pos += PageSize
	}
	binary.LittleEndian.PutUint32(buf[pos:], Checksum(buf[:pos]))
	f, err := h.vfs.Open(h.undoPath(), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return MapStorageError(err)
	}
	_, err = f.WriteAt(buf, 0)
	if err == nil && !h.skipSync() {
		err = f.Sync()
	}
	return MapStorageError(errors.Join(err, f.Close()))
}

func (h *HotTier) persistUndo(offsets []int64) error {
	if h.vfs == nil || h.path == "" || len(offsets) == 0 {
		return nil
	}
	buf := make([]byte, 12+len(offsets)*(8+PageSize)+4)
	copy(buf[:8], hotUndoMagic)
	binary.LittleEndian.PutUint32(buf[8:], uint32(len(offsets)))
	pos := 12
	for _, off := range offsets {
		binary.LittleEndian.PutUint64(buf[pos:], uint64(off))
		pos += 8
		page := buf[pos : pos+PageSize]
		if err := h.data.ReadFull(page, off); err != nil {
			clear(page)
		}
		pos += PageSize
	}
	binary.LittleEndian.PutUint32(buf[pos:], Checksum(buf[:pos]))
	f, err := h.vfs.Open(h.undoPath(), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return MapStorageError(err)
	}
	_, err = f.WriteAt(buf, 0)
	if err == nil && !h.skipSync() {
		err = f.Sync()
	}
	return MapStorageError(errors.Join(err, f.Close()))
}

func (h *HotTier) clearUndo() error {
	if h.vfs == nil || h.path == "" {
		return nil
	}
	err := h.vfs.Remove(h.undoPath())
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return MapStorageError(err)
	}
	return nil
}

func (h *HotTier) recoverUndo() error {
	if h.vfs == nil || h.path == "" {
		return nil
	}
	f, err := h.vfs.Open(h.undoPath(), os.O_RDWR, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return MapStorageError(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return MapStorageError(err)
	}
	raw := make([]byte, info.Size())
	if _, err = f.ReadAt(raw, 0); err != nil && info.Size() > 0 {
		return MapStorageError(err)
	}
	batchUndo := false
	if len(raw) >= 8 && string(raw[:8]) == hotBatchUndoMagic {
		batchUndo = true
	} else if len(raw) < 16 || string(raw[:8]) != hotUndoMagic {
		return h.clearUndo()
	}
	if len(raw) < 16 {
		return h.clearUndo()
	}
	count := int(binary.LittleEndian.Uint32(raw[8:]))
	need := 12 + count*(8+PageSize) + 4
	if count < 0 || need != len(raw) || binary.LittleEndian.Uint32(raw[need-4:]) != Checksum(raw[:need-4]) {
		return h.clearUndo()
	}
	pos := 12
	for range count {
		off := int64(binary.LittleEndian.Uint64(raw[pos:]))
		pos += 8
		old := raw[pos : pos+PageSize]
		pos += PageSize
		if !batchUndo {
			var current [PageSize]byte
			if err = h.readPage(off, current[:], true); err == nil {
				continue
			}
		}
		if err = h.data.WriteFull(old, off); err != nil {
			return err
		}
		if err = h.sealPage(off, old); err != nil {
			return err
		}
	}
	if err = h.repairBatchTail(batchUndo); err != nil {
		return err
	}
	return h.clearUndo()
}

// repairBatchTail restores the geometry implied by the recovered header (a
// batch may have grown the file after the journaled header image), truncates
// the grown tail, and repairs any torn pages written only with fresh slots
// beyond the restored cursor.
func (h *HotTier) repairBatchTail(forceTail bool) error {
	var hdr [FileHeaderSize]byte
	if err := h.data.ReadFull(hdr[:], 0); err != nil {
		return err
	}
	le := binary.LittleEndian
	if string(hdr[:8]) != HotMagic || le.Uint64(hdr[8:]) != uint64(h.class.Width) || le.Uint32(hdr[40:]) != Checksum(hdr[:40]) {
		return core.Newf(core.KindCorrupt, "hot header invalid after batch undo")
	}
	capacity, cursor := le.Uint64(hdr[16:]), le.Uint64(hdr[24:])
	wantSize := int64(SlotOffset(capacity, h.class))
	wantCRCSize := (wantSize + PageSize - 1) / PageSize * 4
	resized := false
	if size, err := h.data.Size(); err == nil && size > wantSize {
		if err := h.data.Truncate(wantSize); err != nil {
			return err
		}
		if err := h.crc.Truncate(wantCRCSize); err != nil {
			return err
		}
		resized = true
	}
	if !forceTail && !resized {
		return nil
	}
	startPage := int64(SlotOffset(cursor, h.class)) / PageSize
	totalPages := wantSize / PageSize
	var zero [PageSize]byte
	for page := startPage; page < totalPages; page++ {
		off := page * PageSize
		if err := h.readPage(off, zero[:], true); err == nil {
			continue
		}
		clear(zero[:])
		if err := h.data.WriteFull(zero[:], off); err != nil {
			return err
		}
		if err := h.sealPage(off, zero[:]); err != nil {
			return err
		}
	}
	return nil
}

func (h *HotTier) Sync() error {
	if h.failed != nil {
		return h.failed
	}
	if h.skipSync() {
		return nil
	}
	return errors.Join(h.data.Sync(), h.crc.Sync(), h.bitmap.Sync())
}

func (h *HotTier) Close() error {
	var err error
	for _, f := range []*PagedFile{h.data, h.crc, h.bitmap} {
		if f != nil {
			err = errors.Join(err, f.Close())
		}
	}
	return err
}

// ReadSlotInto reads a live payload into caller-owned buffers. scratch must
// fit one page. The cache hit path reuses the buffers without allocations.
func (h *HotTier) ReadSlotInto(slot uint64, dst, scratch []byte) (int, bool, error) {
	if h.failed != nil {
		return 0, false, h.failed
	}
	if slot >= h.cursor {
		return 0, false, nil
	}
	if len(scratch) < PageSize {
		return 0, false, io.ErrShortBuffer
	}
	scratch = scratch[:PageSize]
	start := int64(SlotOffset(slot, h.class))
	offset, index := start/PageSize*PageSize, int(start%PageSize)
	if err := h.copySlotPage(offset, scratch); err != nil {
		return 0, false, err
	}
	header, err := DecodeSlotHeader(scratch[index:], h.class.Width)
	if err != nil || header.Status != SlotLive {
		return 0, false, err
	}
	size := int(header.PayloadLen)
	if len(dst) < size {
		return 0, false, io.ErrShortBuffer
	}
	n := copy(dst[:size], scratch[index+SlotHeaderBytes:])
	for n < size {
		offset += PageSize
		if err = h.copySlotPage(offset, scratch); err != nil {
			return 0, false, err
		}
		n += copy(dst[n:size], scratch)
	}
	return n, true, nil
}

func (h *HotTier) copySlotPage(offset int64, dst []byte) error {
	if h.cache != nil && h.cache.getInto(h.cacheKey(offset), dst) {
		return nil
	}
	return h.readSlotPage(offset, dst)
}
