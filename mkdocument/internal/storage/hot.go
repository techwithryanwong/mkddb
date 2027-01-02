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
	"sync"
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
type hotFailure struct{ err error }

type HotTier struct {
	class             SizeClass
	cache             *PageCache
	namespace         uint64
	vfs               VFS
	path              string
	data, crc, bitmap *PagedFile
	capacity, cursor  uint64
	epoch             uint64
	free              []uint64
	failed            atomic.Pointer[hotFailure]

	// Concurrency: metaMu guards capacity/cursor/free; stripes serialize page
	// access by page-group (slots never share a stripe with a different slot
	// whose pages overlap); bitmapMu guards the derived used bitmap. Non-batch
	// writes use legacyMu to serialize sharing of the single undo file.
	metaMu         sync.RWMutex
	stripes        [hotStripes]sync.RWMutex
	bitmapMu       sync.Mutex
	usedBits       []byte
	bitmapDirty    bool
	bitmapDirtyMin int
	bitmapDirtyMax int
	crcMu          sync.Mutex
	crcDirty       map[int64]uint32
	dataMu         sync.Mutex
	pendingData    map[int64][]byte
	legacyMu       sync.Mutex
	// modeMu is a read lock held for the duration of a slot write and a write
	// lock taken when a batch begins/ends so the persistent undo file is never
	// truncated underneath an in-flight write.
	modeMu sync.RWMutex

	// Write-batch state: while active, page images are journaled once per page
	// into a persistent append-only undo file. A single file handle is reused
	// across batches and truncation clears stale entries.
	batchMu          sync.Mutex
	batchActive      atomic.Bool
	batchStartCursor uint64
	batchOld         map[int64]struct{}
	undoFile         File
	undoSize         int64
	headerDirty      atomic.Bool
	dirty            atomic.Bool
	noSync           *atomic.Bool
}

const hotStripes = 256

func (h *HotTier) failedErr() error {
	if p := h.failed.Load(); p != nil {
		return p.err
	}
	return nil
}

func (h *HotTier) setFailed(err error) {
	if err != nil {
		h.failed.CompareAndSwap(nil, &hotFailure{err: err})
	}
}

func (h *HotTier) stripeForSlot(slot uint64) *sync.RWMutex {
	firstPage := int64(SlotOffset(slot, h.class)) / PageSize
	return &h.stripes[uint64(firstPage)%hotStripes]
}

func (h *HotTier) cursorValue() uint64 {
	h.metaMu.RLock()
	cur := h.cursor
	h.metaMu.RUnlock()
	return cur
}

const hotUndoMagic = "MKDUND01"
const hotBatchUndoMagic = "MKDUBAT1"
const hotBatchLogMagic = "MKBA0001"
const batchLogRecordSize = 8 + PageSize + 4

var undoBufPool = sync.Pool{New: func() any { b := make([]byte, 0, 32<<10); return &b }}

type batchPageRecord struct {
	off  int64
	page []byte
}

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
	if h.capacity == 0 || h.cursor > h.capacity || h.capacity > uint64((math.MaxInt64-FileHeaderSize)/int64(class.Width)) || size != int64(SlotOffset(h.capacity, class)) {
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
	h.metaMu.Lock()
	defer h.metaMu.Unlock()
	return h.headerLocked()
}

func (h *HotTier) headerLocked() error {
	var buf [FileHeaderSize]byte
	le := binary.LittleEndian
	copy(buf[:], HotMagic)
	le.PutUint64(buf[8:], uint64(h.class.Width))
	le.PutUint64(buf[16:], h.capacity)
	le.PutUint64(buf[24:], h.cursor)
	le.PutUint64(buf[32:], h.epoch)
	le.PutUint32(buf[40:], Checksum(buf[:40]))
	if h.batchActive.Load() {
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
	if h.batchActive.Load() {
		return nil
	}
	return h.clearUndo()
}

func (h *HotTier) grow() error {
	h.metaMu.Lock()
	defer h.metaMu.Unlock()
	return h.growLocked()
}

func (h *HotTier) growLocked() error {
	var newCapacity uint64
	if h.capacity == 0 {
		newCapacity = uint64(max(1, PageSize/h.class.Width))
	} else {
		// Grow in ~25% increments rather than doubling: doubling leaves up to
		// 2x unused capacity in the data file (hundreds of MB on large
		// time-series collections) and zero-fills those pages during growth.
		// Keep capacity a multiple of slots-per-page so the data file remains
		// page aligned for full-page CRC reads.
		slotsPerPage := uint64(max(1, PageSize/h.class.Width))
		inc := h.capacity / 4
		if inc < 64 {
			inc = 64
		}
		if rem := inc % slotsPerPage; rem != 0 {
			inc += slotsPerPage - rem
		}
		newCapacity = h.capacity + inc
	}
	if newCapacity <= h.capacity || newCapacity > uint64((math.MaxInt64-FileHeaderSize)/int64(h.class.Width)) {
		return core.Newf(core.KindStorageFull, "hot tier capacity exhausted")
	}
	end := int64(SlotOffset(newCapacity, h.class))
	// Journal the old file header before growing so a crash after truncate but
	// before the new header is written can restore geometry on open.
	if h.batchActive.Load() {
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
	return h.headerLocked()
}

func (h *HotTier) cacheKey(offset int64) PageKey {
	return PageKey{Collection: math.MaxUint64 - 1, FileID: h.namespace, PageNo: uint64(offset / PageSize)}
}

func (h *HotTier) readSlotPage(off int64, dst []byte) error {
	if p, ok := h.pendingPage(off); ok {
		copy(dst, p)
		return nil
	}
	if h.cache == nil {
		return h.readPage(off, dst, true)
	}
	return h.cache.GetOrLoadInto(h.cacheKey(off), dst, func() ([]byte, error) {
		b := make([]byte, PageSize)
		return b, h.readPage(off, b, true)
	})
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

func (h *HotTier) pendingPage(off int64) ([]byte, bool) {
	h.dataMu.Lock()
	p, ok := h.pendingData[off]
	h.dataMu.Unlock()
	return p, ok
}

func (h *HotTier) queueDataPages(first int64, pages []byte) error {
	h.dataMu.Lock()
	if h.pendingData == nil {
		h.pendingData = make(map[int64][]byte)
	}
	for i := 0; i < len(pages); i += PageSize {
		off := first + int64(i)
		h.pendingData[off] = pages[i : i+PageSize]
	}
	h.dataMu.Unlock()
	return nil
}

func (h *HotTier) flushBatchData() error {
	h.dataMu.Lock()
	if len(h.pendingData) == 0 {
		h.dataMu.Unlock()
		return nil
	}
	offsets := make([]int64, 0, len(h.pendingData))
	for off := range h.pendingData {
		offsets = append(offsets, off)
	}
	pending := h.pendingData
	h.pendingData = nil
	h.dataMu.Unlock()
	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })
	var errs []error
	for i := 0; i < len(offsets); {
		j := i + 1
		for j < len(offsets) && offsets[j] == offsets[j-1]+PageSize {
			j++
		}
		n := j - i
		if n == 1 {
			if err := h.data.WriteFull(pending[offsets[i]], offsets[i]); err != nil {
				errs = append(errs, err)
				break
			}
		} else {
			buf := make([]byte, n*PageSize)
			for k := i; k < j; k++ {
				copy(buf[(k-i)*PageSize:], pending[offsets[k]])
			}
			if err := h.data.WriteFull(buf, offsets[i]); err != nil {
				errs = append(errs, err)
				break
			}
		}
		i = j
	}
	return errors.Join(errs...)
}

func (h *HotTier) readSlotPageImmutable(off int64) ([]byte, error) {
	if p, ok := h.pendingPage(off); ok {
		return p, nil
	}
	if h.cache != nil {
		return h.cache.GetOrLoadPage(h.cacheKey(off), func() ([]byte, error) {
			b := make([]byte, PageSize)
			if err := h.readPage(off, b, true); err != nil {
				return nil, err
			}
			return b, nil
		})
	}
	b := make([]byte, PageSize)
	if err := h.readPage(off, b, true); err != nil {
		return nil, err
	}
	return b, nil
}

func (h *HotTier) ReadSlotHeader(slot uint64) (SlotHeader, error) {
	if err := h.failedErr(); err != nil {
		return SlotHeader{}, err
	}
	if slot >= h.cursorValue() {
		return SlotHeader{}, nil
	}
	stripe := h.stripeForSlot(slot)
	stripe.RLock()
	defer stripe.RUnlock()
	off := int64(SlotOffset(slot, h.class))
	pageOff := off / PageSize * PageSize
	within := int(off - pageOff)
	if within+h.class.Width <= PageSize {
		page, err := h.readSlotPageImmutable(pageOff)
		if err != nil {
			return SlotHeader{}, err
		}
		return DecodeSlotHeader(page[within:within+h.class.Width], h.class.Width)
	}
	var page [PageSize]byte
	if err := h.readSlotPage(pageOff, page[:]); err != nil {
		return SlotHeader{}, err
	}
	return DecodeSlotHeader(page[within:], h.class.Width)
}

// ReadSlotRecord reads a slot once and returns its header plus the live
// payload (nil for tombstone/empty/reclaimed slots) without re-reading the
// slot pages for the header check.
func (h *HotTier) ReadSlotRecord(slot uint64) (SlotHeader, []byte, error) {
	if err := h.failedErr(); err != nil {
		return SlotHeader{}, nil, err
	}
	if slot >= h.cursorValue() {
		return SlotHeader{}, nil, nil
	}
	stripe := h.stripeForSlot(slot)
	stripe.RLock()
	off := int64(SlotOffset(slot, h.class))
	pageOff := off / PageSize * PageSize
	within := int(off - pageOff)
	if within+h.class.Width <= PageSize {
		// Wide classes are aligned page multiples; narrow classes divide a
		// page. Either way a slot contained in one page can borrow the
		// immutable cached page without a per-document copy.
		page, err := h.readSlotPageImmutable(pageOff)
		if err != nil {
			stripe.RUnlock()
			return SlotHeader{}, nil, err
		}
		header, payload, derr := h.decodeSlotRecordBytes(page[within : within+h.class.Width])
		if derr == nil && payload != nil {
			// Batch writes mutate staged pages in place under the stripe lock;
			// return an owned copy so callers may use it after unlocking.
			payload = append([]byte(nil), payload...)
		}
		stripe.RUnlock()
		return header, payload, derr
	}
	b, err := h.slotBytes(slot)
	stripe.RUnlock()
	if err != nil {
		return SlotHeader{}, nil, err
	}
	return h.decodeSlotRecordBytes(b)
}

func (h *HotTier) decodeSlotRecordBytes(b []byte) (SlotHeader, []byte, error) {
	if err := h.failedErr(); err != nil {
		return SlotHeader{}, nil, err
	}
	header, err := DecodeSlotHeader(b, h.class.Width)
	if err != nil {
		return SlotHeader{}, nil, err
	}
	if header.Status != SlotLive {
		return header, nil, nil
	}
	end := SlotHeaderBytes + int(header.PayloadLen)
	if end > len(b) {
		return SlotHeader{}, nil, core.Newf(core.KindCorrupt, "hot slot payload length %d exceeds slot", header.PayloadLen)
	}
	return header, b[SlotHeaderBytes:end], nil
}

func (h *HotTier) ReadSlot(slot uint64) ([]byte, bool, error) {
	if err := h.failedErr(); err != nil {
		return nil, false, err
	}
	if slot >= h.cursorValue() {
		return nil, false, nil
	}
	stripe := h.stripeForSlot(slot)
	stripe.RLock()
	b, err := h.slotBytes(slot)
	stripe.RUnlock()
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
	return h.writeSlotWithHeader(slot, header, b, true)
}

// WriteSlotWithHeaderExisting overwrites a slot the caller already verified is
// allocated and non-empty (for example from ReadSlotIntoWithHeader). It avoids
// a second page read on the hot update path.
func (h *HotTier) WriteSlotWithHeaderExisting(slot uint64, header SlotHeader, b []byte) (uint64, error) {
	return h.writeSlotWithHeader(&slot, header, b, false)
}

func (h *HotTier) writeSlotWithHeader(slot *uint64, header SlotHeader, b []byte, checkExisting bool) (uint64, error) {
	if err := h.failedErr(); err != nil {
		return 0, err
	}
	h.modeMu.RLock()
	defer h.modeMu.RUnlock()
	if len(b) > h.class.Width-SlotHeaderBytes || header.Reserved != 0 || header.Status != SlotLive {
		return 0, core.Newf(core.KindValidation, "invalid hot slot payload or header")
	}
	if !h.batchActive.Load() {
		h.legacyMu.Lock()
		defer h.legacyMu.Unlock()
	}
	var target uint64
	reuse := false
	if slot != nil {
		target = *slot
		if target >= h.cursorValue() {
			return 0, core.Newf(core.KindNotFound, "hot slot %d unallocated", target)
		}
		if checkExisting {
			old, err := h.ReadSlotHeader(target)
			if err != nil {
				return 0, err
			}
			if old.Status == SlotEmpty {
				return 0, core.Newf(core.KindNotFound, "hot slot %d reclaimed", target)
			}
		}
	} else {
		h.metaMu.Lock()
		if len(h.free) > 0 {
			target = h.free[len(h.free)-1]
			h.free = h.free[:len(h.free)-1]
			reuse = true
		} else {
			target = h.cursor
			if target == h.capacity {
				if err := h.growLocked(); err != nil {
					h.metaMu.Unlock()
					h.setFailed(err)
					return 0, err
				}
			}
			h.cursor++
		}
		h.metaMu.Unlock()
	}
	header.PayloadLen = uint16(len(b))
	if err := h.writeInternal(target, header, b); err != nil {
		h.setFailed(err)
		return 0, err
	}
	if slot == nil && !reuse {
		if h.batchActive.Load() {
			// Persist the allocation watermark once at batch end instead of
			// rewriting page 0 for every allocated slot.
			h.headerDirty.Store(true)
		} else {
			h.metaMu.Lock()
			err := h.headerLocked()
			h.metaMu.Unlock()
			if err != nil {
				h.setFailed(err)
				return 0, err
			}
		}
	}
	h.dirty.Store(true)
	return target, nil
}

func (h *HotTier) write(slot uint64, header SlotHeader, payload []byte) error {
	h.modeMu.RLock()
	defer h.modeMu.RUnlock()
	if !h.batchActive.Load() {
		h.legacyMu.Lock()
		defer h.legacyMu.Unlock()
	}
	if err := h.writeInternal(slot, header, payload); err != nil {
		h.setFailed(err)
		return err
	}
	return nil
}

func (h *HotTier) writeInternal(slot uint64, header SlotHeader, payload []byte) (err error) {
	if err := h.failedErr(); err != nil {
		return err
	}
	stripe := h.stripeForSlot(slot)
	stripe.Lock()
	defer stripe.Unlock()
	defer func() {
		if err != nil {
			h.setFailed(err)
		}
	}()
	off := int64(SlotOffset(slot, h.class))
	first := off / PageSize * PageSize
	end := int64(SlotOffset(slot+1, h.class))
	width := h.class.Width
	aligned := width >= PageSize && width%PageSize == 0
	nPages := int((end - first + PageSize - 1) / PageSize)
	batchActive := h.batchActive.Load()
	if batchActive && nPages == 1 {
		// Batch writes reuse one mutable page buffer per touched page. Readers
		// take the same stripe lock while copying/decoding a slot; pending
		// pages are journaled once per batch before their first mutation.
		pageOff := first
		h.dataMu.Lock()
		page, exists := h.pendingData[pageOff]
		h.dataMu.Unlock()
		created := false
		if !exists || len(page) < PageSize {
			page = make([]byte, PageSize)
			if !aligned {
				if rerr := h.readSlotPage(pageOff, page); rerr != nil {
					return rerr
				}
			}
			h.dataMu.Lock()
			if h.pendingData == nil {
				h.pendingData = make(map[int64][]byte)
			}
			if existing, ok := h.pendingData[pageOff]; ok && len(existing) >= PageSize {
				page = existing
			} else {
				h.pendingData[pageOff] = page
				created = true
			}
			h.dataMu.Unlock()
			if created {
				if jerr := h.journalBatchPages(first, page); jerr != nil {
					h.dataMu.Lock()
					failedPage, ok := h.pendingData[pageOff]
					if ok && len(failedPage) > 0 && &failedPage[0] == &page[0] {
						delete(h.pendingData, pageOff)
					}
					h.dataMu.Unlock()
					return jerr
				}
			}
		}
		within := int(off - first)
		b := page[within : within+width]
		clear(b)
		EncodeSlotHeaderTo(b, header)
		copy(b[SlotHeaderBytes:], payload)
		var crcBuf [8 * 4]byte
		binary.LittleEndian.PutUint32(crcBuf[0:], Checksum(page))
		if created && h.cache != nil {
			h.cache.insertPageOwned(h.cacheKey(pageOff), page)
		}
		h.crcMu.Lock()
		if h.crcDirty == nil {
			h.crcDirty = make(map[int64]uint32)
		}
		h.crcDirty[pageOff] = binary.LittleEndian.Uint32(crcBuf[0:])
		h.crcMu.Unlock()
		h.markSlotUsed(slot, header.Status)
		return nil
	}
	pages := make([]byte, nPages*PageSize)
	if !aligned {
		// Narrow classes pack multiple slots per page, so sibling slots on the
		// same page must be preserved. Wide aligned classes cover whole pages
		// exclusively and are overwritten in full; skip the old-page reads.
		for i := 0; i < len(pages); i += PageSize {
			if err := h.readSlotPage(first+int64(i), pages[i:i+PageSize]); err != nil {
				return err
			}
		}
	}
	b := pages[off-first : end-first]
	clear(b)
	EncodeSlotHeaderTo(b, header)
	copy(b[SlotHeaderBytes:], payload)
	if batchActive {
		if err := h.journalBatchPages(first, pages); err != nil {
			return err
		}
	} else {
		offsets := make([]int64, 0, nPages)
		for i := 0; i < len(pages); i += PageSize {
			offsets = append(offsets, first+int64(i))
		}
		if err := h.persistUndo(offsets); err != nil {
			return err
		}
	}
	if batchActive {
		if err := h.queueDataPages(first, pages); err != nil {
			return err
		}
	} else if err := h.data.WriteFull(b, off); err != nil {
		return err
	}
	if len(pages) > 0 {
		var crcBuf [8 * 4]byte
		if nPages > 8 {
			return core.Newf(core.KindInternal, "hot write spans too many pages: %d", nPages)
		}
		for i := 0; i < nPages; i++ {
			page := pages[i*PageSize : (i+1)*PageSize]
			binary.LittleEndian.PutUint32(crcBuf[i*4:], Checksum(page))
			if h.cache != nil {
				// The page buffer is freshly allocated for this write and no
				// longer mutated after sealing; transfer ownership to the cache
				// instead of copying another PageSize per touched page.
				h.cache.insertPageOwned(h.cacheKey(first+int64(i*PageSize)), page)
			}
		}
		if batchActive {
			h.crcMu.Lock()
			if h.crcDirty == nil {
				h.crcDirty = make(map[int64]uint32)
			}
			for i := 0; i < nPages; i++ {
				h.crcDirty[first+int64(i*PageSize)] = binary.LittleEndian.Uint32(crcBuf[i*4:])
			}
			h.crcMu.Unlock()
		} else if err := h.crc.WriteFull(crcBuf[:nPages*4], first/PageSize*4); err != nil {
			return err
		}
	}
	if !batchActive {
		if err := h.clearUndo(); err != nil {
			return err
		}
	}
	h.markSlotUsed(slot, header.Status)
	return nil
}

func (h *HotTier) markSlotUsed(slot uint64, status SlotStatus) {
	h.bitmapMu.Lock()
	defer h.bitmapMu.Unlock()
	byteIdx := int(slot / 8)
	if byteIdx >= len(h.usedBits) {
		if byteIdx < cap(h.usedBits) {
			oldLen := len(h.usedBits)
			h.usedBits = h.usedBits[:byteIdx+1]
			clear(h.usedBits[oldLen:])
		} else {
			newCap := max(64, cap(h.usedBits)*2)
			if newCap < byteIdx+1 {
				newCap = byteIdx + 1
			}
			nb := make([]byte, byteIdx+1, newCap)
			copy(nb, h.usedBits)
			h.usedBits = nb
		}
	}
	mask := byte(1 << (slot % 8))
	oldByte := h.usedBits[byteIdx]
	newByte := oldByte &^ mask
	if status == SlotLive {
		newByte |= mask
	}
	if newByte == oldByte {
		return
	}
	h.usedBits[byteIdx] = newByte
	if h.batchActive.Load() {
		if !h.bitmapDirty {
			h.bitmapDirty = true
			h.bitmapDirtyMin, h.bitmapDirtyMax = byteIdx, byteIdx
		} else {
			if byteIdx < h.bitmapDirtyMin {
				h.bitmapDirtyMin = byteIdx
			}
			if byteIdx > h.bitmapDirtyMax {
				h.bitmapDirtyMax = byteIdx
			}
		}
	} else {
		var bits [1]byte
		bits[0] = newByte
		_ = h.bitmap.WriteFull(bits[:], int64(byteIdx))
	}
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
	h.metaMu.Lock()
	h.free = append(h.free, slot)
	h.metaMu.Unlock()
	return nil
}

// ScanSlots visits every allocated slot, including tombstones and reclaimed
// slots. The callback must not modify the tier.
func (h *HotTier) ScanSlots(visit func(uint64, SlotHeader, []byte) error) error {
	if err := h.failedErr(); err != nil {
		return err
	}
	// Retain pages shared by adjacent narrow slots during a scan.
	width := h.class.Width
	size := max(PageSize, width)
	page := make([]byte, size)
	cursor := h.cursorValue()
	for slot := uint64(0); slot < cursor; slot++ {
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
	cursor := h.cursorValue()
	bits := make([]byte, (cursor+7)/8)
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
	h.bitmapMu.Lock()
	h.usedBits = bits
	h.bitmapMu.Unlock()
	h.metaMu.Lock()
	h.free = free
	h.metaMu.Unlock()
	return nil
}

func (h *HotTier) undoPath() string {
	return strings.TrimSuffix(h.path, ".dat") + ".undo"
}

func (h *HotTier) beginBatch() {
	h.modeMu.Lock()
	defer h.modeMu.Unlock()
	cursor := h.cursorValue()
	h.batchMu.Lock()
	defer h.batchMu.Unlock()
	h.batchStartCursor = cursor
	if h.batchOld == nil {
		h.batchOld = make(map[int64]struct{})
	} else {
		clear(h.batchOld)
	}
	if err := h.ensureUndoFileLocked(); err != nil {
		h.setFailed(err)
		return
	}
	if err := h.truncateUndoLocked(); err != nil {
		h.setFailed(err)
		return
	}
	h.batchActive.Store(true)
}

func (h *HotTier) flushBatchDerived() error {
	var errs []error
	h.crcMu.Lock()
	if len(h.crcDirty) > 0 {
		offsets := make([]int64, 0, len(h.crcDirty))
		for off := range h.crcDirty {
			offsets = append(offsets, off)
		}
		sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })
		i := 0
		for i < len(offsets) {
			j := i + 1
			for j < len(offsets) && offsets[j] == offsets[j-1]+PageSize {
				j++
			}
			buf := make([]byte, (j-i)*4)
			for k := i; k < j; k++ {
				binary.LittleEndian.PutUint32(buf[(k-i)*4:], h.crcDirty[offsets[k]])
			}
			if err := h.crc.WriteFull(buf, offsets[i]/PageSize*4); err != nil {
				errs = append(errs, err)
				break
			}
			i = j
		}
		clear(h.crcDirty)
	}
	h.crcMu.Unlock()
	h.bitmapMu.Lock()
	if h.bitmapDirty {
		buf := append([]byte(nil), h.usedBits[h.bitmapDirtyMin:h.bitmapDirtyMax+1]...)
		if err := h.bitmap.WriteFull(buf, int64(h.bitmapDirtyMin)); err != nil {
			errs = append(errs, err)
		}
		h.bitmapDirty = false
	}
	h.bitmapMu.Unlock()
	return errors.Join(errs...)
}

func (h *HotTier) endBatch() error {
	h.modeMu.Lock()
	defer h.modeMu.Unlock()
	var errs []error
	headerDirty := h.headerDirty.Swap(false)
	if h.batchActive.Load() {
		if err := h.flushBatchData(); err != nil {
			errs = append(errs, err)
			h.setFailed(err)
		}
		if err := h.flushBatchDerived(); err != nil {
			errs = append(errs, err)
			h.setFailed(err)
		}
	}
	if headerDirty && h.batchActive.Load() {
		h.metaMu.Lock()
		if h.batchActive.Load() {
			if err := h.headerLocked(); err != nil {
				errs = append(errs, err)
				h.setFailed(err)
			}
		}
		h.metaMu.Unlock()
	}
	h.batchMu.Lock()
	if h.batchActive.Load() {
		if err := h.truncateUndoLocked(); err != nil {
			errs = append(errs, err)
		}
		h.batchActive.Store(false)
		h.batchOld = nil
		h.batchStartCursor = 0
	}
	h.batchMu.Unlock()
	return errors.Join(errs...)
}

func (h *HotTier) ensureUndoFileLocked() error {
	if h.undoFile != nil {
		return nil
	}
	if h.vfs == nil || h.path == "" {
		return nil
	}
	f, err := h.vfs.Open(h.undoPath(), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return MapStorageError(err)
	}
	h.undoFile = f
	h.undoSize = 0
	if info, serr := f.Stat(); serr == nil {
		h.undoSize = info.Size()
	}
	return nil
}

func (h *HotTier) truncateUndoLocked() error {
	if h.undoFile == nil || h.undoSize == 0 {
		h.undoSize = 0
		return nil
	}
	if err := h.undoFile.Truncate(0); err != nil {
		return MapStorageError(err)
	}
	h.undoSize = 0
	return nil
}

func (h *HotTier) appendBatchRecordsLocked(recs []batchPageRecord) error {
	if len(recs) == 0 {
		return nil
	}
	if err := h.ensureUndoFileLocked(); err != nil {
		return err
	}
	if h.undoFile == nil {
		return nil
	}
	prefix := 0
	if h.undoSize == 0 {
		prefix = len(hotBatchLogMagic)
	}
	need := prefix + len(recs)*batchLogRecordSize
	bufp := undoBufPool.Get().(*[]byte)
	if cap(*bufp) < need {
		*bufp = make([]byte, need)
	} else {
		*bufp = (*bufp)[:need]
	}
	buf := *bufp
	pos := 0
	if prefix > 0 {
		copy(buf, hotBatchLogMagic)
		pos = prefix
	}
	for _, r := range recs {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], uint64(r.off))
		copy(buf[pos+8:pos+8+PageSize], r.page)
		binary.LittleEndian.PutUint32(buf[pos+8+PageSize:], Checksum(buf[pos:pos+8+PageSize]))
		pos += batchLogRecordSize
	}
	err := writeFullAt(h.undoFile, buf, h.undoSize)
	undoBufPool.Put(bufp)
	if err != nil {
		return MapStorageError(err)
	}
	h.undoSize += int64(need)
	return nil
}

// syncBatchUndo flushes the batch undo log once before the batch's data files
// are synced. Per-page fsyncs inside a batch would otherwise dominate balanced
// durability latency.
func (h *HotTier) syncBatchUndo() error {
	h.batchMu.Lock()
	defer h.batchMu.Unlock()
	if h.undoFile == nil || h.undoSize == 0 || h.skipSync() {
		return nil
	}
	if err := h.undoFile.Sync(); err != nil {
		return MapStorageError(err)
	}
	return nil
}

func (h *HotTier) journalBatchPage(off int64, old []byte) error {
	h.batchMu.Lock()
	defer h.batchMu.Unlock()
	if !h.batchActive.Load() {
		return nil
	}
	if h.batchOld == nil {
		h.batchOld = make(map[int64]struct{})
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
				return nil
			}
		}
	}
	if old == nil {
		bufp := undoBufPool.Get().(*[]byte)
		if cap(*bufp) < PageSize {
			*bufp = make([]byte, PageSize)
		} else {
			*bufp = (*bufp)[:PageSize]
		}
		page := *bufp
		if err := h.data.ReadFull(page, off); err != nil {
			clear(page)
		}
		err := h.appendBatchRecordsLocked([]batchPageRecord{{off: off, page: page}})
		// appendBatchRecordsLocked has copied the page into its buffer.
		undoBufPool.Put(bufp)
		if err != nil {
			return err
		}
	} else if err := h.appendBatchRecordsLocked([]batchPageRecord{{off: off, page: old}}); err != nil {
		return err
	}
	h.batchOld[off] = struct{}{}
	return nil
}

// journalBatchPages journals all not-yet-recorded pages of a slot write in one
// append (and one fsync in balanced mode) instead of one syscall per page.
func (h *HotTier) journalBatchPages(first int64, pages []byte) error {
	h.batchMu.Lock()
	defer h.batchMu.Unlock()
	if !h.batchActive.Load() {
		return nil
	}
	if h.batchOld == nil {
		h.batchOld = make(map[int64]struct{})
	}
	var arr [8]batchPageRecord
	recs := arr[:0]
	width := uint64(h.class.Width)
	for i := 0; i < len(pages); i += PageSize {
		off := first + int64(i)
		if _, ok := h.batchOld[off]; ok {
			continue
		}
		if off != 0 {
			start := off - FileHeaderSize
			if start >= 0 && uint64(start)/width >= h.batchStartCursor {
				continue
			}
		}
		recs = append(recs, batchPageRecord{off: off, page: pages[i : i+PageSize]})
	}
	if len(recs) == 0 {
		return nil
	}
	if err := h.appendBatchRecordsLocked(recs); err != nil {
		return err
	}
	for _, r := range recs {
		h.batchOld[r.off] = struct{}{}
	}
	return nil
}

func (h *HotTier) persistUndo(offsets []int64) error {
	if h.vfs == nil || h.path == "" || len(offsets) == 0 {
		return nil
	}
	h.batchMu.Lock()
	defer h.batchMu.Unlock()
	need := 12 + len(offsets)*(8+PageSize) + 4
	bufp := undoBufPool.Get().(*[]byte)
	if cap(*bufp) < need {
		*bufp = make([]byte, need)
	} else {
		*bufp = (*bufp)[:need]
	}
	buf := *bufp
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
	if err := h.ensureUndoFileLocked(); err != nil {
		undoBufPool.Put(bufp)
		return err
	}
	if h.undoFile != nil {
		err := writeFullAt(h.undoFile, buf, 0)
		if err != nil {
			undoBufPool.Put(bufp)
			return MapStorageError(err)
		}
		if h.undoSize > int64(need) {
			if terr := h.undoFile.Truncate(int64(need)); terr != nil {
				undoBufPool.Put(bufp)
				return MapStorageError(terr)
			}
		}
		h.undoSize = int64(need)
		if !h.skipSync() {
			if serr := h.undoFile.Sync(); serr != nil {
				undoBufPool.Put(bufp)
				return MapStorageError(serr)
			}
		}
	}
	undoBufPool.Put(bufp)
	return nil
}

func (h *HotTier) clearUndo() error {
	// The persistent undo file is left in place; recovery treats a record
	// whose pages all still pass their stored checksums as a completed write.
	// Truncation happens at the next write/batch boundary and on Close.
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
	truncateAndClose := func() error {
		terr := f.Truncate(0)
		cerr := f.Close()
		return MapStorageError(errors.Join(terr, cerr))
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return MapStorageError(err)
	}
	if info.Size() == 0 {
		return truncateAndClose()
	}
	raw := make([]byte, info.Size())
	if _, err = f.ReadAt(raw, 0); err != nil && info.Size() > 0 {
		_ = f.Close()
		return MapStorageError(err)
	}
	if len(raw) >= len(hotBatchLogMagic) && string(raw[:len(hotBatchLogMagic)]) == hotBatchLogMagic {
		// Append-only batch log: replay each complete checksummed page image;
		// a torn trailing record (crash during append) is ignored.
		pos := len(hotBatchLogMagic)
		for pos+batchLogRecordSize <= len(raw) {
			rec := raw[pos : pos+batchLogRecordSize]
			if binary.LittleEndian.Uint32(rec[8+PageSize:]) != Checksum(rec[:8+PageSize]) {
				break
			}
			off := int64(binary.LittleEndian.Uint64(rec[0:8]))
			old := rec[8 : 8+PageSize]
			if off < 0 || off%PageSize != 0 {
				break
			}
			if err = h.data.WriteFull(old, off); err != nil {
				_ = f.Close()
				return err
			}
			if err = h.sealPage(off, old); err != nil {
				_ = f.Close()
				return err
			}
			pos += batchLogRecordSize
		}
		if err = h.repairBatchTail(true); err != nil {
			_ = f.Close()
			return err
		}
		return truncateAndClose()
	}
	batchUndo := false
	if len(raw) >= 8 && string(raw[:8]) == hotBatchUndoMagic {
		batchUndo = true
	} else if len(raw) < 16 || string(raw[:8]) != hotUndoMagic {
		return truncateAndClose()
	}
	if len(raw) < 16 {
		return truncateAndClose()
	}
	// count lives at bytes [8:12] for both formats.
	count := int(binary.LittleEndian.Uint32(raw[8:12]))
	need := 12 + count*(8+PageSize) + 4
	if count < 0 || need != len(raw) || binary.LittleEndian.Uint32(raw[need-4:]) != Checksum(raw[:need-4]) {
		return truncateAndClose()
	}
	type undoEntry struct {
		off  int64
		page []byte
	}
	entries := make([]undoEntry, 0, count)
	pos := 12
	for range count {
		off := int64(binary.LittleEndian.Uint64(raw[pos:]))
		pos += 8
		page := raw[pos : pos+PageSize]
		pos += PageSize
		entries = append(entries, undoEntry{off: off, page: page})
	}
	if batchUndo {
		// Legacy batch undo file: page images are rolled forward.
		for _, e := range entries {
			if err = h.data.WriteFull(e.page, e.off); err != nil {
				_ = f.Close()
				return err
			}
			if err = h.sealPage(e.off, e.page); err != nil {
				_ = f.Close()
				return err
			}
		}
		if err = h.repairBatchTail(true); err != nil {
			_ = f.Close()
			return err
		}
		return truncateAndClose()
	}
	// Single-write undo record: if every page still verifies, the write
	// completed and the record is stale. If any page is torn/missing its
	// checksum, roll all pages back atomically to the pre-write images.
	allValid := true
	var scratch [PageSize]byte
	for _, e := range entries {
		if err = h.readPage(e.off, scratch[:], true); err != nil {
			allValid = false
			break
		}
	}
	if !allValid {
		for _, e := range entries {
			if err = h.data.WriteFull(e.page, e.off); err != nil {
				_ = f.Close()
				return err
			}
			if err = h.sealPage(e.off, e.page); err != nil {
				_ = f.Close()
				return err
			}
		}
		if err = h.repairBatchTail(false); err != nil {
			_ = f.Close()
			return err
		}
	}
	return truncateAndClose()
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
	if err := h.failedErr(); err != nil {
		return err
	}
	if h.skipSync() {
		return nil
	}
	return errors.Join(h.data.Sync(), h.crc.Sync(), h.bitmap.Sync())
}

func (h *HotTier) Close() error {
	var err error
	h.modeMu.Lock()
	h.batchMu.Lock()
	if h.undoFile != nil {
		err = errors.Join(err, h.undoFile.Truncate(0))
		err = errors.Join(err, h.undoFile.Close())
		h.undoFile = nil
		h.undoSize = 0
	}
	h.batchMu.Unlock()
	h.modeMu.Unlock()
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
	if err := h.failedErr(); err != nil {
		return 0, false, err
	}
	if slot >= h.cursorValue() {
		return 0, false, nil
	}
	if len(scratch) < PageSize {
		return 0, false, io.ErrShortBuffer
	}
	stripe := h.stripeForSlot(slot)
	stripe.RLock()
	defer stripe.RUnlock()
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

// ReadSlotIntoWithHeader is the buffer-reuse variant of ReadSlotRecord. It
// writes the live payload into dst and returns its length. scratch must fit
// one page. The returned header is always decoded.
func (h *HotTier) ReadSlotIntoWithHeader(slot uint64, dst, scratch []byte) (SlotHeader, int, bool, error) {
	if err := h.failedErr(); err != nil {
		return SlotHeader{}, 0, false, err
	}
	if slot >= h.cursorValue() {
		return SlotHeader{}, 0, false, nil
	}
	if len(scratch) < PageSize {
		return SlotHeader{}, 0, false, io.ErrShortBuffer
	}
	stripe := h.stripeForSlot(slot)
	stripe.RLock()
	defer stripe.RUnlock()
	scratch = scratch[:PageSize]
	start := int64(SlotOffset(slot, h.class))
	offset, index := start/PageSize*PageSize, int(start%PageSize)
	if err := h.copySlotPage(offset, scratch); err != nil {
		return SlotHeader{}, 0, false, err
	}
	header, err := DecodeSlotHeader(scratch[index:], h.class.Width)
	if err != nil {
		return SlotHeader{}, 0, false, err
	}
	if header.Status != SlotLive {
		return header, 0, false, nil
	}
	size := int(header.PayloadLen)
	if len(dst) < size {
		return header, 0, false, io.ErrShortBuffer
	}
	n := copy(dst[:size], scratch[index+SlotHeaderBytes:])
	for n < size {
		offset += PageSize
		if err = h.copySlotPage(offset, scratch); err != nil {
			return SlotHeader{}, 0, false, err
		}
		n += copy(dst[n:size], scratch)
	}
	return header, size, true, nil
}

func (h *HotTier) copySlotPage(offset int64, dst []byte) error {
	if h.cache != nil && h.cache.getInto(h.cacheKey(offset), dst) {
		return nil
	}
	return h.readSlotPage(offset, dst)
}
