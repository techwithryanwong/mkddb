package storage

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
//	4096-byte header: magic "MKDHOT01", class width, slot_count, free_cursor,
//	                  epoch, header_crc32c
//	slot s at 4096 + s*width:
//	  [status:1][flags:1][payload_len:2][version:8][history_offset:8][reserved:4]
//	  = 24-byte slot header, followed by payload bytes zero-padded to width-24
//
//   status: 0=empty 1=live 2=tombstone 3=moved_to_warm
//   history_offset: offset of the newest pre-image record in history.dat (0=none)
//
// Slots are written in place: an update that fits the same class overwrites the
// slot payload and appends the previous bytes to history.dat (MVCC). If the new
// document does not fit the class (growth), the document gets a new slot in the
// appropriate class/tier and the DocID->Locator table (locator.go) is updated;
// index entries and primary index references use the stable DocID, so they do
// NOT need rewriting on relocation (only the MVCC visibility of the new version
// is recorded).
//
// Page checksums: every 4 KiB page carries a CRC32C (inline per-page header or
// sidecar — decide and document in M1). A torn write is detected on read and
// repaired from the WAL during recovery.
//
// TODO(M1): implement with pread/pwrite (golang.org/x/sys/unix) + the bounded
// PageCache (no mmap by default; D18):
//   - size class selection (SizeClassForLen) against Config.HotMaxBytes payload cap
//   - slot allocation via free list / persisted backfill cursor
//   - in-place update (zero-pad tail) + append pre-image to history.dat
//   - growth/server: relocate to another class/tier, update LocatorTable
//   - delete -> tombstone; physical reuse deferred until MVCC GC allows
//   - used bitmap maintenance (rebuildable)
//   - VACUUM (rewrite tombstones to empty) and COMPACT (pack live docs, rewriting
//     locators + rebuilding affected indexes; DocID stays stable)
//   - checksum verification on read; repair from WAL on mismatch
//   - power-of-two capacity growth so extending the file does not re-read headers per insert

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
	if n < 0 {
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

// HotTier is the file handle/reader/writer for one hot size class.
type HotTier struct {
	class SizeClass
	path  string
}

// OpenHotTier opens or creates a hot tier file.
func OpenHotTier(path string, class SizeClass) (*HotTier, error) {
	panic("TODO(M1): open hot tier file")
}

// ReadSlot reads and decodes one slot (verifying page checksums).
func (h *HotTier) ReadSlot(slot uint64) ([]byte, bool, error) {
	panic("TODO(M1): read slot")
}

// WriteSlot writes a slot in place, or allocates/backfills when slot == nil.
func (h *HotTier) WriteSlot(slot *uint64, bytes []byte) (uint64, error) {
	panic("TODO(M1): write slot")
}

// DeleteSlot marks a slot as a tombstone.
func (h *HotTier) DeleteSlot(slot uint64) (bool, error) {
	panic("TODO(M1): mark tombstone")
}
