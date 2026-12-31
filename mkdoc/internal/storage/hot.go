package storage

// Hot tier: fixed-width inline slots in size-classed files.
//
// Layout per size-class file `hot-<class>.dat`:
//
//	4096-byte header: magic "MKDHOT01", class bytes, slot_count, free_cursor,
//	                  epoch, header_crc32c
//	slot s at 4096 + s*width:
//	  [status:1][ver:8][ts:8][len:2][payload: width-19]
//	  status: 0=empty 1=live 2=tombstone 3=moved_to_warm
//
// TODO(M1): finalize the record header (pre-image pointer for MVCC, txn id,
// checksum strategy). Every 4 KiB page carries a CRC32C (inline page header or
// sidecar — decide and document).
//
// TODO(M1) implement:
//   - size class selection (SizeClassForLen)
//   - slot allocation via free list / persisted backfill cursor
//   - in-place update (zero-pad tail; no relocation while size fits)
//   - delete -> tombstone; reuse deferred until MVCC GC permits
//   - used bitmap maintenance (rebuildable)
//   - VACUUM (rewrite tombstones to empty) and COMPACT (pack live docs)
//   - checksum verification on read; repair from WAL on mismatch
//   - power-of-two virtual growth so extending the file does not remap per insert
var SizeClasses = [...]int{64, 256, 1024, 4096, 16 * 1024}

// SlotHeaderBytes is the per-slot fixed header size.
const SlotHeaderBytes = 19

// SizeClass is one hot-tier slot width.
type SizeClass struct {
	Width int
}

// SizeClassForLen picks the smallest class that fits len payload bytes.
// Returns ok=false when the document exceeds the largest hot class.
func SizeClassForLen(n int) (class SizeClass, ok bool) {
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

// ReadSlot reads and decodes one slot (verifying its page checksum).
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
