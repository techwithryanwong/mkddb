package storage

// MVCC history log (`history.dat`): durable pre-images / version records for
// snapshot reads, rollback, and change-stream pre-images.
//
// Design decision D14:
//   - The hot slot is overwritten in place on update; the PREVIOUS bytes are
//     appended to history.dat as a record keyed by (DocID, version) before the
//     slot is overwritten. The slot header's history_offset points at the newest
//     record for that DocID. The WAL record also carries the pre-image/delta, so
//     after a crash recovery can re-apply the change and rebuild or verify
//     history.dat (history is not allowed to be the only copy before commit).
//   - Record format: `len:u32 | crc32c:u32 | version:u64 | docID:u64 | flags:u8 |
//     payload[len]` (flags bit0 = deleted/tombstone pre-image, bit1 = delta vs
//     full pre-image).
//   - A snapshot at version V reads the current slot if its version <= V,
//     otherwise walks history records for DocID until it finds the newest record
//     with version <= V.
//   - GC: background compaction drops records older than the oldest active
//     snapshot (SnapshotRegistry.SafeGCTs). Long-lived readers are bounded:
//     snapshots have a max age / lease (default 5 minutes, configurable); an
//     expired snapshot is aborted with core.KindTimeout so GC is never starved.
//     If a transaction needs to outlive the lease it must be renewed explicitly.
//   - Memory/disk budget: records are counted against the collection's history
//     budget; when exceeded the GC runs early or the writer blocks/errors.
//
// TODO(M1): implement segmented history files (history.NNNNNN.dat) with an
// index (DocID, version) -> offset for fast snapshot lookups; periodic GC
// rewriting into a compact file; crash-safe ordering (history append MUST be
// durable before the slot overwrite/WAL commit is acknowledged).

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// HistoryRecord is one pre-image/version record in history.dat.
type HistoryRecord struct {
	DocID    core.DocID
	Version  uint64
	Deleted  bool
	Delta    bool
	PreImage []byte
}

// HistoryLog appends and reads MVCC version records.
type HistoryLog struct{}

// Append records a pre-image for (docID, version) and returns its file offset.
func (h *HistoryLog) Append(rec HistoryRecord) (uint64, error) {
	panic("TODO(M1): append history record")
}

// ReadVersion returns the newest pre-image for docID with version <= atVersion.
func (h *HistoryLog) ReadVersion(docID core.DocID, atVersion uint64) (*HistoryRecord, error) {
	panic("TODO(M1): read historical version")
}

// CompactBefore removes records no version <= keepFrom can need.
func (h *HistoryLog) CompactBefore(keepFrom uint64) (uint64, error) {
	panic("TODO(M1): compact history log")
}
