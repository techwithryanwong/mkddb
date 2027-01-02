package storage

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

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
// Implementation (task M1-10):
//   - Append-only segments named history.NNNNNN.dat in the collection directory.
//   - crc32c covers version||docID||flags||payload (the bytes after the CRC).
//   - max payload 64 MiB checked before allocation; incomplete trailing records
//     are torn tails and are truncated on open, while a complete record with a
//     bad CRC is KindCorrupt.
//   - In-memory index (docID, version) -> (segment, offset) rebuilt on open.
//   - CompactBefore rewrites only the records needed for snapshots >= keepFrom
//     (all records with version >= keepFrom plus, per document, the newest
//     record below keepFrom as the floor) into a new segment, fsyncs it, renames
//     it, fsyncs the directory, and only then removes old segments.
//   - Concurrency: Append/CompactBefore are single-writer; readers may call
//     ReadVersion concurrently. An RWMutex makes a reader during compaction see
//     either the old log or the new log, never a mix (the old segments are
//     removed only after the rewrite is durable).

const (
	HistoryHeaderSize          = 4 + 4 + 8 + 8 + 1 // 25 bytes
	MaxHistoryPayloadBytes     = 64 * 1024 * 1024
	DefaultHistorySegmentBytes = 64 * 1024 * 1024
	historyFlagDeleted         = uint8(1 << 0)
	historyFlagDelta           = uint8(1 << 1)
	historyFlagKnownMask       = historyFlagDeleted | historyFlagDelta
)

// HistoryRecord is one pre-image/version record in history.dat.
type HistoryRecord struct {
	DocID    core.DocID
	Version  uint64
	Deleted  bool
	Delta    bool
	PreImage []byte
}

type historySegment struct {
	seq  uint64
	path string
	file File
	size int64
}

type historyIndexEntry struct {
	version uint64
	seg     *historySegment
	offset  int64
	recSize int64
	deleted bool
	delta   bool
}

// HistoryLog appends and reads MVCC version records.
type HistoryLog struct {
	vfs VFS
	dir string

	MaxSegmentBytes int64

	mu        sync.RWMutex
	closed    bool
	segments  []*historySegment
	current   *historySegment
	nextSeq   uint64
	index     map[core.DocID][]historyIndexEntry
	startVer  uint64
	total     int64
	noSync    *atomic.Bool
	deferSync atomic.Bool
}

// OpenHistoryLog opens (creating if needed) the history log in dir using the
// default OS VFS.
func OpenHistoryLog(dir string) (*HistoryLog, error) {
	return OpenHistoryLogWithVFS(DefaultVFS, dir)
}

// OpenHistoryLogWithVFS opens/creates the history log on vfs.
func OpenHistoryLogWithVFS(vfs VFS, dir string) (*HistoryLog, error) {
	if vfs == nil {
		vfs = DefaultVFS
	}
	if dir == "" {
		return nil, core.Newf(core.KindValidation, "history directory must not be empty")
	}
	if err := vfs.MkdirAll(dir, 0o755); err != nil {
		return nil, core.Wrap(core.KindIO, err, "create history directory %q", dir)
	}
	h := &HistoryLog{
		vfs:             vfs,
		dir:             dir,
		MaxSegmentBytes: DefaultHistorySegmentBytes,
		nextSeq:         1,
		index:           make(map[core.DocID][]historyIndexEntry),
	}
	if err := h.load(); err != nil {
		return nil, err
	}
	if h.current == nil {
		seg, err := h.createSegment(h.nextSeq)
		if err != nil {
			return nil, err
		}
		h.nextSeq++
		h.segments = append(h.segments, seg)
		h.current = seg
	}
	return h, nil
}

func historySegmentName(seq uint64) string {
	return fmt.Sprintf("history.%06d.dat", seq)
}

func parseHistorySegmentName(name string) (uint64, bool) {
	if !strings.HasPrefix(name, "history.") || !strings.HasSuffix(name, ".dat") {
		return 0, false
	}
	mid := name[len("history.") : len(name)-len(".dat")]
	if len(mid) != 6 {
		return 0, false
	}
	var seq uint64
	for i := 0; i < len(mid); i++ {
		if mid[i] < '0' || mid[i] > '9' {
			return 0, false
		}
		seq = seq*10 + uint64(mid[i]-'0')
	}
	if seq == 0 {
		return 0, false
	}
	return seq, true
}

func (h *HistoryLog) createSegment(seq uint64) (*historySegment, error) {
	path := filepath.Join(h.dir, historySegmentName(seq))
	f, err := h.vfs.Open(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "create history segment %q", path)
	}
	if err := h.vfs.SyncDir(h.dir); err != nil {
		_ = f.Close()
		return nil, core.Wrap(core.KindIO, err, "sync history dir %q", h.dir)
	}
	return &historySegment{seq: seq, path: path, file: f, size: 0}, nil
}

func (h *HistoryLog) openSegment(seq uint64) (*historySegment, error) {
	path := filepath.Join(h.dir, historySegmentName(seq))
	f, err := h.vfs.Open(path, os.O_RDWR, 0o644)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "open history segment %q", path)
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, core.Wrap(core.KindIO, err, "stat history segment %q", path)
	}
	return &historySegment{seq: seq, path: path, file: f, size: fi.Size()}, nil
}

func readFullAt(f File, buf []byte, off int64) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := f.ReadAt(buf[total:], off+int64(total))
		if n > 0 {
			total += n
		}
		if err != nil {
			if err == io.EOF {
				return total, io.EOF
			}
			return total, err
		}
		if n == 0 {
			return total, io.ErrUnexpectedEOF
		}
	}
	return total, nil
}

func writeFullAt(f File, buf []byte, off int64) error {
	total := 0
	for total < len(buf) {
		n, err := f.WriteAt(buf[total:], off+int64(total))
		if n > 0 {
			total += n
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func encodeHistoryRecord(rec HistoryRecord) ([]byte, error) {
	if rec.DocID == 0 {
		return nil, core.Newf(core.KindValidation, "history record DocID must be >= 1")
	}
	if len(rec.PreImage) > MaxHistoryPayloadBytes {
		return nil, core.Newf(core.KindValidation, "history payload %d exceeds limit %d", len(rec.PreImage), MaxHistoryPayloadBytes)
	}
	buf := make([]byte, HistoryHeaderSize+len(rec.PreImage))
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(rec.PreImage)))
	binary.LittleEndian.PutUint64(buf[8:16], rec.Version)
	binary.LittleEndian.PutUint64(buf[16:24], uint64(rec.DocID))
	var flags uint8
	if rec.Deleted {
		flags |= historyFlagDeleted
	}
	if rec.Delta {
		flags |= historyFlagDelta
	}
	buf[24] = flags
	copy(buf[HistoryHeaderSize:], rec.PreImage)
	binary.LittleEndian.PutUint32(buf[4:8], Checksum(buf[8:]))
	return buf, nil
}

func decodeHistoryHeader(b []byte) (payloadLen uint32, crc uint32, version uint64, docID core.DocID, deleted, delta bool, err error) {
	if len(b) < HistoryHeaderSize {
		return 0, 0, 0, 0, false, false, core.Newf(core.KindCorrupt, "history header truncated")
	}
	payloadLen = binary.LittleEndian.Uint32(b[0:4])
	if payloadLen > MaxHistoryPayloadBytes {
		return 0, 0, 0, 0, false, false, core.Newf(core.KindCorrupt, "history payload length %d exceeds limit", payloadLen)
	}
	crc = binary.LittleEndian.Uint32(b[4:8])
	version = binary.LittleEndian.Uint64(b[8:16])
	docID = core.DocID(binary.LittleEndian.Uint64(b[16:24]))
	flags := b[24]
	if flags&^historyFlagKnownMask != 0 {
		return 0, 0, 0, 0, false, false, core.Newf(core.KindCorrupt, "history flags 0x%02x invalid", flags)
	}
	if docID == 0 {
		return 0, 0, 0, 0, false, false, core.Newf(core.KindCorrupt, "history record has docID 0")
	}
	return payloadLen, crc, version, docID, flags&historyFlagDeleted != 0, flags&historyFlagDelta != 0, nil
}

func (h *HistoryLog) load() error {
	entries, err := h.vfs.ReadDir(h.dir)
	if err != nil {
		return core.Wrap(core.KindIO, err, "read history dir %q", h.dir)
	}
	type named struct {
		seq  uint64
		name string
	}
	var segs []named
	maxSeq := uint64(0)
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		seq, ok := parseHistorySegmentName(e.Name())
		if !ok {
			continue
		}
		segs = append(segs, named{seq: seq, name: e.Name()})
		if seq > maxSeq {
			maxSeq = seq
		}
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].seq < segs[j].seq })
	h.nextSeq = maxSeq + 1
	if h.nextSeq == 0 {
		h.nextSeq = 1
	}
	for _, ns := range segs {
		seg, err := h.openSegment(ns.seq)
		if err != nil {
			h.closeSegmentsLocked()
			return err
		}
		if err := h.scanSegmentLocked(seg); err != nil {
			_ = seg.file.Close()
			h.closeSegmentsLocked()
			return err
		}
		h.segments = append(h.segments, seg)
		h.current = seg
	}
	return nil
}

func (h *HistoryLog) scanSegmentLocked(seg *historySegment) error {
	off := int64(0)
	hdr := make([]byte, HistoryHeaderSize)
	for off < seg.size {
		n, rerr := readFullAt(seg.file, hdr, off)
		if rerr == io.EOF && n < HistoryHeaderSize {
			// Torn trailing header: truncate clean tail.
			if err := seg.file.Truncate(off); err != nil {
				return core.Wrap(core.KindIO, err, "truncate torn history segment %q", seg.path)
			}
			seg.size = off
			return nil
		}
		if rerr != nil {
			return core.Wrap(core.KindIO, rerr, "read history header %q at %d", seg.path, off)
		}
		payloadLen, crc, version, docID, deleted, delta, derr := decodeHistoryHeader(hdr)
		if derr != nil {
			return derr
		}
		recSize := int64(HistoryHeaderSize) + int64(payloadLen)
		if off+recSize > seg.size {
			// Torn trailing record payload: truncate to last good record.
			if err := seg.file.Truncate(off); err != nil {
				return core.Wrap(core.KindIO, err, "truncate torn history segment %q", seg.path)
			}
			seg.size = off
			return nil
		}
		payload := make([]byte, payloadLen)
		if payloadLen > 0 {
			if _, err := readFullAt(seg.file, payload, off+HistoryHeaderSize); err != nil {
				return core.Wrap(core.KindIO, err, "read history payload %q at %d", seg.path, off)
			}
		}
		raw := make([]byte, 0, recSize)
		raw = append(raw, hdr...)
		raw = append(raw, payload...)
		if got := Checksum(raw[8:]); got != crc {
			return core.Newf(core.KindCorrupt, "history record checksum mismatch at segment %d offset %d", seg.seq, off)
		}
		h.index[docID] = append(h.index[docID], historyIndexEntry{
			version: version,
			seg:     seg,
			offset:  off,
			recSize: recSize,
			deleted: deleted,
			delta:   delta,
		})
		if len(h.index[docID]) == 1 || version < h.startVer {
			h.startVer = version
		}
		off += recSize
	}
	seg.size = off
	h.total += off
	return nil
}

func (h *HistoryLog) closeSegmentsLocked() {
	for _, seg := range h.segments {
		_ = seg.file.Close()
	}
	h.segments = nil
	h.current = nil
}

// Append records a pre-image for (docID, version) and returns its file offset.
// The record is fsynced before Append returns (durable before the slot
// overwrite/WAL commit is acknowledged).
func (h *HistoryLog) Append(rec HistoryRecord) (uint64, error) {
	if h == nil {
		return 0, core.Newf(core.KindInternal, "nil history log")
	}
	raw, err := encodeHistoryRecord(rec)
	if err != nil {
		return 0, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return 0, core.Newf(core.KindIO, "history log %q is closed", h.dir)
	}
	if h.current == nil {
		return 0, core.Newf(core.KindInternal, "history log has no current segment")
	}
	limit := h.MaxSegmentBytes
	if limit <= 0 {
		limit = DefaultHistorySegmentBytes
	}
	if h.current.size > 0 && h.current.size+int64(len(raw)) > limit {
		seg, serr := h.createSegment(h.nextSeq)
		if serr != nil {
			return 0, serr
		}
		h.nextSeq++
		h.segments = append(h.segments, seg)
		h.current = seg
	}
	off := h.current.size
	if err := writeFullAt(h.current.file, raw, off); err != nil {
		return 0, MapStorageError(core.Wrap(core.KindIO, err, "write history record to %q", h.current.path))
	}
	if (h.noSync == nil || !h.noSync.Load()) && !h.deferSync.Load() {
		if err := h.current.file.Sync(); err != nil {
			return 0, MapStorageError(core.Wrap(core.KindIO, err, "sync history segment %q", h.current.path))
		}
	}
	h.current.size += int64(len(raw))
	h.total += int64(len(raw))
	var flags uint8
	if rec.Deleted {
		flags |= historyFlagDeleted
	}
	if rec.Delta {
		flags |= historyFlagDelta
	}
	h.index[rec.DocID] = append(h.index[rec.DocID], historyIndexEntry{
		version: rec.Version,
		seg:     h.current,
		offset:  off,
		recSize: int64(len(raw)),
		deleted: rec.Deleted,
		delta:   rec.Delta,
	})
	if len(h.index[rec.DocID]) == 1 || rec.Version < h.startVer {
		h.startVer = rec.Version
	}
	return uint64(off), nil
}

func (h *HistoryLog) readRecordAt(entry historyIndexEntry) (*HistoryRecord, error) {
	raw := make([]byte, entry.recSize)
	if _, err := readFullAt(entry.seg.file, raw, entry.offset); err != nil {
		return nil, core.Wrap(core.KindIO, err, "read history record from %q at %d", entry.seg.path, entry.offset)
	}
	payloadLen, crc, version, docID, deleted, delta, err := decodeHistoryHeader(raw)
	if err != nil {
		return nil, err
	}
	if int64(HistoryHeaderSize)+int64(payloadLen) != entry.recSize {
		return nil, core.Newf(core.KindCorrupt, "history record length changed at %q offset %d", entry.seg.path, entry.offset)
	}
	if got := Checksum(raw[8:]); got != crc {
		return nil, core.Newf(core.KindCorrupt, "history record checksum mismatch at %q offset %d", entry.seg.path, entry.offset)
	}
	payload := append([]byte(nil), raw[HistoryHeaderSize:]...)
	return &HistoryRecord{
		DocID:    docID,
		Version:  version,
		Deleted:  deleted,
		Delta:    delta,
		PreImage: payload,
	}, nil
}

// ReadVersion returns the newest pre-image for docID with version <= atVersion.
// It returns (nil, nil) when no such version exists.
func (h *HistoryLog) ReadVersion(docID core.DocID, atVersion uint64) (*HistoryRecord, error) {
	if h == nil {
		return nil, core.Newf(core.KindInternal, "nil history log")
	}
	if docID == 0 {
		return nil, core.Newf(core.KindValidation, "history DocID must be >= 1")
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed {
		return nil, core.Newf(core.KindIO, "history log %q is closed", h.dir)
	}
	entries := h.index[docID]
	var best *historyIndexEntry
	for i := range entries {
		e := &entries[i]
		if e.version > atVersion {
			continue
		}
		if best == nil || e.version > best.version || (e.version == best.version && e.offset > best.offset) {
			best = e
		}
	}
	if best == nil {
		return nil, nil
	}
	return h.readRecordAt(*best)
}

// CompactBefore removes records no version <= keepFrom can need and returns the
// bytes reclaimed. All records with version >= keepFrom are preserved, plus for
// each document the newest record with version < keepFrom (the floor needed by
// ReadVersion for snapshots at keepFrom when there is no newer record).
func (h *HistoryLog) CompactBefore(keepFrom uint64) (uint64, error) {
	if h == nil {
		return 0, core.Newf(core.KindInternal, "nil history log")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return 0, core.Newf(core.KindIO, "history log %q is closed", h.dir)
	}
	// Determine which entries to keep.
	keep := make(map[*historyIndexEntry]struct{})
	for _, entries := range h.index {
		var floor *historyIndexEntry
		for i := range entries {
			e := &entries[i]
			if e.version >= keepFrom {
				keep[e] = struct{}{}
			} else if floor == nil || e.version > floor.version || (e.version == floor.version && e.offset > floor.offset) {
				floor = e
			}
		}
		if floor != nil {
			keep[floor] = struct{}{}
		}
	}
	if len(keep) == 0 {
		// preserve current empty log
		return 0, nil
	}
	// Collect kept entries in original append order (segment seq, offset).
	kept := make([]historyIndexEntry, 0, len(keep))
	for _, entries := range h.index {
		for i := range entries {
			e := entries[i]
			if _, ok := keep[&entries[i]]; ok {
				kept = append(kept, e)
			}
		}
	}
	sort.Slice(kept, func(i, j int) bool {
		if kept[i].seg.seq != kept[j].seg.seq {
			return kept[i].seg.seq < kept[j].seg.seq
		}
		return kept[i].offset < kept[j].offset
	})

	oldTotal := h.total
	newSeq := h.nextSeq
	tmpPath := filepath.Join(h.dir, fmt.Sprintf(".history.compact.%06d.tmp", newSeq))
	finalPath := filepath.Join(h.dir, historySegmentName(newSeq))
	tf, err := h.vfs.Open(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return 0, core.Wrap(core.KindIO, err, "create history compact temp %q", tmpPath)
	}
	cleanup := func() {
		_ = tf.Close()
		_ = h.vfs.Remove(tmpPath)
	}
	newEntries := make([]historyIndexEntry, 0, len(kept))
	newIndex := make(map[core.DocID][]historyIndexEntry)
	newTotal := int64(0)
	newStart := uint64(0)
	for _, e := range kept {
		raw := make([]byte, e.recSize)
		if _, rerr := readFullAt(e.seg.file, raw, e.offset); rerr != nil {
			cleanup()
			return 0, core.Wrap(core.KindIO, rerr, "read history record during compaction")
		}
		// Verify record integrity while copying.
		plen, crc, _, docID, _, _, derr := decodeHistoryHeader(raw)
		if derr != nil {
			cleanup()
			return 0, derr
		}
		if got := Checksum(raw[8:]); got != crc {
			cleanup()
			return 0, core.Newf(core.KindCorrupt, "history record checksum mismatch during compaction")
		}
		if int64(HistoryHeaderSize)+int64(plen) != e.recSize {
			cleanup()
			return 0, core.Newf(core.KindCorrupt, "history record length mismatch during compaction")
		}
		if err := writeFullAt(tf, raw, newTotal); err != nil {
			cleanup()
			return 0, MapStorageError(core.Wrap(core.KindIO, err, "write history compact temp"))
		}
		ne := historyIndexEntry{
			version: e.version,
			offset:  newTotal,
			recSize: e.recSize,
			deleted: e.deleted,
			delta:   e.delta,
		}
		newTotal += e.recSize
		newIndex[docID] = append(newIndex[docID], ne)
		newEntries = append(newEntries, ne)
		if newStart == 0 || e.version < newStart {
			newStart = e.version
		}
	}
	if err := tf.Sync(); err != nil {
		cleanup()
		return 0, MapStorageError(core.Wrap(core.KindIO, err, "sync history compact temp"))
	}
	if err := tf.Close(); err != nil {
		_ = h.vfs.Remove(tmpPath)
		return 0, core.Wrap(core.KindIO, err, "close history compact temp")
	}
	if err := h.vfs.Rename(tmpPath, finalPath); err != nil {
		_ = h.vfs.Remove(tmpPath)
		return 0, core.Wrap(core.KindIO, err, "rename history compact segment")
	}
	if err := h.vfs.SyncDir(h.dir); err != nil {
		return 0, core.Wrap(core.KindIO, err, "sync history dir after compact rename")
	}
	// Open the new segment for further appends.
	nf, err := h.vfs.Open(finalPath, os.O_RDWR, 0o644)
	if err != nil {
		return 0, core.Wrap(core.KindIO, err, "open compacted history segment")
	}
	// Remove old segments and close their handles.
	oldSegs := h.segments
	newSeg := &historySegment{seq: newSeq, path: finalPath, file: nf, size: newTotal}
	for _, seg := range oldSegs {
		_ = seg.file.Close()
		_ = h.vfs.Remove(seg.path)
	}
	_ = h.vfs.SyncDir(h.dir)
	// Set segment pointers in new index entries.
	for docID, entries := range newIndex {
		for i := range entries {
			entries[i].seg = newSeg
		}
		newIndex[docID] = entries
	}
	h.segments = []*historySegment{newSeg}
	h.current = newSeg
	h.nextSeq = newSeq + 1
	h.index = newIndex
	h.total = newTotal
	h.startVer = newStart
	if oldTotal > newTotal {
		return uint64(oldTotal - newTotal), nil
	}
	return 0, nil
}

// HistoryStartVersion returns the lowest version still retained (0 if empty).
func (h *HistoryLog) HistoryStartVersion() uint64 {
	if h == nil {
		return 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.startVer
}

// StartVersion is an alias for HistoryStartVersion.
func (h *HistoryLog) StartVersion() uint64 { return h.HistoryStartVersion() }

// TotalBytes returns the on-disk size of all history segments.
func (h *HistoryLog) TotalBytes() int64 {
	if h == nil {
		return 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.total
}

// SegmentCount returns the number of history segment files.
func (h *HistoryLog) SegmentCount() int {
	if h == nil {
		return 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.segments)
}

// SetDeferSync controls whether Append defers fsync to the write-batch end.
func (h *HistoryLog) SetDeferSync(v bool) {
	if h != nil {
		h.deferSync.Store(v)
	}
}

// Sync fsyncs the current segment file.
func (h *HistoryLog) Sync() error {
	if h == nil {
		return core.Newf(core.KindInternal, "nil history log")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return core.Newf(core.KindIO, "history log %q is closed", h.dir)
	}
	if h.current == nil {
		return nil
	}
	if h.noSync != nil && h.noSync.Load() {
		return nil
	}
	if err := h.current.file.Sync(); err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "sync history segment"))
	}
	return nil
}

// Close closes all history segments.
func (h *HistoryLog) Close() error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	h.closed = true
	var firstErr error
	for _, seg := range h.segments {
		if err := seg.file.Sync(); err != nil && firstErr == nil {
			firstErr = core.Wrap(core.KindIO, err, "sync history segment %q", seg.path)
		}
		if err := seg.file.Close(); err != nil && firstErr == nil {
			firstErr = core.Wrap(core.KindIO, err, "close history segment %q", seg.path)
		}
	}
	h.segments = nil
	h.current = nil
	return firstErr
}
