// Package wal implements the write-ahead log:
//
//   - framed records with CRC32C and LSNs (record.go)
//   - segmented node-level files `wal.NNNNNN` in <data_dir>/wal with rotation
//     (segment.go; D27 — records carry CollectionID so multi-collection
//     transactions commit atomically in one batch)
//   - group commit with leader/follower batching and durability tiers (groupcommit.go)
//   - checkpoint coordination with storage (checkpoint.go)
//   - crash recovery: truncate torn tails, idempotent replay (recovery.go)
//
// Invariants:
//  1. A record is durable (visible after crash) iff its frame is fully written
//     and its batch reached the required fsync level.
//  2. Recovery applies committed transactions only; uncommitted transactions are
//     rolled back using undo/pre-image information.
//  3. Checkpoint order: flush data pages -> fsync data -> advance checkpoint LSN
//     -> rotate/delete WAL segments below it.
//
// Note (D15): this is the storage WAL only. Raft keeps its own log with
// (index, term) entries and conflict-suffix truncation in internal/repl.
// Sharded deployments have one data dir/WAL per shard node.
//
// Planned deps (stdlib only in skeleton): hash/crc32 (Castagnoli) for CRC32C.
package wal

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

var walIndexCounter atomic.Uint64

// WAL is a node-level log. Its owner serializes appends, syncs and retention.
type WAL struct {
	mu           sync.Mutex
	dir          string
	vfs          storage.VFS
	segmentBytes int64
	segments     []SegmentInfo
	active       *SegmentWriter
	metrics      core.Metrics
	indexDirty   atomic.Bool
}

type Options struct {
	VFS          storage.VFS
	SegmentBytes int64
	// Metrics receives append/sync counters and latency histograms.
	Metrics core.Metrics
}

// Open opens the node-level log under dataDir/wal and rebuilds the derived
// index from checksummed segments. Only the newest segment may have a torn tail.
func Open(dataDir string, options Options) (*WAL, error) {
	if options.VFS == nil {
		options.VFS = storage.DefaultVFS
	}
	if options.SegmentBytes == 0 {
		options.SegmentBytes = core.DefaultConfig().WALSegmentBytes
	}
	if options.SegmentBytes < segmentHeaderSize || dataDir == "" {
		return nil, core.Newf(core.KindValidation, "invalid WAL options")
	}
	w := &WAL{dir: filepath.Join(dataDir, "wal"), vfs: options.VFS, segmentBytes: options.SegmentBytes, metrics: options.Metrics}
	if err := w.vfs.MkdirAll(w.dir, 0700); err != nil {
		return nil, storage.MapStorageError(err)
	}
	if err := w.vfs.SyncDir(dataDir); err != nil {
		return nil, storage.MapStorageError(err)
	}
	prevRepair := repairCorruptTail.Swap(true)
	defer repairCorruptTail.Store(prevRepair)
	ids, err := listSegments(w.vfs, w.dir)
	if err != nil {
		return nil, err
	}
	for i, id := range ids {
		last := i == len(ids)-1
		var base core.LSN
		if i > 0 {
			if id != ids[i-1]+1 {
				return nil, core.Newf(core.KindCorrupt, "nonconsecutive WAL segments")
			}
			base = w.segments[i-1].LastLSN + 1
		}
		seg, e := openSegment(w.vfs, w.dir, id, base, false, last)
		if e != nil {
			return nil, e
		}
		w.segments = append(w.segments, seg.info())
		if last {
			w.active = seg
		} else {
			_ = seg.Close()
			if seg.nextLSN == seg.baseLSN {
				return nil, core.Newf(core.KindCorrupt, "empty sealed WAL segment")
			}
		}
	}
	if w.active == nil {
		w.active, err = openSegment(w.vfs, w.dir, 1, 1, true, false)
		if err != nil {
			return nil, err
		}
		w.segments = append(w.segments, w.active.info())
	}
	if err = w.writeIndex(); err != nil {
		_ = w.active.Close()
		return nil, err
	}
	return w, nil
}

func (w *WAL) Append(r *Record) (lsn core.LSN, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.appendLocked(r)
}

func (w *WAL) appendLocked(r *Record) (lsn core.LSN, err error) {
	start := time.Now()
	if w.metrics != nil {
		var size uint64
		if r != nil {
			size = uint64(FrameHeaderSize + recordCommonHeaderSize + len(r.Payload))
		}
		defer func() {
			outcome := "ok"
			if err != nil {
				outcome = "error"
			}
			w.metrics.CounterAdd("mkdocument_wal_append_total", []core.Label{{Key: "result", Value: outcome}}, 1)
			w.metrics.CounterAdd("mkdocument_wal_append_bytes_total", nil, size)
			w.metrics.HistogramRecord("mkdocument_wal_append_seconds", nil, time.Since(start).Seconds())
		}()
	}
	if w.active == nil {
		return 0, os.ErrClosed
	}
	if r == nil || r.Type > RecCheckpoint || len(r.Payload) > MaxFramePayload-recordCommonHeaderSize || w.active.nextLSN == math.MaxUint64 {
		return 0, core.Newf(core.KindValidation, "invalid WAL record or exhausted LSN")
	}
	size := int64(FrameHeaderSize + recordCommonHeaderSize + len(r.Payload))
	if w.active.size > segmentHeaderSize && size > w.segmentBytes-w.active.size {
		if w.active.ID == math.MaxUint64 {
			return 0, core.Newf(core.KindValidation, "WAL segment IDs exhausted")
		}
		if err := w.syncLocked(); err != nil {
			return 0, err
		}
		next, nerr := openSegment(w.vfs, w.dir, w.active.ID+1, w.active.nextLSN, true, false)
		if nerr != nil {
			return 0, nerr
		}
		closeErr := w.active.Close()
		w.active = next
		w.segments = append(w.segments, next.info())
		w.indexDirty.Store(true)
		if err = errors.Join(closeErr, w.writeIndex()); err != nil {
			return 0, err
		}
		w.indexDirty.Store(false)
	}
	lsn, err = w.active.Append(r)
	if err == nil {
		w.segments[len(w.segments)-1] = w.active.info()
	}
	return lsn, err
}

// AppendBatch appends records with one WriteAt per contiguous run that fits in
// the active segment. Used by group commit so a large InsertMany does not pay
// one write syscall per document.
func (w *WAL) AppendBatch(records []*Record) ([]core.LSN, error) {
	if len(records) == 0 {
		return nil, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	lsns := make([]core.LSN, len(records))
	idx := 0
	var buf []byte
	bufRecords := 0
	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		startSize := w.active.size
		if err := writeWAL(w.active.file, buf, startSize); err != nil {
			if truncErr := w.active.file.Truncate(startSize); truncErr != nil {
				w.active.failed = errors.Join(err, storage.MapStorageError(truncErr))
			}
			return err
		}
		w.active.size += int64(len(buf))
		w.active.nextLSN += core.LSN(bufRecords)
		w.segments[len(w.segments)-1] = w.active.info()
		buf = buf[:0]
		bufRecords = 0
		return nil
	}
	rotate := func() error {
		if w.active.ID == math.MaxUint64 {
			return core.Newf(core.KindValidation, "WAL segment IDs exhausted")
		}
		if err := w.syncLocked(); err != nil {
			return err
		}
		next, nerr := openSegment(w.vfs, w.dir, w.active.ID+1, w.active.nextLSN, true, false)
		if nerr != nil {
			return nerr
		}
		closeErr := w.active.Close()
		w.active = next
		w.segments = append(w.segments, next.info())
		w.indexDirty.Store(true)
		if err := errors.Join(closeErr, w.writeIndex()); err != nil {
			return err
		}
		w.indexDirty.Store(false)
		return nil
	}
	for idx < len(records) {
		if w.active == nil {
			return lsns, os.ErrClosed
		}
		chunkStart := idx
		// Build frames for as many records as fit in the active segment.
		for idx < len(records) {
			r := records[idx]
			if r == nil || r.Type > RecCheckpoint || len(r.Payload) > MaxFramePayload-recordCommonHeaderSize || w.active.nextLSN+core.LSN(bufRecords) == math.MaxUint64 {
				return lsns, core.Newf(core.KindValidation, "invalid WAL record or exhausted LSN")
			}
			probe := *r
			probe.LSN = w.active.nextLSN + core.LSN(bufRecords)
			frame := probe.EncodeFrame()
			if frame == nil {
				return lsns, core.Newf(core.KindValidation, "invalid WAL record")
			}
			if w.active.size+int64(len(buf)) > segmentHeaderSize && int64(len(frame)) > w.segmentBytes-(w.active.size+int64(len(buf))) {
				if bufRecords == 0 {
					if err := rotate(); err != nil {
						return lsns, err
					}
					continue
				}
				break
			}
			r.LSN = probe.LSN
			lsns[idx] = probe.LSN
			buf = append(buf, frame...)
			bufRecords++
			idx++
			if w.active.size+int64(len(buf)) >= w.segmentBytes {
				break
			}
		}
		if idx == chunkStart {
			// Only possible when rotation happened; loop retries.
			continue
		}
		if err := flush(); err != nil {
			return lsns, err
		}
		if idx < len(records) && w.active.size > segmentHeaderSize {
			probeSize := int64(FrameHeaderSize + recordCommonHeaderSize + len(records[idx].Payload))
			if probeSize > w.segmentBytes-w.active.size {
				if err := rotate(); err != nil {
					return lsns, err
				}
			}
		}
	}
	return lsns, nil
}

func (w *WAL) Sync() (err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.syncLocked()
}

func (w *WAL) syncLocked() (err error) {
	start := time.Now()
	if w.metrics != nil {
		defer func() {
			outcome := "ok"
			if err != nil {
				outcome = "error"
			}
			w.metrics.CounterAdd("mkdocument_wal_sync_total", []core.Label{{Key: "result", Value: outcome}}, 1)
			w.metrics.HistogramRecord("mkdocument_wal_sync_seconds", nil, time.Since(start).Seconds())
		}()
	}
	if w.active == nil {
		return os.ErrClosed
	}
	if err := w.active.Sync(); err != nil {
		return err
	}
	if w.indexDirty.Swap(false) {
		return w.writeIndex()
	}
	return nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.active == nil {
		return nil
	}
	err := errors.Join(w.syncLocked(), w.active.Close())
	w.active = nil
	return err
}

func (w *WAL) writeIndex() error {
	path := filepath.Join(w.dir, "wal.index")
	temp := filepath.Join(w.dir, fmt.Sprintf("wal.index.tmp.%d", walIndexCounter.Add(1)))
	b, err := json.Marshal(w.segments)
	if err != nil {
		return err
	}
	f, err := w.vfs.Open(temp, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0600)
	if err != nil {
		return storage.MapStorageError(err)
	}
	defer w.vfs.Remove(temp)
	err = writeWAL(f, b, 0)
	if err == nil {
		err = storage.MapStorageError(f.Sync())
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = w.vfs.Rename(temp, path); err != nil {
		return storage.MapStorageError(err)
	}
	return storage.MapStorageError(w.vfs.SyncDir(w.dir))
}

// DeleteThrough removes sealed segments covered by a durable checkpoint. The
// active segment stays on disk to retain the LSN high-water mark.
func (w *WAL) DeleteThrough(checkpoint core.LSN) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.active == nil {
		return os.ErrClosed
	}
	var err error
	for len(w.segments) > 1 && w.segments[0].LastLSN <= checkpoint {
		if err = w.vfs.Remove(segmentPath(w.dir, w.segments[0].ID)); err != nil {
			break
		}
		w.segments = w.segments[1:]
		w.indexDirty.Store(true)
	}
	if !w.indexDirty.Swap(false) {
		return storage.MapStorageError(err)
	}
	return errors.Join(storage.MapStorageError(err), w.writeIndex())
}

type Iterator struct {
	vfs      storage.VFS
	dir      string
	segments []SegmentInfo
	since    core.LSN
	file     storage.File
	offset   int64
	next     core.LSN
}

// Iterator returns an inclusive view of frames from sinceLSN. Close it before
// deleting segments it may still need.
func (w *WAL) Iterator(sinceLSN core.LSN) *Iterator {
	w.mu.Lock()
	segs := append([]SegmentInfo(nil), w.segments...)
	w.mu.Unlock()
	return &Iterator{vfs: w.vfs, dir: w.dir, segments: segs, since: sinceLSN}
}

func (it *Iterator) Next() (*Record, error) {
	for len(it.segments) > 0 {
		seg := it.segments[0]
		if seg.Size == segmentHeaderSize || it.since > seg.LastLSN || (it.file != nil && it.offset == seg.Size) {
			if err := it.closeFile(); err != nil {
				return nil, err
			}
			it.segments = it.segments[1:]
			continue
		}
		if it.file == nil {
			f, err := it.vfs.Open(segmentPath(it.dir, seg.ID), os.O_RDONLY, 0)
			if err != nil {
				return nil, storage.MapStorageError(err)
			}
			it.file, it.offset, it.next = f, segmentHeaderSize, seg.BaseLSN
		}
		r, n, err := readSegmentFrame(it.file, it.offset, seg.Size)
		if err != nil {
			return nil, err
		}
		if r == nil || r.LSN != it.next {
			return nil, core.Newf(core.KindCorrupt, "invalid WAL iterator frame")
		}
		it.offset += n
		it.next++
		if r.LSN >= it.since {
			return r, nil
		}
	}
	return nil, io.EOF
}

func (it *Iterator) closeFile() error {
	if it.file == nil {
		return nil
	}
	err := it.file.Close()
	it.file = nil
	return err
}

func (it *Iterator) Close() error {
	it.segments = nil
	return it.closeFile()
}
