package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// repairCorruptTail enables discarding a corrupt active-segment tail during
// WAL.Open (server startup). Recover() keeps strict corruption reporting.
var repairCorruptTail atomic.Bool

type SegmentID uint64

const segmentHeaderSize = 32
const segmentMagic = "MKDWAL01"

type SegmentInfo struct {
	ID      SegmentID
	BaseLSN core.LSN
	LastLSN core.LSN
	Size    int64
}

type SegmentWriter struct {
	truncatedTail    int64
	ID               SegmentID
	file             storage.File
	baseLSN, nextLSN core.LSN
	size             int64
	failed           error
}

func segmentPath(dir string, id SegmentID) string {
	return filepath.Join(dir, fmt.Sprintf("wal.%06d", id))
}

func OpenSegment(dir string, id SegmentID, baseLSN core.LSN) (*SegmentWriter, error) {
	return openSegment(storage.DefaultVFS, dir, id, baseLSN, true, true)
}

// openSegment scans existing frames and optionally truncates an incomplete
// final frame. A correctly sized frame with a bad checksum is corruption.
func openSegment(vfs storage.VFS, dir string, id SegmentID, baseLSN core.LSN, create, repairTail bool) (*SegmentWriter, error) {
	return scanSegment(vfs, dir, id, baseLSN, create, repairTail, nil)
}

func scanSegment(vfs storage.VFS, dir string, id SegmentID, baseLSN core.LSN, create, repairTail bool, visit func(*Record)) (*SegmentWriter, error) {
	path := segmentPath(dir, id)
	file, err := vfs.Open(path, os.O_RDWR, 0600)
	created := false
	if errors.Is(err, os.ErrNotExist) && create {
		if baseLSN == 0 {
			return nil, core.Newf(core.KindValidation, "WAL base LSN must be positive")
		}
		if err = vfs.MkdirAll(dir, 0700); err != nil {
			return nil, storage.MapStorageError(err)
		}
		file, err = vfs.Open(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		created = err == nil
	}
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "opening WAL segment")
	}
	keep := false
	defer func() {
		if !keep {
			_ = file.Close()
			if created {
				_ = vfs.Remove(path)
			}
		}
	}()
	var header [segmentHeaderSize]byte
	le := binary.LittleEndian
	if created {
		copy(header[:], segmentMagic)
		le.PutUint32(header[8:], 1)
		le.PutUint64(header[12:], uint64(id))
		le.PutUint64(header[20:], uint64(baseLSN))
		le.PutUint32(header[28:], crc32.Checksum(header[:28], castagnoli))
		if err = writeWAL(file, header[:], 0); err != nil {
			return nil, err
		}
		if err = file.Sync(); err != nil {
			return nil, storage.MapStorageError(err)
		}
		if err = vfs.SyncDir(dir); err != nil {
			return nil, storage.MapStorageError(err)
		}
	} else {
		if _, err = file.ReadAt(header[:], 0); err != nil {
			if errors.Is(err, io.EOF) {
				return nil, core.Wrap(core.KindCorrupt, err, "truncated WAL segment header")
			}
			return nil, core.Wrap(core.KindIO, err, "reading WAL header")
		}
		stored := core.LSN(le.Uint64(header[20:]))
		if string(header[:8]) != segmentMagic || le.Uint32(header[8:]) != 1 || le.Uint64(header[12:]) != uint64(id) || stored == 0 || (baseLSN != 0 && baseLSN != stored) || le.Uint32(header[28:]) != crc32.Checksum(header[:28], castagnoli) {
			return nil, core.Newf(core.KindCorrupt, "invalid WAL segment %d header", id)
		}
		baseLSN = stored
	}
	fi, err := file.Stat()
	if err != nil {
		return nil, storage.MapStorageError(err)
	}
	w := &SegmentWriter{ID: id, file: file, baseLSN: baseLSN, nextLSN: baseLSN, size: segmentHeaderSize}
	for w.size < fi.Size() {
		record, n, err := readSegmentFrame(file, w.size, fi.Size())
		if err != nil && repairTail && repairCorruptTail.Load() && core.IsKind(err, core.KindCorrupt) {
			// A torn or partially overwritten tail frame on the active segment
			// is discarded so recovery can continue from the last valid LSN.
			w.truncatedTail = fi.Size() - w.size
			if terr := file.Truncate(w.size); terr != nil {
				return nil, storage.MapStorageError(terr)
			}
			if terr := file.Sync(); terr != nil {
				return nil, storage.MapStorageError(terr)
			}
			break
		}
		if err != nil {
			return nil, err
		}
		if record == nil {
			if !repairTail {
				return nil, core.Newf(core.KindCorrupt, "incomplete frame in sealed WAL segment %d", id)
			}
			w.truncatedTail = fi.Size() - w.size
			if err = file.Truncate(w.size); err != nil {
				return nil, storage.MapStorageError(err)
			}
			if err = file.Sync(); err != nil {
				return nil, storage.MapStorageError(err)
			}
			break
		}
		if record.LSN != w.nextLSN || record.LSN == math.MaxUint64 {
			return nil, core.Newf(core.KindCorrupt, "nonconsecutive WAL LSN %d", record.LSN)
		}
		if visit != nil {
			visit(record)
		}
		w.nextLSN++
		w.size += n
	}
	keep = true
	return w, nil
}

func readSegmentFrame(file storage.File, off, end int64) (*Record, int64, error) {
	remaining := end - off
	if remaining < 4 {
		return nil, 0, nil
	}
	var prefix [4]byte
	if _, err := file.ReadAt(prefix[:], off); err != nil {
		return nil, 0, core.Wrap(core.KindIO, err, "reading WAL frame length")
	}
	n := binary.LittleEndian.Uint32(prefix[:])
	if n < recordCommonHeaderSize || n > MaxFramePayload {
		return nil, 0, core.Newf(core.KindCorrupt, "invalid WAL frame length %d", n)
	}
	total := int64(n) + FrameHeaderSize
	if total > remaining {
		return nil, 0, nil
	}
	frame := make([]byte, int(total))
	if _, err := file.ReadAt(frame, off); err != nil {
		return nil, 0, core.Wrap(core.KindIO, err, "reading WAL frame")
	}
	r, err := DecodeFrame(frame)
	return r, total, err
}

func writeWAL(file storage.File, b []byte, offset int64) error {
	n, err := file.WriteAt(b, offset)
	if err == nil && n != len(b) {
		err = io.ErrShortWrite
	}
	return storage.MapStorageError(err)
}

func (w *SegmentWriter) info() SegmentInfo {
	return SegmentInfo{w.ID, w.baseLSN, w.nextLSN - 1, w.size}
}

// Append assigns an LSN after a successful write. The caller serializes writes.
func (w *SegmentWriter) Append(r *Record) (core.LSN, error) {
	if w.file == nil {
		return 0, os.ErrClosed
	}
	if w.failed != nil {
		return 0, w.failed
	}
	if r == nil || w.nextLSN == math.MaxUint64 {
		return 0, core.Newf(core.KindValidation, "invalid WAL record or exhausted LSN")
	}
	record := *r
	record.LSN = w.nextLSN
	frame := record.EncodeFrame()
	if frame == nil {
		return 0, core.Newf(core.KindValidation, "invalid WAL record")
	}
	if err := writeWAL(w.file, frame, w.size); err != nil {
		// Restore the append boundary before accepting another record.
		if truncErr := w.file.Truncate(w.size); truncErr != nil {
			w.failed = errors.Join(err, storage.MapStorageError(truncErr))
			return 0, w.failed
		}
		return 0, err
	}
	w.size += int64(len(frame))
	w.nextLSN++
	r.LSN = record.LSN
	return record.LSN, nil
}

func (w *SegmentWriter) Sync() error {
	if w.file == nil {
		return os.ErrClosed
	}
	if w.failed != nil {
		return w.failed
	}
	return storage.MapStorageError(w.file.Sync())
}

func (w *SegmentWriter) Close() error {
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}

func ListSegments(dir string) ([]SegmentID, error) { return listSegments(storage.DefaultVFS, dir) }

func listSegments(vfs storage.VFS, dir string) ([]SegmentID, error) {
	entries, err := vfs.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "listing WAL segments")
	}
	var ids []SegmentID
	for _, e := range entries {
		if e.IsDir() || !strings.HasPrefix(e.Name(), "wal.") {
			continue
		}
		id, err := strconv.ParseUint(strings.TrimPrefix(e.Name(), "wal."), 10, 64)
		if err == nil && filepath.Base(segmentPath(dir, SegmentID(id))) == e.Name() {
			ids = append(ids, SegmentID(id))
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}
