package wal

import (
	"os"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
)

// SegmentID identifies a WAL segment file (`wal.<id>`).
type SegmentID uint64

// SegmentWriter appends records to one segment.
// TODO(M1):
//   - segment header: magic, format version, segment id, base LSN
//   - append with a single Write; preallocate to avoid fragmentation
//   - rotation at core.Config.WALSegmentBytes, maintain `wal.index`
//   - node-level WAL at <data_dir>/wal (D27); records carry CollectionID; one
//     stream per node, one data dir/WAL per shard node
//   - fsync coordination with group commit
//   - safe deletion only after the checkpoint LSN has passed all records in the segment
type SegmentWriter struct {
	ID      SegmentID
	file    *os.File
	baseLSN core.LSN
	nextLSN core.LSN
}

// OpenSegment opens or creates a WAL segment file in dir.
func OpenSegment(dir string, id SegmentID, baseLSN core.LSN) (*SegmentWriter, error) {
	panic("TODO(M1): open/create WAL segment")
}

// Append appends a record frame and returns its assigned LSN.
func (w *SegmentWriter) Append(r *Record) (core.LSN, error) {
	panic("TODO(M1): append frame, assign LSN")
}

// Sync fsyncs the segment.
func (w *SegmentWriter) Sync() error { panic("TODO(M1): fsync segment") }

// Close closes the segment file.
func (w *SegmentWriter) Close() error { panic("TODO(M1): close segment") }
