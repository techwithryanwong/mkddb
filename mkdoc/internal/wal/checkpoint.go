package wal

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// Checkpoint identifies a persisted checkpoint position.
type Checkpoint struct {
	LSN core.LSN
}

// Checkpointable is implemented by storage: flush all state up to lsn to stable
// storage and report the last persisted checkpoint.
type Checkpointable interface {
	FlushUpTo(lsn core.LSN) error
	LastCheckpoint() Checkpoint
}

// Coordinator runs checkpoint cycles.
// TODO(M1):
//   - trigger periodically (time / WAL size / dirty pages threshold)
//   - capture a consistent LSN; flush dirty pages up to it; persist the manifest
//     (tmp + fsync + rename + dir fsync); only then allow old WAL segments to be
//     deleted
//   - crash between flush and manifest write is safe (replay from previous checkpoint)
//   - metrics: checkpoint duration, WAL bytes, dirty page count
type Coordinator struct{}

// RunOnce executes one checkpoint cycle against storage targeting target LSN.
func (c *Coordinator) RunOnce(storage Checkpointable, target core.LSN) (Checkpoint, error) {
	panic("TODO(M1): checkpoint cycle")
}
