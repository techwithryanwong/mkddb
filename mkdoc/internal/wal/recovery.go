package wal

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// RecoveryReport summarizes a recovery pass.
type RecoveryReport struct {
	ReplayedRecords    uint64
	ReplayedTxns       uint64
	TruncatedTailBytes int64
	FirstLSN           core.LSN
	LastLSN            core.LSN
}

// Recover scans WAL segments from sinceLSN, decodes frames until the first
// torn/corrupt tail, stops there (truncating the tail), reconstructs committed
// transactions + undo info, and hands replay actions to the target.
//
// TODO(M1):
//   - distinguish torn tail (truncate silently) from mid-log corruption (return
//     KindCorrupt, never silently skip)
//   - two-pass or buffered per-tx handling for atomicity (apply only on commit marker)
//   - parallel replay across WAL streams, preserving per-stream order
//   - property test: for every prefix of a WAL write sequence, recovery yields the
//     same committed state as applying the committed prefix directly
func Recover(walDir string, sinceLSN core.LSN) (RecoveryReport, error) {
	panic("TODO(M1): WAL recovery")
}
