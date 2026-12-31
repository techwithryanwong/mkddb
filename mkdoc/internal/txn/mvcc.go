package txn

import (
	"sync"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
)

// CommitTS is a commit timestamp assigned by the commit sequencer (monotonic).
type CommitTS uint64

// Snapshot is a read view: everything committed at or before ReadTS is visible.
type Snapshot struct {
	ReadTS CommitTS
	// TxnID, when set, identifies the owning transaction (for SSI validation).
	TxnID  core.TxnID
	HasTxn bool
}

// Version is one version of a slot.
type Version struct {
	CommitTS CommitTS
	TxnID    core.TxnID
	Slot     uint64
	// PreImage is the previous bytes for rollback / older-snapshot reads.
	// Nil when compacted or absent.
	PreImage []byte
	Deleted  bool
}

// SnapshotRegistry tracks active reader snapshots and drives safe GC.
// TODO(M1): register snapshot -> unregister on release; track oldest active
// ReadTS; SafeGCTs() returns the oldest active snapshot (or latest commit when none).
type SnapshotRegistry struct {
	mu     sync.RWMutex
	active map[uint64]Snapshot // guard id -> snapshot
	nextID uint64
}

// NewSnapshotRegistry creates an empty registry.
func NewSnapshotRegistry() *SnapshotRegistry {
	return &SnapshotRegistry{active: make(map[uint64]Snapshot)}
}

// RegisterCurrent registers a snapshot at readTS and returns a release func.
func (r *SnapshotRegistry) RegisterCurrent(readTS CommitTS) (Snapshot, func()) {
	panic("TODO(M1): snapshot registration")
}

// SafeGCTs returns the oldest active snapshot timestamp.
func (r *SnapshotRegistry) SafeGCTs() CommitTS { panic("TODO(M1): oldest active snapshot") }

// Visible reports whether a version committed at commitTS is visible to snapshot.
// TODO(M1): implement commitTS <= snapshot.ReadTS (and not aborted).
func Visible(commitTS CommitTS, snapshot Snapshot) bool {
	panic("TODO(M1): MVCC visibility")
}
