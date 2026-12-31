package txn

import (
	"time"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
)

// LockMode is the lock mode.
type LockMode uint8

const (
	LockShared LockMode = iota
	LockExclusive
)

// LockKey identifies a lockable slot.
type LockKey struct {
	Collection uint64
	Slot       uint64
}

// LockManager manages row/slot locks with wait-for graph deadlock detection.
//
// TODO(M1):
//   - lock table (collection, slot) -> holders + waiter queue
//   - modes: shared/exclusive with upgrade rules
//   - wait-for edges (waiter -> holder); cycle detection on each wait -> abort
//     victim with core.KindDeadlock; timeout -> core.KindLockTimeout
//   - release all on commit/abort; lock lifetime tied to the transaction
//   - shard the lock table by hash(slot) to avoid a global lock on the hot path
//   - MVCC reads generally do not lock; only write-write conflicts use locks
type LockManager struct{}

// Acquire acquires a lock for txn, blocking up to timeout with deadlock detection.
func (l *LockManager) Acquire(txn core.TxnID, key LockKey, mode LockMode, timeout time.Duration) error {
	panic("TODO(M1): lock acquisition")
}

// ReleaseAll releases every lock held by txn.
func (l *LockManager) ReleaseAll(txn core.TxnID) { panic("TODO(M1): release locks") }
