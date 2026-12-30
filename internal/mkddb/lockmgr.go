package mkddb

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	// ErrDeadlock is returned when the row-lock wait-for graph contains a cycle.
	ErrDeadlock = errors.New("deadlock found when trying to get row lock")
	// ErrLockWaitTimeout is returned when a row lock was not granted in time.
	ErrLockWaitTimeout = errors.New("lock wait timeout exceeded")
)

// rowLockWaitTimeout bounds how long a statement retries a contended row lock.
// It is a variable so tests can shorten it.
var rowLockWaitTimeout = 30 * time.Second

// rowLockKey identifies either an exact row lock or a gap (key range) lock.
// Row locks use index "PRIMARY", lo == hi == slot and gap=false. Gap locks
// carry the index name and inclusive encoded key bounds [lo, hi].
type rowLockKey struct {
	table string
	index string
	lo    uint64
	hi    uint64
	gap   bool
}

func makeRowLockKey(table string, slot uint64) rowLockKey {
	return rowLockKey{table: strings.ToLower(table), index: "PRIMARY", lo: slot, hi: slot}
}

func makeGapLockKey(table, index string, lo, hi uint64) rowLockKey {
	if index == "" {
		index = "PRIMARY"
	}
	if hi < lo {
		lo, hi = hi, lo
	}
	return rowLockKey{table: strings.ToLower(table), index: strings.ToLower(index), lo: lo, hi: hi, gap: true}
}

func (k rowLockKey) overlaps(other rowLockKey) bool {
	if k.table != other.table || k.index != other.index {
		return false
	}
	return k.lo <= other.hi && other.lo <= k.hi
}

// rowLockConflict is returned while holding DB.mu when a statement wants to
// write a row locked by another transaction. execStmt releases DB.mu, waits on
// the lock manager, and retries the statement.
const (
	gapModeS byte = 'S'
	gapModeX byte = 'X'
	gapModeI byte = 'I'
)

type rowLockConflict struct {
	key     rowLockKey
	blocker uint64
	shared  bool
	gapMode byte
}

func (e *rowLockConflict) Error() string {
	if e.key.gap {
		return fmt.Sprintf("gap lock conflict on %s[%d..%d] (held by %d)", e.key.table, e.key.lo, e.key.hi, e.blocker)
	}
	return fmt.Sprintf("row lock conflict on %s slot %d (held by %d)", e.key.table, e.key.lo, e.blocker)
}

// lockWaiter is one FIFO entry in a per-key wait queue. Ownership is handed
// directly to compatible waiters on release; done is closed when the waiter
// has been granted the lock it asked for.
type lockWaiter struct {
	owner   uint64
	key     rowLockKey
	shared  bool
	gapMode byte
	seq     uint64
	done    chan struct{}
	granted bool
}

// lockManager implements exclusive and shared row locks plus range-scoped gap
// locks with FIFO per-key wait queues and wait-for graph deadlock detection.
// Locks are held by a session/tx owner across statements and released on
// COMMIT/ROLLBACK. Waiting happens outside DB.mu so the lock holder can keep
// making progress.
type lockManager struct {
	mu        sync.Mutex
	held      map[rowLockKey]uint64              // exclusive row lock owner
	shared    map[rowLockKey]map[uint64]struct{} // shared row lock owners
	gapHeld   map[rowLockKey]map[uint64]byte     // S/X/I gap locks by key range
	byOwner   map[uint64]map[rowLockKey]struct{}
	waits     map[uint64]uint64 // wait-for edges: owner -> blocker owner
	waiters   map[rowLockKey][]*lockWaiter
	waiterSeq uint64
}

func newLockManager() *lockManager {
	return &lockManager{
		held:    map[rowLockKey]uint64{},
		shared:  map[rowLockKey]map[uint64]struct{}{},
		gapHeld: map[rowLockKey]map[uint64]byte{},
		byOwner: map[uint64]map[rowLockKey]struct{}{},
		waits:   map[uint64]uint64{},
		waiters: map[rowLockKey][]*lockWaiter{},
	}
}

func gapModeRank(m byte) int {
	switch m {
	case gapModeX:
		return 3
	case gapModeS:
		return 2
	default:
		return 1
	}
}

// gapModesConflict reports whether two gap lock modes are mutually exclusive.
func gapModesConflict(a, b byte) bool {
	if a == gapModeI && b == gapModeI {
		return false
	}
	if a == gapModeS && b == gapModeS {
		return false
	}
	return true
}

func (lm *lockManager) addOwnedLocked(owner uint64, k rowLockKey) {
	if lm.byOwner[owner] == nil {
		lm.byOwner[owner] = map[rowLockKey]struct{}{}
	}
	lm.byOwner[owner][k] = struct{}{}
}

func (lm *lockManager) removeOwnedLocked(owner uint64, k rowLockKey) bool {
	freed := false
	if lm.held[k] == owner {
		delete(lm.held, k)
		freed = true
	}
	if sm := lm.shared[k]; sm != nil {
		if _, ok := sm[owner]; ok {
			delete(sm, owner)
			if len(sm) == 0 {
				delete(lm.shared, k)
			}
			freed = true
		}
	}
	if gm := lm.gapHeld[k]; gm != nil {
		if _, ok := gm[owner]; ok {
			delete(gm, owner)
			if len(gm) == 0 {
				delete(lm.gapHeld, k)
			}
			freed = true
		}
	}
	if m := lm.byOwner[owner]; m != nil {
		delete(m, k)
		if len(m) == 0 {
			delete(lm.byOwner, owner)
		}
	}
	return freed
}

// gapConflictLocked returns another owner whose held range lock conflicts with
// the requested key range and mode. Only keys on the same table and index whose
// ranges overlap are considered.
func (lm *lockManager) gapConflictLocked(owner uint64, k rowLockKey, mode byte) (uint64, bool) {
	for gk, holders := range lm.gapHeld {
		if !gk.overlaps(k) {
			continue
		}
		for other, m := range holders {
			if other == owner {
				continue
			}
			if gapModesConflict(mode, m) {
				return other, false
			}
		}
	}
	return 0, true
}

func (lm *lockManager) tryAcquireGap(owner uint64, k rowLockKey, mode byte) (uint64, bool) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	if b, ok := lm.gapConflictLocked(owner, k, mode); !ok {
		return b, false
	}
	if mode == gapModeI {
		// Insert-intention conflicts are checked against existing gap locks but
		// do not block other inserts or future range acquisition.
		return 0, true
	}
	if lm.gapHeld[k] == nil {
		lm.gapHeld[k] = map[uint64]byte{}
	}
	prev := lm.gapHeld[k][owner]
	if prev == 0 || gapModeRank(mode) > gapModeRank(prev) {
		lm.gapHeld[k][owner] = mode
	}
	lm.addOwnedLocked(owner, k)
	return 0, true
}

func (lm *lockManager) checkGapConflict(owner uint64, k rowLockKey, mode byte) (uint64, bool) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	return lm.gapConflictLocked(owner, k, mode)
}

// tryAcquire grants all keys atomically to owner, or returns the first blocker
// without granting any. Keys already held by owner are accepted.
func (lm *lockManager) tryAcquire(owner uint64, keys []rowLockKey) (blocker uint64, conflict rowLockKey, ok bool) {
	return lm.tryAcquireMode(owner, keys, false)
}

// lockConflictForLocked returns another owner blocking the requested mode.
func (lm *lockManager) lockConflictForLocked(owner uint64, k rowLockKey, shared bool) (uint64, bool) {
	if h, exists := lm.held[k]; exists && h != owner {
		return h, false
	}
	if !shared {
		if sm := lm.shared[k]; len(sm) > 0 {
			for other := range sm {
				if other != owner {
					return other, false
				}
			}
		}
	}
	return 0, true
}

func (lm *lockManager) tryAcquireMode(owner uint64, keys []rowLockKey, shared bool) (blocker uint64, conflict rowLockKey, ok bool) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	for _, k := range keys {
		if b, avail := lm.lockConflictForLocked(owner, k, shared); !avail {
			return b, k, false
		}
	}
	for _, k := range keys {
		if shared {
			if h, exists := lm.held[k]; exists && h == owner {
				continue
			}
			if lm.shared[k] == nil {
				lm.shared[k] = map[uint64]struct{}{}
			}
			lm.shared[k][owner] = struct{}{}
		} else {
			if lm.shared[k] != nil {
				delete(lm.shared[k], owner)
				if len(lm.shared[k]) == 0 {
					delete(lm.shared, k)
				}
			}
			if h, exists := lm.held[k]; exists && h == owner {
				continue
			}
			lm.held[k] = owner
		}
		lm.addOwnedLocked(owner, k)
	}
	return 0, rowLockKey{}, true
}

// checkConflicts reports whether any key is held by another owner without
// registering locks (used by autocommit statements, which are atomic under
// DB.mu and release visibility immediately on statement completion).
func (lm *lockManager) checkConflicts(owner uint64, keys []rowLockKey) (uint64, rowLockKey, bool) {
	return lm.checkConflictsMode(owner, keys, false)
}

func (lm *lockManager) checkConflictsMode(owner uint64, keys []rowLockKey, shared bool) (uint64, rowLockKey, bool) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	for _, k := range keys {
		if b, avail := lm.lockConflictForLocked(owner, k, shared); !avail {
			return b, k, false
		}
	}
	return 0, rowLockKey{}, true
}

func (lm *lockManager) wouldCycleLocked(owner, blocker uint64) bool {
	cur := blocker
	for i := 0; i < len(lm.waits)+2 && cur != 0; i++ {
		if cur == owner {
			return true
		}
		next, ok := lm.waits[cur]
		if !ok {
			return false
		}
		cur = next
	}
	return false
}

func (lm *lockManager) waiterCompatibleLocked(w *lockWaiter) bool {
	if w.gapMode != 0 {
		_, ok := lm.gapConflictLocked(w.owner, w.key, w.gapMode)
		return ok
	}
	_, ok := lm.lockConflictForLocked(w.owner, w.key, w.shared)
	return ok
}

// earlierConflictingWaiterLocked reports whether a previous waiter on an
// overlapping range key has not yet been granted; range locks spanning
// different key bounds must still respect FIFO order.
func (lm *lockManager) earlierConflictingWaiterLocked(w *lockWaiter) bool {
	if w.gapMode == 0 {
		return false
	}
	for k, q := range lm.waiters {
		if k == w.key {
			continue
		}
		for _, other := range q {
			if other.seq >= w.seq {
				break
			}
			if other.gapMode != 0 && other.key.overlaps(w.key) {
				return true
			}
		}
	}
	return false
}

func (lm *lockManager) installWaiterLocked(w *lockWaiter) {
	if w.gapMode != 0 {
		if w.gapMode == gapModeI {
			return
		}
		if lm.gapHeld[w.key] == nil {
			lm.gapHeld[w.key] = map[uint64]byte{}
		}
		prev := lm.gapHeld[w.key][w.owner]
		if prev == 0 || gapModeRank(w.gapMode) > gapModeRank(prev) {
			lm.gapHeld[w.key][w.owner] = w.gapMode
		}
		lm.addOwnedLocked(w.owner, w.key)
		return
	}
	if w.shared {
		if lm.shared[w.key] == nil {
			lm.shared[w.key] = map[uint64]struct{}{}
		}
		lm.shared[w.key][w.owner] = struct{}{}
	} else {
		if sm := lm.shared[w.key]; sm != nil {
			delete(sm, w.owner)
			if len(sm) == 0 {
				delete(lm.shared, w.key)
			}
		}
		lm.held[w.key] = w.owner
	}
	lm.addOwnedLocked(w.owner, w.key)
}

// grantWaitersLocked hands ownership directly to compatible head waiters in
// FIFO arrival order. An exclusive or X-range grant stops its queue; shared
// waiters may be granted consecutively while compatible.
func (lm *lockManager) grantWaitersLocked() {
	if len(lm.waiters) == 0 {
		return
	}
	keys := make([]rowLockKey, 0, len(lm.waiters))
	for k := range lm.waiters {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		qi, qj := lm.waiters[keys[i]], lm.waiters[keys[j]]
		if len(qi) == 0 || len(qj) == 0 {
			return len(qj) != 0
		}
		return qi[0].seq < qj[0].seq
	})
	for progress := true; progress; {
		progress = false
		for _, k := range keys {
			q := lm.waiters[k]
			for len(q) > 0 {
				w := q[0]
				if !lm.waiterCompatibleLocked(w) || lm.earlierConflictingWaiterLocked(w) {
					break
				}
				q = q[1:]
				if len(q) == 0 {
					delete(lm.waiters, k)
				} else {
					lm.waiters[k] = q
				}
				lm.installWaiterLocked(w)
				w.granted = true
				delete(lm.waits, w.owner)
				close(w.done)
				progress = true
				if w.gapMode != 0 || !w.shared {
					break
				}
			}
		}
	}
}

func (lm *lockManager) cancelWaiterLocked(w *lockWaiter) bool {
	if w.granted {
		return true
	}
	q := lm.waiters[w.key]
	for i, x := range q {
		if x == w {
			q = append(q[:i], q[i+1:]...)
			break
		}
	}
	if len(q) == 0 {
		delete(lm.waiters, w.key)
	} else {
		lm.waiters[w.key] = q
	}
	if lm.waits[w.owner] != 0 {
		delete(lm.waits, w.owner)
	}
	lm.grantWaitersLocked()
	return false
}

// wait blocks until the lock on key is granted, a deadlock cycle is detected,
// or timeout elapses. The caller retries statement execution after wait returns
// nil. Ownership is handed directly from the releasing holder to the compatible
// FIFO head waiter.
func (lm *lockManager) wait(owner uint64, key rowLockKey, shared bool, gapMode byte, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = rowLockWaitTimeout
	}
	if gapMode != 0 {
		key.gap = true
		if key.index == "" {
			key.index = "PRIMARY"
		}
	} else {
		key.gap = false
		if key.index == "" {
			key.index = "PRIMARY"
		}
		key.hi = key.lo
	}
	deadline := time.Now().Add(timeout)
	lm.mu.Lock()
	var blocker uint64
	var avail bool
	if gapMode != 0 {
		blocker, avail = lm.gapConflictLocked(owner, key, gapMode)
	} else {
		blocker, avail = lm.lockConflictForLocked(owner, key, shared)
	}
	if avail && len(lm.waiters[key]) == 0 {
		delete(lm.waits, owner)
		lm.mu.Unlock()
		return nil
	}
	if !avail && lm.wouldCycleLocked(owner, blocker) {
		delete(lm.waits, owner)
		lm.mu.Unlock()
		return ErrDeadlock
	}
	if !avail {
		lm.waits[owner] = blocker
	}
	lm.waiterSeq++
	w := &lockWaiter{
		owner:   owner,
		key:     key,
		shared:  shared,
		gapMode: gapMode,
		seq:     lm.waiterSeq,
		done:    make(chan struct{}),
	}
	lm.waiters[key] = append(lm.waiters[key], w)
	// A queued head waiter may already be compatible (e.g. only shared holders
	// remain); grant immediately.
	lm.grantWaitersLocked()
	lm.mu.Unlock()

	remaining := time.Until(deadline)
	if remaining <= 0 {
		lm.mu.Lock()
		granted := lm.cancelWaiterLocked(w)
		lm.mu.Unlock()
		if granted {
			return nil
		}
		return ErrLockWaitTimeout
	}
	timer := time.NewTimer(remaining)
	select {
	case <-w.done:
		timer.Stop()
		return nil
	case <-timer.C:
		lm.mu.Lock()
		granted := lm.cancelWaiterLocked(w)
		lm.mu.Unlock()
		if granted {
			return nil
		}
		return ErrLockWaitTimeout
	}
}

// release frees the given keys for owner and hands ownership to compatible
// FIFO waiters.
func (lm *lockManager) release(owner uint64, keys []rowLockKey) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	released := false
	for _, k := range keys {
		if lm.removeOwnedLocked(owner, k) {
			released = true
		}
	}
	if released {
		lm.grantWaitersLocked()
	}
}

// releaseAll frees every lock held by owner and hands ownership to compatible
// FIFO waiters.
func (lm *lockManager) releaseAll(owner uint64) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	released := false
	if m := lm.byOwner[owner]; m != nil {
		for k := range m {
			if lm.held[k] == owner {
				delete(lm.held, k)
			}
			if sm := lm.shared[k]; sm != nil {
				delete(sm, owner)
				if len(sm) == 0 {
					delete(lm.shared, k)
				}
			}
			if gm := lm.gapHeld[k]; gm != nil {
				delete(gm, owner)
				if len(gm) == 0 {
					delete(lm.gapHeld, k)
				}
			}
		}
		delete(lm.byOwner, owner)
		delete(lm.waits, owner)
		released = true
	}
	if released {
		lm.grantWaitersLocked()
	}
}

// HeldCount returns the number of currently granted row locks (diagnostics).
func (lm *lockManager) HeldCount() int {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	return len(lm.held)
}

func (db *DB) lockOwner() uint64 { return db.ownerID }

type tableSlots struct {
	table string
	slots []uint64
}

// sortLockKeys orders row lock keys by table, index, range start/end and gap
// flag, removing duplicates. Statements always acquire their per-row locks in
// this deterministic order so concurrent writers waiting on overlapping slots
// queue in slot order.
func sortLockKeys(keys []rowLockKey) []rowLockKey {
	if len(keys) < 2 {
		return keys
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.table != b.table {
			return a.table < b.table
		}
		if a.index != b.index {
			return a.index < b.index
		}
		if a.lo != b.lo {
			return a.lo < b.lo
		}
		if a.hi != b.hi {
			return a.hi < b.hi
		}
		return !a.gap && b.gap
	})
	out := keys[:1]
	for _, k := range keys[1:] {
		if k != out[len(out)-1] {
			out = append(out, k)
		}
	}
	return out
}

// acquireRowLocks acquires per-slot row locks in sorted slot order. Inside an
// explicit transaction the locks stay held until COMMIT/ROLLBACK; in autocommit
// mode the statement executor releases them when the statement finishes.
func (db *DB) acquireRowLocks(table string, slots []uint64) error {
	return db.acquireRowLocksMulti([]tableSlots{{table: table, slots: slots}})
}

// acquireRowLocksMulti atomically acquires row locks across one or more tables
// in deterministic table/slot order. Either every key is granted or the first
// conflict is returned with no new locks retained.
func (db *DB) acquireRowLocksMulti(specs []tableSlots) error {
	return db.acquireRowLocksMultiMode(specs, false)
}

func (db *DB) acquireRowLocksMultiMode(specs []tableSlots, shared bool) error {
	if db.locks == nil {
		return nil
	}
	total := 0
	for _, sp := range specs {
		total += len(sp.slots)
	}
	if total == 0 {
		return nil
	}
	keys := make([]rowLockKey, 0, total)
	for _, sp := range specs {
		for _, s := range sp.slots {
			keys = append(keys, makeRowLockKey(sp.table, s))
		}
	}
	keys = sortLockKeys(keys)
	owner := db.lockOwner()
	if shared {
		if blocker, key, ok := db.locks.tryAcquireMode(owner, keys, true); !ok {
			return &rowLockConflict{key: key, blocker: blocker, shared: true}
		}
		if !db.txActive {
			db.autocommitLocks = true
		}
		return nil
	}
	if blocker, key, ok := db.locks.tryAcquire(owner, keys); !ok {
		return &rowLockConflict{key: key, blocker: blocker}
	}
	if !db.txActive {
		db.autocommitLocks = true
	}
	return nil
}

// acquireGapLock acquires a full-range gap lock on table (compatibility helper
// for callers that do not know the concrete key range).
func (db *DB) acquireGapLock(table string, mode byte) error {
	return db.acquireGapLockRangeOnIndex(table, "PRIMARY", 0, ^uint64(0), mode)
}

// acquireGapLockRangeOnIndex acquires a gap lock over the primary-key slot
// range [lo, hi] (inclusive) for an explicit transaction, or checks conflicts
// against active transaction gap locks in autocommit mode.
func (db *DB) acquireGapLockRangeOnIndex(table, index string, lo, hi uint64, mode byte) error {
	if db.locks == nil {
		return nil
	}
	key := makeGapLockKey(table, index, lo, hi)
	owner := db.lockOwner()
	var blocker uint64
	var ok bool
	if db.txActive {
		blocker, ok = db.locks.tryAcquireGap(owner, key, mode)
	} else {
		blocker, ok = db.locks.checkGapConflict(owner, key, mode)
	}
	if !ok {
		return &rowLockConflict{key: key, blocker: blocker, gapMode: mode}
	}
	return nil
}

func (db *DB) releaseRowLocks() {
	db.autocommitLocks = false
	if db.locks != nil {
		db.locks.releaseAll(db.lockOwner())
	}
}

// releaseAutocommitRowLocks releases statement-scoped row/gap locks acquired
// outside an explicit transaction. It is a no-op for normal reads/queries that
// never acquired row locks.
func (db *DB) releaseAutocommitRowLocks() {
	if db == nil || db.txActive || !db.autocommitLocks {
		return
	}
	db.releaseRowLocks()
}

// waitForRowLock runs outside DB.mu after a rowLockConflict aborted the
// statement. On deadlock it rolls back the victim transaction.
func (db *DB) waitForRowLock(conflict *rowLockConflict) error {
	start := time.Now()
	err := db.locks.wait(db.lockOwner(), conflict.key, conflict.shared, conflict.gapMode, rowLockWaitTimeout)
	if err == nil && !db.txActive {
		// The FIFO handoff may have installed ownership for this owner before
		// the statement retry; ensure cleanup always releases it.
		db.autocommitLocks = true
	}
	db.notePerfLockWait(conflict.key.table, time.Since(start), err)
	if errors.Is(err, ErrDeadlock) {
		db.catMu.Lock()
		db.mu.Lock()
		if db.txActive {
			db.catWriteHeld = true
			_ = db.rollbackTransactionLocked()
			db.catWriteHeld = false
		}
		db.mu.Unlock()
		db.catMu.Unlock()
	}
	return err
}

type lockMgrSnapshotRow struct {
	Table    string
	Index    string
	Slot     uint64
	Lo       uint64
	Hi       uint64
	Gap      bool
	Mode     string
	Owner    uint64
	Shared   bool
	LockType string
}

// snapshotLockRows returns a stable snapshot of currently held row/gap locks
// and wait edges for performance_schema.data_locks / data_lock_waits.
func (lm *lockManager) snapshotLockRows() ([]lockMgrSnapshotRow, [][2]uint64) {
	if lm == nil {
		return nil, nil
	}
	lm.mu.Lock()
	defer lm.mu.Unlock()
	var out []lockMgrSnapshotRow
	for k, owner := range lm.held {
		out = append(out, lockMgrSnapshotRow{Table: k.table, Index: k.index, Slot: k.lo, Lo: k.lo, Hi: k.hi, Mode: "X,REC_NOT_GAP", Owner: owner, LockType: "RECORD"})
	}
	for k, owners := range lm.shared {
		for owner := range owners {
			out = append(out, lockMgrSnapshotRow{Table: k.table, Index: k.index, Slot: k.lo, Lo: k.lo, Hi: k.hi, Mode: "S,REC_NOT_GAP", Owner: owner, Shared: true, LockType: "RECORD"})
		}
	}
	for k, owners := range lm.gapHeld {
		for owner, mode := range owners {
			m := "X"
			if mode == gapModeS {
				m = "S"
			} else if mode == gapModeI {
				m = "I"
			}
			out = append(out, lockMgrSnapshotRow{Table: k.table, Index: k.index, Slot: k.lo, Lo: k.lo, Hi: k.hi, Gap: true, Mode: m + ",GAP", Owner: owner, LockType: "RECORD"})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Table != out[j].Table {
			return out[i].Table < out[j].Table
		}
		if out[i].Slot != out[j].Slot {
			return out[i].Slot < out[j].Slot
		}
		if out[i].Index != out[j].Index {
			return out[i].Index < out[j].Index
		}
		return out[i].Owner < out[j].Owner
	})
	waiters := make([]uint64, 0, len(lm.waits))
	for w := range lm.waits {
		waiters = append(waiters, w)
	}
	sort.Slice(waiters, func(i, j int) bool { return waiters[i] < waiters[j] })
	waits := make([][2]uint64, 0, len(waiters))
	for _, w := range waiters {
		waits = append(waits, [2]uint64{w, lm.waits[w]})
	}
	return out, waits
}
