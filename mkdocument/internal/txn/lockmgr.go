package txn

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// LockMode is the lock mode.
type LockMode uint8

const (
	LockShared LockMode = iota
	LockExclusive
)

// LockKey identifies a lockable document.
type LockKey struct {
	Collection uint64
	DocID      uint64
}

const lockShardCount = 64

type lockEntry struct {
	holders map[core.TxnID]LockMode
	waiters []*lockWaiter
}

type lockWaiter struct {
	txn      core.TxnID
	key      LockKey
	mode     LockMode
	prevMode LockMode
	hadPrev  bool
	ready    chan struct{}
	granted  bool
	edges    []core.TxnID
}

type lockShard struct {
	mu    sync.Mutex
	locks map[LockKey]*lockEntry
}

// LockManagerStats reports lock manager metrics.
type LockManagerStats struct {
	Acquired  uint64
	Waits     uint64
	Deadlocks uint64
	Timeouts  uint64
	Released  uint64
}

// LockManager manages document locks with wait-for graph deadlock detection.
//
// The lock table is sharded by hash(collection, docID) to avoid a global lock
// on the hot path. A small wait-for graph guarded by waitMu is only touched
// when a transaction actually blocks. Lock lifetime is tied to the transaction
// via ReleaseAll.
type LockManager struct {
	shards [lockShardCount]lockShard

	waitMu  sync.Mutex
	waiting map[core.TxnID]map[core.TxnID]int // waiter -> blocker edge counts

	ownedMu sync.Mutex
	owned   map[core.TxnID]map[LockKey]struct{}

	acquired  atomic.Uint64
	waits     atomic.Uint64
	deadlocks atomic.Uint64
	timeouts  atomic.Uint64
	released  atomic.Uint64
}

// NewLockManager creates an empty lock manager.
func NewLockManager() *LockManager { return &LockManager{} }

func (l *LockManager) shardFor(key LockKey) *lockShard {
	h := key.Collection*0x9e3779b97f4a7c15 ^ key.DocID*0xbf58476d1ce4e5b9
	h ^= h >> 30
	return &l.shards[h&(lockShardCount-1)]
}

func (l *LockManager) ensureShardLocked(s *lockShard) {
	if s.locks == nil {
		s.locks = make(map[LockKey]*lockEntry)
	}
}

func (l *LockManager) ensureOwnedLocked() {
	if l.owned == nil {
		l.owned = make(map[core.TxnID]map[LockKey]struct{})
	}
}

func (l *LockManager) markOwnedLocked(txn core.TxnID, key LockKey) {
	l.ownedMu.Lock()
	defer l.ownedMu.Unlock()
	l.ensureOwnedLocked()
	m := l.owned[txn]
	if m == nil {
		m = make(map[LockKey]struct{})
		l.owned[txn] = m
	}
	m[key] = struct{}{}
}

func (l *LockManager) setHolderLocked(txn core.TxnID, key LockKey, mode LockMode) {
	l.ownedMu.Lock()
	defer l.ownedMu.Unlock()
	l.ensureOwnedLocked()
	m := l.owned[txn]
	if m == nil {
		m = make(map[LockKey]struct{})
		l.owned[txn] = m
	}
	m[key] = struct{}{}
}

func (l *LockManager) clearOwnedKeyLocked(txn core.TxnID, key LockKey) {
	l.ownedMu.Lock()
	defer l.ownedMu.Unlock()
	if m := l.owned[txn]; m != nil {
		delete(m, key)
		if len(m) == 0 {
			delete(l.owned, txn)
		}
	}
}

func (l *LockManager) addWaitEdges(w *lockWaiter, blockers []core.TxnID) bool {
	if len(blockers) == 0 {
		return false
	}
	l.waitMu.Lock()
	defer l.waitMu.Unlock()
	if l.waiting == nil {
		l.waiting = make(map[core.TxnID]map[core.TxnID]int)
	}
	m := l.waiting[w.txn]
	if m == nil {
		m = make(map[core.TxnID]int)
		l.waiting[w.txn] = m
	}
	for _, b := range blockers {
		if b == w.txn {
			continue
		}
		if m[b] == 0 {
			w.edges = append(w.edges, b)
		}
		m[b]++
	}
	// A cycle exists if any blocker can reach w.txn using waiting->blocker edges.
	for _, b := range w.edges {
		if l.reachesLocked(b, w.txn) {
			return true
		}
	}
	return false
}

func (l *LockManager) reachesLocked(from, target core.TxnID) bool {
	if from == target {
		return true
	}
	seen := map[core.TxnID]bool{from: true}
	stack := []core.TxnID{from}
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for next, cnt := range l.waiting[n] {
			if cnt <= 0 {
				continue
			}
			if next == target {
				return true
			}
			if !seen[next] {
				seen[next] = true
				stack = append(stack, next)
			}
		}
	}
	return false
}

func (l *LockManager) removeWaitEdges(w *lockWaiter) {
	if len(w.edges) == 0 {
		return
	}
	l.waitMu.Lock()
	defer l.waitMu.Unlock()
	m := l.waiting[w.txn]
	for _, b := range w.edges {
		if m == nil {
			break
		}
		if m[b] <= 1 {
			delete(m, b)
		} else {
			m[b]--
		}
	}
	if len(m) == 0 {
		delete(l.waiting, w.txn)
	}
	w.edges = nil
}

type waiterIncompatibility uint8

const (
	compatOK waiterIncompatibility = iota
	compatBlocked
	compatNeedsUpgrade
)

func compatibility(entry *lockEntry, txn core.TxnID, mode LockMode) waiterIncompatibility {
	cur, has := entry.holders[txn]
	if mode == LockShared {
		if has && cur == LockExclusive {
			return compatOK
		}
		if has && cur == LockShared {
			return compatOK
		}
		for t, m := range entry.holders {
			if t == txn {
				continue
			}
			if m == LockExclusive {
				return compatBlocked
			}
		}
		return compatOK
	}
	// Exclusive request.
	if has && cur == LockExclusive {
		return compatOK
	}
	for t := range entry.holders {
		if t != txn {
			return compatBlocked
		}
	}
	if has && cur == LockShared {
		return compatNeedsUpgrade
	}
	return compatOK
}

func (l *LockManager) blockersLocked(entry *lockEntry, w *lockWaiter) []core.TxnID {
	seen := make(map[core.TxnID]struct{})
	var out []core.TxnID
	add := func(t core.TxnID) {
		if t == w.txn {
			return
		}
		if _, ok := seen[t]; ok {
			return
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	for t, m := range entry.holders {
		if t == w.txn {
			continue
		}
		if w.mode == LockExclusive || m == LockExclusive {
			add(t)
		}
	}
	// FIFO fairness: wait behind earlier queued waiters.
	foundSelf := false
	for _, other := range entry.waiters {
		if other == w {
			foundSelf = true
			break
		}
		add(other.txn)
	}
	_ = foundSelf
	return out
}

// wakeWaitersLocked grants compatible waiters from the FIFO head. Caller holds
// shard.mu.
func (l *LockManager) wakeWaitersLocked(shard *lockShard, key LockKey, entry *lockEntry) {
	for len(entry.waiters) > 0 {
		w := entry.waiters[0]
		comp := compatibility(entry, w.txn, w.mode)
		if comp == compatBlocked {
			break
		}
		// Shared grants allowed even if a later queued waiter is not yet
		// compatible; FIFO head order is maintained by checking only the head.
		entry.waiters = entry.waiters[1:]
		w.granted = true
		if w.mode == LockExclusive {
			entry.holders[w.txn] = LockExclusive
		} else {
			if cur, ok := entry.holders[w.txn]; !ok || cur == LockShared {
				entry.holders[w.txn] = LockShared
			}
		}
		l.setHolderLocked(w.txn, key, w.mode)
		l.removeWaitEdges(w)
		l.acquired.Add(1)
		close(w.ready)
	}
	// Refresh wait-for edges for remaining waiters: blockers may have changed
	// (released holders, cancelled waiters) and stale edges cause false cycles.
	l.refreshWaitEdgesLocked(entry)
}

func (l *LockManager) refreshWaitEdgesLocked(entry *lockEntry) {
	if len(entry.waiters) == 0 {
		return
	}
	for _, w := range entry.waiters {
		l.removeWaitEdges(w)
	}
	for _, w := range entry.waiters {
		blockers := l.blockersLocked(entry, w)
		l.addWaitEdges(w, blockers)
	}
}

func (l *LockManager) cleanupEntryLocked(shard *lockShard, key LockKey, entry *lockEntry) {
	if len(entry.holders) == 0 && len(entry.waiters) == 0 {
		delete(shard.locks, key)
	}
}

// Acquire acquires a lock for txn, blocking until granted, ctx cancellation or
// timeout. An optional timeout duration overrides ctx deadline semantics and
// returns KindLockTimeout when exceeded. Deadlocks return KindDeadlock.
func (l *LockManager) Acquire(ctx context.Context, txn core.TxnID, key LockKey, mode LockMode, timeout ...time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if mode != LockShared && mode != LockExclusive {
		return core.Newf(core.KindValidation, "invalid lock mode %d", mode)
	}
	if len(timeout) > 0 && timeout[0] > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout[0])
		defer cancel()
	}
	if err := ctx.Err(); err != nil {
		l.timeouts.Add(1)
		return lockTimeoutErr(err)
	}
	shard := l.shardFor(key)
	shard.mu.Lock()
	l.ensureShardLocked(shard)
	entry := shard.locks[key]
	if entry == nil {
		entry = &lockEntry{holders: make(map[core.TxnID]LockMode)}
		shard.locks[key] = entry
	}
	// Already holds requested or stronger lock.
	if cur, ok := entry.holders[txn]; ok {
		if cur == mode || cur == LockExclusive {
			shard.mu.Unlock()
			return nil
		}
	}
	prevMode, hadPrev := entry.holders[txn]
	comp := compatibility(entry, txn, mode)
	upgradeReady := hadPrev && prevMode == LockShared && mode == LockExclusive && comp == compatNeedsUpgrade
	if comp != compatBlocked && (len(entry.waiters) == 0 || upgradeReady) {
		if mode == LockExclusive {
			entry.holders[txn] = LockExclusive
		} else if !hadPrev || prevMode == LockShared {
			entry.holders[txn] = LockShared
		}
		l.setHolderLocked(txn, key, mode)
		shard.mu.Unlock()
		l.acquired.Add(1)
		return nil
	}
	// Enqueue waiter.
	w := &lockWaiter{txn: txn, key: key, mode: mode, ready: make(chan struct{})}
	if cur, ok := entry.holders[txn]; ok {
		w.hadPrev = true
		w.prevMode = cur
	}
	entry.waiters = append(entry.waiters, w)
	blockers := l.blockersLocked(entry, w)
	// addWaitEdges acquires waitMu while shard.mu held (consistent lock order).
	deadlock := l.addWaitEdges(w, blockers)
	if deadlock {
		// Remove the just-appended waiter.
		for i := len(entry.waiters) - 1; i >= 0; i-- {
			if entry.waiters[i] == w {
				entry.waiters = append(entry.waiters[:i], entry.waiters[i+1:]...)
				break
			}
		}
		l.removeWaitEdges(w)
		l.cleanupEntryLocked(shard, key, entry)
		shard.mu.Unlock()
		l.deadlocks.Add(1)
		return &core.Error{Kind: core.KindDeadlock, Msg: "deadlock detected", Details: map[string]string{
			"txn_id": utoa(uint64(txn)),
			"doc_id": utoa(key.DocID),
		}}
	}
	shard.mu.Unlock()
	l.waits.Add(1)

	select {
	case <-w.ready:
		return nil
	case <-ctx.Done():
		shard.mu.Lock()
		if w.granted {
			// Grant won the race with cancellation. Undo this acquisition so the
			// caller does not leak a lock it thinks it failed to acquire.
			entry := shard.locks[key]
			if entry != nil {
				if w.hadPrev {
					entry.holders[txn] = w.prevMode
				} else {
					delete(entry.holders, txn)
					l.clearOwnedKeyLocked(txn, key)
				}
				l.wakeWaitersLocked(shard, key, entry)
				l.cleanupEntryLocked(shard, key, entry)
			}
			shard.mu.Unlock()
			l.timeouts.Add(1)
			return lockTimeoutErr(ctx.Err())
		}
		// Remove waiter from queue.
		for i, other := range entry.waiters {
			if other == w {
				entry.waiters = append(entry.waiters[:i], entry.waiters[i+1:]...)
				break
			}
		}
		l.removeWaitEdges(w)
		l.wakeWaitersLocked(shard, key, entry)
		l.cleanupEntryLocked(shard, key, entry)
		shard.mu.Unlock()
		l.timeouts.Add(1)
		return lockTimeoutErr(ctx.Err())
	}
}

func lockTimeoutErr(err error) error {
	if err == context.DeadlineExceeded {
		return core.Newf(core.KindLockTimeout, "lock wait timed out")
	}
	return core.Wrap(core.KindTimeout, err, "lock wait canceled")
}

// TryAcquire acquires a lock without blocking; it returns KindLockTimeout if
// the lock is currently unavailable.
func (l *LockManager) TryAcquire(txn core.TxnID, key LockKey, mode LockMode) error {
	if mode != LockShared && mode != LockExclusive {
		return core.Newf(core.KindValidation, "invalid lock mode %d", mode)
	}
	shard := l.shardFor(key)
	shard.mu.Lock()
	l.ensureShardLocked(shard)
	entry := shard.locks[key]
	if entry == nil {
		entry = &lockEntry{holders: make(map[core.TxnID]LockMode)}
		shard.locks[key] = entry
	}
	curMode, hadPrev := entry.holders[txn]
	if hadPrev && (curMode == mode || curMode == LockExclusive) {
		shard.mu.Unlock()
		return nil
	}
	comp := compatibility(entry, txn, mode)
	upgradeReady := hadPrev && curMode == LockShared && mode == LockExclusive && comp == compatNeedsUpgrade
	if comp != compatBlocked && (len(entry.waiters) == 0 || upgradeReady) {
		if mode == LockExclusive {
			entry.holders[txn] = LockExclusive
		} else {
			entry.holders[txn] = LockShared
		}
		l.setHolderLocked(txn, key, mode)
		shard.mu.Unlock()
		l.acquired.Add(1)
		return nil
	}
	l.cleanupEntryLocked(shard, key, entry)
	shard.mu.Unlock()
	l.timeouts.Add(1)
	return core.Newf(core.KindLockTimeout, "lock is busy")
}

// Release releases one lock held by txn (used for savepoint/early release).
func (l *LockManager) Release(txn core.TxnID, key LockKey) {
	shard := l.shardFor(key)
	shard.mu.Lock()
	entry := shard.locks[key]
	if entry == nil {
		shard.mu.Unlock()
		l.clearOwnedKeyLocked(txn, key)
		return
	}
	if _, ok := entry.holders[txn]; ok {
		delete(entry.holders, txn)
		l.clearOwnedKeyLocked(txn, key)
		l.released.Add(1)
		l.wakeWaitersLocked(shard, key, entry)
		l.cleanupEntryLocked(shard, key, entry)
	}
	shard.mu.Unlock()
}

// ReleaseAll releases every lock held by txn and wakes waiting FIFO queues.
func (l *LockManager) ReleaseAll(txn core.TxnID) {
	l.ownedMu.Lock()
	keys := make([]LockKey, 0, len(l.owned[txn]))
	for k := range l.owned[txn] {
		keys = append(keys, k)
	}
	delete(l.owned, txn)
	l.ownedMu.Unlock()
	for _, key := range keys {
		shard := l.shardFor(key)
		shard.mu.Lock()
		entry := shard.locks[key]
		if entry != nil {
			if _, ok := entry.holders[txn]; ok {
				delete(entry.holders, txn)
				l.released.Add(1)
				l.wakeWaitersLocked(shard, key, entry)
				l.cleanupEntryLocked(shard, key, entry)
			}
		}
		shard.mu.Unlock()
	}
	// A transaction being released should not retain stale wait edges.
	l.waitMu.Lock()
	delete(l.waiting, txn)
	l.waitMu.Unlock()
}

// Stats returns a snapshot of lock manager counters.
func (l *LockManager) Stats() LockManagerStats {
	return LockManagerStats{
		Acquired:  l.acquired.Load(),
		Waits:     l.waits.Load(),
		Deadlocks: l.deadlocks.Load(),
		Timeouts:  l.timeouts.Load(),
		Released:  l.released.Load(),
	}
}

// HeldCount returns the number of locks currently held by txn (test helper).
func (l *LockManager) HeldCount(txn core.TxnID) int {
	l.ownedMu.Lock()
	defer l.ownedMu.Unlock()
	return len(l.owned[txn])
}
