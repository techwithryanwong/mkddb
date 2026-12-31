package txn

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// State is a transaction state.
type State uint8

const (
	StateActive State = iota
	StateCommitted
	StateAborted
)

// Store is the transactional storage seam frozen by M1-21.
type Store interface {
	GetDoc(coll string, id core.DocID, snapshot uint64) (storage.DocRecord, bool, error)
	PutDoc(coll string, id *core.DocID, data []byte, version uint64) (core.DocID, error)
	DeleteDoc(coll string, id core.DocID, version uint64) (bool, error)
	ScanDocs(coll string, snapshot uint64, fn func(storage.DocRecord) error) error
	CommitWAL(payload []byte, level core.DurabilityLevel) (core.LSN, error)
}

// CommitHook runs after a successful commit.
type CommitHook interface {
	OnCommit(tx *Transaction) error
}

// TxnManagerConfig configures a TxnManager.
type TxnManagerConfig struct {
	Store    Store
	Snapshot *SnapshotRegistry
	Locks    *LockManager
	OCC      *OCCValidator
	Hooks    []CommitHook
	Clock    core.Clock
	// Replica supplies replica-set membership/ack barriers for majority write
	// and read concerns. Nil means single-node (all local acks satisfy).
	Replica ReplicationHook
	// ReplicaSetSize overrides membership when Replica is nil.
	ReplicaSetSize uint32
	// CausalWait optionally blocks until target cluster time is observable.
	CausalWait func(ctx context.Context, target ClusterTime) error
}

// pendingWrite buffers one write until commit.
type pendingWrite struct {
	coll        string
	id          core.DocID // 0 = insert pending allocation
	insert      bool
	data        []byte
	baseVersion uint64
	deleted     bool
}

// Transaction is one transaction.
type Transaction struct {
	mu           sync.Mutex
	manager      *TxnManager
	ID           core.TxnID
	Snapshot     Snapshot
	State        State
	Isolation    IsolationLevel
	ReadConcern  ReadConcern
	WriteConcern WriteConcern
	Undo         UndoLog
	ReadSet      ReadSet
	WriteSet     WriteSet
	Writes       []pendingWrite
	Deadline     time.Time
	Ctx          context.Context
	Savepoints   []int
	locksHeld    []LockKey
	// CommitTS is the assigned commit timestamp after a successful commit.
	CommitTS CommitTS
	// OperationTime is the causal cluster time assigned at commit.
	OperationTime ClusterTime
	// ClusterTime is an alias of OperationTime for causal token consumers.
	ClusterTime ClusterTime
	// AfterClusterTime is the causal token requested when the txn began.
	AfterClusterTime *ClusterTime
	savepoints       []txnSavepoint
}

type txnSavepoint struct {
	undoMark    int
	writeLen    int
	writeSetLen int
}

// TxnManager drives single-node transactions.
type TxnManager struct {
	store     Store
	snapshots *SnapshotRegistry
	locks     *LockManager
	occ       *OCCValidator
	hooks     []CommitHook
	clock     core.Clock

	replica     ReplicationHook
	replicaSize uint32
	causalWait  func(ctx context.Context, target ClusterTime) error

	clusterMu   sync.Mutex
	clusterTime ClusterTime

	nextTxnID atomic.Uint64
	nextLSN   atomic.Uint64
	latest    atomic.Uint64 // latest commit ts
	seqMu     sync.Mutex

	docIDMu sync.Mutex
	docIDs  map[string]core.DocID
}

// NewTxnManager constructs a manager. Accepts either a config struct-free
// positional form: NewTxnManager(store, snapshots, locks, occ, hooks...) where
// hooks may be a []CommitHook or individual CommitHook values.
func NewTxnManager(args ...interface{}) *TxnManager {
	cfg := TxnManagerConfig{}
	for _, a := range args {
		switch v := a.(type) {
		case Store:
			cfg.Store = v
		case *SnapshotRegistry:
			cfg.Snapshot = v
		case *LockManager:
			cfg.Locks = v
		case *OCCValidator:
			cfg.OCC = v
		case []CommitHook:
			cfg.Hooks = v
		case CommitHook:
			cfg.Hooks = append(cfg.Hooks, v)
		case TxnManagerConfig:
			cfg = v
		case ReplicationHook:
			cfg.Replica = v
		case core.Clock:
			cfg.Clock = v
		}
	}
	return NewTxnManagerFromConfig(cfg)
}

// NewTxnManagerFromConfig builds from config.
func NewTxnManagerFromConfig(cfg TxnManagerConfig) *TxnManager {
	if cfg.Clock == nil {
		cfg.Clock = core.SystemClock{}
	}
	if cfg.Snapshot == nil {
		cfg.Snapshot = NewSnapshotRegistry(cfg.Clock)
	}
	m := &TxnManager{
		store:       cfg.Store,
		snapshots:   cfg.Snapshot,
		locks:       cfg.Locks,
		occ:         cfg.OCC,
		hooks:       cfg.Hooks,
		clock:       cfg.Clock,
		replica:     cfg.Replica,
		replicaSize: cfg.ReplicaSetSize,
		causalWait:  cfg.CausalWait,
	}
	return m
}

// NewTxnManagerWith is a positional constructor with a hooks slice.
func NewTxnManagerWith(store Store, snapshots *SnapshotRegistry, locks *LockManager, occ *OCCValidator, hooks []CommitHook) *TxnManager {
	return NewTxnManager(store, snapshots, locks, occ, hooks)
}

func (m *TxnManager) nowMs() int64 {
	if m.clock == nil {
		return core.SystemClock{}.NowMs()
	}
	return m.clock.NowMs()
}

func (m *TxnManager) nextTxn() core.TxnID {
	return core.TxnID(m.nextTxnID.Add(1))
}

func (m *TxnManager) latestCommit() CommitTS {
	return CommitTS(m.latest.Load())
}

// LatestCommit returns the latest committed timestamp.
func (m *TxnManager) LatestCommit() CommitTS { return m.latestCommit() }

func (m *TxnManager) setLatest(ts CommitTS) {
	for {
		cur := m.latest.Load()
		if ts <= CommitTS(cur) {
			return
		}
		if m.latest.CompareAndSwap(cur, uint64(ts)) {
			return
		}
	}
}

// ClusterTime returns the manager's latest observed logical cluster time.
func (m *TxnManager) ClusterTime() ClusterTime {
	m.clusterMu.Lock()
	defer m.clusterMu.Unlock()
	return m.clusterTime
}

// advanceClusterTime advances the logical cluster clock, merging target if it is
// ahead of the current value.
func (m *TxnManager) advanceClusterTime(target ClusterTime) ClusterTime {
	m.clusterMu.Lock()
	defer m.clusterMu.Unlock()
	if CompareClusterTime(target, m.clusterTime) > 0 {
		m.clusterTime = target
	}
	return m.clusterTime
}

// tickClusterTime advances the clock by one tick, using wall time when it moves
// forward and incrementing Inc otherwise.
func (m *TxnManager) tickClusterTime() ClusterTime {
	nowMs := uint64(m.nowMs())
	if m.nowMs() < 0 {
		nowMs = 0
	}
	m.clusterMu.Lock()
	defer m.clusterMu.Unlock()
	if nowMs > m.clusterTime.Time {
		m.clusterTime = ClusterTime{Time: nowMs}
	} else {
		m.clusterTime.Inc++
	}
	return m.clusterTime
}

// observeClusterTime merges a client-supplied causal token.
func (m *TxnManager) observeClusterTime(ct ClusterTime) ClusterTime {
	return m.advanceClusterTime(ct)
}

// WaitForClusterTime waits until target is satisfied, using the configured
// causal/replication hooks or returning core.KindTimeout if it cannot advance.
func (m *TxnManager) WaitForClusterTime(ctx context.Context, target ClusterTime) error {
	if CompareClusterTime(m.ClusterTime(), target) >= 0 {
		return nil
	}
	if m.causalWait != nil {
		if err := m.causalWait(ctx, target); err != nil {
			return err
		}
		m.advanceClusterTime(target)
		return nil
	}
	if m.replica != nil {
		if err := m.replica.WaitForClusterTime(ctx, target); err != nil {
			return err
		}
		m.advanceClusterTime(target)
		return nil
	}
	return core.Newf(core.KindTimeout, "afterClusterTime %d:%d is ahead of local cluster time", target.Time, target.Inc)
}

// enforceReadConcern applies ReadMajority/ReadLinearizable barriers and causal
// after/atClusterTime waits for a read.
func (m *TxnManager) enforceReadConcern(ctx context.Context, rc ReadConcern, after, at *ClusterTime) error {
	if rc == ReadLinearizable || rc == ReadMajority {
		if m.replica != nil {
			index, err := m.replica.ReadIndex(ctx)
			if err != nil {
				return err
			}
			m.advanceClusterTime(index)
		}
	}
	if after != nil && !after.IsZero() {
		if err := m.WaitForClusterTime(ctx, *after); err != nil {
			return err
		}
	}
	if at != nil && !at.IsZero() {
		if CompareClusterTime(m.ClusterTime(), *at) < 0 {
			if err := m.WaitForClusterTime(ctx, *at); err != nil {
				return err
			}
		}
	}
	return nil
}

// Begin starts a transaction.
func (m *TxnManager) Begin(args ...interface{}) (*Transaction, error) {
	if m == nil {
		return nil, core.Newf(core.KindInternal, "nil transaction manager")
	}
	ctx := context.Background()
	isolation := IsolationSnapshot
	rc := ReadLocal
	var after, at *ClusterTime
	var maxWait time.Duration
	for _, a := range args {
		switch v := a.(type) {
		case context.Context:
			ctx = v
		case IsolationLevel:
			isolation = v
		case ReadConcern:
			rc = v
		case ReadOptions:
			if v.Concern != 0 || v.AfterClusterTime != nil || v.AtClusterTime != nil {
				rc = v.Concern
				after, at = v.AfterClusterTime, v.AtClusterTime
				maxWait = v.MaxWait
			}
		case BeginOptions:
			isolation = v.Isolation
			rc = v.ReadConcern
			after, at = v.AfterClusterTime, v.AtClusterTime
			maxWait = v.MaxWait
		}
	}
	if m.store == nil {
		return nil, core.Newf(core.KindInternal, "txn manager has no store")
	}
	baseCtx := ctx
	waitCtx := ctx
	if maxWait > 0 {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, maxWait)
		defer cancel()
	}
	if err := m.enforceReadConcern(waitCtx, rc, after, at); err != nil {
		return nil, err
	}
	// deadline from context
	deadline, _ := baseCtx.Deadline()
	txn := &Transaction{
		manager:          m,
		ID:               m.nextTxn(),
		Isolation:        isolation,
		ReadConcern:      rc,
		WriteConcern:     DefaultWriteConcern(),
		Undo:             *NewUndoLog(0),
		Ctx:              baseCtx,
		Deadline:         deadline,
		AfterClusterTime: after,
	}
	readTS := m.latestCommit()
	snap, release := m.snapshots.RegisterCurrent(readTS)
	// keep release? store in snapshot handle only; release on commit/abort
	_ = release
	snap.TxnID = txn.ID
	snap.HasTxn = true
	txn.Snapshot = snap
	txn.State = StateActive
	return txn, nil
}

// Get reads a document within the transaction.
func (m *TxnManager) Get(tx *Transaction, coll string, id core.DocID) (storage.DocRecord, bool, error) {
	if tx == nil || tx.State != StateActive {
		return storage.DocRecord{}, false, core.Newf(core.KindConflict, "transaction not active")
	}
	if err := m.refreshReadCommitted(tx); err != nil {
		return storage.DocRecord{}, false, err
	}
	// snapshot check
	if err := m.checkSnapshot(tx); err != nil {
		return storage.DocRecord{}, false, err
	}
	// own-write overlay
	for i := len(tx.Writes) - 1; i >= 0; i-- {
		w := tx.Writes[i]
		if w.coll == coll && w.id == id {
			if w.deleted {
				return storage.DocRecord{DocID: id, Deleted: true}, true, nil
			}
			return storage.DocRecord{DocID: id, Version: 0, Bytes: append([]byte(nil), w.data...)}, true, nil
		}
	}
	rec, ok, err := m.store.GetDoc(coll, id, uint64(tx.Snapshot.ReadTS))
	if err != nil {
		return storage.DocRecord{}, false, err
	}
	if ok && !rec.Deleted {
		tx.ReadSet.AddRead(coll, id, rec.Version)
	}
	if !ok {
		tx.ReadSet.AddRead(coll, id, 0)
	}
	return rec, ok, nil
}

// Put buffers a write.
func (m *TxnManager) Put(tx *Transaction, coll string, id *core.DocID, data []byte) (core.DocID, error) {
	if tx == nil || tx.State != StateActive {
		return 0, core.Newf(core.KindConflict, "transaction not active")
	}
	if err := m.refreshReadCommitted(tx); err != nil {
		return 0, err
	}
	if err := m.checkSnapshot(tx); err != nil {
		return 0, err
	}
	var targetID core.DocID
	insert := false
	if id == nil || *id == 0 {
		insert = true
		// allocate a DocID up front so callers can reference it within the txn
		if alloc, ok := m.store.(interface {
			NextDocID(coll string) core.DocID
		}); ok {
			targetID = alloc.NextDocID(coll)
		} else {
			m.docIDMu.Lock()
			if m.docIDs == nil {
				m.docIDs = make(map[string]core.DocID)
			}
			m.docIDs[coll]++
			targetID = m.docIDs[coll]
			m.docIDMu.Unlock()
		}
	} else {
		targetID = *id
	}
	// base version
	base := uint64(0)
	if !insert {
		if rec, ok, err := m.store.GetDoc(coll, targetID, uint64(tx.Snapshot.ReadTS)); err == nil && ok {
			base = rec.Version
		}
		// also own-write
		for i := len(tx.Writes) - 1; i >= 0; i-- {
			w := tx.Writes[i]
			if w.coll == coll && w.id == targetID {
				base = w.baseVersion
			}
		}
	}
	// lock
	if m.locks != nil && !insert {
		key := LockKey{Collection: hashColl(coll), DocID: uint64(targetID)}
		// best-effort; use context
		if err := m.locks.Acquire(tx.Ctx, tx.ID, key, LockExclusive); err != nil {
			return 0, err
		}
		tx.locksHeld = append(tx.locksHeld, key)
	}
	cp := append([]byte(nil), data...)
	if insert && id != nil {
		*id = targetID
	}
	tx.Writes = append(tx.Writes, pendingWrite{
		coll:        coll,
		id:          targetID,
		insert:      insert,
		data:        cp,
		baseVersion: base,
	})
	if insert {
		tx.WriteSet.AddWrite(coll, targetID, 0)
	} else {
		tx.WriteSet.AddWrite(coll, targetID, base)
	}
	tx.Undo.Record(UndoEntry{DocID: uint64(targetID), PreImage: nil})
	return targetID, nil
}

// Delete buffers a delete.
func (m *TxnManager) Delete(tx *Transaction, coll string, id core.DocID) (bool, error) {
	if tx == nil || tx.State != StateActive {
		return false, core.Newf(core.KindConflict, "transaction not active")
	}
	if err := m.refreshReadCommitted(tx); err != nil {
		return false, err
	}
	if err := m.checkSnapshot(tx); err != nil {
		return false, err
	}
	base := uint64(0)
	if rec, ok, err := m.store.GetDoc(coll, id, uint64(tx.Snapshot.ReadTS)); err == nil && ok {
		base = rec.Version
	}
	if m.locks != nil {
		key := LockKey{Collection: hashColl(coll), DocID: uint64(id)}
		if err := m.locks.Acquire(tx.Ctx, tx.ID, key, LockExclusive); err != nil {
			return false, err
		}
		tx.locksHeld = append(tx.locksHeld, key)
	}
	tx.Writes = append(tx.Writes, pendingWrite{
		coll:        coll,
		id:          id,
		data:        nil,
		baseVersion: base,
		deleted:     true,
	})
	tx.WriteSet.AddWrite(coll, id, base)
	return true, nil
}

// Scan iterates docs visible in snapshot plus own writes.
func (m *TxnManager) Scan(tx *Transaction, coll string, fn func(storage.DocRecord) error) error {
	if tx == nil || tx.State != StateActive {
		return core.Newf(core.KindConflict, "transaction not active")
	}
	if err := m.refreshReadCommitted(tx); err != nil {
		return err
	}
	if err := m.checkSnapshot(tx); err != nil {
		return err
	}
	// The overlay is bounded by the transaction's write set. Scanning a
	// large read-only collection does not retain a set of all visited rows.
	own := make(map[core.DocID]pendingWrite)
	inserted := make(map[core.DocID]bool)
	for _, w := range tx.Writes {
		if w.coll != coll {
			continue
		}
		own[w.id] = w
		if w.insert {
			inserted[w.id] = true
		}
	}
	err := m.store.ScanDocs(coll, uint64(tx.Snapshot.ReadTS), func(rec storage.DocRecord) error {
		if err := m.checkSnapshot(tx); err != nil {
			return err
		}
		if w, ok := own[rec.DocID]; ok {
			delete(inserted, rec.DocID)
			if w.deleted {
				return nil
			}
			rec.Bytes, rec.Version = append([]byte(nil), w.data...), 0
		}
		if rec.Deleted {
			return nil
		}
		return fn(rec)
	})
	if err != nil {
		return err
	}
	for _, w := range tx.Writes {
		if w.coll != coll || !inserted[w.id] {
			continue
		}
		delete(inserted, w.id)
		latest := own[w.id]
		if latest.deleted {
			continue
		}
		if err = m.checkSnapshot(tx); err != nil {
			return err
		}
		if err = fn(storage.DocRecord{DocID: w.id, Bytes: append([]byte(nil), latest.data...)}); err != nil {
			return err
		}
	}

	return nil
}

// Commit commits the transaction.
func (m *TxnManager) Commit(tx *Transaction, wc ...interface{}) error {
	if tx == nil || tx.State != StateActive {
		return core.Newf(core.KindConflict, "transaction not active")
	}
	wconcern := DefaultWriteConcern()
	for _, a := range wc {
		if v, ok := a.(WriteConcern); ok {
			wconcern = v
		}
	}
	if err := wconcern.Validate(); err != nil {
		m.Abort(tx)
		return err
	}
	// snapshot validity
	if err := m.checkSnapshot(tx); err != nil {
		m.Abort(tx)
		return err
	}
	// Publish temporary physical versions and the commit watermark in the
	// same order. Readers that begin during apply can only see the prior version.
	m.seqMu.Lock()
	// Isolation-level conflict validation: first-committer-wins prevents lost
	// updates under snapshot isolation, and read-set validation prevents write
	// skew under serializable snapshot isolation.
	if err := m.validateCommitConflicts(tx); err != nil {
		m.seqMu.Unlock()
		m.Abort(tx)
		return transientConflict(err)
	}
	// OCC validation
	if m.occ != nil {
		// wire current version lookup if missing
		if m.occ.Lookup == nil {
			m.occ.Lookup = func(coll string, id core.DocID) (uint64, bool, error) {
				rec, ok, err := m.store.GetDoc(coll, id, uint64(m.latestCommit()))
				if err != nil {
					return 0, false, err
				}
				if !ok {
					return 0, false, nil
				}
				return rec.Version, true, nil
			}
		}
		if err := m.occ.Validate(tx.ReadSet, tx.WriteSet); err != nil {
			m.seqMu.Unlock()
			m.Abort(tx)
			return transientConflict(err)
		}
	}
	// allocate commit ts
	ts := CommitTS(m.latestCommit()) + 1
	if ts == 0 {
		ts = 1
	}

	level := wconcern.DurabilityLevel()

	// build WAL payload
	payload := encodeTxnPayload(tx, ts)
	lsn, err := m.store.CommitWAL(payload, level)
	if err != nil {
		m.seqMu.Unlock()
		m.Abort(tx)
		return err
	}

	// apply writes
	for _, w := range tx.Writes {
		if w.deleted {
			if _, err := m.store.DeleteDoc(w.coll, w.id, uint64(ts)); err != nil {
				m.seqMu.Unlock()
				m.Abort(tx)
				return err
			}
			continue
		}
		if w.insert {
			id := w.id
			newID, err := m.store.PutDoc(w.coll, &id, w.data, uint64(ts))
			if err != nil {
				m.seqMu.Unlock()
				m.Abort(tx)
				return err
			}
			if newID != 0 {
				w.id = newID
			}
			continue
		}
		_, err := m.store.PutDoc(w.coll, &w.id, w.data, uint64(ts))
		if err != nil {
			m.seqMu.Unlock()
			m.Abort(tx)
			return err
		}
	}
	m.setLatest(ts)
	m.snapshots.AdvanceCommit(ts)
	tx.CommitTS = ts
	opTime := m.tickClusterTime()
	if tx.AfterClusterTime != nil {
		opTime = MaxClusterTime(opTime, *tx.AfterClusterTime)
		m.advanceClusterTime(opTime)
	}
	tx.OperationTime = opTime
	tx.ClusterTime = opTime
	tx.State = StateCommitted
	m.seqMu.Unlock()

	var hookErr error
	for _, h := range m.hooks {
		if hookErr = h.OnCommit(tx); hookErr != nil {
			break
		}
	}
	// release locks
	if m.locks != nil {
		m.locks.ReleaseAll(tx.ID)
	}
	// release snapshot
	m.snapshots.Release(tx.Snapshot.Handle)
	if err := m.waitForWriteConcern(tx, wconcern, lsn); err != nil {
		return err
	}
	return hookErr
}

// waitForWriteConcern applies the replication acknowledgement barrier for wc.
func (m *TxnManager) waitForWriteConcern(tx *Transaction, wc WriteConcern, lsn core.LSN) error {
	members := m.replicaSize
	if members == 0 {
		members = 1
	}
	if m.replica != nil {
		if n := m.replica.ReplicaSetSize(); n > 0 {
			members = n
		}
	}
	acks := wc.RequiredAcksForMembers(members)
	if acks == 0 {
		return nil
	}
	if m.replica == nil {
		if acks > 1 {
			return unknownCommitResult(core.Newf(core.KindUnsupported, "write concern requires %d replica acks but no replication hook is configured", acks))
		}
		return nil
	}
	ctx := tx.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := wc.Timeout()
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := m.replica.WaitForAcks(waitCtx, acks, lsn, timeout); err != nil {
		if waitCtx.Err() == context.DeadlineExceeded || core.IsKind(err, core.KindTimeout) {
			return unknownCommitResult(core.Wrap(core.KindTimeout, err, "write concern wtimeout after %s", timeout))
		}
		return unknownCommitResult(err)
	}
	return nil
}

// unknownCommitResult annotates a post-commit acknowledgement error with the
// Mongo UnknownTransactionCommitResult label hint.
func unknownCommitResult(err error) error {
	if err == nil {
		return nil
	}
	if e, ok := core.AsError(err); ok {
		return e.WithDetail("transaction_label", "UnknownTransactionCommitResult")
	}
	return core.Wrap(core.KindTimeout, err, "transaction commit result unknown").WithDetail("transaction_label", "UnknownTransactionCommitResult")
}

// transientConflict annotates a commit conflict with the transient label hint.
func transientConflict(err error) error {
	if err == nil {
		return nil
	}
	if e, ok := core.AsError(err); ok {
		if e.Details != nil && e.Details["transaction_label"] != "" {
			return e
		}
		return e.WithDetail("transaction_label", "TransientTransactionError")
	}
	return err
}

// Abort rolls back.
func (m *TxnManager) Abort(tx *Transaction) error {
	if tx == nil {
		return nil
	}
	if tx.State == StateAborted || tx.State == StateCommitted {
		return nil
	}
	tx.State = StateAborted
	// rollback undo
	tx.Undo.RollbackAll(func(e UndoEntry) error {
		return nil
	})
	if m.locks != nil {
		m.locks.ReleaseAll(tx.ID)
	}
	m.snapshots.Release(tx.Snapshot.Handle)
	return nil
}

// Autocommit runs fn in a transaction.
func (m *TxnManager) Autocommit(ctx context.Context, fn func(tx *Transaction) error) error {
	tx, err := m.Begin(ctx, IsolationSnapshot, ReadLocal)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		m.Abort(tx)
		return err
	}
	return m.Commit(tx, DefaultWriteConcern())
}

// Transaction methods delegating to manager.
func (t *Transaction) Get(coll string, id core.DocID) (storage.DocRecord, bool, error) {
	return t.manager.Get(t, coll, id)
}
func (t *Transaction) Put(coll string, id *core.DocID, data []byte) (core.DocID, error) {
	return t.manager.Put(t, coll, id, data)
}
func (t *Transaction) Delete(coll string, id core.DocID) (bool, error) {
	return t.manager.Delete(t, coll, id)
}
func (t *Transaction) Scan(coll string, fn func(storage.DocRecord) error) error {
	return t.manager.Scan(t, coll, fn)
}
func (t *Transaction) Commit(wc ...interface{}) error {
	return t.manager.Commit(t, wc...)
}
func (t *Transaction) Abort() error { return t.manager.Abort(t) }

// Savepoint marks current undo position and pending write count.
func (t *Transaction) Savepoint() int {
	mark := t.Undo.Savepoint()
	t.Savepoints = append(t.Savepoints, mark)
	t.savepoints = append(t.savepoints, txnSavepoint{
		undoMark:    mark,
		writeLen:    len(t.Writes),
		writeSetLen: len(t.WriteSet.Writes),
	})
	return mark
}

// RollbackTo rolls back undo entries and buffered writes to a savepoint.
func (t *Transaction) RollbackTo(mark int) error {
	if err := t.Undo.RollbackTo(mark, func(e UndoEntry) error { return nil }); err != nil {
		return err
	}
	idx := -1
	for i := len(t.savepoints) - 1; i >= 0; i-- {
		if t.savepoints[i].undoMark == mark {
			idx = i
			break
		}
	}
	if idx >= 0 {
		sp := t.savepoints[idx]
		if sp.writeLen >= 0 && sp.writeLen <= len(t.Writes) {
			t.Writes = t.Writes[:sp.writeLen]
		}
		if sp.writeSetLen >= 0 && sp.writeSetLen <= len(t.WriteSet.Writes) {
			t.WriteSet.Writes = t.WriteSet.Writes[:sp.writeSetLen]
		}
		t.savepoints = t.savepoints[:idx+1]
	}
	return nil
}

// RollbackToSavepoint alias.
func (t *Transaction) RollbackToSavepoint(mark int) error { return t.RollbackTo(mark) }

// SavepointMark alias.
func (t *Transaction) SavepointMark() int { return t.Savepoint() }

// checkSnapshot validates lease.
func (m *TxnManager) checkSnapshot(tx *Transaction) error {
	if tx.Snapshot.Handle != 0 {
		if err := m.snapshots.Check(tx.Snapshot.Handle); err != nil {
			tx.Snapshot.Aborted = true
			return err
		}
	}
	if tx.Snapshot.Aborted {
		return core.Newf(core.KindTimeout, "snapshot aborted")
	}
	if !tx.Deadline.IsZero() && time.Now().After(tx.Deadline) {
		return core.Newf(core.KindTimeout, "transaction deadline exceeded")
	}
	if tx.Ctx != nil {
		select {
		case <-tx.Ctx.Done():
			return core.Newf(core.KindTimeout, "transaction cancelled")
		default:
		}
	}
	return nil
}

func hashColl(coll string) uint64 {
	// simple hash for LockKey.Collection
	h := uint64(0)
	for i := 0; i < len(coll); i++ {
		h = h*31 + uint64(coll[i])
	}
	return h
}

func encodeTxnPayload(tx *Transaction, ts CommitTS) []byte {
	// simple binary: ts + number of writes
	buf := make([]byte, 8+4)
	binary.LittleEndian.PutUint64(buf[0:8], uint64(ts))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(len(tx.Writes)))
	return buf
}

// RetryTx runs fn with retries on KindConflict with bounded jittered backoff.
func RetryTx(ctx context.Context, m *TxnManager, fn func(tx *Transaction) error, maxRetries int) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if maxRetries < 0 {
		maxRetries = 0
	}
	for i := 0; i <= maxRetries; i++ {
		if err := ctx.Err(); err != nil {
			return core.Wrap(core.KindTimeout, err, "transaction retry cancelled")
		}
		tx, err := m.Begin(ctx, IsolationSnapshot, ReadLocal)
		if err != nil {
			return err
		}
		if err := fn(tx); err != nil {
			m.Abort(tx)
			return err
		}
		if err := m.Commit(tx, DefaultWriteConcern()); err != nil {
			if core.IsKind(err, core.KindConflict) && i < maxRetries {
				backoff := time.Duration(i+1) * time.Millisecond
				timer := time.NewTimer(backoff)
				select {
				case <-ctx.Done():
					timer.Stop()
					return core.Wrap(core.KindTimeout, ctx.Err(), "transaction retry cancelled")
				case <-timer.C:
				}
				continue
			}
			return err
		}
		return nil
	}
	return core.Newf(core.KindConflict, "transaction retry exhausted")
}

// RetryTxWithOptions runs fn with retries using explicit isolation/concern
// options.
func RetryTxWithOptions(ctx context.Context, m *TxnManager, opts BeginOptions, fn func(tx *Transaction) error, maxRetries int) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if maxRetries < 0 {
		maxRetries = 0
	}
	for i := 0; i <= maxRetries; i++ {
		if err := ctx.Err(); err != nil {
			return core.Wrap(core.KindTimeout, err, "transaction retry cancelled")
		}
		tx, err := m.Begin(ctx, opts)
		if err != nil {
			return err
		}
		if err := fn(tx); err != nil {
			m.Abort(tx)
			return err
		}
		if err := m.Commit(tx, DefaultWriteConcern()); err != nil {
			if core.IsKind(err, core.KindConflict) && i < maxRetries {
				timer := time.NewTimer(time.Duration(i+1) * time.Millisecond)
				select {
				case <-ctx.Done():
					timer.Stop()
					return core.Wrap(core.KindTimeout, ctx.Err(), "transaction retry cancelled")
				case <-timer.C:
				}
				continue
			}
			return err
		}
		return nil
	}
	return core.Newf(core.KindConflict, "transaction retry exhausted")
}

// PutIfVersion writes data only when the current document version equals
// expected (0 requires the document to be absent). It implements conditional
// writes / CAS using the transaction snapshot plus own-write overlay. The
// reserved `_ver` field is not required; callers pass the observed version.
func (m *TxnManager) PutIfVersion(tx *Transaction, coll string, id core.DocID, expected uint64, data []byte) error {
	if tx == nil || tx.State != StateActive {
		return core.Newf(core.KindConflict, "transaction not active")
	}
	rec, ok, err := m.Get(tx, coll, id)
	if err != nil {
		return err
	}
	cur := uint64(0)
	if ok && !rec.Deleted {
		cur = rec.Version
	}
	if cur != expected {
		return &core.Error{
			Kind:       core.KindConflict,
			Msg:        "conditional write version mismatch",
			Collection: coll,
			Key:        utoa(uint64(id)),
			Details: map[string]string{
				"reason":           "cas_version_mismatch",
				"collection":       coll,
				"doc_id":           utoa(uint64(id)),
				"expected_version": utoa(expected),
				"actual_version":   utoa(cur),
			},
		}
	}
	_, err = m.Put(tx, coll, &id, data)
	return err
}

// CompareAndSwap is an alias for PutIfVersion.
func (m *TxnManager) CompareAndSwap(tx *Transaction, coll string, id core.DocID, expected uint64, data []byte) error {
	return m.PutIfVersion(tx, coll, id, expected, data)
}

// PutIfVersion delegates to the manager.
func (t *Transaction) PutIfVersion(coll string, id core.DocID, expected uint64, data []byte) error {
	return t.manager.PutIfVersion(t, coll, id, expected, data)
}

// CompareAndSwap delegates to the manager.
func (t *Transaction) CompareAndSwap(coll string, id core.DocID, expected uint64, data []byte) error {
	return t.manager.PutIfVersion(t, coll, id, expected, data)
}

var _ = fmt.Sprintf
var _ = sync.Mutex{}
var _ = storage.DocRecord{}
