package txn

import (
	"bytes"
	"errors"
	"io"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

// Node-level WAL integration (M1-25, decision D27).
//
// All collections on a node share one WAL under <data_dir>/wal. A transaction
// touching multiple collections is committed as one batch of records carrying
// the same TxnID (each write tagged with its CollectionID) terminated by a
// RecTxCommit record. Recovery only applies transactions whose commit record is
// present, so a crash before the commit record is durable leaves no partial
// state, while a crash after WAL fsync before/while applying data is replayed
// atomically across all collections.

// NodeWALStage identifies a commit boundary for crash/fault injection.
type NodeWALStage string

const (
	NodeWALBeforeWrite            NodeWALStage = "before_write"
	NodeWALAfterWriteBeforeCommit NodeWALStage = "after_write_before_commit"
	NodeWALBeforeCommit           NodeWALStage = "before_commit"
	NodeWALBeforeSync             NodeWALStage = "before_sync"
	NodeWALAfterSync              NodeWALStage = "after_sync"
)

// NodeWALOptions configures a NodeWALCommitter.
type NodeWALOptions struct {
	VFS          storage.VFS
	Engine       *storage.DiskEngine
	SegmentBytes int64
	Metrics      core.Metrics
	BatchSize    int
	MaxDelay     time.Duration
	QueueSize    int
	// FaultHook is invoked at commit boundaries for crash-matrix tests.
	FaultHook func(NodeWALStage) error
}

// WALCommitOp is one document write in an atomic multi-collection transaction.
type WALCommitOp struct {
	Collection   string
	CollectionID core.CollectionID
	// Type must be wal.RecInsert, wal.RecUpdate or wal.RecDelete.
	Type     wal.RecordType
	DocID    core.DocID
	Version  uint64
	Data     []byte
	PreImage []byte
	Deleted  bool
}

// WALWriteStore is the document write surface used to apply committed ops.
type WALWriteStore interface {
	PutDoc(coll string, id *core.DocID, data []byte, version uint64) (core.DocID, error)
	DeleteDoc(coll string, id core.DocID, version uint64) (bool, error)
}

type nodeCommitRequest struct {
	txnID   core.TxnID
	records []*wal.Record
	level   core.DurabilityLevel
	done    chan nodeCommitResult
}

type nodeCommitResult struct {
	lsn core.LSN
	err error
}

// NodeWALCommitMetrics reports batching/durability counters.
type NodeWALCommitMetrics struct {
	Commits       uint64
	Batches       uint64
	MaxBatchSize  uint64
	Records       uint64
	SyncedBatches uint64
	Fsyncs        uint64
	FailedBatches uint64
	Closed        bool
}

// NodeWALCommitter is the single node-level WAL commit sequencer/group
// committer. Concurrent commits from any collection are coalesced into one
// batch with a single fsync.
type NodeWALCommitter struct {
	dataDir   string
	vfs       storage.VFS
	Engine    *storage.DiskEngine
	FaultHook func(NodeWALStage) error
	w         *wal.WAL
	batchSize int
	maxDelay  time.Duration
	queueCap  int

	mu       sync.Mutex
	queue    []*nodeCommitRequest
	closing  bool
	closed   bool
	closeErr error

	notify     chan struct{}
	workerDone chan struct{}
	closeCh    chan struct{}

	// ioMu serializes WAL append/sync between the commit worker and the
	// background fast-sync goroutine.
	ioMu sync.Mutex

	fastMu       sync.Mutex
	fastDirty    bool
	fastStop     chan struct{}
	fastDone     chan struct{}
	fastQuit     bool
	fastInterval time.Duration

	nextTxnID atomic.Uint64

	commits       atomic.Uint64
	batches       atomic.Uint64
	maxBatchSize  atomic.Uint64
	records       atomic.Uint64
	syncedBatches atomic.Uint64
	fsyncs        atomic.Uint64
	failedBatches atomic.Uint64
}

// OpenNodeWALCommitter opens the node WAL at <dataDir>/wal and starts the
// commit worker. Call Recover before committing if the engine may have
// unapplied or partially applied committed batches from a prior crash.
func OpenNodeWALCommitter(dataDir string, opts NodeWALOptions) (*NodeWALCommitter, error) {
	vfs := opts.VFS
	if vfs == nil {
		vfs = storage.DefaultVFS
	}
	w, err := wal.Open(dataDir, wal.Options{
		VFS:          vfs,
		SegmentBytes: opts.SegmentBytes,
		Metrics:      opts.Metrics,
	})
	if err != nil {
		return nil, err
	}
	batchSize := opts.BatchSize
	if batchSize <= 0 {
		batchSize = 64
	}
	maxDelay := opts.MaxDelay
	if maxDelay < 0 {
		maxDelay = 0
	}
	if maxDelay == 0 {
		maxDelay = 2 * time.Millisecond
	}
	queueCap := opts.QueueSize
	if queueCap <= 0 {
		queueCap = 4096
	}
	c := &NodeWALCommitter{
		dataDir:      dataDir,
		vfs:          vfs,
		Engine:       opts.Engine,
		FaultHook:    opts.FaultHook,
		w:            w,
		batchSize:    batchSize,
		maxDelay:     maxDelay,
		queueCap:     queueCap,
		notify:       make(chan struct{}, 1),
		workerDone:   make(chan struct{}),
		closeCh:      make(chan struct{}),
		fastStop:     make(chan struct{}),
		fastDone:     make(chan struct{}),
		fastInterval: 10 * time.Millisecond,
	}
	// Continue transaction ids above any txn already present in the WAL so
	// restarted nodes cannot collide with stale uncommitted records.
	if maxTxn, err := scanMaxTxnID(w); err == nil {
		c.nextTxnID.Store(uint64(maxTxn))
	}
	go c.runWorker()
	go c.runFastSync()
	return c, nil
}

func scanMaxTxnID(w *wal.WAL) (core.TxnID, error) {
	it := w.Iterator(0)
	defer it.Close()
	var maxID core.TxnID
	for {
		rec, err := it.Next()
		if errors.Is(err, io.EOF) {
			return maxID, nil
		}
		if err != nil {
			return maxID, err
		}
		if rec.HasTxn && rec.TxnID > maxID {
			maxID = rec.TxnID
		}
	}
}

// WAL returns the underlying node-level WAL (used by global checkpointing and
// tests). The committer must be closed before external WAL mutations.
func (c *NodeWALCommitter) WAL() *wal.WAL {
	if c == nil {
		return nil
	}
	return c.w
}

// NextTxnID returns the next automatically assigned transaction id.
func (c *NodeWALCommitter) NextTxnID() core.TxnID {
	if c == nil {
		return 0
	}
	return core.TxnID(c.nextTxnID.Add(1))
}

func (c *NodeWALCommitter) resolveCollection(op *WALCommitOp) error {
	if op.Collection == "" && op.CollectionID != 0 && c.Engine != nil {
		if name, ok := c.Engine.CollectionNameByID(op.CollectionID); ok {
			op.Collection = name
		}
	}
	if op.CollectionID == 0 && op.Collection != "" && c.Engine != nil {
		id, err := c.Engine.CollectionID(op.Collection)
		if err != nil {
			return err
		}
		op.CollectionID = core.CollectionID(id)
	}
	if op.CollectionID == 0 {
		return core.Newf(core.KindValidation, "WAL commit op missing collection id for %q", op.Collection)
	}
	return nil
}

func encodeCommitRecords(txnID core.TxnID, ops []WALCommitOp, c *NodeWALCommitter) ([]*wal.Record, error) {
	records := make([]*wal.Record, 0, len(ops))
	for i := range ops {
		op := ops[i]
		if err := c.resolveCollection(&op); err != nil {
			return nil, err
		}
		if op.DocID == 0 {
			return nil, core.Newf(core.KindValidation, "WAL commit op has DocID 0")
		}
		if op.Deleted && op.Type != wal.RecDelete {
			op.Type = wal.RecDelete
		}
		var body []byte
		switch op.Type {
		case wal.RecInsert:
			body = wal.EncodeInsertPayload(wal.InsertPayload{
				DocID:   op.DocID,
				Version: op.Version,
				Data:    op.Data,
			})
		case wal.RecUpdate:
			post := append([]byte{}, op.Data...)
			pre := op.PreImage
			body = wal.EncodeUpdatePayload(wal.UpdatePayload{
				DocID:     op.DocID,
				Version:   op.Version,
				PreImage:  pre,
				PostImage: post,
			})
		case wal.RecDelete:
			body = wal.EncodeDeletePayload(wal.DeletePayload{DocID: op.DocID, Version: op.Version})
		default:
			return nil, core.Newf(core.KindValidation, "invalid WAL commit op type %d", op.Type)
		}
		records = append(records, &wal.Record{
			TxnID:        txnID,
			CollectionID: op.CollectionID,
			HasTxn:       true,
			Type:         op.Type,
			Payload:      body,
		})
	}
	return records, nil
}

// CommitBatch atomically commits the ops for one transaction as a single
// node-level WAL batch. The transaction's records share txnID and are
// terminated by a RecTxCommit record.
func (c *NodeWALCommitter) CommitBatch(txnID core.TxnID, ops []WALCommitOp, level core.DurabilityLevel) (core.LSN, error) {
	if c == nil {
		return 0, core.Newf(core.KindInternal, "nil node WAL committer")
	}
	if err := level.Validate(); err != nil {
		return 0, err
	}
	if txnID == 0 {
		txnID = core.TxnID(c.nextTxnID.Add(1))
	}
	records, err := encodeCommitRecords(txnID, ops, c)
	if err != nil {
		return 0, err
	}
	req := &nodeCommitRequest{
		txnID:   txnID,
		records: records,
		level:   level,
		done:    make(chan nodeCommitResult, 1),
	}
	c.mu.Lock()
	if c.closed || c.closing {
		c.mu.Unlock()
		return 0, core.Newf(core.KindValidation, "node WAL committer is closed")
	}
	if len(c.queue) >= c.queueCap {
		c.mu.Unlock()
		return 0, core.Newf(core.KindOverloaded, "node WAL commit queue is full")
	}
	c.queue = append(c.queue, req)
	c.mu.Unlock()
	c.signal()
	res := <-req.done
	return res.lsn, res.err
}

// CommitNodeWAL commits a transaction whose Store does not expose node-level
// WAL batching directly (legacy CommitWAL fallback path).
func (c *NodeWALCommitter) CommitNodeWAL(txnID core.TxnID, ops []WALCommitOp, level core.DurabilityLevel) (core.LSN, error) {
	return c.CommitBatch(txnID, ops, level)
}

func (c *NodeWALCommitter) signal() {
	select {
	case c.notify <- struct{}{}:
	default:
	}
}

func (c *NodeWALCommitter) popWait() *nodeCommitRequest {
	for {
		c.mu.Lock()
		if len(c.queue) > 0 {
			r := c.queue[0]
			c.queue[0] = nil
			c.queue = c.queue[1:]
			c.mu.Unlock()
			return r
		}
		if c.closing || c.closed {
			c.mu.Unlock()
			return nil
		}
		c.mu.Unlock()
		select {
		case <-c.notify:
		case <-c.closeCh:
			c.mu.Lock()
			if len(c.queue) > 0 {
				r := c.queue[0]
				c.queue[0] = nil
				c.queue = c.queue[1:]
				c.mu.Unlock()
				return r
			}
			c.mu.Unlock()
			return nil
		}
	}
}

func (c *NodeWALCommitter) popNonStrict() (*nodeCommitRequest, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.queue) == 0 || c.queue[0].level == core.DurabilityStrict {
		return nil, false
	}
	r := c.queue[0]
	c.queue[0] = nil
	c.queue = c.queue[1:]
	return r, true
}

func (c *NodeWALCommitter) runWorker() {
	defer close(c.workerDone)
	for {
		first := c.popWait()
		if first == nil {
			return
		}
		batch := []*nodeCommitRequest{first}
		if first.level != core.DurabilityStrict {
			batch = c.collectBatch(batch)
		}
		c.processBatch(batch)
	}
}

func (c *NodeWALCommitter) collectBatch(batch []*nodeCommitRequest) []*nodeCommitRequest {
	var timer *time.Timer
	var timerC <-chan time.Time
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for len(batch) < c.batchSize {
		if next, ok := c.popNonStrict(); ok {
			batch = append(batch, next)
			continue
		}
		c.mu.Lock()
		strictHead := len(c.queue) > 0 && c.queue[0].level == core.DurabilityStrict
		closing := c.closing || c.closed
		empty := len(c.queue) == 0
		c.mu.Unlock()
		if strictHead || closing {
			break
		}
		if c.maxDelay <= 0 {
			break
		}
		if empty && timer == nil {
			timer = time.NewTimer(c.maxDelay)
			timerC = timer.C
		}
		select {
		case <-c.notify:
			continue
		case <-timerC:
			return batch
		case <-c.closeCh:
			return batch
		}
	}
	return batch
}

func (c *NodeWALCommitter) fault(stage NodeWALStage) error {
	if c.FaultHook == nil {
		return nil
	}
	if err := c.FaultHook(stage); err != nil {
		if _, ok := err.(*core.Error); ok {
			return err
		}
		return core.Wrap(core.KindIO, err, "node WAL fault at %s", stage)
	}
	return nil
}

func (c *NodeWALCommitter) processBatch(batch []*nodeCommitRequest) {
	if len(batch) == 0 {
		return
	}
	c.batches.Add(1)
	if uint64(len(batch)) > c.maxBatchSize.Load() {
		for {
			cur := c.maxBatchSize.Load()
			if uint64(len(batch)) <= cur || c.maxBatchSize.CompareAndSwap(cur, uint64(len(batch))) {
				break
			}
		}
	}
	failAll := func(err error) {
		c.failedBatches.Add(1)
		for _, r := range batch {
			r.done <- nodeCommitResult{err: err}
		}
	}
	if err := c.fault(NodeWALBeforeWrite); err != nil {
		failAll(err)
		return
	}
	c.ioMu.Lock()
	defer c.ioMu.Unlock()
	fail := func(err error) {
		// write/commit records may be partially appended; for the requests
		// that do not have a commit record recovery discards them.
		failAll(err)
	}
	// Phase 1: append all write records for every transaction in the batch.
	for _, req := range batch {
		for _, rec := range req.records {
			if _, err := c.w.Append(rec); err != nil {
				fail(err)
				return
			}
			c.records.Add(1)
		}
	}
	if err := c.fault(NodeWALAfterWriteBeforeCommit); err != nil {
		fail(err)
		return
	}
	if err := c.fault(NodeWALBeforeCommit); err != nil {
		fail(err)
		return
	}
	// Phase 2: append one RecTxCommit record per transaction. A transaction is
	// committable only once its commit record is present.
	commitLSNs := make([]core.LSN, len(batch))
	for i, req := range batch {
		rec := &wal.Record{
			TxnID:   req.txnID,
			HasTxn:  true,
			Type:    wal.RecTxCommit,
			Payload: wal.TxPayload{}.EncodePayload(),
		}
		lsn, err := c.w.Append(rec)
		if err != nil {
			fail(err)
			return
		}
		commitLSNs[i] = lsn
		c.records.Add(1)
	}
	needSync := false
	hasFast := false
	for _, req := range batch {
		switch req.level {
		case core.DurabilityStrict, core.DurabilityBalanced:
			needSync = true
		case core.DurabilityFast:
			hasFast = true
		}
	}
	if err := c.fault(NodeWALBeforeSync); err != nil {
		fail(err)
		return
	}
	if needSync {
		if err := c.w.Sync(); err != nil {
			fail(err)
			return
		}
		c.fsyncs.Add(1)
		c.syncedBatches.Add(1)
	}
	if err := c.fault(NodeWALAfterSync); err != nil {
		fail(err)
		return
	}
	if hasFast && !needSync {
		c.fastMu.Lock()
		c.fastDirty = true
		c.fastMu.Unlock()
	}
	c.commits.Add(uint64(len(batch)))
	for i, req := range batch {
		req.done <- nodeCommitResult{lsn: commitLSNs[i]}
	}
}

func (c *NodeWALCommitter) runFastSync() {
	defer close(c.fastDone)
	ticker := time.NewTicker(c.fastInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			c.fastMu.Lock()
			dirty := c.fastDirty
			c.fastDirty = false
			c.fastMu.Unlock()
			if !dirty {
				continue
			}
			c.ioMu.Lock()
			err := c.w.Sync()
			c.ioMu.Unlock()
			if err != nil {
				c.fastMu.Lock()
				c.fastDirty = true
				c.fastMu.Unlock()
			} else {
				c.fsyncs.Add(1)
			}
		case <-c.fastStop:
			c.fastMu.Lock()
			dirty := c.fastDirty
			c.fastDirty = false
			c.fastMu.Unlock()
			if dirty {
				c.ioMu.Lock()
				_ = c.w.Sync()
				c.ioMu.Unlock()
			}
			return
		}
	}
}

// Close drains queued commits and closes the node WAL.
func (c *NodeWALCommitter) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	if c.closed {
		err := c.closeErr
		c.mu.Unlock()
		return err
	}
	if !c.closing {
		c.closing = true
		close(c.closeCh)
		c.signal()
	}
	c.mu.Unlock()
	<-c.workerDone
	c.fastMu.Lock()
	if !c.fastQuit {
		c.fastQuit = true
		close(c.fastStop)
	}
	c.fastMu.Unlock()
	<-c.fastDone
	c.ioMu.Lock()
	err := c.w.Close()
	c.ioMu.Unlock()
	c.mu.Lock()
	c.closed = true
	c.closeErr = err
	c.mu.Unlock()
	return err
}

// Metrics returns commit/fsync counters.
func (c *NodeWALCommitter) Metrics() NodeWALCommitMetrics {
	if c == nil {
		return NodeWALCommitMetrics{}
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	return NodeWALCommitMetrics{
		Commits:       c.commits.Load(),
		Batches:       c.batches.Load(),
		MaxBatchSize:  c.maxBatchSize.Load(),
		Records:       c.records.Load(),
		SyncedBatches: c.syncedBatches.Load(),
		Fsyncs:        c.fsyncs.Load(),
		FailedBatches: c.failedBatches.Load(),
		Closed:        closed,
	}
}

// --- applying and recovering committed batches ---

// ApplyWALOps applies committed operations to store in order.
func ApplyWALOps(store WALWriteStore, ops []WALCommitOp) error {
	if store == nil {
		return core.Newf(core.KindInternal, "nil WAL apply store")
	}
	for _, op := range ops {
		id := op.DocID
		if op.Type == wal.RecDelete || op.Deleted {
			if _, err := store.DeleteDoc(op.Collection, id, op.Version); err != nil {
				return err
			}
			continue
		}
		data := op.Data
		if op.Type == wal.RecUpdate {
			data = append([]byte{}, op.Data...)
		}
		if _, err := store.PutDoc(op.Collection, &id, data, op.Version); err != nil {
			return err
		}
	}
	return nil
}

// CommitAndApply atomically commits all ops in one node-level WAL batch and
// then applies them to store. If applying fails partway (crash simulation), the
// committed WAL batch remains and Recover/RecoverNodeWAL completes the apply
// atomically on restart.
func (c *NodeWALCommitter) CommitAndApply(store WALWriteStore, txnID core.TxnID, ops []WALCommitOp, level core.DurabilityLevel) (core.LSN, error) {
	if c == nil {
		return 0, core.Newf(core.KindInternal, "nil node WAL committer")
	}
	prepared := make([]WALCommitOp, len(ops))
	copy(prepared, ops)
	for i := range prepared {
		if err := c.resolveCollection(&prepared[i]); err != nil {
			return 0, err
		}
		if prepared[i].Collection == "" {
			return 0, core.Newf(core.KindValidation, "WAL commit op missing collection name for id %d", prepared[i].CollectionID)
		}
		if prepared[i].DocID == 0 {
			if alloc, ok := store.(interface {
				AllocateDocID(string) (core.DocID, error)
			}); ok {
				id, err := alloc.AllocateDocID(prepared[i].Collection)
				if err != nil {
					return 0, err
				}
				prepared[i].DocID = id
			} else {
				return 0, core.Newf(core.KindValidation, "WAL commit op has DocID 0 and store cannot allocate")
			}
		}
	}
	lsn, err := c.CommitBatch(txnID, prepared, level)
	if err != nil {
		return 0, err
	}
	if err := ApplyWALOps(store, prepared); err != nil {
		return lsn, err
	}
	return lsn, nil
}

// NodeRecoveryReport summarizes node-level WAL recovery.
type NodeRecoveryReport struct {
	wal.RecoveryReport
	AppliedRecords  uint64
	SkippedRecords  uint64
	UncommittedTxns uint64
	ScannedLastLSN  core.LSN
	AppliedTxnIDs   []core.TxnID
	Checkpoint      core.LSN
}

// RecoverNodeWAL opens the node WAL at dataDir/wal, discovers committed
// transactions (including standalone non-transactional records), applies them
// idempotently per collection, and checkpoints every collection at the scanned
// WAL head.
func RecoverNodeWAL(dataDir string, engine *storage.DiskEngine, vfs storage.VFS) (NodeRecoveryReport, error) {
	if vfs == nil {
		vfs = storage.DefaultVFS
	}
	w, err := wal.Open(dataDir, wal.Options{VFS: vfs})
	if err != nil {
		return NodeRecoveryReport{}, err
	}
	defer w.Close()
	return recoverWithWAL(w, engine, true)
}

// Recover uses the committer's already-open WAL to replay committed batches.
func (c *NodeWALCommitter) Recover(engine *storage.DiskEngine) (NodeRecoveryReport, error) {
	if c == nil || c.w == nil {
		return NodeRecoveryReport{}, core.Newf(core.KindInternal, "node WAL is not open")
	}
	if engine == nil {
		engine = c.Engine
	}
	return recoverWithWAL(c.w, engine, true)
}

func recoverWithWAL(w *wal.WAL, engine *storage.DiskEngine, flush bool) (NodeRecoveryReport, error) {
	report := NodeRecoveryReport{}
	if w == nil || engine == nil {
		return report, core.Newf(core.KindValidation, "recovery requires WAL and storage engine")
	}
	since := engine.LastCheckpoint()
	report.ScannedLastLSN = since
	it := w.Iterator(since)
	defer it.Close()

	open := make(map[core.TxnID][]*wal.Record)
	var committed []*wal.Record
	for {
		rec, err := it.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return report, err
		}
		if rec.LSN <= since {
			continue
		}
		if report.FirstLSN == 0 || rec.LSN < report.FirstLSN {
			report.FirstLSN = rec.LSN
		}
		if rec.LSN > report.ScannedLastLSN {
			report.ScannedLastLSN = rec.LSN
		}
		report.LastLSN = rec.LSN
		if !rec.HasTxn {
			committed = append(committed, rec)
			continue
		}
		switch rec.Type {
		case wal.RecTxCommit:
			committed = append(committed, open[rec.TxnID]...)
			delete(open, rec.TxnID)
			report.ReplayedTxns++
			report.AppliedTxnIDs = append(report.AppliedTxnIDs, rec.TxnID)
		case wal.RecTxAbort:
			delete(open, rec.TxnID)
		default:
			open[rec.TxnID] = append(open[rec.TxnID], rec)
		}
	}
	report.UncommittedTxns = uint64(len(open))
	sort.Slice(committed, func(i, j int) bool { return committed[i].LSN < committed[j].LSN })

	checkpoints := engine.CollectionCheckpoints()
	applied := uint64(0)
	skipped := uint64(0)
	for _, rec := range committed {
		switch rec.Type {
		case wal.RecInsert, wal.RecUpdate, wal.RecDelete:
		default:
			skipped++
			continue
		}
		coll, ok := engine.CollectionNameByID(rec.CollectionID)
		if !ok {
			skipped++
			continue
		}
		if cp, ok := checkpoints[coll]; ok && rec.LSN <= cp {
			skipped++
			continue
		}
		didApply, err := applyWALRecord(engine, coll, rec)
		if err != nil {
			return report, err
		}
		if didApply {
			applied++
			checkpoints[coll] = max(checkpoints[coll], rec.LSN)
		} else {
			skipped++
		}
	}
	report.AppliedRecords = applied
	report.SkippedRecords = skipped
	report.RecoveryReport.ReplayedRecords = applied
	if flush && report.ScannedLastLSN > since {
		if err := engine.FlushUpTo(report.ScannedLastLSN); err != nil {
			return report, err
		}
	}
	report.Checkpoint = engine.LastCheckpoint()
	return report, nil
}

func applyWALRecord(engine *storage.DiskEngine, coll string, rec *wal.Record) (bool, error) {
	switch rec.Type {
	case wal.RecInsert:
		p, err := wal.DecodeInsertPayload(rec.Payload)
		if err != nil {
			return false, err
		}
		return applyReplayPut(engine, coll, p.DocID, p.Version, p.Data)
	case wal.RecUpdate:
		p, err := wal.DecodeUpdatePayload(rec.Payload)
		if err != nil {
			return false, err
		}
		return applyReplayPut(engine, coll, p.DocID, p.Version, p.PostImage)
	case wal.RecDelete:
		p, err := wal.DecodeDeletePayload(rec.Payload)
		if err != nil {
			return false, err
		}
		return applyReplayDelete(engine, coll, p.DocID, p.Version)
	default:
		return false, nil
	}
}

func applyReplayPut(engine *storage.DiskEngine, coll string, id core.DocID, version uint64, data []byte) (bool, error) {
	cur, ok, err := engine.GetDoc(coll, id, storage.SnapshotTS(math.MaxUint64))
	if err != nil {
		return false, err
	}
	if ok {
		if cur.Version > version {
			return false, nil
		}
		if cur.Version == version && !cur.Deleted && bytes.Equal(cur.Bytes, data) {
			return false, nil
		}
	}
	if _, err := engine.PutDoc(coll, &id, data, version); err != nil {
		return false, err
	}
	return true, nil
}

func applyReplayDelete(engine *storage.DiskEngine, coll string, id core.DocID, version uint64) (bool, error) {
	cur, ok, err := engine.GetDoc(coll, id, storage.SnapshotTS(math.MaxUint64))
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}
	if cur.Version > version {
		return false, nil
	}
	if cur.Deleted && cur.Version >= version {
		return false, nil
	}
	if _, err := engine.DeleteDoc(coll, id, version); err != nil {
		return false, err
	}
	return true, nil
}

// --- global checkpoint coordination (M1-25) ---

// GlobalCheckpointer coordinates a node-level checkpoint across all
// collections: capture the global LSN, flush/fsync every collection, persist
// each collection manifest checkpoint atomically, and delete WAL segments only
// through the minimum checkpoint across all collection manifests.
type GlobalCheckpointer struct {
	Engine *storage.DiskEngine
	WAL    *wal.WAL
	// FaultHook can inject failures at checkpoint boundaries in tests.
	FaultHook func(string) error
}

func (g *GlobalCheckpointer) fault(stage string) error {
	if g == nil || g.FaultHook == nil {
		return nil
	}
	if err := g.FaultHook(stage); err != nil {
		if _, ok := err.(*core.Error); ok {
			return err
		}
		return core.Wrap(core.KindIO, err, "global checkpoint fault at %s", stage)
	}
	return nil
}

// Checkpoint flushes every collection up to target (or the current WAL head
// when target == 0) and prunes covered WAL segments. If a collection fails to
// flush, no segment is deleted and the lagging minimum checkpoint is returned.
func (g *GlobalCheckpointer) Checkpoint(target core.LSN) (core.LSN, error) {
	if g == nil || g.Engine == nil || g.WAL == nil {
		return 0, core.Newf(core.KindValidation, "global checkpoint requires engine and WAL")
	}
	if target == 0 {
		target = g.WAL.LastLSN()
	}
	if target == 0 {
		return g.Engine.MinCollectionCheckpoint(), nil
	}
	if err := g.fault("before_flush"); err != nil {
		return g.Engine.MinCollectionCheckpoint(), err
	}
	if err := g.Engine.FlushUpTo(target); err != nil {
		return g.Engine.MinCollectionCheckpoint(), err
	}
	if err := g.fault("after_flush"); err != nil {
		return g.Engine.MinCollectionCheckpoint(), err
	}
	safe := g.Engine.MinCollectionCheckpoint()
	if safe == 0 {
		return 0, nil
	}
	if err := g.fault("before_delete"); err != nil {
		return safe, err
	}
	if err := g.WAL.DeleteThrough(safe); err != nil {
		return safe, err
	}
	if err := g.fault("after_delete"); err != nil {
		return safe, err
	}
	return safe, nil
}

// Prune deletes WAL segments covered by every collection manifest checkpoint
// without performing a flush. It is used by mixed-lag tests and offline
// maintenance to prove lagging collections retain their segments.
func (g *GlobalCheckpointer) Prune() (core.LSN, error) {
	if g == nil || g.Engine == nil || g.WAL == nil {
		return 0, core.Newf(core.KindValidation, "WAL prune requires engine and WAL")
	}
	safe := g.Engine.MinCollectionCheckpoint()
	if safe == 0 {
		return 0, nil
	}
	if err := g.WAL.DeleteThrough(safe); err != nil {
		return safe, err
	}
	return safe, nil
}

// PruneNodeWAL is the package-level helper for pruning covered WAL segments.
func PruneNodeWAL(engine *storage.DiskEngine, w *wal.WAL) (core.LSN, error) {
	return (&GlobalCheckpointer{Engine: engine, WAL: w}).Prune()
}

// --- TxnManager integration ---

// CommitNodeWAL commits tx atomically across all touched collections using the
// node-level WAL batch committer and applies the writes to the transaction
// manager's store. The transaction is all-or-nothing across collections even
// across crash points because the WAL batch has one commit record and recovery
// replays it atomically.
func (m *TxnManager) CommitNodeWAL(tx *Transaction, c *NodeWALCommitter, wc ...interface{}) error {
	if tx == nil || tx.State != StateActive {
		return core.Newf(core.KindConflict, "transaction not active")
	}
	if c == nil {
		return core.Newf(core.KindInternal, "nil node WAL committer")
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
	if err := m.checkSnapshot(tx); err != nil {
		m.Abort(tx)
		return err
	}
	m.seqMu.Lock()
	defer m.seqMu.Unlock()
	if err := m.validateCommitConflicts(tx); err != nil {
		m.Abort(tx)
		return err
	}
	if m.occ != nil {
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
			m.Abort(tx)
			return err
		}
	}
	ts := CommitTS(m.latestCommit()) + 1
	if ts == 0 {
		ts = 1
	}
	level := wconcern.DurabilityLevel()
	ops := make([]WALCommitOp, 0, len(tx.Writes))
	for i := range tx.Writes {
		w := &tx.Writes[i]
		id := w.id
		if id == 0 {
			if c.Engine != nil {
				nid, err := c.Engine.AllocateDocID(w.coll)
				if err != nil {
					m.Abort(tx)
					return err
				}
				id = nid
				w.id = nid
			}
		}
		typ := wal.RecInsert
		if w.deleted {
			typ = wal.RecDelete
		} else if !w.insert && w.baseVersion != 0 {
			typ = wal.RecUpdate
		}
		ops = append(ops, WALCommitOp{
			Collection: w.coll,
			Type:       typ,
			DocID:      id,
			Version:    uint64(ts),
			Data:       append([]byte(nil), w.data...),
		})
	}
	if len(ops) > 0 {
		if _, err := c.CommitAndApply(m.store, tx.ID, ops, level); err != nil {
			m.Abort(tx)
			return err
		}
	}
	var hookErr error
	for _, h := range m.hooks {
		if hookErr = h.OnCommit(tx); hookErr != nil {
			break
		}
	}
	m.setLatest(ts)
	m.snapshots.AdvanceCommit(ts)
	tx.State = StateCommitted
	if m.locks != nil {
		m.locks.ReleaseAll(tx.ID)
	}
	m.snapshots.Release(tx.Snapshot.Handle)
	return hookErr
}
