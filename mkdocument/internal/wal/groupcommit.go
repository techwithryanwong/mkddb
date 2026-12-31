package wal

import (
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// LogWriter is the append-only WAL sink used by the group committer (and by
// recovery/checkpoint tests). Append receives a complete frame as produced by
// Record.EncodeFrame (or rebuilt by GroupCommitter with the assigned LSN).
// Implementations need not be goroutine-safe: the committer serializes all
// Append/Sync calls through its write mutex.
type LogWriter interface {
	Append(frame []byte) error
	Sync() error
	Size() int64
}

// BatchConfig tunes group commit batching.
type BatchConfig struct {
	MaxBatchRecords int
	MaxDelay        time.Duration
	// QueueSize bounds the number of pending commit requests. Requests that
	// arrive when the queue is full fail immediately with core.KindOverloaded.
	// <= 0 selects the default (4096).
	QueueSize int
	// FastSyncInterval controls how often Fast durability commits are fsynced
	// in the background. <= 0 selects the default (10ms).
	FastSyncInterval time.Duration
}

// DefaultBatchConfig returns sensible batching defaults.
func DefaultBatchConfig() BatchConfig {
	return BatchConfig{MaxBatchRecords: 256, MaxDelay: 2 * time.Millisecond}
}

const (
	defaultGroupQueueSize   = 4096
	defaultFastSyncInterval = 10 * time.Millisecond
)

// GroupCommitter coalesces concurrent commits behind a single worker that
// writes the batch with one Append per request and fsyncs once per batch, then
// wakes all waiters.
//
// Durability semantics:
//   - Strict: batch of exactly 1, write then fsync before acknowledging.
//   - Balanced: coalesce up to MaxBatchRecords or MaxDelay, write then fsync
//     once before acknowledging the whole batch.
//   - Fast: acknowledge after the write; a background syncer fsyncs ~10ms later
//     (coalescing bursts). Bounded loss window matches Config.DurabilityFast.
//   - Ephemeral: acknowledge after the write, never fsync.
//
// LSNs are assigned in enqueue order and frames are written in that same order
// by the single worker, so commit order always matches LSN order.
type GroupCommitter struct {
	Config BatchConfig
	// Writer is the injected LogWriter. Tests may assign it before the first
	// Commit or use SetWriter. Log is an optional fallback name kept for
	// callers that prefer it.
	Writer LogWriter
	Log    LogWriter

	maxBatchRecords  int
	maxDelay         time.Duration
	queueCap         int
	fastSyncInterval time.Duration

	mu            sync.Mutex
	queue         []*commitReq
	closed        bool
	closing       bool
	activeCommits int
	closeDone     chan struct{}
	closeErr      error
	nextLSN       core.LSN

	notify     chan struct{}
	workerDone chan struct{}

	writeMu sync.Mutex

	fastMu       sync.Mutex
	fastDirty    bool
	fastLastErr  error
	fastDirtyCh  chan struct{}
	stopFastCh   chan struct{}
	fastDone     chan struct{}
	fastStopping bool

	commits       atomic.Uint64
	batches       atomic.Uint64
	framesWritten atomic.Uint64
	bytesWritten  atomic.Uint64
	fsyncs        atomic.Uint64
	fsyncErrors   atomic.Uint64
	fsyncNanos    atomic.Uint64
	fastSyncs     atomic.Uint64
	rejected      atomic.Uint64
	maxBatchSize  atomic.Uint64
}

type commitReq struct {
	frame []byte
	lsn   core.LSN
	level core.DurabilityLevel
	done  chan commitResult
}

type commitResult struct {
	lsn core.LSN
	err error
}

// GroupCommitMetrics is a snapshot of group commit counters.
type GroupCommitMetrics struct {
	Commits       uint64
	Batches       uint64
	MaxBatchSize  uint64
	FramesWritten uint64
	BytesWritten  uint64
	Fsyncs        uint64
	FsyncErrors   uint64
	FsyncNanos    uint64
	FastSyncs     uint64
	QueueDepth    int
	QueueCapacity int
	Rejected      uint64
	NextLSN       core.LSN
	Closed        bool
}

// NewGroupCommitter creates a committer and starts its worker and background
// fast-sync goroutines. When a LogWriter is supplied it is used as the sink;
// otherwise an internal in-memory writer records frames so the committer is
// usable without external WAL files (useful for unit tests and dry runs).
func NewGroupCommitter(cfg BatchConfig, writers ...LogWriter) *GroupCommitter {
	if cfg.MaxBatchRecords <= 0 && cfg.MaxDelay == 0 && cfg.QueueSize == 0 && cfg.FastSyncInterval == 0 {
		cfg = DefaultBatchConfig()
	}
	if cfg.MaxBatchRecords <= 0 {
		cfg.MaxBatchRecords = DefaultBatchConfig().MaxBatchRecords
	}
	if cfg.MaxDelay < 0 {
		cfg.MaxDelay = 0
	}
	qcap := cfg.QueueSize
	if qcap <= 0 {
		qcap = defaultGroupQueueSize
	}
	fastInterval := cfg.FastSyncInterval
	if fastInterval <= 0 {
		fastInterval = defaultFastSyncInterval
	}
	writer := LogWriter(newMemoryLogWriter())
	if len(writers) > 0 && writers[0] != nil {
		writer = writers[0]
	}
	g := &GroupCommitter{
		Config:           cfg,
		Writer:           writer,
		maxBatchRecords:  cfg.MaxBatchRecords,
		maxDelay:         cfg.MaxDelay,
		queueCap:         qcap,
		fastSyncInterval: fastInterval,
		closeDone:        make(chan struct{}),
		notify:           make(chan struct{}, 1),
		workerDone:       make(chan struct{}),
		fastDirtyCh:      make(chan struct{}, 1),
		stopFastCh:       make(chan struct{}),
		fastDone:         make(chan struct{}),
	}
	go g.run()
	go g.syncLoop()
	return g
}

// NewGroupCommitterWithWriter is a named constructor for the injected-writer
// form.
func NewGroupCommitterWithWriter(cfg BatchConfig, w LogWriter) *GroupCommitter {
	return NewGroupCommitter(cfg, w)
}

// SetWriter replaces the LogWriter used for subsequent batches. Safe for
// concurrent use.
func (g *GroupCommitter) SetWriter(w LogWriter) {
	if g == nil {
		return
	}
	if w == nil {
		w = newMemoryLogWriter()
	}
	g.mu.Lock()
	g.Writer = w
	g.mu.Unlock()
}

// SetLogWriter is an alias for SetWriter.
func (g *GroupCommitter) SetLogWriter(w LogWriter) { g.SetWriter(w) }

func (g *GroupCommitter) currentWriter() LogWriter {
	g.mu.Lock()
	w := g.Writer
	if w == nil {
		w = g.Log
	}
	if w == nil {
		w = newMemoryLogWriter()
		g.Writer = w
	}
	g.mu.Unlock()
	return w
}

// Commit enqueues a commit payload and blocks until it is durable per level.
//
// payload may be either a complete WAL frame produced by Record.EncodeFrame
// or the raw frame payload (common header + type body). The committer assigns
// the next LSN in enqueue order, rebuilds the frame with that LSN and the
// CRC32C checksum, and hands the frame to the LogWriter.
func (g *GroupCommitter) Commit(payload []byte, level core.DurabilityLevel) (core.LSN, error) {
	if g == nil {
		return 0, core.Newf(core.KindInternal, "nil group committer")
	}
	if err := level.Validate(); err != nil {
		return 0, err
	}
	if len(payload) > MaxFramePayload+FrameHeaderSize {
		return 0, core.Newf(core.KindValidation, "WAL payload %d exceeds maximum frame payload %d", len(payload), MaxFramePayload)
	}
	body := framePayloadOf(payload)
	if len(body) > MaxFramePayload {
		return 0, core.Newf(core.KindValidation, "WAL frame payload %d exceeds maximum %d", len(body), MaxFramePayload)
	}
	frame, err := encodeFrameForLSN(0, body)
	if err != nil {
		return 0, err
	}

	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return 0, core.Newf(core.KindValidation, "group committer is closed")
	}
	if len(g.queue) >= g.queueCap {
		g.rejected.Add(1)
		g.mu.Unlock()
		return 0, core.Newf(core.KindOverloaded, "group commit queue is full (capacity %d)", g.queueCap)
	}
	g.nextLSN++
	lsn := g.nextLSN
	// Patch the frame's LSN and checksum now, under the enrollment lock, so LSN
	// assignment order and frame content order are identical.
	binary.LittleEndian.PutUint64(frame[4:12], uint64(lsn))
	binary.LittleEndian.PutUint32(frame[12:16], checksumPayload(lsn, frame[FrameHeaderSize:]))
	req := &commitReq{
		frame: frame,
		lsn:   lsn,
		level: level,
		done:  make(chan commitResult, 1),
	}
	g.queue = append(g.queue, req)
	g.mu.Unlock()
	g.signal()
	res := <-req.done
	return res.lsn, res.err
}

// framePayloadOf extracts the payload bytes (bytes after the 16-byte frame
// header) when payload is already a complete WAL frame, otherwise treats the
// input as the frame payload itself.
func framePayloadOf(payload []byte) []byte {
	if len(payload) >= FrameHeaderSize+recordCommonHeaderSize {
		plen := int(binary.LittleEndian.Uint32(payload[0:4]))
		if plen == len(payload)-FrameHeaderSize && plen >= recordCommonHeaderSize && plen <= MaxFramePayload {
			body := payload[FrameHeaderSize:]
			lsn := core.LSN(binary.LittleEndian.Uint64(payload[4:12]))
			if typ := body[0]; typ <= byte(RecCheckpoint) &&
				checksumPayload(lsn, body) == binary.LittleEndian.Uint32(payload[12:16]) {
				return body
			}
		}
	}
	return payload
}

// encodeFrameForLSN wraps body as a WAL frame carrying lsn. The caller patches
// the real LSN/checksum later when enqueueing.
func encodeFrameForLSN(lsn core.LSN, body []byte) ([]byte, error) {
	if len(body) > MaxFramePayload {
		return nil, core.Newf(core.KindValidation, "WAL frame payload %d exceeds maximum %d", len(body), MaxFramePayload)
	}
	frame := make([]byte, FrameHeaderSize+len(body))
	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(body)))
	binary.LittleEndian.PutUint64(frame[4:12], uint64(lsn))
	copy(frame[FrameHeaderSize:], body)
	binary.LittleEndian.PutUint32(frame[12:16], checksumPayload(lsn, body))
	return frame, nil
}

func (g *GroupCommitter) signal() {
	select {
	case g.notify <- struct{}{}:
	default:
	}
}

func (g *GroupCommitter) popWait() *commitReq {
	for {
		g.mu.Lock()
		if len(g.queue) > 0 {
			r := g.queue[0]
			g.queue[0] = nil
			g.queue = g.queue[1:]
			g.mu.Unlock()
			return r
		}
		if g.closed {
			g.mu.Unlock()
			return nil
		}
		if g.closing && len(g.queue) == 0 {
			g.mu.Unlock()
			return nil
		}
		g.mu.Unlock()
		<-g.notify
	}
}

// popNonStrict removes and returns the head request if it is not Strict.
func (g *GroupCommitter) popNonStrict() (*commitReq, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.queue) == 0 || g.queue[0].level == core.DurabilityStrict {
		return nil, false
	}
	r := g.queue[0]
	g.queue[0] = nil
	g.queue = g.queue[1:]
	return r, true
}

func (g *GroupCommitter) headIsStrict() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.queue) > 0 && g.queue[0].level == core.DurabilityStrict
}

func (g *GroupCommitter) isClosed() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closed
}

func (g *GroupCommitter) run() {
	defer close(g.workerDone)
	for {
		first := g.popWait()
		if first == nil {
			return
		}
		batch := make([]*commitReq, 0, g.maxBatchRecords)
		batch = append(batch, first)
		if first.level != core.DurabilityStrict {
			batch = g.collectBatch(batch)
		}
		g.processBatch(batch)
	}
}

func (g *GroupCommitter) collectBatch(batch []*commitReq) []*commitReq {
	maxBatch := g.maxBatchRecords
	if maxBatch <= 0 {
		maxBatch = 1
	}
	var timer *time.Timer
	var timerC <-chan time.Time
	startTimer := func() {
		if g.maxDelay <= 0 || timer != nil {
			return
		}
		timer = time.NewTimer(g.maxDelay)
		timerC = timer.C
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for len(batch) < maxBatch {
		if next, ok := g.popNonStrict(); ok {
			batch = append(batch, next)
			continue
		}
		if g.headIsStrict() {
			break
		}
		if g.isClosed() {
			break
		}
		if g.maxDelay <= 0 {
			break
		}
		startTimer()
		select {
		case <-g.notify:
			continue
		case <-timerC:
			return batch
		}
	}
	return batch
}

func (g *GroupCommitter) processBatch(batch []*commitReq) {
	if len(batch) == 0 {
		return
	}
	w := g.currentWriter()

	needSync := false
	hasFast := false
	for _, r := range batch {
		switch r.level {
		case core.DurabilityStrict, core.DurabilityBalanced:
			needSync = true
		case core.DurabilityFast:
			hasFast = true
		}
	}

	var (
		appendErr  error
		appended   int
		bytesOut   int64
		syncErr    error
		syncStart  time.Time
		syncDur    time.Duration
		syncCalled bool
	)

	g.writeMu.Lock()
	for _, r := range batch {
		if err := w.Append(r.frame); err != nil {
			appendErr = err
			break
		}
		appended++
		bytesOut += int64(len(r.frame))
	}
	if appendErr == nil && needSync {
		syncCalled = true
		syncStart = time.Now()
		syncErr = w.Sync()
		syncDur = time.Since(syncStart)
	}
	g.writeMu.Unlock()

	// Metrics.
	g.commits.Add(uint64(len(batch)))
	g.batches.Add(1)
	if uint64(len(batch)) > g.maxBatchSize.Load() {
		// Best-effort max tracking; benign races can lower the observed max.
		for {
			cur := g.maxBatchSize.Load()
			if uint64(len(batch)) <= cur || g.maxBatchSize.CompareAndSwap(cur, uint64(len(batch))) {
				break
			}
		}
	}
	if appended > 0 {
		g.framesWritten.Add(uint64(appended))
		g.bytesWritten.Add(uint64(bytesOut))
	}
	if syncCalled {
		g.fsyncNanos.Add(uint64(syncDur))
		if syncErr != nil {
			g.fsyncErrors.Add(1)
		} else {
			g.fsyncs.Add(1)
		}
	}

	err := appendErr
	if err == nil {
		err = syncErr
	}

	// If a Fast batch was acknowledged after write (no sync performed), mark
	// the writer dirty so the background syncer flushes it shortly.
	if hasFast && err == nil && !needSync {
		g.fastMu.Lock()
		g.fastDirty = true
		g.fastMu.Unlock()
		select {
		case g.fastDirtyCh <- struct{}{}:
		default:
		}
	}

	for _, r := range batch {
		r.done <- commitResult{lsn: r.lsn, err: err}
	}
}

func (g *GroupCommitter) syncLoop() {
	defer close(g.fastDone)
	for {
		select {
		case <-g.fastDirtyCh:
			timer := time.NewTimer(g.fastSyncInterval)
			select {
			case <-timer.C:
				g.doFastSync()
			case <-g.stopFastCh:
				timer.Stop()
				g.doFastSync()
				return
			}
		case <-g.stopFastCh:
			g.doFastSync()
			return
		}
	}
}

func (g *GroupCommitter) doFastSync() {
	g.fastMu.Lock()
	if !g.fastDirty {
		g.fastMu.Unlock()
		return
	}
	g.fastDirty = false
	g.fastMu.Unlock()

	w := g.currentWriter()
	g.writeMu.Lock()
	start := time.Now()
	err := w.Sync()
	dur := time.Since(start)
	g.writeMu.Unlock()
	g.fsyncNanos.Add(uint64(dur))
	if err != nil {
		g.fsyncErrors.Add(1)
		g.fastMu.Lock()
		g.fastDirty = true
		g.fastLastErr = err
		g.fastMu.Unlock()
		// Retry on the next interval; re-arm the dirty signal.
		select {
		case g.fastDirtyCh <- struct{}{}:
		default:
		}
		return
	}
	g.fsyncs.Add(1)
	g.fastSyncs.Add(1)
	g.fastMu.Lock()
	g.fastLastErr = nil
	g.fastMu.Unlock()
}

// Close drains all queued commits, stops the workers, and performs a final
// background fsync if a Fast commit was left dirty.
func (g *GroupCommitter) Close() error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	if g.closed {
		done := g.closeDone
		g.mu.Unlock()
		<-done
		g.mu.Lock()
		err := g.closeErr
		g.mu.Unlock()
		return err
	}
	if g.closing {
		// already closing; wait for completion
		done := g.closeDone
		g.mu.Unlock()
		<-done
		g.mu.Lock()
		err := g.closeErr
		g.mu.Unlock()
		return err
	}
	g.closing = true
	g.mu.Unlock()
	g.signal()

	<-g.workerDone
	close(g.stopFastCh)
	<-g.fastDone

	g.fastMu.Lock()
	err := g.fastLastErr
	g.fastMu.Unlock()

	g.mu.Lock()
	g.closed = true
	g.closeErr = err
	g.mu.Unlock()
	close(g.closeDone)
	return err
}

// Metrics returns a snapshot of group commit counters.
func (g *GroupCommitter) Metrics() GroupCommitMetrics {
	if g == nil {
		return GroupCommitMetrics{}
	}
	g.mu.Lock()
	depth := len(g.queue)
	next := g.nextLSN
	closed := g.closed
	g.mu.Unlock()
	return GroupCommitMetrics{
		Commits:       g.commits.Load(),
		Batches:       g.batches.Load(),
		MaxBatchSize:  g.maxBatchSize.Load(),
		FramesWritten: g.framesWritten.Load(),
		BytesWritten:  g.bytesWritten.Load(),
		Fsyncs:        g.fsyncs.Load(),
		FsyncErrors:   g.fsyncErrors.Load(),
		FsyncNanos:    g.fsyncNanos.Load(),
		FastSyncs:     g.fastSyncs.Load(),
		QueueDepth:    depth,
		QueueCapacity: g.queueCap,
		Rejected:      g.rejected.Load(),
		NextLSN:       next,
		Closed:        closed,
	}
}

// QueueLen returns the number of requests currently waiting in the queue.
func (g *GroupCommitter) QueueLen() int {
	if g == nil {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.queue)
}

// LastAssignedLSN returns the highest LSN assigned so far (0 before any
// commit).
func (g *GroupCommitter) LastAssignedLSN() core.LSN {
	if g == nil {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.nextLSN
}

// memoryLogWriter is the default in-memory sink: it keeps byte/frame counters
// but does not retain frame bodies, so it stays bounded for dry runs/tests.
type memoryLogWriter struct {
	size   atomic.Int64
	frames atomic.Uint64
	syncs  atomic.Uint64
}

func newMemoryLogWriter() *memoryLogWriter { return &memoryLogWriter{} }

func (m *memoryLogWriter) Append(frame []byte) error {
	m.size.Add(int64(len(frame)))
	m.frames.Add(1)
	return nil
}

func (m *memoryLogWriter) Sync() error {
	m.syncs.Add(1)
	return nil
}

func (m *memoryLogWriter) Size() int64 { return m.size.Load() }
