package server

import (
	"context"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

// walCommitPending is one record submitted to the group commit queue.
type walCommitPending struct {
	rec  *wal.Record
	done chan walCommitResult
}

type walCommitResult struct {
	lsn core.LSN
	err error
}

func (p *walCommitPending) wait(ctx context.Context) (core.LSN, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case res := <-p.done:
		return res.lsn, res.err
	case <-ctx.Done():
		return 0, core.Wrap(core.KindTimeout, ctx.Err(), "wal commit canceled")
	}
}

// walCommitGroup is a single-appender group commit queue. All WAL appends are
// serialized through one worker; concurrent writers are acknowledged together
// after a single Sync (balanced/strict), or after the append (fast).
type walCommitGroup struct {
	w       *wal.WAL
	fast    bool
	strict  bool
	maxSize int

	mu     sync.Mutex
	queue  []*walCommitPending
	notify chan struct{}
	closed bool
	err    error
	done   chan struct{}
}

func newWalCommitGroup(w *wal.WAL, fast, strict bool) *walCommitGroup {
	g := &walCommitGroup{
		w:       w,
		fast:    fast,
		strict:  strict,
		maxSize: 1024,
		notify:  make(chan struct{}, 1),
		done:    make(chan struct{}),
	}
	if strict {
		g.maxSize = 1
	}
	go g.run()
	return g
}

func (g *walCommitGroup) signal() {
	select {
	case g.notify <- struct{}{}:
	default:
	}
}

func (g *walCommitGroup) submit(rec *wal.Record) (*walCommitPending, error) {
	pending, err := g.submitBatch([]*wal.Record{rec})
	if err != nil {
		return nil, err
	}
	return pending[0], nil
}

// submitBatch enqueues a group of records at once (used by batched write
// commands so a large InsertMany does not pay a queue handoff per document).
func (g *walCommitGroup) submitBatch(records []*wal.Record) ([]*walCommitPending, error) {
	if len(records) == 0 {
		return nil, nil
	}
	g.mu.Lock()
	if g.err != nil {
		err := g.err
		g.mu.Unlock()
		return nil, err
	}
	if g.closed {
		g.mu.Unlock()
		return nil, core.Newf(core.KindValidation, "wal group committer is closed")
	}
	if len(g.queue)+len(records) > 65536 {
		g.mu.Unlock()
		return nil, core.Newf(core.KindOverloaded, "wal group commit queue is full")
	}
	pending := make([]*walCommitPending, len(records))
	for i, rec := range records {
		p := &walCommitPending{rec: rec, done: make(chan walCommitResult, 1)}
		pending[i] = p
		g.queue = append(g.queue, p)
	}
	g.mu.Unlock()
	g.signal()
	return pending, nil
}

func (g *walCommitGroup) run() {
	defer close(g.done)
	for {
		g.mu.Lock()
		for len(g.queue) == 0 && !g.closed {
			g.mu.Unlock()
			<-g.notify
			g.mu.Lock()
		}
		if len(g.queue) == 0 && g.closed {
			g.mu.Unlock()
			return
		}
		n := len(g.queue)
		if n > g.maxSize {
			n = g.maxSize
		}
		batch := make([]*walCommitPending, n)
		copy(batch, g.queue[:n])
		for i := 0; i < n; i++ {
			g.queue[i] = nil
		}
		g.queue = g.queue[n:]
		if len(g.queue) == 0 {
			g.queue = g.queue[:0]
		}
		g.mu.Unlock()
		if !g.fast && len(batch) < g.maxSize {
			// Brief coalescing window so concurrent balanced commits share one
			// WAL fsync. Sequential c=1 writes pay only this small delay.
			time.Sleep(500 * time.Microsecond)
			g.mu.Lock()
			extra := min(g.maxSize-len(batch), len(g.queue))
			if extra > 0 {
				batch = append(batch, g.queue[:extra]...)
				for i := 0; i < extra; i++ {
					g.queue[i] = nil
				}
				g.queue = g.queue[extra:]
				if len(g.queue) == 0 {
					g.queue = g.queue[:0]
				}
			}
			g.mu.Unlock()
		}
		g.process(batch)
	}
}

func (g *walCommitGroup) process(batch []*walCommitPending) {
	recs := make([]*wal.Record, len(batch))
	for i, p := range batch {
		recs[i] = p.rec
	}
	lsns, appendErr := g.w.AppendBatch(recs)
	var syncErr error
	if appendErr == nil && !g.fast {
		syncErr = g.w.Sync()
	}
	err := appendErr
	if err == nil {
		err = syncErr
	}
	if err != nil {
		g.mu.Lock()
		if g.err == nil {
			g.err = err
		}
		g.mu.Unlock()
	}
	for i, p := range batch {
		lsn := lsns[i]
		if err != nil {
			lsn = 0
		}
		p.done <- walCommitResult{lsn: lsn, err: err}
	}
}

// close drains all queued commits and stops the worker.
func (g *walCommitGroup) close() error {
	g.mu.Lock()
	if !g.closed {
		g.closed = true
	}
	g.mu.Unlock()
	g.signal()
	<-g.done
	g.mu.Lock()
	err := g.err
	g.mu.Unlock()
	return err
}

// walWriteBatch collects the WAL records of one write command so a batched
// insert submits them together (one group-commit enqueue) and waits for
// durability once before replying.
type walWriteBatch struct {
	mu      sync.Mutex
	node    *Node
	records []*wal.Record
}

type walBatchCtxKey struct{}

func withWalWriteBatch(ctx context.Context, node *Node) (context.Context, *walWriteBatch) {
	b := &walWriteBatch{node: node}
	return context.WithValue(ctx, walBatchCtxKey{}, b), b
}

func walBatchFromContext(ctx context.Context) *walWriteBatch {
	if ctx == nil {
		return nil
	}
	b, _ := ctx.Value(walBatchCtxKey{}).(*walWriteBatch)
	return b
}

func (b *walWriteBatch) add(rec *wal.Record) {
	if rec == nil {
		return
	}
	b.mu.Lock()
	b.records = append(b.records, rec)
	b.mu.Unlock()
}

func (b *walWriteBatch) waitDurable(ctx context.Context) error {
	pending, err := b.submit(ctx)
	if err != nil {
		return err
	}
	return waitWalPending(ctx, b.node, pending)
}

// submit enqueues all batched records into the WAL group-commit queue without
// waiting for durability. Keeping enqueue separate lets transaction commits
// preserve WAL ordering while releasing their apply lock before the fsync wait
// so concurrent sessions share one group commit.
func (b *walWriteBatch) submit(ctx context.Context) ([]*walCommitPending, error) {
	b.mu.Lock()
	recs := b.records
	b.records = nil
	b.mu.Unlock()
	if len(recs) == 0 {
		return nil, nil
	}
	n := b.node
	if n == nil {
		return nil, core.Newf(core.KindInternal, "wal write batch has no node")
	}
	n.ddlMu.RLock()
	g := n.walGroup
	if g == nil {
		n.ddlMu.RUnlock()
		if n.walErr != nil {
			return nil, n.walErr
		}
		return nil, core.Newf(core.KindInternal, "node WAL is not open")
	}
	pending, err := g.submitBatch(recs)
	n.ddlMu.RUnlock()
	if err != nil {
		return nil, err
	}
	return pending, nil
}

func waitWalPending(ctx context.Context, n *Node, pending []*walCommitPending) error {
	if len(pending) == 0 {
		return nil
	}
	var firstErr error
	for _, p := range pending {
		lsn, werr := p.wait(ctx)
		if werr != nil && firstErr == nil {
			firstErr = werr
		}
		if lsn > 0 && n != nil {
			for {
				cur := n.lastLSN.Load()
				if uint64(lsn) <= cur || n.lastLSN.CompareAndSwap(cur, uint64(lsn)) {
					break
				}
			}
		}
	}
	return firstErr
}
