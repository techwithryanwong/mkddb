package server

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/protocol"
)

// CommandPoolConfig configures the server-side active-command admission pool
// (task M5-16, audit G11-connection-pooling). Client-side pooling is handled by
// official MongoDB drivers (D24); this bounds concurrently executing commands
// per server/listener and queues excess requests with a timeout, mirroring the
// existing mkddb mysqlwire ConfigurePool pattern.
type CommandPoolConfig struct {
	MaxActive int           // <= 0 disables admission limiting
	MaxWait   time.Duration // 0 means fail immediately when full
}

// CommandPool is a bounded active-command admission pool.
type CommandPool struct {
	slots    chan struct{}
	maxWait  time.Duration
	active   atomic.Int64
	queued   atomic.Int64
	acquired atomic.Int64
	timeouts atomic.Int64
}

// CommandPoolStats reports pool counters.
type CommandPoolStats struct {
	Active   int64
	Queued   int64
	Acquired int64
	Timeouts int64
}

// NewCommandPool creates a command admission pool.
func NewCommandPool(cfg CommandPoolConfig) *CommandPool {
	p := &CommandPool{maxWait: cfg.MaxWait}
	if cfg.MaxActive > 0 {
		p.slots = make(chan struct{}, cfg.MaxActive)
	}
	return p
}

// Acquire obtains a command slot. The returned release func must be called
// exactly once a slot was acquired. Returns core.KindOverloaded on timeout.
func (p *CommandPool) Acquire(ctx context.Context) (func(), error) {
	if p.slots == nil {
		return func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case p.slots <- struct{}{}:
		p.active.Add(1)
		p.acquired.Add(1)
		return p.release, nil
	default:
	}
	p.queued.Add(1)
	defer p.queued.Add(-1)
	if p.maxWait <= 0 {
		p.timeouts.Add(1)
		return nil, core.Newf(core.KindOverloaded, "connection command pool timeout: too many active requests")
	}
	timer := time.NewTimer(p.maxWait)
	defer timer.Stop()
	select {
	case p.slots <- struct{}{}:
		p.active.Add(1)
		p.acquired.Add(1)
		return p.release, nil
	case <-timer.C:
		p.timeouts.Add(1)
		return nil, core.Newf(core.KindOverloaded, "connection command pool timeout: too many active requests")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p *CommandPool) release() {
	<-p.slots
	p.active.Add(-1)
}

// Stats returns current pool counters.
func (p *CommandPool) Stats() CommandPoolStats {
	return CommandPoolStats{
		Active:   p.active.Load(),
		Queued:   p.queued.Load(),
		Acquired: p.acquired.Load(),
		Timeouts: p.timeouts.Load(),
	}
}

// BufferPoolStats reports pooled buffer reuse counters.
type BufferPoolStats struct {
	Size   int
	Gets   int64
	Puts   int64
	Active int64
	Reused int64
}

// BufferPool is a sync.Pool-backed fixed-size connection buffer pool. Callers
// Get a buffer, use it, and Put it back; Active tracks checked-out buffers so
// leaks are observable in metrics and tests.
type BufferPool struct {
	size   int
	pool   sync.Pool
	gets   atomic.Int64
	puts   atomic.Int64
	active atomic.Int64
	reused atomic.Int64
}

// NewBufferPool creates a pool of size-byte buffers (default 32 KiB).
func NewBufferPool(size int) *BufferPool {
	if size <= 0 {
		size = 32 * 1024
	}
	return &BufferPool{size: size}
}

// Get returns a zero-length buffer of the configured capacity.
func (p *BufferPool) Get() []byte {
	p.gets.Add(1)
	if v := p.pool.Get(); v != nil {
		p.reused.Add(1)
		p.active.Add(1)
		return v.([]byte)[:0]
	}
	p.active.Add(1)
	return make([]byte, 0, p.size)
}

// Put returns a buffer to the pool. Buffers with insufficient capacity are
// discarded (and still stop being active).
func (p *BufferPool) Put(b []byte) {
	p.puts.Add(1)
	p.active.Add(-1)
	if cap(b) < p.size {
		return
	}
	p.pool.Put(b[:0])
}

// Stats returns a snapshot of pool counters.
func (p *BufferPool) Stats() BufferPoolStats {
	return BufferPoolStats{
		Size:   p.size,
		Gets:   p.gets.Load(),
		Puts:   p.puts.Load(),
		Active: p.active.Load(),
		Reused: p.reused.Load(),
	}
}

// Backpressure pauses connection reads while pending output/queue pressure is
// above the high-water mark, resuming once it drains below the low-water mark.
type Backpressure struct {
	mu       sync.Mutex
	pending  int64
	high     int64
	low      int64
	paused   bool
	resumed  chan struct{}
	highHits atomic.Int64
}

// NewBackpressure creates a valve with high/low water marks. A non-positive
// low mark defaults to half of high; low is clamped to high.
func NewBackpressure(high, low int64) *Backpressure {
	if high < 1 {
		high = 1
	}
	if low <= 0 {
		low = high / 2
	}
	if low > high {
		low = high
	}
	b := &Backpressure{high: high, low: low, resumed: make(chan struct{})}
	close(b.resumed)
	return b
}

// Add increases pending pressure and pauses reads when the high-water mark is
// reached.
func (b *Backpressure) Add(n int64) {
	if n <= 0 {
		return
	}
	b.mu.Lock()
	b.pending += n
	if !b.paused && b.pending >= b.high {
		b.paused = true
		b.resumed = make(chan struct{})
		b.highHits.Add(1)
	}
	b.mu.Unlock()
}

// Done releases pressure and resumes reads once pending <= low water mark.
func (b *Backpressure) Done(n int64) {
	if n <= 0 {
		return
	}
	b.mu.Lock()
	b.pending -= n
	if b.pending < 0 {
		b.pending = 0
	}
	if b.paused && b.pending <= b.low {
		b.paused = false
		close(b.resumed)
	}
	b.mu.Unlock()
}

// SetPending sets the current pending pressure reading.
func (b *Backpressure) SetPending(n int64) {
	b.mu.Lock()
	b.pending = n
	if n < 0 {
		b.pending = 0
	}
	if !b.paused && b.pending >= b.high {
		b.paused = true
		b.resumed = make(chan struct{})
		b.highHits.Add(1)
	} else if b.paused && b.pending <= b.low {
		b.paused = false
		close(b.resumed)
	}
	b.mu.Unlock()
}

// Wait blocks while reads are paused, waking when pressure drains or ctx ends.
func (b *Backpressure) Wait(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		b.mu.Lock()
		paused := b.paused
		resumed := b.resumed
		b.mu.Unlock()
		if !paused {
			return nil
		}
		select {
		case <-resumed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Paused reports whether reads are currently paused.
func (b *Backpressure) Paused() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.paused
}

// Pending returns the current pending pressure.
func (b *Backpressure) Pending() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.pending
}

// HighWaterHits returns how many times the valve entered the paused state.
func (b *Backpressure) HighWaterHits() int64 { return b.highHits.Load() }

// PooledStream wraps a protocol stream so per-connection reads reuse buffers
// from a BufferPool and optionally honor a backpressure valve before each
// refill (pausing reads until pressure drops).
type PooledStream struct {
	inner    protocol.Stream
	pool     *BufferPool
	ctx      context.Context
	pause    func(context.Context) error
	buf      []byte
	off      int
	n        int
	pending  error
	closeMu  sync.Once
	closeErr error
}

// NewPooledStream wraps inner, acquiring read buffers from pool and consulting
// pause (if non-nil) before reading.
func NewPooledStream(inner protocol.Stream, pool *BufferPool, ctx context.Context, pause func(context.Context) error) *PooledStream {
	if ctx == nil {
		ctx = context.Background()
	}
	return &PooledStream{inner: inner, pool: pool, ctx: ctx, pause: pause}
}

// Read serves buffered bytes and refills from the underlying stream using a
// pooled buffer, waiting on backpressure first.
func (s *PooledStream) Read(p []byte) (int, error) {
	if s.off < s.n {
		n := copy(p, s.buf[s.off:s.n])
		s.off += n
		return n, nil
	}
	if s.pending != nil {
		err := s.pending
		s.pending = nil
		return 0, err
	}
	if s.pause != nil {
		if err := s.pause(s.ctx); err != nil {
			return 0, err
		}
	}
	if s.buf == nil {
		if s.pool != nil {
			s.buf = s.pool.Get()
		} else {
			s.buf = make([]byte, 32*1024)
		}
	}
	if cap(s.buf) == 0 {
		s.buf = make([]byte, 32*1024)
	}
	readBuf := s.buf[:cap(s.buf)]
	n, err := s.inner.Read(readBuf)
	if n > 0 {
		s.buf = readBuf[:cap(readBuf)]
		s.off = 0
		s.n = n
		copied := copy(p, s.buf[s.off:s.n])
		s.off = copied
		if err != nil {
			s.pending = err
		}
		return copied, nil
	}
	return 0, err
}

// Write forwards directly to the underlying stream.
func (s *PooledStream) Write(p []byte) (int, error) { return s.inner.Write(p) }

// Close returns the pooled buffer and closes the underlying stream once.
func (s *PooledStream) Close() error {
	s.closeMu.Do(func() {
		if s.buf != nil && s.pool != nil {
			s.pool.Put(s.buf)
		}
		s.buf = nil
		s.closeErr = s.inner.Close()
	})
	return s.closeErr
}
