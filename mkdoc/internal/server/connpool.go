package server

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
)

// CommandPoolConfig configures the server-side active-command admission pool
// (task M5-16, audit G-connection-pooling). Client-side pooling is handled by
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
	select {
	case p.slots <- struct{}{}:
		p.active.Add(1)
		p.acquired.Add(1)
		return p.release, nil
	default:
	}
	p.queued.Add(1)
	defer p.queued.Add(-1)
	var timerC <-chan time.Time
	var timer *time.Timer
	if p.maxWait > 0 {
		timer = time.NewTimer(p.maxWait)
		defer timer.Stop()
		timerC = timer.C
	}
	select {
	case p.slots <- struct{}{}:
		p.active.Add(1)
		p.acquired.Add(1)
		return p.release, nil
	case <-timerC:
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
