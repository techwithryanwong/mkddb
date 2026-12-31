package server

import (
	"context"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/protocol"
)

// RuntimeConfig configures the server runtime.
type RuntimeConfig struct {
	Workers        int
	MaxConnections int
	// CommandPool bounds concurrently executing commands (M5-16). A zero
	// MaxActive disables admission limiting.
	CommandPool CommandPoolConfig
	// ShardCount is the number of shard actors (single shard 0 in M5; more
	// shards for sharded modes).
	ShardCount int
	// BackpressureHighWater/LowWater configure read pausing when command
	// pressure builds; zero disables the valve.
	BackpressureHighWater int64
	BackpressureLowWater  int64
	// GracefulTimeout bounds actor drain during Shutdown when the caller passes
	// a background context.
	GracefulTimeout time.Duration
	// Metrics receives command admission/execution counters and latency.
	Metrics core.Metrics
}

// DefaultRuntimeConfig returns defaults.
func DefaultRuntimeConfig() RuntimeConfig {
	return RuntimeConfig{Workers: 1, MaxConnections: 1024, ShardCount: 1, GracefulTimeout: 5 * time.Second}
}

// RuntimeMetrics is a snapshot of runtime counters.
type RuntimeMetrics struct {
	ConnectionsTotal  int64
	ConnectionsActive int64
	SessionsActive    int64
	CursorsCleaned    int64
	CommandsTotal     int64
	CommandsActive    int64
	CommandsQueued    int64
	CommandsTimeouts  int64
	ActorQueueDepth   int64
	ActorPanics       int64
	BufferGets        int64
	BufferPuts        int64
	BuffersActive     int64
	BuffersReused     int64
}

type actorRequest struct {
	ctx   context.Context
	sess  *protocol.Session
	db    string
	cmd   string
	args  protocol.WireDoc
	reply chan actorReply
}

type actorReply struct {
	doc protocol.WireDoc
	err error
}

// shardActor owns one shard's execution state. Requests are queued in FIFO
// order and executed by a single driver goroutine; a panic in one request is
// recovered and never kills the process.
type shardActor struct {
	id      int
	runtime *Runtime

	mu     sync.Mutex
	cond   *sync.Cond
	queue  []*actorRequest
	closed bool
	done   chan struct{}
}

func newShardActor(id int, rt *Runtime) *shardActor {
	a := &shardActor{id: id, runtime: rt, done: make(chan struct{})}
	a.cond = sync.NewCond(&a.mu)
	return a
}

func (a *shardActor) start() {
	go a.loop()
}

func (a *shardActor) loop() {
	defer close(a.done)
	for {
		a.mu.Lock()
		for len(a.queue) == 0 && !a.closed {
			a.cond.Wait()
		}
		if len(a.queue) == 0 && a.closed {
			a.mu.Unlock()
			return
		}
		req := a.queue[0]
		a.queue[0] = nil
		a.queue = a.queue[1:]
		a.mu.Unlock()
		a.handle(req)
	}
}

func (a *shardActor) handle(req *actorRequest) {
	if err := req.ctx.Err(); err != nil {
		req.reply <- actorReply{err: core.Wrap(core.KindTimeout, err, "command canceled")}
		return
	}
	var reply actorReply
	func() {
		defer func() {
			if r := recover(); r != nil {
				a.runtime.actorPanics.Add(1)
				reply = actorReply{err: core.Newf(core.KindInternal, "shard actor panic: %v", r)}
			}
		}()
		if a.runtime.Engine == nil {
			reply.err = core.Newf(core.KindUnsupported, "command engine is not configured")
			return
		}
		reply.doc, reply.err = a.runtime.Engine.RunCommand(req.ctx, req.sess, req.db, req.cmd, req.args)
	}()
	req.reply <- reply
}

func (a *shardActor) submit(req *actorRequest) error {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return core.Newf(core.KindOverloaded, "runtime shard %d is closed", a.id)
	}
	a.queue = append(a.queue, req)
	a.cond.Signal()
	a.mu.Unlock()
	return nil
}

func (a *shardActor) depth() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.queue)
}

func (a *shardActor) closeAndWait(ctx context.Context) error {
	a.mu.Lock()
	if !a.closed {
		a.closed = true
		a.cond.Broadcast()
	}
	a.mu.Unlock()
	select {
	case <-a.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type sessionTracker struct {
	mu       sync.Mutex
	registry map[*protocol.CursorRegistry]struct{}
}

func newSessionTracker() *sessionTracker {
	return &sessionTracker{registry: make(map[*protocol.CursorRegistry]struct{})}
}

func (t *sessionTracker) register(c *protocol.CursorRegistry) {
	if c == nil {
		return
	}
	t.mu.Lock()
	t.registry[c] = struct{}{}
	t.mu.Unlock()
}

func (t *sessionTracker) closeConnection(c *protocol.CursorRegistry) int64 {
	if c == nil {
		return 0
	}
	t.mu.Lock()
	_, ok := t.registry[c]
	delete(t.registry, c)
	t.mu.Unlock()
	if !ok {
		return 0
	}
	return int64(c.KillAll())
}

func (t *sessionTracker) closeAll() int64 {
	t.mu.Lock()
	regs := make([]*protocol.CursorRegistry, 0, len(t.registry))
	for r := range t.registry {
		regs = append(regs, r)
	}
	t.registry = make(map[*protocol.CursorRegistry]struct{})
	t.mu.Unlock()
	var killed int64
	for _, r := range regs {
		killed += int64(r.KillAll())
	}
	return killed
}

func (t *sessionTracker) count() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.registry)
}

// Runtime is the worker pool + listener accept loops.
//
// Runtime implements protocol.Engine: connection goroutines dispatch commands
// through per-shard actor goroutines (one driver goroutine owns each shard's
// mutable state, routing table collection -> shard; single shard 0 in M5).
// Request enqueuing carries a context for cancellation; panics are isolated
// per request; command admission is bounded by CommandPool; connections reuse
// pooled buffers and honor a backpressure valve before reads.
type Runtime struct {
	Config RuntimeConfig
	// Engine is the underlying document/query engine; Runtime wraps it with
	// admission control and actor dispatch.
	Engine protocol.Engine
	// Mongo holds protocol server knobs (auth, hello, on-session hooks).
	Mongo protocol.MongoConfig

	pool         *CommandPool
	buffers      *BufferPool
	backpressure *Backpressure
	tracker      *sessionTracker
	actors       []*shardActor
	metrics      core.Metrics

	mu      sync.Mutex
	started bool
	stopped bool
	stopCh  chan struct{}
	doneCh  chan struct{}
	closeMu sync.Once

	connTotal    atomic.Int64
	connActive   atomic.Int64
	cmdTotal     atomic.Int64
	cmdActive    atomic.Int64
	cmdTimeouts  atomic.Int64
	cursorsClean atomic.Int64
	actorPanics  atomic.Int64
	mongoOnce    sync.Once
}

// NewRuntime creates a runtime.
func NewRuntime(cfg RuntimeConfig) *Runtime {
	if cfg.Workers <= 0 {
		cfg.Workers = 1
	}
	if cfg.MaxConnections <= 0 {
		cfg.MaxConnections = 1024
	}
	if cfg.ShardCount <= 0 {
		cfg.ShardCount = 1
	}
	if cfg.GracefulTimeout <= 0 {
		cfg.GracefulTimeout = 5 * time.Second
	}
	rt := &Runtime{
		Config:  cfg,
		pool:    NewCommandPool(cfg.CommandPool),
		buffers: NewBufferPool(32 * 1024),
		tracker: newSessionTracker(),
		metrics: cfg.Metrics,
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
	if cfg.BackpressureHighWater > 0 {
		rt.backpressure = NewBackpressure(cfg.BackpressureHighWater, cfg.BackpressureLowWater)
	}
	rt.actors = make([]*shardActor, cfg.ShardCount)
	for i := range rt.actors {
		rt.actors[i] = newShardActor(i, rt)
	}
	return rt
}

// Start launches the shard actor goroutines. It is idempotent.
func (r *Runtime) Start() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return core.Newf(core.KindOverloaded, "runtime is stopped")
	}
	if r.started {
		return nil
	}
	r.started = true
	for _, a := range r.actors {
		a.start()
	}
	return nil
}

// Shutdown stops accepting new commands, drains queued requests, kills active
// cursors and releases pooled buffers. It is idempotent.
func (r *Runtime) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var err error
	r.closeMu.Do(func() {
		r.mu.Lock()
		if r.stopped {
			r.mu.Unlock()
			return
		}
		r.stopped = true
		started := r.started
		r.mu.Unlock()
		close(r.stopCh)

		if started {
			if _, ok := ctx.Deadline(); !ok && r.Config.GracefulTimeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, r.Config.GracefulTimeout)
				defer cancel()
			}
			for _, a := range r.actors {
				if cerr := a.closeAndWait(ctx); cerr != nil && err == nil {
					err = core.Wrap(core.KindTimeout, cerr, "runtime shutdown drain")
				}
			}
		}
		killed := r.tracker.closeAll()
		if killed > 0 {
			r.cursorsClean.Add(killed)
		}
		close(r.doneCh)
	})
	return err
}

// Run starts the runtime and blocks until Shutdown is called.
func (r *Runtime) Run() error {
	if err := r.Start(); err != nil {
		return err
	}
	<-r.doneCh
	return nil
}

// HandleStream serves one Mongo wire connection through the runtime. It
// updates connection metrics, wraps the stream with pooled read buffers and
// backpressure, and cleans up the connection's cursors on return.
func (r *Runtime) HandleStream(ctx context.Context, stream protocol.Stream) error {
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.Lock()
	stopped := r.stopped
	r.mu.Unlock()
	if stopped {
		return core.Newf(core.KindOverloaded, "runtime is shut down")
	}
	r.connTotal.Add(1)
	r.connActive.Add(1)
	defer r.connActive.Add(-1)

	var pause func(context.Context) error
	if r.backpressure != nil {
		pause = r.backpressure.Wait
	}
	ps := NewPooledStream(stream, r.buffers, ctx, pause)
	defer ps.Close()

	cfg := r.Mongo
	cfg.Engine = r
	var cursors *protocol.CursorRegistry
	userOnSession := cfg.OnSession
	cfg.OnSession = func(sess *protocol.Session, reg *protocol.CursorRegistry) {
		cursors = reg
		r.tracker.register(reg)
		if userOnSession != nil {
			userOnSession(sess, reg)
		}
	}
	srv := protocol.NewMongoServer(cfg)
	err := srv.ServeConnectionContext(ctx, ps)
	if cursors != nil {
		if killed := r.tracker.closeConnection(cursors); killed > 0 {
			r.cursorsClean.Add(killed)
		}
	}
	return err
}

// ServeListener accepts connections on listener and serves them with the
// runtime until ctx is canceled or the listener is closed.
func (r *Runtime) ServeListener(ctx context.Context, listener *protocol.Listener) error {
	if listener == nil {
		return core.Newf(core.KindValidation, "nil listener")
	}
	return listener.AcceptLoop(ctx, r.HandleStream)
}

func (r *Runtime) shardFor(db, cmd string) int {
	if len(r.actors) <= 1 {
		return 0
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(db))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(cmd))
	return int(h.Sum64() % uint64(len(r.actors)))
}

func (r *Runtime) updateBackpressure() {
	if r.backpressure == nil {
		return
	}
	st := r.pool.Stats()
	r.backpressure.SetPending(st.Active + st.Queued)
}

// RunCommand implements protocol.Engine: it admits the command against the
// active-command pool, dispatches it to the owning shard actor and waits for
// the reply or context cancellation.
func (r *Runtime) RunCommand(ctx context.Context, sess *protocol.Session, db, cmd string, args protocol.WireDoc) (doc protocol.WireDoc, err error) {
	start := time.Now()
	if r.metrics != nil {
		defer func() {
			outcome := "ok"
			if err != nil {
				outcome = "error"
			}
			labels := []core.Label{{Key: "cmd", Value: cmd}, {Key: "outcome", Value: outcome}}
			r.metrics.CounterAdd("mkdoc_commands_total", labels, 1)
			r.metrics.HistogramRecord("mkdoc_command_latency_seconds", []core.Label{{Key: "cmd", Value: cmd}}, time.Since(start).Seconds())
		}()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.Lock()
	started, stopped := r.started, r.stopped
	r.mu.Unlock()
	if stopped {
		return nil, core.Newf(core.KindOverloaded, "runtime is shut down")
	}
	if !started {
		return nil, core.Newf(core.KindInternal, "runtime is not started")
	}
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.KindTimeout, err, "command canceled before admission")
	}
	release, err := r.pool.Acquire(ctx)
	if err != nil {
		if core.IsKind(err, core.KindOverloaded) {
			r.cmdTimeouts.Add(1)
		}
		return nil, err
	}
	r.cmdTotal.Add(1)
	r.cmdActive.Add(1)
	r.updateBackpressure()
	defer func() {
		r.cmdActive.Add(-1)
		release()
		r.updateBackpressure()
	}()

	req := &actorRequest{
		ctx:   ctx,
		sess:  sess,
		db:    db,
		cmd:   cmd,
		args:  args,
		reply: make(chan actorReply, 1),
	}
	actor := r.actors[r.shardFor(db, cmd)]
	if err := actor.submit(req); err != nil {
		return nil, err
	}
	select {
	case rep := <-req.reply:
		return rep.doc, rep.err
	case <-ctx.Done():
		r.cmdTimeouts.Add(1)
		return nil, core.Wrap(core.KindTimeout, ctx.Err(), "command canceled")
	}
}

// Pool returns the command admission pool.
func (r *Runtime) Pool() *CommandPool { return r.pool }

// Buffers returns the per-connection buffer pool.
func (r *Runtime) Buffers() *BufferPool { return r.buffers }

// Backpressure returns the read backpressure valve (nil when disabled).
func (r *Runtime) Backpressure() *Backpressure { return r.backpressure }

// Metrics returns a snapshot of runtime counters.
func (r *Runtime) Metrics() RuntimeMetrics {
	st := r.pool.Stats()
	buf := r.buffers.Stats()
	var depth int64
	for _, a := range r.actors {
		depth += int64(a.depth())
	}
	return RuntimeMetrics{
		ConnectionsTotal:  r.connTotal.Load(),
		ConnectionsActive: r.connActive.Load(),
		SessionsActive:    int64(r.tracker.count()),
		CursorsCleaned:    r.cursorsClean.Load(),
		CommandsTotal:     r.cmdTotal.Load(),
		CommandsActive:    r.cmdActive.Load(),
		CommandsQueued:    st.Queued,
		CommandsTimeouts:  r.cmdTimeouts.Load(),
		ActorQueueDepth:   depth,
		ActorPanics:       r.actorPanics.Load(),
		BufferGets:        buf.Gets,
		BufferPuts:        buf.Puts,
		BuffersActive:     buf.Active,
		BuffersReused:     buf.Reused,
	}
}
