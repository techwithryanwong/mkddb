package protocol

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Server-side cursor management: create cursors from query execution (streaming
// batches with backpressure), getMore with batchSize, tailable cursors for change
// streams, timeout/cleanup, killCursors, maxTimeMS.

// CursorID identifies a server cursor (random uint64).
type CursorID uint64

// CursorSource is a streaming iterator owned by a cursor. Next returns the next
// encoded document/event and ok=false on exhaustion; Close releases resources.
type CursorSource interface {
	Next(ctx context.Context) ([]byte, bool, error)
	Close() error
}

// TailableCursorSource is implemented by change-stream style cursors.
type TailableCursorSource interface {
	CursorSource
	Tailable() bool
	AwaitData() bool
}

// CursorConfig tunes the cursor registry.
type CursorConfig struct {
	DefaultBatchSize uint32
	IdleTimeoutMS    uint64
	MaxOpenCursors   int
}

// DefaultCursorConfig returns defaults.
func DefaultCursorConfig() CursorConfig {
	return CursorConfig{DefaultBatchSize: 101, IdleTimeoutMS: 600_000, MaxOpenCursors: 4096}
}

func normalizeCursorConfig(cfg CursorConfig) CursorConfig {
	if cfg.DefaultBatchSize == 0 {
		cfg.DefaultBatchSize = 101
	}
	if cfg.IdleTimeoutMS == 0 {
		cfg.IdleTimeoutMS = 600_000
	}
	if cfg.MaxOpenCursors <= 0 {
		cfg.MaxOpenCursors = 4096
	}
	return cfg
}

// CursorMetrics is a snapshot of cursor registry counters.
type CursorMetrics struct {
	Open      int
	Opened    uint64
	Closed    uint64
	Killed    uint64
	Expired   uint64
	Exhausted uint64
	GetMore   uint64
	Batches   uint64
	Documents uint64
}

type cursorOwner struct{ id uint64 }

var nextCursorOwnerID atomic.Uint64

type cursorEntry struct {
	id           CursorID
	source       CursorSource
	owner        *cursorOwner
	mu           sync.Mutex
	closed       bool
	exhausted    bool
	tailable     bool
	awaitData    bool
	lastAccessMs atomic.Int64
}

// cursorStore holds the server-wide cursor table. Per-connection registries are
// lightweight views that only tag the cursors they open so a connection can
// close its own cursors without disturbing cursors opened on other connections
// (MongoDB allows getMore on any connection of the server).
type cursorStore struct {
	mu        sync.Mutex
	cursors   map[CursorID]*cursorEntry
	expired   map[CursorID]struct{}
	opened    atomic.Uint64
	closed    atomic.Uint64
	killed    atomic.Uint64
	expiredCt atomic.Uint64
	exhausted atomic.Uint64
	getMore   atomic.Uint64
	batches   atomic.Uint64
	documents atomic.Uint64
}

// CursorRegistry manages open cursors. It is safe for concurrent use.
type CursorRegistry struct {
	Config CursorConfig

	store *cursorStore
	clock core.Clock
	owner *cursorOwner // non-nil for a per-connection view
}

// NewCursorRegistry creates a registry with defaults filled for zero fields.
func NewCursorRegistry(cfg CursorConfig) *CursorRegistry {
	return NewCursorRegistryWithClock(cfg, core.SystemClock{})
}

// NewCursorRegistryWithClock creates a registry using clock for idle timeout
// accounting.
func NewCursorRegistryWithClock(cfg CursorConfig, clock core.Clock) *CursorRegistry {
	if clock == nil {
		clock = core.SystemClock{}
	}
	return &CursorRegistry{
		Config: normalizeCursorConfig(cfg),
		store: &cursorStore{
			cursors: make(map[CursorID]*cursorEntry),
			expired: make(map[CursorID]struct{}),
		},
		clock: clock,
	}
}

// view returns a per-connection handle over the same server-wide cursor table.
// Cursors opened through the view are tagged with the view owner and are closed
// by the view's KillAll; getMore/kill may access any cursor in the shared table.
func (r *CursorRegistry) view() *CursorRegistry {
	v := &CursorRegistry{
		Config: r.Config,
		store:  r.store,
		clock:  r.clock,
		owner:  &cursorOwner{id: nextCursorOwnerID.Add(1)},
	}
	return v
}

func (r *CursorRegistry) nowMs() int64 {
	if r.clock == nil {
		return core.SystemClock{}.NowMs()
	}
	return r.clock.NowMs()
}

func randomCursorID() CursorID {
	var b [8]byte
	for {
		if _, err := rand.Read(b[:]); err == nil {
			id := binary.LittleEndian.Uint64(b[:])
			if id != 0 {
				return CursorID(id)
			}
		}
		// crypto/rand failure is practically impossible on supported platforms;
		// fall back to a time-derived nonzero id rather than spinning forever.
		id := uint64(time.Now().UnixNano())
		if id != 0 {
			return CursorID(id)
		}
	}
}

// emptyCursorSource makes Open() without a source behave as an exhausted cursor.
type emptyCursorSource struct{ closed bool }

func (e *emptyCursorSource) Next(context.Context) ([]byte, bool, error) { return nil, false, nil }
func (e *emptyCursorSource) Close() error                               { e.closed = true; return nil }

// Open registers a new cursor and returns its id. If a source is supplied the
// cursor owns it and Close is called on kill/timeout/exhaustion. Calling Open
// with no source creates an empty exhausted cursor (compatible with the M5
// skeleton signature).
func (r *CursorRegistry) Open(sources ...CursorSource) (CursorID, error) {
	var src CursorSource
	if len(sources) > 0 && sources[0] != nil {
		if len(sources) > 1 {
			return 0, core.Newf(core.KindValidation, "cursor Open accepts at most one source")
		}
		src = sources[0]
	} else {
		src = &emptyCursorSource{}
	}
	s := r.store
	now := r.nowMs()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cursors == nil {
		s.cursors = make(map[CursorID]*cursorEntry)
	}
	if s.expired == nil {
		s.expired = make(map[CursorID]struct{})
	}
	cfg := normalizeCursorConfig(r.Config)
	if len(s.cursors) >= cfg.MaxOpenCursors {
		return 0, core.Newf(core.KindOverloaded, "maximum open cursors %d reached", cfg.MaxOpenCursors)
	}
	var id CursorID
	for {
		id = randomCursorID()
		if _, exists := s.cursors[id]; !exists {
			if _, exp := s.expired[id]; !exp {
				break
			}
		}
	}
	c := &cursorEntry{id: id, source: src, owner: r.owner}
	c.lastAccessMs.Store(now)
	if ts, ok := src.(TailableCursorSource); ok {
		c.tailable = ts.Tailable()
		c.awaitData = ts.AwaitData()
	}
	s.cursors[id] = c
	s.opened.Add(1)
	return id, nil
}

// removeEntry deletes c from the active map if it is still the registered entry.
// It appends to the expired tombstone set when markExpired is true.
func (r *CursorRegistry) removeEntry(c *cursorEntry, markExpired bool, closedCounter *atomic.Uint64) {
	s := r.store
	s.mu.Lock()
	if cur, ok := s.cursors[c.id]; ok && cur == c {
		delete(s.cursors, c.id)
		if markExpired {
			s.expired[c.id] = struct{}{}
		}
	}
	s.mu.Unlock()
	if closedCounter != nil {
		closedCounter.Add(1)
	}
}

func (r *CursorRegistry) closeEntryLocked(c *cursorEntry, what *atomic.Uint64) {
	if c.closed {
		return
	}
	c.closed = true
	if c.source != nil {
		_ = c.source.Close()
	}
	if what != nil {
		what.Add(1)
	}
}

func (r *CursorRegistry) idleExpiredLocked(c *cursorEntry, now int64) bool {
	if r.Config.IdleTimeoutMS == 0 {
		return false
	}
	return now-c.lastAccessMs.Load() >= int64(r.Config.IdleTimeoutMS)
}

// GetMore fetches the next bounded batch (at most batchSize entries) or marks
// the cursor exhausted. batchSize==0 uses Config.DefaultBatchSize.
func (r *CursorRegistry) GetMore(id CursorID, batchSize uint32) ([][]byte, error) {
	return r.GetMoreContext(context.Background(), id, batchSize)
}

// GetMoreContext is GetMore with a cancellation/deadline context. Cancelling
// the context closes the cursor and its source.
func (r *CursorRegistry) GetMoreContext(ctx context.Context, id CursorID, batchSize uint32) ([][]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s := r.store
	s.mu.Lock()
	c, ok := s.cursors[id]
	if !ok {
		_, wasExpired := s.expired[id]
		s.mu.Unlock()
		if wasExpired {
			return nil, core.Newf(core.KindTimeout, "cursor %d expired", uint64(id))
		}
		return nil, core.Newf(core.KindNotFound, "cursor %d not found", uint64(id))
	}
	s.mu.Unlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		r.removeEntry(c, false, nil)
		return nil, core.Newf(core.KindNotFound, "cursor %d not found", uint64(id))
	}
	now := r.nowMs()
	if r.idleExpiredLocked(c, now) {
		r.closeEntryLocked(c, &s.expiredCt)
		r.removeEntry(c, true, &s.closed)
		return nil, core.Newf(core.KindTimeout, "cursor %d idle timeout", uint64(id))
	}
	c.lastAccessMs.Store(now)
	if err := ctx.Err(); err != nil {
		r.closeEntryLocked(c, nil)
		r.removeEntry(c, false, &s.closed)
		return nil, core.Wrap(core.KindTimeout, err, "cursor %d canceled", uint64(id))
	}
	s.getMore.Add(1)
	if batchSize == 0 {
		batchSize = normalizeCursorConfig(r.Config).DefaultBatchSize
	}
	batch := make([][]byte, 0, min(int(batchSize), 1024))
	for uint32(len(batch)) < batchSize {
		if err := ctx.Err(); err != nil {
			r.closeEntryLocked(c, nil)
			r.removeEntry(c, false, &s.closed)
			return nil, core.Wrap(core.KindTimeout, err, "cursor %d canceled", uint64(id))
		}
		doc, ok, err := c.source.Next(ctx)
		if err != nil {
			if ctx.Err() != nil {
				r.closeEntryLocked(c, nil)
				r.removeEntry(c, false, &s.closed)
				return nil, core.Wrap(core.KindTimeout, ctx.Err(), "cursor %d canceled", uint64(id))
			}
			r.closeEntryLocked(c, nil)
			r.removeEntry(c, false, &s.closed)
			return nil, err
		}
		if !ok {
			if c.tailable {
				// Tailable cursors stay open on an empty tail; awaitData sources
				// can block in Next until new data arrives.
				break
			}
			c.exhausted = true
			s.exhausted.Add(1)
			r.closeEntryLocked(c, nil)
			r.removeEntry(c, false, &s.closed)
			break
		}
		batch = append(batch, doc)
	}
	c.lastAccessMs.Store(r.nowMs())
	if len(batch) > 0 {
		s.batches.Add(1)
		s.documents.Add(uint64(len(batch)))
	}
	return batch, nil
}

// Kill closes a cursor and removes it from the registry.
func (r *CursorRegistry) Kill(id CursorID) error {
	s := r.store
	s.mu.Lock()
	c, ok := s.cursors[id]
	s.mu.Unlock()
	if !ok {
		return core.Newf(core.KindNotFound, "cursor %d not found", uint64(id))
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		r.closeEntryLocked(c, &s.killed)
	}
	r.removeEntry(c, false, &s.closed)
	return nil
}

// KillAll closes every open cursor owned by this registry and returns how many
// were closed. A base registry has no owner filter; a connection view only
// closes cursors it opened.
func (r *CursorRegistry) KillAll() int {
	s := r.store
	s.mu.Lock()
	entries := make([]*cursorEntry, 0, len(s.cursors))
	for _, c := range s.cursors {
		if r.owner != nil && c.owner != r.owner {
			continue
		}
		entries = append(entries, c)
	}
	s.mu.Unlock()
	n := 0
	for _, c := range entries {
		c.mu.Lock()
		if !c.closed {
			r.closeEntryLocked(c, &s.killed)
		}
		c.mu.Unlock()
		r.removeEntry(c, false, &s.closed)
		n++
	}
	return n
}

// Close is an alias for KillAll.
func (r *CursorRegistry) Close() int { return r.KillAll() }

// Sweep closes cursors whose idle timeout has elapsed and returns the count.
func (r *CursorRegistry) Sweep() int {
	s := r.store
	now := r.nowMs()
	s.mu.Lock()
	entries := make([]*cursorEntry, 0, len(s.cursors))
	for _, c := range s.cursors {
		if r.owner != nil && c.owner != r.owner {
			continue
		}
		entries = append(entries, c)
	}
	s.mu.Unlock()
	n := 0
	for _, c := range entries {
		c.mu.Lock()
		if !c.closed && r.idleExpiredLocked(c, now) {
			r.closeEntryLocked(c, &s.expiredCt)
			r.removeEntry(c, true, &s.closed)
			n++
		}
		c.mu.Unlock()
	}
	return n
}

// RunSweeper runs Sweep periodically until ctx is cancelled.
func (r *CursorRegistry) RunSweeper(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.Sweep()
		}
	}
}

// StartSweeper starts a background sweeper and returns a stop function.
func (r *CursorRegistry) StartSweeper(interval time.Duration) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.RunSweeper(ctx, interval)
	}()
	return func() {
		cancel()
		<-done
	}
}

// ActiveCount returns the number of open cursors owned by this registry view
// (or all open cursors for a base registry).
func (r *CursorRegistry) ActiveCount() int {
	s := r.store
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.owner == nil {
		return len(s.cursors)
	}
	n := 0
	for _, c := range s.cursors {
		if c.owner == r.owner {
			n++
		}
	}
	return n
}

// Contains reports whether a live (non-closed, non-exhausted) cursor with id
// exists in the registry.
func (r *CursorRegistry) Contains(id CursorID) bool {
	if r == nil || r.store == nil {
		return false
	}
	s := r.store
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.cursors[id]
	return ok && c != nil && !c.closed && !c.exhausted
}

// Tailable reports whether a cursor is tailable.
func (r *CursorRegistry) Tailable(id CursorID) bool {
	s := r.store
	s.mu.Lock()
	c, ok := s.cursors[id]
	s.mu.Unlock()
	if !ok {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tailable
}

// AwaitData reports whether a cursor's source requested awaitData behavior.
func (r *CursorRegistry) AwaitData(id CursorID) bool {
	s := r.store
	s.mu.Lock()
	c, ok := s.cursors[id]
	s.mu.Unlock()
	if !ok {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.awaitData
}

// Metrics returns a snapshot of cursor counters.
func (r *CursorRegistry) Metrics() CursorMetrics {
	s := r.store
	s.mu.Lock()
	open := len(s.cursors)
	s.mu.Unlock()
	return CursorMetrics{
		Open:      open,
		Opened:    s.opened.Load(),
		Closed:    s.closed.Load(),
		Killed:    s.killed.Load(),
		Expired:   s.expiredCt.Load(),
		Exhausted: s.exhausted.Load(),
		GetMore:   s.getMore.Load(),
		Batches:   s.batches.Load(),
		Documents: s.documents.Load(),
	}
}

// SliceSource is a simple in-memory CursorSource for tests and embedded use.
type SliceSource struct {
	Items   [][]byte
	idx     int
	closed  bool
	perNext int // optional chunking behavior if >1
}

// NewSliceSource creates a CursorSource over items.
func NewSliceSource(items [][]byte) *SliceSource {
	return &SliceSource{Items: items}
}

func (s *SliceSource) Next(ctx context.Context) ([]byte, bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}
	if s.closed || s.idx >= len(s.Items) {
		return nil, false, nil
	}
	item := s.Items[s.idx]
	s.idx++
	return append([]byte(nil), item...), true, nil
}

func (s *SliceSource) Close() error {
	s.closed = true
	return nil
}

// Closed reports whether Close was called (test helper).
func (s *SliceSource) Closed() bool { return s.closed }

// ErrSource is a CursorSource that fails on Next (test helper).
type ErrSource struct {
	Err    error
	Closed bool
}

func (e *ErrSource) Next(context.Context) ([]byte, bool, error) { return nil, false, e.Err }
func (e *ErrSource) Close() error                               { e.Closed = true; return nil }
