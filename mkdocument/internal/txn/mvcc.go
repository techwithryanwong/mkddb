package txn

import (
	"context"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// CommitTS is a commit timestamp assigned by the commit sequencer (monotonic).
type CommitTS uint64

// Snapshot is a read view: everything committed at or before ReadTS is visible.
type Snapshot struct {
	ReadTS CommitTS
	// TxnID, when set, identifies the owning transaction (for SSI validation).
	TxnID  core.TxnID
	HasTxn bool
	// Handle is the registry handle for lease renewal/checking/release.
	Handle SnapshotHandle
	// Aborted is set when an expired/aborted snapshot must no longer be used.
	Aborted bool
}

// Version is one version of a document.
// Pre-images are persisted in storage's history log (history.dat, D14), not
// inline in the hot slot; this struct is the in-memory view used by the txn/GC
// layer. DocID is stable across physical relocation.
type Version struct {
	CommitTS CommitTS
	TxnID    core.TxnID
	DocID    core.DocID
	// PreImage is the previous bytes for rollback / older-snapshot reads.
	// Nil when compacted, deleted, or spilled to history.dat.
	PreImage []byte
	Deleted  bool
}

// SnapshotHandle identifies a registered snapshot lease.
type SnapshotHandle uint64

// DefaultSnapshotLease is used when Register/RegisterCurrent is called with a
// non-positive TTL.
const DefaultSnapshotLease = 5 * time.Minute

// SnapshotRegistry tracks active reader snapshots and drives safe GC.
// Snapshots have a bounded lease (default 5 minutes, configurable): an expired
// snapshot is aborted with core.KindTimeout so GC/vacuum/compaction can never be
// starved by a forgotten reader. A transaction that needs longer must renew.
type SnapshotRegistry struct {
	mu     sync.Mutex
	active map[SnapshotHandle]*snapshotEntry
	nextID SnapshotHandle
	clock  core.Clock
	latest CommitTS
}

type snapshotEntry struct {
	snapshot    Snapshot
	expiresAtMs int64
	aborted     bool
}

// NewSnapshotRegistry creates an empty registry. An optional clock may be
// supplied for deterministic lease-expiry tests; nil/omitted uses the system
// clock.
func NewSnapshotRegistry(clocks ...core.Clock) *SnapshotRegistry {
	var clock core.Clock = core.SystemClock{}
	if len(clocks) > 0 && clocks[0] != nil {
		clock = clocks[0]
	}
	return &SnapshotRegistry{active: make(map[SnapshotHandle]*snapshotEntry), clock: clock}
}

// NewSnapshotRegistryWithClock creates an empty registry using clock.
func NewSnapshotRegistryWithClock(clock core.Clock) *SnapshotRegistry {
	return NewSnapshotRegistry(clock)
}

func (r *SnapshotRegistry) nowMs() int64 {
	if r.clock == nil {
		return core.SystemClock{}.NowMs()
	}
	return r.clock.NowMs()
}

// Register registers a snapshot at readTS with a lease TTL and returns the
// handle plus an idempotent release function. TTL <= 0 uses the default lease.
func (r *SnapshotRegistry) Register(readTS CommitTS, ttl time.Duration) (SnapshotHandle, func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextID++
	id := r.nextID
	now := r.nowMs()
	entry := &snapshotEntry{
		snapshot:    Snapshot{ReadTS: readTS, Handle: id},
		expiresAtMs: r.expiryLocked(ttl, now),
	}
	r.active[id] = entry
	var once sync.Once
	release := func() { once.Do(func() { r.Release(id) }) }
	return id, release
}

// SetClock replaces the clock used for lease expiry evaluation.
func (r *SnapshotRegistry) SetClock(clock core.Clock) {
	if clock == nil {
		clock = core.SystemClock{}
	}
	r.mu.Lock()
	r.clock = clock
	r.mu.Unlock()
}

func (r *SnapshotRegistry) expiryLocked(ttl time.Duration, now int64) int64 {
	if ttl <= 0 {
		ttl = DefaultSnapshotLease
	}
	ms := ttl.Milliseconds()
	if ms <= 0 {
		ms = 1
	}
	return now + ms
}

// RegisterSnapshot registers a snapshot and returns the Snapshot value, handle
// and release function (convenience form of Register).
func (r *SnapshotRegistry) RegisterSnapshot(readTS CommitTS, ttl time.Duration) (Snapshot, SnapshotHandle, func(), error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextID++
	id := r.nextID
	now := r.nowMs()
	snap := Snapshot{ReadTS: readTS, Handle: id}
	entry := &snapshotEntry{snapshot: snap, expiresAtMs: r.expiryLocked(ttl, now)}
	r.active[id] = entry
	var once sync.Once
	release := func() { once.Do(func() { r.Release(id) }) }
	return snap, id, release, nil
}

// RegisterCurrent registers a snapshot at readTS with the default lease and
// returns the snapshot plus its release function. Expiry is checked on use via
// Check/CheckSnapshot/SafeGCTs.
func (r *SnapshotRegistry) RegisterCurrent(readTS CommitTS) (Snapshot, func()) {
	snap, _, release, err := r.RegisterSnapshot(readTS, DefaultSnapshotLease)
	if err != nil {
		return Snapshot{ReadTS: readTS}, func() {}
	}
	return snap, release
}

// RegisterCurrentWithTTL is like RegisterCurrent with an explicit lease.
func (r *SnapshotRegistry) RegisterCurrentWithTTL(readTS CommitTS, ttl time.Duration) (Snapshot, func(), error) {
	snap, _, release, err := r.RegisterSnapshot(readTS, ttl)
	return snap, release, err
}

// Release releases a snapshot handle. Releasing an unknown/already-released
// handle is a no-op.
func (r *SnapshotRegistry) Release(h SnapshotHandle) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.active, h)
}

// Check returns core.KindTimeout when the snapshot lease has expired (or the
// snapshot was aborted), and core.KindNotFound when the handle is unknown.
func (r *SnapshotRegistry) Check(h SnapshotHandle) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.active[h]
	if !ok {
		return core.Newf(core.KindNotFound, "snapshot handle %d not found", h).WithDetail("snapshot", utoa(uint64(h)))
	}
	now := r.nowMs()
	if entry.aborted || now >= entry.expiresAtMs {
		entry.aborted = true
		entry.snapshot.Aborted = true
		return &core.Error{Kind: core.KindTimeout, Msg: "snapshot lease expired", Details: map[string]string{
			"handle":  utoa(uint64(h)),
			"read_ts": utoa(uint64(entry.snapshot.ReadTS)),
		}}
	}
	return nil
}

// CheckSnapshot validates a Snapshot value against its registered lease and
// returns the refreshed snapshot (with Aborted set on timeout).
func (r *SnapshotRegistry) CheckSnapshot(s Snapshot) (Snapshot, error) {
	if s.Handle == 0 {
		return s, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.active[s.Handle]
	if !ok {
		return s, core.Newf(core.KindNotFound, "snapshot handle %d not found", s.Handle)
	}
	if entry.aborted || r.nowMs() >= entry.expiresAtMs {
		entry.aborted = true
		entry.snapshot.Aborted = true
		s.Aborted = true
		return s, core.Newf(core.KindTimeout, "snapshot lease expired")
	}
	return entry.snapshot, nil
}

// Renew extends the lease of handle by ttl (<=0 uses default). An expired or
// aborted snapshot cannot be renewed and returns KindTimeout.
func (r *SnapshotRegistry) Renew(h SnapshotHandle, ttl time.Duration) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.active[h]
	if !ok {
		return core.Newf(core.KindNotFound, "snapshot handle %d not found", h)
	}
	now := r.nowMs()
	if entry.aborted || now >= entry.expiresAtMs {
		entry.aborted = true
		entry.snapshot.Aborted = true
		return core.Newf(core.KindTimeout, "snapshot lease expired")
	}
	entry.expiresAtMs = r.expiryLocked(ttl, now)
	return nil
}

// Snapshot returns the current snapshot value for handle.
func (r *SnapshotRegistry) Snapshot(h SnapshotHandle) (Snapshot, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.active[h]
	if !ok {
		return Snapshot{}, false
	}
	return entry.snapshot, true
}

// ExpiresAtMs returns the lease expiry in milliseconds for tests/metrics.
func (r *SnapshotRegistry) ExpiresAtMs(h SnapshotHandle) (int64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.active[h]
	if !ok {
		return 0, false
	}
	return entry.expiresAtMs, true
}

// ActiveCount returns the number of registered (not yet released) snapshots.
func (r *SnapshotRegistry) ActiveCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.active)
}

// Sweep marks expired snapshots aborted and returns how many were newly aborted.
func (r *SnapshotRegistry) Sweep() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.nowMs()
	n := 0
	for _, entry := range r.active {
		if !entry.aborted && now >= entry.expiresAtMs {
			entry.aborted = true
			entry.snapshot.Aborted = true
			n++
		}
	}
	return n
}

// RunSweeper periodically sweeps expired snapshots until ctx is cancelled.
func (r *SnapshotRegistry) RunSweeper(ctx context.Context, interval time.Duration) {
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
func (r *SnapshotRegistry) StartSweeper(interval time.Duration) func() {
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

// AdvanceCommit records the latest committed timestamp for SafeGCTs when no
// snapshot is active. It never moves backwards and returns the new latest.
func (r *SnapshotRegistry) AdvanceCommit(ts CommitTS) CommitTS {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ts > r.latest {
		r.latest = ts
	}
	return r.latest
}

// NoteCommit is an alias for AdvanceCommit.
func (r *SnapshotRegistry) NoteCommit(ts CommitTS) CommitTS { return r.AdvanceCommit(ts) }

// LatestCommit returns the last recorded commit timestamp.
func (r *SnapshotRegistry) LatestCommit() CommitTS {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.latest
}

// SafeGCTs returns the oldest active (non-expired, non-aborted) snapshot
// timestamp, or the latest commit timestamp when none is active.
func (r *SnapshotRegistry) SafeGCTs() CommitTS {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.nowMs()
	var oldest CommitTS
	found := false
	for _, entry := range r.active {
		if entry.aborted {
			continue
		}
		if now >= entry.expiresAtMs {
			entry.aborted = true
			entry.snapshot.Aborted = true
			continue
		}
		if !found || entry.snapshot.ReadTS < oldest {
			oldest = entry.snapshot.ReadTS
			found = true
		}
	}
	if found {
		return oldest
	}
	return r.latest
}

// Visible reports whether a version committed at commitTS is visible to
// snapshot. Aborted snapshots see nothing; committed versions with commitTS <=
// ReadTS are visible.
func Visible(commitTS CommitTS, snapshot Snapshot) bool {
	if snapshot.Aborted {
		return false
	}
	return commitTS <= snapshot.ReadTS
}

// VisibleVersion reports whether a version is visible, honoring its Deleted
// and an explicit aborted flag (helper for callers without Snapshot.Aborted).
func VisibleVersion(commitTS CommitTS, snapshot Snapshot, aborted bool, deleted bool) bool {
	if aborted || snapshot.Aborted || deleted {
		return false
	}
	return commitTS <= snapshot.ReadTS
}

func utoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
