package index

import (
	"context"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// TTLMetrics reports TTL sweeper counters for observability.
type TTLMetrics struct {
	Sweeps          uint64
	Skipped         uint64
	Expired         uint64
	Batches         uint64
	Errors          uint64
	LastSweepMS     int64
	LastDurationMS  int64
	TotalDurationMS int64
}

// TTLSweeper deletes documents ExpireAfterSecs after a date field.
//
// A sweep scans every TTL index managed by Manager for encoded expiry values
// <= nowMS (in expiry order), verifies the current document is still expired,
// then deletes the documents in batches through the injected normal delete path
// (Collection.DeleteOne or Delete) so index hooks, oplog/change streams,
// validators and policies all fire. The optional IsOwner predicate lets a
// replica set / shard owner gate sweeps so secondaries never delete.
type TTLSweeper struct {
	IntervalMS uint64
	BatchSize  int

	// Manager supplies the collection's TTL index catalog. Required.
	Manager *Manager
	// Collection, when set, is the normal document delete path: expired
	// documents are removed one at a time with Collection.DeleteOne.
	Collection *doc.CollectionHandle
	// Delete is an alternative batched delete callback (used when Collection is
	// nil or when a caller wants to override the delete path). It receives
	// explicit DocIDs and returns how many documents were deleted.
	Delete func(ctx context.Context, coll string, ids []core.DocID) (uint64, error)
	// IsOwner gates sweeps (leader predicate). Nil means "always owner".
	IsOwner func() bool
	// Now returns the current wall clock in milliseconds. Nil uses time.Now.
	Now func() int64
	// OnExpire is called after each successful delete batch.
	OnExpire func(coll string, ids []core.DocID)

	sweepMu  sync.Mutex
	lifeMu   sync.Mutex
	started  bool
	runID    uint64
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	expired  atomic.Uint64
	sweeps   atomic.Uint64
	skipped  atomic.Uint64
	batches  atomic.Uint64
	errors   atomic.Uint64
	lastMS   atomic.Int64
	lastDur  atomic.Int64
	totalDur atomic.Int64
}

// ValidateTTLSpec validates the TTL-specific parts of an index spec. Compound
// keys, non-ordered index kinds, negative expiry and empty key paths are
// rejected with KindValidation.
func ValidateTTLSpec(spec IndexSpec) error {
	if spec.ExpireAfterSecs == nil {
		return core.Newf(core.KindValidation, "TTL index requires expireAfterSeconds")
	}
	if spec.Kind != KindBTree {
		return core.Newf(core.KindValidation, "TTL index must be a single-field ordered index")
	}
	if len(spec.Keys) != 1 {
		return core.Newf(core.KindValidation, "TTL index cannot be compound (got %d keys)", len(spec.Keys))
	}
	if spec.Keys[0].Dir > Desc {
		return core.Newf(core.KindValidation, "invalid TTL index direction")
	}
	if *spec.ExpireAfterSecs < 0 {
		return core.Newf(core.KindValidation, "TTL expireAfterSeconds must be nonnegative")
	}
	if _, err := codec.ParsePath(spec.Keys[0].Path); err != nil {
		return err
	}
	return nil
}

// Metrics returns a snapshot of sweeper counters.
func (t *TTLSweeper) Metrics() TTLMetrics {
	return TTLMetrics{
		Sweeps:          t.sweeps.Load(),
		Skipped:         t.skipped.Load(),
		Expired:         t.expired.Load(),
		Batches:         t.batches.Load(),
		Errors:          t.errors.Load(),
		LastSweepMS:     t.lastMS.Load(),
		LastDurationMS:  t.lastDur.Load(),
		TotalDurationMS: t.totalDur.Load(),
	}
}

// Sweep runs one sweep against the collection TTL index at nowMS, returning the
// number of deleted documents.
func (t *TTLSweeper) Sweep(nowMS int64) (uint64, error) {
	return t.SweepContext(context.Background(), nowMS)
}

// SweepContext is Sweep with cancellation support. It checks the owner
// predicate and sweeps every TTL index in expiry order.
func (t *TTLSweeper) SweepContext(ctx context.Context, nowMS int64) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	start := time.Now()
	defer func() {
		d := time.Since(start).Milliseconds()
		t.lastDur.Store(d)
		t.totalDur.Add(d)
	}()
	t.sweepMu.Lock()
	defer t.sweepMu.Unlock()
	if t.IsOwner != nil && !t.IsOwner() {
		t.skipped.Add(1)
		return 0, nil
	}
	if t.Manager == nil {
		t.errors.Add(1)
		return 0, core.Newf(core.KindValidation, "TTL sweeper requires an index manager")
	}
	if t.Collection == nil && t.Delete == nil {
		t.errors.Add(1)
		return 0, core.Newf(core.KindValidation, "TTL sweeper requires a delete target")
	}
	specs := t.Manager.TTLIndexes()
	var deleted uint64
	for _, spec := range specs {
		if err := ctx.Err(); err != nil {
			t.errors.Add(1)
			return deleted, core.Wrap(core.KindTimeout, err, "TTL sweep canceled")
		}
		n, err := t.sweepSpec(ctx, spec, nowMS)
		deleted += n
		if err != nil {
			t.errors.Add(1)
			return deleted, err
		}
	}
	t.sweeps.Add(1)
	t.lastMS.Store(nowMS)
	return deleted, nil
}

func (t *TTLSweeper) sweepSpec(ctx context.Context, spec IndexSpec, nowMS int64) (uint64, error) {
	if err := ValidateTTLSpec(spec); err != nil {
		return 0, err
	}
	idx, ok := t.Manager.GetIndex(spec.Name)
	if !ok {
		return 0, nil
	}
	secs := *spec.ExpireAfterSecs
	if secs > math.MaxInt64/1000 {
		return 0, nil
	}
	expireMS := secs * 1000
	if nowMS < math.MinInt64+expireMS {
		return 0, nil
	}
	cutoff := nowMS - expireMS
	path, err := codec.ParsePath(spec.Keys[0].Path)
	if err != nil {
		return 0, err
	}
	collation, err := spec.keyCollation()
	if err != nil {
		return 0, err
	}
	dirs := make([]SortDir, len(spec.Keys))
	for i, k := range spec.Keys {
		dirs[i] = k.Dir
	}
	bound, err := EncodeTupleCollation([]core.Value{{Kind: core.KindDateTime, TimeMs: cutoff}}, dirs, collation)
	if err != nil {
		return 0, err
	}
	var lo, hi *IndexKey
	if spec.Keys[0].Dir == Desc {
		lo = &bound
	} else {
		hi = &bound
	}
	refs, err := idx.LookupRange(lo, hi)
	if err != nil {
		return 0, err
	}
	if len(refs) == 0 {
		return 0, nil
	}
	seen := make(map[uint64]bool, len(refs))
	ids := make([]core.DocID, 0, len(refs))
	for _, ref := range refs {
		if ref.DocID == 0 || seen[ref.DocID] {
			continue
		}
		seen[ref.DocID] = true
		ids = append(ids, core.DocID(ref.DocID))
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	batch := t.BatchSize
	if batch <= 0 {
		batch = 1000
	}
	var deleted uint64
	for start := 0; start < len(ids); start += batch {
		if err := ctx.Err(); err != nil {
			return deleted, core.Wrap(core.KindTimeout, err, "TTL sweep canceled")
		}
		end := min(start+batch, len(ids))
		chunk := ids[start:end]
		n, err := t.deleteBatch(ctx, spec, path, cutoff, chunk)
		t.batches.Add(1)
		deleted += n
		if errorCount := n; errorCount > 0 {
			t.expired.Add(n)
			if t.OnExpire != nil {
				t.OnExpire(t.Manager.collection, chunk)
			}
		}
		if err != nil {
			return deleted, err
		}
	}
	return deleted, nil
}

func (t *TTLSweeper) deleteBatch(ctx context.Context, spec IndexSpec, path codec.Path, cutoff int64, ids []core.DocID) (uint64, error) {
	if t.Collection == nil {
		if t.Delete == nil {
			return 0, core.Newf(core.KindValidation, "TTL sweeper requires a delete target")
		}
		return t.Delete(ctx, t.Manager.collection, ids)
	}
	_ = spec
	h := t.Collection
	var deleted uint64
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return deleted, core.Wrap(core.KindTimeout, err, "TTL sweep canceled")
		}
		rec, ok, err := ttlLookup(h.Store, h.Name, id)
		if err != nil {
			return deleted, err
		}
		if !ok || rec.Deleted {
			continue
		}
		document, err := codec.DecodeBSON(rec.Bytes)
		if err != nil {
			return deleted, err
		}
		vals := codec.GetPathAll(document, path)
		if len(vals) == 0 || vals[0].Kind != core.KindDateTime {
			continue
		}
		if vals[0].TimeMs > cutoff {
			continue
		}
		idVal, ok := codec.Get(document, "_id")
		if !ok {
			return deleted, core.Newf(core.KindCorrupt, "document %d has no _id", id)
		}
		filterJSON, err := codec.ToExtendedJSON(core.Document{{Key: "_id", Value: idVal.Clone()}})
		if err != nil {
			return deleted, err
		}
		filter, err := doc.ParseFilter(filterJSON)
		if err != nil {
			return deleted, err
		}
		res, err := h.DeleteOne(ctx, filter)
		if err != nil {
			return deleted, err
		}
		if res.DeletedCount > 0 {
			deleted++
		}
	}
	return deleted, nil
}

// Start launches the periodic sweep loop. IntervalMS defaults to 60s. Calling
// Start twice is a no-op; call Stop or cancel ctx to end the loop.
func (t *TTLSweeper) Start(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	t.lifeMu.Lock()
	defer t.lifeMu.Unlock()
	if t.started {
		return
	}
	interval := time.Duration(t.IntervalMS) * time.Millisecond
	if interval <= 0 {
		interval = 60 * time.Second
	}
	runCtx, cancel := context.WithCancel(ctx)
	t.runID++
	id := t.runID
	t.cancel = cancel
	t.started = true
	t.wg.Add(1)
	go func() {
		defer func() {
			t.lifeMu.Lock()
			if t.runID == id {
				cancel()
				t.cancel = nil
				t.started = false
			}
			t.lifeMu.Unlock()
			t.wg.Done()
		}()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				now := time.Now().UnixMilli()
				if t.Now != nil {
					now = t.Now()
				}
				_, _ = t.SweepContext(runCtx, now)
			}
		}
	}()
}

// Stop stops the periodic sweep loop and waits for the current tick to finish.
// Stopping a stopped sweeper is a no-op.
func (t *TTLSweeper) Stop() {
	t.lifeMu.Lock()
	if !t.started {
		t.lifeMu.Unlock()
		return
	}
	t.runID++
	cancel := t.cancel
	t.cancel = nil
	t.started = false
	t.lifeMu.Unlock()
	if cancel != nil {
		cancel()
	}
	t.wg.Wait()
}

func ttlLookup(store doc.CollectionStore, name string, id core.DocID) (storage.DocRecord, bool, error) {
	if getter, ok := store.(interface {
		GetDoc(string, core.DocID, storage.SnapshotTS) (storage.DocRecord, bool, error)
	}); ok {
		return getter.GetDoc(name, id, storage.SnapshotTS(math.MaxUint64))
	}
	var found storage.DocRecord
	var ok bool
	err := store.ScanDocs(name, storage.SnapshotTS(math.MaxUint64), func(r storage.DocRecord) error {
		if r.DocID == id && !r.Deleted {
			found, ok = r, true
		}
		return nil
	})
	return found, ok, err
}

// NewTTLSweeper builds a sweeper bound to a manager and delete path.
func NewTTLSweeper(m *Manager, collection *doc.CollectionHandle) *TTLSweeper {
	return &TTLSweeper{Manager: m, Collection: collection}
}
