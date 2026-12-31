package shard

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// reshardVersionSeq supplies globally monotonic record versions to coordinator
// writes so per-shard version comparisons stay ordered across shards and
// crashes (wall-clock seeded, strictly increasing).
var reshardVersionSeq atomic.Uint64

func nextReshardVersion() uint64 {
	now := uint64(time.Now().UnixNano())
	for {
		prev := reshardVersionSeq.Load()
		next := prev + 1
		if now > next {
			next = now
		}
		if reshardVersionSeq.CompareAndSwap(prev, next) {
			return next
		}
	}
}

// ReshardState is a resharding job state.
type ReshardState uint8

const (
	ReshardIdle ReshardState = iota
	ReshardDualWrite
	ReshardBackfill
	ReshardCatchUp
	ReshardCutover
	ReshardFailed
	ReshardComplete
)

func (s ReshardState) String() string {
	switch s {
	case ReshardDualWrite:
		return "dual_write"
	case ReshardBackfill:
		return "backfill"
	case ReshardCatchUp:
		return "catch_up"
	case ReshardCutover:
		return "cutover"
	case ReshardFailed:
		return "failed"
	case ReshardComplete:
		return "complete"
	default:
		return "idle"
	}
}

func reshardActive(state ReshardState) bool {
	switch state {
	case ReshardDualWrite, ReshardBackfill, ReshardCatchUp, ReshardCutover:
		return true
	}
	return false
}

// ReshardJob tracks an online resharding operation. It is persisted in the
// collection metadata after every phase so a crashed coordinator can resume.
//
// Protocol (Mongo 5.0+-like but cleaner):
//  1. reshardCollection writes the new shard key + target shards into config
//     (collection gets a resharding epoch + dual-write mode).
//  2. All writers dual-write to old and new shard spaces (or capture the change
//     feed at a fixed cluster time T).
//  3. Backfill: scan snapshot at T into new shards; then apply changes since T.
//  4. Catch-up + cutover: quiesce briefly (or use an epoch barrier), flip metadata
//     to the new shard key, drop old shard data, resume reads/writes on new routing.
//  5. Rollback: if failure before cutover, discard the new space and resume old routing.
type ReshardJob struct {
	ID           string
	Collection   string
	State        ReshardState
	FromKey      ShardKeySpec
	NewKey       ShardKeySpec
	NewChunks    []Chunk
	ReshardEpoch uint64
	// StagingNamespace holds the new-layout records until cutover commits.
	StagingNamespace string
	// SnapshotPos is the per-old-shard change sequence at snapshot time T.
	SnapshotPos map[core.ShardID]uint64
	// CaughtUpPos is the per-old-shard change sequence applied to staging.
	CaughtUpPos map[core.ShardID]uint64
	// CutoverStage persists crash-safe cutover sub-progress ("", "copied",
	// "committed") before destructive cleanup runs.
	CutoverStage string
	Committed    bool
	Attempts     int
	StartedAt    time.Time
	UpdatedAt    time.Time

	coord *ReshardCoordinator
}

// Step advances the resharding state machine by one phase.
func (j *ReshardJob) Step() (ReshardState, error) {
	if j == nil {
		return ReshardIdle, core.Newf(core.KindValidation, "nil reshard job")
	}
	if j.coord == nil {
		return j.State, core.Newf(core.KindInternal, "reshard job is detached from its coordinator")
	}
	st, err := j.coord.Advance()
	if err == nil {
		j.State = st
	}
	return st, err
}

func cloneShardKeySpec(k ShardKeySpec) ShardKeySpec {
	out := k
	if k.Fields != nil {
		out.Fields = append([]string(nil), k.Fields...)
	}
	return out
}

func cloneShardIDMap(m map[core.ShardID]uint64) map[core.ShardID]uint64 {
	if m == nil {
		return nil
	}
	out := make(map[core.ShardID]uint64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func cloneReshardJob(j *ReshardJob) *ReshardJob {
	if j == nil {
		return nil
	}
	cp := *j
	cp.FromKey = cloneShardKeySpec(j.FromKey)
	cp.NewKey = cloneShardKeySpec(j.NewKey)
	if j.NewChunks != nil {
		cp.NewChunks = make([]Chunk, len(j.NewChunks))
		for i, ch := range j.NewChunks {
			cp.NewChunks[i] = cloneChunk(ch)
		}
	}
	cp.SnapshotPos = cloneShardIDMap(j.SnapshotPos)
	cp.CaughtUpPos = cloneShardIDMap(j.CaughtUpPos)
	cp.coord = nil
	return &cp
}

// ReshardSpec describes a requested online resharding.
type ReshardSpec struct {
	ID           string
	Collection   string
	NewKey       ShardKeySpec
	NewChunks    []Chunk        // explicit new layout; when empty derived from TargetShards + data
	TargetShards []core.ShardID // optional target shards for auto layout
}

// ReshardMetrics reports resharding counters.
type ReshardMetrics struct {
	JobsStarted    uint64
	JobsCompleted  uint64
	Rollbacks      uint64
	Failures       uint64
	RecordsCopied  uint64
	ChangesApplied uint64
	BytesCopied    int64
	CurrentState   ReshardState
}

// ReshardCoordinator drives online resharding for one collection using the
// shared metadata ConfigStore and ShardData. All metadata transitions and
// writes are serialized so the epoch-barrier cutover cannot lose a write.
type ReshardCoordinator struct {
	Store      ConfigStore
	Data       ShardData
	Collection string
	Now        func() time.Time
	// FailureHook, when set, is called before executing each phase and can fail
	// the step (used to test rollback/crash paths).
	FailureHook      func(phase ReshardState) error
	MaxCatchUpRounds int

	mu      sync.Mutex
	metrics ReshardMetrics
}

// NewReshardCoordinator creates a resharding coordinator for collection.
func NewReshardCoordinator(store ConfigStore, data ShardData, collection string) (*ReshardCoordinator, error) {
	if store == nil {
		return nil, core.Newf(core.KindValidation, "reshard coordinator requires a config store")
	}
	if data == nil {
		return nil, core.Newf(core.KindValidation, "reshard coordinator requires shard data")
	}
	if strings.TrimSpace(collection) == "" {
		return nil, core.Newf(core.KindValidation, "reshard coordinator requires a collection namespace")
	}
	return &ReshardCoordinator{Store: store, Data: data, Collection: collection, MaxCatchUpRounds: 64}, nil
}

func (c *ReshardCoordinator) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func (c *ReshardCoordinator) inc(fn func(*ReshardMetrics)) {
	c.metricsMuLock()
	fn(&c.metrics)
	c.mu.Unlock()
}

// metrics update helper that assumes c.mu is NOT held.
func (c *ReshardCoordinator) metricsMuLock() { c.mu.Lock() }

// Metrics returns a snapshot of resharding counters.
func (c *ReshardCoordinator) Metrics() ReshardMetrics {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.metrics
}

func (c *ReshardCoordinator) mutateConfig(fn func(cfg *ClusterConfig) (bool, error)) error {
	const maxAttempts = 64
	for attempt := 0; attempt < maxAttempts; attempt++ {
		cfg, err := c.Store.Load()
		if err != nil {
			return err
		}
		next := cloneClusterConfig(cfg)
		changed, err := fn(&next)
		if err != nil {
			return err
		}
		if !changed {
			return nil
		}
		next.Version = cfg.Version + 1
		if err := c.Store.CompareAndSwap(cfg.Version, next); err != nil {
			if IsStaleConfig(err) {
				continue
			}
			return err
		}
		return nil
	}
	return StaleConfigError(0, 0)
}

func (c *ReshardCoordinator) updateJob(jobID string, fn func(cfg *ClusterConfig, coll *CollectionConfig, job *ReshardJob) (bool, error)) error {
	return c.mutateConfig(func(cfg *ClusterConfig) (bool, error) {
		coll, ok := cfg.Collections[c.Collection]
		if !ok {
			return false, ChunkNotFoundError(c.Collection, "collection metadata missing")
		}
		if coll.Reshard == nil || coll.Reshard.ID != jobID {
			return false, &core.Error{Kind: core.KindConflict, Msg: "reshard job no longer active", Details: map[string]string{"reason": "reshard_state_changed", "job": jobID}}
		}
		changed, err := fn(cfg, &coll, coll.Reshard)
		if err != nil || !changed {
			return changed, err
		}
		cfg.Collections[c.Collection] = coll
		cfg.Epoch++
		return true, nil
	})
}

// SetShardKey updates the collection's current shard key metadata when no
// reshard is in progress.
func (c *ReshardCoordinator) SetShardKey(spec ShardKeySpec) error {
	if err := spec.Validate(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mutateConfig(func(cfg *ClusterConfig) (bool, error) {
		coll, ok := cfg.Collections[c.Collection]
		if !ok {
			return false, ChunkNotFoundError(c.Collection, "collection metadata missing")
		}
		if coll.Reshard != nil {
			return false, core.Newf(core.KindConflict, "cannot change shard key during an active reshard")
		}
		coll.ShardKey = cloneShardKeySpec(spec)
		cfg.Collections[c.Collection] = coll
		cfg.Epoch++
		return true, nil
	})
}

// CurrentJob returns a copy of the collection's reshard job (or nil).
func (c *ReshardCoordinator) CurrentJob() (*ReshardJob, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cfg, err := c.Store.Load()
	if err != nil {
		return nil, err
	}
	coll, ok := cfg.Collections[c.Collection]
	if !ok || coll.Reshard == nil {
		return nil, nil
	}
	job := cloneReshardJob(coll.Reshard)
	job.coord = c
	return job, nil
}

func docIDKeyFromValue(v core.Value) ([]byte, error) {
	return extractShardKey(ShardKeySpec{Fields: []string{"_id"}, Strategy: ShardRange}, core.Document{{Key: "_id", Value: v}})
}

func docIDKey(doc core.Document) ([]byte, error) {
	v, ok := codec.Get(doc, "_id")
	if !ok {
		return nil, core.Newf(core.KindValidation, "document is missing _id")
	}
	return docIDKeyFromValue(v)
}

func routeChunks(chunks []Chunk, key []byte) (core.ShardID, error) {
	for _, ch := range chunks {
		if ch.Contains(key) {
			return ch.Shard, nil
		}
	}
	return 0, core.Newf(core.KindNotFound, "no chunk covers shard key")
}

func distinctShards(chunks []Chunk) []core.ShardID {
	seen := map[core.ShardID]bool{}
	var out []core.ShardID
	for _, ch := range chunks {
		if !seen[ch.Shard] {
			seen[ch.Shard] = true
			out = append(out, ch.Shard)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func distinctNewShards(job *ReshardJob) []core.ShardID { return distinctShards(job.NewChunks) }

func stagingNamespaceFor(collection, id string) string {
	return collection + "#reshard#" + id
}

func autoChunksForKeys(collection string, keys [][]byte, shards []core.ShardID) []Chunk {
	if len(shards) == 0 {
		return nil
	}
	sortedShards := append([]core.ShardID(nil), shards...)
	sort.Slice(sortedShards, func(i, j int) bool { return sortedShards[i] < sortedShards[j] })
	uniq := make([][]byte, 0, len(keys))
	sortedKeys := make([][]byte, len(keys))
	for i, k := range keys {
		sortedKeys[i] = append([]byte(nil), k...)
	}
	sort.Slice(sortedKeys, func(i, j int) bool { return bytes.Compare(sortedKeys[i], sortedKeys[j]) < 0 })
	for _, k := range sortedKeys {
		if len(uniq) > 0 && bytes.Equal(uniq[len(uniq)-1], k) {
			continue
		}
		uniq = append(uniq, k)
	}
	n := len(sortedShards)
	if len(uniq) == 0 || n == 1 {
		return []Chunk{{Namespace: collection, Min: nil, Max: nil, Shard: sortedShards[0], Epoch: 1}}
	}
	chunkCount := n
	if len(uniq) < chunkCount {
		chunkCount = len(uniq)
	}
	if chunkCount < 1 {
		chunkCount = 1
	}
	var bounds [][]byte
	for i := 1; i < chunkCount; i++ {
		idx := (len(uniq) * i) / chunkCount
		if idx <= 0 {
			idx = 1
		}
		if idx >= len(uniq) {
			idx = len(uniq) - 1
		}
		b := uniq[idx]
		if len(bounds) > 0 && bytes.Compare(bounds[len(bounds)-1], b) >= 0 {
			continue
		}
		bounds = append(bounds, append([]byte(nil), b...))
	}
	out := make([]Chunk, 0, len(bounds)+1)
	prev := []byte(nil)
	for i, b := range bounds {
		out = append(out, Chunk{Namespace: collection, Min: prev, Max: b, Shard: sortedShards[i], Epoch: 1})
		prev = b
	}
	out = append(out, Chunk{Namespace: collection, Min: prev, Max: nil, Shard: sortedShards[len(bounds)], Epoch: 1})
	return out
}

func normalizeNewChunks(collection string, chunks []Chunk, cfg *ClusterConfig) ([]Chunk, error) {
	if len(chunks) == 0 {
		return nil, core.Newf(core.KindValidation, "new layout requires at least one chunk")
	}
	out := make([]Chunk, len(chunks))
	for i, ch := range chunks {
		cp := cloneChunk(ch)
		cp.Namespace = collection
		if _, ok := cfg.Shards[cp.Shard]; !ok {
			return nil, core.Newf(core.KindNotFound, "target shard %d does not exist", cp.Shard)
		}
		if cp.Min != nil && cp.Max != nil && bytes.Compare(cp.Min, cp.Max) >= 0 {
			return nil, core.Newf(core.KindValidation, "chunk min must be less than max")
		}
		out[i] = cp
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Min == nil {
			return out[j].Min != nil
		}
		if out[j].Min == nil {
			return false
		}
		return bytes.Compare(out[i].Min, out[j].Min) < 0
	})
	if err := validateChunkCoverage(collection, out); err != nil {
		return nil, err
	}
	if len(out) > 0 && out[0].Min != nil {
		return nil, core.Newf(core.KindValidation, "new chunk layout must start at nil min")
	}
	if len(out) > 0 && out[len(out)-1].Max != nil {
		return nil, core.Newf(core.KindValidation, "new chunk layout must end at nil max")
	}
	return out, nil
}

func copyIDMap(m map[core.ShardID]uint64) map[core.ShardID]uint64 {
	out := make(map[core.ShardID]uint64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func (c *ReshardCoordinator) scanOldDocuments(cfg *ClusterConfig, coll CollectionConfig) ([]core.Document, error) {
	shards := distinctShards(coll.Chunks)
	var docs []core.Document
	for _, shard := range shards {
		recs, _, err := c.Data.Snapshot(shard, c.Collection, nil, nil)
		if err != nil {
			return nil, err
		}
		for _, rec := range recs {
			if rec.Deleted {
				continue
			}
			doc, err := codec.DecodeBSON(rec.Value)
			if err != nil {
				return nil, core.Wrap(core.KindCorrupt, err, "decode document during reshard")
			}
			docs = append(docs, doc)
		}
	}
	return docs, nil
}

// StartReshard persists a new ReshardJob in DualWrite state and returns it.
func (c *ReshardCoordinator) StartReshard(spec ReshardSpec) (*ReshardJob, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if spec.Collection != "" && spec.Collection != c.Collection {
		return nil, core.Newf(core.KindValidation, "reshard spec collection %q does not match coordinator %q", spec.Collection, c.Collection)
	}
	if err := spec.NewKey.Validate(); err != nil {
		return nil, err
	}
	cfg, err := c.Store.Load()
	if err != nil {
		return nil, err
	}
	coll, ok := cfg.Collections[c.Collection]
	if !ok {
		return nil, ChunkNotFoundError(c.Collection, "collection metadata missing")
	}
	if coll.Reshard != nil && reshardActive(coll.Reshard.State) {
		return nil, core.Newf(core.KindConflict, "reshard already in progress for %s", c.Collection)
	}
	if coll.Reshard != nil && coll.Reshard.Committed {
		return nil, core.Newf(core.KindConflict, "previous reshard cleanup still pending for %s", c.Collection)
	}
	newChunks := spec.NewChunks
	if len(newChunks) == 0 {
		targets := append([]core.ShardID(nil), spec.TargetShards...)
		if len(targets) == 0 {
			targets = distinctShards(coll.Chunks)
		}
		for _, id := range targets {
			if _, ok := cfg.Shards[id]; !ok {
				return nil, core.Newf(core.KindNotFound, "target shard %d does not exist", id)
			}
		}
		docs, derr := c.scanOldDocuments(&cfg, coll)
		if derr != nil {
			return nil, derr
		}
		keys := make([][]byte, 0, len(docs))
		for _, doc := range docs {
			k, kerr := extractShardKey(spec.NewKey, doc)
			if kerr != nil {
				return nil, kerr
			}
			keys = append(keys, k)
		}
		newChunks = autoChunksForKeys(c.Collection, keys, targets)
	} else {
		newChunks, err = normalizeNewChunks(c.Collection, newChunks, &cfg)
		if err != nil {
			return nil, err
		}
	}
	if len(newChunks) == 0 {
		return nil, core.Newf(core.KindValidation, "new layout has no chunks")
	}
	id := spec.ID
	if id == "" {
		id = fmt.Sprintf("%s:reshard:%d", c.Collection, coll.Epoch+1)
	}
	now := c.now()
	job := &ReshardJob{
		ID:               id,
		Collection:       c.Collection,
		State:            ReshardDualWrite,
		FromKey:          cloneShardKeySpec(coll.ShardKey),
		NewKey:           cloneShardKeySpec(spec.NewKey),
		NewChunks:        newChunks,
		ReshardEpoch:     coll.Epoch + 1,
		StagingNamespace: stagingNamespaceFor(c.Collection, id),
		SnapshotPos:      map[core.ShardID]uint64{},
		CaughtUpPos:      map[core.ShardID]uint64{},
		StartedAt:        now,
		UpdatedAt:        now,
	}
	if err := c.mutateConfig(func(cfg *ClusterConfig) (bool, error) {
		coll, ok := cfg.Collections[c.Collection]
		if !ok {
			return false, ChunkNotFoundError(c.Collection, "collection metadata missing")
		}
		if coll.Reshard != nil && coll.Reshard.State != ReshardFailed && coll.Reshard.State != ReshardComplete {
			return false, core.Newf(core.KindConflict, "reshard already in progress for %s", c.Collection)
		}
		coll.Reshard = cloneReshardJob(job)
		cfg.Collections[c.Collection] = coll
		cfg.Epoch++
		return true, nil
	}); err != nil {
		return nil, err
	}
	c.metrics.JobsStarted++
	c.metrics.CurrentState = ReshardDualWrite
	out := cloneReshardJob(job)
	out.coord = c
	return out, nil
}

func (c *ReshardCoordinator) applyRecordToStaging(job *ReshardJob, rec ShardRecord) error {
	if rec.Deleted {
		return c.applyTombstoneToStaging(job, nil, rec.Version, rec.Key)
	}
	doc, err := codec.DecodeBSON(rec.Value)
	if err != nil {
		return core.Wrap(core.KindCorrupt, err, "decode record during reshard")
	}
	newKey, err := extractShardKey(job.NewKey, doc)
	if err != nil {
		return err
	}
	newShard, err := routeChunks(job.NewChunks, newKey)
	if err != nil {
		return err
	}
	// The new shard-key field may have changed since an earlier write, which
	// would leave a stale staging copy on the former new-owner shard. Clear
	// every new target shard at this version before applying the live record to
	// its current owner.
	for _, shard := range distinctNewShards(job) {
		tomb := ShardRecord{Key: append([]byte(nil), rec.Key...), Version: rec.Version, Deleted: true}
		if err := c.Data.Apply(shard, job.StagingNamespace, []ShardRecord{tomb}); err != nil {
			return err
		}
	}
	cp := cloneRecord(rec)
	cp.Deleted = false
	if err := c.Data.Apply(newShard, job.StagingNamespace, []ShardRecord{cp}); err != nil {
		return err
	}
	c.metrics.RecordsCopied++
	c.metrics.BytesCopied += int64(len(rec.Key) + len(rec.Value))
	return nil
}

func (c *ReshardCoordinator) applyTombstoneToStaging(job *ReshardJob, doc core.Document, version uint64, key []byte) error {
	// A delete (or a change missing the post-image) cannot identify which new
	// owner shard held the staging record; clear the key on every target shard
	// so no stale copy can resurrect it.
	_ = doc
	for _, shard := range distinctNewShards(job) {
		tomb := ShardRecord{Key: append([]byte(nil), key...), Version: version, Deleted: true}
		if err := c.Data.Apply(shard, job.StagingNamespace, []ShardRecord{tomb}); err != nil {
			return err
		}
	}
	return nil
}

func (c *ReshardCoordinator) loadJobLocked() (ClusterConfig, *ReshardJob, error) {
	cfg, err := c.Store.Load()
	if err != nil {
		return ClusterConfig{}, nil, err
	}
	coll, ok := cfg.Collections[c.Collection]
	if !ok {
		return cfg, nil, ChunkNotFoundError(c.Collection, "collection metadata missing")
	}
	if coll.Reshard == nil {
		return cfg, nil, nil
	}
	return cfg, coll.Reshard, nil
}

// Advance executes the next resharding phase and returns the resulting state.
func (c *ReshardCoordinator) Advance() (ReshardState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cfg, job, err := c.loadJobLocked()
	if err != nil {
		return ReshardIdle, err
	}
	if job == nil {
		return ReshardIdle, nil
	}
	state := job.State
	if !reshardActive(state) {
		return state, nil
	}
	if c.FailureHook != nil {
		if ferr := c.FailureHook(state); ferr != nil {
			c.metrics.Failures++
			return state, ferr
		}
	}
	switch state {
	case ReshardDualWrite:
		return c.phaseDualWrite(cfg, job)
	case ReshardBackfill:
		return c.phaseBackfill(job)
	case ReshardCatchUp:
		return c.phaseCatchUp(job)
	case ReshardCutover:
		return c.phaseCutover(cfg, job)
	default:
		return state, nil
	}
}

func (c *ReshardCoordinator) phaseDualWrite(cfg ClusterConfig, job *ReshardJob) (ReshardState, error) {
	coll, ok := cfg.Collections[c.Collection]
	if !ok {
		return job.State, ChunkNotFoundError(c.Collection, "collection metadata missing")
	}
	pos := make(map[core.ShardID]uint64)
	for _, shard := range distinctShards(coll.Chunks) {
		_, upto, err := c.Data.Snapshot(shard, c.Collection, nil, nil)
		if err != nil {
			c.metrics.Failures++
			return job.State, err
		}
		pos[shard] = upto
	}
	err := c.updateJob(job.ID, func(cfg *ClusterConfig, coll *CollectionConfig, j *ReshardJob) (bool, error) {
		if j.State != ReshardDualWrite {
			return false, core.Newf(core.KindConflict, "reshard job state changed")
		}
		j.SnapshotPos = copyIDMap(pos)
		j.CaughtUpPos = copyIDMap(pos)
		j.State = ReshardBackfill
		j.Attempts++
		j.UpdatedAt = c.now()
		return true, nil
	})
	if err != nil {
		c.metrics.Failures++
		return job.State, err
	}
	c.metrics.CurrentState = ReshardBackfill
	return ReshardBackfill, nil
}

func (c *ReshardCoordinator) phaseBackfill(job *ReshardJob) (ReshardState, error) {
	shards := make([]core.ShardID, 0, len(job.SnapshotPos))
	for shard := range job.SnapshotPos {
		shards = append(shards, shard)
	}
	sort.Slice(shards, func(i, j int) bool { return shards[i] < shards[j] })
	for _, shard := range shards {
		recs, _, err := c.Data.Snapshot(shard, c.Collection, nil, nil)
		if err != nil {
			c.metrics.Failures++
			return job.State, err
		}
		for _, rec := range recs {
			if rec.Deleted {
				continue
			}
			if err := c.applyRecordToStaging(job, rec); err != nil {
				c.metrics.Failures++
				return job.State, err
			}
		}
	}
	err := c.updateJob(job.ID, func(cfg *ClusterConfig, coll *CollectionConfig, j *ReshardJob) (bool, error) {
		if j.State != ReshardBackfill {
			return false, core.Newf(core.KindConflict, "reshard job state changed")
		}
		j.State = ReshardCatchUp
		j.Attempts++
		j.UpdatedAt = c.now()
		return true, nil
	})
	if err != nil {
		c.metrics.Failures++
		return job.State, err
	}
	c.metrics.CurrentState = ReshardCatchUp
	return ReshardCatchUp, nil
}

func (c *ReshardCoordinator) applyChangesSince(job *ReshardJob, pos map[core.ShardID]uint64) (int, error) {
	shards := make([]core.ShardID, 0, len(pos))
	for shard := range pos {
		shards = append(shards, shard)
	}
	sort.Slice(shards, func(i, j int) bool { return shards[i] < shards[j] })
	type changeEntry struct {
		shard core.ShardID
		rec   ShardRecord
	}
	var entries []changeEntry
	nextPos := copyIDMap(pos)
	for _, shard := range shards {
		changes, upto, err := c.Data.ChangesSince(shard, c.Collection, pos[shard])
		if err != nil {
			return 0, err
		}
		for _, change := range changes {
			entries = append(entries, changeEntry{shard: shard, rec: change})
		}
		if upto > nextPos[shard] {
			nextPos[shard] = upto
		}
	}
	// Replay across shards in global version order (tombstones before a live
	// write with the same version) so document moves between new-layout shards
	// converge deterministically.
	sort.SliceStable(entries, func(i, j int) bool {
		a, b := entries[i], entries[j]
		if a.rec.Version != b.rec.Version {
			return a.rec.Version < b.rec.Version
		}
		if a.rec.Deleted != b.rec.Deleted {
			return a.rec.Deleted
		}
		if a.shard != b.shard {
			return a.shard < b.shard
		}
		return bytes.Compare(a.rec.Key, b.rec.Key) < 0
	})
	total := 0
	for _, entry := range entries {
		if err := c.applyRecordToStaging(job, entry.rec); err != nil {
			return total, err
		}
		total++
	}
	for shard, upto := range nextPos {
		if upto > pos[shard] {
			pos[shard] = upto
		}
	}
	if total > 0 {
		c.metrics.ChangesApplied += uint64(total)
	}
	return total, nil
}

func (c *ReshardCoordinator) phaseCatchUp(job *ReshardJob) (ReshardState, error) {
	pos := copyIDMap(job.CaughtUpPos)
	if pos == nil {
		pos = make(map[core.ShardID]uint64)
	}
	rounds := c.MaxCatchUpRounds
	if rounds <= 0 {
		rounds = 64
	}
	converged := false
	for round := 0; round < rounds; round++ {
		n, err := c.applyChangesSince(job, pos)
		if err != nil {
			c.metrics.Failures++
			return job.State, err
		}
		if n == 0 {
			converged = true
			break
		}
	}
	next := ReshardCutover
	if !converged {
		next = ReshardCatchUp
	}
	err := c.updateJob(job.ID, func(cfg *ClusterConfig, coll *CollectionConfig, j *ReshardJob) (bool, error) {
		if j.State != ReshardCatchUp {
			return false, core.Newf(core.KindConflict, "reshard job state changed")
		}
		j.CaughtUpPos = copyIDMap(pos)
		j.State = next
		j.Attempts++
		j.UpdatedAt = c.now()
		return true, nil
	})
	if err != nil {
		c.metrics.Failures++
		return job.State, err
	}
	c.metrics.CurrentState = next
	return next, nil
}

func (c *ReshardCoordinator) copyStagingToMain(job *ReshardJob) error {
	for _, shard := range distinctNewShards(job) {
		recs, _, err := c.Data.Snapshot(shard, job.StagingNamespace, nil, nil)
		if err != nil {
			return err
		}
		var live []ShardRecord
		for _, rec := range recs {
			if rec.Deleted {
				continue
			}
			live = append(live, cloneRecord(rec))
			c.metrics.RecordsCopied++
			c.metrics.BytesCopied += int64(len(rec.Key) + len(rec.Value))
		}
		if len(live) > 0 {
			if err := c.Data.Apply(shard, c.Collection, live); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *ReshardCoordinator) phaseCutover(cfg ClusterConfig, job *ReshardJob) (ReshardState, error) {
	if !job.Committed {
		pos := copyIDMap(job.CaughtUpPos)
		if pos == nil {
			pos = make(map[core.ShardID]uint64)
		}
		stage := job.CutoverStage
		if stage == "" {
			// Epoch barrier: while the coordinator lock is held no new writes can
			// land; catch up any remaining changes before committing metadata.
			if _, err := c.applyChangesSince(job, pos); err != nil {
				c.metrics.Failures++
				return job.State, err
			}
			// Persist the caught-up position and the cutover substage BEFORE any
			// destructive cleanup, so a crash resume never re-runs catch-up over
			// cleanup tombstones in the old shard change log.
			err := c.updateJob(job.ID, func(cfg *ClusterConfig, coll *CollectionConfig, j *ReshardJob) (bool, error) {
				if j.State != ReshardCutover || j.Committed {
					return false, core.Newf(core.KindConflict, "reshard cutover state changed")
				}
				j.CaughtUpPos = copyIDMap(pos)
				j.CutoverStage = "copied"
				j.Attempts++
				j.UpdatedAt = c.now()
				return true, nil
			})
			if err != nil {
				c.metrics.Failures++
				return job.State, err
			}
			stage = "copied"
			job.CutoverStage = "copied"
			job.CaughtUpPos = copyIDMap(pos)
		}
		if stage == "copied" {
			// Copy staging into the live namespace, clear every old-layout shard
			// range, then copy again so shards shared between old and new layout
			// hold only the new-layout records. All steps are idempotent, so a
			// crash before commit simply repeats them on resume.
			if err := c.copyStagingToMain(job); err != nil {
				c.metrics.Failures++
				return job.State, err
			}
			oldShards := make([]core.ShardID, 0, len(job.SnapshotPos))
			for shard := range job.SnapshotPos {
				oldShards = append(oldShards, shard)
			}
			sort.Slice(oldShards, func(i, j int) bool { return oldShards[i] < oldShards[j] })
			for _, shard := range oldShards {
				if err := c.Data.DeleteRange(shard, c.Collection, nil, nil); err != nil {
					c.metrics.Failures++
					return job.State, err
				}
			}
			if err := c.copyStagingToMain(job); err != nil {
				c.metrics.Failures++
				return job.State, err
			}
			err := c.updateJob(job.ID, func(cfg *ClusterConfig, coll *CollectionConfig, j *ReshardJob) (bool, error) {
				if j.State != ReshardCutover || j.Committed {
					return false, core.Newf(core.KindConflict, "reshard cutover state changed")
				}
				j.CaughtUpPos = copyIDMap(pos)
				j.CutoverStage = "committed"
				j.Committed = true
				j.Attempts++
				j.UpdatedAt = c.now()
				coll.Chunks = make([]Chunk, len(j.NewChunks))
				for i, ch := range j.NewChunks {
					coll.Chunks[i] = cloneChunk(ch)
				}
				coll.Epoch = j.ReshardEpoch
				coll.ShardKey = cloneShardKeySpec(j.NewKey)
				cfg.Collections[c.Collection] = *coll
				return true, nil
			})
			if err != nil {
				c.metrics.Failures++
				return job.State, err
			}
		}
		c.metrics.CurrentState = ReshardCutover
		return ReshardCutover, nil
	}
	// Committed: drop the staging namespace and remove the job metadata.
	if err := c.cleanupAfterCutover(job); err != nil {
		c.metrics.Failures++
		return job.State, err
	}
	err := c.updateJob(job.ID, func(cfg *ClusterConfig, coll *CollectionConfig, j *ReshardJob) (bool, error) {
		if !j.Committed {
			return false, core.Newf(core.KindConflict, "reshard job not committed")
		}
		coll.Reshard = nil
		cfg.Collections[c.Collection] = *coll
		return true, nil
	})
	if err != nil {
		c.metrics.Failures++
		return job.State, err
	}
	c.metrics.JobsCompleted++
	c.metrics.CurrentState = ReshardComplete
	return ReshardComplete, nil
}

func (c *ReshardCoordinator) cleanupAfterCutover(job *ReshardJob) error {
	for _, shard := range distinctNewShards(job) {
		if err := c.Data.DeleteRange(shard, job.StagingNamespace, nil, nil); err != nil {
			return err
		}
	}
	return nil
}

// Rollback aborts an uncommitted reshard, discarding the staging space and
// leaving the original routing/data intact. It fails after cutover commit.
func (c *ReshardCoordinator) Rollback() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, job, err := c.loadJobLocked()
	if err != nil {
		return err
	}
	if job == nil {
		return nil
	}
	if job.Committed {
		return core.Newf(core.KindConflict, "cannot rollback after cutover commit")
	}
	for _, shard := range distinctNewShards(job) {
		if err := c.Data.DeleteRange(shard, job.StagingNamespace, nil, nil); err != nil {
			return err
		}
	}
	if err := c.updateJob(job.ID, func(cfg *ClusterConfig, coll *CollectionConfig, j *ReshardJob) (bool, error) {
		coll.Reshard = nil
		cfg.Collections[c.Collection] = *coll
		return true, nil
	}); err != nil {
		return err
	}
	c.metrics.Rollbacks++
	c.metrics.CurrentState = ReshardFailed
	return nil
}

// Resume drives the persisted job through all remaining phases. It is safe to
// call on a fresh coordinator after a crash at any persisted state.
func (c *ReshardCoordinator) Resume() (ReshardState, error) {
	last := ReshardIdle
	for i := 0; i < 10000; i++ {
		st, err := c.Advance()
		if err != nil {
			return st, err
		}
		last = st
		if st == ReshardComplete || st == ReshardIdle {
			return st, nil
		}
	}
	return last, core.Newf(core.KindTimeout, "reshard did not converge in %d steps", 10000)
}

func (c *ReshardCoordinator) layoutFor(cfg ClusterConfig, coll CollectionConfig) (keySpec ShardKeySpec, chunks []Chunk, namespace string, job *ReshardJob) {
	job = coll.Reshard
	if job != nil && reshardActive(job.State) && !job.Committed {
		return job.FromKey, coll.Chunks, c.Collection, job
	}
	return coll.ShardKey, coll.Chunks, c.Collection, job
}

func (c *ReshardCoordinator) findLiveRecordLocked(cfg ClusterConfig, coll CollectionConfig, idKey []byte) (core.Document, core.ShardID, []byte, bool, error) {
	keySpec, chunks, ns, _ := c.layoutFor(cfg, coll)
	for _, shard := range distinctShards(chunks) {
		recs, _, err := c.Data.Snapshot(shard, ns, nil, nil)
		if err != nil {
			return nil, 0, nil, false, err
		}
		for _, rec := range recs {
			if rec.Deleted || !bytes.Equal(rec.Key, idKey) {
				continue
			}
			doc, derr := codec.DecodeBSON(rec.Value)
			if derr != nil {
				return nil, 0, nil, false, core.Wrap(core.KindCorrupt, derr, "decode document during reshard")
			}
			sk, kerr := extractShardKey(keySpec, doc)
			if kerr != nil {
				return nil, 0, nil, false, kerr
			}
			owner, rerr := routeChunks(chunks, sk)
			if rerr != nil {
				return nil, 0, nil, false, rerr
			}
			if owner == shard {
				return doc, shard, rec.Value, true, nil
			}
		}
	}
	return nil, 0, nil, false, nil
}

// Put writes a document through the resharding coordinator. Before cutover it
// dual-writes to the old layout and the new staging space; after cutover it
// writes directly to the new layout.
func (c *ReshardCoordinator) Put(ctx context.Context, doc core.Document) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return core.Wrap(core.KindTimeout, err, "reshard write canceled")
		}
	}
	if doc == nil {
		return core.Newf(core.KindValidation, "document must not be nil")
	}
	data, err := codec.EncodeBSON(doc)
	if err != nil {
		return core.Wrap(core.KindValidation, err, "encode document")
	}
	idKey, err := docIDKey(doc)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	cfg, err := c.Store.Load()
	if err != nil {
		return err
	}
	coll, ok := cfg.Collections[c.Collection]
	if !ok {
		return ChunkNotFoundError(c.Collection, "collection metadata missing")
	}
	job := coll.Reshard
	if job != nil && reshardActive(job.State) && !job.Committed {
		oldKey, kerr := extractShardKey(job.FromKey, doc)
		if kerr != nil {
			return kerr
		}
		oldShard, rerr := routeChunks(coll.Chunks, oldKey)
		if rerr != nil {
			return rerr
		}
		newKey, nkerr := extractShardKey(job.NewKey, doc)
		if nkerr != nil {
			return nkerr
		}
		newShard, nrerr := routeChunks(job.NewChunks, newKey)
		if nrerr != nil {
			return nrerr
		}
		tombVersion := nextReshardVersion()
		version := nextReshardVersion()
		// Old main layout: tombstone a previous copy if the document moved, then
		// apply the live record on its old owner shard (change-log tracked).
		for _, shard := range c.liveCopyShards(coll.Chunks, c.Collection, idKey) {
			if shard == oldShard {
				continue
			}
			tomb := ShardRecord{Key: append([]byte(nil), idKey...), Version: tombVersion, Deleted: true}
			if err := c.Data.Apply(shard, c.Collection, []ShardRecord{tomb}); err != nil {
				return err
			}
		}
		oldRec := ShardRecord{Key: append([]byte(nil), idKey...), Value: append([]byte(nil), data...), Version: version}
		if err := c.Data.Apply(oldShard, c.Collection, []ShardRecord{oldRec}); err != nil {
			return err
		}
		// New staging layout: clear any stale copy (the new key may have changed)
		// then apply the live record on its new owner shard.
		for _, shard := range distinctNewShards(job) {
			tomb := ShardRecord{Key: append([]byte(nil), idKey...), Version: version, Deleted: true}
			if err := c.Data.Apply(shard, job.StagingNamespace, []ShardRecord{tomb}); err != nil {
				return err
			}
		}
		staged := ShardRecord{Key: append([]byte(nil), idKey...), Value: append([]byte(nil), data...), Version: version}
		return c.Data.Apply(newShard, job.StagingNamespace, []ShardRecord{staged})
	}
	keySpec := coll.ShardKey
	chunks := coll.Chunks
	if job != nil && job.Committed {
		keySpec = job.NewKey
	}
	shardKey, err := extractShardKey(keySpec, doc)
	if err != nil {
		return err
	}
	shard, err := routeChunks(chunks, shardKey)
	if err != nil {
		return err
	}
	tombVersion := nextReshardVersion()
	version := nextReshardVersion()
	for _, existing := range c.liveCopyShards(chunks, c.Collection, idKey) {
		if existing == shard {
			continue
		}
		tomb := ShardRecord{Key: append([]byte(nil), idKey...), Version: tombVersion, Deleted: true}
		if err := c.Data.Apply(existing, c.Collection, []ShardRecord{tomb}); err != nil {
			return err
		}
	}
	rec := ShardRecord{Key: append([]byte(nil), idKey...), Value: append([]byte(nil), data...), Version: version}
	return c.Data.Apply(shard, c.Collection, []ShardRecord{rec})
}

// Delete removes a document by _id through the resharding coordinator.
func (c *ReshardCoordinator) Delete(ctx context.Context, id core.Value) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return core.Wrap(core.KindTimeout, err, "reshard delete canceled")
		}
	}
	idKey, err := docIDKeyFromValue(id)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	cfg, err := c.Store.Load()
	if err != nil {
		return err
	}
	coll, ok := cfg.Collections[c.Collection]
	if !ok {
		return ChunkNotFoundError(c.Collection, "collection metadata missing")
	}
	doc, shard, _, found, ferr := c.findLiveRecordLocked(cfg, coll, idKey)
	if ferr != nil {
		return ferr
	}
	if !found {
		return nil
	}
	version := nextReshardVersion()
	tomb := ShardRecord{Key: append([]byte(nil), idKey...), Version: version, Deleted: true}
	if err := c.Data.Apply(shard, c.Collection, []ShardRecord{tomb}); err != nil {
		return err
	}
	job := coll.Reshard
	if job != nil && reshardActive(job.State) && !job.Committed {
		if aerr := c.applyTombstoneToStaging(job, doc, version, idKey); aerr != nil {
			return aerr
		}
	} else {
		keySpec, chunks, ns, _ := c.layoutFor(cfg, coll)
		_ = keySpec
		for _, other := range c.liveCopyShards(chunks, ns, idKey) {
			t := ShardRecord{Key: append([]byte(nil), idKey...), Version: version, Deleted: true}
			if err := c.Data.Apply(other, ns, []ShardRecord{t}); err != nil {
				return err
			}
		}
	}
	return nil
}

// liveCopyShards reports the shards in chunks that currently hold a live copy
// of key in namespace ns (a targeted helper for clearing moved documents).
func (c *ReshardCoordinator) liveCopyShards(chunks []Chunk, ns string, key []byte) []core.ShardID {
	type keyGetter interface {
		Get(core.ShardID, string, []byte) (ShardRecord, bool)
	}
	var out []core.ShardID
	shards := distinctShards(chunks)
	if g, ok := c.Data.(keyGetter); ok {
		for _, shard := range shards {
			if rec, ok := g.Get(shard, ns, key); ok && !rec.Deleted {
				out = append(out, shard)
			}
		}
		return out
	}
	for _, shard := range shards {
		recs, _, err := c.Data.Snapshot(shard, ns, nil, nil)
		if err != nil {
			continue
		}
		for _, rec := range recs {
			if !rec.Deleted && bytes.Equal(rec.Key, key) {
				out = append(out, shard)
				break
			}
		}
	}
	return out
}

// Get reads the latest committed document by _id from the active layout.
func (c *ReshardCoordinator) Get(ctx context.Context, id core.Value) (core.Document, bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, core.Wrap(core.KindTimeout, err, "reshard read canceled")
		}
	}
	idKey, err := docIDKeyFromValue(id)
	if err != nil {
		return nil, false, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	cfg, err := c.Store.Load()
	if err != nil {
		return nil, false, err
	}
	coll, ok := cfg.Collections[c.Collection]
	if !ok {
		return nil, false, ChunkNotFoundError(c.Collection, "collection metadata missing")
	}
	doc, _, _, found, ferr := c.findLiveRecordLocked(cfg, coll, idKey)
	if ferr != nil || !found {
		return nil, found, ferr
	}
	return doc, true, nil
}

// Scan returns all live documents in the active layout, ordered by encoded _id.
func (c *ReshardCoordinator) Scan(ctx context.Context) ([]core.Document, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, core.Wrap(core.KindTimeout, err, "reshard scan canceled")
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	cfg, err := c.Store.Load()
	if err != nil {
		return nil, err
	}
	coll, ok := cfg.Collections[c.Collection]
	if !ok {
		return nil, ChunkNotFoundError(c.Collection, "collection metadata missing")
	}
	keySpec, chunks, ns, _ := c.layoutFor(cfg, coll)
	seen := map[string]bool{}
	type keyed struct {
		id  []byte
		doc core.Document
	}
	var rows []keyed
	for _, shard := range distinctShards(chunks) {
		recs, _, serr := c.Data.Snapshot(shard, ns, nil, nil)
		if serr != nil {
			return nil, serr
		}
		for _, rec := range recs {
			if rec.Deleted {
				continue
			}
			doc, derr := codec.DecodeBSON(rec.Value)
			if derr != nil {
				return nil, core.Wrap(core.KindCorrupt, derr, "decode document during reshard scan")
			}
			sk, kerr := extractShardKey(keySpec, doc)
			if kerr != nil {
				return nil, kerr
			}
			owner, rerr := routeChunks(chunks, sk)
			if rerr != nil {
				return nil, rerr
			}
			if owner != shard {
				continue
			}
			key := string(rec.Key)
			if seen[key] {
				continue
			}
			seen[key] = true
			rows = append(rows, keyed{id: append([]byte(nil), rec.Key...), doc: doc})
		}
	}
	sort.Slice(rows, func(i, j int) bool { return bytes.Compare(rows[i].id, rows[j].id) < 0 })
	out := make([]core.Document, len(rows))
	for i, r := range rows {
		out[i] = r.doc
	}
	return out, nil
}
