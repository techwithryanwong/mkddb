package shard

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"math/big"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Chunk metadata, split, migration and balancer (task M9-02).
//
// Chunks partition a sharded collection's key space into [Min, Max) ranges
// (nil Min/Max are unbounded sentinels). Metadata lives in the Raft-replicated
// config via the injected ConfigStore interface (shards, collections, chunks,
// epochs, active migrations). ChunkManager implements splits on size threshold
// with sampled split points, merges, snapshot + change-capture + catch-up +
// epoch-checked cutover migrations, crash-resumable migration state, stale
// config/epoch rejection, balancing with throttling and draining, and metrics.
// Data movement uses the injected ShardData interface; MemoryShardData is an
// in-memory implementation suitable for tests and simulation.

// DefaultChunkBytes is the default chunk split threshold.
const DefaultChunkBytes int64 = core.ShardChunkBytes

// Chunk is a shard-key range [Min, Max) owned by one shard.
type Chunk struct {
	Namespace string
	Min       []byte
	Max       []byte
	Shard     core.ShardID
	Epoch     uint64
	SizeBytes int64
}

// Contains reports whether key falls in the chunk's [Min, Max) range.
func (c Chunk) Contains(key []byte) bool {
	if c.Min != nil && bytes.Compare(key, c.Min) < 0 {
		return false
	}
	if c.Max != nil && bytes.Compare(key, c.Max) >= 0 {
		return false
	}
	return true
}

func cloneChunk(c Chunk) Chunk {
	out := c
	if c.Min != nil {
		out.Min = append([]byte(nil), c.Min...)
	}
	if c.Max != nil {
		out.Max = append([]byte(nil), c.Max...)
	}
	return out
}

func chunksEqual(a, b Chunk) bool {
	return a.Namespace == b.Namespace && bytes.Equal(a.Min, b.Min) && bytes.Equal(a.Max, b.Max) && a.Shard == b.Shard
}

// ShardInfo describes a shard in cluster metadata.
type ShardInfo struct {
	ID       core.ShardID
	Host     string
	Tags     []string
	Draining bool
}

// CollectionConfig is the chunk metadata of one sharded collection.
type CollectionConfig struct {
	Namespace string
	Epoch     uint64
	Chunks    []Chunk
	// ShardKey is the collection's current shard key (zero value = default
	// hashed _id).
	ShardKey ShardKeySpec
	// Reshard tracks an active/committed online resharding job.
	Reshard *ReshardJob
}

// MigrationPhase is a persisted migration phase.
type MigrationPhase string

const (
	MigrationSnapshot MigrationPhase = "snapshot"
	MigrationCatchup  MigrationPhase = "catchup"
	MigrationCutover  MigrationPhase = "cutover"
	MigrationCleanup  MigrationPhase = "cleanup"
)

// MigrationState is the durable state of a chunk migration. It is persisted in
// the config store after every phase so a crashed coordinator can resume.
type MigrationState struct {
	ID            string
	Namespace     string
	Chunk         Chunk
	From          core.ShardID
	To            core.ShardID
	Phase         MigrationPhase
	SnapshotIndex uint64
	CaughtUpIndex uint64
	StartedAt     time.Time
	UpdatedAt     time.Time
	Attempts      int
}

// ClusterConfig is the replicated sharding metadata document.
type ClusterConfig struct {
	Version     uint64
	Epoch       uint64
	Shards      map[core.ShardID]ShardInfo
	Collections map[string]CollectionConfig
	Migrations  map[string]*MigrationState
}

// ConfigStore is the injected Raft-replicated metadata store. CompareAndSwap
// must fail with a stale_config conflict when expectedVersion is not current.
type ConfigStore interface {
	Load() (ClusterConfig, error)
	CompareAndSwap(expectedVersion uint64, next ClusterConfig) error
}

// MemoryConfigStore is an in-memory ConfigStore for tests and simulation.
type MemoryConfigStore struct {
	mu  sync.Mutex
	cfg ClusterConfig
}

// NewMemoryConfigStore creates a memory config store cloned from initial.
func NewMemoryConfigStore(initial ClusterConfig) *MemoryConfigStore {
	return &MemoryConfigStore{cfg: cloneClusterConfig(initial)}
}

// Load returns a deep copy of the current config.
func (m *MemoryConfigStore) Load() (ClusterConfig, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return cloneClusterConfig(m.cfg), nil
}

// CompareAndSwap atomically replaces the config if expectedVersion matches.
func (m *MemoryConfigStore) CompareAndSwap(expectedVersion uint64, next ClusterConfig) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cfg.Version != expectedVersion {
		return StaleConfigError(expectedVersion, m.cfg.Version)
	}
	m.cfg = cloneClusterConfig(next)
	return nil
}

func cloneClusterConfig(cfg ClusterConfig) ClusterConfig {
	out := ClusterConfig{
		Version:     cfg.Version,
		Epoch:       cfg.Epoch,
		Shards:      make(map[core.ShardID]ShardInfo, len(cfg.Shards)),
		Collections: make(map[string]CollectionConfig, len(cfg.Collections)),
		Migrations:  make(map[string]*MigrationState, len(cfg.Migrations)),
	}
	for id, s := range cfg.Shards {
		cp := s
		if s.Tags != nil {
			cp.Tags = append([]string(nil), s.Tags...)
		}
		out.Shards[id] = cp
	}
	for ns, coll := range cfg.Collections {
		cp := CollectionConfig{Namespace: coll.Namespace, Epoch: coll.Epoch, Chunks: make([]Chunk, len(coll.Chunks)), ShardKey: cloneShardKeySpec(coll.ShardKey), Reshard: cloneReshardJob(coll.Reshard)}
		for i, ch := range coll.Chunks {
			cp.Chunks[i] = cloneChunk(ch)
		}
		out.Collections[ns] = cp
	}
	for id, mig := range cfg.Migrations {
		cp := *mig
		cp.Chunk = cloneChunk(mig.Chunk)
		out.Migrations[id] = &cp
	}
	return out
}

// StaleConfigError builds a stale-config error (epoch/version conflict).
func StaleConfigError(expected, actual uint64) error {
	return &core.Error{
		Kind: core.KindConflict,
		Msg:  fmt.Sprintf("stale config: expected version %d, current %d", expected, actual),
		Details: map[string]string{
			"reason":   "stale_config",
			"expected": fmt.Sprintf("%d", expected),
			"actual":   fmt.Sprintf("%d", actual),
		},
	}
}

// IsStaleConfig reports whether err is a stale config error.
func IsStaleConfig(err error) bool {
	ce, ok := core.AsError(err)
	return ok && ce.Details != nil && ce.Details["reason"] == "stale_config"
}

// ChunkNotFoundError builds a chunk-not-found error.
func ChunkNotFoundError(namespace, detail string) error {
	e := core.Newf(core.KindNotFound, "chunk not found in %s: %s", namespace, detail)
	e.Details = map[string]string{"reason": "chunk_not_found", "resource": "chunk", "namespace": namespace}
	return e
}

// IsChunkNotFound reports whether err is a chunk-not-found error.
func IsChunkNotFound(err error) bool {
	ce, ok := core.AsError(err)
	return ok && ce.Details != nil && ce.Details["reason"] == "chunk_not_found"
}

func staleChunkEpochError(namespace string, expected, actual uint64, ch Chunk) error {
	e := &core.Error{
		Kind: core.KindConflict,
		Msg:  fmt.Sprintf("stale chunk epoch for %s: expected %d, current %d", namespace, expected, actual),
		Details: map[string]string{
			"reason":    "stale_config",
			"expected":  fmt.Sprintf("%d", expected),
			"actual":    fmt.Sprintf("%d", actual),
			"namespace": namespace,
			"shard":     fmt.Sprintf("%d", ch.Shard),
		},
	}
	return e
}

// ShardRecord is one document/row in a shard's data store.
type ShardRecord struct {
	Key     []byte
	Value   []byte
	Version uint64
	Deleted bool
}

// ShardData abstracts the per-shard document storage used for migrations.
type ShardData interface {
	// Snapshot returns live records in [min,max) and the shard change sequence
	// position at the snapshot.
	Snapshot(shard core.ShardID, namespace string, min, max []byte) ([]ShardRecord, uint64, error)
	// ChangesSince returns all changes with sequence > since and the latest
	// change sequence.
	ChangesSince(shard core.ShardID, namespace string, since uint64) ([]ShardRecord, uint64, error)
	// Apply writes a batch of records idempotently (merging by Version).
	Apply(shard core.ShardID, namespace string, records []ShardRecord) error
	// DeleteRange removes all records in [min,max) from a shard.
	DeleteRange(shard core.ShardID, namespace string, min, max []byte) error
	// Write stores or deletes one key on a shard and returns its new version.
	Write(shard core.ShardID, namespace string, key, value []byte, deleted bool) (uint64, error)
	// Size returns the approximate live data bytes in [min,max).
	Size(shard core.ShardID, namespace string, min, max []byte) (int64, error)
}

type memVersioned struct {
	seq uint64
	rec ShardRecord
}

type memNamespace struct {
	records map[string]ShardRecord
	changes []memVersioned
}

type memShard struct {
	seq   uint64
	names map[string]*memNamespace
}

// MemoryShardData is an in-memory ShardData implementation for tests.
type MemoryShardData struct {
	mu     sync.Mutex
	shards map[core.ShardID]*memShard
}

// NewMemoryShardData creates an empty shard data store.
func NewMemoryShardData() *MemoryShardData {
	return &MemoryShardData{shards: map[core.ShardID]*memShard{}}
}

func (m *MemoryShardData) shardLocked(id core.ShardID) *memShard {
	s, ok := m.shards[id]
	if !ok {
		s = &memShard{names: map[string]*memNamespace{}}
		m.shards[id] = s
	}
	return s
}

func (s *memShard) nsLocked(namespace string) *memNamespace {
	ns, ok := s.names[namespace]
	if !ok {
		ns = &memNamespace{records: map[string]ShardRecord{}}
		s.names[namespace] = ns
	}
	return ns
}

func cloneRecord(r ShardRecord) ShardRecord {
	out := r
	if r.Key != nil {
		out.Key = append([]byte(nil), r.Key...)
	}
	if r.Value != nil {
		out.Value = append([]byte(nil), r.Value...)
	}
	return out
}

// Put writes a live key on shard (test helper).
func (m *MemoryShardData) Put(shard core.ShardID, namespace string, key, value []byte) uint64 {
	v, _ := m.Write(shard, namespace, key, value, false)
	return v
}

// Delete deletes a key on shard (test helper).
func (m *MemoryShardData) Delete(shard core.ShardID, namespace string, key []byte) uint64 {
	v, _ := m.Write(shard, namespace, key, nil, true)
	return v
}

// Get reads a live record from shard.
func (m *MemoryShardData) Get(shard core.ShardID, namespace string, key []byte) (ShardRecord, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.shards[shard]
	if !ok {
		return ShardRecord{}, false
	}
	ns, ok := s.names[namespace]
	if !ok {
		return ShardRecord{}, false
	}
	r, ok := ns.records[string(key)]
	if !ok || r.Deleted {
		return ShardRecord{}, false
	}
	return cloneRecord(r), true
}

// Scan returns live records in [min,max) sorted by key.
func (m *MemoryShardData) Scan(shard core.ShardID, namespace string, min, max []byte) []ShardRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.shards[shard]
	if !ok {
		return nil
	}
	ns, ok := s.names[namespace]
	if !ok {
		return nil
	}
	var out []ShardRecord
	for _, r := range ns.records {
		if r.Deleted {
			continue
		}
		if min != nil && bytes.Compare(r.Key, min) < 0 {
			continue
		}
		if max != nil && bytes.Compare(r.Key, max) >= 0 {
			continue
		}
		out = append(out, cloneRecord(r))
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	return out
}

// AllLive returns every live record across all shards for namespace sorted by
// key (useful to compare migrated state with a single-shard reference).
func (m *MemoryShardData) AllLive(namespace string) []ShardRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []ShardRecord
	for _, s := range m.shards {
		ns, ok := s.names[namespace]
		if !ok {
			continue
		}
		for _, r := range ns.records {
			if !r.Deleted {
				out = append(out, cloneRecord(r))
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	return out
}

// Snapshot implements ShardData.
func (m *MemoryShardData) Snapshot(shard core.ShardID, namespace string, min, max []byte) ([]ShardRecord, uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.shards[shard]
	if !ok {
		return nil, 0, nil
	}
	ns, ok := s.names[namespace]
	if !ok {
		return nil, s.seq, nil
	}
	var out []ShardRecord
	for _, r := range ns.records {
		if r.Deleted {
			continue
		}
		if min != nil && bytes.Compare(r.Key, min) < 0 {
			continue
		}
		if max != nil && bytes.Compare(r.Key, max) >= 0 {
			continue
		}
		out = append(out, cloneRecord(r))
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	return out, s.seq, nil
}

// ChangesSince implements ShardData.
func (m *MemoryShardData) ChangesSince(shard core.ShardID, namespace string, since uint64) ([]ShardRecord, uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.shards[shard]
	if !ok {
		return nil, 0, nil
	}
	ns, ok := s.names[namespace]
	if !ok {
		return nil, s.seq, nil
	}
	var out []ShardRecord
	for _, ch := range ns.changes {
		if ch.seq > since {
			out = append(out, cloneRecord(ch.rec))
		}
	}
	return out, s.seq, nil
}

func (m *MemoryShardData) applyLocked(s *memShard, namespace string, rec ShardRecord) {
	ns := s.nsLocked(namespace)
	key := string(rec.Key)
	existing, exists := ns.records[key]
	if exists && existing.Version > rec.Version {
		return
	}
	s.seq++
	stored := cloneRecord(rec)
	if stored.Version == 0 {
		stored.Version = s.seq
	}
	ns.records[key] = stored
	ns.changes = append(ns.changes, memVersioned{seq: s.seq, rec: cloneRecord(stored)})
}

// Apply implements ShardData. Records are merged idempotently by Version.
func (m *MemoryShardData) Apply(shard core.ShardID, namespace string, records []ShardRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.shardLocked(shard)
	for _, rec := range records {
		m.applyLocked(s, namespace, rec)
	}
	return nil
}

// DeleteRange implements ShardData.
func (m *MemoryShardData) DeleteRange(shard core.ShardID, namespace string, min, max []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.shards[shard]
	if !ok {
		return nil
	}
	ns, ok := s.names[namespace]
	if !ok {
		return nil
	}
	for k, r := range ns.records {
		if min != nil && bytes.Compare(r.Key, min) < 0 {
			continue
		}
		if max != nil && bytes.Compare(r.Key, max) >= 0 {
			continue
		}
		delete(ns.records, k)
		s.seq++
		tomb := ShardRecord{Key: append([]byte(nil), r.Key...), Version: s.seq, Deleted: true}
		ns.changes = append(ns.changes, memVersioned{seq: s.seq, rec: tomb})
	}
	return nil
}

// Write implements ShardData.
func (m *MemoryShardData) Write(shard core.ShardID, namespace string, key, value []byte, deleted bool) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.shardLocked(shard)
	s.seq++
	rec := ShardRecord{Key: append([]byte(nil), key...), Value: append([]byte(nil), value...), Version: s.seq, Deleted: deleted}
	ns := s.nsLocked(namespace)
	ns.records[string(key)] = rec
	ns.changes = append(ns.changes, memVersioned{seq: s.seq, rec: cloneRecord(rec)})
	return s.seq, nil
}

// Size implements ShardData.
func (m *MemoryShardData) Size(shard core.ShardID, namespace string, min, max []byte) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.shards[shard]
	if !ok {
		return 0, nil
	}
	ns, ok := s.names[namespace]
	if !ok {
		return 0, nil
	}
	var n int64
	for _, r := range ns.records {
		if r.Deleted {
			continue
		}
		if min != nil && bytes.Compare(r.Key, min) < 0 {
			continue
		}
		if max != nil && bytes.Compare(r.Key, max) >= 0 {
			continue
		}
		n += int64(len(r.Key) + len(r.Value))
	}
	return n, nil
}

// ChunkMetrics reports chunk manager counters.
type ChunkMetrics struct {
	Splits              uint64
	Merges              uint64
	MigrationsStarted   uint64
	MigrationsCompleted uint64
	MigrationErrors     uint64
	BytesMigrated       int64
	BalanceRuns         uint64
	ChunksBalanced      uint64
	ActiveMigrations    int
	ChunksPerShard      map[core.ShardID]int
}

// ChunkManager performs metadata operations (split/merge/migrate/cutover/balance).
type ChunkManager struct {
	Store ConfigStore
	Data  ShardData
	// ChunkSizeThreshold is the default split size threshold (zero uses
	// DefaultChunkBytes).
	ChunkSizeThreshold int64
	Now                func() time.Time

	metricsMu sync.Mutex
	metrics   ChunkMetrics
}

// NewChunkManager creates a chunk manager over the injected config store and
// shard data.
func NewChunkManager(store ConfigStore, data ShardData) (*ChunkManager, error) {
	if store == nil {
		return nil, core.Newf(core.KindValidation, "chunk manager requires a config store")
	}
	if data == nil {
		return nil, core.Newf(core.KindValidation, "chunk manager requires shard data")
	}
	return &ChunkManager{Store: store, Data: data, ChunkSizeThreshold: DefaultChunkBytes}, nil
}

func (m *ChunkManager) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}

func (m *ChunkManager) incMetrics(fn func(*ChunkMetrics)) {
	m.metricsMu.Lock()
	fn(&m.metrics)
	m.metricsMu.Unlock()
}

// Metrics returns a snapshot of chunk manager counters.
func (m *ChunkManager) Metrics() ChunkMetrics {
	m.metricsMu.Lock()
	defer m.metricsMu.Unlock()
	out := m.metrics
	out.ChunksPerShard = map[core.ShardID]int{}
	if cfg, err := m.Store.Load(); err == nil {
		for _, coll := range cfg.Collections {
			for _, ch := range coll.Chunks {
				out.ChunksPerShard[ch.Shard]++
			}
		}
		out.ActiveMigrations = len(cfg.Migrations)
	}
	return out
}

// mutateConfig runs an optimistic-CAS metadata update, retrying on stale
// config conflicts.
func (m *ChunkManager) mutateConfig(fn func(cfg *ClusterConfig) (bool, error)) error {
	const maxAttempts = 64
	for attempt := 0; attempt < maxAttempts; attempt++ {
		cfg, err := m.Store.Load()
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
		if err := m.Store.CompareAndSwap(cfg.Version, next); err != nil {
			if IsStaleConfig(err) {
				continue
			}
			return err
		}
		return nil
	}
	return StaleConfigError(0, 0)
}

// AddShard registers a shard in cluster metadata.
func (m *ChunkManager) AddShard(info ShardInfo) error {
	if strings.TrimSpace(info.Host) == "" {
		return core.Newf(core.KindValidation, "shard host is required")
	}
	return m.mutateConfig(func(cfg *ClusterConfig) (bool, error) {
		if cfg.Shards == nil {
			cfg.Shards = map[core.ShardID]ShardInfo{}
		}
		if _, exists := cfg.Shards[info.ID]; exists {
			return false, core.Newf(core.KindConflict, "shard %d already exists", info.ID)
		}
		cp := info
		cp.Tags = append([]string(nil), info.Tags...)
		cfg.Shards[info.ID] = cp
		cfg.Epoch++
		return true, nil
	})
}

func validateChunkCoverage(ns string, chunks []Chunk) error {
	if len(chunks) == 0 {
		return core.Newf(core.KindValidation, "collection requires at least one chunk")
	}
	sorted := make([]Chunk, len(chunks))
	for i, ch := range chunks {
		sorted[i] = cloneChunk(ch)
		sorted[i].Namespace = ns
	}
	sort.Slice(sorted, func(i, j int) bool {
		a, b := sorted[i], sorted[j]
		if a.Min == nil {
			return b.Min != nil
		}
		if b.Min == nil {
			return false
		}
		return bytes.Compare(a.Min, b.Min) < 0
	})
	if sorted[0].Min != nil {
		return core.Newf(core.KindValidation, "first chunk must start at -inf (nil Min)")
	}
	if sorted[len(sorted)-1].Max != nil {
		return core.Newf(core.KindValidation, "last chunk must end at +inf (nil Max)")
	}
	for i, ch := range sorted {
		if ch.Min != nil && ch.Max != nil && bytes.Compare(ch.Min, ch.Max) >= 0 {
			return core.Newf(core.KindValidation, "chunk has invalid empty range")
		}
		if i > 0 {
			prev := sorted[i-1]
			if prev.Max == nil || ch.Min == nil || !bytes.Equal(prev.Max, ch.Min) {
				return core.Newf(core.KindValidation, "chunks have a gap or overlap at index %d", i)
			}
		}
	}
	return nil
}

// CreateCollection creates a collection with a single chunk [−inf,+inf) owned
// by initialShard.
func (m *ChunkManager) CreateCollection(namespace string, initialShard core.ShardID) error {
	if strings.TrimSpace(namespace) == "" {
		return core.Newf(core.KindValidation, "namespace is required")
	}
	return m.mutateConfig(func(cfg *ClusterConfig) (bool, error) {
		if cfg.Shards == nil {
			cfg.Shards = map[core.ShardID]ShardInfo{}
		}
		if _, ok := cfg.Shards[initialShard]; !ok {
			return false, core.Newf(core.KindNotFound, "shard %d does not exist", initialShard)
		}
		if cfg.Collections == nil {
			cfg.Collections = map[string]CollectionConfig{}
		}
		if _, exists := cfg.Collections[namespace]; exists {
			return false, core.Newf(core.KindConflict, "collection %s already exists", namespace)
		}
		ch := Chunk{Namespace: namespace, Shard: initialShard, Epoch: 1}
		cfg.Collections[namespace] = CollectionConfig{
			Namespace: namespace, Epoch: 1, Chunks: []Chunk{ch},
		}
		cfg.Epoch++
		return true, nil
	})
}

// CreateCollectionChunks creates a collection from explicit chunk metadata.
func (m *ChunkManager) CreateCollectionChunks(namespace string, chunks []Chunk) error {
	if err := validateChunkCoverage(namespace, chunks); err != nil {
		return err
	}
	return m.mutateConfig(func(cfg *ClusterConfig) (bool, error) {
		if cfg.Shards == nil {
			cfg.Shards = map[core.ShardID]ShardInfo{}
		}
		if _, exists := cfg.Collections[namespace]; exists {
			return false, core.Newf(core.KindConflict, "collection %s already exists", namespace)
		}
		out := make([]Chunk, len(chunks))
		for i, ch := range chunks {
			if _, ok := cfg.Shards[ch.Shard]; !ok {
				return false, core.Newf(core.KindNotFound, "shard %d does not exist", ch.Shard)
			}
			cp := cloneChunk(ch)
			cp.Namespace = namespace
			if cp.Epoch == 0 {
				cp.Epoch = 1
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
		cfg.Collections[namespace] = CollectionConfig{Namespace: namespace, Epoch: 1, Chunks: out}
		cfg.Epoch++
		return true, nil
	})
}

func resolveChunkNamespace(cfg *ClusterConfig, ns string, ch Chunk) (string, *CollectionConfig, int, error) {
	if ns == "" {
		ns = ch.Namespace
	}
	if ns != "" {
		coll, ok := cfg.Collections[ns]
		if !ok {
			return "", nil, -1, ChunkNotFoundError(ns, "collection metadata missing")
		}
		return ns, &coll, -1, nil
	}
	// Legacy Chunk without Namespace: find the unique matching chunk.
	var matchNS string
	count := 0
	for name, coll := range cfg.Collections {
		for _, c := range coll.Chunks {
			if bytes.Equal(c.Min, ch.Min) && bytes.Equal(c.Max, ch.Max) && (ch.Shard == 0 || c.Shard == ch.Shard) {
				matchNS = name
				count++
			}
		}
	}
	if count == 0 {
		return "", nil, -1, ChunkNotFoundError("", "chunk range not found")
	}
	if count > 1 {
		return "", nil, -1, core.Newf(core.KindValidation, "ambiguous chunk namespace; set Chunk.Namespace")
	}
	coll, _ := cfg.Collections[matchNS]
	return matchNS, &coll, -1, nil
}

func findChunkIndex(coll *CollectionConfig, ch Chunk) int {
	for i, c := range coll.Chunks {
		if bytes.Equal(c.Min, ch.Min) && bytes.Equal(c.Max, ch.Max) {
			return i
		}
	}
	return -1
}

// Split splits chunk at splitKey. The chunk's Namespace field selects the
// collection; when empty the unique matching collection is found.
func (m *ChunkManager) Split(chunk Chunk, splitKey []byte) error {
	return m.SplitChunk(chunk.Namespace, chunk, splitKey)
}

// SplitChunk splits chunk in namespace at splitKey.
func (m *ChunkManager) SplitChunk(namespace string, chunk Chunk, splitKey []byte) error {
	if splitKey == nil {
		return core.Newf(core.KindValidation, "split key must not be nil")
	}
	if chunk.Min != nil && bytes.Compare(splitKey, chunk.Min) <= 0 {
		return core.Newf(core.KindValidation, "split key must be greater than chunk Min")
	}
	if chunk.Max != nil && bytes.Compare(splitKey, chunk.Max) >= 0 {
		return core.Newf(core.KindValidation, "split key must be less than chunk Max")
	}
	err := m.mutateConfig(func(cfg *ClusterConfig) (bool, error) {
		ns, coll, _, err := resolveChunkNamespace(cfg, namespace, chunk)
		if err != nil {
			return false, err
		}
		if ns == "" {
			ns = namespace
		}
		idx := findChunkIndex(coll, chunk)
		if idx < 0 {
			if chunk.Epoch != 0 {
				for _, c := range coll.Chunks {
					if c.Epoch > chunk.Epoch && rangesOverlap(ZoneRange{Min: c.Min, Max: c.Max}, ZoneRange{Min: chunk.Min, Max: chunk.Max}) {
						return false, staleChunkEpochError(ns, chunk.Epoch, c.Epoch, c)
					}
				}
			}
			return false, ChunkNotFoundError(ns, "range not present")
		}
		cur := coll.Chunks[idx]
		if chunk.Shard != 0 && cur.Shard != chunk.Shard {
			return false, staleConfigChunkErr(ns, cur)
		}
		if chunk.Epoch != 0 && cur.Epoch != chunk.Epoch {
			return false, staleChunkEpochError(ns, chunk.Epoch, cur.Epoch, cur)
		}
		left := cloneChunk(cur)
		left.Max = append([]byte(nil), splitKey...)
		left.SizeBytes = 0
		right := cloneChunk(cur)
		right.Min = append([]byte(nil), splitKey...)
		right.SizeBytes = 0
		epoch := cur.Epoch + 1
		left.Epoch = epoch
		right.Epoch = epoch
		newChunks := make([]Chunk, 0, len(coll.Chunks)+1)
		newChunks = append(newChunks, coll.Chunks[:idx]...)
		newChunks = append(newChunks, left, right)
		newChunks = append(newChunks, coll.Chunks[idx+1:]...)
		coll.Chunks = newChunks
		coll.Epoch++
		// Update the map copy back into cfg (collection was a map value copy).
		updated := *coll
		cfg.Collections[ns] = updated
		cfg.Epoch++
		m.incMetrics(func(mt *ChunkMetrics) { mt.Splits++ })
		return true, nil
	})
	return err
}

func staleConfigChunkErr(ns string, cur Chunk) error {
	e := &core.Error{
		Kind: core.KindConflict,
		Msg:  fmt.Sprintf("stale config: chunk is owned by shard %d epoch %d", cur.Shard, cur.Epoch),
		Details: map[string]string{
			"reason":    "stale_config",
			"namespace": ns,
			"shard":     fmt.Sprintf("%d", cur.Shard),
			"epoch":     fmt.Sprintf("%d", cur.Epoch),
		},
	}
	return e
}

// Merge merges two adjacent chunks owned by the same shard.
func (m *ChunkManager) Merge(namespace string, left, right Chunk) error {
	if left.Max == nil || right.Min == nil || !bytes.Equal(left.Max, right.Min) {
		return core.Newf(core.KindValidation, "chunks to merge must be adjacent")
	}
	return m.mutateConfig(func(cfg *ClusterConfig) (bool, error) {
		ns, coll, _, err := resolveChunkNamespace(cfg, namespace, left)
		if err != nil {
			return false, err
		}
		if ns == "" {
			ns = namespace
		}
		li := findChunkIndex(coll, left)
		ri := findChunkIndex(coll, right)
		if li < 0 || ri < 0 {
			return false, ChunkNotFoundError(ns, "merge chunk missing")
		}
		lc, rc := coll.Chunks[li], coll.Chunks[ri]
		if lc.Shard != rc.Shard {
			return false, core.Newf(core.KindConflict, "cannot merge chunks on different shards")
		}
		if left.Epoch != 0 && lc.Epoch != left.Epoch {
			return false, staleChunkEpochError(ns, left.Epoch, lc.Epoch, lc)
		}
		if right.Epoch != 0 && rc.Epoch != right.Epoch {
			return false, staleChunkEpochError(ns, right.Epoch, rc.Epoch, rc)
		}
		if ri != li+1 {
			// Ensure adjacency in metadata ordering.
			return false, core.Newf(core.KindValidation, "chunks must be adjacent in metadata order")
		}
		merged := cloneChunk(lc)
		merged.Max = cloneChunkBytes(rc.Max)
		merged.Epoch = lc.Epoch + rc.Epoch + 1
		if lc.Epoch > rc.Epoch {
			merged.Epoch = lc.Epoch + 1
		}
		newChunks := make([]Chunk, 0, len(coll.Chunks)-1)
		newChunks = append(newChunks, coll.Chunks[:li]...)
		newChunks = append(newChunks, merged)
		newChunks = append(newChunks, coll.Chunks[ri+1:]...)
		coll.Chunks = newChunks
		coll.Epoch++
		updated := *coll
		cfg.Collections[ns] = updated
		cfg.Epoch++
		m.incMetrics(func(mt *ChunkMetrics) { mt.Merges++ })
		return true, nil
	})
}

func cloneChunkBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte(nil), b...)
}

// Lookup returns the chunk currently owning key in namespace.
func (m *ChunkManager) Lookup(namespace string, key []byte) (Chunk, error) {
	cfg, err := m.Store.Load()
	if err != nil {
		return Chunk{}, err
	}
	coll, ok := cfg.Collections[namespace]
	if !ok {
		return Chunk{}, ChunkNotFoundError(namespace, "collection metadata missing")
	}
	for _, ch := range coll.Chunks {
		if ch.Contains(key) {
			cp := cloneChunk(ch)
			cp.Namespace = namespace
			return cp, nil
		}
	}
	return Chunk{}, ChunkNotFoundError(namespace, "key has no owning chunk")
}

// Route is an alias for Lookup.
func (m *ChunkManager) Route(namespace string, key []byte) (Chunk, error) {
	return m.Lookup(namespace, key)
}

// Write routes a write for key to its owning shard after validating the
// caller's expected ownership epoch. A stale epoch returns StaleConfig so the
// router can refresh metadata and retry.
func (m *ChunkManager) Write(namespace string, key []byte, expectedEpoch uint64, value []byte, deleted bool) (Chunk, error) {
	ch, err := m.Lookup(namespace, key)
	if err != nil {
		return Chunk{}, err
	}
	if expectedEpoch != 0 && expectedEpoch != ch.Epoch {
		return Chunk{}, staleChunkEpochError(namespace, expectedEpoch, ch.Epoch, ch)
	}
	if _, err := m.Data.Write(ch.Shard, namespace, key, value, deleted); err != nil {
		return Chunk{}, err
	}
	return ch, nil
}

// midpointBytes computes a key strictly between min and max for unbounded or
// equal-length byte ranges.
func midpointBytes(min, max []byte) ([]byte, error) {
	if min == nil && max == nil {
		return []byte{0x80}, nil
	}
	n := len(min)
	if len(max) > n {
		n = len(max)
	}
	if n == 0 {
		return nil, core.Newf(core.KindValidation, "cannot compute midpoint of empty key range")
	}
	lo := make([]byte, n)
	hi := make([]byte, n)
	if min != nil {
		copy(lo[n-len(min):], min)
	}
	if max != nil {
		copy(hi[n-len(max):], max)
	} else {
		for i := range hi {
			hi[i] = 0xff
		}
	}
	loInt := new(big.Int).SetBytes(lo)
	hiInt := new(big.Int).SetBytes(hi)
	if hiInt.Cmp(loInt) <= 0 {
		return nil, core.Newf(core.KindValidation, "key range has no midpoint")
	}
	diff := new(big.Int).Sub(hiInt, loInt)
	mid := new(big.Int).Add(loInt, new(big.Int).Rsh(diff, 1))
	if mid.Cmp(loInt) <= 0 || mid.Cmp(hiInt) >= 0 {
		return nil, core.Newf(core.KindValidation, "key range midpoint is not strictly inside range")
	}
	out := mid.Bytes()
	if len(out) < n {
		padded := make([]byte, n)
		copy(padded[n-len(out):], out)
		out = padded
	}
	return out, nil
}

// MaybeSplit splits chunk once when its size exceeds threshold, choosing the
// median sampled key in range or a midpoint when no sample is available.
func (m *ChunkManager) MaybeSplit(namespace string, chunk Chunk, samples [][]byte, threshold int64) ([]Chunk, error) {
	if threshold <= 0 {
		threshold = m.ChunkSizeThreshold
		if threshold <= 0 {
			threshold = DefaultChunkBytes
		}
	}
	ch := chunk
	if ch.Shard == 0 && len(ch.Min) == 0 && len(ch.Max) == 0 {
		// Look up current chunk by range.
		var err error
		ch, err = m.Lookup(namespace, ch.Min)
		if err != nil {
			return nil, err
		}
	}
	size, err := m.Data.Size(ch.Shard, namespace, ch.Min, ch.Max)
	if err != nil {
		return nil, err
	}
	if size < 0 {
		size = 0
	}
	if size <= threshold {
		return []Chunk{ch}, nil
	}
	var valid [][]byte
	seen := map[string]bool{}
	for _, s := range samples {
		if s == nil {
			continue
		}
		if ch.Min != nil && bytes.Compare(s, ch.Min) <= 0 {
			continue
		}
		if ch.Max != nil && bytes.Compare(s, ch.Max) >= 0 {
			continue
		}
		k := string(s)
		if seen[k] {
			continue
		}
		seen[k] = true
		valid = append(valid, append([]byte(nil), s...))
	}
	sort.Slice(valid, func(i, j int) bool { return bytes.Compare(valid[i], valid[j]) < 0 })
	var splitKey []byte
	if len(valid) > 0 {
		splitKey = valid[len(valid)/2]
	} else {
		splitKey, err = midpointBytes(ch.Min, ch.Max)
		if err != nil {
			return nil, err
		}
	}
	if err := m.SplitChunk(namespace, ch, splitKey); err != nil {
		return nil, err
	}
	cfg, err := m.Store.Load()
	if err != nil {
		return nil, err
	}
	coll, ok := cfg.Collections[namespace]
	if !ok {
		return nil, ChunkNotFoundError(namespace, "collection metadata missing")
	}
	var out []Chunk
	for _, c := range coll.Chunks {
		if c.Contains(splitKey) || (c.Max != nil && bytes.Equal(c.Max, splitKey)) || (c.Min != nil && bytes.Equal(c.Min, splitKey)) {
			out = append(out, cloneChunk(c))
		}
	}
	// Fallback: return the two halves matching the split bounds.
	if len(out) == 0 {
		for _, c := range coll.Chunks {
			if chunkContainsRange(c, ch.Min, ch.Max) {
				out = append(out, cloneChunk(c))
			}
		}
	}
	return out, nil
}

func chunkContainsRange(c Chunk, min, max []byte) bool {
	if min != nil && (c.Min == nil || bytes.Compare(c.Min, min) > 0) {
		return false
	}
	if max != nil && (c.Max == nil || bytes.Compare(c.Max, max) < 0) {
		return false
	}
	return true
}

// migrationID returns the deterministic ID for a migration of chunk range.
func migrationID(namespace string, ch Chunk) string {
	return namespace + ":" + hex.EncodeToString(ch.Min) + ":" + hex.EncodeToString(ch.Max)
}

// PendingMigrations returns copies of all unfinished migrations sorted by ID.
func (m *ChunkManager) PendingMigrations() ([]MigrationState, error) {
	cfg, err := m.Store.Load()
	if err != nil {
		return nil, err
	}
	out := make([]MigrationState, 0, len(cfg.Migrations))
	for _, mig := range cfg.Migrations {
		cp := *mig
		cp.Chunk = cloneChunk(mig.Chunk)
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// StartMigration persists a new migration job (snapshot phase) and returns its
// ID. Only one migration per collection may be active at a time.
func (m *ChunkManager) StartMigration(namespace string, chunk Chunk, to core.ShardID) (string, error) {
	var jobID string
	err := m.mutateConfig(func(cfg *ClusterConfig) (bool, error) {
		ns, coll, _, err := resolveChunkNamespace(cfg, namespace, chunk)
		if err != nil {
			return false, err
		}
		if ns == "" {
			ns = namespace
		}
		idx := findChunkIndex(coll, chunk)
		if idx < 0 {
			return false, ChunkNotFoundError(ns, "range not present")
		}
		cur := coll.Chunks[idx]
		if chunk.Shard != 0 && cur.Shard != chunk.Shard {
			return false, staleConfigChunkErr(ns, cur)
		}
		if chunk.Epoch != 0 && chunk.Epoch != cur.Epoch {
			return false, staleChunkEpochError(ns, chunk.Epoch, cur.Epoch, cur)
		}
		if cur.Shard == to {
			return false, core.Newf(core.KindValidation, "chunk already on shard %d", to)
		}
		target, ok := cfg.Shards[to]
		if !ok {
			return false, core.Newf(core.KindNotFound, "target shard %d does not exist", to)
		}
		if target.Draining {
			return false, core.Newf(core.KindConflict, "target shard %d is draining", to)
		}
		if cfg.Migrations == nil {
			cfg.Migrations = map[string]*MigrationState{}
		}
		for _, existing := range cfg.Migrations {
			if existing.Namespace == ns {
				return false, &core.Error{Kind: core.KindConflict, Msg: "migration already in progress for collection " + ns, Details: map[string]string{"reason": "migration_in_progress", "migration": existing.ID}}
			}
		}
		id := migrationID(ns, cur)
		now := m.now()
		cur.Namespace = ns
		cfg.Migrations[id] = &MigrationState{
			ID: id, Namespace: ns, Chunk: cloneChunk(cur), From: cur.Shard, To: to,
			Phase: MigrationSnapshot, StartedAt: now, UpdatedAt: now,
		}
		cfg.Epoch++
		jobID = id
		m.incMetrics(func(mt *ChunkMetrics) { mt.MigrationsStarted++ })
		return true, nil
	})
	return jobID, err
}

// BeginMigration starts a migration job (compatibility signature).
func (m *ChunkManager) BeginMigration(chunk Chunk, to core.ShardID) error {
	_, err := m.StartMigration(chunk.Namespace, chunk, to)
	return err
}

// AdvanceMigration executes one phase of a migration job.
func (m *ChunkManager) AdvanceMigration(jobID string) error {
	cfg, err := m.Store.Load()
	if err != nil {
		return err
	}
	job, ok := cfg.Migrations[jobID]
	if !ok {
		return nil
	}
	cp := *job
	cp.Chunk = cloneChunk(job.Chunk)
	switch cp.Phase {
	case MigrationSnapshot:
		records, upto, err := m.Data.Snapshot(cp.From, cp.Namespace, cp.Chunk.Min, cp.Chunk.Max)
		if err != nil {
			m.incMetrics(func(mt *ChunkMetrics) { mt.MigrationErrors++ })
			return err
		}
		if err := m.Data.Apply(cp.To, cp.Namespace, records); err != nil {
			m.incMetrics(func(mt *ChunkMetrics) { mt.MigrationErrors++ })
			return err
		}
		var bytesMigrated int64
		for _, r := range records {
			bytesMigrated += int64(len(r.Key) + len(r.Value))
		}
		if err := m.mutateConfig(func(c *ClusterConfig) (bool, error) {
			mig, ok := c.Migrations[jobID]
			if !ok {
				return false, nil
			}
			if mig.Phase != MigrationSnapshot {
				return false, nil
			}
			mig.Phase = MigrationCatchup
			mig.SnapshotIndex = upto
			mig.CaughtUpIndex = upto
			mig.Attempts++
			mig.UpdatedAt = m.now()
			c.Epoch++
			return true, nil
		}); err != nil {
			return err
		}
		m.incMetrics(func(mt *ChunkMetrics) { mt.BytesMigrated += bytesMigrated })
		return nil
	case MigrationCatchup:
		changes, upto, err := m.Data.ChangesSince(cp.From, cp.Namespace, cp.CaughtUpIndex)
		if err != nil {
			m.incMetrics(func(mt *ChunkMetrics) { mt.MigrationErrors++ })
			return err
		}
		if len(changes) > 0 {
			if err := m.Data.Apply(cp.To, cp.Namespace, changes); err != nil {
				m.incMetrics(func(mt *ChunkMetrics) { mt.MigrationErrors++ })
				return err
			}
		}
		var bytesMigrated int64
		for _, r := range changes {
			bytesMigrated += int64(len(r.Key) + len(r.Value))
		}
		nextPhase := MigrationCatchup
		if len(changes) == 0 {
			nextPhase = MigrationCutover
		}
		if err := m.mutateConfig(func(c *ClusterConfig) (bool, error) {
			mig, ok := c.Migrations[jobID]
			if !ok {
				return false, nil
			}
			if mig.Phase != MigrationCatchup {
				return false, nil
			}
			mig.CaughtUpIndex = upto
			mig.Phase = nextPhase
			mig.Attempts++
			mig.UpdatedAt = m.now()
			c.Epoch++
			return true, nil
		}); err != nil {
			return err
		}
		if bytesMigrated > 0 {
			m.incMetrics(func(mt *ChunkMetrics) { mt.BytesMigrated += bytesMigrated })
		}
		return nil
	case MigrationCutover:
		return m.mutateConfig(func(c *ClusterConfig) (bool, error) {
			mig, ok := c.Migrations[jobID]
			if !ok {
				return false, nil
			}
			if mig.Phase != MigrationCutover {
				return false, nil
			}
			coll, ok := c.Collections[mig.Namespace]
			if !ok {
				return false, ChunkNotFoundError(mig.Namespace, "collection missing")
			}
			idx := -1
			for i, ch := range coll.Chunks {
				if bytes.Equal(ch.Min, mig.Chunk.Min) && bytes.Equal(ch.Max, mig.Chunk.Max) {
					idx = i
					break
				}
			}
			if idx < 0 {
				return false, ChunkNotFoundError(mig.Namespace, "chunk missing at cutover")
			}
			cur := coll.Chunks[idx]
			if cur.Shard != mig.From || cur.Epoch != mig.Chunk.Epoch {
				return false, staleConfigChunkErr(mig.Namespace, cur)
			}
			moved := cloneChunk(cur)
			moved.Shard = mig.To
			moved.Epoch = cur.Epoch + 1
			coll.Chunks[idx] = moved
			coll.Epoch++
			updated := coll
			c.Collections[mig.Namespace] = updated
			mig.Chunk = cloneChunk(moved)
			mig.Phase = MigrationCleanup
			mig.Attempts++
			mig.UpdatedAt = m.now()
			c.Epoch++
			return true, nil
		})
	case MigrationCleanup:
		if err := m.Data.DeleteRange(cp.From, cp.Namespace, cp.Chunk.Min, cp.Chunk.Max); err != nil {
			m.incMetrics(func(mt *ChunkMetrics) { mt.MigrationErrors++ })
			return err
		}
		if err := m.mutateConfig(func(c *ClusterConfig) (bool, error) {
			if _, ok := c.Migrations[jobID]; !ok {
				return false, nil
			}
			delete(c.Migrations, jobID)
			c.Epoch++
			return true, nil
		}); err != nil {
			return err
		}
		m.incMetrics(func(mt *ChunkMetrics) { mt.MigrationsCompleted++ })
		return nil
	default:
		return core.Newf(core.KindCorrupt, "unknown migration phase %q", cp.Phase)
	}
}

// ResumeMigration drives a persistent migration job to completion, resuming
// from whatever phase was persisted before a crash.
func (m *ChunkManager) ResumeMigration(jobID string) error {
	for i := 0; i < 10000; i++ {
		cfg, err := m.Store.Load()
		if err != nil {
			return err
		}
		if _, ok := cfg.Migrations[jobID]; !ok {
			return nil
		}
		if err := m.AdvanceMigration(jobID); err != nil {
			return err
		}
	}
	return core.Newf(core.KindTimeout, "migration %s did not converge", jobID)
}

// ResumeMigrations resumes all pending migrations registered in metadata.
func (m *ChunkManager) ResumeMigrations() ([]string, error) {
	pending, err := m.PendingMigrations()
	if err != nil {
		return nil, err
	}
	var resumed []string
	for _, mig := range pending {
		if err := m.ResumeMigration(mig.ID); err != nil {
			return resumed, err
		}
		resumed = append(resumed, mig.ID)
	}
	return resumed, nil
}

// Migrate runs a full migration of chunk to target shard (start + resume).
func (m *ChunkManager) Migrate(namespace string, chunk Chunk, to core.ShardID) (string, error) {
	id, err := m.StartMigration(namespace, chunk, to)
	if err != nil {
		return "", err
	}
	if err := m.ResumeMigration(id); err != nil {
		return id, err
	}
	return id, nil
}

// DrainShard marks a shard as draining so the balancer moves chunks off it and
// no new migrations target it.
func (m *ChunkManager) DrainShard(shardID core.ShardID) error {
	return m.mutateConfig(func(cfg *ClusterConfig) (bool, error) {
		info, ok := cfg.Shards[shardID]
		if !ok {
			return false, core.Newf(core.KindNotFound, "shard %d does not exist", shardID)
		}
		if info.Draining {
			return false, nil
		}
		info.Draining = true
		cfg.Shards[shardID] = info
		cfg.Epoch++
		return true, nil
	})
}

// ActivateShard clears a shard's draining flag.
func (m *ChunkManager) ActivateShard(shardID core.ShardID) error {
	return m.mutateConfig(func(cfg *ClusterConfig) (bool, error) {
		info, ok := cfg.Shards[shardID]
		if !ok {
			return false, core.Newf(core.KindNotFound, "shard %d does not exist", shardID)
		}
		if !info.Draining {
			return false, nil
		}
		info.Draining = false
		cfg.Shards[shardID] = info
		cfg.Epoch++
		return true, nil
	})
}

// RemoveShard removes a drained shard that owns no chunks.
func (m *ChunkManager) RemoveShard(shardID core.ShardID) error {
	return m.mutateConfig(func(cfg *ClusterConfig) (bool, error) {
		info, ok := cfg.Shards[shardID]
		if !ok {
			return false, core.Newf(core.KindNotFound, "shard %d does not exist", shardID)
		}
		if !info.Draining {
			return false, core.Newf(core.KindConflict, "shard %d is not draining", shardID)
		}
		for _, coll := range cfg.Collections {
			for _, ch := range coll.Chunks {
				if ch.Shard == shardID {
					return false, core.Newf(core.KindConflict, "shard %d still owns chunks", shardID)
				}
			}
		}
		delete(cfg.Shards, shardID)
		cfg.Epoch++
		return true, nil
	})
}

// BalanceOptions tunes the balancer.
type BalanceOptions struct {
	// Threshold is the maximum chunk-count difference tolerated (default 1).
	Threshold int
	// MaxMoves caps migrations started in this Balance call (throttling;
	// default 8).
	MaxMoves int
	// Zones optionally enforces M9-03 zone placement: chunks whose range is
	// covered by a zone may only move to shards matching that zone's tags.
	Zones []Zone
}

// BalanceMove describes one chunk move performed by the balancer.
type BalanceMove struct {
	Namespace string
	Chunk     Chunk
	From      core.ShardID
	To        core.ShardID
	JobID     string
}

// BalanceReport summarizes a balancer run.
type BalanceReport struct {
	Moves                []BalanceMove
	ChunksPerShardBefore map[core.ShardID]int
	ChunksPerShardAfter  map[core.ShardID]int
	SkewBefore           int
	SkewAfter            int
	SkippedCollections   []string
	Metrics              ChunkMetrics
}

func shardTagsMatchZone(zone Zone, shardTags []string) bool {
	return zone.MatchShard(shardTags)
}

func chunkZoneAllowed(zones []Zone, shardTags []string, ch Chunk) bool {
	if len(zones) == 0 {
		return true
	}
	for _, z := range zones {
		for _, r := range z.allRanges() {
			overlap := rangesOverlap(r, ZoneRange{Min: ch.Min, Max: ch.Max})
			if !overlap {
				continue
			}
			if !shardTagsMatchZone(z, shardTags) {
				return false
			}
		}
	}
	return true
}

func chunkCounts(cfg *ClusterConfig) map[core.ShardID]int {
	out := map[core.ShardID]int{}
	for id := range cfg.Shards {
		out[id] = 0
	}
	for _, coll := range cfg.Collections {
		for _, ch := range coll.Chunks {
			out[ch.Shard]++
		}
	}
	return out
}

func chunkCountSkew(counts map[core.ShardID]int) int {
	if len(counts) == 0 {
		return 0
	}
	min, max := int(^uint(0)>>1), -1
	for _, n := range counts {
		if n < min {
			min = n
		}
		if n > max {
			max = n
		}
	}
	if max < 0 {
		return 0
	}
	return max - min
}

// Balance migrates chunks away from draining shards and equalizes chunk counts
// across active data-bearing shards until the count skew is within Threshold
// or MaxMoves migrations have been started.
func (m *ChunkManager) Balance(opts BalanceOptions) (BalanceReport, error) {
	if opts.Threshold <= 0 {
		opts.Threshold = 1
	}
	if opts.MaxMoves <= 0 {
		opts.MaxMoves = 8
	}
	cfg, err := m.Store.Load()
	if err != nil {
		return BalanceReport{}, err
	}
	report := BalanceReport{
		ChunksPerShardBefore: chunkCounts(&cfg),
		SkewBefore:           chunkCountSkew(chunkCounts(&cfg)),
	}
	m.incMetrics(func(mt *ChunkMetrics) { mt.BalanceRuns++ })
	warned := map[string]bool{}
	for moves := 0; moves < opts.MaxMoves; moves++ {
		cfg, err = m.Store.Load()
		if err != nil {
			return report, err
		}
		counts := chunkCounts(&cfg)
		// Pick donor: draining shard with chunks first, otherwise shard with
		// most chunks. Pick target: active (non-draining) shard with fewest
		// chunks (not donor), and not the same collection's single winner.
		var donorID core.ShardID
		haveDonor := false
		donorDraining := false
		bestDonorCount := -1
		for id, info := range cfg.Shards {
			if counts[id] == 0 {
				continue
			}
			if info.Draining {
				if !donorDraining || counts[id] > bestDonorCount || (counts[id] == bestDonorCount && id < donorID) {
					donorID, donorDraining, bestDonorCount, haveDonor = id, true, counts[id], true
				}
				continue
			}
			if donorDraining {
				continue
			}
			if !haveDonor || counts[id] > bestDonorCount || (counts[id] == bestDonorCount && id < donorID) {
				donorID, bestDonorCount, haveDonor = id, counts[id], true
			}
		}
		if !haveDonor {
			break
		}
		var targetID core.ShardID
		haveTarget := false
		targetCount := int(^uint(0) >> 1)
		for id, info := range cfg.Shards {
			if id == donorID || info.Draining {
				continue
			}
			if !haveTarget || counts[id] < targetCount || (counts[id] == targetCount && id < targetID) {
				targetID, targetCount, haveTarget = id, counts[id], true
			}
		}
		if !haveTarget {
			break
		}
		if !donorDraining && counts[donorID]-counts[targetID] <= opts.Threshold {
			break
		}
		if donorDraining && !optsIncludeDraining(&cfg, donorID) {
			break
		}
		// Choose a chunk on donor from a collection with no active migration.
		var chosenNS string
		var chosenChunk Chunk
		found := false
		// Prefer a collection whose chunk is not the last chunk on donor if
		// possible; deterministic namespace/chunk ordering.
		nsList := make([]string, 0, len(cfg.Collections))
		for ns := range cfg.Collections {
			nsList = append(nsList, ns)
		}
		sort.Strings(nsList)
		for _, ns := range nsList {
			coll := cfg.Collections[ns]
			active := false
			for _, mig := range cfg.Migrations {
				if mig.Namespace == ns {
					active = true
					break
				}
			}
			if active {
				if !warned[ns] {
					warned[ns] = true
					report.SkippedCollections = append(report.SkippedCollections, ns)
				}
				continue
			}
			for i, ch := range coll.Chunks {
				if ch.Shard != donorID {
					continue
				}
				if len(opts.Zones) > 0 && !chunkZoneAllowed(opts.Zones, cfg.Shards[targetID].Tags, ch) {
					continue
				}
				// Don't make target take more than donor by moving if donor only
				// has one chunk and target has same? Throttle still valid.
				_ = i
				chosenNS = ns
				chosenChunk = cloneChunk(ch)
				chosenChunk.Namespace = ns
				found = true
				break
			}
			if found {
				break
			}
		}
		if !found {
			break
		}
		id, err := m.StartMigration(chosenNS, chosenChunk, targetID)
		if err != nil {
			if core.IsKind(err, core.KindConflict) {
				// Another migration may have started concurrently; retry.
				continue
			}
			return report, err
		}
		if err := m.ResumeMigration(id); err != nil {
			return report, err
		}
		report.Moves = append(report.Moves, BalanceMove{
			Namespace: chosenNS, Chunk: chosenChunk, From: donorID, To: targetID, JobID: id,
		})
		m.incMetrics(func(mt *ChunkMetrics) { mt.ChunksBalanced++ })
	}
	finalCfg, err := m.Store.Load()
	if err != nil {
		return report, err
	}
	report.ChunksPerShardAfter = chunkCounts(&finalCfg)
	report.SkewAfter = chunkCountSkew(report.ChunksPerShardAfter)
	report.Metrics = m.Metrics()
	return report, nil
}

func optsIncludeDraining(cfg *ClusterConfig, id core.ShardID) bool {
	info, ok := cfg.Shards[id]
	return ok && info.Draining
}

// Ensure context import is used if future callers want cancellable balance.
var _ = context.Background

// DescribeCollection returns a copy of collection chunk metadata.
func (m *ChunkManager) DescribeCollection(namespace string) (CollectionConfig, error) {
	cfg, err := m.Store.Load()
	if err != nil {
		return CollectionConfig{}, err
	}
	coll, ok := cfg.Collections[namespace]
	if !ok {
		return CollectionConfig{}, ChunkNotFoundError(namespace, "collection metadata missing")
	}
	return coll, nil
}

// CollectionRecords returns all live records for namespace across chunks in
// key order (test/reference helper; routes through ShardData).
func (m *ChunkManager) CollectionRecords(namespace string) ([]ShardRecord, error) {
	coll, err := m.DescribeCollection(namespace)
	if err != nil {
		return nil, err
	}
	var out []ShardRecord
	for _, ch := range coll.Chunks {
		recs, _, err := m.Data.Snapshot(ch.Shard, namespace, ch.Min, ch.Max)
		if err != nil {
			return nil, err
		}
		out = append(out, recs...)
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	return out, nil
}
