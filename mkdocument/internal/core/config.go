package core

import (
	"path/filepath"
	"strings"
	"time"
)

// Retention and offline-window bounds enforced by Config.Validate (see
// docs/OFFLINE_SYNC.md §9.1): all sync retention windows default to 30 days and
// must cover the longest supported offline/retry window.
const (
	MaxOfflineWindowSecs = 30 * 24 * 3600 // 2592000 seconds (30 days)
	MinRetryWindowSecs   = MaxOfflineWindowSecs
)

// Config/limits/defaults reference: docs/OPERATIONS.md. SyncConfig configures
// offline sync retention, limits and scope guards
// (docs/OFFLINE_SYNC.md; D25/D26). Retention values are seconds.
//
// Validation rule (Config.Validate): OplogRetentionSecs, TombstoneRetentionSecs,
// IdempotencyRetentionSecs and ConflictSiblingRetentionSecs must cover the
// longest supported offline window and never be lowered below an existing
// client checkpoint's age (operator guidance: default all to 30 days).
type SyncConfig struct {
	TombstoneRetentionSecs       int
	OplogRetentionSecs           int
	IdempotencyRetentionSecs     int
	ConflictSiblingRetentionSecs int
	MaxScopesPerClient           int
	MaxCollectionsPerScope       int
	MaxPushOps                   int
	MaxPushBytes                 int
	MaxPullChanges               int
	MaxPullBytes                 int
	MaxFilterDepth               int
	MaxProjectionFields          int
	MaxTxnGroupOps               int
}

// DefaultSyncConfig returns offline sync defaults.
func DefaultSyncConfig() SyncConfig {
	return SyncConfig{
		TombstoneRetentionSecs:       30 * 24 * 3600, // 30 days
		OplogRetentionSecs:           30 * 24 * 3600, // 30 days, also bounded by oplogMinBytes
		IdempotencyRetentionSecs:     30 * 24 * 3600, // >= the offline/retry window
		ConflictSiblingRetentionSecs: 30 * 24 * 3600,
		MaxScopesPerClient:           32,
		MaxCollectionsPerScope:       16,
		MaxPushOps:                   256,
		MaxPushBytes:                 1 << 20, // 1 MiB
		MaxPullChanges:               1000,
		MaxPullBytes:                 2 << 20, // 2 MiB
		MaxFilterDepth:               20,
		MaxProjectionFields:          64,
		MaxTxnGroupOps:               100,
	}
}

// Config holds engine configuration. Defaults apply when fields are zero;
// callers can load from file/env/flags and override programmatically.
// MemoryBudgetBytes is the total cap for engine-owned memory (hot page cache,
// warm block cache, result caches, per-query budgets). The server also sets
// GOMEMLIMIT to ~85% of the container memory limit so the Go runtime does not
// get OOM-killed before budgets kick in (see ARCHITECTURE.md "Memory").
//
// SnapshotLease bounds how long an MVCC snapshot may stay open (M1). Sync holds
// the retention matrix described in docs/OFFLINE_SYNC.md §9.
// TODO(M1): Config.Validate (conflicting options, min/max bounds, hot <= doc,
// retention relationships, lease > 0) + loaders (mkdocument.toml/JSON, MKDOCUMENT_* env).
type Config struct {
	DataDir string
	// HotMaxBytes is the maximum document payload size (bytes) kept in the hot
	// tier. Documents larger than this are placed in the warm block store (up to
	// DocMaxBytes). Default 16 KiB.
	HotMaxBytes int
	// DocMaxBytes is the absolute document payload cap.
	DocMaxBytes     int
	Durability      DurabilityLevel
	WALSegmentBytes int64
	// ReservedDiskBytes is the disk headroom kept free for WAL/checkpoint
	// recovery (M1-26, audit G5); writes fail with KindStorageFull before it is
	// consumed and background jobs pause when low.
	ReservedDiskBytes int64
	MaxConnections    int
	MemoryBudgetBytes int64
	QueryTimeout      time.Duration
	SnapshotLease     time.Duration
	// SpillDir is the query temp-spill directory (empty = a directory under
	// DataDir); SpillMaxBytesPerQuery/SpillMaxBytesTotal bound query spill usage
	// (M4-10, audit G12).
	SpillDir              string
	SpillMaxBytesPerQuery int64
	SpillMaxBytesTotal    int64
	Sync                  SyncConfig
	BackgroundMaintenance bool
	Listen                []string
}

// DefaultConfig returns the built-in defaults.
func DefaultConfig() Config {
	return Config{
		DataDir:               filepath.Join(".", "mkdocument-data"),
		HotMaxBytes:           16 * 1024,
		DocMaxBytes:           16 * 1024 * 1024,
		Durability:            DurabilityBalanced,
		WALSegmentBytes:       64 * 1024 * 1024,
		ReservedDiskBytes:     128 * 1024 * 1024,
		MaxConnections:        1024,
		MemoryBudgetBytes:     512 * 1024 * 1024,
		QueryTimeout:          30 * time.Second,
		SnapshotLease:         5 * time.Minute,
		SpillMaxBytesPerQuery: 256 * 1024 * 1024,
		SpillMaxBytesTotal:    2 * 1024 * 1024 * 1024,
		Sync:                  DefaultSyncConfig(),
		BackgroundMaintenance: true,
		Listen:                []string{"127.0.0.1:27017"},
	}
}

func configValidationError(field, format string, args ...any) error {
	e := Newf(KindValidation, format, args...)
	e.Details = map[string]string{"field": field}
	return e
}

// Validate checks configuration bounds and the retention matrix documented in
// docs/OPERATIONS.md and docs/OFFLINE_SYNC.md §9.1. It never mutates cfg.
func (c Config) Validate() error {
	if strings.TrimSpace(c.DataDir) == "" {
		return configValidationError("data_dir", "data_dir must not be empty")
	}
	if c.HotMaxBytes <= 0 {
		return configValidationError("hot_max_bytes", "hot_max_bytes must be > 0, got %d", c.HotMaxBytes)
	}
	if c.DocMaxBytes <= 0 {
		return configValidationError("doc_max_bytes", "doc_max_bytes must be > 0, got %d", c.DocMaxBytes)
	}
	if c.HotMaxBytes > c.DocMaxBytes {
		return configValidationError("hot_max_bytes", "hot_max_bytes (%d) must be <= doc_max_bytes (%d)", c.HotMaxBytes, c.DocMaxBytes)
	}
	if c.DocMaxBytes > MaxDocumentBytes {
		return configValidationError("doc_max_bytes", "doc_max_bytes (%d) must be <= %d", c.DocMaxBytes, MaxDocumentBytes)
	}
	if !c.Durability.Valid() {
		return configValidationError("durability", "invalid durability level %q (want strict, balanced, fast, or ephemeral)", string(c.Durability))
	}
	if c.WALSegmentBytes <= 0 {
		return configValidationError("wal_segment_bytes", "wal_segment_bytes must be > 0, got %d", c.WALSegmentBytes)
	}
	if c.ReservedDiskBytes < 0 {
		return configValidationError("reserved_disk_bytes", "reserved_disk_bytes must be >= 0, got %d", c.ReservedDiskBytes)
	}
	if c.MaxConnections <= 0 {
		return configValidationError("max_connections", "max_connections must be > 0, got %d", c.MaxConnections)
	}
	if c.MemoryBudgetBytes <= 0 {
		return configValidationError("memory_budget_bytes", "memory_budget_bytes must be > 0, got %d", c.MemoryBudgetBytes)
	}
	if c.QueryTimeout < 0 {
		return configValidationError("query_timeout", "query_timeout must be >= 0, got %s", c.QueryTimeout)
	}
	if c.SnapshotLease <= 0 {
		return configValidationError("snapshot_lease", "snapshot_lease must be > 0, got %s", c.SnapshotLease)
	}
	if c.SpillMaxBytesPerQuery <= 0 {
		return configValidationError("spill_max_bytes_per_query", "spill_max_bytes_per_query must be > 0, got %d", c.SpillMaxBytesPerQuery)
	}
	if c.SpillMaxBytesTotal <= 0 {
		return configValidationError("spill_max_bytes_total", "spill_max_bytes_total must be > 0, got %d", c.SpillMaxBytesTotal)
	}
	if c.SpillMaxBytesPerQuery > c.SpillMaxBytesTotal {
		return configValidationError("spill_max_bytes_per_query", "spill_max_bytes_per_query (%d) must be <= spill_max_bytes_total (%d)", c.SpillMaxBytesPerQuery, c.SpillMaxBytesTotal)
	}

	s := c.Sync
	if s.OplogRetentionSecs < s.TombstoneRetentionSecs {
		return configValidationError("sync.oplog_retention_secs", "sync.oplog_retention_secs (%d) must be >= sync.tombstone_retention_secs (%d)", s.OplogRetentionSecs, s.TombstoneRetentionSecs)
	}
	if s.TombstoneRetentionSecs < MaxOfflineWindowSecs {
		return configValidationError("sync.tombstone_retention_secs", "sync.tombstone_retention_secs (%d) must be >= longest offline window (%d)", s.TombstoneRetentionSecs, MaxOfflineWindowSecs)
	}
	if s.IdempotencyRetentionSecs < MinRetryWindowSecs {
		return configValidationError("sync.idempotency_retention_secs", "sync.idempotency_retention_secs (%d) must be >= retry window (%d)", s.IdempotencyRetentionSecs, MinRetryWindowSecs)
	}
	if s.ConflictSiblingRetentionSecs < 0 {
		return configValidationError("sync.conflict_sibling_retention_secs", "sync.conflict_sibling_retention_secs must be >= 0, got %d", s.ConflictSiblingRetentionSecs)
	}
	syncCaps := []struct {
		name  string
		value int
	}{
		{"sync.max_scopes_per_client", s.MaxScopesPerClient},
		{"sync.max_collections_per_scope", s.MaxCollectionsPerScope},
		{"sync.max_push_ops", s.MaxPushOps},
		{"sync.max_push_bytes", s.MaxPushBytes},
		{"sync.max_pull_changes", s.MaxPullChanges},
		{"sync.max_pull_bytes", s.MaxPullBytes},
		{"sync.max_filter_depth", s.MaxFilterDepth},
		{"sync.max_projection_fields", s.MaxProjectionFields},
		{"sync.max_txn_group_ops", s.MaxTxnGroupOps},
	}
	for _, cap := range syncCaps {
		if cap.value <= 0 {
			return configValidationError(cap.name, "%s must be > 0, got %d", cap.name, cap.value)
		}
	}
	return nil
}
