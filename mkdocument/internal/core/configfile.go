package core

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"
)

// durationValue decodes a JSON duration: either a Go duration string such as
// "30s"/"5m" or a JSON number interpreted as nanoseconds (time.Duration JSON
// convention).
type durationValue struct {
	Value time.Duration
}

func (d *durationValue) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 {
		return fmt.Errorf("empty duration")
	}
	if b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		v, err := time.ParseDuration(s)
		if err != nil {
			return fmt.Errorf("invalid duration %q: %w", s, err)
		}
		d.Value = v
		return nil
	}
	var n int64
	if err := json.Unmarshal(b, &n); err != nil {
		return fmt.Errorf("invalid duration %s: %w", string(b), err)
	}
	d.Value = time.Duration(n)
	return nil
}

type syncFileConfig struct {
	TombstoneRetentionSecs       *int `json:"tombstone_retention_secs"`
	OplogRetentionSecs           *int `json:"oplog_retention_secs"`
	IdempotencyRetentionSecs     *int `json:"idempotency_retention_secs"`
	ConflictSiblingRetentionSecs *int `json:"conflict_sibling_retention_secs"`
	MaxScopesPerClient           *int `json:"max_scopes_per_client"`
	MaxCollectionsPerScope       *int `json:"max_collections_per_scope"`
	MaxPushOps                   *int `json:"max_push_ops"`
	MaxPushBytes                 *int `json:"max_push_bytes"`
	MaxPullChanges               *int `json:"max_pull_changes"`
	MaxPullBytes                 *int `json:"max_pull_bytes"`
	MaxFilterDepth               *int `json:"max_filter_depth"`
	MaxProjectionFields          *int `json:"max_projection_fields"`
	MaxTxnGroupOps               *int `json:"max_txn_group_ops"`
}

type configFile struct {
	DataDir               *string         `json:"data_dir"`
	HotMaxBytes           *int            `json:"hot_max_bytes"`
	DocMaxBytes           *int            `json:"doc_max_bytes"`
	Durability            *string         `json:"durability"`
	WALSegmentBytes       *int64          `json:"wal_segment_bytes"`
	ReservedDiskBytes     *int64          `json:"reserved_disk_bytes"`
	MaxConnections        *int            `json:"max_connections"`
	MemoryBudgetBytes     *int64          `json:"memory_budget_bytes"`
	QueryTimeout          *durationValue  `json:"query_timeout"`
	SnapshotLease         *durationValue  `json:"snapshot_lease"`
	SpillDir              *string         `json:"spill_dir"`
	SpillMaxBytesPerQuery *int64          `json:"spill_max_bytes_per_query"`
	SpillMaxBytesTotal    *int64          `json:"spill_max_bytes_total"`
	BackgroundMaintenance *bool           `json:"background_maintenance"`
	Listen                *[]string       `json:"listen"`
	Sync                  *syncFileConfig `json:"sync"`
}

// ApplyConfigJSON merges a JSON config document onto cfg. Omitted fields keep
// their existing values.
func ApplyConfigJSON(cfg *Config, data []byte) error {
	if cfg == nil {
		return Newf(KindInternal, "ApplyConfigJSON: nil config")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var f configFile
	if err := dec.Decode(&f); err != nil {
		return Wrap(KindValidation, err, "parse config JSON: %v", err)
	}
	// Reject trailing garbage after the top-level object.
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return Newf(KindValidation, "parse config JSON: unexpected trailing data")
		}
		return Wrap(KindValidation, err, "parse config JSON: %v", err)
	}
	applyConfigFile(cfg, &f)
	return nil
}

func applyConfigFile(cfg *Config, f *configFile) {
	if f.DataDir != nil {
		cfg.DataDir = *f.DataDir
	}
	if f.HotMaxBytes != nil {
		cfg.HotMaxBytes = *f.HotMaxBytes
	}
	if f.DocMaxBytes != nil {
		cfg.DocMaxBytes = *f.DocMaxBytes
	}
	if f.Durability != nil {
		cfg.Durability = DurabilityLevel(strings.ToLower(strings.TrimSpace(*f.Durability)))
	}
	if f.WALSegmentBytes != nil {
		cfg.WALSegmentBytes = *f.WALSegmentBytes
	}
	if f.ReservedDiskBytes != nil {
		cfg.ReservedDiskBytes = *f.ReservedDiskBytes
	}
	if f.MaxConnections != nil {
		cfg.MaxConnections = *f.MaxConnections
	}
	if f.MemoryBudgetBytes != nil {
		cfg.MemoryBudgetBytes = *f.MemoryBudgetBytes
	}
	if f.QueryTimeout != nil {
		cfg.QueryTimeout = f.QueryTimeout.Value
	}
	if f.SnapshotLease != nil {
		cfg.SnapshotLease = f.SnapshotLease.Value
	}
	if f.SpillDir != nil {
		cfg.SpillDir = *f.SpillDir
	}
	if f.SpillMaxBytesPerQuery != nil {
		cfg.SpillMaxBytesPerQuery = *f.SpillMaxBytesPerQuery
	}
	if f.SpillMaxBytesTotal != nil {
		cfg.SpillMaxBytesTotal = *f.SpillMaxBytesTotal
	}
	if f.BackgroundMaintenance != nil {
		cfg.BackgroundMaintenance = *f.BackgroundMaintenance
	}
	if f.Listen != nil {
		cfg.Listen = append([]string(nil), (*f.Listen)...)
	}
	if f.Sync != nil {
		s := &cfg.Sync
		if f.Sync.TombstoneRetentionSecs != nil {
			s.TombstoneRetentionSecs = *f.Sync.TombstoneRetentionSecs
		}
		if f.Sync.OplogRetentionSecs != nil {
			s.OplogRetentionSecs = *f.Sync.OplogRetentionSecs
		}
		if f.Sync.IdempotencyRetentionSecs != nil {
			s.IdempotencyRetentionSecs = *f.Sync.IdempotencyRetentionSecs
		}
		if f.Sync.ConflictSiblingRetentionSecs != nil {
			s.ConflictSiblingRetentionSecs = *f.Sync.ConflictSiblingRetentionSecs
		}
		if f.Sync.MaxScopesPerClient != nil {
			s.MaxScopesPerClient = *f.Sync.MaxScopesPerClient
		}
		if f.Sync.MaxCollectionsPerScope != nil {
			s.MaxCollectionsPerScope = *f.Sync.MaxCollectionsPerScope
		}
		if f.Sync.MaxPushOps != nil {
			s.MaxPushOps = *f.Sync.MaxPushOps
		}
		if f.Sync.MaxPushBytes != nil {
			s.MaxPushBytes = *f.Sync.MaxPushBytes
		}
		if f.Sync.MaxPullChanges != nil {
			s.MaxPullChanges = *f.Sync.MaxPullChanges
		}
		if f.Sync.MaxPullBytes != nil {
			s.MaxPullBytes = *f.Sync.MaxPullBytes
		}
		if f.Sync.MaxFilterDepth != nil {
			s.MaxFilterDepth = *f.Sync.MaxFilterDepth
		}
		if f.Sync.MaxProjectionFields != nil {
			s.MaxProjectionFields = *f.Sync.MaxProjectionFields
		}
		if f.Sync.MaxTxnGroupOps != nil {
			s.MaxTxnGroupOps = *f.Sync.MaxTxnGroupOps
		}
	}
}

// ApplyConfigFile reads path and merges it onto cfg without validating.
func ApplyConfigFile(cfg *Config, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return Wrap(KindIO, err, "read config file %q: %v", path, err)
	}
	if err := ApplyConfigJSON(cfg, data); err != nil {
		return Wrap(KindValidation, err, "config file %q: %v", path, err)
	}
	return nil
}

// LoadConfigFile returns DefaultConfig merged with the JSON config at path,
// then validated.
func LoadConfigFile(path string) (Config, error) {
	cfg := DefaultConfig()
	if err := ApplyConfigFile(&cfg, path); err != nil {
		return cfg, err
	}
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// ApplyConfigEnv merges MKDOCUMENT_* environment overrides onto cfg without
// validating. lookup is typically os.Getenv; an empty string means unset.
func ApplyConfigEnv(cfg *Config, lookup func(string) string) error {
	if cfg == nil {
		return Newf(KindInternal, "ApplyConfigEnv: nil config")
	}
	if lookup == nil {
		lookup = os.Getenv
	}
	get := func(name string) (string, bool) {
		v := lookup(name)
		if v == "" {
			return "", false
		}
		return strings.TrimSpace(v), true
	}
	var err error
	if v, ok := get("MKDOCUMENT_DATA_DIR"); ok {
		cfg.DataDir = v
	}
	if v, ok := get("MKDOCUMENT_HOT_MAX_BYTES"); ok {
		if cfg.HotMaxBytes, err = parseEnvInt("MKDOCUMENT_HOT_MAX_BYTES", v); err != nil {
			return err
		}
	}
	if v, ok := get("MKDOCUMENT_DOC_MAX_BYTES"); ok {
		if cfg.DocMaxBytes, err = parseEnvInt("MKDOCUMENT_DOC_MAX_BYTES", v); err != nil {
			return err
		}
	}
	if v, ok := get("MKDOCUMENT_DURABILITY"); ok {
		d, err := ParseDurability(v)
		if err != nil {
			return Wrap(KindValidation, err, "MKDOCUMENT_DURABILITY: %v", err)
		}
		cfg.Durability = d
	}
	if v, ok := get("MKDOCUMENT_WAL_SEGMENT_BYTES"); ok {
		if cfg.WALSegmentBytes, err = parseEnvInt64("MKDOCUMENT_WAL_SEGMENT_BYTES", v); err != nil {
			return err
		}
	}
	if v, ok := get("MKDOCUMENT_RESERVED_DISK_BYTES"); ok {
		if cfg.ReservedDiskBytes, err = parseEnvInt64("MKDOCUMENT_RESERVED_DISK_BYTES", v); err != nil {
			return err
		}
	}
	if v, ok := get("MKDOCUMENT_MAX_CONNECTIONS"); ok {
		if cfg.MaxConnections, err = parseEnvInt("MKDOCUMENT_MAX_CONNECTIONS", v); err != nil {
			return err
		}
	}
	if v, ok := get("MKDOCUMENT_MEMORY_BUDGET_BYTES"); ok {
		if cfg.MemoryBudgetBytes, err = parseEnvInt64("MKDOCUMENT_MEMORY_BUDGET_BYTES", v); err != nil {
			return err
		}
	}
	if v, ok := get("MKDOCUMENT_QUERY_TIMEOUT"); ok {
		d, derr := time.ParseDuration(v)
		if derr != nil {
			return envDurationError("MKDOCUMENT_QUERY_TIMEOUT", v, derr)
		}
		cfg.QueryTimeout = d
	}
	if v, ok := get("MKDOCUMENT_SNAPSHOT_LEASE"); ok {
		d, derr := time.ParseDuration(v)
		if derr != nil {
			return envDurationError("MKDOCUMENT_SNAPSHOT_LEASE", v, derr)
		}
		cfg.SnapshotLease = d
	}
	if v, ok := get("MKDOCUMENT_SPILL_DIR"); ok {
		cfg.SpillDir = v
	}
	if v, ok := get("MKDOCUMENT_SPILL_MAX_BYTES_PER_QUERY"); ok {
		if cfg.SpillMaxBytesPerQuery, err = parseEnvInt64("MKDOCUMENT_SPILL_MAX_BYTES_PER_QUERY", v); err != nil {
			return err
		}
	}
	if v, ok := get("MKDOCUMENT_SPILL_MAX_BYTES_TOTAL"); ok {
		if cfg.SpillMaxBytesTotal, err = parseEnvInt64("MKDOCUMENT_SPILL_MAX_BYTES_TOTAL", v); err != nil {
			return err
		}
	}
	if v, ok := get("MKDOCUMENT_BACKGROUND_MAINTENANCE"); ok {
		b, berr := strconv.ParseBool(v)
		if berr != nil {
			return Newf(KindValidation, "MKDOCUMENT_BACKGROUND_MAINTENANCE: invalid bool %q", v)
		}
		cfg.BackgroundMaintenance = b
	}
	if v, ok := get("MKDOCUMENT_LISTEN"); ok {
		list, lerr := parseListenList(v)
		if lerr != nil {
			return Wrap(KindValidation, lerr, "MKDOCUMENT_LISTEN: %v", lerr)
		}
		cfg.Listen = list
	}

	s := &cfg.Sync
	intEnv := []struct {
		name string
		dst  *int
	}{
		{"MKDOCUMENT_SYNC_TOMBSTONE_RETENTION_SECS", &s.TombstoneRetentionSecs},
		{"MKDOCUMENT_SYNC_OPLOG_RETENTION_SECS", &s.OplogRetentionSecs},
		{"MKDOCUMENT_SYNC_IDEMPOTENCY_RETENTION_SECS", &s.IdempotencyRetentionSecs},
		{"MKDOCUMENT_SYNC_CONFLICT_SIBLING_RETENTION_SECS", &s.ConflictSiblingRetentionSecs},
		{"MKDOCUMENT_SYNC_MAX_SCOPES_PER_CLIENT", &s.MaxScopesPerClient},
		{"MKDOCUMENT_SYNC_MAX_COLLECTIONS_PER_SCOPE", &s.MaxCollectionsPerScope},
		{"MKDOCUMENT_SYNC_MAX_PUSH_OPS", &s.MaxPushOps},
		{"MKDOCUMENT_SYNC_MAX_PUSH_BYTES", &s.MaxPushBytes},
		{"MKDOCUMENT_SYNC_MAX_PULL_CHANGES", &s.MaxPullChanges},
		{"MKDOCUMENT_SYNC_MAX_PULL_BYTES", &s.MaxPullBytes},
		{"MKDOCUMENT_SYNC_MAX_FILTER_DEPTH", &s.MaxFilterDepth},
		{"MKDOCUMENT_SYNC_MAX_PROJECTION_FIELDS", &s.MaxProjectionFields},
		{"MKDOCUMENT_SYNC_MAX_TXN_GROUP_OPS", &s.MaxTxnGroupOps},
	}
	for _, item := range intEnv {
		if v, ok := get(item.name); ok {
			n, perr := parseEnvInt(item.name, v)
			if perr != nil {
				return perr
			}
			*item.dst = n
		}
	}
	return nil
}

// LoadConfigFromEnv loads defaults, then path (when non-empty), then MKDOCUMENT_*
// environment variables, and validates the result. lookup supplies env values.
func LoadConfigFromEnv(path string, lookup func(string) string) (Config, error) {
	cfg := DefaultConfig()
	if path != "" {
		if err := ApplyConfigFile(&cfg, path); err != nil {
			return cfg, err
		}
	}
	if err := ApplyConfigEnv(&cfg, lookup); err != nil {
		return cfg, err
	}
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// LoadConfig loads defaults + optional JSON config file (when path is
// non-empty) + MKDOCUMENT_* env overrides, then validates. Callers apply explicit
// programmatic overrides after loading (before starting the server) and call
// Validate again if they change validated fields.
func LoadConfig(path string) (Config, error) {
	return LoadConfigFromEnv(path, os.Getenv)
}

func parseEnvInt(name, v string) (int, error) {
	n, err := strconv.ParseInt(v, 10, 0)
	if err != nil {
		return 0, Newf(KindValidation, "%s: invalid integer %q", name, v)
	}
	return int(n), nil
}

func parseEnvInt64(name, v string) (int64, error) {
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, Newf(KindValidation, "%s: invalid integer %q", name, v)
	}
	return n, nil
}

func envDurationError(name, v string, err error) error {
	return Newf(KindValidation, "%s: invalid duration %q: %v", name, v, err)
}

func parseListenList(v string) ([]string, error) {
	if strings.HasPrefix(v, "[") {
		var list []string
		if err := json.Unmarshal([]byte(v), &list); err != nil {
			return nil, fmt.Errorf("invalid listen list: %v", err)
		}
		if err := validateListenList(list); err != nil {
			return nil, err
		}
		return list, nil
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	if err := validateListenList(out); err != nil {
		return nil, err
	}
	return out, nil
}

func validateListenList(list []string) error {
	if len(list) == 0 {
		return fmt.Errorf("listen list must not be empty")
	}
	for _, l := range list {
		if strings.TrimSpace(l) == "" {
			return fmt.Errorf("listen address must not be empty")
		}
	}
	return nil
}

// MarshalConfig serializes cfg to the canonical JSON config schema (inverse of
// ApplyConfigJSON). Useful for `mkdocument init` defaults round-trips.
func MarshalConfig(cfg Config) ([]byte, error) {
	s := cfg.Sync
	out := map[string]any{
		"data_dir":                  cfg.DataDir,
		"hot_max_bytes":             cfg.HotMaxBytes,
		"doc_max_bytes":             cfg.DocMaxBytes,
		"durability":                string(cfg.Durability),
		"wal_segment_bytes":         cfg.WALSegmentBytes,
		"reserved_disk_bytes":       cfg.ReservedDiskBytes,
		"max_connections":           cfg.MaxConnections,
		"memory_budget_bytes":       cfg.MemoryBudgetBytes,
		"query_timeout":             cfg.QueryTimeout.String(),
		"snapshot_lease":            cfg.SnapshotLease.String(),
		"spill_dir":                 cfg.SpillDir,
		"spill_max_bytes_per_query": cfg.SpillMaxBytesPerQuery,
		"spill_max_bytes_total":     cfg.SpillMaxBytesTotal,
		"background_maintenance":    cfg.BackgroundMaintenance,
		"listen":                    append([]string(nil), cfg.Listen...),
		"sync": map[string]any{
			"tombstone_retention_secs":        s.TombstoneRetentionSecs,
			"oplog_retention_secs":            s.OplogRetentionSecs,
			"idempotency_retention_secs":      s.IdempotencyRetentionSecs,
			"conflict_sibling_retention_secs": s.ConflictSiblingRetentionSecs,
			"max_scopes_per_client":           s.MaxScopesPerClient,
			"max_collections_per_scope":       s.MaxCollectionsPerScope,
			"max_push_ops":                    s.MaxPushOps,
			"max_push_bytes":                  s.MaxPushBytes,
			"max_pull_changes":                s.MaxPullChanges,
			"max_pull_bytes":                  s.MaxPullBytes,
			"max_filter_depth":                s.MaxFilterDepth,
			"max_projection_fields":           s.MaxProjectionFields,
			"max_txn_group_ops":               s.MaxTxnGroupOps,
		},
	}
	b, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return nil, Wrap(KindInternal, err, "marshal config: %v", err)
	}
	return append(b, '\n'), nil
}
