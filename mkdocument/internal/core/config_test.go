package core

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestDefaultConfigValidates(t *testing.T) {
	cfg := DefaultConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("DefaultConfig().Validate() = %v", err)
	}
	// Defaults must stay unchanged.
	if cfg.HotMaxBytes != 16*1024 || cfg.DocMaxBytes != 16*1024*1024 ||
		cfg.Durability != DurabilityBalanced || cfg.SnapshotLease != 5*time.Minute {
		t.Fatalf("unexpected default values: %+v", cfg)
	}
}

func TestConfigValidateFailures(t *testing.T) {
	cases := []struct {
		name  string
		field string
		mut   func(*Config)
	}{
		{"empty data dir", "data_dir", func(c *Config) { c.DataDir = "" }},
		{"whitespace data dir", "data_dir", func(c *Config) { c.DataDir = "   " }},
		{"hot zero", "hot_max_bytes", func(c *Config) { c.HotMaxBytes = 0 }},
		{"hot negative", "hot_max_bytes", func(c *Config) { c.HotMaxBytes = -1 }},
		{"doc zero", "doc_max_bytes", func(c *Config) { c.DocMaxBytes = 0 }},
		{"hot > doc", "hot_max_bytes", func(c *Config) {
			c.DocMaxBytes = 1024
			c.HotMaxBytes = 2048
		}},
		{"doc > max bson", "doc_max_bytes", func(c *Config) {
			c.DocMaxBytes = MaxDocumentBytes + 1
			c.HotMaxBytes = 1024
		}},
		{"bad durability", "durability", func(c *Config) { c.Durability = DurabilityLevel("sometimes") }},
		{"wal segment zero", "wal_segment_bytes", func(c *Config) { c.WALSegmentBytes = 0 }},
		{"wal segment negative", "wal_segment_bytes", func(c *Config) { c.WALSegmentBytes = -10 }},
		{"reserved disk negative", "reserved_disk_bytes", func(c *Config) { c.ReservedDiskBytes = -1 }},
		{"max connections zero", "max_connections", func(c *Config) { c.MaxConnections = 0 }},
		{"memory budget zero", "memory_budget_bytes", func(c *Config) { c.MemoryBudgetBytes = 0 }},
		{"negative query timeout", "query_timeout", func(c *Config) { c.QueryTimeout = -time.Second }},
		{"snapshot lease zero", "snapshot_lease", func(c *Config) { c.SnapshotLease = 0 }},
		{"snapshot lease negative", "snapshot_lease", func(c *Config) { c.SnapshotLease = -time.Second }},
		{"spill per query zero", "spill_max_bytes_per_query", func(c *Config) { c.SpillMaxBytesPerQuery = 0 }},
		{"spill total zero", "spill_max_bytes_total", func(c *Config) { c.SpillMaxBytesTotal = 0 }},
		{"spill per query > total", "spill_max_bytes_per_query", func(c *Config) {
			c.SpillMaxBytesPerQuery = 100
			c.SpillMaxBytesTotal = 50
		}},
		{"oplog < tombstone", "sync.oplog_retention_secs", func(c *Config) {
			c.Sync.OplogRetentionSecs = c.Sync.TombstoneRetentionSecs - 1
		}},
		{"tombstone < offline window", "sync.tombstone_retention_secs", func(c *Config) {
			c.Sync.TombstoneRetentionSecs = MaxOfflineWindowSecs - 1
			c.Sync.OplogRetentionSecs = MaxOfflineWindowSecs - 1
		}},
		{"idempotency < retry window", "sync.idempotency_retention_secs", func(c *Config) {
			c.Sync.IdempotencyRetentionSecs = MinRetryWindowSecs - 1
		}},
		{"conflict sibling negative", "sync.conflict_sibling_retention_secs", func(c *Config) {
			c.Sync.ConflictSiblingRetentionSecs = -1
		}},
		{"max scopes zero", "sync.max_scopes_per_client", func(c *Config) { c.Sync.MaxScopesPerClient = 0 }},
		{"max collections zero", "sync.max_collections_per_scope", func(c *Config) { c.Sync.MaxCollectionsPerScope = 0 }},
		{"max push ops zero", "sync.max_push_ops", func(c *Config) { c.Sync.MaxPushOps = 0 }},
		{"max push bytes zero", "sync.max_push_bytes", func(c *Config) { c.Sync.MaxPushBytes = 0 }},
		{"max pull changes zero", "sync.max_pull_changes", func(c *Config) { c.Sync.MaxPullChanges = 0 }},
		{"max pull bytes zero", "sync.max_pull_bytes", func(c *Config) { c.Sync.MaxPullBytes = 0 }},
		{"max filter depth zero", "sync.max_filter_depth", func(c *Config) { c.Sync.MaxFilterDepth = 0 }},
		{"max projection fields zero", "sync.max_projection_fields", func(c *Config) { c.Sync.MaxProjectionFields = 0 }},
		{"max txn group ops zero", "sync.max_txn_group_ops", func(c *Config) { c.Sync.MaxTxnGroupOps = 0 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			tc.mut(&cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatal("Validate() = nil, want error")
			}
			if !IsKind(err, KindValidation) {
				t.Fatalf("KindOf(%v) = %v, want validation", err, KindOf(err))
			}
			e, ok := AsError(err)
			if !ok || e.Details["field"] != tc.field {
				t.Fatalf("error field detail = %+v, want %q", e, tc.field)
			}
		})
	}
}

func TestConfigValidateAllowsZeroOptionalValues(t *testing.T) {
	cfg := DefaultConfig()
	cfg.QueryTimeout = 0 // documented: 0 disables
	cfg.ReservedDiskBytes = 0
	cfg.SpillDir = "/tmp/spill"
	cfg.Sync.ConflictSiblingRetentionSecs = 0
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() = %v", err)
	}
}

func writeTempConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mkdocument.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestConfigFileLoaderAndDefaultsMerge(t *testing.T) {
	path := writeTempConfig(t, `{
		"data_dir": "/tmp/file-data",
		"hot_max_bytes": 4096,
		"durability": "STRICT",
		"query_timeout": "12s",
		"snapshot_lease": "2m",
		"background_maintenance": false,
		"listen": ["127.0.0.1:27018"],
		"sync": {
			"max_push_ops": 7,
			"oplog_retention_secs": 4000000
		}
	}`)
	cfg, err := LoadConfigFile(path)
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}
	if cfg.DataDir != "/tmp/file-data" || cfg.HotMaxBytes != 4096 ||
		cfg.Durability != DurabilityStrict || cfg.QueryTimeout != 12*time.Second ||
		cfg.SnapshotLease != 2*time.Minute || cfg.BackgroundMaintenance ||
		!reflect.DeepEqual(cfg.Listen, []string{"127.0.0.1:27018"}) {
		t.Fatalf("file fields not applied: %+v", cfg)
	}
	// Untouched fields inherit defaults.
	def := DefaultConfig()
	if cfg.DocMaxBytes != def.DocMaxBytes || cfg.MemoryBudgetBytes != def.MemoryBudgetBytes ||
		cfg.MaxConnections != def.MaxConnections || cfg.WALSegmentBytes != def.WALSegmentBytes {
		t.Fatalf("defaults not preserved: %+v", cfg)
	}
	if cfg.Sync.MaxPushOps != 7 || cfg.Sync.OplogRetentionSecs != 4000000 ||
		cfg.Sync.TombstoneRetentionSecs != def.Sync.TombstoneRetentionSecs ||
		cfg.Sync.MaxScopesPerClient != def.Sync.MaxScopesPerClient {
		t.Fatalf("sync merge mismatch: %+v", cfg.Sync)
	}
}

func TestConfigNumericDurationAndUnknownFields(t *testing.T) {
	path := writeTempConfig(t, `{"query_timeout": 5000000000, "snapshot_lease": "1m"}`)
	cfg, err := LoadConfigFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.QueryTimeout != 5*time.Second {
		t.Fatalf("numeric duration = %s", cfg.QueryTimeout)
	}
	badPath := writeTempConfig(t, `{"not_a_field": 1}`)
	if _, err := LoadConfigFile(badPath); !IsKind(err, KindValidation) {
		t.Fatalf("unknown field err = %v kind=%v", err, KindOf(err))
	}
	badPath = writeTempConfig(t, `{"query_timeout": "soon"}`)
	if _, err := LoadConfigFile(badPath); !IsKind(err, KindValidation) {
		t.Fatal("invalid duration should be validation error")
	}
	badPath = writeTempConfig(t, `{"data_dir": "a"} {"data_dir":"b"}`)
	if _, err := LoadConfigFile(badPath); !IsKind(err, KindValidation) {
		t.Fatal("trailing JSON should be rejected")
	}
}

func TestConfigFileMissingIsIOError(t *testing.T) {
	_, err := LoadConfigFile(filepath.Join(t.TempDir(), "nope.json"))
	if !IsKind(err, KindIO) {
		t.Fatalf("missing config err = %v kind=%v", err, KindOf(err))
	}
}

func TestConfigEnvOverridePrecedenceAndMerge(t *testing.T) {
	path := writeTempConfig(t, `{
		"data_dir": "/tmp/from-file",
		"hot_max_bytes": 2048,
		"durability": "strict",
		"query_timeout": "11s",
		"snapshot_lease": "3m",
		"listen": ["127.0.0.1:27018"],
		"sync": {"max_push_ops": 7}
	}`)
	env := map[string]string{
		"MKDOCUMENT_DATA_DIR":                  "/tmp/from-env",
		"MKDOCUMENT_HOT_MAX_BYTES":             "8192",
		"MKDOCUMENT_DURABILITY":                "fast",
		"MKDOCUMENT_SNAPSHOT_LEASE":            "4m",
		"MKDOCUMENT_QUERY_TIMEOUT":             "22s",
		"MKDOCUMENT_LISTEN":                    "127.0.0.1:27019,127.0.0.1:27020",
		"MKDOCUMENT_BACKGROUND_MAINTENANCE":    "false",
		"MKDOCUMENT_SYNC_MAX_PUSH_OPS":         "9",
		"MKDOCUMENT_SYNC_OPLOG_RETENTION_SECS": "5000000",
	}
	lookup := func(k string) string { return env[k] }
	cfg, err := LoadConfigFromEnv(path, lookup)
	if err != nil {
		t.Fatalf("LoadConfigFromEnv: %v", err)
	}
	// Env overrides file.
	if cfg.DataDir != "/tmp/from-env" || cfg.HotMaxBytes != 8192 ||
		cfg.Durability != DurabilityFast || cfg.SnapshotLease != 4*time.Minute ||
		cfg.QueryTimeout != 22*time.Second || cfg.BackgroundMaintenance ||
		!reflect.DeepEqual(cfg.Listen, []string{"127.0.0.1:27019", "127.0.0.1:27020"}) {
		t.Fatalf("env override failed: %+v", cfg)
	}
	if cfg.Sync.MaxPushOps != 9 || cfg.Sync.OplogRetentionSecs != 5000000 {
		t.Fatalf("env sync override failed: %+v", cfg.Sync)
	}
	// File value survives where env did not override.
	if cfg.Sync.TombstoneRetentionSecs != DefaultConfig().Sync.TombstoneRetentionSecs {
		t.Fatalf("sync tombstone default lost: %+v", cfg.Sync)
	}
	// Explicit programmatic override wins over both file and env.
	cfg.DataDir = "/tmp/explicit"
	cfg.QueryTimeout = 0
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.DataDir != "/tmp/explicit" || cfg.QueryTimeout != 0 {
		t.Fatal("explicit override not applied")
	}
}

func TestConfigEnvInvalidValues(t *testing.T) {
	cases := map[string]string{
		"MKDOCUMENT_HOT_MAX_BYTES":          "abc",
		"MKDOCUMENT_DURABILITY":             "sometimes",
		"MKDOCUMENT_QUERY_TIMEOUT":          "soon",
		"MKDOCUMENT_SNAPSHOT_LEASE":         "later",
		"MKDOCUMENT_BACKGROUND_MAINTENANCE": "maybe",
		"MKDOCUMENT_LISTEN":                 "[]",
		"MKDOCUMENT_SYNC_MAX_PUSH_OPS":      "NaN",
	}
	for k, v := range cases {
		t.Run(k, func(t *testing.T) {
			cfg := DefaultConfig()
			err := ApplyConfigEnv(&cfg, func(name string) string {
				if name == k {
					return v
				}
				return ""
			})
			if err == nil || !IsKind(err, KindValidation) {
				t.Fatalf("%s=%q err=%v kind=%v", k, v, err, KindOf(err))
			}
		})
	}
	// Validation still rejects a valid parse that breaks relationships.
	cfg := DefaultConfig()
	if err := ApplyConfigEnv(&cfg, func(name string) string {
		if name == "MKDOCUMENT_HOT_MAX_BYTES" {
			return "999999999"
		}
		return ""
	}); err != nil {
		t.Fatalf("parse should succeed: %v", err)
	}
	if err := cfg.Validate(); err == nil || !IsKind(err, KindValidation) {
		t.Fatalf("post-env Validate = %v", err)
	}
}

func TestConfigRoundTripDefaults(t *testing.T) {
	def := DefaultConfig()
	data, err := MarshalConfig(def)
	if err != nil {
		t.Fatalf("MarshalConfig: %v", err)
	}
	if !strings.Contains(string(data), `"sync"`) || !strings.Contains(string(data), `"query_timeout": "30s"`) {
		t.Fatalf("unexpected marshaled config:\n%s", data)
	}
	path := writeTempConfig(t, string(data))
	got, err := LoadConfigFile(path)
	if err != nil {
		t.Fatalf("LoadConfigFile(round-trip): %v", err)
	}
	if !reflect.DeepEqual(got, def) {
		t.Fatalf("round-trip mismatch:\n got=%+v\nwant=%+v", got, def)
	}
}

func TestLoadConfigWithoutFileUsesDefaultsAndEnv(t *testing.T) {
	cfg, err := LoadConfigFromEnv("", func(string) string { return "" })
	if err != nil {
		t.Fatalf("LoadConfigFromEnv(empty): %v", err)
	}
	if !reflect.DeepEqual(cfg, DefaultConfig()) {
		t.Fatalf("empty load != defaults: %+v", cfg)
	}
}
