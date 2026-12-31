package core

import (
	"path/filepath"
	"time"
)

// Config holds engine configuration. Defaults apply when fields are zero;
// callers can load from file/env/flags and override programmatically.
// MemoryBudgetBytes is the total cap for engine-owned memory (hot page cache,
// warm block cache, result caches, per-query budgets). The server also sets
// GOMEMLIMIT to ~85% of the container memory limit so the Go runtime does not
// get OOM-killed before budgets kick in (see ARCHITECTURE.md "Memory").
// TODO(M1): Config.Validate (conflicting options, min/max bounds, hot <= doc) +
// loaders (mkdoc.toml/JSON, MKDDOC_* env vars).
type Config struct {
	DataDir string
	// HotMaxBytes is the maximum document payload size (bytes) kept in the hot
	// tier. Documents larger than this are placed in the warm block store (up to
	// DocMaxBytes). Default 16 KiB.
	HotMaxBytes int
	// DocMaxBytes is the absolute document payload cap.
	DocMaxBytes           int
	Durability            DurabilityLevel
	WALSegmentBytes       int64
	MaxConnections        int
	MemoryBudgetBytes     int64
	QueryTimeout          time.Duration
	BackgroundMaintenance bool
	Listen                []string
}

// DefaultConfig returns the built-in defaults.
func DefaultConfig() Config {
	return Config{
		DataDir:               filepath.Join(".", "mkdoc-data"),
		HotMaxBytes:           16 * 1024,
		DocMaxBytes:           16 * 1024 * 1024,
		Durability:            DurabilityBalanced,
		WALSegmentBytes:       64 * 1024 * 1024,
		MaxConnections:        1024,
		MemoryBudgetBytes:     512 * 1024 * 1024,
		QueryTimeout:          30 * time.Second,
		BackgroundMaintenance: true,
		Listen:                []string{"127.0.0.1:27017"},
	}
}
