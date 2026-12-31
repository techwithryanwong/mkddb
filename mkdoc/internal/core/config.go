package core

import (
	"path/filepath"
	"time"
)

// Config holds engine configuration. Defaults apply when fields are zero;
// callers can load from file/env/flags and override programmatically.
// TODO(M1): Config.Validate (conflicting options, min/max bounds) + loaders
// (mkdoc.toml/JSON, MKDDOC_* env vars).
type Config struct {
	DataDir               string
	HotMaxBytes           int
	DocMaxBytes           int
	HotMaxDocumentBytes   int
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
		HotMaxDocumentBytes:   16 * 1024,
		Durability:            DurabilityBalanced,
		WALSegmentBytes:       64 * 1024 * 1024,
		MaxConnections:        1024,
		MemoryBudgetBytes:     512 * 1024 * 1024,
		QueryTimeout:          30 * time.Second,
		BackgroundMaintenance: true,
		Listen:                []string{"127.0.0.1:27017"},
	}
}
