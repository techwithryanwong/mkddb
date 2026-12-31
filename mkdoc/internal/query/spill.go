package query

import "context"

// SpillConfig configures query spill files for sorts/groups over memory budget
// (task M4-10, audit G12).
type SpillConfig struct {
	Dir              string
	MaxBytesPerQuery int64
	MaxBytesTotal    int64
	Encrypt          func([]byte) ([]byte, error) // optional at-rest encryption hook
}

// SpillManager creates, accounts, and cleans up query spill files.
// TODO(M4-10): implement temp dir creation, per-query/server quotas, startup GC
// of stale spill directories, allowDiskUse:false enforcement, ENOSPC ->
// core.KindStorageFull, and metrics.
type SpillManager struct {
	Config SpillConfig
}

// SpillFile is one spill file owned by a query operator.
type SpillFile struct{}

// NewSpillManager initializes the spill directory and cleans stale files.
func NewSpillManager(cfg SpillConfig) (*SpillManager, error) {
	panic("TODO(M4-10): spill manager init")
}

// Create opens a new spill file for queryID.
func (m *SpillManager) Create(ctx context.Context, queryID string) (*SpillFile, error) {
	panic("TODO(M4-10): create spill file")
}

// GC removes stale spill files from crashed queries, returning files removed.
func (m *SpillManager) GC() (int, error) {
	panic("TODO(M4-10): spill GC")
}

// Write appends bytes to the spill file.
func (f *SpillFile) Write(p []byte) (int, error) {
	panic("TODO(M4-10): spill write")
}

// Close flushes and removes the spill file, releasing quota.
func (f *SpillFile) Close() error {
	panic("TODO(M4-10): spill close")
}
