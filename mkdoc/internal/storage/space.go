package storage

// SpaceGuard enforces disk-space headroom and maps ENOSPC/EDQUOT/short writes
// to core.KindStorageFull (task M1-26, audit G5; ARCHITECTURE.md failure model).
// TODO(M1-26): implement free-space probing, pre-write reservation, reserved
// WAL headroom, background-job pause/resume, and metrics.
type SpaceGuard struct{}

// SpaceStats reports disk-space accounting for a data directory.
type SpaceStats struct {
	FreeBytes        uint64
	ReservedHeadroom uint64
	ReservedForWAL   uint64
	BackgroundPaused bool
}

// NewSpaceGuard creates a guard for dataDir with reservedHeadroom bytes kept
// free for WAL/checkpoint recovery.
func NewSpaceGuard(dataDir string, reservedHeadroom int64) (*SpaceGuard, error) {
	panic("TODO(M1-26): disk space guard")
}

// Reserve checks and accounts for n bytes before a write; returns
// core.KindStorageFull when free space minus headroom would be exceeded.
func (g *SpaceGuard) Reserve(n int64) error {
	panic("TODO(M1-26): reserve disk space")
}

// Release returns previously reserved bytes (e.g. after segment truncation).
func (g *SpaceGuard) Release(n int64) {
	panic("TODO(M1-26): release disk space reservation")
}

// Stats returns current free/reserved/pause state.
func (g *SpaceGuard) Stats() (SpaceStats, error) {
	panic("TODO(M1-26): disk space stats")
}
