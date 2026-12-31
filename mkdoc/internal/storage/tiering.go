package storage

// Heat-based tiering between hot / warm / cold.
//
// TODO(M10):
//   - per-doc heat score updated on read/write: decayed access count + recency
//     (exponentially weighted, no per-access allocation; maybe a small sketch)
//   - placement policy: hot if size <= hot_max && heat >= promote_heat;
//     warm if size > hot_max || heat in mid band; cold if size > warm_max ||
//     untouched for cold_after
//   - background job batch-migrates docs: read source tier, write dest, atomically
//     flip location pointer / MovedToWarm status, update indexes, reclaim source
//   - hysteresis to avoid thrashing; pin docs read by active snapshots
//   - metrics: docs per tier, bytes per tier, migration rate

// TierPolicy configures placement thresholds.
type TierPolicy struct {
	HotMaxBytes    int
	PromoteHeat    float64
	DemoteHeat     float64
	ColdAfterReads uint64
}

// DefaultTierPolicy returns default thresholds.
func DefaultTierPolicy() TierPolicy {
	return TierPolicy{HotMaxBytes: 16 * 1024, PromoteHeat: 0.7, DemoteHeat: 0.2}
}

// TieringJob runs bounded re-tiering batches.
type TieringJob struct {
	Policy TierPolicy
}

// RunBatch performs one bounded batch of re-tiering decisions.
func (t *TieringJob) RunBatch() error { panic("TODO(M10): tiering batch") }
