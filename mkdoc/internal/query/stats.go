package query

// MCVEntry is one most-common-value estimate.
type MCVEntry struct {
	Value []byte
	Freq  float64
}

// FieldStats holds per-field statistics used by the optimizer.
type FieldStats struct {
	NDV             uint64
	NullCount       uint64
	Min             []byte
	Max             []byte
	MCV             []MCVEntry
	HistogramBounds [][]byte
	HistogramCounts []uint64
}

// CollectionStats holds per-collection statistics.
type CollectionStats struct {
	DocCount   uint64
	AvgDocSize float64
	Fields     map[string]FieldStats
}

// StatsCatalog provides collection statistics to the optimizer.
type StatsCatalog interface {
	CollectionStats(collection string) (CollectionStats, bool)
}

// StatsStore collects and persists statistics.
//
// Collected by Analyze(collection):
//   - doc count, avg doc size, size histogram by tier
//   - per indexed field: NDV, null/missing counts, MCV (most common values +
//     frequencies), equi-depth histogram (bounds + counts), min/max
//   - sampled for large collections (deterministic sampling for reproducibility)
//   - persisted per collection as stats.json; invalidated/refreshed after a
//     configurable write delta (lazy auto-analyze on query, bounded)
//
// TODO(M4): implement Analyze (bounded-memory sampling; exact for small
// collections), Selectivity(field, predicate), EstimateGroupCard.
type StatsStore struct{}

// Analyze computes statistics for a collection.
func (s *StatsStore) Analyze(collection string, sampleSize int) (CollectionStats, error) {
	panic("TODO(M4): ANALYZE with bounded-memory sampling")
}
