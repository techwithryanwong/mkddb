package timeseries

// TimeSeriesConfig configures a time-series collection.
type TimeSeriesConfig struct {
	TimeField      string
	MetaField      string
	Granularity    string // "seconds" | "minutes" | "hours"
	BucketSpanSecs uint64 // 0 = auto from granularity/density
}

// DefaultTimeSeriesConfig returns defaults.
func DefaultTimeSeriesConfig() TimeSeriesConfig {
	return TimeSeriesConfig{TimeField: "ts", Granularity: "seconds"}
}

// BucketStore appends points to buckets and scans bucket ranges.
//
// Schema of a time-series collection: time (timestamp), optional meta (grouping
// key), measurements (numeric fields). Documents are grouped into buckets by
// meta + time window; each bucket is stored columnar:
//
//	bucket: { _id: ObjectID, meta, min_time, max_time, count,
//	          data: { time: encoded column, <field>: encoded column, ... } }
//
// TODO(M10):
//   - bucket span selection by granularity + adaptive span from observed density;
//     bucket size cap (e.g. 1000 points / 50KB) -> split
//   - insert path: find the active bucket for (meta, time), append columns;
//     compaction when a bucket closes (sealed, immutable -> compression)
//   - query path: prune buckets by time range + meta (zone maps), decode columns
//     vectorized; point lookup by (meta, time) via a B-tree on (meta, min_time)
//   - late out-of-order writes: upsert into the right bucket (maybe reopen sealed)
//   - compression: timestamp delta-of-delta (FIRST/DOD), floats Gorilla XOR
//   - indexes on meta fields and the time field
type BucketStore struct{}

// Append appends points (timeMs, encoded point) into buckets.
func (b *BucketStore) Append(points []Point) error { panic("TODO(M10): time-series bucket append") }

// Point is one timestamped encoded measurement.
type Point struct {
	TimeMS  int64
	Encoded []byte
}

// ScanRange scans buckets overlapping [fromMS, toMS] with vectorized decode.
func (b *BucketStore) ScanRange(fromMS, toMS int64) ([][]byte, error) {
	panic("TODO(M10): bucket range scan")
}
