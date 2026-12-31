package timeseries

// RetentionPolicy is a retention configuration.
//
// TODO(M10):
//   - retention: expireAfterSeconds or per-granularity expiry; drop whole bucket
//     docs whose max_time < now - retention (cheap metadata delete, no per-point
//     delete); background job with jitter
//   - downsampling: materialized rollup collections (avg/sum/min/max/percentile
//     over 1m/1h/1d windows) built incrementally as buckets seal; the query
//     rewriter can pick a rollup matching the requested range + granularity
//   - late data handling for rollups (recompute the affected window)
type RetentionPolicy struct {
	ExpireAfterSecs   uint64
	BucketGranularity string
}

// RetentionJob drops expired buckets.
type RetentionJob struct {
	Policy RetentionPolicy
}

// Run drops expired buckets at nowMS, returning the number of buckets dropped.
func (j *RetentionJob) Run(nowMS int64) (uint64, error) { panic("TODO(M10): retention drop") }
