// Package timeseries implements first-class time-series support:
//
//   - buckets.go: time-bucketed collections ({timeField, metaField, granularity});
//     auto bucket span from timestamp range; columnar bucket layout with
//     delta-of-delta timestamps + compressed measurements
//   - retention.go: TTL/retention policies that drop whole expired buckets;
//     optional downsampling rollups (1s -> 1m -> 1h)
//   - continuous.go: continuous aggregates (incremental materialized views) with
//     a refresh scheduler and query rewrite to use them
//   - compression.go: Gorilla/Chimp-style encodings for float/timestamp columns
//
// Any regular collection can opt in via time-series options. TODO(M10): implement;
// done-marker: ingest >= 500k points/s/core batched; range aggregate vectorized.
package timeseries
