//! Time-series bucket management and columnar bucket storage.
//!
//! Schema of a time-series collection: `time` (timestamp), optional `meta` (grouping
//! key), measurements (numeric fields). Documents are grouped into buckets by
//! `meta` + time window; each bucket is stored columnar:
//!   bucket: { _id: ObjectId, meta, min_time, max_time, count,
//!             data: { time: encoded column, <field>: encoded column, ... } }
//!
//! TODO(M10):
//! - bucket span selection by granularity (seconds/minutes/hours) + adaptive span
//!   based on observed density; bucket size cap (e.g. 1000 points / 50KB) → split
//! - insert path: find active bucket for (meta, time), append columns; compaction
//!   when a bucket closes (sealed, immutable -> compression)
//! - query path: prune buckets by time range + meta (zone maps), decode columns
//!   vectorized; point lookup by (meta, time) via a B-tree on (meta, min_time)
//! - late out-of-order writes: upsert into the right bucket (maybe reopen sealed)
//! - compression: timestamp delta-of-delta (FIRST/DOD), floats Gorilla XOR
//! - indexes on meta fields and time field

use mkdoc_core::Result;

#[derive(Debug, Clone)]
pub struct TimeSeriesConfig {
    pub time_field: String,
    pub meta_field: Option<String>,
    /// "seconds" | "minutes" | "hours"
    pub granularity: String,
    /// Optional fixed bucket span in seconds (override auto).
    pub bucket_span_secs: Option<u64>,
}

impl Default for TimeSeriesConfig {
    fn default() -> Self {
        TimeSeriesConfig {
            time_field: "ts".to_string(),
            meta_field: None,
            granularity: "seconds".to_string(),
            bucket_span_secs: None,
        }
    }
}

pub struct BucketStore;

impl BucketStore {
    /// TODO(M10): append points into buckets (batch).
    pub fn append(&mut self, _points: &[(i64, Vec<u8>)]) -> Result<()> {
        todo!("M10: time-series bucket append")
    }

    /// TODO(M10): range scan over buckets, vectorized decode.
    pub fn scan_range(&self, _from_ms: i64, _to_ms: i64) -> Result<Vec<Vec<u8>>> {
        todo!("M10: bucket range scan")
    }
}
