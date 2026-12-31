//! # mkdoc-timeseries
//!
//! First-class time-series support (no separate database, no hacks):
//! - `buckets`: time-bucketed collections (`{timeField, metaField, granularity}`);
//!   auto bucket span from timestamp range; columnar bucket layout with
//!   delta-of-delta timestamps + compressed measurements; per-bucket min/max time
//! - `retention`: TTL/retention policies that drop whole expired buckets; optional
//!   downsampling rollups (e.g. 1s -> 1m -> 1h)
//! - `continuous`: continuous aggregates (incremental materialized views) with
//!   refresh scheduler and incremental delta application; query rewrite to use them
//! - `compression`: Gorilla/Chimp-style encodings for float/timestamp columns
//!
//! TODO(M10): implement; any regular collection can opt in via time-series options.
//! Done-marker: ingest >= 500k points/s/core batched; range aggregate vectorized.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod buckets;
pub mod compression;
pub mod continuous;
pub mod retention;

pub use buckets::TimeSeriesConfig;
