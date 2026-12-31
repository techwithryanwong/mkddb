//! Query regression detection: watch query shapes over time; alert when plan
//! shape changes unexpectedly (plan hash change after stats/DDL) or latency
//! regresses (p50/p99 vs baseline window).
//!
//! TODO(M12): store per-shape baselines (plan hash, percentiles) keyed by
//! namespace + shape; detect abrupt shifts; events to audit log/metrics/alerts
//! (webhook); integration with admin UI dashboards.

#[derive(Debug, Clone)]
pub struct QueryBaseline {
    pub shape_hash: u64,
    pub plan_hash: u64,
    pub p50_ms: f64,
    pub p99_ms: f64,
}
