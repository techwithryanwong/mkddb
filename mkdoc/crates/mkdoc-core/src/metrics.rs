//! Minimal metrics abstraction so every layer can record counters/histograms
//! without pulling in a metrics library at the core.
//!
//! TODO(M12): Prometheus/OTel adapters in `mkdoc-observe`.

pub trait Metrics: Send + Sync {
    fn counter_add(&self, name: &str, labels: &[(&str, &str)], value: u64);
    fn gauge_set(&self, name: &str, labels: &[(&str, &str)], value: i64);
    fn histogram_record(&self, name: &str, labels: &[(&str, &str)], value: f64);
}

/// No-op implementation used in tests and embedded mode by default.
pub struct NoopMetrics;

impl Metrics for NoopMetrics {
    fn counter_add(&self, _n: &str, _l: &[(&str, &str)], _v: u64) {}
    fn gauge_set(&self, _n: &str, _l: &[(&str, &str)], _v: i64) {}
    fn histogram_record(&self, _n: &str, _l: &[(&str, &str)], _v: f64) {}
}
