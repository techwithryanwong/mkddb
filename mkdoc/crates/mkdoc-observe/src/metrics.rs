//! Metrics registry: counters, gauges, histograms with labels; Prometheus text
//! exposition + OTel exporter; per-collection and subsystem metrics.
//!
//! TODO(M12): implement registry (dashmap or sharded) with low-contention
//! counters; exporters; default dashboard definitions. Metric naming convention:
//! `mkdoc_<subsystem>_<name>_<unit>` (e.g. `mkdoc_query_latency_seconds`).

use std::collections::BTreeMap;

#[derive(Debug, Default)]
pub struct MetricsRegistry {
    /// metric name -> samples (label set key -> value)
    pub counters: BTreeMap<String, BTreeMap<String, u64>>,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// TODO(M12): render Prometheus exposition format.
    pub fn render_prometheus(&self) -> String {
        todo!("M12: Prometheus text exposition")
    }
}
