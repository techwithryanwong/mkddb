//! Rate limiting, IP allowlists, query cost limits, per-tenant resource governance.
//!
//! TODO(M12):
//! - token-bucket rate limits per connection/IP/user/tenant (ops/s, bytes in/out)
//! - query cost model: estimated work (docs scanned, index probes, memory) +
//!   admission control; reject/queue with `Overloaded`/`MaxTimeMS`;
//!   per-tenant budgets (concurrent queries, memory bytes, I/O bandwidth)
//! - IP allowlist per listener/user; connection caps
//! - noisy-neighbor isolation: weighted fair queuing across tenants
//! - metrics: rejected ops, queue latency, per-tenant usage

#[derive(Debug, Clone)]
pub struct RateLimit {
    pub ops_per_sec: u32,
    pub burst: u32,
}

#[derive(Debug, Clone, Default)]
pub struct TenantBudget {
    pub max_concurrent_queries: u32,
    pub max_memory_bytes: u64,
    pub max_scan_docs: u64,
}

pub struct Governor;

impl Governor {
    /// TODO(M12): admit/reject a query against budgets.
    pub fn admit(&self, _tenant: &str, _cost: u64) -> mkdoc_core::Result<()> {
        todo!("M12: admission control")
    }
}
