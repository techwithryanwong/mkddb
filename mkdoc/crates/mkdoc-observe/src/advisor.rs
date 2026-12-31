//! Index advisor + auto-indexing (opt-in).
//!
//! Inputs: query log shapes (filter predicates + sort + projections), stats,
//! existing indexes, per-query cost. Output: recommendations:
//! - create index (with spec, estimated benefit from selectivity/cardinality)
//! - drop unused / duplicate index (usage counters = 0 over window)
//! - convert to covering index; use different index order
//! - auto-approve mode: create index in background (online build) after threshold
//!   of slow queries; always version/audit recommendations; user can reject/apply
//!
//! TODO(M12): implement shape normalization + candidate generation (single-field,
//! compound equality+sort prefixes, multikey detection) + benefit simulation via
//! stats; recommend endpoint in admin API; CLI `mkdoc explain --advise`-like UX.

use mkdoc_core::Result;

#[derive(Debug, Clone)]
pub struct Recommendation {
    pub collection: String,
    pub action: String,
    pub estimated_improvement_pct: f32,
    pub rationale: String,
}

pub struct Advisor;

impl Advisor {
    /// TODO(M12): analyze recent query log + stats, produce recommendations.
    pub fn analyze(&self) -> Result<Vec<Recommendation>> {
        todo!("M12: index advisor")
    }
}
