//! Zone sharding: tag shards with zones (e.g. "us-east", "eu-west"), pin key
//! ranges to zones so documents are stored near their users/data-residency zone.
//!
//! TODO(M9):
//! - zones: `{ _id, shard_tags: [...], key_ranges: [{min, max}] }` in config
//! - validation: zone ranges must not overlap for the same collection/namespace,
//!   must be covered by shards that have the matching tag
//! - balancer respects zones (only migrate chunk within the allowed zone set)
//! - data residency guarantees: reject writes whose shard key maps outside
//!   allowed zone when policy is strict (compliance feature)

use mkdoc_core::Result;

#[derive(Debug, Clone)]
pub struct Zone {
    pub name: String,
    pub shard_tags: Vec<String>,
}

pub fn assign_zone(_range_min: Vec<u8>, _range_max: Vec<u8>, _zone: &str) -> Result<()> {
    todo!("M9: zone range assignment")
}
