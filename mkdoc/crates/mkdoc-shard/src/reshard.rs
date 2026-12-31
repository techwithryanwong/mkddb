//! Online resharding: change a collection's shard key without downtime.
//!
//! Protocol (Mongo 5.0+-like but cleaner):
//! 1. `reshardCollection` writes new shard key + target shards into config
//!    (collection gets a resharding epoch + dual-write mode).
//! 2. All writers dual-write to old and new shard spaces (or capture change feed
//!    at a fixed cluster time T).
//! 3. Backfill: scan snapshot at T into new shards; then apply changes since T.
//! 4. Catch-up + cutover: quiesce briefly (or use epoch barrier), flip metadata to
//!    new shard key, drop old shard data, resume reads/writes on new routing.
//! 5. Rollback: if failure before cutover, discard new space and resume old routing.
//!
//! TODO(M9): implement state machine in config + executor; resumable after crashes;
//! tests: reshard while random reads/writes are in flight, verify final state equals
//! single-shard reference.

use mkdoc_core::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReshardState {
    Idle,
    DualWrite,
    Backfill,
    CatchUp,
    Cutover,
    Failed,
}

pub struct ReshardJob {
    pub collection: String,
    pub state: ReshardState,
}

impl ReshardJob {
    /// TODO(M9): advance resharding state machine.
    pub fn step(&mut self) -> Result<ReshardState> {
        todo!("M9: reshard step")
    }
}
