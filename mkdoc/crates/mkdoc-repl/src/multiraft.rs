//! Multi-Raft: one Raft group per shard (shard id = group id).
//!
//! TODO(M8):
//! - group registry: shard id -> RaftNode + apply state machine (collection shard)
//! - metadata group (config): shards, collections, chunks, zones (used by M9 sharding)
//! - message routing: RPC carries group id; unknown group -> error/reject
//! - group creation/removal (shard split -> new groups via Raft config change)
//! - per-group leader leases and read-index reads; follower reads with bounded
//!   staleness (read from local applied index + max staleness config)
//! - snapshot transfer per group (chunked, throttled)

use mkdoc_core::{Result, ShardId};

pub struct MultiRaft;

impl MultiRaft {
    /// TODO(M8): route an RPC addressed to a shard group.
    pub fn handle_group_rpc(&mut self, _shard: ShardId, _rpc: Vec<u8>) -> Result<Vec<u8>> {
        todo!("M8: multi-raft group RPC dispatch")
    }
}
