//! Replica set coordination (Mongo-compatible surface).
//!
//! TODO(M8):
//! - config: `_id` set name, members [{_id, host, priority, votes, arbiterOnly,
//!   hidden, delayed, tags}], term, version, protocolVersion
//! - commands: `replSetInitiate`, `replSetReconfig`, `replSetGetStatus`,
//!   `replSetStepDown`, `replSetSyncFrom`, `hello` topology fields
//! - roles: primary (accepts writes), secondary (replicates), arbiter (votes only);
//!   hidden/delayed members; priority-driven elections (most up-to-date + priority)
//! - write concern acks from majority replication state; read preference routing
//!   (primary, primaryPreferred, secondary, secondaryPreferred, nearest +
//!   maxStalenessSeconds / hedging later)
//! - catch-up/initial sync: clone snapshot + apply oplog; hot standby; chaining
//! - failover: election timeout, stepdown, new primary `isMaster` change event
//! - fencing: old primary stepping down on higher term; clients redirected via
//!   `NotPrimary` / `PrimarySteppedDown` errors (10107/11602)

use mkdoc_core::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberRole {
    Primary,
    Secondary,
    Arbiter,
}

#[derive(Debug, Clone)]
pub struct ReplicaSetConfig {
    pub name: String,
    pub members: Vec<String>,
}

pub struct ReplicaSet;

impl ReplicaSet {
    /// TODO(M8): initiate a set from config.
    pub fn initiate(_config: &ReplicaSetConfig) -> Result<()> {
        todo!("M8: replSetInitiate")
    }
}
