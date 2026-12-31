//! Raft consensus core (hand-rolled; revisit `openraft` if timeline slips).
//!
//! TODO(M8):
//! - persistent state: currentTerm, votedFor, log[] (in WAL)
//! - volatile: commitIndex, lastApplied, leader state (nextIndex[], matchIndex[])
//! - RPCs: RequestVote (with PreVote), AppendEntries (batch + compact), InstallSnapshot
//! - election timer randomized (150–300ms), heartbeat (50ms), leader lease for
//!   linearizable reads + ReadIndex
//! - commit rule: replicate to majority on current term; apply in order to state machine
//! - snapshotting: trigger on log size; InstallSnapshot streaming chunks
//! - membership changes: joint consensus (safe) — add/remove voter/lerner
//! - leader transfer/stepdown, disruption handling
//! - tests: deterministic simulation (madsim-like) with network partitions, clock
//!   skew, crash/rejoin, message reorder/duplicate; linearizability checker

use mkdoc_core::{Result, TxnId};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Term(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId(pub u64);

#[derive(Debug, Clone)]
pub struct RaftConfig {
    pub node_id: NodeId,
    pub election_timeout_min: Duration,
    pub election_timeout_max: Duration,
    pub heartbeat_interval: Duration,
    pub max_append_entries: usize,
}

impl Default for RaftConfig {
    fn default() -> Self {
        RaftConfig {
            node_id: NodeId(1),
            election_timeout_min: Duration::from_millis(150),
            election_timeout_max: Duration::from_millis(300),
            heartbeat_interval: Duration::from_millis(50),
            max_append_entries: 512,
        }
    }
}

pub struct RaftNode {
    pub config: RaftConfig,
    pub term: Term,
    pub role: Role,
}

impl RaftNode {
    /// TODO(M8): propose a command; returns once committed+applied (or error).
    pub fn propose(&mut self, _command: Vec<u8>) -> Result<u64> {
        todo!("M8: Raft propose")
    }

    /// TODO(M8): linearizable read barrier (leader): confirm leadership, then read.
    pub fn read_index(&self) -> Result<u64> {
        todo!("M8: Raft ReadIndex")
    }

    /// TODO(M8): handle an inbound RPC and return the reply.
    pub fn handle_rpc(&mut self, _rpc: Vec<u8>) -> Result<Vec<u8>> {
        todo!("M8: Raft RPC handler")
    }
}

/// Placeholder for log entry id (index + term).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct LogIndex(pub u64);

/// TODO(M8): state machine interface implemented by the storage+doc layer.
pub trait ApplyStateMachine {
    fn apply(&mut self, index: LogIndex, term: Term, command: &[u8]) -> Result<()>;
    fn snapshot(&self) -> Result<Vec<u8>>;
    fn restore_snapshot(&mut self, snapshot: &[u8]) -> Result<()>;
    // unused placeholder to keep imports
    fn noop(&self, _t: TxnId) {}
}
