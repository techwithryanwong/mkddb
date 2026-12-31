//! Two-phase commit for cross-shard transactions.
//!
//! Coordinator flow:
//!   1. write `TxPrepare` to coordinator log (WAL) with participant list
//!   2. send Prepare to each participant; collect votes
//!   3. all yes -> write `TxCommit` (decision durable!) then send Commit to all
//!      any no/timeout -> write `TxAbort` then send Abort to all
//!   4. on coordinator crash: recovery reads the decision and redoes it
//! Participants keep prepared locks/data until they receive the decision; a
//! recovery protocol asks the coordinator (or looks up the decision by txn id).
//!
//! TODO(M7): implement; idempotent RPCs keyed by txn id; tests crash at every step.

use mkdoc_core::{Result, TxnId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Vote {
    Yes,
    No,
}

pub trait Participant: Send + Sync {
    fn prepare(&self, txn: TxnId) -> Result<Vote>;
    fn commit(&self, txn: TxnId) -> Result<()>;
    fn abort(&self, txn: TxnId) -> Result<()>;
}

pub struct Coordinator;

impl Coordinator {
    /// TODO(M7): run the 2PC protocol over `participants`.
    pub fn commit(_txn: TxnId, _participants: &[Box<dyn Participant>]) -> Result<()> {
        todo!("M7: 2PC coordinator")
    }
}
