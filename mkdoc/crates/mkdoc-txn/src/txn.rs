//! Transaction manager and transaction state machine.
//!
//! States: Active -> { Committed | Aborted }; savepoints inside Active.
//! TODO(M1): single-document/autocommit transactions + explicit multi-statement
//! transactions (per session); conflict detection; commit path:
//!   1. validate read set / locks
//!   2. assign commit_ts via commit sequencer
//!   3. append WAL commit marker (with write set) -> group commit durability
//!   4. apply versions to storage + indexes
//!   5. notify change stream/oplog
//!   6. release locks, wake waiters
//! TODO(M7): 2PC coordination when writes span shards.

use crate::mvcc::Snapshot;
use mkdoc_core::{Result, TxnId};

use crate::concerns::{ReadConcern, WriteConcern};
use crate::isolation::IsolationLevel;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnState {
    Active,
    Committed,
    Aborted,
}

#[derive(Debug)]
pub struct Transaction {
    pub id: TxnId,
    pub snapshot: Snapshot,
    pub state: TxnState,
    pub isolation: IsolationLevel,
    pub read_concern: ReadConcern,
    pub write_concern: WriteConcern,
    pub undo: crate::undo::UndoLog,
    // TODO: read set, write buffer, savepoint marks, deadline
}

pub struct TxnManager;

impl TxnManager {
    /// TODO(M1): begin a transaction, register snapshot with registry.
    pub fn begin(&self, _isolation: IsolationLevel, _rc: ReadConcern) -> Result<Transaction> {
        todo!("M1: TxnManager::begin")
    }

    /// TODO(M1/M7): commit (single-node fast path or 2PC coordinator).
    pub fn commit(&self, _txn: &mut Transaction, _wc: WriteConcern) -> Result<()> {
        todo!("M1: TxnManager::commit")
    }

    /// TODO(M1): abort and roll back via undo.
    pub fn abort(&self, _txn: &mut Transaction) -> Result<()> {
        todo!("M1: TxnManager::abort")
    }
}
