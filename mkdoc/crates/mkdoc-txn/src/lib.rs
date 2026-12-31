//! # mkdoc-txn
//!
//! Transactions and concurrency control:
//! - MVCC: version chains, snapshot timestamps, visibility, GC.
//! - Undo log for rollback/savepoints (memory-budgeted).
//! - Lock manager: row/slot locks, wait-for graph deadlock detection, timeouts.
//! - OCC: optimistic version validation with retry policy.
//! - Transaction manager: begin/commit/abort, per-session state, read/write concerns.
//! - Two-phase commit for cross-shard transactions (coordinator log).
//! - Isolation levels (snapshot isolation default, optional serializable SSI).
//!
//! Default policy: MVCC snapshot reads are lock-free; writes hold row locks only on
//! write-write conflict; OCC `_ver` check is the fast path for single-doc updates.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod concerns;
pub mod isolation;
pub mod lockmgr;
pub mod mvcc;
pub mod occ;
pub mod two_phase;
pub mod txn;
pub mod undo;

pub use concerns::{ReadConcern, WriteConcern};
pub use isolation::IsolationLevel;
pub use mvcc::{CommitTs, Snapshot};
pub use txn::{Transaction, TxnState};
