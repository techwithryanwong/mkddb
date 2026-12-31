//! Transaction isolation levels.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IsolationLevel {
    /// Snapshot isolation (default): consistent snapshot, write-write conflicts abort.
    #[default]
    Snapshot,
    /// Serializable (SSI): read-set/predicate validation to prevent write skew.
    /// TODO(M7): design (predicate locks or read-set validation); off by default.
    Serializable,
    /// Read committed (optional for compatibility; implement via per-statement
    /// snapshot refresh). Not a priority.
    ReadCommitted,
}
