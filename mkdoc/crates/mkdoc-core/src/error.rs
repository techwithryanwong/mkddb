//! Unified error type and result alias for the whole engine.
//!
//! TODO(M5): map variants to Mongo wire error codes/labels and SQLSTATE.
//! TODO: add structured details (collection, key, conflict timestamp) for clients.

use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// Filesystem / I/O failure. Keep the OS error text; add errno accessor later.
    Io(String),
    /// On-disk invariant violation (bad magic, CRC mismatch, corrupt manifest).
    Corrupt(String),
    /// Entity missing (collection, document, index, database).
    NotFound(String),
    /// Unique index / `_id` violation.
    DuplicateKey(String),
    /// Document failed schema validation or type rules.
    Validation(String),
    /// Write conflict / OCC retry exhaustion / transaction conflict.
    Conflict(String),
    /// Deadlock victim (safe to retry).
    Deadlock,
    /// Lock wait timed out.
    LockTimeout,
    /// Operation exceeded deadline / maxTimeMS.
    Timeout,
    /// Disk or quota exhausted.
    StorageFull,
    /// Admission control / queue full: reject fast, client retries with backoff.
    Overloaded(String),
    /// Feature exists in the plan but is not implemented yet.
    Unsupported(String),
    /// Bug or unrecoverable state.
    Internal(String),
}

pub type Result<T> = std::result::Result<T, Error>;

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(s) => write!(f, "io error: {s}"),
            Error::Corrupt(s) => write!(f, "corruption: {s}"),
            Error::NotFound(s) => write!(f, "not found: {s}"),
            Error::DuplicateKey(s) => write!(f, "duplicate key: {s}"),
            Error::Validation(s) => write!(f, "validation failed: {s}"),
            Error::Conflict(s) => write!(f, "conflict: {s}"),
            Error::Deadlock => write!(f, "deadlock detected"),
            Error::LockTimeout => write!(f, "lock wait timeout"),
            Error::Timeout => write!(f, "timeout"),
            Error::StorageFull => write!(f, "storage full"),
            Error::Overloaded(s) => write!(f, "overloaded: {s}"),
            Error::Unsupported(s) => write!(f, "unsupported: {s}"),
            Error::Internal(s) => write!(f, "internal error: {s}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e.to_string())
    }
}
