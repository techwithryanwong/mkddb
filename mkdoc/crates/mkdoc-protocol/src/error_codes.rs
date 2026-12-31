//! Mapping internal `mkdoc_core::Error` to Mongo error codes / labels (and later
//! SQLSTATE for the SQL frontend).
//!
//! TODO(M5): table of common codes:
//!   11000 DuplicateKey, 121 DocumentValidationFailure, 13 Unauthorized,
//!   26 NamespaceNotFound, 48 NamespaceExists, 112 WriteConflict,
//!   50 MaxTimeMSExpired, 6 HostUnreachable, 89 NetworkTimeout, 91 ShutdownInProgress,
//!   2 BadValue, 9 FailedToParse, 14 TypeMismatch, 22 IllegalOperation,
//!   251 NoSuchTransaction, 117/118 transaction errors, 211 KeyNotFound,
//!   259 NoSuchSession, 244 TransactionTooOld, 20 IllegalOperation (already)
//! plus labels: TransientTransactionError, UnknownTransactionCommitResult,
//! RetryableWriteError.

use mkdoc_core::Error;

/// Returns (code, code_name, labels) for an internal error.
pub fn map_error(_err: &Error) -> (i32, &'static str, Vec<&'static str>) {
    todo!("M5: Mongo error mapping")
}
