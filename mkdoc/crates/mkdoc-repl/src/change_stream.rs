//! Change streams: tailable cursors over the oplog with optional pipeline.
//!
//! Stages supported: `$changeStream` (options: fullDocument, fullDocumentBeforeChange,
//! resumeAfter, startAfter, startAtOperationTime, showExpandedEvents),
//! plus regular aggregation stages applied to change events.
//!
//! TODO(M8):
//! - event shape: `{ _id: resumeToken, operationType: "insert"|"update"|"delete"|
//!   "replace"|"invalidate", clusterTime, ns: {db, coll}, documentKey, fullDocument,
//!   fullDocumentBeforeChange, updateDescription: {updatedFields, removedFields,
//!   truncatedArrays}, lsid, txnNumber }`
//! - `awaitData` blocking with timeout: wait for new oplog entries (condvar/queue)
//! - resume semantics: resumeAfter (exclusive), startAfter (inclusive for invalidate),
//!   startAtOperationTime; resume on primary change using resume token
//! - backpressure: per-cursor bounded queue; slow consumer doesn't block oplog

use mkdoc_core::Result;

#[derive(Debug, Clone, Default)]
pub struct ChangeStreamOptions {
    pub resume_after: Option<Vec<u8>>,
    pub start_after: Option<Vec<u8>>,
    pub start_at_operation_time: Option<u64>,
    pub full_document: Option<String>,
    pub full_document_before_change: Option<String>,
    pub max_await_time_ms: u64,
}

pub struct ChangeStream;

impl ChangeStream {
    /// TODO(M8): open a stream at a resume point against a snapshot/oplog.
    pub fn open(_opts: &ChangeStreamOptions) -> Result<Self> {
        todo!("M8: open change stream")
    }

    /// TODO(M8): next event (blocking up to max_await_time_ms).
    pub fn next_event(&mut self) -> Result<Option<Vec<u8>>> {
        todo!("M8: poll/long-poll oplog")
    }
}
