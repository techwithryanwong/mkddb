//! Undo log for transaction rollback and savepoints.
//!
//! TODO(M1): each undo entry reverts one write (slot -> pre-image). Savepoints are
//! positions in the undo log. Memory budget per transaction: spill to a temp file
//! when exceeding (configurable budget). Rollback walks entries in reverse.

use mkdoc_core::{Result, TxnId};

#[derive(Debug, Clone)]
pub struct UndoEntry {
    pub slot: u64,
    pub pre_image: Option<Vec<u8>>,
}

#[derive(Debug, Default)]
pub struct UndoLog {
    pub entries: Vec<UndoEntry>,
    pub savepoints: Vec<usize>,
}

impl UndoLog {
    pub fn record(&mut self, entry: UndoEntry) {
        self.entries.push(entry);
    }

    pub fn savepoint(&mut self) -> usize {
        self.savepoints.push(self.entries.len());
        self.entries.len()
    }

    /// TODO(M1): roll back entries down to savepoint, invoking a revert callback
    /// that restores storage/indexes; enforce memory budget; report errors.
    pub fn rollback_to(
        &mut self,
        _mark: usize,
        _revert: &mut dyn FnMut(&UndoEntry) -> Result<()>,
    ) -> Result<()> {
        todo!("M1: undo rollback")
    }
}
