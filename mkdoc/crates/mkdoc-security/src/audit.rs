//! Tamper-evident audit log: append-only, hash-chained entries.
//!
//! Entry: `{ seq, ts, principal, source_ip, action, resource, outcome, details,
//! prev_hash, hash }` where `hash = SHA-256(prev_hash || canonical(entry))`.
//!
//! TODO(M12):
//! - record auth success/failure, DDL/DCL, DML metadata (not full docs by
//!   default; configurable field allowlist), admin/backup operations, config changes
//! - storage: dedicated collection or external sink (file/syslog/Kafka adapter)
//! - verification command `auditVerify` recomputes chain; anchor checkpoint hash
//!   externally (head hash written to file/object storage) to detect truncation
//! - retention/archival; audit queries (`auditSearch`)

use mkdoc_core::Result;

#[derive(Debug, Clone)]
pub struct AuditEntry {
    pub seq: u64,
    pub ts_ms: i64,
    pub principal: String,
    pub action: String,
    pub resource: String,
    pub outcome: String,
    pub prev_hash: [u8; 32],
    pub hash: [u8; 32],
}

pub struct AuditLog;

impl AuditLog {
    /// TODO(M12): append entry with hash chain; fsync policy per config.
    pub fn append(&mut self, _entry: &mut AuditEntry) -> Result<()> {
        todo!("M12: audit append")
    }

    /// TODO(M12): verify the chain from seq 0 (or anchored checkpoint).
    pub fn verify(&self) -> Result<bool> {
        todo!("M12: audit verification")
    }
}
