package security

// Tamper-evident audit log: append-only, hash-chained entries.
//
// Entry: {seq, ts, principal, source_ip, action, resource, outcome, details,
// prev_hash, hash} where hash = SHA-256(prev_hash || canonical(entry)).
//
// TODO(M12):
//   - record auth success/failure, DDL/DCL, DML metadata (not full docs by
//     default; configurable field allowlist), admin/backup operations, config changes
//   - storage: dedicated collection or external sink (file/syslog/Kafka adapter)
//   - verification command auditVerify recomputes the chain; anchor checkpoint
//     hash externally (head hash written to file/object storage) to detect truncation
//   - retention/archival; audit queries (auditSearch)

// AuditEntry is one hash-chained entry.
type AuditEntry struct {
	Seq       uint64
	TSMs      int64
	Principal string
	Action    string
	Resource  string
	Outcome   string
	PrevHash  [32]byte
	Hash      [32]byte
}

// AuditLog appends and verifies audit entries.
type AuditLog struct{}

// Append appends an entry with a hash chain; fsync policy per config.
func (a *AuditLog) Append(entry *AuditEntry) error { panic("TODO(M12): audit append") }

// Verify verifies the chain from seq 0 (or an anchored checkpoint).
func (a *AuditLog) Verify() (bool, error) { panic("TODO(M12): audit verification") }
