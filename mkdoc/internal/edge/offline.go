package edge

// Offline mutation queue and reconnect logic for edge clients.
// Best practices implemented here (see docs/OFFLINE_SYNC.md §8):
//
// TODO(M11):
//   - durable append-only local outbox of pending mutations persisted atomically
//     with the local apply before acking the app; client only trims an op after a
//     durable server ack (at-least-once + idempotency = exactly-once effect)
//   - sync loop per scope (see loop.go): pull -> rebase pending local ops on top
//     of pulled changes -> push batch -> apply per-op results -> advance
//     checkpoint -> live stream; a conflict returns serverDoc and the op is
//     rebased (upsert pattern) or surfaced to the app callback
//   - chained local edits: every op after the first pending op on the same doc
//     carries PrevOpID (the previous pending op's OpID) and keeps the original
//     baseVersion; the server chains it on the previous op's result; if the
//     previous op failed, this op gets a dependency_failed conflict and the whole
//     chain is rebased together
//   - offline multi-doc transactions: ops in one txn group (TxnGroupID, Atomic)
//     are pushed together and applied all-or-nothing; failures roll the whole
//     group back and the client rebases the group
//   - per-document FIFO ordering; independent docs batched together; safe
//     coalescing of consecutive $set on the same field only
//   - exponential backoff with jitter (1s -> 5min cap, ±20%); pause on permanent
//     4xx errors (device_revoked/forbidden/schema_outdated -> stop & notify);
//     honor Retry-After; pause/resume on connectivity events
//   - bounded queue + bounded local cache (never evict pending ops); quota
//     handling; storage compaction of synced data
//   - read-your-writes: a client's reads see its pending writes via the local
//     store; pending docs are annotated in sync metadata (not user data)
//   - multi-tab/instance single-writer lock (Web Locks API / file lock)
//   - local cache encryption at rest (OS keystore key) and remote wipe on
//     device_revoked

// OutboxState is the lifecycle of a pending op in the client outbox.
type OutboxState string

const (
	OutboxPending  OutboxState = "pending"
	OutboxInflight OutboxState = "inflight"
	OutboxDone     OutboxState = "done"
	OutboxConflict OutboxState = "conflict"
	OutboxFailed   OutboxState = "failed"
)

// PendingOp is one queued offline mutation (durable outbox entry).
type PendingOp struct {
	ClientID      string // stable per-install UUID
	OpID          string // UUID idempotency key: (ClientID, OpID)
	ScopeID       string
	Namespace     string
	ID            string // user-facing _id
	Op            ChangeOp
	BaseVersion   string // server version before the first pending op on this doc
	PrevOpID      string // previous pending op on the same doc (chain), if any
	HLC           uint64 // hybrid logical clock (advisory; server clamps skew)
	Payload       []byte // full doc for insert/replace
	UpdatedFields []byte // delta for update
	RemovedFields []string
	TxnGroupID    string // set for an offline atomic multi-doc txn group
	Retries       uint32
	State         OutboxState
	CreatedAtMS   int64
}

// OfflineQueue is the client-side durable pending-op queue/outbox.
// TODO(M11): persist atomically with the local apply (same local transaction/
// WAL batch); enforce a single-writer lock across tabs/instances.
type OfflineQueue struct {
	Ops []PendingOp
	// TODO(M11): byte cap, metrics (depth, oldest age), conflict list.
}

// Enqueue appends and persists an op. TODO(M11): implement.
func (q *OfflineQueue) Enqueue(op PendingOp) error { panic("TODO(M11): offline queue enqueue") }

// MarkInflight moves an op to inflight before a push attempt. TODO(M11).
func (q *OfflineQueue) MarkInflight(opID string) error { panic("TODO(M11): outbox mark inflight") }

// TrimAcked removes ops whose server ack has been durably applied (and whose
// txn group, if any, is applied). TODO(M11): implement.
func (q *OfflineQueue) TrimAcked(ackedOpIDs []string) error {
	panic("TODO(M11): outbox trim acked")
}

// Coalesce safely merges consecutive $set operations on the same field of the
// same document (never counters/array ops/dependency chains). TODO(M11).
func (q *OfflineQueue) Coalesce() error { panic("TODO(M11): outbox coalesce") }
