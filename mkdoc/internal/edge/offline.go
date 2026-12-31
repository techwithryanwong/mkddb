package edge

// Offline mutation queue and reconnect logic for edge clients.
//
// TODO(M11):
//   - append-only local queue of pending mutations ({client_id, op_id, op, doc,
//     base_version, retries, created_at}) persisted in a system collection
//   - idempotency: server dedups by (client_id, op_id)
//   - sync loop: push batches in order; on conflict resolve locally (rebase) or
//     surface to an app callback for custom resolution
//   - exponential backoff with jitter; network detection via sync errors; bounded
//     queue size with app notification / compacting strategy (keep latest update
//     per doc when safe)
//   - causal ordering: a client's subsequent reads see its pending writes (local
//     overlay over synced state)

// PendingOp is one queued offline mutation.
type PendingOp struct {
	ClientID uint64
	OpID     uint64
	Payload  []byte
	Retries  uint32
}

// OfflineQueue is the client-side pending mutation queue.
type OfflineQueue struct {
	Ops []PendingOp
}

// Enqueue appends and persists an op.
func (q *OfflineQueue) Enqueue(op PendingOp) error { panic("TODO(M11): offline queue enqueue") }
