package edge

// Sync protocol between edge clients and the server.
//
// Design:
//   - scopes: collection + optional filter/query defining what a client syncs
//   - client -> server: push batch (mutations with client ids, versions,
//     idempotency keys) since last_checkpoint; server applies with conflict
//     resolution and returns accepted/rejected/resolved mutations + new checkpoint
//   - server -> client: pull from the server change log since checkpoint (oplog
//     entries compressed, paginated); client applies with the same resolver
//   - checkpoints: opaque tokens (server HLC + offset); resume safe/idempotent
//   - auth: per-scope token with read/write permissions; tenant isolation
//   - batching and backpressure; max batch bytes; conflict stats/metrics
//   - unique-index conflicts: the server is authoritative for unique constraints;
//     an offline mutation that violates one is rejected/resolved with an explicit
//     conflict error (never silently merged) and the client rebases/queues it
//
// TODO(M11): implement message encoding (CBOR/BSON/JSON — choose in M11), the
// server handler in internal/server, and the client in SDKs; test: two offline
// clients converge.
type SyncScope struct {
	Collections []string
	Filter      string // optional filter predicate
}

// SyncBatch is one push or pull payload.
type SyncBatch struct {
	Checkpoint []byte
	Mutations  [][]byte
}

// SyncSession tracks one client's sync state.
type SyncSession struct{}

// Push processes a push batch, returning an ack + new checkpoint.
func (s *SyncSession) Push(batch SyncBatch) (SyncBatch, error) { panic("TODO(M11): sync push") }

// Pull pulls changes after checkpoint (up to maxBytes / maxOps).
func (s *SyncSession) Pull(checkpoint []byte, maxBytes int) (SyncBatch, error) {
	panic("TODO(M11): sync pull")
}
