package edge

import "context"

// Offline sync protocol v1. Full specification and best practices:
// docs/OFFLINE_SYNC.md (normative for M11); decisions D24/D25/D26.
//
// Client side: an embedded local database + a durable outbox of pending ops +
// persisted sync state (pull checkpoint, ack watermark, outbox). The sync loop
// runs per scope: pull -> rebase pending local ops -> push -> apply per-op
// results -> advance checkpoint -> optionally open the live stream.
//
// Server side: every endpoint is authorized through the normal RBAC/ABAC +
// document-level policy; scopes are compiled server-side and persisted in the
// `_sync_scopes` system collection (bounded: MaxScopesPerClient,
// MaxCollectionsPerScope, MaxFilterDepth). Pull reads the oplog/change log from
// M8 by (scopeHash, seq); push validates schema/authz, applies the conflict
// policy (per collection/field), and commits through the normal transaction/
// index path writing oplog entries in the same commit.
//
// Guarantees and rules:
//   - at-least-once delivery + idempotency via (clientId, opId) == exactly-once effect;
//     idempotency entries are retained >= tombstone/offline window (default 30 days)
//   - per-scope strictly increasing seq; duplicate delivery is idempotent;
//     in a sharded cluster the order is (ClusterTime, ShardID, opIndex) — §9.4
//   - chained local edits: PushOp.PrevOpID links an op to the previous pending
//     op on the same document; the server chains it on top of that op's result
//     (or same-client/doc ops in one push batch may auto-chain in request order)
//   - PushRequest.TxnGroupID + Atomic groups ops into one atomic transaction
//   - checkpoints are opaque tokens persisted atomically with applied state and
//     carry a server incarnation + authzEpoch so restores/permission changes
//     force revalidation or resync (resyncRequired with reason)
//   - tombstones retained >= TombstoneRetentionSecs; older checkpoints get
//     ResyncRequired and must bootstrap from a fresh snapshot
//   - conflict policies: reject (default: OCC baseVersion mismatch + rebase),
//     per-field LWW (server-authoritative HLC + clientId tiebreak), merge_ops,
//     CRDT types, custom WASM resolver; unique constraints are rejected explicitly
//   - error codes: unauthorized/forbidden/conflict/payload_too_large/
//     schema_outdated/resync_required/device_revoked/rate_limited/overloaded/
//     bad_request/internal; transient errors retry with backoff+jitter

// ErrorCode is a stable sync API error code.
type ErrorCode string

const (
	ErrUnauthorized    ErrorCode = "unauthorized"
	ErrForbidden       ErrorCode = "forbidden"
	ErrConflict        ErrorCode = "conflict"
	ErrPayloadTooLarge ErrorCode = "payload_too_large"
	ErrSchemaOutdated  ErrorCode = "schema_outdated"
	ErrResyncRequired  ErrorCode = "resync_required"
	ErrDeviceRevoked   ErrorCode = "device_revoked"
	ErrRateLimited     ErrorCode = "rate_limited"
	ErrOverloaded      ErrorCode = "overloaded"
	ErrBadRequest      ErrorCode = "bad_request"
	ErrInternal        ErrorCode = "internal"
)

// SyncError is the structured error body returned by sync endpoints.
type SyncError struct {
	Code          ErrorCode
	Message       string
	RetryAfterSec int // seconds, for rate_limited/overloaded
}

// HandshakeRequest is the first sync request.
type HandshakeRequest struct {
	ProtocolVersion int
	ClientID        string
	AppVersion      string
	Capabilities    []string // "zstd", "sse", "crdt", "bson"
}

// HandshakeResponse advertises server limits/retention and cluster identity.
type HandshakeResponse struct {
	ProtocolVersion            int
	MinSupportedClientProtocol int
	ServerTimeMs               int64
	ClusterID                  string
	Incarnation                uint64 // increments on restore/PITR/new data dir
	AuthzEpoch                 uint64 // increments on any policy/RBAC change
	MaxPushOps                 int
	MaxPushBytes               int
	MaxPullChanges             int
	MaxPullBytes               int
	MaxScopesPerClient         int
	TombstoneRetentionSecs     int
	OplogRetentionSecs         int
	IdempotencyRetentionSecs   int
}

// Scope is the unit of replication: collections, optional MQL filter, optional
// field projection. Hash changes whenever the definition changes -> re-bootstrap.
type Scope struct {
	ID          string
	Collections map[string]ScopeCollection
	Hash        string
	// TODO(M11): persisted in `_sync_scopes` with owner principal, compiled
	// predicate, coverage (referenced collections/paths) and limits enforced.
}

// ScopeCollection selects one collection inside a scope.
type ScopeCollection struct {
	Filter string   // optional MQL filter, ANDed with the principal's security policy
	Fields []string // optional field projection (empty = all fields)
}

// ChangeOp is a change-log operation kind.
type ChangeOp string

const (
	OpInsert    ChangeOp = "insert"
	OpUpdate    ChangeOp = "update"
	OpReplace   ChangeOp = "replace"
	OpDelete    ChangeOp = "delete"
	OpScopeExit ChangeOp = "scope_exit" // document no longer matches the scope
)

// Change is one change-log entry projected for a scope.
type Change struct {
	Seq           string // strictly increasing server sequence within a scope
	Op            ChangeOp
	Namespace     string // e.g. "shop.orders"
	ID            string // user-facing _id
	Version       string // opaque server version of the new state
	BaseVersion   string // previous version (updates/replaces/deletes)
	Doc           []byte // full document (insert/replace/self-healing update)
	UpdatedFields []byte // delta fields for updates when baseVersion matches
	RemovedFields []string
	Tombstone     bool
	TxnID         string // non-empty when part of an atomic multi-doc group
	SchemaVersion uint32
}

// ChangeBatch is a page of pull results.
type ChangeBatch struct {
	Changes        []Change
	Checkpoint     string // opaque token to persist with the applied batch
	HasMore        bool
	ResyncRequired bool
	ResyncReason   string // "tombstone_gap" | "scope_changed" | "authz_changed" | "server_restored"
}

// PushOp is one client mutation from the durable outbox.
type PushOp struct {
	OpID          string // UUID, idempotency key with the session's ClientID
	Op            ChangeOp
	Namespace     string
	ID            string
	BaseVersion   string // last server version before the first pending local op
	PrevOpID      string // optional: previous pending op on same doc (op chaining)
	HLC           uint64 // client hybrid logical clock (advisory; server clamps skew)
	Doc           []byte // full document for insert/replace
	UpdatedFields []byte // delta for update
	RemovedFields []string
}

// PushRequest is a batch of outbox ops. If TxnGroupID is non-empty and Atomic is
// true, all ops apply in ONE transaction or none apply (offline multi-doc txn).
type PushRequest struct {
	Ops        []PushOp
	TxnGroupID string
	Atomic     bool
}

// OpStatus is the server verdict for one pushed op.
type OpStatus string

const (
	StatusApplied       OpStatus = "applied"
	StatusAppliedMerged OpStatus = "applied_merged"
	StatusConflict      OpStatus = "conflict"
	StatusRejected      OpStatus = "rejected"
	StatusDuplicate     OpStatus = "duplicate"
)

// ConflictInfo describes why an op conflicted and what the server has now.
type ConflictInfo struct {
	// Type: "version_mismatch" | "duplicate_key" | "deleted" | "schema_outdated"
	// | "dependency_failed" (PrevOpID failed/conflicted, rebase the whole chain).
	Type          string
	ServerVersion string
	ServerDoc     []byte
	Reason        string
}

// OpResult is the per-op push result (same order as the request ops).
type OpResult struct {
	OpID     string
	Status   OpStatus
	Version  string
	Reason   string
	Conflict *ConflictInfo
}

// GroupStatus is the atomic group verdict for PushRequest.TxnGroupID.
type GroupStatus string

const (
	GroupNone     GroupStatus = ""
	GroupApplied  GroupStatus = "applied"
	GroupConflict GroupStatus = "conflict"
	GroupRejected GroupStatus = "rejected"
)

// PushResult is the push response.
type PushResult struct {
	Results     []OpResult
	GroupStatus GroupStatus // set only for atomic txn groups
	Checkpoint  string
}

// BootstrapPage is one page of initial snapshot sync at a frozen checkpoint.
type BootstrapPage struct {
	Docs       [][]byte
	PageToken  string
	Checkpoint string
	HasMore    bool
	DocsDone   uint64
	DocsTotal  uint64
}

// SyncSession is per-(client, scope) sync state. A real implementation persists
// Outbox/AckWatermark/PullCheckpoint with the local database; the server side
// exposes the same operations over /sync/v1/scopes/{scopeId}/{bootstrap,pull,push,stream}.
type SyncSession struct {
	ClientID        string
	Scope           Scope
	ProtocolVersion int
	PullCheckpoint  string
	AckWatermark    string
}

// Handshake negotiates protocol version/capabilities and learns server limits.
// TODO(M11): implement.
func (s *SyncSession) Handshake(req HandshakeRequest) (HandshakeResponse, error) {
	panic("TODO(M11): sync handshake")
}

// Bootstrap starts or resumes a paginated initial snapshot for the scope.
// pageToken is empty for the first page. A frozen checkpoint is returned; when
// HasMore is false the client stores Checkpoint and switches to incremental Pull.
// TODO(M11): implement frozen-checkpoint snapshot pages keyed by pageToken.
func (s *SyncSession) Bootstrap(pageToken string, pageSize int) (BootstrapPage, error) {
	panic("TODO(M11): scope bootstrap snapshot page")
}

// Pull fetches changes since checkpoint (limit/maxBytes bounded), resumably.
// ResyncRequired is set when the token is stale/invalid (reason included).
// TODO(M11): implement by querying the oplog/change log by (scopeHash, seq).
func (s *SyncSession) Pull(checkpoint string, limit, maxBytes int) (ChangeBatch, error) {
	panic("TODO(M11): scope pull")
}

// Push submits a batch of outbox ops (optionally an atomic txn group); returns
// per-op results in request order. Retries with the same (ClientID, OpID) return
// the stored result without re-applying (idempotency retention >= offline window).
// TODO(M11): implement validation, scope authz, conflict policy, dependency
// chaining (PrevOpID / same-client same-doc order), txn group atomicity,
// idempotency store, transaction apply + oplog write.
func (s *SyncSession) Push(req PushRequest) (PushResult, error) {
	panic("TODO(M11): scope push")
}

// StreamChanges tails the oplog/change log for the scope starting at checkpoint
// (SSE/WebSocket transport maps to this). The stream is an optimization only:
// correctness always falls back to Pull from the last checkpoint.
// TODO(M11): implement bounded per-cursor queue, heartbeats, disconnect on slow
// consumer; cross-shard merge ordering per OFFLINE_SYNC §9.4.
func (s *SyncSession) StreamChanges(ctx context.Context, checkpoint string) (<-chan ChangeBatch, error) {
	panic("TODO(M11): live change stream")
}
