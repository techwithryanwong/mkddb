package edge

import (
	"context"
	"fmt"
	"sync"
)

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

func (e *SyncError) Error() string {
	if e == nil {
		return "sync error"
	}
	if e.Message != "" {
		return string(e.Code) + ": " + e.Message
	}
	return string(e.Code)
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
	MaxTxnGroupOps             int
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

// SyncClientTransport is the client-side transport seam for sync protocol v1.
// The HTTP/SSE implementation lives in the server transport layer; tests and
// embedded clients inject fakes. All methods carry the per-device client id.
type SyncClientTransport interface {
	Handshake(ctx context.Context, clientID string, req HandshakeRequest) (HandshakeResponse, error)
	Bootstrap(ctx context.Context, clientID string, scope Scope, pageToken string, pageSize int) (BootstrapPage, error)
	Pull(ctx context.Context, clientID string, scope Scope, checkpoint string, limit, maxBytes int) (ChangeBatch, error)
	Push(ctx context.Context, clientID string, scope Scope, req PushRequest) (PushResult, error)
	Stream(ctx context.Context, clientID string, scope Scope, checkpoint string) (<-chan ChangeBatch, error)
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
	// Transport is the client-side protocol transport. Required for network
	// operations (Handshake/Bootstrap/Pull/Push/StreamChanges).
	Transport SyncClientTransport
	// Limits caches the server handshake limits after Handshake.
	Limits HandshakeResponse

	mu                  sync.Mutex
	handshakeDone       bool
	bootstrapToken      string
	bootstrapCheckpoint string
	bootstrapPageDone   uint64
}

// Checkpoint returns the current persisted pull checkpoint.
func (s *SyncSession) Checkpoint() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.PullCheckpoint
}

// SetCheckpoint sets the pull checkpoint.
func (s *SyncSession) SetCheckpoint(checkpoint string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.PullCheckpoint = checkpoint
}

// ResetCheckpoint discards the pull checkpoint and bootstrap progress (used by
// resync after tombstone_gap/scope_changed/authz_changed/server_restored).
func (s *SyncSession) ResetCheckpoint() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.PullCheckpoint = ""
	s.bootstrapToken = ""
	s.bootstrapCheckpoint = ""
	s.bootstrapPageDone = 0
}

// HandshakeDone reports whether a successful handshake was recorded.
func (s *SyncSession) HandshakeDone() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.handshakeDone
}

// ServerLimits returns the cached handshake limits.
func (s *SyncSession) ServerLimits() HandshakeResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.Limits
}

// SetAckWatermark updates the durable ack watermark string.
func (s *SyncSession) SetAckWatermark(v string) {
	if v == "" {
		return
	}
	s.mu.Lock()
	s.AckWatermark = v
	s.mu.Unlock()
}

// Identity returns the session client ID and scope under the session lock.
func (s *SyncSession) Identity() (string, Scope) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ClientID, s.Scope
}

// Handshake negotiates protocol version/capabilities and learns server limits.
func (s *SyncSession) Handshake(req HandshakeRequest) (HandshakeResponse, error) {
	return s.HandshakeContext(context.Background(), req)
}

// HandshakeContext is Handshake with cancellation support.
func (s *SyncSession) HandshakeContext(ctx context.Context, req HandshakeRequest) (HandshakeResponse, error) {
	if s.Transport == nil {
		return HandshakeResponse{}, fmt.Errorf("sync session has no transport")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if req.ProtocolVersion <= 0 {
		req.ProtocolVersion = 1
	}
	if req.ClientID == "" {
		req.ClientID = s.ClientID
	}
	if req.ClientID == "" {
		return HandshakeResponse{}, &SyncError{Code: ErrBadRequest, Message: "handshake requires clientId"}
	}
	resp, err := s.Transport.Handshake(ctx, req.ClientID, req)
	if err != nil {
		return HandshakeResponse{}, err
	}
	if resp.ProtocolVersion <= 0 || resp.MinSupportedClientProtocol > req.ProtocolVersion {
		return HandshakeResponse{}, &SyncError{
			Code:    ErrSchemaOutdated,
			Message: fmt.Sprintf("unsupported sync protocol: client %d, server min %d", req.ProtocolVersion, resp.MinSupportedClientProtocol),
		}
	}
	negotiated := min(req.ProtocolVersion, resp.ProtocolVersion)
	if negotiated < resp.MinSupportedClientProtocol {
		return HandshakeResponse{}, &SyncError{Code: ErrSchemaOutdated, Message: "no mutually supported sync protocol version"}
	}
	s.mu.Lock()
	s.ClientID = req.ClientID
	s.ProtocolVersion = negotiated
	s.Limits = resp
	s.handshakeDone = true
	s.mu.Unlock()
	return resp, nil
}

// Bootstrap starts or resumes a paginated initial snapshot for the scope.
// pageToken is empty for the first page. A frozen checkpoint is returned; when
// HasMore is false the client stores Checkpoint and switches to incremental Pull.
func (s *SyncSession) Bootstrap(pageToken string, pageSize int) (BootstrapPage, error) {
	return s.BootstrapContext(context.Background(), pageToken, pageSize)
}

// BootstrapContext is Bootstrap with cancellation support.
func (s *SyncSession) BootstrapContext(ctx context.Context, pageToken string, pageSize int) (BootstrapPage, error) {
	if s.Transport == nil {
		return BootstrapPage{}, fmt.Errorf("sync session has no transport")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if pageSize <= 0 {
		pageSize = 500
	}
	s.mu.Lock()
	clientID := s.ClientID
	scope := s.Scope
	if pageToken == "" {
		s.bootstrapToken = ""
		s.bootstrapCheckpoint = ""
		s.bootstrapPageDone = 0
	}
	s.mu.Unlock()
	page, err := s.Transport.Bootstrap(ctx, clientID, scope, pageToken, pageSize)
	if err != nil {
		return BootstrapPage{}, err
	}
	if page.HasMore && page.PageToken == "" {
		return BootstrapPage{}, &SyncError{Code: ErrInternal, Message: "bootstrap page missing pageToken"}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if page.Checkpoint != "" {
		s.bootstrapCheckpoint = page.Checkpoint
	}
	if page.DocsDone != 0 {
		s.bootstrapPageDone = page.DocsDone
	}
	if page.HasMore {
		s.bootstrapToken = page.PageToken
	} else {
		cp := page.Checkpoint
		if cp == "" {
			cp = s.bootstrapCheckpoint
		}
		if cp != "" {
			s.PullCheckpoint = cp
		}
		s.bootstrapToken = ""
	}
	return page, nil
}

// Pull fetches changes since checkpoint (limit/maxBytes bounded), resumably.
// ResyncRequired is set when the token is stale/invalid (reason included).
func (s *SyncSession) Pull(checkpoint string, limit, maxBytes int) (ChangeBatch, error) {
	return s.PullContext(context.Background(), checkpoint, limit, maxBytes)
}

// PullContext is Pull with cancellation support.
func (s *SyncSession) PullContext(ctx context.Context, checkpoint string, limit, maxBytes int) (ChangeBatch, error) {
	if s.Transport == nil {
		return ChangeBatch{}, fmt.Errorf("sync session has no transport")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	clientID := s.ClientID
	scope := s.Scope
	limits := s.Limits
	cp := checkpoint
	s.mu.Unlock()
	if cp == "" {
		cp = s.Checkpoint()
	}
	if limit <= 0 {
		limit = limits.MaxPullChanges
		if limit <= 0 {
			limit = 1000
		}
	}
	if maxBytes <= 0 {
		maxBytes = limits.MaxPullBytes
		if maxBytes <= 0 {
			maxBytes = 2 << 20
		}
	}
	batch, err := s.Transport.Pull(ctx, clientID, scope, cp, limit, maxBytes)
	if err != nil {
		return ChangeBatch{}, err
	}
	if batch.ResyncRequired && batch.ResyncReason == "" {
		batch.ResyncReason = "unknown"
	}
	return batch, nil
}

// Push submits a batch of outbox ops (optionally an atomic txn group); returns
// per-op results in request order. Retries with the same (ClientID, OpID) return
// the stored result without re-applying (idempotency retention >= offline window).
func (s *SyncSession) Push(req PushRequest) (PushResult, error) {
	return s.PushContext(context.Background(), req)
}

// PushContext is Push with cancellation support and client-side limit checks.
func (s *SyncSession) PushContext(ctx context.Context, req PushRequest) (PushResult, error) {
	if s.Transport == nil {
		return PushResult{}, fmt.Errorf("sync session has no transport")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	clientID := s.ClientID
	scope := s.Scope
	limits := s.Limits
	s.mu.Unlock()
	if req.Atomic && req.TxnGroupID == "" {
		return PushResult{}, &SyncError{Code: ErrBadRequest, Message: "atomic push requires txnGroupID"}
	}
	maxOps := limits.MaxPushOps
	if maxOps <= 0 {
		maxOps = 256
	}
	maxBytes := limits.MaxPushBytes
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	if len(req.Ops) == 0 {
		return PushResult{}, &SyncError{Code: ErrBadRequest, Message: "push request has no ops"}
	}
	if len(req.Ops) > maxOps {
		return PushResult{}, &SyncError{Code: ErrBadRequest, Message: fmt.Sprintf("push batch %d exceeds max %d", len(req.Ops), maxOps)}
	}
	if req.Atomic {
		maxGroup := limits.MaxTxnGroupOps
		if maxGroup <= 0 {
			maxGroup = 100
		}
		if len(req.Ops) > maxGroup {
			return PushResult{}, &SyncError{Code: ErrBadRequest, Message: fmt.Sprintf("atomic group %d exceeds max %d", len(req.Ops), maxGroup)}
		}
	}
	total := 0
	for i := range req.Ops {
		op := &req.Ops[i]
		if op.OpID == "" || op.Namespace == "" || op.ID == "" {
			return PushResult{}, &SyncError{Code: ErrBadRequest, Message: "push op requires opId, namespace and id"}
		}
		switch op.Op {
		case OpInsert, OpUpdate, OpReplace, OpDelete:
		default:
			return PushResult{}, &SyncError{Code: ErrBadRequest, Message: fmt.Sprintf("invalid push op %q", op.Op)}
		}
		total += len(op.Doc) + len(op.UpdatedFields) + len(op.ID) + len(op.Namespace) + len(op.OpID) +
			len(op.BaseVersion) + len(op.PrevOpID) + 8
		for _, f := range op.RemovedFields {
			total += len(f)
		}
	}
	if total > maxBytes {
		return PushResult{}, &SyncError{Code: ErrPayloadTooLarge, Message: fmt.Sprintf("push payload %d exceeds max %d", total, maxBytes)}
	}
	result, err := s.Transport.Push(ctx, clientID, scope, req)
	if err != nil {
		return PushResult{}, err
	}
	if len(result.Results) != len(req.Ops) {
		return PushResult{}, &SyncError{Code: ErrInternal, Message: fmt.Sprintf("push response results %d != ops %d", len(result.Results), len(req.Ops))}
	}
	for i := range result.Results {
		if result.Results[i].OpID == "" {
			result.Results[i].OpID = req.Ops[i].OpID
		} else if result.Results[i].OpID != req.Ops[i].OpID {
			return PushResult{}, &SyncError{Code: ErrInternal, Message: "push response order does not match request ops"}
		}
	}
	if req.TxnGroupID != "" && req.Atomic {
		switch result.GroupStatus {
		case GroupApplied, GroupConflict, GroupRejected:
		default:
			return PushResult{}, &SyncError{Code: ErrInternal, Message: fmt.Sprintf("atomic group missing groupStatus (%q)", result.GroupStatus)}
		}
	}
	return result, nil
}

// StreamChanges tails the oplog/change log for the scope starting at checkpoint
// (SSE/WebSocket transport maps to this). The stream is an optimization only:
// correctness always falls back to Pull from the last checkpoint.
func (s *SyncSession) StreamChanges(ctx context.Context, checkpoint string) (<-chan ChangeBatch, error) {
	if s.Transport == nil {
		return nil, fmt.Errorf("sync session has no transport")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	clientID := s.ClientID
	scope := s.Scope
	s.mu.Unlock()
	if checkpoint == "" {
		checkpoint = s.Checkpoint()
	}
	ch, err := s.Transport.Stream(ctx, clientID, scope, checkpoint)
	if err != nil {
		return nil, err
	}
	if ch == nil {
		return nil, &SyncError{Code: ErrInternal, Message: "stream transport returned nil channel"}
	}
	return ch, nil
}
