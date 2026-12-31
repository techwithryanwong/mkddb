package edge

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// ConflictPolicy selects how push conflicts are resolved when an op's
// baseVersion does not match the current server document version.
type ConflictPolicy string

const (
	ConflictReject   ConflictPolicy = "reject"
	ConflictLWW      ConflictPolicy = "lww"
	ConflictMergeOps ConflictPolicy = "merge_ops"
	ConflictCRDT     ConflictPolicy = "crdt"
	ConflictWASM     ConflictPolicy = "wasm"
)

// SyncRetention holds server retention windows in milliseconds.
type SyncRetention struct {
	IdempotencyMS int64
	OplogMS       int64
	TombstoneMS   int64
}

// DefaultSyncRetention returns the default 30-day retention windows.
func DefaultSyncRetention() SyncRetention {
	const thirtyDays = int64(30 * 24 * 3600 * 1000)
	return SyncRetention{IdempotencyMS: thirtyDays, OplogMS: thirtyDays, TombstoneMS: thirtyDays}
}

// UniqueConstraint rejects writes that duplicate the tuple of Fields among
// live documents in a namespace (server-enforced secondary unique index).
type UniqueConstraint struct {
	Name   string
	Fields []string
}

// ConflictRecord is one bounded conflict-audit entry.
type ConflictRecord struct {
	AtMS          int64  `json:"at_ms"`
	ClientID      string `json:"client_id"`
	ScopeID       string `json:"scope_id,omitempty"`
	OpID          string `json:"op_id"`
	Op            string `json:"op"`
	Namespace     string `json:"namespace"`
	ID            string `json:"id"`
	BaseVersion   string `json:"base_version,omitempty"`
	ServerVersion string `json:"server_version,omitempty"`
	Type          string `json:"type"`
	Reason        string `json:"reason,omitempty"`
}

// SyncServerConfig configures the server-side sync service.
type SyncServerConfig struct {
	ClusterID         string
	Incarnation       uint64
	AuthzEpoch        uint64
	ProtocolVersion   int
	Limits            HandshakeResponse
	Scopes            *ScopeEngine
	NowMS             func() int64
	Authorize         func(ctx context.Context, clientID string, scope Scope, op ChangeOp, namespace string, doc core.Document) error
	ValidateSchema    func(ctx context.Context, clientID string, scope Scope, op PushOp, doc core.Document, serverVersion string) error
	SchemaVersionFor  func(namespace string) uint32
	RejectOp          func(clientID string, op PushOp) string
	ConflictPolicy    ConflictPolicy
	CRDTSchema        CRDTSchema
	ResolveConflict   func(ctx context.Context, clientID string, op PushOp, serverDoc core.Document, serverVersion string) (core.Document, bool, error)
	UniqueConstraints map[string][]UniqueConstraint
	ConflictAuditCap  int
	Retention         SyncRetention
	MaxPullBytes      int
	MaxPullChanges    int
	MaxBootstrapDocs  int
	StatePath         string
	StreamPollMS      int
}

type syncDocState struct {
	ID          string
	Namespace   string
	Doc         core.Document
	Version     uint64
	Deleted     bool
	UpdatedAtMS int64
	DeletedAtMS int64
}

type syncLogEntry struct {
	Seq           uint64
	Namespace     string
	ID            string
	Op            ChangeOp
	Version       uint64
	BaseVersion   uint64
	Before        core.Document
	After         core.Document
	UpdatedFields []byte
	RemovedFields []string
	Tombstone     bool
	TxnID         string
	SchemaVersion uint32
	TimeMS        int64
}

type syncIdemEntry struct {
	Result OpResult
	AtMS   int64
}

type lwwStamp struct {
	HLC      uint64 `json:"hlc"`
	ClientID string `json:"client_id"`
}

type bootstrapToken struct {
	V          int    `json:"v"`
	SnapshotID string `json:"sid"`
	Offset     int    `json:"off"`
	Checkpoint string `json:"cp"`
	ScopeHash  string `json:"hash"`
}

type bootstrapSnapshot struct {
	ID         string
	Checkpoint string
	ScopeHash  string
	Docs       [][]byte
	CreatedMS  int64
}

type streamSubscriber struct {
	id       uint64
	clientID string
	scope    Scope
	wake     chan struct{}
}

// SyncServer implements the server side of sync protocol v1: Handshake,
// Bootstrap, Pull, Push, and live Stream (via pull-backed wakeups). It keeps
// per-document versions, an append-only change log, durable idempotency
// results, tombstones, conflict audit records and bootstrap snapshots.
//
// It implements SyncClientTransport so an in-process SyncLoop/SyncSession can
// run directly against it (the HTTP layer in M11-08 wraps the same methods).
type SyncServer struct {
	mu sync.Mutex

	cfg         SyncServerConfig
	limits      HandshakeResponse
	clusterID   string
	incarnation uint64
	authzEpoch  uint64
	now         func() int64
	policy      ConflictPolicy

	seq       uint64
	floorSeq  uint64
	docs      map[string]*syncDocState
	log       []syncLogEntry
	idem      map[string]syncIdemEntry
	lww       map[string]map[string]lwwStamp
	conflicts []ConflictRecord

	bootSeq    uint64
	bootstraps map[string]*bootstrapSnapshot
	streamSeq  uint64
	streams    map[uint64]*streamSubscriber
}

var _ SyncClientTransport = (*SyncServer)(nil)

// NewSyncServer constructs a server (loading StatePath if present).
func NewSyncServer(cfg SyncServerConfig) (*SyncServer, error) {
	if cfg.NowMS == nil {
		cfg.NowMS = func() int64 { return time.Now().UnixMilli() }
	}
	defRet := DefaultSyncRetention()
	if cfg.Retention.IdempotencyMS <= 0 {
		cfg.Retention.IdempotencyMS = defRet.IdempotencyMS
	}
	if cfg.Retention.OplogMS <= 0 {
		cfg.Retention.OplogMS = defRet.OplogMS
	}
	if cfg.Retention.TombstoneMS <= 0 {
		cfg.Retention.TombstoneMS = defRet.TombstoneMS
	}
	if cfg.ConflictPolicy == "" {
		cfg.ConflictPolicy = ConflictReject
	}
	switch cfg.ConflictPolicy {
	case ConflictReject, ConflictLWW, ConflictMergeOps, ConflictCRDT, ConflictWASM:
	default:
		return nil, core.Newf(core.KindValidation, "unknown sync conflict policy %q", cfg.ConflictPolicy)
	}
	if cfg.ConflictAuditCap <= 0 {
		cfg.ConflictAuditCap = 1000
	}
	if cfg.MaxPullBytes <= 0 {
		cfg.MaxPullBytes = 2 << 20
	}
	if cfg.MaxPullChanges <= 0 {
		cfg.MaxPullChanges = 1000
	}
	if cfg.MaxBootstrapDocs <= 0 {
		cfg.MaxBootstrapDocs = 1000
	}
	if cfg.StreamPollMS <= 0 {
		cfg.StreamPollMS = 50
	}
	if cfg.ClusterID == "" {
		cfg.ClusterID = "mkdocument-cluster"
	}
	if cfg.Incarnation == 0 {
		cfg.Incarnation = 1
	}
	if cfg.AuthzEpoch == 0 {
		cfg.AuthzEpoch = 1
	}
	if cfg.ProtocolVersion <= 0 {
		cfg.ProtocolVersion = 1
	}
	lim := cfg.Limits
	if lim.ProtocolVersion <= 0 {
		lim.ProtocolVersion = cfg.ProtocolVersion
	}
	if lim.MinSupportedClientProtocol <= 0 {
		lim.MinSupportedClientProtocol = 1
	}
	if lim.ClusterID == "" {
		lim.ClusterID = cfg.ClusterID
	}
	if lim.Incarnation == 0 {
		lim.Incarnation = cfg.Incarnation
	}
	if lim.AuthzEpoch == 0 {
		lim.AuthzEpoch = cfg.AuthzEpoch
	}
	if lim.MaxPushOps <= 0 {
		lim.MaxPushOps = 256
	}
	if lim.MaxPushBytes <= 0 {
		lim.MaxPushBytes = 1 << 20
	}
	if lim.MaxPullChanges <= 0 {
		lim.MaxPullChanges = cfg.MaxPullChanges
	}
	if lim.MaxPullBytes <= 0 {
		lim.MaxPullBytes = cfg.MaxPullBytes
	}
	if lim.MaxScopesPerClient <= 0 {
		lim.MaxScopesPerClient = MaxScopesPerClient
	}
	if lim.MaxTxnGroupOps <= 0 {
		lim.MaxTxnGroupOps = 100
	}
	if lim.TombstoneRetentionSecs <= 0 {
		lim.TombstoneRetentionSecs = int(cfg.Retention.TombstoneMS / 1000)
	}
	if lim.OplogRetentionSecs <= 0 {
		lim.OplogRetentionSecs = int(cfg.Retention.OplogMS / 1000)
	}
	if lim.IdempotencyRetentionSecs <= 0 {
		lim.IdempotencyRetentionSecs = int(cfg.Retention.IdempotencyMS / 1000)
	}
	s := &SyncServer{
		cfg:         cfg,
		limits:      lim,
		clusterID:   cfg.ClusterID,
		incarnation: cfg.Incarnation,
		authzEpoch:  cfg.AuthzEpoch,
		now:         cfg.NowMS,
		policy:      cfg.ConflictPolicy,
		docs:        map[string]*syncDocState{},
		idem:        map[string]syncIdemEntry{},
		lww:         map[string]map[string]lwwStamp{},
		bootstraps:  map[string]*bootstrapSnapshot{},
		streams:     map[uint64]*streamSubscriber{},
	}
	if cfg.StatePath != "" {
		if err := s.loadState(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// Incarnation returns the current server incarnation.
func (s *SyncServer) Incarnation() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.incarnation
}

// SetIncarnation bumps/replaces the server incarnation (restore/PITR).
func (s *SyncServer) SetIncarnation(v uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.incarnation = v
	s.limits.Incarnation = v
}

// AuthzEpoch returns the current authorization epoch.
func (s *SyncServer) AuthzEpoch() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.authzEpochLocked()
}

// SetAuthzEpoch sets the authorization epoch (RBAC/ABAC change).
func (s *SyncServer) SetAuthzEpoch(v uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.authzEpoch = v
	s.limits.AuthzEpoch = v
}

func (s *SyncServer) authzEpochLocked() uint64 {
	if s.cfg.Scopes != nil {
		if e := s.cfg.Scopes.AuthzEpoch(); e > 0 {
			return e
		}
	}
	if s.authzEpoch > 0 {
		return s.authzEpoch
	}
	return 1
}

func (s *SyncServer) nowMS() int64 { return s.now() }

func syncVersion(v uint64) string {
	if v == 0 {
		return ""
	}
	return "v" + strconv.FormatUint(v, 10)
}

func syncErr(code ErrorCode, format string, args ...any) *SyncError {
	return &SyncError{Code: code, Message: fmt.Sprintf(format, args...)}
}

func syncAsError(code ErrorCode, err error) error {
	var se *SyncError
	if err == nil {
		return nil
	}
	if AsSyncError(err, &se) {
		return se
	}
	return syncErr(code, "%v", err)
}

// AsSyncError is a small helper avoiding an errors.As import in callers.
func AsSyncError(err error, out **SyncError) bool {
	if err == nil {
		return false
	}
	if se, ok := err.(*SyncError); ok {
		*out = se
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		return AsSyncError(wrapped.Unwrap(), out)
	}
	return false
}

// Handshake negotiates protocol version and returns server identity/limits.
func (s *SyncServer) Handshake(ctx context.Context, clientID string, req HandshakeRequest) (HandshakeResponse, error) {
	if err := ctx.Err(); err != nil {
		return HandshakeResponse{}, core.Wrap(core.KindTimeout, err, "handshake canceled")
	}
	if strings.TrimSpace(clientID) == "" {
		return HandshakeResponse{}, syncErr(ErrBadRequest, "handshake requires clientId")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	resp := s.limits
	resp.ProtocolVersion = s.cfg.ProtocolVersion
	if req.ProtocolVersion > 0 && req.ProtocolVersion < resp.ProtocolVersion {
		// negotiate down when client is older but still supported
		if req.ProtocolVersion >= resp.MinSupportedClientProtocol {
			resp.ProtocolVersion = req.ProtocolVersion
		}
	}
	resp.ServerTimeMs = s.nowMS()
	resp.ClusterID = s.clusterID
	resp.Incarnation = s.incarnation
	resp.AuthzEpoch = s.authzEpochLocked()
	resp.MaxPullChanges = s.effectiveMaxPullChangesLocked()
	resp.MaxPullBytes = s.effectiveMaxPullBytesLocked()
	resp.TombstoneRetentionSecs = int(s.cfg.Retention.TombstoneMS / 1000)
	resp.OplogRetentionSecs = int(s.cfg.Retention.OplogMS / 1000)
	resp.IdempotencyRetentionSecs = int(s.cfg.Retention.IdempotencyMS / 1000)
	return resp, nil
}

func (s *SyncServer) effectiveMaxPullChangesLocked() int {
	if s.limits.MaxPullChanges > 0 {
		return s.limits.MaxPullChanges
	}
	return s.cfg.MaxPullChanges
}
func (s *SyncServer) effectiveMaxPullBytesLocked() int {
	if s.limits.MaxPullBytes > 0 {
		return s.limits.MaxPullBytes
	}
	return s.cfg.MaxPullBytes
}

func syncDocKey(ns, id string) string { return ns + "\x00" + id }

// resolveScopeLocked resolves the effective scope definition.
// With a ScopeEngine, only scopes persisted for this client are accepted.
func (s *SyncServer) resolveScopeLocked(clientID string, scope Scope, forPush bool) (Scope, string, bool, error) {
	if s.cfg.Scopes != nil {
		sc := s.cfg.Scopes.scopes[scopeKey{clientID, scope.ID}]
		if sc == nil {
			return Scope{}, "", true, syncErr(ErrForbidden, "scope %q is not authorized for client", scope.ID)
		}
		def := sc.spec.Definition
		def.Collections = make(map[string]ScopeCollection, len(sc.spec.Definition.Collections))
		for name, c := range sc.spec.Definition.Collections {
			c.Fields = append([]string(nil), c.Fields...)
			def.Collections[name] = c
		}
		hash := def.Hash
		if hash == "" {
			hash = syncComputeScopeHash(def)
		}
		if scope.Hash != "" && scope.Hash != hash {
			return Scope{}, "", true, syncErr(ErrResyncRequired, "scope_changed")
		}
		return def, hash, true, nil
	}
	hash := scope.Hash
	if hash == "" {
		hash = syncComputeScopeHash(scope)
	}
	return scope, hash, false, nil
}

func (s *SyncServer) scopeAllowsNamespace(def Scope, ns string) bool {
	if len(def.Collections) == 0 {
		return true
	}
	_, ok := def.Collections[ns]
	return ok
}

func (s *SyncServer) schemaVersionFor(ns string) uint32 {
	if s.cfg.SchemaVersionFor != nil {
		v := s.cfg.SchemaVersionFor(ns)
		if v == 0 {
			return 1
		}
		return v
	}
	return 1
}

func decodePushDoc(raw []byte) (core.Document, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	trimmed := strings.TrimSpace(string(raw))
	if strings.HasPrefix(trimmed, "{") {
		if d, err := codec.FromJSON(trimmed); err == nil {
			return d, true
		}
	}
	if d, err := codec.DecodeBSON(raw); err == nil {
		return d, true
	}
	return nil, false
}

func encodeExtDoc(doc core.Document) []byte {
	if doc == nil {
		return nil
	}
	raw, err := codec.ToExtendedJSON(doc)
	if err != nil {
		return nil
	}
	return []byte(raw)
}

func mergePushUpdate(base core.Document, updatedFields []byte, removed []string) (core.Document, bool) {
	out := base.Clone()
	if len(updatedFields) > 0 {
		d, ok := decodePushDoc(updatedFields)
		if !ok {
			return nil, false
		}
		for _, f := range d {
			if strings.Contains(f.Key, ".") {
				p, err := codec.ParsePath(f.Key)
				if err != nil {
					return nil, false
				}
				if err := codec.SetPath(&out, p, f.Value.Clone()); err != nil {
					return nil, false
				}
				continue
			}
			replaced := false
			for i := range out {
				if out[i].Key == f.Key {
					out[i].Value = f.Value.Clone()
					replaced = true
					break
				}
			}
			if !replaced {
				out = append(out, core.Field{Key: f.Key, Value: f.Value.Clone()})
			}
		}
	}
	for _, name := range removed {
		if name == "" {
			continue
		}
		if strings.Contains(name, ".") {
			p, err := codec.ParsePath(name)
			if err != nil {
				return nil, false
			}
			_ = codec.UnsetPath(&out, p)
			continue
		}
		kept := out[:0]
		for _, f := range out {
			if f.Key != name {
				kept = append(kept, f)
			}
		}
		out = kept
	}
	return out, true
}

func cloneSyncDoc(doc core.Document) core.Document {
	if doc == nil {
		return nil
	}
	return doc.Clone()
}

func cloneDocState(st *syncDocState) *syncDocState {
	if st == nil {
		return nil
	}
	cp := *st
	if st.Doc != nil {
		cp.Doc = st.Doc.Clone()
	}
	return &cp
}

func (s *SyncServer) nextDocVersion(cur *syncDocState) uint64 {
	if cur == nil {
		return 1
	}
	return cur.Version + 1
}

// Push applies a batch of client ops with idempotency, OCC, chains and atomic
// group support.
func (s *SyncServer) Push(ctx context.Context, clientID string, scope Scope, req PushRequest) (PushResult, error) {
	if err := ctx.Err(); err != nil {
		return PushResult{}, core.Wrap(core.KindTimeout, err, "push canceled")
	}
	if strings.TrimSpace(clientID) == "" {
		return PushResult{}, syncErr(ErrBadRequest, "push requires clientId")
	}
	if len(req.Ops) == 0 {
		return PushResult{}, syncErr(ErrBadRequest, "push request has no ops")
	}
	if req.Atomic && req.TxnGroupID == "" {
		return PushResult{}, syncErr(ErrBadRequest, "atomic push requires txnGroupID")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowMS()
	trimmed := s.trimLocked(now)
	def, hash, _, err := s.resolveScopeLocked(clientID, scope, true)
	if err != nil {
		if trimmed {
			return PushResult{}, s.saveLocked()
		}
		if se := err.(*SyncError); se.Code == ErrResyncRequired {
			return PushResult{}, se
		}
		return PushResult{}, err
	}
	lim := s.effectiveLimitsLocked()
	if len(req.Ops) > lim.MaxPushOps {
		return PushResult{}, syncErr(ErrBadRequest, "push batch %d exceeds max %d", len(req.Ops), lim.MaxPushOps)
	}
	if req.Atomic && len(req.Ops) > lim.MaxTxnGroupOps {
		return PushResult{}, syncErr(ErrBadRequest, "atomic group %d exceeds max %d", len(req.Ops), lim.MaxTxnGroupOps)
	}
	totalBytes := 0
	for i := range req.Ops {
		op := req.Ops[i]
		if op.OpID == "" || op.Namespace == "" || op.ID == "" {
			return PushResult{}, syncErr(ErrBadRequest, "push op requires opId, namespace and id")
		}
		switch op.Op {
		case OpInsert, OpUpdate, OpReplace, OpDelete:
		default:
			return PushResult{}, syncErr(ErrBadRequest, "invalid push op %q", op.Op)
		}
		if !s.scopeAllowsNamespace(def, op.Namespace) {
			return PushResult{}, syncErr(ErrForbidden, "namespace %s is outside scope %s", op.Namespace, scope.ID)
		}
		if s.cfg.Authorize != nil {
			var authDoc core.Document
			if op.Op == OpInsert || op.Op == OpReplace {
				if d, ok := decodePushDoc(op.Doc); ok {
					authDoc = d
				}
			}
			if aerr := s.cfg.Authorize(ctx, clientID, scope, op.Op, op.Namespace, authDoc); aerr != nil {
				var se *SyncError
				if AsSyncError(aerr, &se) {
					return PushResult{}, se
				}
				return PushResult{}, syncErr(ErrForbidden, "%v", aerr)
			}
		}
		totalBytes += len(op.Doc) + len(op.UpdatedFields) + len(op.ID) + len(op.Namespace) + len(op.OpID) + len(op.BaseVersion) + len(op.PrevOpID) + 8
		for _, f := range op.RemovedFields {
			totalBytes += len(f)
		}
	}
	if totalBytes > lim.MaxPushBytes {
		return PushResult{}, syncErr(ErrPayloadTooLarge, "push payload %d exceeds max %d", totalBytes, lim.MaxPushBytes)
	}
	var res PushResult
	if req.Atomic && req.TxnGroupID != "" {
		res = s.pushGroupLocked(ctx, clientID, scope, def, hash, req, now)
	} else {
		results := make([]OpResult, len(req.Ops))
		tracker := &pushBatchTracker{prev: map[string]OpResult{}, docLast: map[string]lastAppliedDoc{}}
		for i := range req.Ops {
			res := s.applyOneLocked(ctx, clientID, scope, def, req.Ops[i], tracker, "", now)
			results[i] = res
			if res.Status == StatusApplied || res.Status == StatusAppliedMerged {
				s.auditAppliedLocked(clientID, scope, req.Ops[i], res, now)
			}
			tracker.prev[req.Ops[i].OpID] = res
		}
		res = PushResult{Results: results, Checkpoint: s.checkpointTokenLocked(hash, now)}
	}
	if err := s.saveLocked(); err != nil {
		return PushResult{}, err
	}
	s.wakeStreamsLocked()
	return res, nil
}

func (s *SyncServer) effectiveLimitsLocked() HandshakeResponse {
	return s.limits
}

func (s *SyncServer) auditAppliedLocked(clientID string, scope Scope, op PushOp, res OpResult, now int64) {
	key := clientID + "|" + op.OpID
	s.idem[key] = syncIdemEntry{Result: OpResult{OpID: op.OpID, Status: res.Status, Version: res.Version}, AtMS: now}
}

type lastAppliedDoc struct {
	version  string
	origBase string
}

type pushBatchTracker struct {
	prev    map[string]OpResult
	docLast map[string]lastAppliedDoc
}

func (s *SyncServer) conflictResultLocked(op PushOp, typ string, cur *syncDocState, reason string) OpResult {
	info := &ConflictInfo{Type: typ, Reason: reason}
	if cur != nil {
		info.ServerVersion = syncVersion(cur.Version)
		if !cur.Deleted && cur.Doc != nil {
			info.ServerDoc = encodeExtDoc(cur.Doc)
		}
	}
	return OpResult{OpID: op.OpID, Status: StatusConflict, Conflict: info}
}

func (s *SyncServer) recordConflictLocked(clientID string, scope Scope, op PushOp, res OpResult, now int64) {
	if res.Conflict == nil {
		return
	}
	rec := ConflictRecord{
		AtMS: now, ClientID: clientID, ScopeID: scope.ID, OpID: op.OpID,
		Op: string(op.Op), Namespace: op.Namespace, ID: op.ID,
		BaseVersion: op.BaseVersion, ServerVersion: res.Conflict.ServerVersion,
		Type: res.Conflict.Type, Reason: res.Conflict.Reason,
	}
	capN := s.cfg.ConflictAuditCap
	if capN <= 0 {
		capN = 1000
	}
	if len(s.conflicts) >= capN {
		copy(s.conflicts, s.conflicts[len(s.conflicts)-capN+1:])
		s.conflicts = s.conflicts[:capN-1]
	}
	s.conflicts = append(s.conflicts, rec)
}

// ConflictAudit returns a bounded copy of recorded conflict records.
func (s *SyncServer) ConflictAudit() []ConflictRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]ConflictRecord(nil), s.conflicts...)
}

func (s *SyncServer) appendLogLocked(e syncLogEntry) {
	s.seq++
	e.Seq = s.seq
	if e.SchemaVersion == 0 {
		e.SchemaVersion = s.schemaVersionFor(e.Namespace)
	}
	s.log = append(s.log, e)
}

func (s *SyncServer) applyOneLocked(ctx context.Context, clientID string, scope Scope, def Scope, op PushOp, tracker *pushBatchTracker, txnID string, now int64) OpResult {
	idemKey := clientID + "|" + op.OpID
	if prior, ok := s.idem[idemKey]; ok {
		return OpResult{OpID: op.OpID, Status: StatusDuplicate, Version: prior.Result.Version}
	}
	if s.cfg.RejectOp != nil {
		if reason := s.cfg.RejectOp(clientID, op); reason != "" {
			return OpResult{OpID: op.OpID, Status: StatusRejected, Reason: reason}
		}
	}
	effectiveBase := op.BaseVersion
	if op.PrevOpID != "" {
		pr, ok := tracker.prev[op.PrevOpID]
		if !ok {
			if ent, ok2 := s.idem[clientID+"|"+op.PrevOpID]; ok2 {
				pr = ent.Result
				ok = true
			}
		}
		if !ok || (pr.Status != StatusApplied && pr.Status != StatusAppliedMerged && pr.Status != StatusDuplicate) || pr.Version == "" {
			res := OpResult{OpID: op.OpID, Status: StatusConflict, Conflict: &ConflictInfo{Type: "dependency_failed", Reason: "previous op not applied"}}
			s.recordConflictLocked(clientID, scope, op, res, now)
			return res
		}
		effectiveBase = pr.Version
	} else if last, ok := tracker.docLast[syncDocKey(op.Namespace, op.ID)]; ok && op.Op != OpInsert {
		// Same-client/doc batch auto-chain when the client left the op unchained.
		if op.BaseVersion == "" || op.BaseVersion == last.origBase {
			effectiveBase = last.version
		}
	}
	key := syncDocKey(op.Namespace, op.ID)
	cur := s.docs[key]
	live := cur != nil && !cur.Deleted
	currentVersion := ""
	if cur != nil && cur.Version > 0 {
		currentVersion = syncVersion(cur.Version)
	}
	var result OpResult
	switch op.Op {
	case OpInsert:
		doc, ok := decodePushDoc(op.Doc)
		if !ok {
			return OpResult{OpID: op.OpID, Status: StatusRejected, Reason: "bad_request: insert requires a valid document"}
		}
		if _, has := codec.Get(doc, "_id"); !has {
			doc = append(doc, core.Field{Key: "_id", Value: core.Value{Kind: core.KindString, Str: op.ID}})
		}
		if live {
			res := s.conflictResultLocked(op, "duplicate_key", cur, "document already exists")
			s.recordConflictLocked(clientID, scope, op, res, now)
			return res
		}
		if res, bad := s.validateWriteLocked(ctx, clientID, scope, op, doc, cur, currentVersion, ""); bad {
			return res
		}
		if res, bad := s.checkUniqueLocked(clientID, scope, op, doc, now); bad {
			return res
		}
		v := s.nextDocVersion(cur)
		newDoc := doc.Clone()
		ns, id := op.Namespace, op.ID
		var before core.Document
		if cur != nil && !cur.Deleted {
			before = cur.Doc.Clone()
		}
		oldVersion := uint64(0)
		if cur != nil {
			oldVersion = cur.Version
		}
		s.docs[key] = &syncDocState{ID: id, Namespace: ns, Doc: newDoc, Version: v, UpdatedAtMS: now}
		s.appendLogLocked(syncLogEntry{
			Namespace: ns, ID: id, Op: OpInsert, Version: v, BaseVersion: oldVersion,
			Before: before, After: newDoc.Clone(), TxnID: txnID, TimeMS: now,
		})
		result = OpResult{OpID: op.OpID, Status: StatusApplied, Version: syncVersion(v)}
	case OpUpdate, OpReplace, OpDelete:
		if !live {
			res := s.conflictResultLocked(op, "deleted", cur, "document does not exist")
			s.recordConflictLocked(clientID, scope, op, res, now)
			return res
		}
		if effectiveBase == "" || effectiveBase != currentVersion {
			if op.Op != OpDelete && s.policy != ConflictReject {
				if res, handled := s.resolveConflictPolicyLocked(ctx, clientID, scope, op, cur, currentVersion, now); handled {
					result = res
					break
				}
			}
			res := s.conflictResultLocked(op, "version_mismatch", cur, "base version mismatch")
			s.recordConflictLocked(clientID, scope, op, res, now)
			return res
		}
		switch op.Op {
		case OpUpdate:
			newDoc, ok := mergePushUpdate(cur.Doc, op.UpdatedFields, op.RemovedFields)
			if !ok {
				return OpResult{OpID: op.OpID, Status: StatusRejected, Reason: "bad_request: invalid update payload"}
			}
			if res, bad := s.validateWriteLocked(ctx, clientID, scope, op, newDoc, cur, currentVersion, ""); bad {
				return res
			}
			if res, bad := s.checkUniqueLocked(clientID, scope, op, newDoc, now); bad {
				return res
			}
			v := s.nextDocVersion(cur)
			oldDoc := cur.Doc.Clone()
			s.docs[key] = &syncDocState{ID: op.ID, Namespace: op.Namespace, Doc: newDoc.Clone(), Version: v, UpdatedAtMS: now}
			if s.policy == ConflictLWW {
				s.stampLWWAppliedLocked(clientID, op, key, now)
			}
			s.appendLogLocked(syncLogEntry{
				Namespace: op.Namespace, ID: op.ID, Op: OpUpdate, Version: v, BaseVersion: cur.Version,
				Before: oldDoc, After: newDoc.Clone(), UpdatedFields: append([]byte(nil), op.UpdatedFields...),
				RemovedFields: append([]string(nil), op.RemovedFields...), TxnID: txnID, TimeMS: now,
			})
			result = OpResult{OpID: op.OpID, Status: StatusApplied, Version: syncVersion(v)}
		case OpReplace:
			newDoc, ok := decodePushDoc(op.Doc)
			if !ok {
				return OpResult{OpID: op.OpID, Status: StatusRejected, Reason: "bad_request: replace requires a valid document"}
			}
			if _, has := codec.Get(newDoc, "_id"); !has {
				newDoc = append(newDoc, core.Field{Key: "_id", Value: core.Value{Kind: core.KindString, Str: op.ID}})
			}
			if res, bad := s.validateWriteLocked(ctx, clientID, scope, op, newDoc, cur, currentVersion, ""); bad {
				return res
			}
			if res, bad := s.checkUniqueLocked(clientID, scope, op, newDoc, now); bad {
				return res
			}
			v := s.nextDocVersion(cur)
			oldDoc := cur.Doc.Clone()
			s.docs[key] = &syncDocState{ID: op.ID, Namespace: op.Namespace, Doc: newDoc.Clone(), Version: v, UpdatedAtMS: now}
			if s.policy == ConflictLWW {
				s.stampLWWAppliedLocked(clientID, op, key, now)
			}
			s.appendLogLocked(syncLogEntry{
				Namespace: op.Namespace, ID: op.ID, Op: OpReplace, Version: v, BaseVersion: cur.Version,
				Before: oldDoc, After: newDoc.Clone(), TxnID: txnID, TimeMS: now,
			})
			result = OpResult{OpID: op.OpID, Status: StatusApplied, Version: syncVersion(v)}
		case OpDelete:
			v := s.nextDocVersion(cur)
			oldDoc := cur.Doc.Clone()
			s.docs[key] = &syncDocState{ID: op.ID, Namespace: op.Namespace, Deleted: true, Version: v, DeletedAtMS: now, UpdatedAtMS: now}
			s.appendLogLocked(syncLogEntry{
				Namespace: op.Namespace, ID: op.ID, Op: OpDelete, Version: v, BaseVersion: cur.Version,
				Before: oldDoc, Tombstone: true, TxnID: txnID, TimeMS: now,
			})
			result = OpResult{OpID: op.OpID, Status: StatusApplied, Version: syncVersion(v)}
		}
	}
	if result.Status == StatusApplied || result.Status == StatusAppliedMerged {
		s.idem[idemKey] = syncIdemEntry{Result: OpResult{OpID: op.OpID, Status: result.Status, Version: result.Version}, AtMS: now}
		tracker.docLast[key] = lastAppliedDoc{version: result.Version, origBase: op.BaseVersion}
	}
	return result
}

func (s *SyncServer) validateWriteLocked(ctx context.Context, clientID string, scope Scope, op PushOp, doc core.Document, cur *syncDocState, serverVersion, _ string) (OpResult, bool) {
	if s.cfg.ValidateSchema != nil {
		if err := s.cfg.ValidateSchema(ctx, clientID, scope, op, doc, serverVersion); err != nil {
			res := s.conflictResultLocked(op, "schema_outdated", cur, err.Error())
			s.recordConflictLocked(clientID, scope, op, res, s.nowMS())
			return res, true
		}
	}
	return OpResult{}, false
}

func (s *SyncServer) checkUniqueLocked(clientID string, scope Scope, op PushOp, doc core.Document, now int64) (OpResult, bool) {
	constraints := append([]UniqueConstraint(nil), s.cfg.UniqueConstraints[op.Namespace]...)
	constraints = append(constraints, s.cfg.UniqueConstraints["*"]...)
	if len(constraints) == 0 {
		return OpResult{}, false
	}
	for _, c := range constraints {
		vals := make([]core.Value, len(c.Fields))
		allPresent := true
		for i, f := range c.Fields {
			p, err := codec.ParsePath(f)
			if err != nil {
				allPresent = false
				break
			}
			v, ok := codec.GetPath(doc, p)
			if !ok {
				allPresent = false
				break
			}
			vals[i] = v
		}
		if !allPresent {
			continue // sparse unique constraint
		}
		for key, other := range s.docs {
			if other.Namespace != op.Namespace || other.Deleted || other.ID == op.ID {
				continue
			}
			if key != syncDocKey(op.Namespace, other.ID) {
				continue
			}
			match := true
			for i, f := range c.Fields {
				p, err := codec.ParsePath(f)
				if err != nil {
					match = false
					break
				}
				ov, ok := codec.GetPath(other.Doc, p)
				if !ok || !core.EqualBSON(ov, vals[i]) {
					match = false
					break
				}
			}
			if match {
				res := s.conflictResultLocked(op, "duplicate_key", other, fmt.Sprintf("unique constraint %q violated", c.Name))
				s.recordConflictLocked(clientID, scope, op, res, now)
				return res, true
			}
		}
	}
	return OpResult{}, false
}

func (s *SyncServer) resolveConflictPolicyLocked(ctx context.Context, clientID string, scope Scope, op PushOp, cur *syncDocState, currentVersion string, now int64) (OpResult, bool) {
	var merged core.Document
	ok := false
	switch s.policy {
	case ConflictLWW:
		if op.Op == OpDelete {
			return OpResult{}, false
		}
		merged, ok = s.resolveLWWLocked(clientID, op, cur, now)
	case ConflictMergeOps:
		if op.Op == OpDelete {
			return OpResult{}, false
		}
		if op.Op == OpUpdate {
			merged, ok = mergePushUpdate(cur.Doc, op.UpdatedFields, op.RemovedFields)
		} else {
			merged, ok = decodePushDoc(op.Doc)
		}
	case ConflictCRDT:
		if op.Op == OpDelete {
			return OpResult{}, false
		}
		if s.cfg.CRDTSchema == nil {
			if op.Op == OpUpdate {
				merged, ok = mergePushUpdate(cur.Doc, op.UpdatedFields, op.RemovedFields)
			} else {
				merged, ok = decodePushDoc(op.Doc)
			}
		} else {
			var candidate core.Document
			if op.Op == OpUpdate {
				candidate, ok = mergePushUpdate(cur.Doc, op.UpdatedFields, op.RemovedFields)
			} else {
				candidate, ok = decodePushDoc(op.Doc)
			}
			if ok {
				m, err := MergeDoc(s.cfg.CRDTSchema, cur.Doc, candidate)
				if err != nil {
					return OpResult{}, false
				}
				merged = m
			}
		}
	case ConflictWASM:
		if s.cfg.ResolveConflict == nil {
			return OpResult{}, false
		}
		m, resolved, err := s.cfg.ResolveConflict(ctx, clientID, op, cur.Doc.Clone(), currentVersion)
		if err != nil || !resolved {
			return OpResult{}, false
		}
		merged, ok = m, true
	}
	if !ok {
		return OpResult{}, false
	}
	if _, has := codec.Get(merged, "_id"); !has {
		merged = append(merged, core.Field{Key: "_id", Value: core.Value{Kind: core.KindString, Str: op.ID}})
	}
	if res, bad := s.validateWriteLocked(ctx, clientID, scope, op, merged, cur, currentVersion, ""); bad {
		return res, true
	}
	if res, bad := s.checkUniqueLocked(clientID, scope, op, merged, now); bad {
		return res, true
	}
	key := syncDocKey(op.Namespace, op.ID)
	v := s.nextDocVersion(cur)
	oldDoc := cur.Doc.Clone()
	s.docs[key] = &syncDocState{ID: op.ID, Namespace: op.Namespace, Doc: merged.Clone(), Version: v, UpdatedAtMS: now}
	entryOp := OpUpdate
	updated := append([]byte(nil), op.UpdatedFields...)
	removed := append([]string(nil), op.RemovedFields...)
	if op.Op == OpReplace {
		entryOp = OpReplace
		updated = nil
		removed = nil
	}
	s.appendLogLocked(syncLogEntry{
		Namespace: op.Namespace, ID: op.ID, Op: entryOp, Version: v, BaseVersion: cur.Version,
		Before: oldDoc, After: merged.Clone(), UpdatedFields: updated, RemovedFields: removed, TimeMS: now,
	})
	return OpResult{OpID: op.OpID, Status: StatusAppliedMerged, Version: syncVersion(v)}, true
}

func lwwStampGreater(a, b lwwStamp) bool {
	if a.HLC != b.HLC {
		return a.HLC > b.HLC
	}
	return a.ClientID > b.ClientID
}

const hlcMaxSkewMS = int64(5 * 60 * 1000)

func (s *SyncServer) clampClientHLC(clientHLC uint64, now int64) uint64 {
	if clientHLC == 0 {
		return uint64(now)
	}
	// Server-authoritative clamp: never trust a client clock beyond now + skew.
	maxAllowed := uint64(now + hlcMaxSkewMS)
	if clientHLC > maxAllowed {
		return maxAllowed
	}
	return clientHLC
}

func (s *SyncServer) stampLWWAppliedLocked(clientID string, op PushOp, docKey string, now int64) {
	stamps := s.lww[docKey]
	if stamps == nil {
		stamps = map[string]lwwStamp{}
		s.lww[docKey] = stamps
	}
	opStamp := lwwStamp{HLC: s.clampClientHLC(op.HLC, now), ClientID: clientID}
	record := func(name string) {
		if name == "" || name == "_id" {
			return
		}
		if existing, ok := stamps[name]; !ok || lwwStampGreater(opStamp, existing) {
			stamps[name] = opStamp
		}
	}
	switch op.Op {
	case OpUpdate:
		if len(op.UpdatedFields) > 0 {
			if d, ok := decodePushDoc(op.UpdatedFields); ok {
				for _, f := range d {
					record(f.Key)
				}
			}
		}
		for _, f := range op.RemovedFields {
			record(f)
		}
	case OpReplace:
		if d, ok := decodePushDoc(op.Doc); ok {
			for _, f := range d {
				record(f.Key)
			}
		}
	}
}

func (s *SyncServer) resolveLWWLocked(clientID string, op PushOp, cur *syncDocState, now int64) (core.Document, bool) {
	if op.Op == OpDelete {
		return nil, false
	}
	docKey := syncDocKey(op.Namespace, op.ID)
	stamps := s.lww[docKey]
	if stamps == nil {
		stamps = map[string]lwwStamp{}
		s.lww[docKey] = stamps
	}
	opStamp := lwwStamp{HLC: s.clampClientHLC(op.HLC, now), ClientID: clientID}
	out := cur.Doc.Clone()
	setField := func(name string, val core.Value) {
		if strings.Contains(name, ".") {
			if p, err := codec.ParsePath(name); err == nil {
				_ = codec.SetPath(&out, p, val.Clone())
				return
			}
		}
		for i := range out {
			if out[i].Key == name {
				out[i].Value = val.Clone()
				return
			}
		}
		out = append(out, core.Field{Key: name, Value: val.Clone()})
	}
	removeField := func(name string) {
		if strings.Contains(name, ".") {
			if p, err := codec.ParsePath(name); err == nil {
				_ = codec.UnsetPath(&out, p)
				return
			}
		}
		kept := out[:0]
		for _, f := range out {
			if f.Key != name {
				kept = append(kept, f)
			}
		}
		out = kept
	}
	var fields []core.Field
	var removed []string
	if op.Op == OpUpdate {
		if len(op.UpdatedFields) > 0 {
			d, ok := decodePushDoc(op.UpdatedFields)
			if !ok {
				return nil, false
			}
			fields = d
		}
		removed = op.RemovedFields
	} else { // replace
		d, ok := decodePushDoc(op.Doc)
		if !ok {
			return nil, false
		}
		fields = d
	}
	for _, f := range fields {
		if f.Key == "_id" {
			continue
		}
		if existing, ok := stamps[f.Key]; !ok || lwwStampGreater(opStamp, existing) {
			setField(f.Key, f.Value)
			stamps[f.Key] = opStamp
		}
	}
	for _, name := range removed {
		if name == "_id" || name == "" {
			continue
		}
		if existing, ok := stamps[name]; !ok || lwwStampGreater(opStamp, existing) {
			removeField(name)
			stamps[name] = opStamp
		}
	}
	return out, true
}

type syncServerSnapshot struct {
	docs map[string]*syncDocState
	log  []syncLogEntry
	idem map[string]syncIdemEntry
	lww  map[string]map[string]lwwStamp
	seq  uint64
}

func (s *SyncServer) snapshotStateLocked() syncServerSnapshot {
	snap := syncServerSnapshot{
		docs: make(map[string]*syncDocState, len(s.docs)),
		log:  append([]syncLogEntry(nil), s.log...),
		idem: make(map[string]syncIdemEntry, len(s.idem)),
		lww:  make(map[string]map[string]lwwStamp, len(s.lww)),
		seq:  s.seq,
	}
	for k, d := range s.docs {
		snap.docs[k] = cloneDocState(d)
	}
	for k, v := range s.idem {
		snap.idem[k] = v
	}
	for k, fields := range s.lww {
		cp := make(map[string]lwwStamp, len(fields))
		for f, v := range fields {
			cp[f] = v
		}
		snap.lww[k] = cp
	}
	return snap
}

func (s *SyncServer) restoreStateLocked(snap syncServerSnapshot) {
	s.docs = snap.docs
	s.log = snap.log
	s.idem = snap.idem
	s.lww = snap.lww
	s.seq = snap.seq
}

func (s *SyncServer) pushGroupLocked(ctx context.Context, clientID string, scope Scope, def Scope, hash string, req PushRequest, now int64) PushResult {
	allDup := len(req.Ops) > 0
	for i := range req.Ops {
		if _, ok := s.idem[clientID+"|"+req.Ops[i].OpID]; !ok {
			allDup = false
			break
		}
	}
	if allDup {
		results := make([]OpResult, len(req.Ops))
		for i, op := range req.Ops {
			prior := s.idem[clientID+"|"+op.OpID]
			results[i] = OpResult{OpID: op.OpID, Status: StatusDuplicate, Version: prior.Result.Version}
		}
		return PushResult{Results: results, GroupStatus: GroupApplied, Checkpoint: s.checkpointTokenLocked(hash, now)}
	}
	snap := s.snapshotStateLocked()
	results := make([]OpResult, len(req.Ops))
	prev := map[string]OpResult{}
	tracker := &pushBatchTracker{prev: prev, docLast: map[string]lastAppliedDoc{}}
	failedIdx := -1
	rejected := false
	for i := range req.Ops {
		res := s.applyOneLocked(ctx, clientID, scope, def, req.Ops[i], tracker, req.TxnGroupID, now)
		results[i] = res
		prev[req.Ops[i].OpID] = res
		if res.Status == StatusConflict || res.Status == StatusRejected {
			failedIdx = i
			rejected = res.Status == StatusRejected
			break
		}
	}
	if failedIdx >= 0 {
		s.restoreStateLocked(snap)
		failedRes := results[failedIdx]
		for i := range results {
			if i == failedIdx {
				continue
			}
			if rejected {
				results[i] = OpResult{OpID: req.Ops[i].OpID, Status: StatusRejected, Reason: failedRes.Reason}
			} else {
				results[i] = OpResult{OpID: req.Ops[i].OpID, Status: StatusConflict, Conflict: &ConflictInfo{Type: "dependency_failed", Reason: "atomic group rolled back"}}
			}
		}
		gs := GroupConflict
		if rejected {
			gs = GroupRejected
		}
		return PushResult{Results: results, GroupStatus: gs, Checkpoint: s.checkpointTokenLocked(hash, now)}
	}
	return PushResult{Results: results, GroupStatus: GroupApplied, Checkpoint: s.checkpointTokenLocked(hash, now)}
}

// trimLocked enforces oplog/idempotency/tombstone retention based on nowMS.
func (s *SyncServer) trimLocked(now int64) bool {
	changed := false
	// prune idempotency entries beyond retention
	idemCutoff := now - s.cfg.Retention.IdempotencyMS
	for k, ent := range s.idem {
		if ent.AtMS > 0 && ent.AtMS < idemCutoff {
			delete(s.idem, k)
			changed = true
		}
	}
	// prune tombstoned documents beyond tombstone retention
	tombCutoff := now - s.cfg.Retention.TombstoneMS
	for k, st := range s.docs {
		if st.Deleted && st.DeletedAtMS > 0 && st.DeletedAtMS < tombCutoff {
			delete(s.docs, k)
			delete(s.lww, k)
			changed = true
		}
	}
	// prune oplog prefix beyond oplog retention
	opCutoff := now - s.cfg.Retention.OplogMS
	drop := 0
	for drop < len(s.log) && s.log[drop].TimeMS > 0 && s.log[drop].TimeMS < opCutoff {
		if s.log[drop].Seq > s.floorSeq {
			s.floorSeq = s.log[drop].Seq
		}
		drop++
	}
	if drop > 0 {
		s.log = append([]syncLogEntry(nil), s.log[drop:]...)
		changed = true
	}
	// prune expired bootstrap snapshots
	ttl := s.cfg.Retention.OplogMS
	if ttl <= 0 {
		ttl = int64(10 * 60 * 1000)
	}
	for id, snap := range s.bootstraps {
		if snap.CreatedMS > 0 && now-snap.CreatedMS > ttl {
			delete(s.bootstraps, id)
			changed = true
		}
	}
	return changed
}

// TrimRetention enforces retention windows explicitly at nowMS and persists
// state when anything was pruned.
func (s *SyncServer) TrimRetention(nowMS int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	changed := s.trimLocked(nowMS)
	if changed {
		if err := s.saveLocked(); err != nil {
			return true, err
		}
	}
	return changed, nil
}

// --- durable server state (optional StatePath) ---

type syncPersistedDoc struct {
	Namespace   string `json:"ns"`
	ID          string `json:"id"`
	Version     uint64 `json:"version"`
	Deleted     bool   `json:"deleted,omitempty"`
	UpdatedAtMS int64  `json:"updated_at_ms"`
	DeletedAtMS int64  `json:"deleted_at_ms,omitempty"`
	DocJSON     string `json:"doc_json,omitempty"`
}

type syncPersistedLog struct {
	Seq           uint64   `json:"seq"`
	Namespace     string   `json:"ns"`
	ID            string   `json:"id"`
	Op            ChangeOp `json:"op"`
	Version       uint64   `json:"version"`
	BaseVersion   uint64   `json:"base_version,omitempty"`
	BeforeJSON    string   `json:"before_json,omitempty"`
	AfterJSON     string   `json:"after_json,omitempty"`
	UpdatedFields []byte   `json:"updated_fields,omitempty"`
	RemovedFields []string `json:"removed_fields,omitempty"`
	Tombstone     bool     `json:"tombstone,omitempty"`
	TxnID         string   `json:"txn_id,omitempty"`
	SchemaVersion uint32   `json:"schema_version,omitempty"`
	TimeMS        int64    `json:"time_ms,omitempty"`
}

type syncPersistedIdem struct {
	Key    string   `json:"key"`
	Result OpResult `json:"result"`
	AtMS   int64    `json:"at_ms"`
}

type syncStateFile struct {
	Version     int                            `json:"version"`
	ClusterID   string                         `json:"cluster_id"`
	Incarnation uint64                         `json:"incarnation"`
	AuthzEpoch  uint64                         `json:"authz_epoch"`
	Seq         uint64                         `json:"seq"`
	FloorSeq    uint64                         `json:"floor_seq"`
	Docs        []syncPersistedDoc             `json:"docs"`
	Log         []syncPersistedLog             `json:"log"`
	Idem        []syncPersistedIdem            `json:"idempotency"`
	LWW         map[string]map[string]lwwStamp `json:"lww,omitempty"`
}

func (s *SyncServer) loadState() error {
	raw, err := os.ReadFile(s.cfg.StatePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return core.Wrap(core.KindIO, err, "read sync server state")
	}
	var f syncStateFile
	if err := json.Unmarshal(raw, &f); err != nil {
		return core.Wrap(core.KindCorrupt, err, "parse sync server state")
	}
	if f.ClusterID != "" {
		s.clusterID = f.ClusterID
	}
	if f.Incarnation > 0 {
		s.incarnation = f.Incarnation
	}
	if f.AuthzEpoch > 0 {
		s.authzEpoch = f.AuthzEpoch
	}
	s.seq = f.Seq
	s.floorSeq = f.FloorSeq
	for _, d := range f.Docs {
		st := &syncDocState{Namespace: d.Namespace, ID: d.ID, Version: d.Version, Deleted: d.Deleted, UpdatedAtMS: d.UpdatedAtMS, DeletedAtMS: d.DeletedAtMS}
		if d.DocJSON != "" {
			docVal, perr := codec.FromJSON(d.DocJSON)
			if perr != nil {
				return core.Wrap(core.KindCorrupt, perr, "decode persisted sync document")
			}
			st.Doc = docVal
		}
		s.docs[syncDocKey(d.Namespace, d.ID)] = st
	}
	for _, le := range f.Log {
		entry := syncLogEntry{
			Seq: le.Seq, Namespace: le.Namespace, ID: le.ID, Op: le.Op, Version: le.Version,
			BaseVersion: le.BaseVersion, UpdatedFields: le.UpdatedFields, RemovedFields: le.RemovedFields,
			Tombstone: le.Tombstone, TxnID: le.TxnID, SchemaVersion: le.SchemaVersion, TimeMS: le.TimeMS,
		}
		if le.BeforeJSON != "" {
			d, perr := codec.FromJSON(le.BeforeJSON)
			if perr != nil {
				return core.Wrap(core.KindCorrupt, perr, "decode persisted log before image")
			}
			entry.Before = d
		}
		if le.AfterJSON != "" {
			d, perr := codec.FromJSON(le.AfterJSON)
			if perr != nil {
				return core.Wrap(core.KindCorrupt, perr, "decode persisted log after image")
			}
			entry.After = d
		}
		s.log = append(s.log, entry)
	}
	for _, it := range f.Idem {
		s.idem[it.Key] = syncIdemEntry{Result: it.Result, AtMS: it.AtMS}
	}
	if f.LWW != nil {
		s.lww = f.LWW
	}
	return nil
}

func (s *SyncServer) saveLocked() error {
	if s.cfg.StatePath == "" {
		return nil
	}
	f := syncStateFile{
		Version: 1, ClusterID: s.clusterID, Incarnation: s.incarnation, AuthzEpoch: s.authzEpochLocked(),
		Seq: s.seq, FloorSeq: s.floorSeq,
	}
	docKeys := make([]string, 0, len(s.docs))
	for k := range s.docs {
		docKeys = append(docKeys, k)
	}
	sort.Strings(docKeys)
	for _, k := range docKeys {
		d := s.docs[k]
		pd := syncPersistedDoc{
			Namespace: d.Namespace, ID: d.ID, Version: d.Version, Deleted: d.Deleted,
			UpdatedAtMS: d.UpdatedAtMS, DeletedAtMS: d.DeletedAtMS,
		}
		if !d.Deleted && d.Doc != nil {
			if js, err := codec.ToExtendedJSON(d.Doc); err == nil {
				pd.DocJSON = js
			}
		}
		f.Docs = append(f.Docs, pd)
	}
	for _, le := range s.log {
		pl := syncPersistedLog{
			Seq: le.Seq, Namespace: le.Namespace, ID: le.ID, Op: le.Op, Version: le.Version,
			BaseVersion: le.BaseVersion, UpdatedFields: le.UpdatedFields, RemovedFields: le.RemovedFields,
			Tombstone: le.Tombstone, TxnID: le.TxnID, SchemaVersion: le.SchemaVersion, TimeMS: le.TimeMS,
		}
		if le.Before != nil {
			if js, err := codec.ToExtendedJSON(le.Before); err == nil {
				pl.BeforeJSON = js
			}
		}
		if le.After != nil {
			if js, err := codec.ToExtendedJSON(le.After); err == nil {
				pl.AfterJSON = js
			}
		}
		f.Log = append(f.Log, pl)
	}
	idemKeys := make([]string, 0, len(s.idem))
	for k := range s.idem {
		idemKeys = append(idemKeys, k)
	}
	sort.Strings(idemKeys)
	for _, k := range idemKeys {
		ent := s.idem[k]
		f.Idem = append(f.Idem, syncPersistedIdem{Key: k, Result: ent.Result, AtMS: ent.AtMS})
	}
	f.LWW = s.lww
	raw, err := json.Marshal(f)
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode sync server state")
	}
	if err := os.MkdirAll(filepath.Dir(s.cfg.StatePath), 0o755); err != nil {
		return core.Wrap(core.KindIO, err, "create sync state directory")
	}
	tmp := s.cfg.StatePath + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return core.Wrap(core.KindIO, err, "write sync state temp file")
	}
	if err := os.Rename(tmp, s.cfg.StatePath); err != nil {
		_ = os.Remove(tmp)
		return core.Wrap(core.KindIO, err, "publish sync state")
	}
	return nil
}

// wakeStreamsLocked nudges live stream pollers; it never blocks.
func (s *SyncServer) wakeStreamsLocked() {
	for _, sub := range s.streams {
		select {
		case sub.wake <- struct{}{}:
		default:
		}
	}
}

// Stream returns a live batch channel driven by pull-backed wakeups.
func (s *SyncServer) Stream(ctx context.Context, clientID string, scope Scope, checkpoint string) (<-chan ChangeBatch, error) {
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.KindTimeout, err, "stream canceled")
	}
	if strings.TrimSpace(clientID) == "" {
		return nil, syncErr(ErrBadRequest, "stream requires clientId")
	}
	s.mu.Lock()
	s.streamSeq++
	sub := &streamSubscriber{
		id: s.streamSeq, clientID: clientID, scope: scope,
		wake: make(chan struct{}, 1),
	}
	s.streams[sub.id] = sub
	pollMS := s.cfg.StreamPollMS
	s.mu.Unlock()
	out := make(chan ChangeBatch, 4)
	go func() {
		defer close(out)
		defer func() {
			s.mu.Lock()
			delete(s.streams, sub.id)
			s.mu.Unlock()
		}()
		cp := checkpoint
		ticker := time.NewTicker(time.Duration(pollMS) * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-sub.wake:
			case <-ticker.C:
			}
			for {
				batch, err := s.Pull(ctx, clientID, scope, cp, s.cfg.MaxPullChanges, s.cfg.MaxPullBytes)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					select {
					case out <- ChangeBatch{ResyncRequired: true, ResyncReason: "authz_changed"}:
					case <-ctx.Done():
					}
					return
				}
				if len(batch.Changes) == 0 && !batch.ResyncRequired {
					break
				}
				if batch.Checkpoint != "" {
					cp = batch.Checkpoint
				}
				// Never block the stream goroutine on a slow consumer forever.
				select {
				case out <- batch:
				case <-ctx.Done():
					return
				}
				if !batch.HasMore {
					break
				}
			}
		}
	}()
	return out, nil
}

// decodeCheckpoint parses our opaque checkpoint token.
func decodeSyncCheckpointToken(raw string, out *syncCheckpointToken) bool {
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return false
	}
	if err := json.Unmarshal(b, out); err != nil {
		return false
	}
	return out.V == 1
}

func encodeBootstrapToken(t bootstrapToken) string {
	b, _ := json.Marshal(t)
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeBootstrapToken(raw string, out *bootstrapToken) bool {
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return false
	}
	if err := json.Unmarshal(b, out); err != nil {
		return false
	}
	return out.V == 1
}

// scopeHashCompute helpers used by direct scope mode and tests.
func syncComputeScopeHash(scope Scope) string {
	// Stable canonical representation: sorted collection names with filters/fields.
	names := make([]string, 0, len(scope.Collections))
	for n := range scope.Collections {
		names = append(names, n)
	}
	sort.Strings(names)
	var b strings.Builder
	b.WriteString(scope.ID)
	b.WriteString("|")
	for _, n := range names {
		c := scope.Collections[n]
		b.WriteString(n)
		b.WriteString(":")
		b.WriteString(c.Filter)
		b.WriteString(":")
		b.WriteString(strings.Join(c.Fields, ","))
		b.WriteString(";")
	}
	sum := sha256Sum([]byte(b.String()))
	return "sh_" + sum[:16]
}

func scopeHashFor(def Scope) string {
	if def.Hash != "" {
		return def.Hash
	}
	return syncComputeScopeHash(def)
}
