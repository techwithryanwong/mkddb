package edge

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// ConflictDecision is the client's reaction to a push conflict.
type ConflictDecision int

const (
	// ConflictRebase re-applies the operation (and its chain/group unit) on top
	// of the server state with a fresh opId and updated baseVersion.
	ConflictRebase ConflictDecision = iota
	// ConflictSurface leaves the operation in OutboxConflict for the app to
	// resolve and surfaces an ErrConflict error from RunOnce.
	ConflictSurface
)

// ConflictCallback lets the app inspect/modify a conflicting pending op and
// choose between automatic rebase and surfacing the conflict.
type ConflictCallback func(op *PendingOp, info *ConflictInfo) ConflictDecision

// SyncStatus is a snapshot of sync observability counters/state.
type SyncStatus struct {
	Connected     bool
	LastSyncMS    int64
	PulledChanges uint64
	PushedOps     uint64
	Conflicts     uint64
	Rebased       uint64
	Retries       uint64
	Resyncs       uint64
	ResyncReason  string
	LastError     string
}

// SyncLoop is the client-side per-scope sync driver.
//
// Best-practice loop (docs/OFFLINE_SYNC.md §8): pull -> rebase pending local ops
// on top -> push -> apply per-op results -> advance checkpoint -> live stream.
// One loop runs per scope; a single-writer lock prevents concurrent loops from
// multiple tabs/instances writing the same outbox.
type SyncLoop struct {
	Session SyncSession
	Queue   OfflineQueue
	Limits  core.SyncConfig

	// ApplyChanges applies a pulled change batch to the local scope cache; the
	// checkpoint advances only after it returns nil.
	ApplyChanges func(ChangeBatch) error
	// ApplyBootstrap applies one bootstrap snapshot page during resync.
	ApplyBootstrap func(BootstrapPage) error
	// DiscardCache drops the local scope cache before re-bootstrap (pending
	// outbox ops are never discarded).
	DiscardCache func(reason string) error
	// OnConflict is called for push conflicts; nil uses the default policy
	// (auto-rebase version_mismatch/deleted/dependency_failed, surface others).
	OnConflict ConflictCallback
	// OnResync is notified when a pull reports ResyncRequired.
	OnResync func(reason string)
	// Now overrides the wall clock for CreatedAtMS/HLC/status timestamps.
	Now func() int64
	// Interval is the background loop tick interval (default 5s).
	Interval time.Duration
	// BootstrapPageSize overrides the snapshot page size used during resync
	// (0 uses the protocol default of 500).
	BootstrapPageSize int

	mu              sync.Mutex
	status          SyncStatus
	networkDisabled bool
	running         bool
	stopCh          chan struct{}
	triggerCh       chan struct{}
	wg              sync.WaitGroup
	rebaseSeq       uint64
	localSeq        uint64
}

const (
	maxPushRebaseRounds = 4
	maxPullPages        = 100
	maxBootstrapPages   = 1000
)

func (l *SyncLoop) nowMS() int64 {
	if l.Now != nil {
		return l.Now()
	}
	return time.Now().UnixMilli()
}

func (l *SyncLoop) updateStatus(fn func(*SyncStatus)) {
	l.mu.Lock()
	fn(&l.status)
	l.mu.Unlock()
}

// Status returns a copy of the sync observability state.
func (l *SyncLoop) Status() SyncStatus {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.status
}

func (l *SyncLoop) noteErr(err error) {
	if err == nil {
		return
	}
	l.mu.Lock()
	l.status.LastError = err.Error()
	if IsTransientSyncError(err) {
		l.status.Connected = false
	}
	l.mu.Unlock()
}

// SetNetworkEnabled toggles connectivity (disableNetwork-style API for tests
// and user control). Disabling never drops pending outbox entries.
func (l *SyncLoop) SetNetworkEnabled(enabled bool) {
	l.mu.Lock()
	l.networkDisabled = !enabled
	ch := l.triggerCh
	l.mu.Unlock()
	if enabled && ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// NetworkEnabled reports whether network sync operations are enabled.
func (l *SyncLoop) NetworkEnabled() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.networkDisabled
}

func (l *SyncLoop) effectiveLimits() core.SyncConfig {
	def := core.DefaultSyncConfig()
	cfg := l.Limits
	fill := func(dst *int, v int) {
		if *dst <= 0 {
			*dst = v
		}
	}
	fill(&cfg.TombstoneRetentionSecs, def.TombstoneRetentionSecs)
	fill(&cfg.OplogRetentionSecs, def.OplogRetentionSecs)
	fill(&cfg.IdempotencyRetentionSecs, def.IdempotencyRetentionSecs)
	fill(&cfg.ConflictSiblingRetentionSecs, def.ConflictSiblingRetentionSecs)
	fill(&cfg.MaxScopesPerClient, def.MaxScopesPerClient)
	fill(&cfg.MaxCollectionsPerScope, def.MaxCollectionsPerScope)
	fill(&cfg.MaxPushOps, def.MaxPushOps)
	fill(&cfg.MaxPushBytes, def.MaxPushBytes)
	fill(&cfg.MaxPullChanges, def.MaxPullChanges)
	fill(&cfg.MaxPullBytes, def.MaxPullBytes)
	fill(&cfg.MaxFilterDepth, def.MaxFilterDepth)
	fill(&cfg.MaxProjectionFields, def.MaxProjectionFields)
	fill(&cfg.MaxTxnGroupOps, def.MaxTxnGroupOps)
	// Respect tighter server limits learned from the handshake.
	srv := l.Session.ServerLimits()
	tighten := func(dst *int, limit int) {
		if limit > 0 && *dst > limit {
			*dst = limit
		}
	}
	tighten(&cfg.MaxPushOps, srv.MaxPushOps)
	tighten(&cfg.MaxPushBytes, srv.MaxPushBytes)
	tighten(&cfg.MaxPullChanges, srv.MaxPullChanges)
	tighten(&cfg.MaxPullBytes, srv.MaxPullBytes)
	tighten(&cfg.MaxTxnGroupOps, srv.MaxTxnGroupOps)
	return cfg
}

// --- outbox helpers (deliberately operate on OfflineQueue.Ops directly so
// the loop does not depend on offline.go's persistence implementation) ---

func outboxIndex(q *OfflineQueue, opID string) int {
	for i := range q.Ops {
		if q.Ops[i].OpID == opID {
			return i
		}
	}
	return -1
}

func (l *SyncLoop) setOpState(opID string, state OutboxState) {
	if idx := outboxIndex(&l.Queue, opID); idx >= 0 {
		l.Queue.Ops[idx].State = state
	}
}

func (l *SyncLoop) setOpInflight(opID string) {
	idx := outboxIndex(&l.Queue, opID)
	if idx < 0 {
		return
	}
	if l.Queue.Ops[idx].State == OutboxPending {
		l.Queue.Ops[idx].State = OutboxInflight
	}
}

func (l *SyncLoop) trimOp(opID string) {
	out := l.Queue.Ops[:0]
	for i := range l.Queue.Ops {
		if l.Queue.Ops[i].OpID != opID {
			out = append(out, l.Queue.Ops[i])
		}
	}
	for i := len(out); i < len(l.Queue.Ops); i++ {
		l.Queue.Ops[i] = PendingOp{}
	}
	l.Queue.Ops = out
}

func outboxResetInflight(q *OfflineQueue) {
	for i := range q.Ops {
		if q.Ops[i].State == OutboxInflight {
			q.Ops[i].State = OutboxPending
		}
	}
}

// QueueLocal appends a local mutation to the outbox, chaining it after any
// pending operation for the same document (setting prevOpId and keeping the
// chain head's original baseVersion for all linked ops).
func (l *SyncLoop) QueueLocal(op PendingOp) error {
	if op.Namespace == "" || op.ID == "" {
		return &SyncError{Code: ErrBadRequest, Message: "pending op requires namespace and id"}
	}
	switch op.Op {
	case OpInsert, OpUpdate, OpReplace, OpDelete:
	default:
		return &SyncError{Code: ErrBadRequest, Message: fmt.Sprintf("invalid pending op %q", op.Op)}
	}
	sessionClientID, sessionScope := l.Session.Identity()
	l.mu.Lock()
	if op.ClientID == "" {
		op.ClientID = sessionClientID
	}
	if op.ScopeID == "" {
		op.ScopeID = sessionScope.ID
	}
	if op.OpID == "" {
		l.localSeq++
		op.OpID = fmt.Sprintf("local-%s-%d", strconv.FormatInt(l.nowMS(), 36), l.localSeq)
	}
	if op.State == "" {
		op.State = OutboxPending
	}
	if op.CreatedAtMS == 0 {
		op.CreatedAtMS = l.nowMS()
	}
	if op.HLC == 0 {
		op.HLC = uint64(op.CreatedAtMS)
	}
	l.mu.Unlock()
	// Auto-chain to the last pending op for the same document.
	if op.PrevOpID == "" {
		var prev *PendingOp
		for i := range l.Queue.Ops {
			o := &l.Queue.Ops[i]
			if o.Namespace == op.Namespace && o.ID == op.ID && o.ClientID == op.ClientID &&
				o.State != OutboxDone && o.State != OutboxFailed {
				prev = o
			}
		}
		if prev != nil {
			op.PrevOpID = prev.OpID
			// Keep the original chain baseVersion.
			rootBase := prev.BaseVersion
			seen := 0
			cur := prev
			for cur != nil && cur.PrevOpID != "" && seen < len(l.Queue.Ops) {
				idx := outboxIndex(&l.Queue, cur.PrevOpID)
				if idx < 0 {
					break
				}
				cur = &l.Queue.Ops[idx]
				if cur.BaseVersion != "" {
					rootBase = cur.BaseVersion
				}
				seen++
			}
			if rootBase != "" {
				op.BaseVersion = rootBase
			}
		}
	}
	l.Queue.Ops = append(l.Queue.Ops, op)
	return nil
}

func pendingToPush(op PendingOp) PushOp {
	return PushOp{
		OpID:          op.OpID,
		Op:            op.Op,
		Namespace:     op.Namespace,
		ID:            op.ID,
		BaseVersion:   op.BaseVersion,
		PrevOpID:      op.PrevOpID,
		HLC:           op.HLC,
		Doc:           append([]byte(nil), op.Payload...),
		UpdatedFields: append([]byte(nil), op.UpdatedFields...),
		RemovedFields: append([]string(nil), op.RemovedFields...),
	}
}

func pendingOpBytes(op PendingOp) int {
	n := len(op.OpID) + len(op.Namespace) + len(op.ID) + len(op.BaseVersion) + len(op.PrevOpID) + len(op.Payload) + len(op.UpdatedFields) + len(op.TxnGroupID)
	for _, f := range op.RemovedFields {
		n += len(f)
	}
	return n
}

type pushBatch struct {
	req   PushRequest
	opIDs []string
}

func (l *SyncLoop) buildPushBatches(lim core.SyncConfig) ([]pushBatch, error) {
	pendingIdx := make([]int, 0, len(l.Queue.Ops))
	for i := range l.Queue.Ops {
		if l.Queue.Ops[i].State == OutboxPending {
			pendingIdx = append(pendingIdx, i)
		}
	}
	if len(pendingIdx) == 0 {
		return nil, nil
	}
	handled := make(map[int]bool, len(pendingIdx))
	var out []pushBatch
	var curReq PushRequest
	var curIDs []string
	curBytes := 0
	flush := func() {
		if len(curReq.Ops) == 0 {
			return
		}
		out = append(out, pushBatch{req: curReq, opIDs: append([]string(nil), curIDs...)})
		curReq = PushRequest{}
		curIDs = nil
		curBytes = 0
	}
	for _, idx := range pendingIdx {
		if handled[idx] {
			continue
		}
		op := l.Queue.Ops[idx]
		if op.TxnGroupID != "" {
			// Atomic group: all ops with this txnGroupID must travel together.
			var groupIdx []int
			failedMember := false
			for j := range l.Queue.Ops {
				if l.Queue.Ops[j].TxnGroupID != op.TxnGroupID {
					continue
				}
				switch l.Queue.Ops[j].State {
				case OutboxPending, OutboxInflight:
					groupIdx = append(groupIdx, j)
				case OutboxFailed, OutboxConflict:
					failedMember = true
				}
			}
			if failedMember {
				for _, gi := range groupIdx {
					l.Queue.Ops[gi].State = OutboxFailed
				}
				return nil, &SyncError{Code: ErrConflict, Message: fmt.Sprintf("atomic group %s has a failed member", op.TxnGroupID)}
			}
			if len(groupIdx) == 0 {
				continue
			}
			if len(groupIdx) > lim.MaxTxnGroupOps {
				for _, gi := range groupIdx {
					l.Queue.Ops[gi].State = OutboxFailed
				}
				return nil, &SyncError{Code: ErrBadRequest, Message: fmt.Sprintf("atomic group %s has %d ops, max %d", op.TxnGroupID, len(groupIdx), lim.MaxTxnGroupOps)}
			}
			req := PushRequest{TxnGroupID: op.TxnGroupID, Atomic: true}
			ids := make([]string, 0, len(groupIdx))
			bytes := 0
			for _, gi := range groupIdx {
				gop := l.Queue.Ops[gi]
				bytes += pendingOpBytes(gop)
				req.Ops = append(req.Ops, pendingToPush(gop))
				ids = append(ids, gop.OpID)
				handled[gi] = true
			}
			if bytes > lim.MaxPushBytes {
				for _, gi := range groupIdx {
					l.Queue.Ops[gi].State = OutboxFailed
				}
				return nil, &SyncError{Code: ErrPayloadTooLarge, Message: fmt.Sprintf("atomic group %s exceeds max push bytes", op.TxnGroupID)}
			}
			flush()
			out = append(out, pushBatch{req: req, opIDs: ids})
			continue
		}
		b := pendingOpBytes(op)
		if b > lim.MaxPushBytes {
			l.Queue.Ops[idx].State = OutboxFailed
			return nil, &SyncError{Code: ErrPayloadTooLarge, Message: fmt.Sprintf("op %s exceeds max push bytes", op.OpID)}
		}
		if len(curReq.Ops) > 0 && (len(curReq.Ops) >= lim.MaxPushOps || curBytes+b > lim.MaxPushBytes) {
			flush()
		}
		curReq.Ops = append(curReq.Ops, pendingToPush(op))
		curIDs = append(curIDs, op.OpID)
		curBytes += b
		handled[idx] = true
	}
	flush()
	return out, nil
}

// rebasePendingOnPulled updates the baseVersion of pending chains for a
// document touched by a pulled change (pull-then-rebase before push).
func (l *SyncLoop) rebasePendingOnPulled(ns, id, version string) {
	affected := make(map[string]bool)
	for i := range l.Queue.Ops {
		op := &l.Queue.Ops[i]
		if op.Namespace != ns || op.ID != id || op.State == OutboxFailed || op.State == OutboxDone {
			continue
		}
		parentPresent := op.PrevOpID != ""
		if parentPresent {
			if pidx := outboxIndex(&l.Queue, op.PrevOpID); pidx < 0 || l.Queue.Ops[pidx].State == OutboxFailed || l.Queue.Ops[pidx].State == OutboxDone {
				parentPresent = false
			}
		}
		if !parentPresent {
			op.BaseVersion = version
			affected[op.OpID] = true
		}
	}
	for changed := true; changed; {
		changed = false
		for i := range l.Queue.Ops {
			op := &l.Queue.Ops[i]
			if op.Namespace != ns || op.ID != id || affected[op.OpID] {
				continue
			}
			if op.PrevOpID != "" && affected[op.PrevOpID] {
				op.BaseVersion = version
				affected[op.OpID] = true
				changed = true
			}
		}
	}
}

func (l *SyncLoop) applyPullBatch(ctx context.Context, batch ChangeBatch) error {
	if err := ctx.Err(); err != nil {
		return core.Wrap(core.KindTimeout, err, "pull apply canceled")
	}
	if l.ApplyChanges != nil {
		if err := l.ApplyChanges(batch); err != nil {
			return err
		}
	}
	l.updateStatus(func(s *SyncStatus) { s.PulledChanges += uint64(len(batch.Changes)) })
	if batch.Checkpoint != "" {
		l.Session.SetCheckpoint(batch.Checkpoint)
	}
	if n := len(batch.Changes); n > 0 && batch.Changes[n-1].Seq != "" {
		l.Session.SetAckWatermark(batch.Changes[n-1].Seq)
	}
	for _, ch := range batch.Changes {
		if ch.Namespace == "" || ch.ID == "" || ch.Version == "" {
			continue
		}
		l.rebasePendingOnPulled(ch.Namespace, ch.ID, ch.Version)
	}
	return nil
}

func (l *SyncLoop) handleResync(ctx context.Context, reason string) error {
	l.updateStatus(func(s *SyncStatus) {
		s.Resyncs++
		s.ResyncReason = reason
	})
	if l.OnResync != nil {
		l.OnResync(reason)
	}
	if l.DiscardCache != nil {
		if err := l.DiscardCache(reason); err != nil {
			return err
		}
	}
	l.Session.ResetCheckpoint()
	var lastCheckpoint string
	pageToken := ""
	completed := false
	for page := 0; page < maxBootstrapPages; page++ {
		if err := ctx.Err(); err != nil {
			return core.Wrap(core.KindTimeout, err, "bootstrap canceled")
		}
		bp, err := l.Session.BootstrapContext(ctx, pageToken, l.BootstrapPageSize)
		if err != nil {
			return err
		}
		if bp.Checkpoint != "" {
			lastCheckpoint = bp.Checkpoint
		}
		if l.ApplyBootstrap != nil {
			if err := l.ApplyBootstrap(bp); err != nil {
				return err
			}
		}
		l.updateStatus(func(s *SyncStatus) { s.PulledChanges += uint64(len(bp.Docs)) })
		if !bp.HasMore {
			completed = true
			break
		}
		if bp.PageToken == "" {
			return &SyncError{Code: ErrInternal, Message: "bootstrap page missing pageToken"}
		}
		pageToken = bp.PageToken
	}
	if !completed {
		return core.Newf(core.KindOverloaded, "bootstrap exceeded page bound %d", maxBootstrapPages)
	}
	if l.Session.Checkpoint() == "" && lastCheckpoint != "" {
		l.Session.SetCheckpoint(lastCheckpoint)
	}
	return nil
}

func (l *SyncLoop) pullOnce(ctx context.Context) error {
	lim := l.effectiveLimits()
	for pages := 0; ; pages++ {
		if pages >= maxPullPages {
			return core.Newf(core.KindOverloaded, "sync pull exceeded page bound %d", maxPullPages)
		}
		if err := ctx.Err(); err != nil {
			return core.Wrap(core.KindTimeout, err, "sync pull canceled")
		}
		batch, err := l.Session.PullContext(ctx, l.Session.Checkpoint(), lim.MaxPullChanges, lim.MaxPullBytes)
		if err != nil {
			return err
		}
		if batch.ResyncRequired {
			return l.handleResync(ctx, batch.ResyncReason)
		}
		if err := l.applyPullBatch(ctx, batch); err != nil {
			return err
		}
		if !batch.HasMore {
			return nil
		}
	}
}

func (l *SyncLoop) freshOpID(old string, existing map[string]bool) string {
	for {
		l.rebaseSeq++
		cand := old + "-r" + strconv.FormatUint(l.rebaseSeq, 10)
		if !existing[cand] {
			return cand
		}
	}
}

func retryableState(s OutboxState) bool {
	switch s {
	case OutboxPending, OutboxInflight, OutboxConflict:
		return true
	}
	return false
}

// unitForOp returns the outbox indices forming the conflict unit for opID: the
// full dependency chain (root + descendants) and, when non-empty, all ops in
// the same atomic txn group.
func (l *SyncLoop) unitForOp(opID string) []int {
	idx := outboxIndex(&l.Queue, opID)
	if idx < 0 {
		return nil
	}
	op := l.Queue.Ops[idx]
	inUnit := map[string]bool{opID: true}
	if op.TxnGroupID != "" {
		for i := range l.Queue.Ops {
			o := l.Queue.Ops[i]
			if o.TxnGroupID == op.TxnGroupID && retryableState(o.State) {
				inUnit[o.OpID] = true
			}
		}
	}
	// Walk back to the chain root.
	cur := op
	for cur.PrevOpID != "" && !inUnit[cur.PrevOpID] {
		pidx := outboxIndex(&l.Queue, cur.PrevOpID)
		if pidx < 0 || !retryableState(l.Queue.Ops[pidx].State) {
			break
		}
		inUnit[cur.PrevOpID] = true
		cur = l.Queue.Ops[pidx]
	}
	// Walk forward to all transitive descendants.
	for changed := true; changed; {
		changed = false
		for i := range l.Queue.Ops {
			o := l.Queue.Ops[i]
			if o.PrevOpID != "" && inUnit[o.PrevOpID] && !inUnit[o.OpID] && retryableState(o.State) {
				inUnit[o.OpID] = true
				changed = true
			}
		}
	}
	var out []int
	for i := range l.Queue.Ops {
		if inUnit[l.Queue.Ops[i].OpID] && retryableState(l.Queue.Ops[i].State) {
			out = append(out, i)
		}
	}
	return out
}

// rebaseUnit assigns fresh opIds to every op in the unit, remaps prevOpId
// links, and updates baseVersions from the server versions reported in the
// conflict results (children inherit their chain parent's new baseVersion).
func (l *SyncLoop) rebaseUnit(indices []int, versions map[string]string) {
	if len(indices) == 0 {
		return
	}
	type target struct {
		idx   int
		oldID string
	}
	targets := make([]target, 0, len(indices))
	existing := make(map[string]bool, len(l.Queue.Ops))
	for i := range l.Queue.Ops {
		existing[l.Queue.Ops[i].OpID] = true
	}
	newIDs := make(map[string]string, len(indices))
	for _, idx := range indices {
		if idx < 0 || idx >= len(l.Queue.Ops) {
			continue
		}
		old := l.Queue.Ops[idx].OpID
		newID := l.freshOpID(old, existing)
		existing[newID] = true
		newIDs[old] = newID
		targets = append(targets, target{idx: idx, oldID: old})
	}
	for _, t := range targets {
		op := &l.Queue.Ops[t.idx]
		op.OpID = newIDs[t.oldID]
		if op.PrevOpID != "" {
			if nid, ok := newIDs[op.PrevOpID]; ok {
				op.PrevOpID = nid
			}
		}
		op.State = OutboxPending
		op.Retries = 0
	}
	idxByNew := make(map[string]int, len(targets))
	for _, t := range targets {
		idxByNew[newIDs[t.oldID]] = t.idx
	}
	for _, t := range targets {
		op := &l.Queue.Ops[t.idx]
		isRoot := true
		if op.PrevOpID != "" {
			if _, ok := idxByNew[op.PrevOpID]; ok {
				isRoot = false
			}
		}
		if !isRoot {
			continue
		}
		if sv := versions[t.oldID]; sv != "" {
			op.BaseVersion = sv
		} else if sv := versions[op.OpID]; sv != "" {
			op.BaseVersion = sv
		}
	}
	for pass := 0; pass <= len(targets); pass++ {
		changed := false
		for _, t := range targets {
			op := &l.Queue.Ops[t.idx]
			if op.PrevOpID == "" {
				continue
			}
			pidx, ok := idxByNew[op.PrevOpID]
			if !ok {
				continue
			}
			parent := l.Queue.Ops[pidx]
			if parent.BaseVersion != "" && op.BaseVersion != parent.BaseVersion {
				op.BaseVersion = parent.BaseVersion
				changed = true
			}
		}
		if !changed {
			break
		}
	}
}

func defaultConflictDecision(op PushOp, info *ConflictInfo) ConflictDecision {
	if info == nil {
		return ConflictSurface
	}
	switch info.Type {
	case "version_mismatch", "dependency_failed":
		if info.Type == "dependency_failed" || info.ServerVersion != "" || len(info.ServerDoc) > 0 {
			return ConflictRebase
		}
	case "deleted":
		if info.ServerVersion != "" || len(info.ServerDoc) > 0 {
			return ConflictRebase
		}
	case "duplicate_key", "schema_outdated":
		return ConflictSurface
	}
	return ConflictSurface
}

func conflictVersions(req *PushRequest, res *PushResult) map[string]string {
	out := make(map[string]string)
	for i := range res.Results {
		r := res.Results[i]
		if r.Status != StatusConflict || r.Conflict == nil || r.Conflict.ServerVersion == "" {
			continue
		}
		id := r.OpID
		if id == "" && i < len(req.Ops) {
			id = req.Ops[i].OpID
		}
		if id != "" {
			out[id] = r.Conflict.ServerVersion
		}
	}
	return out
}

func copyConflict(c *ConflictInfo) *ConflictInfo {
	if c == nil {
		return nil
	}
	cp := *c
	if c.ServerDoc != nil {
		cp.ServerDoc = append([]byte(nil), c.ServerDoc...)
	}
	return &cp
}

func (l *SyncLoop) applyPushResults(req *PushRequest, res *PushResult) (bool, error) {
	// Atomic group verdicts are handled as a unit before individual results.
	if req.Atomic && req.TxnGroupID != "" {
		switch res.GroupStatus {
		case GroupRejected:
			for i := range req.Ops {
				l.setOpState(req.Ops[i].OpID, OutboxFailed)
			}
			l.updateStatus(func(s *SyncStatus) { s.Conflicts += uint64(len(req.Ops)) })
			reason := ""
			if len(res.Results) > 0 {
				reason = res.Results[0].Reason
			}
			return false, permanentSyncError(reason)
		case GroupConflict:
			info := &ConflictInfo{Type: "version_mismatch", Reason: "atomic group conflict"}
			for i := range res.Results {
				if res.Results[i].Status == StatusConflict && res.Results[i].Conflict != nil {
					info = copyConflict(res.Results[i].Conflict)
					break
				}
			}
			decision := ConflictRebase
			if l.OnConflict != nil {
				if idx := outboxIndex(&l.Queue, req.Ops[0].OpID); idx >= 0 {
					decision = l.OnConflict(&l.Queue.Ops[idx], copyConflict(info))
				}
			}
			if decision == ConflictSurface {
				for i := range req.Ops {
					l.setOpState(req.Ops[i].OpID, OutboxConflict)
				}
				l.updateStatus(func(s *SyncStatus) { s.Conflicts += uint64(len(req.Ops)) })
				return false, &SyncError{Code: ErrConflict, Message: "atomic group conflict: " + info.Type}
			}
			indices := make([]int, 0, len(req.Ops))
			for i := range req.Ops {
				if idx := outboxIndex(&l.Queue, req.Ops[i].OpID); idx >= 0 {
					indices = append(indices, idx)
				}
			}
			versions := conflictVersions(req, res)
			l.rebaseUnit(indices, versions)
			l.updateStatus(func(s *SyncStatus) {
				s.Conflicts++
				s.Rebased += uint64(len(indices))
			})
			return true, nil
		}
	}

	rebased := false
	skipped := make(map[string]bool)
	var lastErr error
	versions := conflictVersions(req, res)
	for i := range req.Ops {
		reqOp := req.Ops[i]
		if skipped[reqOp.OpID] {
			continue
		}
		result := res.Results[i]
		switch result.Status {
		case StatusApplied, StatusAppliedMerged, StatusDuplicate:
			l.trimOp(reqOp.OpID)
			if result.Version != "" {
				l.Session.SetAckWatermark(result.Version)
			}
			l.updateStatus(func(s *SyncStatus) { s.PushedOps++ })
		case StatusRejected:
			l.setOpState(reqOp.OpID, OutboxFailed)
			l.updateStatus(func(s *SyncStatus) { s.Conflicts++ })
			return rebased, permanentSyncError(result.Reason)
		case StatusConflict:
			info := copyConflict(result.Conflict)
			if info == nil {
				info = &ConflictInfo{Type: "unknown", Reason: result.Reason}
			}
			decision := defaultConflictDecision(reqOp, info)
			if l.OnConflict != nil {
				if idx := outboxIndex(&l.Queue, reqOp.OpID); idx >= 0 {
					decision = l.OnConflict(&l.Queue.Ops[idx], info)
				}
			}
			if decision == ConflictSurface {
				l.setOpState(reqOp.OpID, OutboxConflict)
				l.updateStatus(func(s *SyncStatus) { s.Conflicts++ })
				msg := result.Reason
				if msg == "" {
					msg = info.Type
				}
				if lastErr == nil {
					lastErr = &SyncError{Code: ErrConflict, Message: msg}
				}
				continue
			}
			unit := l.unitForOp(reqOp.OpID)
			if len(unit) == 0 {
				continue
			}
			if info.ServerVersion != "" {
				versions[reqOp.OpID] = info.ServerVersion
			}
			for _, idx := range unit {
				skipped[l.Queue.Ops[idx].OpID] = true
			}
			l.rebaseUnit(unit, versions)
			rebased = true
			l.updateStatus(func(s *SyncStatus) {
				s.Conflicts++
				s.Rebased += uint64(len(unit))
			})
		default:
			l.setOpState(reqOp.OpID, OutboxFailed)
			return rebased, &SyncError{Code: ErrInternal, Message: fmt.Sprintf("unknown op status %q", result.Status)}
		}
	}
	return rebased, lastErr
}

func (l *SyncLoop) pushPending(ctx context.Context) error {
	lim := l.effectiveLimits()
	outboxResetInflight(&l.Queue)
	var conflictErr error
	for round := 0; round < maxPushRebaseRounds; round++ {
		if err := ctx.Err(); err != nil {
			return core.Wrap(core.KindTimeout, err, "sync push canceled")
		}
		batches, err := l.buildPushBatches(lim)
		if err != nil {
			return err
		}
		if len(batches) == 0 {
			return conflictErr
		}
		rebasedAny := false
		for _, b := range batches {
			req := b.req
			present := false
			for _, id := range b.opIDs {
				if outboxIndex(&l.Queue, id) >= 0 {
					present = true
					break
				}
			}
			if !present {
				continue
			}
			for _, id := range b.opIDs {
				l.setOpInflight(id)
			}
			res, err := l.Session.PushContext(ctx, req)
			if err != nil {
				for _, id := range b.opIDs {
					if idx := outboxIndex(&l.Queue, id); idx >= 0 && l.Queue.Ops[idx].State == OutboxInflight {
						l.Queue.Ops[idx].State = OutboxPending
						l.Queue.Ops[idx].Retries++
					}
				}
				if IsTransientSyncError(err) {
					l.updateStatus(func(s *SyncStatus) { s.Retries++ })
				}
				return err
			}
			rebased, applyErr := l.applyPushResults(&req, &res)
			if rebased {
				rebasedAny = true
			}
			if applyErr != nil {
				if IsPermanentSyncError(applyErr) {
					return applyErr
				}
				if conflictErr == nil {
					conflictErr = applyErr
				}
			}
		}
		if !rebasedAny {
			return conflictErr
		}
	}
	return core.Newf(core.KindOverloaded, "sync push exceeded %d rebase rounds", maxPushRebaseRounds)
}

// RunOnce executes one pull/rebase/push/checkpoint cycle for the scope.
func (l *SyncLoop) RunOnce(ctx context.Context) error {
	if l == nil {
		return core.Newf(core.KindValidation, "nil sync loop")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return core.Wrap(core.KindTimeout, err, "sync run canceled")
	}
	if !l.NetworkEnabled() {
		l.updateStatus(func(s *SyncStatus) { s.Connected = false })
		return nil
	}
	if l.Session.Transport == nil {
		err := &SyncError{Code: ErrInternal, Message: "sync session has no transport"}
		l.noteErr(err)
		return err
	}
	// Handshake once per session to negotiate protocol and learn limits.
	if !l.Session.HandshakeDone() {
		req := HandshakeRequest{
			ProtocolVersion: 1,
			ClientID:        l.Session.ClientID,
			AppVersion:      "mkdocument-edge/1",
			Capabilities:    []string{"zstd", "sse", "crdt", "bson"},
		}
		if _, err := l.Session.HandshakeContext(ctx, req); err != nil {
			l.noteErr(err)
			return err
		}
	}
	if err := l.pullOnce(ctx); err != nil {
		l.noteErr(err)
		return err
	}
	if err := l.pushPending(ctx); err != nil {
		l.noteErr(err)
		return err
	}
	l.updateStatus(func(s *SyncStatus) {
		s.Connected = true
		s.LastSyncMS = l.nowMS()
		s.LastError = ""
	})
	return nil
}

// OpenStream opens the live change stream at the current checkpoint.
func (l *SyncLoop) OpenStream(ctx context.Context) (<-chan ChangeBatch, error) {
	return l.Session.StreamChanges(ctx, l.Session.Checkpoint())
}

// ConsumeStream applies live-stream batches until ctx is canceled or the
// stream closes. Correctness still falls back to Pull on reconnect/resync.
func (l *SyncLoop) ConsumeStream(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	ch, err := l.OpenStream(ctx)
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			if err := ctx.Err(); err != nil {
				return core.Wrap(core.KindTimeout, err, "sync stream canceled")
			}
			return nil
		case batch, ok := <-ch:
			if !ok {
				return nil
			}
			if batch.ResyncRequired {
				if err := l.handleResync(ctx, batch.ResyncReason); err != nil {
					return err
				}
				continue
			}
			if err := l.applyPullBatch(ctx, batch); err != nil {
				return err
			}
		}
	}
}

// Start runs the background sync loop: periodic ticks plus Trigger() wakes.
func (l *SyncLoop) Start(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	l.mu.Lock()
	if l.running {
		l.mu.Unlock()
		return
	}
	l.running = true
	stopCh := make(chan struct{})
	trigger := make(chan struct{}, 1)
	l.stopCh = stopCh
	l.triggerCh = trigger
	interval := l.Interval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	l.mu.Unlock()
	l.wg.Add(1)
	go func() {
		defer func() {
			l.mu.Lock()
			if l.stopCh == stopCh {
				l.stopCh = nil
				l.triggerCh = nil
				l.running = false
			}
			l.mu.Unlock()
			l.wg.Done()
		}()
		timer := time.NewTimer(interval)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stopCh:
				return
			case <-trigger:
			case <-timer.C:
			}
			wait := interval
			if l.NetworkEnabled() {
				if err := l.RunOnce(ctx); err != nil {
					if IsTransientSyncError(err) {
						status := l.Status()
						wait = BackoffDelay(int(status.Retries)+1, retryAfterSeconds(err), nil)
						if wait < 10*time.Millisecond {
							wait = 10 * time.Millisecond
						}
					}
				}
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(wait)
		}
	}()
}

// Trigger wakes the background loop for an immediate sync attempt.
func (l *SyncLoop) Trigger() {
	l.mu.Lock()
	ch := l.triggerCh
	l.mu.Unlock()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// Stop stops the background loop and waits for it to exit.
func (l *SyncLoop) Stop() {
	l.mu.Lock()
	ch := l.stopCh
	if ch != nil {
		close(ch)
		l.stopCh = nil
	}
	l.triggerCh = nil
	l.running = false
	l.mu.Unlock()
	l.wg.Wait()
}

func retryAfterSeconds(err error) int {
	var se *SyncError
	if errors.As(err, &se) {
		return se.RetryAfterSec
	}
	return 0
}

// IsTransientSyncError reports whether err is retryable with backoff.
func IsTransientSyncError(err error) bool {
	if err == nil {
		return false
	}
	var se *SyncError
	if errors.As(err, &se) {
		switch se.Code {
		case ErrRateLimited, ErrOverloaded, ErrInternal:
			return true
		default:
			return false
		}
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	if core.IsKind(err, core.KindTimeout) || core.IsKind(err, core.KindIO) ||
		core.IsKind(err, core.KindOverloaded) || core.IsKind(err, core.KindLockTimeout) {
		return true
	}
	return true
}

// IsPermanentSyncError reports whether err is a permanent (non-retryable) sync
// protocol error (authz, validation, conflict, payload, schema, device).
func IsPermanentSyncError(err error) bool {
	if err == nil {
		return false
	}
	var se *SyncError
	if errors.As(err, &se) {
		switch se.Code {
		case ErrRateLimited, ErrOverloaded, ErrInternal:
			return false
		default:
			return true
		}
	}
	return false
}

func permanentSyncError(reason string) error {
	lower := strings.ToLower(reason)
	code := ErrBadRequest
	switch {
	case strings.Contains(lower, "unauthorized"):
		code = ErrUnauthorized
	case strings.Contains(lower, "forbidden") || strings.Contains(lower, "not_authorized"):
		code = ErrForbidden
	case strings.Contains(lower, "device_revoked"):
		code = ErrDeviceRevoked
	case strings.Contains(lower, "schema"):
		code = ErrSchemaOutdated
	case strings.Contains(lower, "payload_too_large"):
		code = ErrPayloadTooLarge
	case strings.Contains(lower, "resync"):
		code = ErrResyncRequired
	}
	if reason == "" {
		reason = "operation rejected"
	}
	return &SyncError{Code: code, Message: reason}
}

// BackoffDelay computes the retry delay: exponential 1s -> 5min cap with ±20%
// jitter, or Retry-After when the server supplied one.
func BackoffDelay(retries int, retryAfterSec int, rng *rand.Rand) time.Duration {
	if retryAfterSec > 0 {
		return time.Duration(retryAfterSec) * time.Second
	}
	if retries < 1 {
		retries = 1
	}
	var base time.Duration
	if retries-1 >= 9 {
		base = 5 * time.Minute
	} else {
		base = time.Second << uint(retries-1)
		if base > 5*time.Minute {
			base = 5 * time.Minute
		}
	}
	if rng == nil {
		return base
	}
	jitter := 0.8 + 0.4*rng.Float64()
	return time.Duration(float64(base) * jitter)
}
