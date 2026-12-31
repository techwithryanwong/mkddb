package edge

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
)

// syncCheckpointToken is the opaque pull checkpoint. Clients treat it as
// opaque; the server validates cluster identity, incarnation, authz epoch,
// scope hash and oplog position encoded inside it.
type syncCheckpointToken struct {
	V           int    `json:"v"`
	Seq         uint64 `json:"seq"`
	ClusterID   string `json:"cid,omitempty"`
	Incarnation uint64 `json:"inc,omitempty"`
	AuthzEpoch  uint64 `json:"authz,omitempty"`
	ScopeHash   string `json:"hash,omitempty"`
	TimeMS      int64  `json:"t,omitempty"`
}

func sha256Sum(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func encodeSyncCheckpointToken(cp syncCheckpointToken) string {
	if cp.V == 0 {
		cp.V = 1
	}
	b, _ := json.Marshal(cp)
	return base64.RawURLEncoding.EncodeToString(b)
}

func (s *SyncServer) checkpointTokenLocked(scopeHash string, now int64) string {
	return encodeSyncCheckpointToken(syncCheckpointToken{
		V: 1, Seq: s.seq, ClusterID: s.clusterID, Incarnation: s.incarnation,
		AuthzEpoch: s.authzEpochLocked(), ScopeHash: scopeHash, TimeMS: now,
	})
}

func resyncBatch(reason string) ChangeBatch {
	return ChangeBatch{ResyncRequired: true, ResyncReason: reason}
}

// Pull computes the scope's projected change batch after the checkpoint.
func (s *SyncServer) Pull(ctx context.Context, clientID string, scope Scope, checkpoint string, limit, maxBytes int) (ChangeBatch, error) {
	if err := ctx.Err(); err != nil {
		return ChangeBatch{}, core.Wrap(core.KindTimeout, err, "pull canceled")
	}
	if strings.TrimSpace(clientID) == "" {
		return ChangeBatch{}, syncErr(ErrBadRequest, "pull requires clientId")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowMS()
	trimmed := s.trimLocked(now)
	if trimmed {
		if err := s.saveLocked(); err != nil {
			return ChangeBatch{}, err
		}
	}
	def, hash, stored, rerr := s.resolveScopeLocked(clientID, scope, false)
	if rerr != nil {
		var se *SyncError
		if AsSyncError(rerr, &se) {
			if se.Code == ErrResyncRequired {
				reason := se.Message
				if reason == "" {
					reason = "scope_changed"
				}
				return resyncBatch(reason), nil
			}
			if se.Code == ErrForbidden {
				return ChangeBatch{}, se
			}
		}
		return ChangeBatch{}, rerr
	}
	maxChanges := s.effectiveMaxPullChangesLocked()
	maxBytesLimit := s.effectiveMaxPullBytesLocked()
	if limit <= 0 || limit > maxChanges {
		limit = maxChanges
	}
	if maxBytes <= 0 || maxBytes > maxBytesLimit {
		maxBytes = maxBytesLimit
	}
	fromSeq := uint64(0)
	if checkpoint != "" {
		var cp syncCheckpointToken
		if !decodeSyncCheckpointToken(checkpoint, &cp) {
			return resyncBatch("tombstone_gap"), nil
		}
		if cp.ClusterID != "" && cp.ClusterID != s.clusterID {
			return resyncBatch("server_restored"), nil
		}
		if cp.Incarnation != s.incarnation {
			return resyncBatch("server_restored"), nil
		}
		if cp.AuthzEpoch != s.authzEpochLocked() {
			return resyncBatch("authz_changed"), nil
		}
		if cp.ScopeHash != "" && cp.ScopeHash != hash {
			return resyncBatch("scope_changed"), nil
		}
		if cp.Seq < s.floorSeq {
			return resyncBatch("tombstone_gap"), nil
		}
		if cp.Seq > s.seq {
			return resyncBatch("tombstone_gap"), nil
		}
		fromSeq = cp.Seq
	}
	var projector *directScopeProjector
	if s.cfg.Scopes == nil {
		var perr error
		projector, perr = newDirectScopeProjector(def)
		if perr != nil {
			return ChangeBatch{}, syncErr(ErrBadRequest, "%v", perr)
		}
	}
	changes := make([]Change, 0, 16)
	bytesUsed := 0
	lastScanned := fromSeq
	hasMore := false
	for i := range s.log {
		entry := &s.log[i]
		if entry.Seq <= fromSeq {
			continue
		}
		ch, ok, perr := s.projectLogEntryLocked(clientID, scope, def, hash, stored, projector, entry)
		if perr != nil {
			return ChangeBatch{}, syncErr(ErrInternal, "project change: %v", perr)
		}
		if !ok {
			lastScanned = entry.Seq
			continue
		}
		ch.Seq = strconv.FormatUint(entry.Seq, 10)
		sz := changeByteSize(ch)
		if len(changes) >= limit || (len(changes) > 0 && bytesUsed+sz > maxBytes) {
			hasMore = true
			break
		}
		changes = append(changes, ch)
		bytesUsed += sz
		lastScanned = entry.Seq
	}
	cp := encodeSyncCheckpointToken(syncCheckpointToken{
		V: 1, Seq: lastScanned, ClusterID: s.clusterID, Incarnation: s.incarnation,
		AuthzEpoch: s.authzEpochLocked(), ScopeHash: hash, TimeMS: now,
	})
	return ChangeBatch{Changes: changes, Checkpoint: cp, HasMore: hasMore}, nil
}

func changeByteSize(ch Change) int {
	return len(ch.Doc) + len(ch.UpdatedFields) + len(ch.ID) + len(ch.Namespace) + len(ch.Version) + len(ch.BaseVersion) + len(ch.TxnID) + len(ch.Seq) + 32
}

func projectScopeDoc(def Scope, fields []string, d core.Document) (core.Document, error) {
	if len(fields) == 0 {
		return d.Clone(), nil
	}
	selection := make(map[string]int, len(fields))
	for _, f := range fields {
		selection[f] = 1
	}
	raw, err := json.Marshal(selection)
	if err != nil {
		return nil, err
	}
	proj, err := doc.ParseProjection(string(raw))
	if err != nil {
		return nil, err
	}
	return proj.Apply(d)
}

func filterDeltaFields(raw []byte, fields []string, removed []string) ([]byte, []string) {
	if len(raw) == 0 {
		return nil, nil
	}
	d, err := codec.FromJSON(string(raw))
	if err != nil {
		return append([]byte(nil), raw...), removed
	}
	if len(fields) > 0 {
		allowed := make(map[string]bool, len(fields))
		for _, f := range fields {
			allowed[f] = true
		}
		kept := make(core.Document, 0, len(d))
		for _, f := range d {
			if allowed[f.Key] {
				kept = append(kept, f)
			}
		}
		d = kept
		keptRemoved := make([]string, 0, len(removed))
		for _, r := range removed {
			if allowed[r] {
				keptRemoved = append(keptRemoved, r)
			}
		}
		removed = keptRemoved
	}
	if len(d) == 0 {
		return nil, removed
	}
	js, err := codec.ToExtendedJSON(d)
	if err != nil {
		return append([]byte(nil), raw...), removed
	}
	return []byte(js), removed
}

func (s *SyncServer) projectLogEntryLocked(clientID string, scope Scope, def Scope, scopeHash string, stored bool, projector *directScopeProjector, entry *syncLogEntry) (Change, bool, error) {
	if s.cfg.Scopes != nil && stored {
		if _, ok := def.Collections[entry.Namespace]; !ok {
			return Change{}, false, nil
		}
		shell := Change{Op: entry.Op, Namespace: entry.Namespace, ID: entry.ID}
		matches, err := s.cfg.Scopes.Evaluate(entry.Namespace, shell, cloneSyncDoc(entry.Before), cloneSyncDoc(entry.After))
		if err != nil {
			return Change{}, false, err
		}
		for _, m := range matches {
			if m.ClientID != clientID || m.ScopeID != scope.ID || m.ScopeHash != scopeHash {
				continue
			}
			ev := m.Change
			ch := Change{
				Seq: strconv.FormatUint(entry.Seq, 10), Op: ev.Op, Namespace: entry.Namespace, ID: entry.ID,
				Version: syncVersion(entry.Version), BaseVersion: syncVersion(entry.BaseVersion),
				Tombstone: ev.Tombstone, TxnID: entry.TxnID, SchemaVersion: entry.SchemaVersion,
			}
			if ch.SchemaVersion == 0 {
				ch.SchemaVersion = s.schemaVersionFor(entry.Namespace)
			}
			if ev.Op == OpScopeExit && entry.Op == OpDelete {
				ch.Op = OpDelete
			}
			if len(ev.Doc) > 0 {
				d, derr := codec.DecodeBSON(ev.Doc)
				if derr != nil {
					return Change{}, false, derr
				}
				ch.Doc = encodeExtDoc(d)
			}
			if entry.Op == OpUpdate && ch.Op == OpUpdate {
				fields := []string(nil)
				if sc, ok := def.Collections[entry.Namespace]; ok {
					fields = sc.Fields
				}
				upd, removed := filterDeltaFields(entry.UpdatedFields, fields, append([]string(nil), entry.RemovedFields...))
				ch.UpdatedFields = upd
				ch.RemovedFields = removed
			}
			return ch, true, nil
		}
		return Change{}, false, nil
	}
	if projector != nil {
		pc, hasPC := projector.collections[entry.Namespace]
		if !hasPC && len(def.Collections) > 0 {
			return Change{}, false, nil
		}
		was := false
		nowIn := false
		if entry.Before != nil {
			if !hasPC || pc.filter == nil {
				was = true
			} else {
				v, err := pc.filter.Match(entry.Before)
				if err != nil {
					return Change{}, false, err
				}
				was = v
			}
		}
		if entry.After != nil {
			if !hasPC || pc.filter == nil {
				nowIn = true
			} else {
				v, err := pc.filter.Match(entry.After)
				if err != nil {
					return Change{}, false, err
				}
				nowIn = v
			}
		}
		if !was && !nowIn {
			return Change{}, false, nil
		}
		ch := Change{
			Seq: strconv.FormatUint(entry.Seq, 10), Namespace: entry.Namespace, ID: entry.ID,
			Version: syncVersion(entry.Version), BaseVersion: syncVersion(entry.BaseVersion),
			TxnID: entry.TxnID, SchemaVersion: entry.SchemaVersion,
		}
		if ch.SchemaVersion == 0 {
			ch.SchemaVersion = s.schemaVersionFor(entry.Namespace)
		}
		switch {
		case !nowIn:
			if entry.Op == OpDelete {
				ch.Op = OpDelete
			} else {
				ch.Op = OpScopeExit
			}
			ch.Tombstone = true
		case !was:
			ch.Op = OpInsert
			ch.BaseVersion = ""
		default:
			ch.Op = entry.Op
		}
		if nowIn && entry.After != nil {
			var fields []string
			if hasPC {
				fields = pc.fields
			}
			projDoc, perr := projectScopeDoc(def, fields, entry.After)
			if perr != nil {
				return Change{}, false, perr
			}
			ch.Doc = encodeExtDoc(projDoc)
			if ch.Op == OpUpdate && entry.Op == OpUpdate {
				upd, removed := filterDeltaFields(entry.UpdatedFields, fields, append([]string(nil), entry.RemovedFields...))
				ch.UpdatedFields = upd
				ch.RemovedFields = removed
			}
			if ch.Op == OpReplace || ch.Op == OpInsert {
				ch.UpdatedFields = nil
				ch.RemovedFields = nil
			}
		}
		return ch, true, nil
	}
	return Change{}, false, syncErr(ErrInternal, "no scope projector")
}

// --- direct scope projection (when no persisted ScopeEngine is supplied) ---

type directCollection struct {
	filter *doc.Filter
	fields []string
}

type directScopeProjector struct {
	collections map[string]directCollection
}

func newDirectScopeProjector(def Scope) (*directScopeProjector, error) {
	p := &directScopeProjector{collections: map[string]directCollection{}}
	for name, sc := range def.Collections {
		dc := directCollection{fields: append([]string(nil), sc.Fields...)}
		if strings.TrimSpace(sc.Filter) != "" {
			f, err := doc.ParseFilter(sc.Filter)
			if err != nil {
				return nil, err
			}
			dc.filter = f
		}
		p.collections[name] = dc
	}
	return p, nil
}

func (p *directScopeProjector) allows(ns string) bool {
	if len(p.collections) == 0 {
		return true
	}
	_, ok := p.collections[ns]
	return ok
}

// projectSnapshotDoc projects a live document for bootstrap.
func (s *SyncServer) projectSnapshotDocLocked(clientID string, scope Scope, def Scope, hash string, stored bool, projector *directScopeProjector, ns string, st *syncDocState) (core.Document, bool, error) {
	if st.Deleted || st.Doc == nil {
		return nil, false, nil
	}
	if s.cfg.Scopes != nil && stored {
		if _, ok := def.Collections[ns]; !ok {
			return nil, false, nil
		}
		matches, err := s.cfg.Scopes.Evaluate(ns, Change{Op: OpInsert, Namespace: ns, ID: st.ID}, nil, st.Doc.Clone())
		if err != nil {
			return nil, false, err
		}
		for _, m := range matches {
			if m.ClientID == clientID && m.ScopeID == scope.ID && m.ScopeHash == hash && len(m.Change.Doc) > 0 {
				d, derr := codec.DecodeBSON(m.Change.Doc)
				if derr != nil {
					return nil, false, derr
				}
				return d, true, nil
			}
		}
		return nil, false, nil
	}
	pc, ok := projector.collections[ns]
	if !ok && len(def.Collections) > 0 {
		return nil, false, nil
	}
	if pc.filter != nil {
		v, err := pc.filter.Match(st.Doc)
		if err != nil {
			return nil, false, err
		}
		if !v {
			return nil, false, nil
		}
	}
	if len(pc.fields) > 0 {
		d, err := projectScopeDoc(def, pc.fields, st.Doc)
		if err != nil {
			return nil, false, err
		}
		return d, true, nil
	}
	return st.Doc.Clone(), true, nil
}

// Bootstrap returns a page of initial snapshot sync at a frozen checkpoint.
func (s *SyncServer) Bootstrap(ctx context.Context, clientID string, scope Scope, pageToken string, pageSize int) (BootstrapPage, error) {
	if err := ctx.Err(); err != nil {
		return BootstrapPage{}, core.Wrap(core.KindTimeout, err, "bootstrap canceled")
	}
	if strings.TrimSpace(clientID) == "" {
		return BootstrapPage{}, syncErr(ErrBadRequest, "bootstrap requires clientId")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowMS()
	trimmed := s.trimLocked(now)
	if trimmed {
		if err := s.saveLocked(); err != nil {
			return BootstrapPage{}, err
		}
	}
	def, hash, stored, rerr := s.resolveScopeLocked(clientID, scope, false)
	if rerr != nil {
		var se *SyncError
		if AsSyncError(rerr, &se) {
			if se.Code == ErrResyncRequired {
				return BootstrapPage{}, se
			}
			return BootstrapPage{}, se
		}
		return BootstrapPage{}, rerr
	}
	var projector *directScopeProjector
	if s.cfg.Scopes == nil {
		var perr error
		projector, perr = newDirectScopeProjector(def)
		if perr != nil {
			return BootstrapPage{}, syncErr(ErrBadRequest, "%v", perr)
		}
	}
	maxPage := s.cfg.MaxBootstrapDocs
	if maxPage <= 0 {
		maxPage = 1000
	}
	if pageSize <= 0 {
		pageSize = 500
	}
	if pageSize > maxPage {
		pageSize = maxPage
	}
	maxBytes := s.effectiveMaxPullBytesLocked()
	offset := 0
	var snap *bootstrapSnapshot
	if pageToken == "" {
		cpSeq := s.seq
		type bootPending struct {
			ns   string
			id   string
			data []byte
		}
		var collected []bootPending
		docKeys := make([]string, 0, len(s.docs))
		for k := range s.docs {
			docKeys = append(docKeys, k)
		}
		sort.Strings(docKeys)
		for _, k := range docKeys {
			st := s.docs[k]
			proj, ok, perr := s.projectSnapshotDocLocked(clientID, scope, def, hash, stored, projector, st.Namespace, st)
			if perr != nil {
				return BootstrapPage{}, syncErr(ErrInternal, "project bootstrap document: %v", perr)
			}
			if !ok {
				continue
			}
			collected = append(collected, bootPending{ns: st.Namespace, id: st.ID, data: encodeExtDoc(proj)})
		}
		sort.Slice(collected, func(i, j int) bool {
			if collected[i].ns != collected[j].ns {
				return collected[i].ns < collected[j].ns
			}
			return collected[i].id < collected[j].id
		})
		docs := make([][]byte, len(collected))
		for i := range collected {
			docs[i] = collected[i].data
		}
		cp := encodeSyncCheckpointToken(syncCheckpointToken{
			V: 1, Seq: cpSeq, ClusterID: s.clusterID, Incarnation: s.incarnation,
			AuthzEpoch: s.authzEpochLocked(), ScopeHash: hash, TimeMS: now,
		})
		s.bootSeq++
		id := fmt.Sprintf("bs-%d-%d", s.bootSeq, cpSeq)
		snap = &bootstrapSnapshot{ID: id, Checkpoint: cp, ScopeHash: hash, Docs: docs, CreatedMS: now}
		s.bootstraps[id] = snap
		// Bound live bootstrap snapshots.
		const maxSnapshots = 64
		if len(s.bootstraps) > maxSnapshots {
			ids := make([]string, 0, len(s.bootstraps))
			for k := range s.bootstraps {
				ids = append(ids, k)
			}
			sort.Slice(ids, func(i, j int) bool {
				return s.bootstraps[ids[i]].CreatedMS < s.bootstraps[ids[j]].CreatedMS
			})
			for len(s.bootstraps) > maxSnapshots && len(ids) > 0 {
				delete(s.bootstraps, ids[0])
				ids = ids[1:]
			}
		}
	} else {
		var tok bootstrapToken
		if !decodeBootstrapToken(pageToken, &tok) {
			return BootstrapPage{}, syncErr(ErrBadRequest, "invalid or expired bootstrap token")
		}
		snap = s.bootstraps[tok.SnapshotID]
		if snap == nil || tok.Checkpoint != snap.Checkpoint || tok.ScopeHash != hash || snap.ScopeHash != hash {
			return BootstrapPage{}, syncErr(ErrBadRequest, "invalid or expired bootstrap token")
		}
		offset = tok.Offset
		if offset < 0 || offset > len(snap.Docs) {
			return BootstrapPage{}, syncErr(ErrBadRequest, "bootstrap offset out of range")
		}
	}
	total := len(snap.Docs)
	end := offset
	bytesUsed := 0
	for end < total && end-offset < pageSize {
		sz := len(snap.Docs[end])
		if end > offset && bytesUsed+sz > maxBytes {
			break
		}
		bytesUsed += sz
		end++
	}
	page := BootstrapPage{
		Docs:       append([][]byte(nil), snap.Docs[offset:end]...),
		Checkpoint: snap.Checkpoint,
		HasMore:    end < total,
		DocsDone:   uint64(end),
		DocsTotal:  uint64(total),
	}
	if page.HasMore {
		page.PageToken = encodeBootstrapToken(bootstrapToken{V: 1, SnapshotID: snap.ID, Offset: end, Checkpoint: snap.Checkpoint, ScopeHash: snap.ScopeHash})
	} else {
		delete(s.bootstraps, snap.ID)
	}
	return page, nil
}
