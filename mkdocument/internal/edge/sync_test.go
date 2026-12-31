package edge_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/edge"
)

// --- deterministic in-memory sync protocol v1 server + transport ---

type fakeDoc struct {
	version int64
	deleted bool
	doc     core.Document
}

type fakeChange struct {
	seq    int64
	change edge.Change
}

type fakeServer struct {
	mu sync.Mutex

	docs       map[string]fakeDoc // namespace + "\x00" + id
	oplog      []fakeChange
	logPos     int64
	idem       map[string]edge.OpResult // clientID + "|" + opID
	applyCount map[string]int
	reject     map[string]string

	handshakeResp edge.HandshakeResponse
	handshakeErr  error
	dropNextPush  bool
	nextResync    string

	bootstrapActive bool
	bootstrapDocs   [][]byte
	bootstrapCP     string

	streamChan chan edge.ChangeBatch
	streamErr  error

	handshakeCalls int
	bootstrapCalls int
	pullCalls      int
	pushCalls      int
	streamCalls    int
	pushRequests   []edge.PushRequest
	applyAttempts  int
}

func newFakeServer() *fakeServer {
	return &fakeServer{
		docs:       make(map[string]fakeDoc),
		idem:       make(map[string]edge.OpResult),
		applyCount: make(map[string]int),
		reject:     make(map[string]string),
		handshakeResp: edge.HandshakeResponse{
			ProtocolVersion:            1,
			MinSupportedClientProtocol: 1,
			ClusterID:                  "cluster-test",
			Incarnation:                1,
			AuthzEpoch:                 1,
			MaxPushOps:                 256,
			MaxPushBytes:               1 << 20,
			MaxPullChanges:             1000,
			MaxPullBytes:               2 << 20,
			MaxTxnGroupOps:             100,
		},
	}
}

func fakeKey(ns, id string) string { return ns + "\x00" + id }

func (s *fakeServer) seed(ns, id string, version int64, doc core.Document) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.docs[fakeKey(ns, id)] = fakeDoc{version: version, doc: doc.Clone()}
}

func (s *fakeServer) doc(ns, id string) (core.Document, int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.docs[fakeKey(ns, id)]
	if !ok || d.deleted {
		return nil, 0, false
	}
	return d.doc.Clone(), d.version, true
}

func versionStr(n int64) string { return fmt.Sprintf("v%d", n) }

func (s *fakeServer) Handshake(ctx context.Context, clientID string, req edge.HandshakeRequest) (edge.HandshakeResponse, error) {
	if err := ctx.Err(); err != nil {
		return edge.HandshakeResponse{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handshakeCalls++
	if s.handshakeErr != nil {
		return edge.HandshakeResponse{}, s.handshakeErr
	}
	resp := s.handshakeResp
	if resp.ProtocolVersion == 0 {
		resp.ProtocolVersion = 1
		resp.MinSupportedClientProtocol = 1
	}
	return resp, nil
}

func (s *fakeServer) Bootstrap(ctx context.Context, clientID string, scope edge.Scope, pageToken string, pageSize int) (edge.BootstrapPage, error) {
	if err := ctx.Err(); err != nil {
		return edge.BootstrapPage{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bootstrapCalls++
	if pageSize <= 0 {
		pageSize = 500
	}
	offset := 0
	if pageToken != "" {
		var tokOff, tokCP int64
		if _, err := fmt.Sscanf(pageToken, "p:%d:%d", &tokOff, &tokCP); err != nil || !s.bootstrapActive {
			return edge.BootstrapPage{}, &edge.SyncError{Code: edge.ErrBadRequest, Message: "invalid or expired bootstrap token"}
		}
		offset = int(tokOff)
	} else {
		keys := make([]string, 0, len(s.docs))
		for k, d := range s.docs {
			if !d.deleted {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		docs := make([][]byte, 0, len(keys))
		for _, k := range keys {
			raw, err := codec.ToExtendedJSON(s.docs[k].doc)
			if err != nil {
				return edge.BootstrapPage{}, err
			}
			docs = append(docs, []byte(raw))
		}
		s.bootstrapDocs = docs
		s.bootstrapCP = strconv.FormatInt(s.logPos, 10)
		s.bootstrapActive = true
	}
	total := len(s.bootstrapDocs)
	if offset < 0 || offset > total {
		return edge.BootstrapPage{}, &edge.SyncError{Code: edge.ErrBadRequest, Message: "bootstrap offset out of range"}
	}
	end := min(offset+pageSize, total)
	page := edge.BootstrapPage{
		Docs:       append([][]byte(nil), s.bootstrapDocs[offset:end]...),
		Checkpoint: s.bootstrapCP,
		HasMore:    end < total,
		DocsDone:   uint64(end),
		DocsTotal:  uint64(total),
	}
	if page.HasMore {
		cp, _ := strconv.ParseInt(s.bootstrapCP, 10, 64)
		page.PageToken = fmt.Sprintf("p:%d:%d", end, cp)
	} else {
		s.bootstrapActive = false
	}
	return page, nil
}

func (s *fakeServer) Pull(ctx context.Context, clientID string, scope edge.Scope, checkpoint string, limit, maxBytes int) (edge.ChangeBatch, error) {
	if err := ctx.Err(); err != nil {
		return edge.ChangeBatch{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pullCalls++
	if s.nextResync != "" {
		reason := s.nextResync
		s.nextResync = ""
		return edge.ChangeBatch{ResyncRequired: true, ResyncReason: reason}, nil
	}
	from := int64(0)
	if checkpoint != "" {
		v, err := strconv.ParseInt(checkpoint, 10, 64)
		if err != nil || v < 0 {
			return edge.ChangeBatch{ResyncRequired: true, ResyncReason: "tombstone_gap"}, nil
		}
		from = v
	}
	if limit <= 0 {
		limit = 1000
	}
	pos := from
	bytesUsed := 0
	batch := edge.ChangeBatch{Checkpoint: strconv.FormatInt(from, 10)}
	for _, ch := range s.oplog {
		if ch.seq <= from {
			continue
		}
		size := len(ch.change.Doc) + len(ch.change.UpdatedFields) + len(ch.change.ID) + len(ch.change.Namespace) + 32
		if len(batch.Changes) >= limit || (bytesUsed+size > maxBytes && len(batch.Changes) > 0) {
			batch.HasMore = true
			break
		}
		batch.Changes = append(batch.Changes, ch.change)
		bytesUsed += size
		pos = ch.seq
	}
	batch.Checkpoint = strconv.FormatInt(pos, 10)
	return batch, nil
}

func (s *fakeServer) Stream(ctx context.Context, clientID string, scope edge.Scope, checkpoint string) (<-chan edge.ChangeBatch, error) {
	s.mu.Lock()
	s.streamCalls++
	ch := s.streamChan
	err := s.streamErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if ch != nil {
		return ch, nil
	}
	out := make(chan edge.ChangeBatch)
	close(out)
	return out, nil
}

func (s *fakeServer) Push(ctx context.Context, clientID string, scope edge.Scope, req edge.PushRequest) (edge.PushResult, error) {
	if err := ctx.Err(); err != nil {
		return edge.PushResult{}, err
	}
	s.mu.Lock()
	s.pushCalls++
	s.pushRequests = append(s.pushRequests, req)
	res := s.pushLocked(clientID, req)
	drop := s.dropNextPush
	if drop {
		s.dropNextPush = false
	}
	s.mu.Unlock()
	if drop {
		return edge.PushResult{}, &edge.SyncError{Code: edge.ErrInternal, Message: "simulated lost push response"}
	}
	return res, nil
}

func cloneDocs(in map[string]fakeDoc) map[string]fakeDoc {
	out := make(map[string]fakeDoc, len(in))
	for k, v := range in {
		cp := v
		if v.doc != nil {
			cp.doc = v.doc.Clone()
		}
		out[k] = cp
	}
	return out
}

func parseDoc(raw []byte) (core.Document, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	d, err := codec.FromJSON(string(raw))
	if err != nil {
		return nil, false
	}
	return d, true
}

func mergeFakeDocument(base core.Document, updated []byte, removed []string) (core.Document, bool) {
	out := base.Clone()
	if len(updated) > 0 {
		u, ok := parseDoc(updated)
		if !ok {
			return nil, false
		}
		for _, f := range u {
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
	if len(removed) > 0 {
		drop := make(map[string]bool, len(removed))
		for _, f := range removed {
			drop[f] = true
		}
		kept := out[:0]
		for _, f := range out {
			if !drop[f.Key] {
				kept = append(kept, f)
			}
		}
		out = kept
	}
	return out, true
}

func (s *fakeServer) conflictResult(op edge.PushOp, typ string, cur *fakeDoc, reason string) edge.OpResult {
	info := &edge.ConflictInfo{Type: typ, Reason: reason}
	if cur != nil {
		info.ServerVersion = versionStr(cur.version)
		if !cur.deleted && cur.doc != nil {
			if raw, err := codec.ToExtendedJSON(cur.doc); err == nil {
				info.ServerDoc = []byte(raw)
			}
		}
	}
	return edge.OpResult{OpID: op.OpID, Status: edge.StatusConflict, Conflict: info}
}

func (s *fakeServer) applyOneLocked(docs map[string]fakeDoc, logPos *int64, log *[]fakeChange, idem map[string]edge.OpResult, clientID string, op edge.PushOp, prev map[string]edge.OpResult, txnID string) edge.OpResult {
	idemKey := clientID + "|" + op.OpID
	if prior, ok := idem[idemKey]; ok {
		return edge.OpResult{OpID: op.OpID, Status: edge.StatusDuplicate, Version: prior.Version}
	}
	if reason, ok := s.reject[op.OpID]; ok {
		return edge.OpResult{OpID: op.OpID, Status: edge.StatusRejected, Reason: reason}
	}
	s.applyAttempts++
	key := fakeKey(op.Namespace, op.ID)
	cur, exists := docs[key]
	live := exists && !cur.deleted
	effectiveBase := op.BaseVersion
	if op.PrevOpID != "" {
		pr, ok := prev[op.PrevOpID]
		if !ok {
			pr, ok = idem[clientID+"|"+op.PrevOpID]
		}
		if !ok {
			pr, ok = s.idem[clientID+"|"+op.PrevOpID]
		}
		if !ok || (pr.Status != edge.StatusApplied && pr.Status != edge.StatusAppliedMerged && pr.Status != edge.StatusDuplicate) || pr.Version == "" {
			return edge.OpResult{OpID: op.OpID, Status: edge.StatusConflict, Conflict: &edge.ConflictInfo{Type: "dependency_failed", Reason: "previous op not applied"}}
		}
		effectiveBase = pr.Version
	}
	emit := func(opKind edge.ChangeOp, version int64, base string, docJSON, updated []byte, removed []string, tombstone bool) {
		*logPos++
		seq := *logPos
		*log = append(*log, fakeChange{seq: seq, change: edge.Change{
			Seq:           strconv.FormatInt(seq, 10),
			Op:            opKind,
			Namespace:     op.Namespace,
			ID:            op.ID,
			Version:       versionStr(version),
			BaseVersion:   base,
			Doc:           docJSON,
			UpdatedFields: updated,
			RemovedFields: removed,
			Tombstone:     tombstone,
			TxnID:         txnID,
			SchemaVersion: 1,
		}})
	}
	applied := func(version string) edge.OpResult {
		res := edge.OpResult{OpID: op.OpID, Status: edge.StatusApplied, Version: version}
		idem[idemKey] = res
		return res
	}
	currentVersion := ""
	var curPtr *fakeDoc
	if exists {
		currentVersion = versionStr(cur.version)
		curPtr = &cur
	}
	switch op.Op {
	case edge.OpInsert:
		if live {
			return s.conflictResult(op, "duplicate_key", &cur, "document already exists")
		}
		doc, ok := parseDoc(op.Doc)
		if !ok {
			return edge.OpResult{OpID: op.OpID, Status: edge.StatusRejected, Reason: "bad_request: insert requires doc"}
		}
		if _, has := codec.Get(doc, "_id"); !has {
			doc = append(doc, core.Field{Key: "_id", Value: core.Value{Kind: core.KindString, Str: op.ID}})
		}
		v := cur.version + 1
		if v <= 0 {
			v = 1
		}
		docs[key] = fakeDoc{version: v, doc: doc}
		raw, _ := codec.ToExtendedJSON(doc)
		emit(edge.OpInsert, v, "", []byte(raw), nil, nil, false)
		return applied(versionStr(v))
	case edge.OpUpdate, edge.OpReplace, edge.OpDelete:
		if !live {
			return s.conflictResult(op, "deleted", curPtr, "document does not exist")
		}
		if effectiveBase == "" || effectiveBase != currentVersion {
			return s.conflictResult(op, "version_mismatch", &cur, "base version mismatch")
		}
		v := cur.version + 1
		switch op.Op {
		case edge.OpUpdate:
			newDoc, ok := mergeFakeDocument(cur.doc, op.UpdatedFields, op.RemovedFields)
			if !ok {
				return edge.OpResult{OpID: op.OpID, Status: edge.StatusRejected, Reason: "bad_request: invalid update payload"}
			}
			docs[key] = fakeDoc{version: v, doc: newDoc}
			raw, _ := codec.ToExtendedJSON(newDoc)
			emit(edge.OpUpdate, v, currentVersion, []byte(raw), op.UpdatedFields, op.RemovedFields, false)
		case edge.OpReplace:
			newDoc, ok := parseDoc(op.Doc)
			if !ok {
				return edge.OpResult{OpID: op.OpID, Status: edge.StatusRejected, Reason: "bad_request: replace requires doc"}
			}
			docs[key] = fakeDoc{version: v, doc: newDoc}
			raw, _ := codec.ToExtendedJSON(newDoc)
			emit(edge.OpReplace, v, currentVersion, []byte(raw), nil, nil, false)
		case edge.OpDelete:
			cur.deleted = true
			cur.version = v
			docs[key] = cur
			emit(edge.OpDelete, v, currentVersion, nil, nil, nil, true)
		}
		return applied(versionStr(v))
	default:
		return edge.OpResult{OpID: op.OpID, Status: edge.StatusRejected, Reason: "bad_request: unknown op"}
	}
}

func (s *fakeServer) pushLocked(clientID string, req edge.PushRequest) edge.PushResult {
	if req.Atomic && req.TxnGroupID != "" {
		return s.pushGroupLocked(clientID, req)
	}
	results := make([]edge.OpResult, len(req.Ops))
	for i := range req.Ops {
		op := req.Ops[i]
		prev := make(map[string]edge.OpResult, i)
		for j := 0; j < i; j++ {
			prev[req.Ops[j].OpID] = results[j]
		}
		results[i] = s.applyOneLocked(s.docs, &s.logPos, &s.oplog, s.idem, clientID, op, prev, "")
		if results[i].Status == edge.StatusApplied {
			s.applyCount[clientID+"|"+op.OpID]++
		}
	}
	return edge.PushResult{Results: results, Checkpoint: strconv.FormatInt(s.logPos, 10)}
}

func (s *fakeServer) pushGroupLocked(clientID string, req edge.PushRequest) edge.PushResult {
	allDup := len(req.Ops) > 0
	for _, op := range req.Ops {
		if _, ok := s.idem[clientID+"|"+op.OpID]; !ok {
			allDup = false
			break
		}
	}
	if allDup {
		results := make([]edge.OpResult, len(req.Ops))
		for i, op := range req.Ops {
			stored := s.idem[clientID+"|"+op.OpID]
			results[i] = edge.OpResult{OpID: op.OpID, Status: edge.StatusDuplicate, Version: stored.Version}
		}
		return edge.PushResult{Results: results, GroupStatus: edge.GroupApplied, Checkpoint: strconv.FormatInt(s.logPos, 10)}
	}
	workDocs := cloneDocs(s.docs)
	workSeq := s.logPos
	workLog := append([]fakeChange(nil), s.oplog...)
	newIdem := make(map[string]edge.OpResult, len(req.Ops))
	results := make([]edge.OpResult, len(req.Ops))
	failedIdx := -1
	for i := range req.Ops {
		op := req.Ops[i]
		prev := make(map[string]edge.OpResult, i)
		for j := 0; j < i; j++ {
			prev[req.Ops[j].OpID] = results[j]
		}
		results[i] = s.applyOneLocked(workDocs, &workSeq, &workLog, newIdem, clientID, op, prev, req.TxnGroupID)
		if results[i].Status == edge.StatusConflict || results[i].Status == edge.StatusRejected {
			failedIdx = i
			break
		}
	}
	if failedIdx >= 0 {
		rejected := results[failedIdx].Status == edge.StatusRejected
		for i := range results {
			if i == failedIdx {
				continue
			}
			if rejected {
				results[i] = edge.OpResult{OpID: req.Ops[i].OpID, Status: edge.StatusRejected, Reason: results[failedIdx].Reason}
			} else {
				results[i] = edge.OpResult{OpID: req.Ops[i].OpID, Status: edge.StatusConflict, Conflict: &edge.ConflictInfo{Type: "dependency_failed", Reason: "atomic group rolled back"}}
			}
		}
		gs := edge.GroupConflict
		if rejected {
			gs = edge.GroupRejected
		}
		return edge.PushResult{Results: results, GroupStatus: gs, Checkpoint: strconv.FormatInt(s.logPos, 10)}
	}
	s.docs = workDocs
	s.logPos = workSeq
	s.oplog = workLog
	for i := range results {
		idemKey := clientID + "|" + req.Ops[i].OpID
		s.idem[idemKey] = results[i]
		if results[i].Status == edge.StatusApplied {
			s.applyCount[idemKey]++
		}
	}
	return edge.PushResult{Results: results, GroupStatus: edge.GroupApplied, Checkpoint: strconv.FormatInt(s.logPos, 10)}
}

// --- test helpers ---

func strVal(s string) core.Value { return core.Value{Kind: core.KindString, Str: s} }

func fakeDocJSON(id string, fields ...string) core.Document {
	d := core.Document{{Key: "_id", Value: strVal(id)}}
	for i := 0; i+1 < len(fields); i += 2 {
		d = append(d, core.Field{Key: fields[i], Value: strVal(fields[i+1])})
	}
	return d
}

func isSyncCode(err error, code edge.ErrorCode) bool {
	var se *edge.SyncError
	return errors.As(err, &se) && se.Code == code
}

func pushOne(t *testing.T, srv *fakeServer, clientID string, op edge.PushOp) edge.PushResult {
	t.Helper()
	res, err := srv.Push(context.Background(), clientID, edge.Scope{ID: "scope1"}, edge.PushRequest{Ops: []edge.PushOp{op}})
	if err != nil {
		t.Fatalf("pushOne: %v", err)
	}
	return res
}

func newLoop(srv *fakeServer, clientID string) *edge.SyncLoop {
	return &edge.SyncLoop{
		Session: edge.SyncSession{
			ClientID:  clientID,
			Scope:     edge.Scope{ID: "scope1", Hash: "h1"},
			Transport: srv,
		},
	}
}

func changeMap(batch edge.ChangeBatch, out map[string]string) error {
	for _, ch := range batch.Changes {
		if ch.Tombstone || ch.Op == edge.OpDelete {
			delete(out, ch.ID)
			continue
		}
		if len(ch.Doc) == 0 {
			continue
		}
		d, ok := parseDoc(ch.Doc)
		if !ok {
			return fmt.Errorf("bad change doc for %s", ch.ID)
		}
		if v, ok := codec.Get(d, "_id"); ok {
			out[ch.ID] = v.Str
		}
		for _, f := range d {
			out[ch.ID+"/"+f.Key] = f.Value.Str
		}
	}
	return nil
}

// --- tests ---

func TestSyncSessionHandshakeBootstrapPullStream(t *testing.T) {
	srv := newFakeServer()
	srv.seed("shop.orders", "o1", 1, fakeDocJSON("o1", "status", "new"))
	session := edge.SyncSession{ClientID: "c1", Scope: edge.Scope{ID: "scope1", Hash: "h1"}, Transport: srv}

	resp, err := session.Handshake(edge.HandshakeRequest{ProtocolVersion: 1, ClientID: "c1", Capabilities: []string{"sse"}})
	if err != nil {
		t.Fatal(err)
	}
	if resp.ProtocolVersion != 1 || session.ProtocolVersion != 1 || !session.HandshakeDone() {
		t.Fatalf("handshake resp=%+v protocol=%d done=%v", resp, session.ProtocolVersion, session.HandshakeDone())
	}
	if lim := session.ServerLimits(); lim.MaxPushOps != 256 || lim.ClusterID != "cluster-test" {
		t.Fatalf("limits = %+v", lim)
	}
	// Unsupported protocol version is rejected.
	bad := edge.SyncSession{ClientID: "c9", Transport: srv}
	srv.handshakeResp.MinSupportedClientProtocol = 2
	if _, err := bad.Handshake(edge.HandshakeRequest{ProtocolVersion: 1}); !isSyncCode(err, edge.ErrSchemaOutdated) {
		t.Fatalf("unsupported protocol err = %v", err)
	}
	srv.handshakeResp.MinSupportedClientProtocol = 1
	rateErr := &edge.SyncError{Code: edge.ErrRateLimited, Message: "slow down", RetryAfterSec: 2}
	srv.handshakeErr = rateErr
	if _, err := bad.Handshake(edge.HandshakeRequest{ProtocolVersion: 1}); err == nil || !edge.IsTransientSyncError(err) {
		t.Fatalf("handshake transport err = %v", err)
	}
	srv.handshakeErr = nil
	if _, err := (&edge.SyncSession{}).Handshake(edge.HandshakeRequest{ProtocolVersion: 1}); err == nil {
		t.Fatal("nil transport handshake should fail")
	}

	// Bootstrap paginates and stores the frozen checkpoint when finished.
	for i := 1; i <= 5; i++ {
		id := fmt.Sprintf("d%d", i)
		srv.seed("shop.docs", id, 1, fakeDocJSON(id))
	}
	page1, err := session.Bootstrap("", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(page1.Docs) != 2 || !page1.HasMore || page1.PageToken == "" || page1.Checkpoint == "" || page1.DocsTotal != 6 {
		t.Fatalf("bootstrap page1 = %+v", page1)
	}
	if session.Checkpoint() != "" {
		t.Fatalf("checkpoint set before bootstrap completion: %q", session.Checkpoint())
	}
	// A fresh session resumes mid-page from the persisted page token.
	resume := edge.SyncSession{ClientID: "c1", Scope: edge.Scope{ID: "scope1", Hash: "h1"}, Transport: srv}
	page2, err := resume.Bootstrap(page1.PageToken, 2)
	if err != nil || len(page2.Docs) != 2 || !page2.HasMore || page2.DocsDone != 4 {
		t.Fatalf("resume page2 = %+v err=%v", page2, err)
	}
	page3, err := resume.Bootstrap(page2.PageToken, 2)
	if err != nil || len(page3.Docs) != 2 || page3.HasMore || page3.PageToken != "" {
		t.Fatalf("page3 = %+v err=%v", page3, err)
	}
	if resume.Checkpoint() != page1.Checkpoint {
		t.Fatalf("checkpoint after bootstrap = %q want %q", resume.Checkpoint(), page1.Checkpoint)
	}
	if srv.bootstrapCalls != 3 {
		t.Fatalf("bootstrap calls = %d", srv.bootstrapCalls)
	}
	if _, err := resume.Bootstrap("bogus-token", 2); err == nil {
		t.Fatal("invalid bootstrap token accepted")
	}

	// Pull after a push from another client.
	res := pushOne(t, srv, "producer", edge.PushOp{
		OpID: "p1", Op: edge.OpInsert, Namespace: "shop.orders", ID: "o2",
		Doc: []byte(`{"_id":"o2","status":"paid"}`),
	})
	if res.Results[0].Status != edge.StatusApplied {
		t.Fatalf("producer push = %+v", res)
	}
	batch, err := session.Pull("", 10, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Changes) != 1 || batch.Changes[0].ID != "o2" || batch.Checkpoint != "1" || batch.HasMore {
		t.Fatalf("pull batch = %+v", batch)
	}
	if next, err := session.Pull(batch.Checkpoint, 10, 1<<20); err != nil || len(next.Changes) != 0 || next.Checkpoint != "1" {
		t.Fatalf("pull after checkpoint = %+v err=%v", next, err)
	}
	for i := 0; i < 4; i++ {
		pushOne(t, srv, "producer", edge.PushOp{
			OpID: fmt.Sprintf("px%d", i), Op: edge.OpInsert, Namespace: "shop.orders", ID: fmt.Sprintf("px%d", i),
			Doc: []byte(fmt.Sprintf(`{"_id":"px%d"}`, i)),
		})
	}
	p1, err := session.Pull("1", 2, 1<<20)
	if err != nil || len(p1.Changes) != 2 || !p1.HasMore || p1.Checkpoint != "3" {
		t.Fatalf("pull page1 = %+v err=%v", p1, err)
	}
	p2, err := session.Pull(p1.Checkpoint, 10, 1<<20)
	if err != nil || len(p2.Changes) != 2 || p2.HasMore || p2.Checkpoint != "5" {
		t.Fatalf("pull page2 = %+v err=%v", p2, err)
	}

	// StreamChanges passes through the transport channel.
	streamCh := make(chan edge.ChangeBatch, 1)
	streamCh <- edge.ChangeBatch{Checkpoint: "5", Changes: []edge.Change{{Seq: "5", ID: "px3"}}}
	close(streamCh)
	srv.streamChan = streamCh
	ch, err := session.StreamChanges(context.Background(), "5")
	if err != nil {
		t.Fatal(err)
	}
	gotBatch, ok := <-ch
	if !ok || len(gotBatch.Changes) != 1 || srv.streamCalls != 1 {
		t.Fatalf("stream batch = %+v ok=%v calls=%d", gotBatch, ok, srv.streamCalls)
	}
	srv.streamErr = &edge.SyncError{Code: edge.ErrForbidden, Message: "no stream"}
	if _, err := session.StreamChanges(context.Background(), "5"); err == nil || !edge.IsPermanentSyncError(err) {
		t.Fatalf("stream err = %v", err)
	}
	srv.streamErr = nil

	// Push validation.
	if _, err := session.Push(edge.PushRequest{}); !isSyncCode(err, edge.ErrBadRequest) {
		t.Fatalf("empty push err = %v", err)
	}
	if _, err := session.Push(edge.PushRequest{Atomic: true, Ops: []edge.PushOp{{OpID: "a", Op: edge.OpInsert, Namespace: "n", ID: "i"}}}); !isSyncCode(err, edge.ErrBadRequest) {
		t.Fatalf("atomic without group err = %v", err)
	}
	session.Limits.MaxPushOps = 1
	if _, err := session.Push(edge.PushRequest{Ops: []edge.PushOp{
		{OpID: "a", Op: edge.OpInsert, Namespace: "n", ID: "i"},
		{OpID: "b", Op: edge.OpInsert, Namespace: "n", ID: "j"},
	}}); !isSyncCode(err, edge.ErrBadRequest) {
		t.Fatalf("too many ops err = %v", err)
	}
	if got := (&edge.SyncError{Code: edge.ErrConflict, Message: "m"}).Error(); got != "conflict: m" {
		t.Fatalf("SyncError.Error = %q", got)
	}
}

func TestSyncLoopPullApplyResyncAndCheckpoint(t *testing.T) {
	srv := newFakeServer()
	srv.seed("shop.orders", "o1", 1, fakeDocJSON("o1", "status", "new"))
	for i := 0; i < 3; i++ {
		pushOne(t, srv, "producer", edge.PushOp{
			OpID: fmt.Sprintf("p%d", i), Op: edge.OpInsert, Namespace: "shop.orders", ID: fmt.Sprintf("n%d", i),
			Doc: []byte(fmt.Sprintf(`{"_id":"n%d"}`, i)),
		})
	}
	var applied []string
	var failErr error
	loop := newLoop(srv, "c1")
	loop.Now = func() int64 { return 42 }
	loop.ApplyChanges = func(b edge.ChangeBatch) error {
		if failErr != nil {
			return failErr
		}
		for _, ch := range b.Changes {
			applied = append(applied, ch.ID)
		}
		return nil
	}
	if err := loop.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(applied) != 3 || srv.handshakeCalls != 1 {
		t.Fatalf("applied=%v handshakeCalls=%d", applied, srv.handshakeCalls)
	}
	if cp := loop.Session.Checkpoint(); cp != "3" {
		t.Fatalf("checkpoint = %q, want 3", cp)
	}
	st := loop.Status()
	if !st.Connected || st.PulledChanges != 3 || st.LastSyncMS != 42 || st.LastError != "" {
		t.Fatalf("status = %+v", st)
	}

	// ApplyChanges failure must not advance the checkpoint.
	pushOne(t, srv, "producer", edge.PushOp{OpID: "p3", Op: edge.OpInsert, Namespace: "shop.orders", ID: "n3", Doc: []byte(`{"_id":"n3"}`)})
	failErr = core.Newf(core.KindValidation, "local apply failed")
	if err := loop.RunOnce(context.Background()); err == nil {
		t.Fatal("apply failure not propagated")
	}
	if cp := loop.Session.Checkpoint(); cp != "3" {
		t.Fatalf("checkpoint advanced after apply error: %q", cp)
	}
	if len(applied) != 3 {
		t.Fatalf("applied changed after failed apply: %v", applied)
	}
	failErr = nil
	if err := loop.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if loop.Session.Checkpoint() != "4" || len(applied) != 4 {
		t.Fatalf("after retry cp=%q applied=%v", loop.Session.Checkpoint(), applied)
	}

	// Pull pagination: multiple pages are applied in one RunOnce.
	for i := 0; i < 5; i++ {
		pushOne(t, srv, "producer", edge.PushOp{
			OpID: fmt.Sprintf("pg%d", i), Op: edge.OpInsert, Namespace: "shop.orders", ID: fmt.Sprintf("pg%d", i),
			Doc: []byte(fmt.Sprintf(`{"_id":"pg%d"}`, i)),
		})
	}
	loop.Limits = core.SyncConfig{MaxPullChanges: 2}
	applied = applied[:0]
	if err := loop.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(applied) != 5 {
		t.Fatalf("paged pull applied %v, want 5", applied)
	}
	if loop.Session.Checkpoint() != "9" {
		t.Fatalf("paged pull checkpoint = %q, want 9", loop.Session.Checkpoint())
	}

	// Resync: tombstone_gap and authz/server_restored bootstrap the snapshot
	// while preserving pending outbox entries and surfacing the reason.
	loop.Limits = core.SyncConfig{}
	var bootstrapDocs int
	var resyncCalls []string
	loop.BootstrapPageSize = 2
	loop.DiscardCache = func(reason string) error {
		resyncCalls = append(resyncCalls, "discard:"+reason)
		return nil
	}
	loop.OnResync = func(reason string) { resyncCalls = append(resyncCalls, "resync:"+reason) }
	loop.ApplyBootstrap = func(p edge.BootstrapPage) error {
		bootstrapDocs += len(p.Docs)
		return nil
	}
	// Pending op stays in the outbox across resync (use a rejected op so it is
	// not pushed/trimmed; failed state excludes it from the retryable outbox).
	srv.nextResync = "tombstone_gap"
	if err := loop.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	st = loop.Status()
	if st.Resyncs != 1 || st.ResyncReason != "tombstone_gap" {
		t.Fatalf("resync status = %+v", st)
	}
	if len(resyncCalls) != 2 || resyncCalls[0] != "resync:tombstone_gap" || resyncCalls[1] != "discard:tombstone_gap" {
		t.Fatalf("resync callbacks = %v", resyncCalls)
	}
	// Server live docs: o1 + n0..n3 + pg0..pg4 = 10.
	if bootstrapDocs != 10 {
		t.Fatalf("bootstrap docs = %d, want 10", bootstrapDocs)
	}
	if loop.Session.Checkpoint() != "9" {
		t.Fatalf("post-bootstrap checkpoint = %q, want 9", loop.Session.Checkpoint())
	}
	for _, reason := range []string{"authz_changed", "server_restored"} {
		srv.nextResync = reason
		bootstrapDocs = 0
		if err := loop.RunOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if st := loop.Status(); st.ResyncReason != reason || st.Resyncs < 2 {
			t.Fatalf("resync reason %s status = %+v", reason, st)
		}
		if bootstrapDocs != 10 {
			t.Fatalf("resync %s bootstrap docs = %d", reason, bootstrapDocs)
		}
	}
	if st := loop.Status(); st.Resyncs != 3 {
		t.Fatalf("total resyncs = %d, want 3", st.Resyncs)
	}
}

func TestSyncLostPushRetryAppliedOnce(t *testing.T) {
	srv := newFakeServer()
	loop := newLoop(srv, "c1")
	if err := loop.QueueLocal(edge.PendingOp{
		OpID: "op1", Op: edge.OpInsert, Namespace: "shop.orders", ID: "ord1",
		Payload: []byte(`{"_id":"ord1","status":"new"}`),
	}); err != nil {
		t.Fatal(err)
	}
	srv.dropNextPush = true
	err := loop.RunOnce(context.Background())
	if err == nil || !edge.IsTransientSyncError(err) {
		t.Fatalf("lost push response err = %v", err)
	}
	if len(loop.Queue.Ops) != 1 || loop.Queue.Ops[0].State != edge.OutboxPending || loop.Queue.Ops[0].Retries != 1 {
		t.Fatalf("outbox after lost response = %+v", loop.Queue.Ops)
	}
	st := loop.Status()
	if st.Retries != 1 || st.Connected || st.LastError == "" {
		t.Fatalf("status after lost response = %+v", st)
	}
	if _, _, ok := srv.doc("shop.orders", "ord1"); !ok {
		t.Fatal("server did not apply op before simulated lost response")
	}
	srv.mu.Lock()
	ac, attempts, pushes := srv.applyCount["c1|op1"], srv.applyAttempts, srv.pushCalls
	srv.mu.Unlock()
	if ac != 1 || attempts != 1 || pushes != 1 {
		t.Fatalf("after first attempt applyCount=%d attempts=%d pushes=%d", ac, attempts, pushes)
	}

	// Retry with the same opId: idempotent duplicate, outbox trimmed, exactly
	// one effect on the server.
	if err := loop.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(loop.Queue.Ops) != 0 {
		t.Fatalf("outbox not trimmed after duplicate ack: %+v", loop.Queue.Ops)
	}
	st = loop.Status()
	if st.PushedOps != 1 || !st.Connected || st.PulledChanges == 0 {
		t.Fatalf("status after retry = %+v", st)
	}
	srv.mu.Lock()
	ac, attempts, pushes = srv.applyCount["c1|op1"], srv.applyAttempts, srv.pushCalls
	secondOpID := ""
	if len(srv.pushRequests) >= 2 && len(srv.pushRequests[1].Ops) > 0 {
		secondOpID = srv.pushRequests[1].Ops[0].OpID
	}
	srv.mu.Unlock()
	if ac != 1 || attempts != 1 || pushes != 2 || secondOpID != "op1" {
		t.Fatalf("retry ac=%d attempts=%d pushes=%d op=%q", ac, attempts, pushes, secondOpID)
	}
	if _, v, _ := srv.doc("shop.orders", "ord1"); v != 1 {
		t.Fatalf("duplicate push changed doc version to %d", v)
	}
}

func TestSyncConflictRebaseCallbackSurfaceAndRejected(t *testing.T) {
	ctx := context.Background()

	// Default auto-rebase on version_mismatch.
	srv := newFakeServer()
	srv.seed("shop.orders", "ord1", 2, fakeDocJSON("ord1", "status", "old"))
	loop := newLoop(srv, "c1")
	if err := loop.QueueLocal(edge.PendingOp{
		OpID: "op-u", Op: edge.OpUpdate, Namespace: "shop.orders", ID: "ord1",
		BaseVersion: "v1", UpdatedFields: []byte(`{"status":"new"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := loop.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	doc, version, ok := srv.doc("shop.orders", "ord1")
	if !ok || version != 3 {
		t.Fatalf("doc version = %d ok=%v", version, ok)
	}
	if v, _ := codec.Get(doc, "status"); v.Str != "new" {
		t.Fatalf("doc status = %q, want new", v.Str)
	}
	if len(loop.Queue.Ops) != 0 {
		t.Fatalf("outbox after rebase = %+v", loop.Queue.Ops)
	}
	st := loop.Status()
	if st.Conflicts != 1 || st.Rebased != 1 || st.PushedOps != 1 {
		t.Fatalf("rebase status = %+v", st)
	}
	srv.mu.Lock()
	pushes := srv.pushCalls
	secondBase, secondID := "", ""
	if len(srv.pushRequests) >= 2 && len(srv.pushRequests[1].Ops) > 0 {
		secondBase = srv.pushRequests[1].Ops[0].BaseVersion
		secondID = srv.pushRequests[1].Ops[0].OpID
	}
	srv.mu.Unlock()
	if pushes != 2 || secondBase != "v2" || secondID == "op-u" || secondID == "" {
		t.Fatalf("rebased push pushes=%d base=%q id=%q", pushes, secondBase, secondID)
	}

	// Conflict callback can mutate the op and choose rebase.
	srv2 := newFakeServer()
	srv2.seed("shop.orders", "ord1", 2, fakeDocJSON("ord1", "status", "old"))
	loop2 := newLoop(srv2, "c1")
	var cbCalls int
	var cbType, cbVersion string
	loop2.OnConflict = func(op *edge.PendingOp, info *edge.ConflictInfo) edge.ConflictDecision {
		cbCalls++
		cbType, cbVersion = info.Type, info.ServerVersion
		op.UpdatedFields = []byte(`{"status":"merged"}`)
		return edge.ConflictRebase
	}
	if err := loop2.QueueLocal(edge.PendingOp{
		OpID: "op-c", Op: edge.OpUpdate, Namespace: "shop.orders", ID: "ord1",
		BaseVersion: "v1", UpdatedFields: []byte(`{"status":"new"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := loop2.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	doc, _, _ = srv2.doc("shop.orders", "ord1")
	if v, _ := codec.Get(doc, "status"); v.Str != "merged" {
		t.Fatalf("callback-mutated rebase status = %q", v.Str)
	}
	if cbCalls != 1 || cbType != "version_mismatch" || cbVersion != "v2" {
		t.Fatalf("callback cbCalls=%d type=%q version=%q", cbCalls, cbType, cbVersion)
	}

	// Callback surfacing leaves the op in OutboxConflict and returns ErrConflict.
	srv3 := newFakeServer()
	srv3.seed("shop.orders", "ord1", 2, fakeDocJSON("ord1", "status", "old"))
	loop3 := newLoop(srv3, "c1")
	loop3.OnConflict = func(op *edge.PendingOp, info *edge.ConflictInfo) edge.ConflictDecision {
		return edge.ConflictSurface
	}
	if err := loop3.QueueLocal(edge.PendingOp{
		OpID: "op-s", Op: edge.OpUpdate, Namespace: "shop.orders", ID: "ord1",
		BaseVersion: "v1", UpdatedFields: []byte(`{"status":"new"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := loop3.RunOnce(ctx); !isSyncCode(err, edge.ErrConflict) {
		t.Fatalf("surfaced conflict err = %v", err)
	}
	if len(loop3.Queue.Ops) != 1 || loop3.Queue.Ops[0].State != edge.OutboxConflict {
		t.Fatalf("conflict outbox = %+v", loop3.Queue.Ops)
	}
	if st := loop3.Status(); st.Conflicts != 1 || st.Rebased != 0 {
		t.Fatalf("surface status = %+v", st)
	}
	srv3.mu.Lock()
	pushes = srv3.pushCalls
	srv3.mu.Unlock()
	if err := loop3.RunOnce(ctx); err != nil {
		t.Fatalf("second run with conflicted op = %v", err)
	}
	srv3.mu.Lock()
	pushes2 := srv3.pushCalls
	srv3.mu.Unlock()
	if pushes2 != pushes {
		t.Fatalf("conflicted op was retried automatically: pushes %d -> %d", pushes, pushes2)
	}

	// Rejected op is permanent, marked failed, and never retried.
	srv4 := newFakeServer()
	srv4.seed("shop.orders", "ord1", 1, fakeDocJSON("ord1", "status", "old"))
	srv4.reject["op-r"] = "forbidden: write denied"
	loop4 := newLoop(srv4, "c1")
	if err := loop4.QueueLocal(edge.PendingOp{
		OpID: "op-r", Op: edge.OpUpdate, Namespace: "shop.orders", ID: "ord1",
		BaseVersion: "v1", UpdatedFields: []byte(`{"status":"new"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := loop4.RunOnce(ctx); !isSyncCode(err, edge.ErrForbidden) {
		t.Fatalf("rejected err = %v", err)
	}
	if len(loop4.Queue.Ops) != 1 || loop4.Queue.Ops[0].State != edge.OutboxFailed {
		t.Fatalf("rejected outbox = %+v", loop4.Queue.Ops)
	}
	srv4.mu.Lock()
	pushes = srv4.pushCalls
	srv4.mu.Unlock()
	if err := loop4.RunOnce(ctx); err != nil {
		t.Fatalf("run after failed op = %v", err)
	}
	srv4.mu.Lock()
	pushes2 = srv4.pushCalls
	srv4.mu.Unlock()
	if pushes2 != pushes {
		t.Fatalf("failed op was retried: pushes %d -> %d", pushes, pushes2)
	}
}

func TestSyncChainAndAtomicGroupRebase(t *testing.T) {
	ctx := context.Background()

	// --- chain rebase as a unit ---
	srv := newFakeServer()
	srv.seed("shop.docs", "d1", 1, fakeDocJSON("d1", "a", "0", "b", "0", "c", "0"))
	loop := newLoop(srv, "c1")
	if err := loop.QueueLocal(edge.PendingOp{
		OpID: "ch1", Op: edge.OpUpdate, Namespace: "shop.docs", ID: "d1",
		BaseVersion: "v0", UpdatedFields: []byte(`{"a":"1"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := loop.QueueLocal(edge.PendingOp{
		OpID: "ch2", Op: edge.OpUpdate, Namespace: "shop.docs", ID: "d1",
		UpdatedFields: []byte(`{"b":"2"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := loop.QueueLocal(edge.PendingOp{
		OpID: "ch3", Op: edge.OpUpdate, Namespace: "shop.docs", ID: "d1",
		UpdatedFields: []byte(`{"c":"3"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if len(loop.Queue.Ops) != 3 {
		t.Fatalf("queued ops = %d", len(loop.Queue.Ops))
	}
	if loop.Queue.Ops[1].PrevOpID != "ch1" || loop.Queue.Ops[1].BaseVersion != "v0" {
		t.Fatalf("auto-chain op2 = %+v", loop.Queue.Ops[1])
	}
	if loop.Queue.Ops[2].PrevOpID != "ch2" || loop.Queue.Ops[2].BaseVersion != "v0" {
		t.Fatalf("auto-chain op3 = %+v", loop.Queue.Ops[2])
	}
	if err := loop.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	doc, version, ok := srv.doc("shop.docs", "d1")
	if !ok || version != 4 {
		t.Fatalf("chain doc version = %d ok=%v", version, ok)
	}
	for k, want := range map[string]string{"a": "1", "b": "2", "c": "3"} {
		if v, _ := codec.Get(doc, k); v.Str != want {
			t.Fatalf("chain doc %s = %q, want %q", k, v.Str, want)
		}
	}
	if len(loop.Queue.Ops) != 0 {
		t.Fatalf("chain outbox not trimmed: %+v", loop.Queue.Ops)
	}
	st := loop.Status()
	if st.Conflicts != 1 || st.Rebased != 3 || st.PushedOps != 3 {
		t.Fatalf("chain status = %+v", st)
	}
	srv.mu.Lock()
	if len(srv.pushRequests) != 2 {
		srv.mu.Unlock()
		t.Fatalf("chain push requests = %d, want 2", len(srv.pushRequests))
	}
	firstIDs := make([]string, len(srv.pushRequests[0].Ops))
	for i, op := range srv.pushRequests[0].Ops {
		firstIDs[i] = op.OpID
	}
	rebased := srv.pushRequests[1].Ops
	srv.mu.Unlock()
	if len(firstIDs) != 3 || firstIDs[0] != "ch1" || firstIDs[1] != "ch2" || firstIDs[2] != "ch3" {
		t.Fatalf("first chain push ids = %v", firstIDs)
	}
	if len(rebased) != 3 {
		t.Fatalf("rebased chain len = %d", len(rebased))
	}
	if rebased[0].OpID == "ch1" || rebased[1].OpID == "ch2" || rebased[2].OpID == "ch3" {
		t.Fatalf("rebased chain kept old ids: %v", rebased)
	}
	if rebased[0].BaseVersion != "v1" || rebased[1].BaseVersion != "v1" || rebased[2].BaseVersion != "v1" {
		t.Fatalf("rebased chain bases = %q,%q,%q", rebased[0].BaseVersion, rebased[1].BaseVersion, rebased[2].BaseVersion)
	}
	if rebased[1].PrevOpID != rebased[0].OpID || rebased[2].PrevOpID != rebased[1].OpID {
		t.Fatalf("rebased chain prev links not remapped: %+v", rebased)
	}

	// --- atomic txn group conflict rebases the whole group as a unit ---
	srvG := newFakeServer()
	srvG.seed("shop.g", "g1", 3, fakeDocJSON("g1", "status", "srv"))
	loopG := newLoop(srvG, "c1")
	if err := loopG.QueueLocal(edge.PendingOp{
		OpID: "ga", Op: edge.OpUpdate, Namespace: "shop.g", ID: "g1", TxnGroupID: "tg1",
		BaseVersion: "v1", UpdatedFields: []byte(`{"x":"1"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := loopG.QueueLocal(edge.PendingOp{
		OpID: "gb", Op: edge.OpInsert, Namespace: "shop.g", ID: "g2", TxnGroupID: "tg1",
		Payload: []byte(`{"_id":"g2","y":"2"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := loopG.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	g1, version, ok := srvG.doc("shop.g", "g1")
	if !ok || version != 4 {
		t.Fatalf("group g1 version = %d ok=%v", version, ok)
	}
	if v, _ := codec.Get(g1, "status"); v.Str != "srv" {
		t.Fatalf("group g1 status = %q", v.Str)
	}
	if v, _ := codec.Get(g1, "x"); v.Str != "1" {
		t.Fatalf("group g1 x = %q", v.Str)
	}
	if _, v2, ok := srvG.doc("shop.g", "g2"); !ok || v2 != 1 {
		t.Fatalf("group g2 = version %d ok=%v", v2, ok)
	}
	if len(loopG.Queue.Ops) != 0 {
		t.Fatalf("group outbox not trimmed: %+v", loopG.Queue.Ops)
	}
	stG := loopG.Status()
	if stG.Conflicts != 1 || stG.Rebased != 2 || stG.PushedOps != 2 {
		t.Fatalf("group status = %+v", stG)
	}
	srvG.mu.Lock()
	if len(srvG.pushRequests) != 2 {
		srvG.mu.Unlock()
		t.Fatalf("group push requests = %d, want 2", len(srvG.pushRequests))
	}
	firstReq := srvG.pushRequests[0]
	secondReq := srvG.pushRequests[1]
	lastTxn := ""
	if len(srvG.oplog) >= 2 {
		lastTxn = srvG.oplog[len(srvG.oplog)-1].change.TxnID
	}
	srvG.mu.Unlock()
	if !firstReq.Atomic || firstReq.TxnGroupID != "tg1" || len(firstReq.Ops) != 2 {
		t.Fatalf("first group request = %+v", firstReq)
	}
	if !secondReq.Atomic || secondReq.TxnGroupID != "tg1" || len(secondReq.Ops) != 2 {
		t.Fatalf("rebased group request = %+v", secondReq)
	}
	if secondReq.Ops[0].OpID == "ga" || secondReq.Ops[1].OpID == "gb" {
		t.Fatalf("rebased group kept old ids: %+v", secondReq.Ops)
	}
	if secondReq.Ops[0].BaseVersion != "v3" {
		t.Fatalf("rebased group opA base = %q, want v3", secondReq.Ops[0].BaseVersion)
	}
	if lastTxn != "tg1" {
		t.Fatalf("group oplog txnID = %q, want tg1", lastTxn)
	}

	// --- atomic group rejection is permanent ---
	srvR := newFakeServer()
	srvR.reject["gr1"] = "forbidden: group denied"
	loopR := newLoop(srvR, "c1")
	if err := loopR.QueueLocal(edge.PendingOp{
		OpID: "gr1", Op: edge.OpInsert, Namespace: "shop.g", ID: "bad", TxnGroupID: "tg2",
		Payload: []byte(`{"_id":"bad"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := loopR.QueueLocal(edge.PendingOp{
		OpID: "gr2", Op: edge.OpInsert, Namespace: "shop.g", ID: "bad2", TxnGroupID: "tg2",
		Payload: []byte(`{"_id":"bad2"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := loopR.RunOnce(ctx); !isSyncCode(err, edge.ErrForbidden) {
		t.Fatalf("group rejected err = %v", err)
	}
	for _, op := range loopR.Queue.Ops {
		if op.State != edge.OutboxFailed {
			t.Fatalf("rejected group op %s state = %s", op.OpID, op.State)
		}
	}
	if _, _, ok := srvR.doc("shop.g", "bad2"); ok {
		t.Fatal("rejected atomic group partially applied")
	}
}

func TestSyncTwoClientsConverge(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.seed("shop.orders", "doc1", 1, fakeDocJSON("doc1", "a", "0", "b", "0"))

	localA := map[string]string{"doc1/a": "0", "doc1/b": "0"}
	localB := map[string]string{"doc1/a": "0", "doc1/b": "0"}
	loopA := newLoop(srv, "clientA")
	loopB := newLoop(srv, "clientB")
	loopA.ApplyChanges = func(b edge.ChangeBatch) error { return changeMap(b, localA) }
	loopB.ApplyChanges = func(b edge.ChangeBatch) error { return changeMap(b, localB) }

	if err := loopA.QueueLocal(edge.PendingOp{
		OpID: "a-op", Op: edge.OpUpdate, Namespace: "shop.orders", ID: "doc1",
		BaseVersion: "v1", UpdatedFields: []byte(`{"a":"1"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := loopB.QueueLocal(edge.PendingOp{
		OpID: "b-op", Op: edge.OpUpdate, Namespace: "shop.orders", ID: "doc1",
		BaseVersion: "v1", UpdatedFields: []byte(`{"b":"2"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := loopA.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	// B pulls A's update first, rebases its pending baseVersion to v2, then pushes.
	if err := loopB.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	srv.mu.Lock()
	requests := append([]edge.PushRequest(nil), srv.pushRequests...)
	srv.mu.Unlock()
	if len(requests) != 2 {
		t.Fatalf("two-client push requests = %d, want 2", len(requests))
	}
	if requests[1].Ops[0].BaseVersion != "v2" || requests[1].Ops[0].OpID != "b-op" {
		t.Fatalf("B pull-rebased push = %+v", requests[1].Ops[0])
	}
	// Both finish by pulling the latest changes; converge to server state.
	if err := loopB.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if err := loopA.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	doc, version, ok := srv.doc("shop.orders", "doc1")
	if !ok || version != 3 {
		t.Fatalf("server doc version=%d ok=%v", version, ok)
	}
	for k, want := range map[string]string{"a": "1", "b": "2"} {
		if v, _ := codec.Get(doc, k); v.Str != want {
			t.Fatalf("server %s = %q, want %q", k, v.Str, want)
		}
	}
	if localA["doc1/a"] != "1" || localA["doc1/b"] != "2" || localB["doc1/a"] != "1" || localB["doc1/b"] != "2" {
		t.Fatalf("clients did not converge: A=%v B=%v", localA, localB)
	}
	if loopA.Session.Checkpoint() != "2" || loopB.Session.Checkpoint() != "2" {
		t.Fatalf("checkpoints A=%q B=%q", loopA.Session.Checkpoint(), loopB.Session.Checkpoint())
	}
	if len(loopA.Queue.Ops) != 0 || len(loopB.Queue.Ops) != 0 {
		t.Fatalf("outboxes not empty A=%v B=%v", loopA.Queue.Ops, loopB.Queue.Ops)
	}
	if stA, stB := loopA.Status(), loopB.Status(); stA.Conflicts != 0 || stB.Conflicts != 0 {
		t.Fatalf("unexpected conflicts A=%+v B=%+v", stA, stB)
	}
}

func TestSyncBackoffNetworkBackgroundAndStream(t *testing.T) {
	// Backoff schedule: 1s -> 5min cap with ±20% jitter; Retry-After honored.
	rng := rand.New(rand.NewSource(7))
	for i := 0; i < 50; i++ {
		d := edge.BackoffDelay(1, 0, rng)
		if d < 800*time.Millisecond || d > 1200*time.Millisecond {
			t.Fatalf("retries=1 delay = %v outside 1s ±20%%", d)
		}
	}
	for i := 0; i < 50; i++ {
		d := edge.BackoffDelay(3, 0, rng)
		if d < 3200*time.Millisecond || d > 4800*time.Millisecond {
			t.Fatalf("retries=3 delay = %v outside 4s ±20%%", d)
		}
	}
	for i := 0; i < 50; i++ {
		d := edge.BackoffDelay(20, 0, rng)
		if d < 4*time.Minute || d > 6*time.Minute {
			t.Fatalf("capped delay = %v outside 5min ±20%%", d)
		}
	}
	if d := edge.BackoffDelay(0, 0, nil); d != time.Second {
		t.Fatalf("retries=0 delay = %v", d)
	}
	if d := edge.BackoffDelay(1, 7, nil); d != 7*time.Second {
		t.Fatalf("Retry-After delay = %v", d)
	}
	if !edge.IsTransientSyncError(&edge.SyncError{Code: edge.ErrRateLimited}) ||
		!edge.IsTransientSyncError(&edge.SyncError{Code: edge.ErrOverloaded}) ||
		!edge.IsTransientSyncError(&edge.SyncError{Code: edge.ErrInternal}) {
		t.Fatal("transient sync error codes misclassified")
	}
	if edge.IsTransientSyncError(&edge.SyncError{Code: edge.ErrForbidden}) || edge.IsTransientSyncError(&edge.SyncError{Code: edge.ErrConflict}) {
		t.Fatal("permanent sync errors treated as transient")
	}
	if !edge.IsPermanentSyncError(&edge.SyncError{Code: edge.ErrForbidden}) || edge.IsPermanentSyncError(&edge.SyncError{Code: edge.ErrInternal}) {
		t.Fatal("permanent sync error classification wrong")
	}
	if !edge.IsTransientSyncError(context.DeadlineExceeded) {
		t.Fatal("context deadline should be transient")
	}

	// Network disabled: RunOnce is a no-op and pending ops survive.
	srv := newFakeServer()
	loop := newLoop(srv, "c1")
	loop.Now = func() int64 { return 1000 }
	if err := loop.QueueLocal(edge.PendingOp{
		OpID: "net-op", Op: edge.OpInsert, Namespace: "shop.orders", ID: "x", Payload: []byte(`{"_id":"x"}`),
	}); err != nil {
		t.Fatal(err)
	}
	loop.SetNetworkEnabled(false)
	if err := loop.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	srv.mu.Lock()
	hc, pc, bc := srv.handshakeCalls, srv.pushCalls, srv.bootstrapCalls
	srv.mu.Unlock()
	if hc != 0 || pc != 0 || bc != 0 {
		t.Fatalf("offline loop made calls h=%d p=%d b=%d", hc, pc, bc)
	}
	if loop.Status().Connected {
		t.Fatal("offline status should not be Connected")
	}
	if len(loop.Queue.Ops) != 1 {
		t.Fatalf("offline run dropped pending ops: %+v", loop.Queue.Ops)
	}

	// Background start/trigger/stop lifecycle.
	loop.SetNetworkEnabled(true)
	loop.Interval = 5 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	loop.Start(ctx)
	loop.Start(ctx) // idempotent
	loop.Trigger()
	deadline := time.Now().Add(2 * time.Second)
	for {
		srv.mu.Lock()
		pushes := srv.pushCalls
		srv.mu.Unlock()
		if pushes > 0 {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("background loop did not run")
		}
		time.Sleep(2 * time.Millisecond)
	}
	loop.Stop()
	loop.Stop() // idempotent
	srv.mu.Lock()
	afterStop := srv.pushCalls
	srv.mu.Unlock()
	time.Sleep(20 * time.Millisecond)
	srv.mu.Lock()
	later := srv.pushCalls
	srv.mu.Unlock()
	if later != afterStop {
		t.Fatalf("background loop ran after Stop: %d -> %d", afterStop, later)
	}
	cancel()

	// ConsumeStream applies streamed batches and advances the checkpoint.
	srv2 := newFakeServer()
	srv2.seed("shop.orders", "x", 1, fakeDocJSON("x", "v", "1"))
	ch := make(chan edge.ChangeBatch, 1)
	ch <- edge.ChangeBatch{Checkpoint: "1", Changes: []edge.Change{
		{Seq: "1", Op: edge.OpInsert, Namespace: "shop.orders", ID: "sx", Version: "v1", Doc: []byte(`{"_id":"sx"}`)},
	}}
	close(ch)
	srv2.streamChan = ch
	loop2 := newLoop(srv2, "c2")
	applied := 0
	loop2.ApplyChanges = func(b edge.ChangeBatch) error {
		applied += len(b.Changes)
		return nil
	}
	if err := loop2.ConsumeStream(context.Background()); err != nil {
		t.Fatalf("ConsumeStream: %v", err)
	}
	if applied != 1 || loop2.Session.Checkpoint() != "1" {
		t.Fatalf("stream applied=%d checkpoint=%q", applied, loop2.Session.Checkpoint())
	}
}
