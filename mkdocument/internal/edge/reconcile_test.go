package edge

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type syncTestClock struct {
	mu sync.Mutex
	ms int64
}

func (c *syncTestClock) Now() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ms
}

func (c *syncTestClock) Set(ms int64) {
	c.mu.Lock()
	c.ms = ms
	c.mu.Unlock()
}

func (c *syncTestClock) Add(delta int64) {
	c.mu.Lock()
	c.ms += delta
	c.mu.Unlock()
}

func newReconcileServer(t *testing.T, cfg SyncServerConfig, clock *syncTestClock) *SyncServer {
	t.Helper()
	if cfg.NowMS == nil {
		cfg.NowMS = clock.Now
	}
	srv, err := NewSyncServer(cfg)
	if err != nil {
		t.Fatalf("NewSyncServer: %v", err)
	}
	return srv
}

func reconcileScope() Scope { return Scope{ID: "scope1", Hash: "h1"} }

func extJSON(t *testing.T, s string) []byte {
	t.Helper()
	d, err := codec.FromJSON(s)
	if err != nil {
		t.Fatalf("parse test doc %s: %v", s, err)
	}
	out, err := codec.ToExtendedJSON(d)
	if err != nil {
		t.Fatalf("encode test doc: %v", err)
	}
	return []byte(out)
}

func pushSingle(t *testing.T, srv *SyncServer, clientID string, op PushOp) (PushResult, error) {
	t.Helper()
	return srv.Push(context.Background(), clientID, reconcileScope(), PushRequest{Ops: []PushOp{op}})
}

func TestSyncServerPushOCCIdempotencyChainsDurability(t *testing.T) {
	clock := &syncTestClock{ms: 1_700_000_000_000}
	statePath := t.TempDir() + "/sync-state.json"
	cfg := SyncServerConfig{StatePath: statePath}
	srv := newReconcileServer(t, cfg, clock)

	op1 := PushOp{OpID: "op1", Op: OpInsert, Namespace: "shop.orders", ID: "o1", Doc: extJSON(t, `{"_id":"o1","a":1,"b":2}`)}
	res, err := pushSingle(t, srv, "client-a", op1)
	if err != nil {
		t.Fatalf("insert push: %v", err)
	}
	if len(res.Results) != 1 || res.Results[0].Status != StatusApplied || res.Results[0].Version != "v1" {
		t.Fatalf("insert result %+v", res.Results)
	}
	// Idempotent retry returns the stored result without re-applying.
	res, err = pushSingle(t, srv, "client-a", op1)
	if err != nil {
		t.Fatal(err)
	}
	if res.Results[0].Status != StatusDuplicate || res.Results[0].Version != "v1" {
		t.Fatalf("idempotent retry %+v", res.Results[0])
	}
	if len(srv.log) != 1 {
		t.Fatalf("idempotent retry appended oplog: %d", len(srv.log))
	}
	// Long-offline retry (20 days, inside the 30-day idempotency window).
	clock.Add(20 * 24 * 3600 * 1000)
	res, err = pushSingle(t, srv, "client-a", op1)
	if err != nil {
		t.Fatal(err)
	}
	if res.Results[0].Status != StatusDuplicate {
		t.Fatalf("long offline retry re-applied: %+v", res.Results[0])
	}

	// Update then chained update (chain parent result version is the base).
	res, err = pushSingle(t, srv, "client-a", PushOp{OpID: "op2", Op: OpUpdate, Namespace: "shop.orders", ID: "o1", BaseVersion: "v1", UpdatedFields: extJSON(t, `{"a":10}`)})
	if err != nil || res.Results[0].Status != StatusApplied || res.Results[0].Version != "v2" {
		t.Fatalf("update %+v err=%v", res, err)
	}
	res, err = pushSingle(t, srv, "client-a", PushOp{OpID: "op3", Op: OpUpdate, Namespace: "shop.orders", ID: "o1", BaseVersion: "v1", PrevOpID: "op2", UpdatedFields: extJSON(t, `{"b":20}`)})
	if err != nil || res.Results[0].Status != StatusApplied || res.Results[0].Version != "v3" {
		t.Fatalf("chained update %+v err=%v", res, err)
	}
	st := srv.docs[syncDocKey("shop.orders", "o1")]
	if st == nil || st.Version != 3 {
		t.Fatalf("server doc state %+v", st)
	}
	if av, _ := codec.Get(st.Doc, "a"); av.Int32 != 10 {
		t.Fatalf("a=%+v", av)
	}
	if bv, _ := codec.Get(st.Doc, "b"); bv.Int32 != 20 {
		t.Fatalf("b=%+v", bv)
	}

	// dependency_failed for missing and failed parents.
	res, _ = pushSingle(t, srv, "client-a", PushOp{OpID: "op4", Op: OpUpdate, Namespace: "shop.orders", ID: "o1", BaseVersion: "v3", PrevOpID: "missing", UpdatedFields: extJSON(t, `{"b":30}`)})
	if res.Results[0].Status != StatusConflict || res.Results[0].Conflict == nil || res.Results[0].Conflict.Type != "dependency_failed" {
		t.Fatalf("missing chain parent %+v", res.Results[0])
	}
	res, _ = pushSingle(t, srv, "client-a", PushOp{OpID: "op5", Op: OpUpdate, Namespace: "shop.orders", ID: "o1", BaseVersion: "v3", PrevOpID: "op4", UpdatedFields: extJSON(t, `{"b":30}`)})
	if res.Results[0].Status != StatusConflict || res.Results[0].Conflict.Type != "dependency_failed" {
		t.Fatalf("failed chain parent %+v", res.Results[0])
	}

	// Stale baseVersion yields version_mismatch with server payload.
	res, _ = pushSingle(t, srv, "client-a", PushOp{OpID: "op6", Op: OpUpdate, Namespace: "shop.orders", ID: "o1", BaseVersion: "v1", UpdatedFields: extJSON(t, `{"b":30}`)})
	if res.Results[0].Status != StatusConflict || res.Results[0].Conflict == nil || res.Results[0].Conflict.Type != "version_mismatch" {
		t.Fatalf("stale update %+v", res.Results[0])
	}
	if res.Results[0].Conflict.ServerVersion != "v3" || len(res.Results[0].Conflict.ServerDoc) == 0 {
		t.Fatalf("conflict payload %+v", res.Results[0].Conflict)
	}
	if _, err := codec.FromJSON(string(res.Results[0].Conflict.ServerDoc)); err != nil {
		t.Fatalf("conflict serverDoc parse: %v", err)
	}
	if len(srv.ConflictAudit()) == 0 {
		t.Fatalf("conflict audit empty")
	}

	// Delete then update must not resurrect the deleted doc.
	res, _ = pushSingle(t, srv, "client-b", PushOp{OpID: "del1", Op: OpDelete, Namespace: "shop.orders", ID: "o1", BaseVersion: "v3"})
	if res.Results[0].Status != StatusApplied || res.Results[0].Version != "v4" {
		t.Fatalf("delete %+v", res.Results[0])
	}
	res, _ = pushSingle(t, srv, "client-b", PushOp{OpID: "res1", Op: OpUpdate, Namespace: "shop.orders", ID: "o1", BaseVersion: "v4", UpdatedFields: extJSON(t, `{"a":99}`)})
	if res.Results[0].Status != StatusConflict || res.Results[0].Conflict.Type != "deleted" {
		t.Fatalf("resurrection update %+v", res.Results[0])
	}
	if st := srv.docs[syncDocKey("shop.orders", "o1")]; st == nil || !st.Deleted {
		t.Fatalf("doc resurrected: %+v", st)
	}
	res, _ = pushSingle(t, srv, "client-b", PushOp{OpID: "ins2", Op: OpInsert, Namespace: "shop.orders", ID: "o1", Doc: extJSON(t, `{"_id":"o1","fresh":true}`)})
	if res.Results[0].Status != StatusApplied {
		t.Fatalf("fresh insert after delete %+v", res.Results[0])
	}

	// Durable state: reopen server and retry an old op + read current doc.
	srv2, err := NewSyncServer(cfg)
	if err != nil {
		t.Fatalf("reopen server state: %v", err)
	}
	srv2.now = clock.Now
	res, err = pushSingle(t, srv2, "client-a", PushOp{OpID: "op2", Op: OpUpdate, Namespace: "shop.orders", ID: "o1", BaseVersion: "v1", UpdatedFields: extJSON(t, `{"a":11}`)})
	if err != nil || res.Results[0].Status != StatusDuplicate || res.Results[0].Version != "v2" {
		t.Fatalf("durable idempotency retry after reopen %+v err=%v", res.Results[0], err)
	}
	if st := srv2.docs[syncDocKey("shop.orders", "o1")]; st == nil || st.Deleted || st.Version != 5 {
		t.Fatalf("reopened doc state %+v", st)
	}

	// Idempotency expiry after 30+ days: old op is no longer duplicate.
	clock.Add(31 * 24 * 3600 * 1000)
	res, err = pushSingle(t, srv2, "client-a", op1)
	if err != nil {
		t.Fatal(err)
	}
	if res.Results[0].Status == StatusDuplicate {
		t.Fatalf("expired idempotency entry still duplicate")
	}
}

func TestSyncServerAtomicGroupsRollbackAndLimits(t *testing.T) {
	clock := &syncTestClock{ms: 1_700_000_000_000}
	cfg := SyncServerConfig{
		Limits: HandshakeResponse{MaxTxnGroupOps: 2, MaxPushOps: 10},
		RejectOp: func(clientID string, op PushOp) string {
			if strings.HasPrefix(op.OpID, "bad") {
				return "policy rejected"
			}
			return ""
		},
	}
	srv := newReconcileServer(t, cfg, clock)
	ctx := context.Background()
	scope := reconcileScope()
	req := PushRequest{Atomic: true, TxnGroupID: "g1", Ops: []PushOp{
		{OpID: "g1a", Op: OpInsert, Namespace: "shop.orders", ID: "a", Doc: extJSON(t, `{"_id":"a"}`)},
		{OpID: "g1b", Op: OpInsert, Namespace: "shop.orders", ID: "b", Doc: extJSON(t, `{"_id":"b"}`)},
	}}
	res, err := srv.Push(ctx, "c1", scope, req)
	if err != nil || res.GroupStatus != GroupApplied || len(res.Results) != 2 {
		t.Fatalf("group apply %+v err=%v", res, err)
	}
	for _, r := range res.Results {
		if r.Status != StatusApplied {
			t.Fatalf("group result %+v", r)
		}
	}
	if len(srv.log) != 2 || srv.log[0].TxnID != "g1" || srv.log[1].TxnID != "g1" {
		t.Fatalf("group txn adjacency %+v", srv.log)
	}
	// All-duplicate retry.
	res, err = srv.Push(ctx, "c1", scope, req)
	if err != nil || res.GroupStatus != GroupApplied {
		t.Fatalf("group retry %+v err=%v", res, err)
	}
	for _, r := range res.Results {
		if r.Status != StatusDuplicate {
			t.Fatalf("group retry status %+v", r)
		}
	}
	if len(srv.log) != 2 {
		t.Fatalf("group retry appended log %d", len(srv.log))
	}
	// Conflict in group rolls back earlier ops and oplog/idempotency.
	badGroup := PushRequest{Atomic: true, TxnGroupID: "g2", Ops: []PushOp{
		{OpID: "g2a", Op: OpInsert, Namespace: "shop.orders", ID: "c", Doc: extJSON(t, `{"_id":"c"}`)},
		{OpID: "g2b", Op: OpUpdate, Namespace: "shop.orders", ID: "missing", BaseVersion: "v1", UpdatedFields: extJSON(t, `{"x":1}`)},
	}}
	res, err = srv.Push(ctx, "c1", scope, badGroup)
	if err != nil || res.GroupStatus != GroupConflict {
		t.Fatalf("bad group %+v err=%v", res, err)
	}
	if res.Results[0].Status != StatusConflict || res.Results[0].Conflict == nil || res.Results[0].Conflict.Type != "dependency_failed" {
		t.Fatalf("bad group result0 %+v", res.Results[0])
	}
	if res.Results[1].Status != StatusConflict || res.Results[1].Conflict.Type != "deleted" {
		t.Fatalf("bad group result1 %+v", res.Results[1])
	}
	if _, ok := srv.docs[syncDocKey("shop.orders", "c")]; ok {
		t.Fatalf("rolled back insert leaked")
	}
	if len(srv.log) != 2 {
		t.Fatalf("rolled back group appended log: %d", len(srv.log))
	}
	if _, ok := srv.idem["c1|g2a"]; ok {
		t.Fatalf("rolled back group stored idempotency")
	}
	// Rejected group.
	rejGroup := PushRequest{Atomic: true, TxnGroupID: "g3", Ops: []PushOp{
		{OpID: "g3a", Op: OpInsert, Namespace: "shop.orders", ID: "d", Doc: extJSON(t, `{"_id":"d"}`)},
		{OpID: "bad-g3b", Op: OpInsert, Namespace: "shop.orders", ID: "e", Doc: extJSON(t, `{"_id":"e"}`)},
	}}
	res, err = srv.Push(ctx, "c1", scope, rejGroup)
	if err != nil || res.GroupStatus != GroupRejected {
		t.Fatalf("rejected group %+v err=%v", res, err)
	}
	if res.Results[0].Status != StatusRejected || res.Results[1].Status != StatusRejected {
		t.Fatalf("rejected group results %+v", res.Results)
	}
	if _, ok := srv.docs[syncDocKey("shop.orders", "d")]; ok {
		t.Fatalf("rejected group insert leaked")
	}
	// Group size bound.
	tooBig := PushRequest{Atomic: true, TxnGroupID: "g4", Ops: []PushOp{
		{OpID: "x1", Op: OpInsert, Namespace: "n", ID: "1", Doc: extJSON(t, `{"_id":"1"}`)},
		{OpID: "x2", Op: OpInsert, Namespace: "n", ID: "2", Doc: extJSON(t, `{"_id":"2"}`)},
		{OpID: "x3", Op: OpInsert, Namespace: "n", ID: "3", Doc: extJSON(t, `{"_id":"3"}`)},
	}}
	if _, err := srv.Push(ctx, "c1", scope, tooBig); err == nil {
		t.Fatalf("over-limit group accepted")
	} else if se, ok := err.(*SyncError); !ok || se.Code != ErrBadRequest {
		t.Fatalf("over-limit group err %v", err)
	}
	// Non-atomic per-op error isolation.
	res, err = srv.Push(ctx, "c1", scope, PushRequest{Ops: []PushOp{
		{OpID: "iso1", Op: OpInsert, Namespace: "shop.orders", ID: "iso", Doc: extJSON(t, `{"_id":"iso"}`)},
		{OpID: "iso2", Op: OpUpdate, Namespace: "shop.orders", ID: "nope", BaseVersion: "v1", UpdatedFields: extJSON(t, `{"x":1}`)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Results[0].Status != StatusApplied || res.Results[1].Status != StatusConflict {
		t.Fatalf("per-op isolation %+v", res.Results)
	}
}

func TestSyncServerConflictPoliciesLWWUniqueAndAudit(t *testing.T) {
	clock := &syncTestClock{ms: 1_700_000_000_000}

	// LWW tiebreak must converge regardless of arrival order.
	lwwFinal := func(order []struct{ client, val string }) core.Document {
		srv := newReconcileServer(t, SyncServerConfig{ConflictPolicy: ConflictLWW}, clock)
		res, err := pushSingle(t, srv, "seed", PushOp{OpID: "seed", Op: OpInsert, Namespace: "shop.docs", ID: "d", Doc: extJSON(t, `{"_id":"d","x":"0","y":"0","keep":7}`)})
		if err != nil || res.Results[0].Status != StatusApplied {
			t.Fatalf("seed: %+v %v", res, err)
		}
		first := true
		var lastResult OpResult
		for _, ent := range order {
			base := "v1"
			if !first {
				base = "v1"
			}
			first = false
			op := PushOp{OpID: "u-" + ent.client, Op: OpUpdate, Namespace: "shop.docs", ID: "d", BaseVersion: base, HLC: uint64(clock.Now() + 100), UpdatedFields: extJSON(t, fmt.Sprintf(`{"x":%q,"y":%q}`, ent.val, ent.val))}
			res, err := pushSingle(t, srv, ent.client, op)
			if err != nil {
				t.Fatalf("lww op: %v", err)
			}
			lastResult = res.Results[0]
			if res.Results[0].Status == StatusApplied || res.Results[0].Status == StatusAppliedMerged {
				// accepted
			} else {
				t.Fatalf("lww op rejected: %+v", res.Results[0])
			}
		}
		if lastResult.Status != StatusAppliedMerged {
			t.Fatalf("second concurrent update should be applied_merged, got %+v", lastResult)
		}
		st := srv.docs[syncDocKey("shop.docs", "d")]
		return st.Doc
	}
	docA := lwwFinal([]struct{ client, val string }{{"alice", "alice"}, {"bob", "bob"}})
	docB := lwwFinal([]struct{ client, val string }{{"bob", "bob"}, {"alice", "alice"}})
	xA, _ := codec.Get(docA, "x")
	xB, _ := codec.Get(docB, "x")
	if xA.Str != "bob" || xB.Str != "bob" {
		t.Fatalf("LWW tiebreak not deterministic by clientId: %q vs %q", xA.Str, xB.Str)
	}
	yA, _ := codec.Get(docA, "y")
	if yA.Str != "bob" {
		t.Fatalf("LWW y=%q want bob", yA.Str)
	}
	keepA, _ := codec.Get(docA, "keep")
	if keepA.Int32 != 7 {
		t.Fatalf("untouched field lost: %+v", keepA)
	}

	// merge_ops combines stale delta onto server doc.
	mergeSrv := newReconcileServer(t, SyncServerConfig{ConflictPolicy: ConflictMergeOps}, clock)
	_, _ = pushSingle(t, mergeSrv, "c1", PushOp{OpID: "i", Op: OpInsert, Namespace: "shop.docs", ID: "m", Doc: extJSON(t, `{"_id":"m","a":1,"b":1}`)})
	res, _ := pushSingle(t, mergeSrv, "alice", PushOp{OpID: "u1", Op: OpUpdate, Namespace: "shop.docs", ID: "m", BaseVersion: "v1", UpdatedFields: extJSON(t, `{"a":2}`)})
	if res.Results[0].Status != StatusApplied {
		t.Fatalf("merge seed update %+v", res.Results[0])
	}
	res, _ = pushSingle(t, mergeSrv, "bob", PushOp{OpID: "u2", Op: OpUpdate, Namespace: "shop.docs", ID: "m", BaseVersion: "v1", UpdatedFields: extJSON(t, `{"b":3}`)})
	if res.Results[0].Status != StatusAppliedMerged || res.Results[0].Version != "v3" {
		t.Fatalf("merge_ops conflict %+v", res.Results[0])
	}
	md := mergeSrv.docs[syncDocKey("shop.docs", "m")].Doc
	av, _ := codec.Get(md, "a")
	bv, _ := codec.Get(md, "b")
	if av.Int32 != 2 || bv.Int32 != 3 {
		t.Fatalf("merge_ops result a=%v b=%v", av, bv)
	}

	// CRDT merge via MergeDoc schema (GCounter max).
	c1 := GCounter{}
	c1.IncrementBy(1, 1)
	enc1, err := EncodeCRDTField(c1)
	if err != nil {
		t.Fatal(err)
	}
	c2 := c1.Clone()
	c2.IncrementBy(1, 2)
	enc2, _ := EncodeCRDTField(c2)
	seedDoc := core.Document{{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "g"}}, {Key: "likes", Value: enc1}}
	seedJSON, _ := codec.ToExtendedJSON(seedDoc)
	clientDoc := core.Document{{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "g"}}, {Key: "likes", Value: enc2}}
	clientJSON, _ := codec.ToExtendedJSON(clientDoc)
	crdtSrv := newReconcileServer(t, SyncServerConfig{ConflictPolicy: ConflictCRDT, CRDTSchema: CRDTSchema{"likes": CRDTGCounter}}, clock)
	_, _ = pushSingle(t, crdtSrv, "c1", PushOp{OpID: "ci", Op: OpInsert, Namespace: "shop.docs", ID: "g", Doc: []byte(seedJSON)})
	res, _ = pushSingle(t, crdtSrv, "c2", PushOp{OpID: "cu", Op: OpReplace, Namespace: "shop.docs", ID: "g", BaseVersion: "v0", Doc: []byte(clientJSON)})
	if res.Results[0].Status != StatusAppliedMerged {
		t.Fatalf("crdt conflict %+v", res.Results[0])
	}
	gd := crdtSrv.docs[syncDocKey("shop.docs", "g")].Doc
	lv, _ := codec.Get(gd, "likes")
	var mergedCount GCounter
	if err := mergedCount.UnmarshalBinary(lv.Bytes); err != nil || mergedCount.Value() != 3 {
		t.Fatalf("crdt merged likes value=%d err=%v", mergedCount.Value(), err)
	}

	// Custom/wasm resolver hook.
	wasmSrv := newReconcileServer(t, SyncServerConfig{
		ConflictPolicy: ConflictWASM,
		ResolveConflict: func(ctx context.Context, clientID string, op PushOp, serverDoc core.Document, serverVersion string) (core.Document, bool, error) {
			return serverDoc, true, nil
		},
	}, clock)
	_, _ = pushSingle(t, wasmSrv, "c1", PushOp{OpID: "wi", Op: OpInsert, Namespace: "shop.docs", ID: "w", Doc: extJSON(t, `{"_id":"w","v":1}`)})
	res, _ = pushSingle(t, wasmSrv, "c2", PushOp{OpID: "wu", Op: OpUpdate, Namespace: "shop.docs", ID: "w", BaseVersion: "v0", UpdatedFields: extJSON(t, `{"v":2}`)})
	if res.Results[0].Status != StatusAppliedMerged {
		t.Fatalf("wasm conflict resolver %+v", res.Results[0])
	}

	// Unique constraints and conflict audit cap.
	uniSrv := newReconcileServer(t, SyncServerConfig{
		UniqueConstraints: map[string][]UniqueConstraint{"shop.users": {{Name: "email_uq", Fields: []string{"email"}}}},
		ConflictAuditCap:  2,
	}, clock)
	_, _ = pushSingle(t, uniSrv, "c1", PushOp{OpID: "u1", Op: OpInsert, Namespace: "shop.users", ID: "u1", Doc: extJSON(t, `{"_id":"u1","email":"a@x"}`)})
	res, _ = pushSingle(t, uniSrv, "c1", PushOp{OpID: "u2", Op: OpInsert, Namespace: "shop.users", ID: "u2", Doc: extJSON(t, `{"_id":"u2","email":"a@x"}`)})
	if res.Results[0].Status != StatusConflict || res.Results[0].Conflict == nil || res.Results[0].Conflict.Type != "duplicate_key" || !strings.Contains(res.Results[0].Conflict.Reason, "email_uq") {
		t.Fatalf("unique constraint conflict %+v", res.Results[0])
	}
	// Generate more conflicts than the audit cap.
	for i := 0; i < 4; i++ {
		_, _ = pushSingle(t, uniSrv, "c1", PushOp{OpID: fmt.Sprintf("bad%d", i), Op: OpUpdate, Namespace: "shop.users", ID: "missing", BaseVersion: "v1", UpdatedFields: extJSON(t, `{"email":"z"}`)})
	}
	audit := uniSrv.ConflictAudit()
	if len(audit) != 2 {
		t.Fatalf("conflict audit cap not enforced: len=%d", len(audit))
	}
}

func TestSyncServerPushSchemaAndAtomicStreamInterop(t *testing.T) {
	clock := &syncTestClock{ms: 1_700_000_000_000}
	srv := newReconcileServer(t, SyncServerConfig{
		ValidateSchema: func(ctx context.Context, clientID string, scope Scope, op PushOp, doc core.Document, serverVersion string) error {
			if v, ok := codec.Get(doc, "bad"); ok && v.Kind == core.KindBool && v.Bool {
				return fmt.Errorf("schema_outdated: field bad forbidden")
			}
			return nil
		},
	}, clock)
	scope := reconcileScope()
	res, err := srv.Push(context.Background(), "c1", scope, PushRequest{Ops: []PushOp{{OpID: "s1", Op: OpInsert, Namespace: "shop.s", ID: "x", Doc: extJSON(t, `{"_id":"x","bad":true}`)}}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Results[0].Status != StatusConflict || res.Results[0].Conflict == nil || res.Results[0].Conflict.Type != "schema_outdated" {
		t.Fatalf("schema conflict %+v", res.Results[0])
	}
	if _, ok := srv.docs[syncDocKey("shop.s", "x")]; ok {
		t.Fatalf("schema-rejected doc applied")
	}

	// SyncSession client interop with SyncServer transport.
	sess := &SyncSession{ClientID: "client-x", Scope: scope, Transport: srv}
	hs, err := sess.Handshake(HandshakeRequest{ProtocolVersion: 1})
	if err != nil || hs.ProtocolVersion != 1 {
		t.Fatalf("handshake via SyncSession %+v err=%v", hs, err)
	}
	pres, err := sess.Push(PushRequest{Ops: []PushOp{{OpID: "cli1", Op: OpInsert, Namespace: "shop.s", ID: "ok", Doc: extJSON(t, `{"_id":"ok","n":1}`)}}})
	if err != nil || pres.Results[0].Status != StatusApplied {
		t.Fatalf("session push %+v err=%v", pres, err)
	}
	batch, err := sess.Pull("", 100, 1<<20)
	if err != nil || len(batch.Changes) != 1 || batch.Changes[0].ID != "ok" {
		t.Fatalf("session pull %+v err=%v", batch, err)
	}

	// Live stream delivers a pushed change and closes on cancel.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := srv.Stream(ctx, "c1", scope, batch.Checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(20 * time.Millisecond)
		_, _ = srv.Push(context.Background(), "c1", scope, PushRequest{Ops: []PushOp{{OpID: "stream1", Op: OpInsert, Namespace: "shop.s", ID: "streamed", Doc: extJSON(t, `{"_id":"streamed","n":2}`)}}})
	}()
	select {
	case got, ok := <-ch:
		if !ok || len(got.Changes) != 1 || got.Changes[0].ID != "streamed" {
			t.Fatalf("stream batch %+v ok=%v", got, ok)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for stream change")
	}
}
