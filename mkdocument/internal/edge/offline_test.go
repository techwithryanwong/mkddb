package edge_test

import (
	"bytes"
	mrand "math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/edge"
)

type otXorCipher struct{ key byte }

func (c otXorCipher) Encrypt(p []byte) ([]byte, error) {
	out := make([]byte, len(p))
	for i, b := range p {
		out[i] = b ^ c.key
	}
	return out, nil
}
func (c otXorCipher) Decrypt(p []byte) ([]byte, error) {
	out := make([]byte, len(p))
	for i, b := range p {
		out[i] = b ^ c.key
	}
	return out, nil
}

func otPayload(t *testing.T, d core.Document) []byte {
	t.Helper()
	b, err := codec.EncodeBSON(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func otDelta(t *testing.T, fields map[string]core.Value) []byte {
	t.Helper()
	b, err := edge.EncodeUpdateDelta(fields)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func otDoc(t *testing.T, raw []byte) core.Document {
	t.Helper()
	d, err := codec.DecodeBSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func otInt(v int32) core.Value  { return core.Value{Kind: core.KindInt32, Int32: v} }
func otStr(v string) core.Value { return core.Value{Kind: core.KindString, Str: v} }

func TestOfflineFileStorePersistenceEncryptionTornTailAndInflightReset(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "outbox.log")
	cipher := otXorCipher{key: 0x5a}
	store := &edge.FileOutboxStore{Path: path, Cipher: cipher}
	q, err := edge.OpenOfflineQueue(store)
	if err != nil {
		t.Fatal(err)
	}
	marker := "SECRET-OUTBOX-PAYLOAD-MARKER-42"
	op1 := edge.PendingOp{ClientID: "c1", OpID: "op-1", ScopeID: "s1", Namespace: "app.tasks", ID: "doc1", Op: edge.OpInsert, Payload: otPayload(t, core.Document{{Key: "note", Value: otStr(marker)}})}
	op2 := edge.PendingOp{ClientID: "c1", OpID: "op-2", ScopeID: "s1", Namespace: "app.tasks", ID: "doc2", Op: edge.OpUpdate, UpdatedFields: otDelta(t, map[string]core.Value{"a": otInt(1)})}
	if err := q.Enqueue(op1); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(op2); err != nil {
		t.Fatal(err)
	}
	// File contains no plaintext marker and starts with our frame magic.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(marker)) {
		t.Fatal("plaintext outbox payload found in encrypted file")
	}
	if !bytes.HasPrefix(raw, []byte("MKO1")) {
		t.Fatalf("outbox frame magic missing: %q", raw[:min(len(raw), 8)])
	}
	// Duplicate opId rejected.
	if err := q.Enqueue(op2); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("duplicate op error=%v", err)
	}
	// Reopen restores durable ops.
	if err := q.MarkInflight("op-1"); err != nil {
		t.Fatal(err)
	}
	q2, err := edge.OpenOfflineQueue(store)
	if err != nil {
		t.Fatal(err)
	}
	if len(q2.Ops) != 2 {
		t.Fatalf("reopened ops=%d want 2", len(q2.Ops))
	}
	if q2.Ops[0].OpID != "op-1" || q2.Ops[0].Payload == nil || q2.Ops[1].OpID != "op-2" {
		t.Fatalf("reopened queue wrong: %+v", q2.Ops)
	}
	if q2.Ops[0].State != edge.OutboxPending {
		t.Fatalf("inflight op not reset to pending on reopen: %s", q2.Ops[0].State)
	}
	// Missing/wrong cipher fails load with a corrupt error (never silently returns data).
	if _, err := (&edge.FileOutboxStore{Path: path}).Load(); err == nil || !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("missing cipher load err=%v", err)
	}
	if _, err := (&edge.FileOutboxStore{Path: path, Cipher: otXorCipher{key: 0x33}}).Load(); err == nil || !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("wrong cipher load err=%v", err)
	}
	// Append a torn tail frame; load ignores it and keeps earlier records.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte("MKO1\xff\x00\x00\x00\x01\x02"))
	_ = f.Close()
	ops, err := store.Load()
	if err != nil || len(ops) != 2 {
		t.Fatalf("torn tail load ops=%d err=%v", len(ops), err)
	}

	// Atomic apply fallback on the file store: apply failure rolls back both
	// memory and durable queue.
	op3 := edge.PendingOp{ClientID: "c1", OpID: "op-3", Namespace: "app.tasks", ID: "doc3", Op: edge.OpInsert, Payload: otPayload(t, core.Document{{Key: "v", Value: otInt(3)}})}
	if err := q2.EnqueueAtomic(func() error { return errApplyBoom }, op3); !core.IsKind(err, core.KindInternal) && err != errApplyBoom {
		t.Fatalf("apply failure err=%v", err)
	}
	if len(q2.Ops) != 2 {
		t.Fatalf("failed atomic enqueue modified memory queue: %d", len(q2.Ops))
	}
	ops, _ = store.Load()
	if len(ops) != 2 {
		t.Fatalf("failed atomic enqueue left durable record: %d", len(ops))
	}
	if err := q2.EnqueueAtomic(nil, op3); err != nil {
		t.Fatal(err)
	}
	ops, _ = store.Load()
	if len(ops) != 3 || ops[2].OpID != "op-3" {
		t.Fatalf("successful atomic enqueue durable ops=%+v", ops)
	}
	// Trim persists.
	if err := q2.TrimAcked([]string{"op-1", "op-2"}); err != nil {
		t.Fatal(err)
	}
	if len(q2.Ops) != 1 || q2.Ops[0].OpID != "op-3" {
		t.Fatalf("trimmed ops=%+v", q2.Ops)
	}
	q3, err := edge.OpenOfflineQueue(store)
	if err != nil {
		t.Fatal(err)
	}
	if len(q3.Ops) != 1 || q3.Ops[0].OpID != "op-3" {
		t.Fatalf("trim not persisted: %+v", q3.Ops)
	}
}

var errApplyBoom = &core.Error{Kind: core.KindInternal, Msg: "apply boom"}

type otFailStore struct {
	edge.MemoryOutboxStore
	appendErr error
}

func (s *otFailStore) Append(op edge.PendingOp) error {
	if s.appendErr != nil {
		return s.appendErr
	}
	return s.MemoryOutboxStore.Append(op)
}

func TestOfflineQueueChainGroupBoundsAtomicAndPersistence(t *testing.T) {
	store := edge.NewMemoryOutboxStore()
	q, err := edge.OpenOfflineQueue(store)
	if err != nil {
		t.Fatal(err)
	}
	q.MaxOps = 20
	q.MaxBytes = 4096
	// Chain rule + original baseVersion preservation.
	op1 := edge.PendingOp{ClientID: "c1", ScopeID: "s", OpID: "a1", Namespace: "ns", ID: "d1", Op: edge.OpInsert, BaseVersion: "v1", Payload: otPayload(t, core.Document{{Key: "n", Value: otInt(1)}})}
	if err := q.Enqueue(op1); err != nil {
		t.Fatal(err)
	}
	op2 := edge.PendingOp{ClientID: "c1", ScopeID: "s", OpID: "a2", Namespace: "ns", ID: "d1", Op: edge.OpUpdate, BaseVersion: "WRONG", UpdatedFields: otDelta(t, map[string]core.Value{"x": otInt(1)})}
	if err := q.Enqueue(op2); err != nil {
		t.Fatal(err)
	}
	// Another doc interleaves; per-doc chain still connects d1 ops across docs.
	other := edge.PendingOp{ClientID: "c1", ScopeID: "s", OpID: "b1", Namespace: "ns", ID: "d2", Op: edge.OpInsert, Payload: otPayload(t, core.Document{{Key: "n", Value: otInt(2)}})}
	if err := q.Enqueue(other); err != nil {
		t.Fatal(err)
	}
	op3 := edge.PendingOp{ClientID: "c1", ScopeID: "s", OpID: "a3", Namespace: "ns", ID: "d1", Op: edge.OpUpdate, UpdatedFields: otDelta(t, map[string]core.Value{"x": otInt(2)})}
	if err := q.Enqueue(op3); err != nil {
		t.Fatal(err)
	}
	if len(q.Ops) != 4 {
		t.Fatalf("ops=%d", len(q.Ops))
	}
	if q.Ops[1].PrevOpID != "a1" || q.Ops[1].BaseVersion != "v1" {
		t.Fatalf("op2 chain/base wrong: %+v", q.Ops[1])
	}
	if q.Ops[3].PrevOpID != "a2" || q.Ops[3].BaseVersion != "v1" {
		t.Fatalf("op3 chain/base wrong: %+v", q.Ops[3])
	}
	// Invalid chain crossing docs rejected.
	badChain := edge.PendingOp{ClientID: "c1", ScopeID: "s", OpID: "bad", Namespace: "ns", ID: "d3", Op: edge.OpUpdate, PrevOpID: "a1", UpdatedFields: otDelta(t, map[string]core.Value{"x": otInt(1)})}
	if err := q.Enqueue(badChain); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("cross-doc chain err=%v", err)
	}

	// Atomic txn group queueing keeps group ops contiguous even when unrelated
	// ops are queued between members.
	g1 := edge.PendingOp{ClientID: "c1", OpID: "g1", Namespace: "ns", ID: "g-doc1", Op: edge.OpUpdate, UpdatedFields: otDelta(t, map[string]core.Value{"k": otInt(1)})}
	if err := q.Enqueue(g1); err != nil {
		t.Fatal(err)
	}
	u := edge.PendingOp{ClientID: "c1", OpID: "u1", Namespace: "ns", ID: "u-doc", Op: edge.OpInsert, Payload: otPayload(t, core.Document{{Key: "v", Value: otInt(9)}})}
	if err := q.Enqueue(u); err != nil {
		t.Fatal(err)
	}
	q.Ops[len(q.Ops)-1].TxnGroupID = "" // ensure unrelated
	g2 := edge.PendingOp{ClientID: "c1", OpID: "g2", TxnGroupID: "grp", Namespace: "ns", ID: "g-doc2", Op: edge.OpUpdate, UpdatedFields: otDelta(t, map[string]core.Value{"k": otInt(2)})}
	// mark g1 in group via a prepared group enqueue instead: use EnqueueGroup for fresh group
	grpOps := []edge.PendingOp{
		{ClientID: "c1", OpID: "grp-1", Namespace: "ns", ID: "gd1", Op: edge.OpInsert, Payload: otPayload(t, core.Document{{Key: "v", Value: otInt(1)}})},
		{ClientID: "c1", OpID: "grp-2", Namespace: "ns", ID: "gd2", Op: edge.OpInsert, Payload: otPayload(t, core.Document{{Key: "v", Value: otInt(2)}})},
	}
	if err := q.EnqueueGroup("grp", grpOps); err != nil {
		t.Fatal(err)
	}
	grp3 := edge.PendingOp{ClientID: "c1", OpID: "grp-3", Namespace: "ns", ID: "gd3", Op: edge.OpUpdate, TxnGroupID: "grp", UpdatedFields: otDelta(t, map[string]core.Value{"k": otInt(3)})}
	if err := q.Enqueue(grp3); err != nil {
		t.Fatal(err)
	}
	u2 := edge.PendingOp{ClientID: "c1", OpID: "u2", Namespace: "ns", ID: "u-doc2", Op: edge.OpInsert, Payload: otPayload(t, core.Document{{Key: "v", Value: otInt(4)}})}
	if err := q.Enqueue(u2); err != nil {
		t.Fatal(err)
	}
	// Locate group positions: contiguous.
	var groupPos []int
	for i := range q.Ops {
		if q.Ops[i].TxnGroupID == "grp" {
			groupPos = append(groupPos, i)
		}
	}
	if len(groupPos) != 3 || groupPos[1] != groupPos[0]+1 || groupPos[2] != groupPos[0]+2 {
		t.Fatalf("txn group not contiguous: positions=%v ops=%+v", groupPos, q.Ops)
	}
	// Duplicate opid in group rejected.
	if err := q.EnqueueGroup("grp2", []edge.PendingOp{{ClientID: "c1", OpID: "grp-1", Namespace: "ns", ID: "x", Op: edge.OpInsert}}); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("group duplicate err=%v", err)
	}
	// Group too large rejected.
	tooMany := make([]edge.PendingOp, edge.MaxTxnGroupOps+1)
	for i := range tooMany {
		tooMany[i] = edge.PendingOp{ClientID: "c1", OpID: "many-" + string(rune('a'+i%26)), Namespace: "ns", ID: "m", Op: edge.OpInsert}
	}
	if err := q.EnqueueGroup("big", tooMany); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("oversize group err=%v", err)
	}
	// g2 unused
	_ = g2

	// Partial group ack: group ops keep their acked member until all acked.
	if err := q.TrimAcked([]string{"grp-1", "grp-2"}); err != nil {
		t.Fatal(err)
	}
	kept1, kept2 := false, false
	for _, op := range q.Ops {
		if op.OpID == "grp-1" {
			kept1 = true
		}
		if op.OpID == "grp-2" {
			kept2 = true
		}
	}
	if !kept1 || !kept2 {
		t.Fatalf("partially acked group trimmed early: %+v", q.Ops)
	}
	if err := q.TrimAcked([]string{"grp-1", "grp-2", "grp-3"}); err != nil {
		t.Fatal(err)
	}
	for _, op := range q.Ops {
		if op.TxnGroupID == "grp" {
			t.Fatalf("fully acked group still queued: %+v", op)
		}
	}
	// Unacked ops are never trimmed.
	if err := q.TrimAcked([]string{"not-an-op"}); err != nil {
		t.Fatal(err)
	}
	if len(q.Ops) == 0 {
		t.Fatal("trim removed unacked ops")
	}

	// Quota bounds: MaxOps rejects and never evicts pending; trim frees space.
	q.MaxOps = len(q.Ops) + 1
	if err := q.Enqueue(edge.PendingOp{ClientID: "c1", OpID: "fill", Namespace: "ns", ID: "fill", Op: edge.OpInsert}); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(edge.PendingOp{ClientID: "c1", OpID: "over", Namespace: "ns", ID: "over", Op: edge.OpInsert}); !core.IsKind(err, core.KindStorageFull) {
		t.Fatalf("op quota err=%v", err)
	}
	if len(q.Ops) != q.MaxOps {
		t.Fatalf("ops mutated on quota rejection: %d", len(q.Ops))
	}
	if err := q.TrimAcked([]string{"fill"}); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(edge.PendingOp{ClientID: "c1", OpID: "over", Namespace: "ns", ID: "over", Op: edge.OpInsert}); err != nil {
		t.Fatalf("enqueue after trim: %v", err)
	}
	// Byte bound.
	q.MaxOps = 0
	q.MaxBytes = 10
	if err := q.Enqueue(edge.PendingOp{ClientID: "c1", OpID: "huge", Namespace: "ns", ID: "huge", Op: edge.OpInsert, Payload: make([]byte, 64)}); !core.IsKind(err, core.KindStorageFull) {
		t.Fatalf("byte quota err=%v", err)
	}

	// Atomic apply fallback with MemoryOutboxStore: apply failure rolls back;
	// store append failure means apply is never called.
	store2 := edge.NewMemoryOutboxStore()
	q2, _ := edge.OpenOfflineQueue(store2)
	applyCalled := false
	op := edge.PendingOp{ClientID: "c1", OpID: "atomic", Namespace: "ns", ID: "adoc", Op: edge.OpInsert, Payload: []byte("x")}
	if err := q2.EnqueueAtomic(func() error { applyCalled = true; return errApplyBoom }, op); err != errApplyBoom {
		t.Fatalf("atomic apply err=%v", err)
	}
	if !applyCalled || len(q2.Ops) != 0 {
		t.Fatalf("atomic rollback failed called=%v ops=%d", applyCalled, len(q2.Ops))
	}
	if ops, _ := store2.Load(); len(ops) != 0 {
		t.Fatalf("atomic rollback durable ops=%d", len(ops))
	}
	applyCalled = false
	if err := q2.EnqueueAtomic(func() error { applyCalled = true; return nil }, op); err != nil {
		t.Fatal(err)
	}
	if !applyCalled || len(q2.Ops) != 1 {
		t.Fatalf("atomic success failed called=%v ops=%d", applyCalled, len(q2.Ops))
	}
	failStore := &otFailStore{appendErr: &core.Error{Kind: core.KindIO, Msg: "disk full"}}
	q3, _ := edge.OpenOfflineQueue(failStore)
	applyCalled = false
	opAtomic2 := edge.PendingOp{ClientID: "c1", OpID: "atomic2", Namespace: "ns", ID: "adoc2", Op: edge.OpInsert, Payload: []byte("x")}
	if err := q3.EnqueueAtomic(func() error { applyCalled = true; return nil }, opAtomic2); err == nil {
		t.Fatal("append failure expected")
	}
	if applyCalled || len(q3.Ops) != 0 {
		t.Fatalf("append failure should not apply or queue: called=%v ops=%d", applyCalled, len(q3.Ops))
	}
}

func TestOfflineCoalesceBackoffPauseOverlayCacheAndLocks(t *testing.T) {
	store := edge.NewMemoryOutboxStore()
	q, _ := edge.OpenOfflineQueue(store)
	// Consecutive pure $set updates on the same field/doc coalesce, preserving
	// the latest value and keeper op ID. (Unchained pending ops: Enqueue would
	// chain them, and dependency chains are never coalesced.)
	u1 := edge.PendingOp{ClientID: "c1", OpID: "u1", Namespace: "ns", ID: "d1", Op: edge.OpUpdate, BaseVersion: "v1", State: edge.OutboxPending, UpdatedFields: otDelta(t, map[string]core.Value{"a": otInt(1)})}
	u2 := edge.PendingOp{ClientID: "c1", OpID: "u2", Namespace: "ns", ID: "d1", Op: edge.OpUpdate, BaseVersion: "v1", State: edge.OutboxPending, UpdatedFields: otDelta(t, map[string]core.Value{"a": otInt(2)})}
	fmtVal := edge.PendingOp{ClientID: "c1", OpID: "fmt", Namespace: "ns", ID: "d1", Op: edge.OpUpdate, BaseVersion: "v1", State: edge.OutboxPending, UpdatedFields: otDelta(t, map[string]core.Value{"a": otInt(3), "b": otInt(4)})}
	diffField := edge.PendingOp{ClientID: "c1", OpID: "df", Namespace: "ns", ID: "d1", Op: edge.OpUpdate, BaseVersion: "v1", State: edge.OutboxPending, UpdatedFields: otDelta(t, map[string]core.Value{"c": otInt(5)})}
	q.Ops = []edge.PendingOp{u1, u2, fmtVal, diffField}
	// u2 sets only field a (present in u1) -> coalesce u2 into u1.
	// fmt sets b not present in u1 -> no coalesce (same-field-only boundary).
	// diffField sets c not present -> no coalesce.
	if err := q.Coalesce(); err != nil {
		t.Fatal(err)
	}
	if len(q.Ops) != 3 || q.Ops[0].OpID != "u1" || q.Ops[1].OpID != "fmt" || q.Ops[2].OpID != "df" {
		t.Fatalf("coalesced ops=%+v", q.Ops)
	}
	delta1, err := codec.FromJSON(string(q.Ops[0].UpdatedFields))
	if err != nil {
		t.Fatal(err)
	}
	v, _ := codec.Get(delta1, "a")
	if v.Int32 != 2 {
		t.Fatalf("coalesced value=%+v want 2", v)
	}
	// Non-$set operator delta is never coalesced.
	q4, _ := edge.OpenOfflineQueue(edge.NewMemoryOutboxStore())
	incDoc, _ := codec.FromJSON(`{"$inc":{"counter":1}}`)
	incDelta, _ := codec.ToExtendedJSON(incDoc)
	inc := edge.PendingOp{ClientID: "c1", OpID: "inc1", Namespace: "ns", ID: "d9", Op: edge.OpUpdate, UpdatedFields: []byte(incDelta)}
	inc2 := inc
	inc2.OpID = "inc2"
	inc2.PrevOpID = "" // bypass chain validation by direct append for coalesce boundary test
	q4.Ops = []edge.PendingOp{inc, inc2}
	if err := q4.Coalesce(); err != nil {
		t.Fatal(err)
	}
	if len(q4.Ops) != 2 {
		t.Fatalf("$inc ops coalesced: %+v", q4.Ops)
	}
	// Dependency-chain members are never coalesced.
	q5, _ := edge.OpenOfflineQueue(edge.NewMemoryOutboxStore())
	chainA := edge.PendingOp{ClientID: "c1", OpID: "a", Namespace: "ns", ID: "d5", Op: edge.OpUpdate, UpdatedFields: otDelta(t, map[string]core.Value{"x": otInt(1)})}
	chainB := edge.PendingOp{ClientID: "c1", OpID: "b", Namespace: "ns", ID: "d5", Op: edge.OpUpdate, PrevOpID: "a", UpdatedFields: otDelta(t, map[string]core.Value{"x": otInt(2)})}
	chainC := edge.PendingOp{ClientID: "c1", OpID: "c", Namespace: "ns", ID: "d5", Op: edge.OpUpdate, PrevOpID: "b", UpdatedFields: otDelta(t, map[string]core.Value{"x": otInt(3)})}
	q5.Ops = []edge.PendingOp{chainA, chainB, chainC}
	if err := q5.Coalesce(); err != nil {
		t.Fatal(err)
	}
	if len(q5.Ops) != 3 {
		t.Fatalf("dependency chain coalesced: %+v", q5.Ops)
	}
	// Different document is never coalesced even with same field.
	q7, _ := edge.OpenOfflineQueue(edge.NewMemoryOutboxStore())
	q7.Ops = []edge.PendingOp{
		{ClientID: "c1", OpID: "d1", Namespace: "ns", ID: "docA", Op: edge.OpUpdate, State: edge.OutboxPending, UpdatedFields: otDelta(t, map[string]core.Value{"x": otInt(1)})},
		{ClientID: "c1", OpID: "d2", Namespace: "ns", ID: "docB", Op: edge.OpUpdate, State: edge.OutboxPending, UpdatedFields: otDelta(t, map[string]core.Value{"x": otInt(2)})},
	}
	if err := q7.Coalesce(); err != nil || len(q7.Ops) != 2 {
		t.Fatalf("cross-doc coalesce ops=%+v err=%v", q7.Ops, err)
	}
	// Txn group members are never coalesced.
	q8, _ := edge.OpenOfflineQueue(edge.NewMemoryOutboxStore())
	q8.Ops = []edge.PendingOp{
		{ClientID: "c1", OpID: "t1", TxnGroupID: "g", Namespace: "ns", ID: "docG", Op: edge.OpUpdate, State: edge.OutboxPending, UpdatedFields: otDelta(t, map[string]core.Value{"x": otInt(1)})},
		{ClientID: "c1", OpID: "t2", TxnGroupID: "g", Namespace: "ns", ID: "docG", Op: edge.OpUpdate, State: edge.OutboxPending, UpdatedFields: otDelta(t, map[string]core.Value{"x": otInt(2)})},
	}
	if err := q8.Coalesce(); err != nil || len(q8.Ops) != 2 {
		t.Fatalf("txn group coalesced ops=%+v err=%v", q8.Ops, err)
	}

	// Exponential backoff range + cap + jitter bounds.
	rng := mrand.New(mrand.NewSource(7))
	delay1, err := q4.RecordRetry("inc1", 1000, 0, rng, nil)
	if err != nil {
		t.Fatal(err)
	}
	if delay1 < 800*time.Millisecond || delay1 > 1200*time.Millisecond {
		t.Fatalf("first retry delay=%v want 1s±20%%", delay1)
	}
	if q4.Ops[0].Retries != 1 || q4.Ops[0].NextAttemptMS != 1000+delay1.Milliseconds() {
		t.Fatalf("retry state=%+v delay=%v", q4.Ops[0], delay1)
	}
	if q4.RetryEligible(&q4.Ops[0], q4.Ops[0].NextAttemptMS-1) || !q4.RetryEligible(&q4.Ops[0], q4.Ops[0].NextAttemptMS) {
		t.Fatal("retry eligibility boundary wrong")
	}
	baseDelay := func(r uint32) time.Duration {
		b := time.Second
		for i := uint32(1); i < r; i++ {
			b *= 2
			if b >= 5*time.Minute {
				return 5 * time.Minute
			}
		}
		return b
	}
	for r := uint32(1); r <= 12; r++ {
		d := edge.OutboxBackoffDelay(r, 0, rng)
		base := baseDelay(r)
		lo := time.Duration(float64(base) * 0.8)
		hi := time.Duration(float64(base) * 1.2)
		if d < lo || d > hi {
			t.Fatalf("backoff retry=%d delay=%v want [%v,%v]", r, d, lo, hi)
		}
	}
	capDelay := edge.OutboxBackoffDelay(20, 0, rng)
	if capDelay < 240*time.Second || capDelay > 360*time.Second {
		t.Fatalf("capped backoff=%v want 5min±20%%", capDelay)
	}
	// Retry-After honored as lower bound.
	if d := edge.OutboxBackoffDelay(1, 30, rng); d < 30*time.Second {
		t.Fatalf("retry-after delay=%v", d)
	}
	// Permanent error pauses the queue and marks op failed.
	if _, err := q4.RecordRetry("inc1", 2000, 0, rng, &edge.SyncError{Code: edge.ErrDeviceRevoked, Message: "revoked"}); err == nil {
		t.Fatal("permanent error should be returned")
	}
	if !q4.IsPaused() || q4.Ops[0].State != edge.OutboxFailed || q4.PauseReason() == "" {
		t.Fatalf("pause state wrong: paused=%v op=%+v reason=%q", q4.IsPaused(), q4.Ops[0], q4.PauseReason())
	}
	if err := q4.MarkInflight("inc2"); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("mark inflight while paused err=%v", err)
	}
	q4.Resume()
	if q4.IsPaused() {
		t.Fatal("resume failed")
	}
	if err := q4.MarkInflight("inc2"); err != nil {
		t.Fatal(err)
	}
	if q4.Ops[1].State != edge.OutboxInflight {
		t.Fatalf("mark inflight state=%s", q4.Ops[1].State)
	}

	// Read-your-writes overlay and bounded local cache eviction.
	q6, _ := edge.OpenOfflineQueue(edge.NewMemoryOutboxStore())
	insertPayload := otPayload(t, core.Document{{Key: "_id", Value: otStr("x")}, {Key: "name", Value: otStr("local")}, {Key: "gone", Value: otInt(1)}})
	if err := q6.Enqueue(edge.PendingOp{ClientID: "c", OpID: "rw1", Namespace: "ns", ID: "x", Op: edge.OpInsert, Payload: insertPayload}); err != nil {
		t.Fatal(err)
	}
	if err := q6.Enqueue(edge.PendingOp{ClientID: "c", OpID: "rw2", Namespace: "ns", ID: "x", Op: edge.OpUpdate, UpdatedFields: otDelta(t, map[string]core.Value{"name": otStr("changed"), "count": otInt(2)}), RemovedFields: []string{"gone"}}); err != nil {
		t.Fatal(err)
	}
	ov, exists := q6.OverlayRead("ns", "x", nil, false)
	if !exists {
		t.Fatal("overlay insert missing")
	}
	name, _ := codec.Get(ov, "name")
	count, _ := codec.Get(ov, "count")
	if name.Str != "changed" || count.Int32 != 2 {
		t.Fatalf("overlay updated doc=%+v", ov)
	}
	if _, ok := codec.Get(ov, "gone"); ok {
		t.Fatal("overlay removed field still present")
	}
	// Pending delete hides the document.
	if err := q6.Enqueue(edge.PendingOp{ClientID: "c", OpID: "rw3", Namespace: "ns", ID: "x", Op: edge.OpDelete}); err != nil {
		t.Fatal(err)
	}
	if _, exists := q6.OverlayRead("ns", "x", nil, false); exists {
		t.Fatal("overlay delete still exists")
	}
	// Server doc with no pending ops unchanged.
	srv := core.Document{{Key: "a", Value: otInt(9)}}
	ov2, exists := q6.OverlayRead("ns", "other", srv, true)
	if !exists || len(ov2) != 1 {
		t.Fatalf("overlay no-pending=%+v exists=%v", ov2, exists)
	}
	// Cache eviction never evicts pending docs even over budget.
	entries := []edge.CacheEntry{{Namespace: "ns", ID: "x", Bytes: 100}, {Namespace: "ns", ID: "y", Bytes: 100}, {Namespace: "ns", ID: "z", Bytes: 100}}
	evict := q6.PlanCacheEviction(entries, 150)
	for _, e := range evict {
		if e.ID == "x" {
			t.Fatal("pending document planned for cache eviction")
		}
	}
	if len(evict) != 2 {
		t.Fatalf("evict plan=%+v want y,z", evict)
	}
	evictTight := q6.PlanCacheEviction(entries, 50)
	for _, e := range evictTight {
		if e.ID == "x" {
			t.Fatal("pending document evicted under tight budget")
		}
	}
	if len(evictTight) != 2 {
		t.Fatalf("tight evict plan=%+v", evictTight)
	}

	// Multi-tab single-writer lock: file lock + Web Locks adapter.
	lockPath := filepath.Join(t.TempDir(), "outbox.lock")
	fl := &edge.FileSingleWriterLock{Path: lockPath}
	qA, _ := edge.OpenOfflineQueue(edge.NewMemoryOutboxStore())
	qA.Lock = fl
	relA, err := qA.AcquireWriterLock()
	if err != nil {
		t.Fatal(err)
	}
	qB, _ := edge.OpenOfflineQueue(edge.NewMemoryOutboxStore())
	qB.Lock = fl
	if _, ok, err := fl.TryAcquire(); err != nil || ok {
		t.Fatalf("second TryAcquire ok=%v err=%v", ok, err)
	}
	if _, err := qB.AcquireWriterLock(); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("second writer lock err=%v want conflict", err)
	}
	if err := relA(); err != nil {
		t.Fatal(err)
	}
	relB, err := qB.AcquireWriterLock()
	if err != nil {
		t.Fatalf("lock after release: %v", err)
	}
	_ = relB()
	// Web Locks adapter.
	adapter := &otFakeWebLocks{held: map[string]bool{}}
	wl := &edge.WebLocksWriterLock{Name: "outbox", Adapter: adapter}
	relW, err := wl.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := wl.TryAcquire(); ok {
		t.Fatal("web lock double acquire succeeded")
	}
	_ = relW()
	if _, ok, err := wl.TryAcquire(); err != nil || !ok {
		t.Fatalf("web lock after release ok=%v err=%v", ok, err)
	}
}

type otFakeWebLocks struct{ held map[string]bool }

func (f *otFakeWebLocks) Request(name string) (func() error, bool, error) {
	if f.held[name] {
		return nil, false, nil
	}
	f.held[name] = true
	release := func() error {
		delete(f.held, name)
		return nil
	}
	return release, true, nil
}
