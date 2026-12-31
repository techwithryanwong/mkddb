package protocol

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func txnTestSessionID() SessionID {
	return SessionID{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x47, 0x08, 0x89, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
}

func txnTestLsid(id SessionID) core.Value {
	return core.Value{Kind: core.KindDocument, Doc: core.Document{
		{Key: "id", Value: core.Value{Kind: core.KindBinary, Bytes: append([]byte(nil), id[:]...), Subtype: 4}},
	}}
}

func txnTestInt64(n int64) core.Value {
	return core.Value{Kind: core.KindInt64, Int64: n}
}

func txnTestBool(b bool) core.Value { return core.Value{Kind: core.KindBool, Bool: b} }

func txnTestDoc(d core.Document) core.Value {
	return core.Value{Kind: core.KindDocument, Doc: d}
}

func TestProtocolTransactionsLifecycleAndNoSuchTransaction(t *testing.T) {
	id := txnTestSessionID()
	engine := &mongoFakeEngine{}
	handler := NewTransactionHandler(TransactionConfig{})
	client := newMongoTestClient(t, MongoConfig{Engine: engine, Transactions: handler})
	defer client.close()

	// Unknown transaction command returns NoSuchTransaction (251) + transient label.
	reply, _ := client.command(core.Document{
		{Key: "find", Value: mongoTestStr("c")},
		{Key: "lsid", Value: txnTestLsid(id)},
		{Key: "txnNumber", Value: txnTestInt64(1)},
		{Key: "autocommit", Value: txnTestBool(false)},
		{Key: "$db", Value: mongoTestStr("db")},
	})
	if code, _ := codec.Get(reply, "code"); code.Kind != core.KindInt32 || code.Int32 != CodeNoSuchTransaction {
		t.Fatalf("unknown txn code = %+v reply=%+v", code, reply)
	}
	if !txnTestHasLabel(reply, LabelTransientTransactionError) {
		t.Fatalf("missing TransientTransactionError label: %+v", reply)
	}
	// commit/abort for unknown txn also 251.
	for _, cmd := range []string{"commitTransaction", "abortTransaction"} {
		reply, _ = client.command(core.Document{
			{Key: cmd, Value: mongoTestInt(1)},
			{Key: "lsid", Value: txnTestLsid(id)},
			{Key: "txnNumber", Value: txnTestInt64(1)},
			{Key: "$db", Value: mongoTestStr("db")},
		})
		if code, _ := codec.Get(reply, "code"); code.Kind != core.KindInt32 || code.Int32 != CodeNoSuchTransaction {
			t.Fatalf("%s unknown code = %+v", cmd, code)
		}
	}
	if engine.callCount() != 0 {
		t.Fatalf("unknown transactions must not reach engine")
	}

	// startTransaction requires autocommit:false and lsid/txnNumber.
	reply, _ = client.command(core.Document{
		{Key: "insert", Value: mongoTestStr("c")},
		{Key: "lsid", Value: txnTestLsid(id)},
		{Key: "txnNumber", Value: txnTestInt64(1)},
		{Key: "startTransaction", Value: txnTestBool(true)},
		{Key: "$db", Value: mongoTestStr("db")},
	})
	if code, _ := codec.Get(reply, "code"); code.Kind != core.KindInt32 || code.Int32 == 0 {
		t.Fatalf("startTransaction without autocommit:false should fail: %+v", reply)
	}

	// Start transaction with read concern and write concern.
	startDoc := core.Document{
		{Key: "insert", Value: mongoTestStr("c")},
		{Key: "documents", Value: core.Value{Kind: core.KindArray, Array: []core.Value{txnTestDoc(core.Document{{Key: "a", Value: mongoTestInt(1)}})}}},
		{Key: "lsid", Value: txnTestLsid(id)},
		{Key: "txnNumber", Value: txnTestInt64(1)},
		{Key: "startTransaction", Value: txnTestBool(true)},
		{Key: "autocommit", Value: txnTestBool(false)},
		{Key: "readConcern", Value: txnTestDoc(core.Document{{Key: "level", Value: mongoTestStr("majority")}})},
		{Key: "$db", Value: mongoTestStr("db")},
	}
	reply, _ = client.command(startDoc)
	if v, _ := codec.Get(reply, "ok"); v.Kind != core.KindDouble || v.Double != 1 {
		t.Fatalf("start txn reply = %+v", reply)
	}
	rec, ok := handler.Lookup(id, 1)
	if !ok || rec.State != TxnStateInProgress || rec.FirstCommand != "insert" || !rec.HasReadConcern || rec.ReadConcern.Level != "majority" {
		t.Fatalf("record = %+v ok=%v", rec, ok)
	}
	// Second command in same transaction.
	updateDoc := core.Document{
		{Key: "update", Value: mongoTestStr("c")},
		{Key: "updates", Value: core.Value{Kind: core.KindArray, Array: []core.Value{txnTestDoc(core.Document{
			{Key: "q", Value: txnTestDoc(core.Document{{Key: "a", Value: mongoTestInt(1)}})},
			{Key: "u", Value: txnTestDoc(core.Document{{Key: "$set", Value: txnTestDoc(core.Document{{Key: "b", Value: mongoTestInt(2)}})}})},
		})}}},
		{Key: "lsid", Value: txnTestLsid(id)},
		{Key: "txnNumber", Value: txnTestInt64(1)},
		{Key: "autocommit", Value: txnTestBool(false)},
		{Key: "$db", Value: mongoTestStr("db")},
	}
	reply, _ = client.command(updateDoc)
	if v, _ := codec.Get(reply, "ok"); v.Kind != core.KindDouble || v.Double != 1 {
		t.Fatalf("second txn cmd reply = %+v", reply)
	}
	if rec, _ = handler.Lookup(id, 1); rec.Commands != 2 {
		t.Fatalf("commands = %d want 2", rec.Commands)
	}
	// Commit parses writeConcern and caches reply; retry is idempotent.
	commitDoc := core.Document{
		{Key: "commitTransaction", Value: mongoTestInt(1)},
		{Key: "lsid", Value: txnTestLsid(id)},
		{Key: "txnNumber", Value: txnTestInt64(1)},
		{Key: "writeConcern", Value: txnTestDoc(core.Document{
			{Key: "w", Value: mongoTestStr("majority")},
			{Key: "j", Value: txnTestBool(true)},
			{Key: "wtimeout", Value: txnTestInt64(5000)},
		})},
		{Key: "$db", Value: mongoTestStr("db")},
	}
	reply, _ = client.command(commitDoc)
	if v, _ := codec.Get(reply, "ok"); v.Kind != core.KindDouble || v.Double != 1 {
		t.Fatalf("commit reply = %+v", reply)
	}
	rec, _ = handler.Lookup(id, 1)
	if rec.State != TxnStateCommitted || !rec.HasWriteConcern || !rec.WriteConcern.WMajority || !rec.WriteConcern.Journal || rec.WriteConcern.WTimeoutMS != 5000 {
		t.Fatalf("commit record = %+v", rec)
	}
	callsBeforeRetry := engine.callCount()
	reply, _ = client.command(commitDoc)
	if v, _ := codec.Get(reply, "ok"); v.Kind != core.KindDouble || v.Double != 1 {
		t.Fatalf("retry commit reply = %+v", reply)
	}
	if engine.callCount() != callsBeforeRetry {
		t.Fatalf("retry commit re-executed engine: before=%d after=%d", callsBeforeRetry, engine.callCount())
	}
	// Any further command on completed txn returns 251.
	reply, _ = client.command(updateDoc)
	if code, _ := codec.Get(reply, "code"); code.Kind != core.KindInt32 || code.Int32 != CodeNoSuchTransaction {
		t.Fatalf("command after commit code = %+v", code)
	}
	// Starting again with completed txnNumber is rejected.
	reply, _ = client.command(startDoc)
	if code, _ := codec.Get(reply, "code"); code.Kind != core.KindInt32 || code.Int32 != CodeNoSuchTransaction {
		t.Fatalf("re-start completed txn code = %+v", code)
	}

	// Abort lifecycle and idempotent abort retry.
	id2 := id
	id2[0] = 0xee
	startDoc2 := startDoc.Clone()
	startDoc2 = txnTestSetField(startDoc2, "lsid", txnTestLsid(id2))
	startDoc2 = txnTestSetField(startDoc2, "txnNumber", txnTestInt64(2))
	reply, _ = client.command(startDoc2)
	if v, _ := codec.Get(reply, "ok"); v.Kind != core.KindDouble || v.Double != 1 {
		t.Fatalf("start txn2 reply = %+v", reply)
	}
	abortDoc := core.Document{
		{Key: "abortTransaction", Value: mongoTestInt(1)},
		{Key: "lsid", Value: txnTestLsid(id2)},
		{Key: "txnNumber", Value: txnTestInt64(2)},
		{Key: "$db", Value: mongoTestStr("db")},
	}
	reply, _ = client.command(abortDoc)
	if v, _ := codec.Get(reply, "ok"); v.Kind != core.KindDouble || v.Double != 1 {
		t.Fatalf("abort reply = %+v", reply)
	}
	calls := engine.callCount()
	if reply, _ = client.command(abortDoc); func() bool { v, _ := codec.Get(reply, "ok"); return v.Double == 1 }() != true {
		t.Fatalf("abort retry reply = %+v", reply)
	}
	if engine.callCount() != calls {
		t.Fatalf("abort retry re-executed engine")
	}
	// Commit after abort fails with 251.
	commitDoc2 := commitDoc.Clone()
	commitDoc2 = txnTestSetField(commitDoc2, "lsid", txnTestLsid(id2))
	commitDoc2 = txnTestSetField(commitDoc2, "txnNumber", txnTestInt64(2))
	reply, _ = client.command(commitDoc2)
	if code, _ := codec.Get(reply, "code"); code.Kind != core.KindInt32 || code.Int32 != CodeNoSuchTransaction {
		t.Fatalf("commit after abort code = %+v", code)
	}
}

func TestProtocolTransactionsErrorLabelsAndCrashRetry(t *testing.T) {
	id := txnTestSessionID()
	var mu sync.Mutex
	failCommit := true
	failCommand := true
	engine := &mongoFakeEngine{}
	engine.handler = func(ctx context.Context, sess *Session, db, cmd string, args core.Document) (core.Document, error) {
		mu.Lock()
		defer mu.Unlock()
		if cmd == "update" && failCommand {
			return nil, core.Newf(core.KindConflict, "simulated write conflict")
		}
		if cmd == "commitTransaction" && failCommit {
			return nil, core.Newf(core.KindIO, "simulated network crash").WithDetail("reason", "network")
		}
		return core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}, nil
	}
	handler := NewTransactionHandler(TransactionConfig{})
	client := newMongoTestClient(t, MongoConfig{Engine: engine, Transactions: handler})
	defer client.close()

	start := core.Document{
		{Key: "insert", Value: mongoTestStr("c")},
		{Key: "documents", Value: core.Value{Kind: core.KindArray, Array: []core.Value{txnTestDoc(core.Document{{Key: "a", Value: mongoTestInt(1)}})}}},
		{Key: "lsid", Value: txnTestLsid(id)},
		{Key: "txnNumber", Value: txnTestInt64(1)},
		{Key: "startTransaction", Value: txnTestBool(true)},
		{Key: "autocommit", Value: txnTestBool(false)},
		{Key: "$db", Value: mongoTestStr("db")},
	}
	if reply, _ := client.command(start); !txnTestOK(reply) {
		t.Fatalf("start failed: %+v", reply)
	}
	// Engine conflict in txn returns 112 + TransientTransactionError.
	upd := core.Document{
		{Key: "update", Value: mongoTestStr("c")},
		{Key: "updates", Value: core.Value{Kind: core.KindArray, Array: []core.Value{txnTestDoc(core.Document{
			{Key: "q", Value: txnTestDoc(core.Document{{Key: "a", Value: mongoTestInt(1)}})},
			{Key: "u", Value: txnTestDoc(core.Document{{Key: "$set", Value: txnTestDoc(core.Document{{Key: "b", Value: mongoTestInt(2)}})}})},
		})}}},
		{Key: "lsid", Value: txnTestLsid(id)},
		{Key: "txnNumber", Value: txnTestInt64(1)},
		{Key: "autocommit", Value: txnTestBool(false)},
		{Key: "$db", Value: mongoTestStr("db")},
	}
	reply, _ := client.command(upd)
	if code, _ := codec.Get(reply, "code"); code.Kind != core.KindInt32 || code.Int32 != CodeWriteConflict {
		t.Fatalf("conflict code = %+v reply=%+v", code, reply)
	}
	if !txnTestHasLabel(reply, LabelTransientTransactionError) {
		t.Fatalf("conflict missing Transient label: %+v", reply)
	}
	// Commit network crash returns UnknownTransactionCommitResult; retry commits.
	commit := core.Document{
		{Key: "commitTransaction", Value: mongoTestInt(1)},
		{Key: "lsid", Value: txnTestLsid(id)},
		{Key: "txnNumber", Value: txnTestInt64(1)},
		{Key: "$db", Value: mongoTestStr("db")},
	}
	reply, _ = client.command(commit)
	if !txnTestHasLabel(reply, LabelUnknownTransactionCommitResult) {
		t.Fatalf("commit crash missing UnknownTransactionCommitResult: %+v", reply)
	}
	if rec, _ := handler.Lookup(id, 1); rec.State != TxnStateInProgress || !rec.UnknownCommit {
		t.Fatalf("record after unknown commit = %+v", rec)
	}
	mu.Lock()
	failCommit = false
	mu.Unlock()
	reply, _ = client.command(commit)
	if !txnTestOK(reply) {
		t.Fatalf("retried commit failed: %+v", reply)
	}
	if rec, _ := handler.Lookup(id, 1); rec.State != TxnStateCommitted || rec.UnknownCommit {
		t.Fatalf("record after retry commit = %+v", rec)
	}

	// Inject crash via CommitHook: no engine call, label attached, retry works.
	id2 := id
	id2[0] = 0xaa
	hookCalls := 0
	var hookMu sync.Mutex
	handler2 := NewTransactionHandler(TransactionConfig{CommitHook: func(ctx context.Context, rec *TransactionRecord) error {
		hookMu.Lock()
		defer hookMu.Unlock()
		hookCalls++
		if hookCalls == 1 {
			return core.Newf(core.KindIO, "hook crash").WithDetail("reason", "network")
		}
		return nil
	}})
	client2 := newMongoTestClient(t, MongoConfig{Engine: &mongoFakeEngine{}, Transactions: handler2})
	defer client2.close()
	start2 := start.Clone()
	start2 = txnTestSetField(start2, "lsid", txnTestLsid(id2))
	start2 = txnTestSetField(start2, "txnNumber", txnTestInt64(3))
	if reply, _ := client2.command(start2); !txnTestOK(reply) {
		t.Fatalf("start2 failed: %+v", reply)
	}
	commit2 := commit.Clone()
	commit2 = txnTestSetField(commit2, "lsid", txnTestLsid(id2))
	commit2 = txnTestSetField(commit2, "txnNumber", txnTestInt64(3))
	reply, _ = client2.command(commit2)
	if !txnTestHasLabel(reply, LabelUnknownTransactionCommitResult) {
		t.Fatalf("commit hook missing label: %+v", reply)
	}
	reply, _ = client2.command(commit2)
	if !txnTestOK(reply) {
		t.Fatalf("commit hook retry failed: %+v", reply)
	}
	if rec, _ := handler2.Lookup(id2, 3); rec.State != TxnStateCommitted {
		t.Fatalf("commit hook record = %+v", rec)
	}
}

func TestProtocolTransactionsTimeoutMalformedAndRace(t *testing.T) {
	id := txnTestSessionID()
	now := time.Unix(1000, 0)
	handler := NewTransactionHandler(TransactionConfig{MaxDuration: 10 * time.Second, Now: func() time.Time { return now }})
	client := newMongoTestClient(t, MongoConfig{Engine: &mongoFakeEngine{}, Transactions: handler})
	defer client.close()
	start := core.Document{
		{Key: "insert", Value: mongoTestStr("c")},
		{Key: "documents", Value: core.Value{Kind: core.KindArray, Array: []core.Value{txnTestDoc(core.Document{{Key: "a", Value: mongoTestInt(1)}})}}},
		{Key: "lsid", Value: txnTestLsid(id)},
		{Key: "txnNumber", Value: txnTestInt64(1)},
		{Key: "startTransaction", Value: txnTestBool(true)},
		{Key: "autocommit", Value: txnTestBool(false)},
		{Key: "$db", Value: mongoTestStr("db")},
	}
	if reply, _ := client.command(start); !txnTestOK(reply) {
		t.Fatalf("start failed: %+v", reply)
	}
	now = now.Add(20 * time.Second)
	upd := core.Document{
		{Key: "update", Value: mongoTestStr("c")},
		{Key: "updates", Value: core.Value{Kind: core.KindArray, Array: []core.Value{txnTestDoc(core.Document{
			{Key: "q", Value: txnTestDoc(core.Document{{Key: "a", Value: mongoTestInt(1)}})},
			{Key: "u", Value: txnTestDoc(core.Document{{Key: "$set", Value: txnTestDoc(core.Document{{Key: "b", Value: mongoTestInt(2)}})}})},
		})}}},
		{Key: "lsid", Value: txnTestLsid(id)},
		{Key: "txnNumber", Value: txnTestInt64(1)},
		{Key: "autocommit", Value: txnTestBool(false)},
		{Key: "$db", Value: mongoTestStr("db")},
	}
	reply, _ := client.command(upd)
	if code, _ := codec.Get(reply, "code"); code.Kind != core.KindInt32 || code.Int32 != CodeTransactionTooOld {
		t.Fatalf("expired txn code = %+v reply=%+v", code, reply)
	}
	if rec, _ := handler.Lookup(id, 1); rec.State != TxnStateAborted {
		t.Fatalf("expired record = %+v", rec)
	}
	// Malformed lsid (bad UUID version) returns a validation error, not a panic.
	badLsid := core.Value{Kind: core.KindDocument, Doc: core.Document{
		{Key: "id", Value: core.Value{Kind: core.KindBinary, Bytes: make([]byte, 16), Subtype: 4}},
	}}
	reply, _ = client.command(core.Document{
		{Key: "find", Value: mongoTestStr("c")},
		{Key: "lsid", Value: badLsid},
		{Key: "txnNumber", Value: txnTestInt64(2)},
		{Key: "autocommit", Value: txnTestBool(false)},
		{Key: "$db", Value: mongoTestStr("db")},
	})
	if code, _ := codec.Get(reply, "code"); code.Kind != core.KindInt32 || code.Int32 == 0 {
		t.Fatalf("malformed lsid reply = %+v", reply)
	}
	// Concurrent lookups/records race check.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			idn := id
			idn[1] = byte(n)
			txn := uint64(n + 10)
			_ = handler.beginTransaction(&mongoConn{session: &Session{}}, "db", "insert", parsedTxn{
				id: idn, hasLsid: true, txnNumber: txn, hasTxnNumber: true,
				autocommit: false, hasAutocommit: true, startTxn: true,
			})
			_, _ = handler.Lookup(idn, txn)
		}(i)
	}
	wg.Wait()
	if handler.ActiveCount() == 0 {
		t.Fatal("expected active transactions")
	}
}

func txnTestOK(reply core.Document) bool {
	v, ok := codec.Get(reply, "ok")
	return ok && v.Kind == core.KindDouble && v.Double == 1
}

func txnTestHasLabel(reply core.Document, label string) bool {
	v, ok := codec.Get(reply, "errorLabels")
	if !ok || v.Kind != core.KindArray {
		return false
	}
	for _, item := range v.Array {
		if item.Kind == core.KindString && item.Str == label {
			return true
		}
	}
	return false
}

func txnTestSetField(doc core.Document, key string, val core.Value) core.Document {
	out := doc.Clone()
	for i := range out {
		if out[i].Key == key {
			out[i].Value = val
			return out
		}
	}
	return append(out, core.Field{Key: key, Value: val})
}

var _ = errors.Is
