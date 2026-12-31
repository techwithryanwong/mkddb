package repl

import (
	"encoding/base64"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func changeEventJSON(t *testing.T, raw []byte) core.Document {
	t.Helper()
	doc, err := codec.FromJSON(string(raw))
	if err != nil {
		t.Fatalf("change event is not valid JSON: %v\n%s", err, raw)
	}
	return doc
}

func changeEventField(t *testing.T, doc core.Document, key string) core.Value {
	t.Helper()
	v, ok := codec.Get(doc, key)
	if !ok {
		t.Fatalf("event missing field %q: %v", key, doc)
	}
	return v
}

func TestChangeStreamResumeAcrossRestarts(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "oplog.jsonl")
	base := time.Unix(1_700_000_000, 0)
	now := base
	cfg := OplogConfig{Path: path, Retention: time.Hour, Now: func() time.Time { return now }}
	o, err := OpenOplog(cfg)
	if err != nil {
		t.Fatalf("open oplog: %v", err)
	}
	doc1 := oplogTestBSON(t, "_id", "doc1", "status", "open", "n", 1)
	doc2 := oplogTestBSON(t, "_id", "doc1", "status", "closed", "n", 2)
	delta := oplogTestBSON(t, "status", "closed")
	insert := OplogEntry{
		Op: OplogInsert, Namespace: "app.items", DocumentKey: oplogTestBSON(t, "_id", "doc1"),
		PostImage: doc1, AtMS: base.UnixMilli(),
	}
	update := OplogEntry{
		Op: OplogUpdate, Namespace: "app.items", DocumentKey: oplogTestBSON(t, "_id", "doc1"),
		PostImage: doc2, PreImage: doc1, UpdatedFields: delta, RemovedFields: []string{"obsolete"},
		AtMS: base.Add(time.Second).UnixMilli(),
	}
	del := OplogEntry{
		Op: OplogDelete, Namespace: "app.items", DocumentKey: oplogTestBSON(t, "_id", "doc1"),
		Tombstone: true, AtMS: base.Add(2 * time.Second).UnixMilli(),
	}
	replace := OplogEntry{
		Op: OplogInsert, Namespace: "app.items", DocumentKey: oplogTestBSON(t, "_id", "doc2"),
		PostImage: oplogTestBSON(t, "_id", "doc2", "n", 9), AtMS: base.Add(3 * time.Second).UnixMilli(),
	}
	if _, err := o.Append(insert); err != nil {
		t.Fatal(err)
	}
	if _, err := o.Append(update); err != nil {
		t.Fatal(err)
	}
	if _, err := o.Append(del); err != nil {
		t.Fatal(err)
	}
	tokens, err := o.AppendMany([]OplogEntry{replace})
	if err != nil || len(tokens) != 1 {
		t.Fatalf("append many: %v", err)
	}
	if o.HeadSeq() != 4 || o.Len() != 4 {
		t.Fatalf("oplog head=%d len=%d", o.HeadSeq(), o.Len())
	}

	// ResumeAfter seq 0 token is exclusive: yields the first event.
	startTok := EncodeResumeToken(0)
	cs, err := OpenChangeStream(ChangeStreamOptions{Oplog: o, ResumeAfter: startTok.Bytes, MaxAwaitTimeMS: 50})
	if err != nil {
		t.Fatalf("open change stream: %v", err)
	}
	ev, ok, err := cs.NextEvent()
	if err != nil || !ok {
		t.Fatalf("first event: ok=%v err=%v", ok, err)
	}
	ed := changeEventJSON(t, ev)
	if changeEventField(t, ed, "operationType").Str != "insert" {
		t.Fatalf("first op type = %s", ev)
	}
	ns := changeEventField(t, ed, "ns").Doc
	if changeEventField(t, ns, "db").Str != "app" || changeEventField(t, ns, "coll").Str != "items" {
		t.Fatalf("event ns = %s", ev)
	}
	keyDoc := changeEventField(t, ed, "documentKey").Doc
	if changeEventField(t, keyDoc, "_id").Str != "doc1" {
		t.Fatalf("documentKey = %s", ev)
	}
	full := changeEventField(t, ed, "fullDocument").Doc
	if changeEventField(t, full, "status").Str != "open" {
		t.Fatalf("fullDocument = %s", ev)
	}
	// Decode the event _id resume token and confirm it points at seq 1.
	tokenDoc := changeEventField(t, ed, "_id").Doc
	tokenStr := changeEventField(t, tokenDoc, "_data").Str
	if seq, err := decodeEventToken(tokenStr); err != nil || seq != 1 {
		t.Fatalf("event token seq = %d err=%v", seq, err)
	}
	// Second event is the update with pre-image and updateDescription.
	ev, ok, err = cs.NextEvent()
	if err != nil || !ok {
		t.Fatalf("second event: ok=%v err=%v", ok, err)
	}
	ed = changeEventJSON(t, ev)
	if changeEventField(t, ed, "operationType").Str != "update" {
		t.Fatalf("second op type = %s", ev)
	}
	desc := changeEventField(t, ed, "updateDescription").Doc
	updated := changeEventField(t, desc, "updatedFields").Doc
	if changeEventField(t, updated, "status").Str != "closed" {
		t.Fatalf("updatedFields = %s", ev)
	}
	if len(changeEventField(t, desc, "removedFields").Array) != 1 {
		t.Fatalf("removedFields = %s", ev)
	}
	before := changeEventField(t, ed, "fullDocumentBeforeChange").Doc
	if changeEventField(t, before, "status").Str != "open" {
		t.Fatalf("fullDocumentBeforeChange = %s", ev)
	}

	// Simulate a process restart: close stream/oplog and reopen from the path.
	resumeTok := EncodeResumeToken(2)
	if err := cs.Close(); err != nil {
		t.Fatal(err)
	}
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	now = base
	o2, err := OpenOplog(cfg)
	if err != nil {
		t.Fatalf("reopen oplog: %v", err)
	}
	defer o2.Close()
	if o2.HeadSeq() != 4 || o2.Len() != 4 || o2.FloorSeq() != 0 {
		t.Fatalf("reopened oplog head=%d len=%d floor=%d", o2.HeadSeq(), o2.Len(), o2.FloorSeq())
	}
	cs2, err := OpenChangeStream(ChangeStreamOptions{Oplog: o2, ResumeAfter: resumeTok.Bytes, MaxAwaitTimeMS: 50})
	if err != nil {
		t.Fatalf("resume change stream: %v", err)
	}
	ev, ok, err = cs2.NextEvent()
	if err != nil || !ok {
		t.Fatalf("resumed event 3: ok=%v err=%v", ok, err)
	}
	ed = changeEventJSON(t, ev)
	if changeEventField(t, ed, "operationType").Str != "delete" {
		t.Fatalf("resumed op type = %s", ev)
	}
	ev, ok, err = cs2.NextEvent()
	if err != nil || !ok {
		t.Fatalf("resumed event 4: ok=%v err=%v", ok, err)
	}
	ed = changeEventJSON(t, ev)
	if changeEventField(t, ed, "documentKey").Doc[0].Value.Str != "doc2" {
		t.Fatalf("resumed event 4 = %s", ev)
	}
	// No more events within await timeout.
	if ev, ok, err = cs2.NextEvent(); err != nil || ok || ev != nil {
		t.Fatalf("expected await timeout, got ok=%v err=%v event=%s", ok, err, ev)
	}

	// A newly appended entry wakes a blocked NextEvent. Use a long await
	// timeout and synchronize on the goroutine reaching NextEvent; a short
	// timeout compared against a fixed sleep is flaky under CPU load.
	type nextResult struct {
		ev []byte
		ok bool
		e  error
	}
	csWake, err := OpenChangeStream(ChangeStreamOptions{
		Oplog: o2, ResumeAfter: EncodeResumeToken(4).Bytes, MaxAwaitTimeMS: 10_000,
	})
	if err != nil {
		t.Fatalf("open wake stream: %v", err)
	}
	defer csWake.Close()
	started := make(chan struct{})
	done := make(chan nextResult, 1)
	go func() {
		close(started)
		ev, ok, err := csWake.NextEvent()
		done <- nextResult{ev, ok, err}
	}()
	<-started
	if _, err := o2.Append(OplogEntry{
		Op: OplogInsert, Namespace: "app.items", DocumentKey: oplogTestBSON(t, "_id", "doc3"),
		PostImage: oplogTestBSON(t, "_id", "doc3", "n", 3), AtMS: now.UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case res := <-done:
		if res.e != nil || !res.ok {
			t.Fatalf("blocked NextEvent: ok=%v err=%v", res.ok, res.e)
		}
		ed = changeEventJSON(t, res.ev)
		tokenDoc = changeEventField(t, ed, "_id").Doc
		if seq, err := decodeEventToken(changeEventField(t, tokenDoc, "_data").Str); err != nil || seq != 5 {
			t.Fatalf("new event token seq = %d err=%v", seq, err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked NextEvent did not wake on append")
	}

	// StartAfter is inclusive.
	cs3, err := OpenChangeStream(ChangeStreamOptions{Oplog: o2, StartAfter: EncodeResumeToken(3).Bytes, MaxAwaitTimeMS: 50})
	if err != nil {
		t.Fatal(err)
	}
	ev, ok, err = cs3.NextEvent()
	if err != nil || !ok {
		t.Fatalf("StartAfter event: ok=%v err=%v", ok, err)
	}
	if ed = changeEventJSON(t, ev); changeEventField(t, ed, "operationType").Str != "delete" {
		t.Fatalf("StartAfter should be inclusive of seq3, got %s", ev)
	}

	// StartAtOperationTime filters by cluster time (inclusive).
	threshold := uint64(base.Add(2 * time.Second).UnixMilli())
	cs4, err := OpenChangeStream(ChangeStreamOptions{Oplog: o2, StartAtOperationTime: &threshold, MaxAwaitTimeMS: 50})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		ev, ok, err = cs4.NextEvent()
		if err != nil || !ok {
			t.Fatalf("StartAtOperationTime event %d: ok=%v err=%v", i, ok, err)
		}
		seq, serr := decodeEventSeq(ev)
		if serr != nil || seq != uint64(3+i) {
			t.Fatalf("StartAtOperationTime event %d seq = %d err=%v", i, seq, serr)
		}
	}
	// Seq 5 was appended with an earlier cluster time than the threshold and
	// must not be delivered by this stream.
	if _, ok, err = cs4.NextEvent(); err != nil || ok {
		t.Fatalf("StartAtOperationTime should not deliver pre-threshold event: ok=%v err=%v", ok, err)
	}

	// Invalid resume option combinations and malformed tokens.
	if _, err := OpenChangeStream(ChangeStreamOptions{Oplog: o2, ResumeAfter: startTok.Bytes, StartAfter: startTok.Bytes}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("duplicate resume options err = %v", err)
	}
	if _, err := OpenChangeStream(ChangeStreamOptions{Oplog: o2, ResumeAfter: []byte("bad")}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("malformed token err = %v", err)
	}
	if _, err := OpenChangeStream(ChangeStreamOptions{Oplog: o2, ResumeAfter: EncodeResumeToken(99).Bytes}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("future token err = %v", err)
	}
}

func decodeEventToken(data string) (uint64, error) {
	raw, err := base64RawURLDecode(data)
	if err != nil {
		return 0, err
	}
	return DecodeResumeToken(ResumeToken{Bytes: raw})
}

func decodeEventSeq(event []byte) (uint64, error) {
	doc, err := codec.FromJSON(string(event))
	if err != nil {
		return 0, err
	}
	idv, ok := codec.Get(doc, "_id")
	if !ok || idv.Kind != core.KindDocument {
		return 0, fmt.Errorf("missing event _id")
	}
	data, ok := codec.Get(idv.Doc, "_data")
	if !ok || data.Kind != core.KindString {
		return 0, fmt.Errorf("missing event _data")
	}
	return decodeEventToken(data.Str)
}

func TestChangeStreamRetentionAndResyncAfterRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "oplog.jsonl")
	base := time.Unix(1_700_000_000, 0)
	now := base
	cfg := OplogConfig{Path: path, Retention: time.Hour, Now: func() time.Time { return now }}
	o, err := OpenOplog(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := o.Append(OplogEntry{
			Op: OplogInsert, Namespace: "app.items",
			DocumentKey: oplogTestBSON(t, "_id", fmt.Sprintf("d%d", i)),
			PostImage:   oplogTestBSON(t, "_id", fmt.Sprintf("d%d", i), "n", i),
			AtMS:        base.Add(time.Duration(i) * time.Second).UnixMilli(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Open a stream at seq 1 (resumeAfter token 1) before retention prunes it.
	cs, err := OpenChangeStream(ChangeStreamOptions{Oplog: o, ResumeAfter: EncodeResumeToken(1).Bytes, MaxAwaitTimeMS: 20})
	if err != nil {
		t.Fatal(err)
	}
	// Advance well beyond retention and prune the log.
	now = base.Add(5 * time.Hour)
	removed := o.Trim(now)
	if removed != 3 || o.Len() != 0 || o.FloorSeq() != 3 {
		t.Fatalf("trim removed=%d len=%d floor=%d", removed, o.Len(), o.FloorSeq())
	}
	// An already-open stream positioned in the pruned range must signal resync.
	if _, _, err := cs.NextEvent(); err == nil {
		t.Fatal("pruned change stream did not return a resync error")
	} else {
		ce, ok := core.AsError(err)
		if !ok || ce.Details["resync_required"] != "true" || ce.Details["reason"] != "tombstone_gap" {
			t.Fatalf("resync error details = %v (%v)", ce, err)
		}
	}
	// Old resume tokens are rejected with resync details.
	if _, err := o.ResolveToken(EncodeResumeToken(1)); err == nil {
		t.Fatal("old resume token accepted after retention")
	} else if ce, ok := core.AsError(err); !ok || ce.Details["resync_required"] != "true" {
		t.Fatalf("old token error = %v", err)
	}
	// Restart persists the floor and rejects old tokens.
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	o2, err := OpenOplog(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer o2.Close()
	if o2.FloorSeq() != 3 {
		t.Fatalf("reopened oplog floor = %d, want 3", o2.FloorSeq())
	}
	if _, err := OpenChangeStream(ChangeStreamOptions{Oplog: o2, ResumeAfter: EncodeResumeToken(1).Bytes}); err == nil {
		t.Fatal("stream accepted expired token after restart")
	}
	// New entries remain usable with the latest token.
	if _, err := o2.Append(OplogEntry{Op: OplogInsert, Namespace: "app.items", DocumentKey: oplogTestBSON(t, "_id", "d4"), AtMS: now.UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	cs2, err := OpenChangeStream(ChangeStreamOptions{Oplog: o2, ResumeAfter: EncodeResumeToken(3).Bytes, MaxAwaitTimeMS: 20})
	if err != nil {
		t.Fatalf("resume from floor token: %v", err)
	}
	if ev, ok, err := cs2.NextEvent(); err != nil || !ok {
		t.Fatalf("post-retention event ok=%v err=%v", ok, err)
	} else if seq, _ := decodeEventSeq(ev); seq != 4 {
		t.Fatalf("post-retention event seq = %d, want 4", seq)
	}
}

func TestChangeStreamTxnAdjacencyAndSlowConsumer(t *testing.T) {
	o := NewOplog(OplogConfig{Now: func() time.Time { return time.Unix(1_700_000_000, 0) }})
	base := time.Unix(1_700_000_000, 0).UnixMilli()
	if _, err := o.Append(OplogEntry{Op: OplogInsert, Namespace: "app.c", AtMS: base - 1000}); err != nil {
		t.Fatal(err)
	}
	cs, err := OpenChangeStream(ChangeStreamOptions{Oplog: o, ResumeAfter: EncodeResumeToken(1).Bytes, MaxAwaitTimeMS: 50})
	if err != nil {
		t.Fatal(err)
	}
	// A slow consumer (opened but not reading) must not block writers.
	for i := 2; i <= 4; i++ {
		entry := OplogEntry{
			Op: OplogInsert, Namespace: "app.c", AtMS: base + int64(i),
			DocumentKey: oplogTestBSON(t, "_id", fmt.Sprintf("t%d", i)),
			HasTxn:      true, TxnID: core.TxnID(77),
			PostImage: oplogTestBSON(t, "_id", fmt.Sprintf("t%d", i), "n", i),
		}
		if _, err := o.Append(entry); err != nil {
			t.Fatalf("append %d blocked/failed: %v", i, err)
		}
	}
	var prevSeq uint64
	for i := 2; i <= 4; i++ {
		ev, ok, err := cs.NextEvent()
		if err != nil || !ok {
			t.Fatalf("event %d ok=%v err=%v", i, ok, err)
		}
		ed := changeEventJSON(t, ev)
		seq, err := decodeEventSeq(ev)
		if err != nil {
			t.Fatalf("event %d seq: %v", i, err)
		}
		if prevSeq != 0 && seq != prevSeq+1 {
			t.Fatalf("txn tokens not adjacent: prev=%d seq=%d", prevSeq, seq)
		}
		prevSeq = seq
		txn := changeEventField(t, ed, "txnNumber")
		var txnVal int64
		switch txn.Kind {
		case core.KindInt32:
			txnVal = int64(txn.Int32)
		case core.KindInt64:
			txnVal = txn.Int64
		default:
			t.Fatalf("event %d txnNumber kind = %v", i, txn.Kind)
		}
		if txnVal != 77 {
			t.Fatalf("event %d txnNumber = %d, want 77", i, txnVal)
		}
	}
	if err := cs.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cs.NextEvent(); !core.IsKind(err, core.KindIO) {
		t.Fatalf("closed stream err = %v", err)
	}
}

// --- small helpers used by the change-stream tests ---

func base64RawURLDecode(s string) ([]byte, error) {
	return base64.RawURLEncoding.DecodeString(s)
}
