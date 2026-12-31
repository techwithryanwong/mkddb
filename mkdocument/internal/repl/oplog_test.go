package repl

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// oplogTestBSON builds a small BSON document for oplog/change-stream fixtures.
func oplogTestBSON(t *testing.T, pairs ...any) []byte {
	t.Helper()
	doc := core.Document{}
	for i := 0; i+1 < len(pairs); i += 2 {
		key := pairs[i].(string)
		switch v := pairs[i+1].(type) {
		case string:
			doc = append(doc, core.Field{Key: key, Value: core.Value{Kind: core.KindString, Str: v}})
		case int:
			doc = append(doc, core.Field{Key: key, Value: core.Value{Kind: core.KindInt32, Int32: int32(v)}})
		default:
			t.Fatalf("unsupported BSON test value %T", v)
		}
	}
	b, err := codec.EncodeBSON(doc)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestOplogResumeTokenEncodingAndCaps(t *testing.T) {
	for _, seq := range []uint64{0, 1, 42, 1 << 40} {
		tok := EncodeResumeToken(seq)
		if len(tok.Bytes) != resumeTokenLen {
			t.Fatalf("token length = %d", len(tok.Bytes))
		}
		got, err := DecodeResumeToken(tok)
		if err != nil || got != seq {
			t.Fatalf("decode(%d) = %d, %v", seq, got, err)
		}
	}
	tok := EncodeResumeToken(42)
	badLen := ResumeToken{Bytes: append([]byte(nil), tok.Bytes[:len(tok.Bytes)-1]...)}
	if _, err := DecodeResumeToken(badLen); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad length err = %v", err)
	}
	badVersion := ResumeToken{Bytes: append([]byte(nil), tok.Bytes...)}
	badVersion.Bytes[0] = 2
	if _, err := DecodeResumeToken(badVersion); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad version err = %v", err)
	}
	badCRC := ResumeToken{Bytes: append([]byte(nil), tok.Bytes...)}
	badCRC.Bytes[9] ^= 0xff
	if _, err := DecodeResumeToken(badCRC); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad crc err = %v", err)
	}

	// MaxEntries cap trims old entries and advances the floor.
	o := NewOplog(OplogConfig{MaxEntries: 2, Now: func() time.Time { return time.Unix(100, 0) }})
	for i := 1; i <= 4; i++ {
		if _, err := o.Append(OplogEntry{Op: OplogInsert, Namespace: "app.c", AtMS: int64(100 + i)}); err != nil {
			t.Fatal(err)
		}
	}
	if o.Len() != 2 || o.FloorSeq() != 2 || o.HeadSeq() != 4 {
		t.Fatalf("capped oplog len=%d floor=%d head=%d", o.Len(), o.FloorSeq(), o.HeadSeq())
	}
	if _, err := o.ResolveToken(EncodeResumeToken(1)); err == nil {
		t.Fatal("token below floor accepted")
	}
	entries, more := o.EntriesSince(2, 10)
	if len(entries) != 2 || more || entries[0].Seq != 3 || entries[1].Seq != 4 {
		t.Fatalf("entries since floor = %+v more=%v", entries, more)
	}
	if e, ok := o.Entry(3); !ok || e.Seq != 3 {
		t.Fatalf("entry(3) = %+v ok=%v", e, ok)
	}
	if _, ok := o.Entry(1); ok {
		t.Fatal("entry(1) survived cap")
	}
	// MaxBytes cap keeps at least the newest entry.
	o2 := NewOplog(OplogConfig{MaxBytes: 256})
	for i := 1; i <= 5; i++ {
		if _, err := o2.Append(OplogEntry{Op: OplogInsert, Namespace: "app.c", DocumentKey: bytes.Repeat([]byte("k"), 150), AtMS: int64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if o2.Len() == 0 || o2.Len() > 1 {
		t.Fatalf("max-bytes oplog len = %d", o2.Len())
	}
}

func TestOplogAppendPersistenceTrimAndWait(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "oplog.jsonl")
	base := time.Unix(1_700_000_000, 0)
	now := base
	cfg := OplogConfig{Path: path, Retention: time.Hour, Now: func() time.Time { return now }}
	o, err := OpenOplog(cfg)
	if err != nil {
		t.Fatalf("open oplog: %v", err)
	}
	if o.HeadSeq() != 0 || o.FloorSeq() != 0 || o.Len() != 0 {
		t.Fatalf("fresh oplog head=%d floor=%d len=%d", o.HeadSeq(), o.FloorSeq(), o.Len())
	}

	tok1, err := o.Append(OplogEntry{
		Op: OplogInsert, Namespace: "app.items",
		DocumentKey: oplogTestBSON(t, "_id", "a"),
		PostImage:   oplogTestBSON(t, "_id", "a", "n", 1),
	})
	if err != nil {
		t.Fatalf("append 1: %v", err)
	}
	if seq, err := DecodeResumeToken(tok1); err != nil || seq != 1 {
		t.Fatalf("token 1 = %d err=%v", seq, err)
	}
	// Out-of-order and duplicate sequences are rejected.
	if _, err := o.Append(OplogEntry{Seq: 1, Op: OplogInsert, Namespace: "app.items"}); err == nil {
		t.Fatal("expected out-of-order append error")
	}
	if _, err := o.Append(OplogEntry{Seq: 0, Op: OplogInsert, Namespace: "app.items", AtMS: base.Add(time.Second).UnixMilli()}); err != nil {
		t.Fatalf("append 2: %v", err)
	}
	if o.HeadSeq() != 2 || o.Len() != 2 {
		t.Fatalf("oplog head=%d len=%d", o.HeadSeq(), o.Len())
	}

	// ResolveToken accepts retained tokens and rejects future ones.
	if seq, err := o.ResolveToken(EncodeResumeToken(1)); err != nil || seq != 1 {
		t.Fatalf("resolve seq 1 = %d err=%v", seq, err)
	}
	if _, err := o.ResolveToken(EncodeResumeToken(3)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("future token err = %v", err)
	}

	// WaitFor returns immediately when the head already passed afterSeq, and
	// wakes when a writer appends while a waiter is blocked.
	if !o.WaitFor(1, 10*time.Millisecond) {
		t.Fatal("WaitFor should return immediately for an existing entry")
	}
	done := make(chan bool, 1)
	go func() { done <- o.WaitFor(2, 2*time.Second) }()
	time.Sleep(5 * time.Millisecond)
	if _, err := o.Append(OplogEntry{Op: OplogUpdate, Namespace: "app.items", AtMS: base.Add(2 * time.Second).UnixMilli()}); err != nil {
		t.Fatalf("append 3: %v", err)
	}
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("WaitFor timed out or returned false after append")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WaitFor did not wake on append")
	}

	// Restart: entries, head and tokens survive reopening the path.
	if err := o.Close(); err != nil {
		t.Fatalf("close oplog: %v", err)
	}
	now = base
	o2, err := OpenOplog(cfg)
	if err != nil {
		t.Fatalf("reopen oplog: %v", err)
	}
	defer o2.Close()
	if o2.HeadSeq() != 3 || o2.Len() != 3 || o2.FloorSeq() != 0 {
		t.Fatalf("reopened oplog head=%d len=%d floor=%d", o2.HeadSeq(), o2.Len(), o2.FloorSeq())
	}
	if e, ok := o2.Entry(2); !ok || e.Op != OplogInsert || e.Namespace != "app.items" {
		t.Fatalf("reopened entry 2 = %+v ok=%v", e, ok)
	}

	// Retention pruning persists floor across another restart.
	now = base.Add(5 * time.Hour)
	if removed := o2.Trim(now); removed != 3 {
		t.Fatalf("trim removed %d, want 3", removed)
	}
	if o2.Len() != 0 || o2.FloorSeq() != 3 {
		t.Fatalf("after trim len=%d floor=%d", o2.Len(), o2.FloorSeq())
	}
	if _, err := o2.ResolveToken(EncodeResumeToken(1)); err == nil {
		t.Fatal("token below floor accepted after trim")
	}
	if err := o2.Close(); err != nil {
		t.Fatalf("close trimmed oplog: %v", err)
	}
	o3, err := OpenOplog(cfg)
	if err != nil {
		t.Fatalf("reopen trimmed oplog: %v", err)
	}
	defer o3.Close()
	if o3.FloorSeq() != 3 || o3.HeadSeq() != 3 {
		t.Fatalf("trimmed reopen floor=%d head=%d", o3.FloorSeq(), o3.HeadSeq())
	}
	if _, err := o3.Append(OplogEntry{Seq: 3, Op: OplogInsert, Namespace: "app.items"}); err == nil {
		t.Fatal("append reused old sequence after trim")
	}
	if _, err := o3.Append(OplogEntry{Op: OplogInsert, Namespace: "app.items", AtMS: now.UnixMilli()}); err != nil {
		t.Fatalf("append after reopen: %v", err)
	}
	if o3.HeadSeq() != 4 {
		t.Fatalf("head after reopen append = %d, want 4", o3.HeadSeq())
	}

	// Closed logs reject appends and WaitFor wakes with false.
	if err := o3.Close(); err != nil {
		t.Fatalf("close final oplog: %v", err)
	}
	if o3.WaitFor(4, time.Second) {
		t.Fatal("WaitFor on closed oplog returned true")
	}
	if _, err := o3.Append(OplogEntry{Op: OplogInsert, Namespace: "app.items"}); err == nil {
		t.Fatal("append to closed oplog succeeded")
	}
}

func TestOplogFileTornTailAndAppendMany(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "oplog.jsonl")
	base := time.Unix(1_700_000_000, 0)
	cfg := OplogConfig{Path: path, Now: func() time.Time { return base }}
	o, err := OpenOplog(cfg)
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := o.AppendMany([]OplogEntry{
		{Op: OplogInsert, Namespace: "app.c", DocumentKey: oplogTestBSON(t, "_id", "1"), AtMS: base.UnixMilli()},
		{Op: OplogInsert, Namespace: "app.c", DocumentKey: oplogTestBSON(t, "_id", "2"), AtMS: base.UnixMilli()},
	})
	if err != nil || len(tokens) != 2 {
		t.Fatalf("append many tokens=%d err=%v", len(tokens), err)
	}
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate a torn trailing write.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"Seq":3,"Op":0,"Namespace":"app.c"`); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	o2, err := OpenOplog(cfg)
	if err != nil {
		t.Fatalf("reopen with torn tail: %v", err)
	}
	defer o2.Close()
	if o2.HeadSeq() != 2 || o2.Len() != 2 {
		t.Fatalf("torn reopen head=%d len=%d", o2.HeadSeq(), o2.Len())
	}
	// Appends continue after the recovered head and survive another restart.
	tok, err := o2.Append(OplogEntry{Op: OplogInsert, Namespace: "app.c", AtMS: base.UnixMilli()})
	if err != nil {
		t.Fatal(err)
	}
	if seq, err := DecodeResumeToken(tok); err != nil || seq != 3 {
		t.Fatalf("post-recovery token seq=%d err=%v", seq, err)
	}
	if err := o2.Close(); err != nil {
		t.Fatal(err)
	}
	o3, err := OpenOplog(cfg)
	if err != nil {
		t.Fatalf("reopen after torn-tail append: %v", err)
	}
	defer o3.Close()
	if o3.HeadSeq() != 3 || o3.Len() != 3 {
		t.Fatalf("post-repair reopen head=%d len=%d", o3.HeadSeq(), o3.Len())
	}
	if e, ok := o3.Entry(3); !ok || e.Seq != 3 || e.Namespace != "app.c" {
		t.Fatalf("post-repair entry 3 = %+v ok=%v", e, ok)
	}
}
