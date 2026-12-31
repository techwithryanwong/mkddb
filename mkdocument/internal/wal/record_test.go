package wal

import (
	"bytes"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestWALFrameRoundTripAllTypes(t *testing.T) {
	records := []*Record{
		{LSN: 1, TxnID: 10, CollectionID: 7, HasTxn: true, Type: RecInsert, Payload: EncodeInsertPayload(InsertPayload{
			DocID: 42, Version: 9, Locator: LocatorRef{Tier: 0, ClassBytes: 256, Slot: 3}, Data: []byte("post-image"),
		})},
		{LSN: 2, TxnID: 10, CollectionID: 7, HasTxn: true, Type: RecUpdate, Payload: EncodeUpdatePayload(UpdatePayload{
			DocID: 42, Version: 10, OldLocator: LocatorRef{0, 256, 3}, NewLocator: LocatorRef{0, 1024, 8},
			HasOldLocator: true, HasNewLocator: true, PreImage: []byte("old"), PostImage: []byte("new"),
		})},
		{LSN: 3, TxnID: 11, CollectionID: 8, HasTxn: false, Type: RecDelete, Payload: EncodeDeletePayload(DeletePayload{DocID: 43, Version: 12})},
		{LSN: 4, TxnID: 11, CollectionID: 8, HasTxn: true, Type: RecTxBegin, Payload: EncodeTxPayload(TxPayload{})},
		{LSN: 5, TxnID: 11, CollectionID: 8, HasTxn: true, Type: RecTxCommit, Payload: EncodeTxPayload(TxPayload{})},
		{LSN: 6, TxnID: 12, CollectionID: 8, HasTxn: true, Type: RecTxAbort, Payload: EncodeTxPayload(TxPayload{})},
		{LSN: 7, Type: RecIndexOp, Payload: EncodeIndexOpPayload(IndexOpPayload{IndexID: 99, Op: 1, DocID: 44, Version: 13, Key: []byte("key")})},
		{LSN: 8, Type: RecDDL, Payload: EncodeDDLPayload(DDLPayload{Action: 2, Name: "app.users", Body: []byte("body")})},
		{LSN: 9, Type: RecCheckpoint, Payload: EncodeCheckpointPayload(CheckpointPayload{CheckpointLSN: 12345})},
	}
	for i, rec := range records {
		frame := rec.EncodeFrame()
		if frame == nil {
			t.Fatalf("record %d (%v) encode returned nil", i, rec.Type)
		}
		got, err := DecodeFrame(frame)
		if err != nil {
			t.Fatalf("record %d decode: %v", i, err)
		}
		if got.LSN != rec.LSN || got.TxnID != rec.TxnID || got.CollectionID != rec.CollectionID ||
			got.HasTxn != rec.HasTxn || got.Type != rec.Type || !bytes.Equal(got.Payload, rec.Payload) {
			t.Fatalf("record %d roundtrip mismatch:\n got %+v\nwant %+v", i, got, rec)
		}
		total, err := FrameTotalSize(frame)
		if err != nil || total != len(frame) {
			t.Fatalf("FrameTotalSize(%d)=%d,%v want %d", i, total, err, len(frame))
		}
		if len(frame) >= 2 {
			if total, err := FrameTotalSize(frame[:len(frame)-1]); err != nil || total != 0 {
				t.Fatalf("FrameTotalSize truncated = %d,%v want 0,nil", total, err)
			}
		}
	}
}

func TestWALTypedPayloadRoundTrip(t *testing.T) {
	ins := InsertPayload{DocID: 7, Version: 3, Locator: LocatorRef{1, 4096, 99}, Data: []byte{1, 2, 3}}
	gotIns, err := DecodeInsertPayload(EncodeInsertPayload(ins))
	if err != nil || gotIns.DocID != ins.DocID || gotIns.Version != ins.Version || gotIns.Locator != ins.Locator || !bytes.Equal(gotIns.Data, ins.Data) {
		t.Fatalf("insert payload mismatch: %+v err=%v", gotIns, err)
	}
	upd := UpdatePayload{DocID: 8, Version: 4, HasOldLocator: true, OldLocator: LocatorRef{0, 64, 1}, PreImage: nil, PostImage: []byte{}}
	gotUpd, err := DecodeUpdatePayload(EncodeUpdatePayload(upd))
	if err != nil || gotUpd.DocID != upd.DocID || gotUpd.PreImage != nil || gotUpd.PostImage == nil || len(gotUpd.PostImage) != 0 || !gotUpd.HasOldLocator || gotUpd.HasNewLocator {
		t.Fatalf("update payload nil/empty mismatch: %+v err=%v", gotUpd, err)
	}
	del := DeletePayload{DocID: 9, Version: 5}
	gotDel, err := DecodeDeletePayload(EncodeDeletePayload(del))
	if err != nil || gotDel != del {
		t.Fatalf("delete payload mismatch: %+v err=%v", gotDel, err)
	}
	idx := IndexOpPayload{IndexID: 1, Op: 2, DocID: 10, Version: 6, Key: []byte("abc")}
	gotIdx, err := DecodeIndexOpPayload(EncodeIndexOpPayload(idx))
	if err != nil || gotIdx.IndexID != idx.IndexID || gotIdx.Op != idx.Op || gotIdx.DocID != idx.DocID || gotIdx.Version != idx.Version || !bytes.Equal(gotIdx.Key, idx.Key) {
		t.Fatalf("index payload mismatch: %+v err=%v", gotIdx, err)
	}
	ddl := DDLPayload{Action: 7, Name: "db.coll", Body: []byte("ddl")}
	gotDDL, err := DecodeDDLPayload(EncodeDDLPayload(ddl))
	if err != nil || gotDDL.Action != ddl.Action || gotDDL.Name != ddl.Name || !bytes.Equal(gotDDL.Body, ddl.Body) {
		t.Fatalf("ddl payload mismatch: %+v err=%v", gotDDL, err)
	}
	cp := CheckpointPayload{CheckpointLSN: 999}
	gotCP, err := DecodeCheckpointPayload(EncodeCheckpointPayload(cp))
	if err != nil || gotCP != cp {
		t.Fatalf("checkpoint payload mismatch: %+v err=%v", gotCP, err)
	}
	if _, err := DecodeTxPayload(nil); err != nil {
		t.Fatalf("empty tx payload err=%v", err)
	}
	if _, err := DecodeTxPayload([]byte{1}); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("non-empty tx payload err=%v", err)
	}
	// Truncated bodies are corruption.
	for _, cut := range []int{0, 1, 4, 8, 12} {
		if _, err := DecodeInsertPayload(EncodeInsertPayload(ins)[:cut]); err == nil {
			t.Errorf("insert payload prefix %d should fail", cut)
		}
	}
}

func TestWALFrameTruncationAndCorruption(t *testing.T) {
	rec := &Record{LSN: 100, TxnID: 5, CollectionID: 3, HasTxn: true, Type: RecInsert, Payload: EncodeInsertPayload(InsertPayload{
		DocID: 1, Version: 2, Locator: LocatorRef{Tier: 0, ClassBytes: 64, Slot: 4}, Data: []byte("hello world"),
	})}
	frame := rec.EncodeFrame()
	// Every prefix is a torn tail -> (nil, nil).
	for i := 0; i < len(frame); i++ {
		got, err := DecodeFrame(frame[:i])
		if err != nil || got != nil {
			t.Fatalf("prefix %d: got=%v err=%v, want nil,nil", i, got, err)
		}
	}
	// Checksum flip.
	bad := append([]byte(nil), frame...)
	bad[len(bad)-1] ^= 0x01
	if _, err := DecodeFrame(bad); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("checksum flip err=%v want corrupt", err)
	}
	// Unknown record type (payload starts at offset 16).
	bad = append([]byte(nil), frame...)
	bad[FrameHeaderSize] = 250
	if _, err := DecodeFrame(bad); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("unknown type err=%v want corrupt", err)
	}
	// Oversized length prefix rejected before allocation.
	huge := append([]byte(nil), frame...)
	huge[0], huge[1], huge[2], huge[3] = 0xff, 0xff, 0xff, 0xff
	if _, err := DecodeFrame(huge); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("huge length err=%v want corrupt", err)
	}
	// Too-small length prefix.
	tiny := append([]byte(nil), frame...)
	tiny[0], tiny[1], tiny[2], tiny[3] = 1, 0, 0, 0
	if _, err := DecodeFrame(tiny); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("tiny length err=%v want corrupt", err)
	}
	// Payload above max cannot encode.
	tooBig := &Record{LSN: 1, Type: RecInsert, Payload: make([]byte, MaxFramePayload)}
	if got := tooBig.EncodeFrame(); got != nil {
		t.Fatalf("oversize EncodeFrame returned %d bytes, want nil", len(got))
	}
	if got, err := DecodeFrame(nil); got != nil || err != nil {
		t.Fatalf("empty DecodeFrame = %v,%v", got, err)
	}
}
