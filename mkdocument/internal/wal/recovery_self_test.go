package wal

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestRecoverySelfBasic(t *testing.T) {
	dir := t.TempDir()
	walDir := filepath.Join(dir, "wal")
	// create segment
	seg, err := OpenSegment(walDir, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	// write a committed txn
	r1 := &Record{LSN: 1, TxnID: 10, CollectionID: 1, HasTxn: true, Type: RecInsert, Payload: EncodeInsertPayload(InsertPayload{DocID: 1, Version: 1})}
	seg.Append(r1)
	tb := &Record{LSN: 2, TxnID: 10, CollectionID: 1, HasTxn: true, Type: RecTxBegin}
	seg.Append(tb)
	tc := &Record{LSN: 3, TxnID: 10, CollectionID: 1, HasTxn: true, Type: RecTxCommit}
	seg.Append(tc)
	seg.Sync()
	seg.Close()

	// recover
	var applied []RecordType
	rep, err := Recover(walDir, 0, func(r *Record) error {
		applied = append(applied, r.Type)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("report %+v applied %v", rep, applied)
	if rep.ReplayedTxns != 1 {
		t.Fatalf("expected 1 txn, got %d", rep.ReplayedTxns)
	}
}

func TestRecoverySelfTornTail(t *testing.T) {
	dir := t.TempDir()
	walDir := filepath.Join(dir, "wal")
	seg, _ := OpenSegment(walDir, 1, 1)
	r1 := &Record{LSN: 1, TxnID: 0, CollectionID: 1, HasTxn: false, Type: RecCheckpoint, Payload: EncodeCheckpointPayload(CheckpointPayload{CheckpointLSN: 1})}
	seg.Append(r1)
	seg.Sync()
	// append torn bytes
	f, _ := os.OpenFile(filepath.Join(walDir, "wal.000001"), os.O_APPEND|os.O_WRONLY, 0600)
	f.Write([]byte{0x01, 0x02})
	f.Close()
	seg.Close()

	rep, err := Recover(walDir, 0, func(r *Record) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("truncated %d", rep.TruncatedTailBytes)
	if rep.TruncatedTailBytes == 0 {
		t.Fatal("expected truncation")
	}
}

func TestRecoverySelfCorruption(t *testing.T) {
	dir := t.TempDir()
	walDir := filepath.Join(dir, "wal")
	seg, _ := OpenSegment(walDir, 1, 1)
	r1 := &Record{LSN: 1, TxnID: 0, CollectionID: 1, HasTxn: false, Type: RecCheckpoint, Payload: EncodeCheckpointPayload(CheckpointPayload{CheckpointLSN: 1})}
	seg.Append(r1)
	seg.Sync()
	seg.Close()
	// flip a byte in the frame
	data, _ := os.ReadFile(filepath.Join(walDir, "wal.000001"))
	// find a non-header byte
	if len(data) > 40 {
		data[40] ^= 0xff
	}
	os.WriteFile(filepath.Join(walDir, "wal.000001"), data, 0600)
	_, err := Recover(walDir, 0, func(r *Record) error { return nil })
	if err == nil {
		t.Fatal("expected corruption error")
	}
	t.Logf("err: %v", err)
	// ensure KindCorrupt
	ce, ok := err.(*core.Error)
	if !ok || ce.Kind != core.KindCorrupt {
		t.Fatalf("expected KindCorrupt, got %v", err)
	}
}

var _ = core.LSN(0)
