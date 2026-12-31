package wal

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func TestWALRotationRetentionAndRecovery(t *testing.T) {
	root := t.TempDir()
	options := Options{SegmentBytes: 112}
	w, err := Open(root, options)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 7; i++ {
		r := Record{CollectionID: core.CollectionID(i%3 + 1), Type: RecInsert, Payload: []byte{byte(i)}}
		got, err := w.Append(&r)
		if err != nil || got != core.LSN(i) || r.LSN != got {
			t.Fatalf("append %d got %d %v", i, got, err)
		}
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "wal")
	ids, err := ListSegments(dir)
	if err != nil || len(ids) < 3 {
		t.Fatalf("segments %v %v", ids, err)
	}
	path := segmentPath(dir, ids[len(ids)-1])
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.Write([]byte{10, 1}); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, "wal.index"), []byte("unusable"), 0600); err != nil {
		t.Fatal(err)
	}
	w, err = Open(root, options)
	if err != nil {
		t.Fatal(err)
	}
	if i, err := w.Append(&Record{Type: RecDelete, CollectionID: 8}); err != nil || i != 8 {
		t.Fatalf("resume %d %v", i, err)
	}
	it := w.Iterator(3)
	var seen []core.LSN
	for {
		r, e := it.Next()
		if errors.Is(e, io.EOF) {
			break
		}
		if e != nil {
			t.Fatal(e)
		}
		seen = append(seen, r.LSN)
	}
	if err = it.Close(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(seen, []core.LSN{3, 4, 5, 6, 7, 8}) {
		t.Fatalf("iteration %v", seen)
	}
	if err = w.DeleteThrough(4); err != nil {
		t.Fatal(err)
	}
	kept, err := ListSegments(dir)
	if err != nil || !slices.Equal(kept, ids[2:]) {
		t.Fatalf("retention %v %v", kept, err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	report, err := Recover(dir, 4, nil)
	if err != nil || report.FirstLSN != 5 || report.LastLSN != 8 {
		t.Fatalf("recover %+v %v", report, err)
	}
}

func TestWALRejectsDamagedSealedSegment(t *testing.T) {
	root := t.TempDir()
	w, err := Open(root, Options{SegmentBytes: 70})
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err = w.Append(&Record{Type: RecInsert}); err != nil {
			t.Fatal(err)
		}
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "wal")
	path := segmentPath(dir, 1)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, b[:len(b)-1], 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = Recover(dir, 0, nil); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("sealed torn tail: %v", err)
	}
	if err = os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	b[28] ^= 1
	if err = os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = Recover(dir, 0, nil); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("header checksum: %v", err)
	}
}

func FuzzSegmentTail(f *testing.F) {
	frame := (&Record{LSN: 1, Type: RecInsert}).EncodeFrame()
	f.Add(frame)
	f.Add(frame[:len(frame)-1])
	f.Add([]byte{0xff, 0xff, 0xff, 0xff})
	f.Fuzz(func(t *testing.T, tail []byte) {
		if len(tail) > 4096 {
			t.Skip()
		}
		dir := "/wal"
		vfs := storage.NewMemVFS()
		w, err := openSegment(vfs, dir, 1, 1, true, true)
		if err != nil {
			t.Fatal(err)
		}
		if len(tail) > 0 {
			if _, err = w.file.WriteAt(tail, segmentHeaderSize); err != nil {
				t.Fatal(err)
			}
		}
		if err = w.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, err := openSegment(vfs, dir, 1, 1, false, true)

		if err == nil {
			_ = reopened.Close()
		} else if !core.IsKind(err, core.KindCorrupt) {
			t.Fatal(err)
		}
	})
}
