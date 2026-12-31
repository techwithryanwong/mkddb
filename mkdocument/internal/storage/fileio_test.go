package storage

import (
	"bytes"
	"io"
	"os"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// shortFile wraps a File and returns at most one byte per ReadAt/WriteAt call
// (with nil error) to exercise PagedFile's short-read/short-write loops.
type shortFile struct {
	File
	max            int
	failWriteAfter int // if > 0, fail with err at this write call index
	writes         int
	werr           error
}

func (s *shortFile) ReadAt(p []byte, off int64) (int, error) {
	if len(p) > s.max {
		p = p[:s.max]
	}
	n, err := s.File.ReadAt(p, off)
	if err == io.EOF && n > 0 {
		return n, nil
	}
	return n, err
}

func (s *shortFile) WriteAt(p []byte, off int64) (int, error) {
	s.writes++
	if s.failWriteAfter > 0 && s.writes >= s.failWriteAfter {
		return 0, s.werr
	}
	if len(p) > s.max {
		p = p[:s.max]
	}
	return s.File.WriteAt(p, off)
}

type shortVFS struct {
	VFS
	max int
}

func (s shortVFS) Open(name string, flag int, perm os.FileMode) (File, error) {
	f, err := s.VFS.Open(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return &shortFile{File: f, max: s.max}, nil
}

func TestPagedFileRoundTripAndShortReadWrite(t *testing.T) {
	vfs := NewMemVFS()
	svfs := shortVFS{VFS: vfs, max: 3}
	pf, err := OpenPagedFile(svfs, "data.bin")
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 10000)
	for i := range payload {
		payload[i] = byte((i*31 + 7) % 251)
	}
	n, err := pf.WriteAt(payload, 0)
	if err != nil || n != len(payload) {
		t.Fatalf("WriteAt n=%d err=%v", n, err)
	}
	if err := pf.WriteFull([]byte("tail"), 12345); err != nil {
		t.Fatal(err)
	}
	size, err := pf.Size()
	if err != nil || size != 12349 {
		t.Fatalf("size=%d err=%v want 12349", size, err)
	}
	got := make([]byte, len(payload))
	n, err = pf.ReadAt(got, 0)
	if err != nil || n != len(payload) {
		t.Fatalf("ReadAt n=%d err=%v", n, err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("data mismatch after short read/write roundtrip")
	}
	tail := make([]byte, 4)
	if err := pf.ReadFull(tail, 12345); err != nil || string(tail) != "tail" {
		t.Fatalf("tail=%q err=%v", tail, err)
	}
	// Overwrite middle.
	if _, err := pf.WriteAt([]byte("MIDDLE"), 500); err != nil {
		t.Fatal(err)
	}
	mid := make([]byte, 6)
	if _, err := pf.ReadAt(mid, 500); err != nil || string(mid) != "MIDDLE" {
		t.Fatalf("mid=%q err=%v", mid, err)
	}
	// Read past EOF returns EOF and partial count.
	short := make([]byte, 10)
	n, err = pf.ReadAt(short, 12345)
	if n != 4 || err != io.EOF {
		t.Fatalf("read past EOF n=%d err=%v", n, err)
	}
	// Truncate.
	if err := pf.Truncate(100); err != nil {
		t.Fatal(err)
	}
	if size, _ := pf.Size(); size != 100 {
		t.Fatalf("size after truncate = %d", size)
	}
	if err := pf.ReadFull(make([]byte, 10), 95); !core.IsKind(err, core.KindIO) {
		t.Fatalf("short read err=%v", err)
	}
	if err := pf.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := pf.Close(); err != nil {
		t.Fatal(err)
	}
	if err := pf.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if _, err := pf.ReadAt(make([]byte, 1), 0); err == nil {
		t.Fatal("read on closed file succeeded")
	}
}

func TestPagedFileOSVFSAndSidecarCRC(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/hot.dat"
	pf, err := OpenPagedFileOS(path)
	if err != nil {
		t.Fatal(err)
	}
	// Cross a 4 KiB page boundary.
	data := make([]byte, PageSize*2+123)
	for i := range data {
		data[i] = byte(i % 256)
	}
	if _, err := pf.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if err := pf.SealSidecar(); err != nil {
		t.Fatal(err)
	}
	if err := pf.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := pf.VerifySidecar(); err != nil {
		t.Fatalf("verify sidecar: %v", err)
	}
	if err := pf.VerifySidecarRange(PageSize-10, 20); err != nil {
		t.Fatal(err)
	}
	sidecar, err := pf.ReadSidecar()
	if err != nil || len(sidecar) != int(SidecarSize(int64(len(data)))) {
		t.Fatalf("sidecar len=%d err=%v", len(sidecar), err)
	}
	// Flip one byte in page 1 and verify detection.
	if _, err := pf.WriteAt([]byte{data[PageSize] ^ 0xff}, PageSize); err != nil {
		t.Fatal(err)
	}
	if err := pf.VerifySidecar(); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("corruption err=%v want KindCorrupt", err)
	}
	if err := pf.VerifySidecarRange(PageSize, 1); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("range corruption err=%v want KindCorrupt", err)
	}
	// Rebuild fixes the sidecar.
	if err := pf.RebuildSidecar(); err != nil {
		t.Fatal(err)
	}
	if err := pf.VerifySidecar(); err != nil {
		t.Fatalf("verify after rebuild: %v", err)
	}
	// Missing sidecar is reported corrupt.
	if err := os.Remove(path + ".crc"); err != nil {
		t.Fatal(err)
	}
	if err := pf.VerifySidecar(); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("missing sidecar err=%v want KindCorrupt", err)
	}
	if err := pf.Close(); err != nil {
		t.Fatal(err)
	}
	// NewPagedFile lazy Open.
	pf2 := NewPagedFile(DefaultVFS, dir+"/lazy.dat")
	if err := pf2.Open(); err != nil {
		t.Fatal(err)
	}
	if err := pf2.WriteFull([]byte("hello"), 0); err != nil {
		t.Fatal(err)
	}
	if err := pf2.Close(); err != nil {
		t.Fatal(err)
	}
}
