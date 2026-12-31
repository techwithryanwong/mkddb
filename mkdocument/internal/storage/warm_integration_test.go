package storage

import (
	"bytes"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestWarmDocumentRelocationAndReopen(t *testing.T) {
	vfs := NewMemVFS()
	disk := openMemDiskEngine(t, vfs, DiskEngineOptions{})
	opts := DefaultCollectionOptions("db.docs")
	opts.HotMaxBytes = 128
	if err := disk.CreateCollection(opts); err != nil {
		t.Fatal(err)
	}
	encode := func(size int) []byte {
		b, err := codec.EncodeBSON(core.Document{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 1}}, {Key: "value", Value: core.Value{Kind: core.KindString, Str: strings.Repeat("x", size)}}})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	values := [][]byte{encode(0), encode(20000), encode(50000), encode(1)}
	id, err := disk.PutDoc(opts.Name, nil, values[0], 1)
	if err != nil {
		t.Fatal(err)
	}
	for pos := 1; pos < len(values); pos++ {
		got, err := disk.PutDoc(opts.Name, &id, values[pos], uint64(pos+1))
		if got != id || err != nil {
			t.Fatalf("relocation %d id=%d %v", pos, got, err)
		}
		loc, ok, err := disk.DocLocator(opts.Name, id)
		if err != nil || !ok || (loc.Tier == TierWarm) != (pos < 3) {
			t.Fatalf("locator %+v %t %v", loc, ok, err)
		}
		if pos == 1 {
			// Reopen without a clean checkpoint, after locator publication.
			disk = openMemDiskEngine(t, vfs, DiskEngineOptions{})
		}
	}
	for i, expected := range values {
		r, ok, err := disk.GetDoc(opts.Name, id, SnapshotTS(i+1))
		if !ok || err != nil || !bytes.Equal(r.Bytes, expected) {
			t.Fatalf("snapshot %d len %d %t %v", i+1, len(r.Bytes), ok, err)
		}
	}
	if n, err := disk.CompactWarm(opts.Name); n != 1 || err != nil {
		t.Fatalf("compact %d %v", n, err)
	}
	r, ok, err := disk.GetDoc(opts.Name, id, 2)
	if !ok || err != nil || !bytes.Equal(r.Bytes, values[1]) {
		t.Fatalf("compacted history %t %v", ok, err)
	}
	warmID, err := disk.PutDoc(opts.Name, nil, values[2], 5)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err = disk.DeleteDoc(opts.Name, warmID, 6); !ok || err != nil {
		t.Fatalf("delete %t %v", ok, err)
	}
	if err = disk.Close(); err != nil {
		t.Fatal(err)
	}
	disk = openMemDiskEngine(t, vfs, DiskEngineOptions{})
	defer disk.Close()
	r, ok, err = disk.GetDoc(opts.Name, warmID, 6)
	if !ok || err != nil || !r.Deleted {
		t.Fatalf("tombstone %+v %t %v", r, ok, err)
	}
	opts.Name = "db.hot"
	opts.AllowWarmTier = false
	if err = disk.CreateCollection(opts); err != nil {
		t.Fatal(err)
	}
	if _, err = disk.PutDoc(opts.Name, nil, values[1], 1); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("unexpected oversized error %v", err)
	}
}
