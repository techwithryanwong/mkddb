package storage

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestManifestRoundTripAllFieldsAndAbsent(t *testing.T) {
	dir := t.TempDir()
	m, err := LoadManifest(dir)
	if err != nil || m != nil {
		t.Fatalf("absent manifest: m=%v err=%v", m, err)
	}
	orig := &Manifest{
		FormatVersion:       ManifestFormatVersion,
		CollectionID:        42,
		Name:                "users",
		Options:             json.RawMessage(`{"hot_max_bytes":16384,"tiers":["hot"]}`),
		SchemaVersion:       7,
		ValidatorVersion:    3,
		IndexSpecs:          json.RawMessage(`[{"name":"_id_","key":{"_id":1}}]`),
		CheckpointLSN:       123456789,
		CatalogEpoch:        9,
		HistoryStartVersion: 55,
		Files: []ManifestFile{
			{Kind: "hot", Name: "hot-1024.dat", SizeBytes: 8192, Checksum: 0xdeadbeef, Pages: 2, Path: "hot-1024.dat", Generation: 1},
			{Kind: "history", Name: "history.000001.dat", SizeBytes: 4096, Checksum: 0x12345678, Pages: 1},
			{Kind: "cold", Name: "cold/0"},
		},
	}
	if err := orig.StoreAtomic(dir); err != nil {
		t.Fatal(err)
	}
	got, err := LoadManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(orig, got) {
		t.Fatalf("manifest mismatch:\n got=%+v\nwant=%+v", got, orig)
	}
	// No temp file left behind.
	if _, err := os.Stat(ManifestPath(dir) + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("temp file left behind: %v", err)
	}
}

func TestManifestFaultInjectionLeavesPreviousIntact(t *testing.T) {
	dir := t.TempDir()
	first := &Manifest{FormatVersion: ManifestFormatVersion, CollectionID: 1, Name: "first", CheckpointLSN: 10}
	if err := first.StoreAtomic(dir); err != nil {
		t.Fatal(err)
	}
	second := &Manifest{FormatVersion: ManifestFormatVersion, CollectionID: 2, Name: "second", CheckpointLSN: 20}

	checkIntact := func(label string) {
		t.Helper()
		got, err := LoadManifest(dir)
		if err != nil {
			t.Fatalf("%s: load: %v", label, err)
		}
		if got == nil || got.Name != "first" || got.CheckpointLSN != 10 {
			t.Fatalf("%s: previous manifest was altered: %+v", label, got)
		}
		if _, err := os.Stat(ManifestPath(dir) + ".tmp"); !os.IsNotExist(err) {
			t.Fatalf("%s: temp file left behind", label)
		}
	}

	// Write failure.
	oldWrite := manifestWriteRaw
	manifestWriteRaw = func(f *os.File, data []byte) (int, error) {
		return 0, os.ErrClosed
	}
	err := second.StoreAtomic(dir)
	manifestWriteRaw = oldWrite
	if err == nil {
		t.Fatal("write fault was not surfaced")
	}
	checkIntact("write")

	// fsync failure.
	oldFsync := fsyncFile
	fsyncFile = func(f *os.File) error { return os.ErrInvalid }
	err = second.StoreAtomic(dir)
	fsyncFile = oldFsync
	if err == nil {
		t.Fatal("fsync fault was not surfaced")
	}
	checkIntact("fsync")

	// rename failure.
	oldRename := renameFile
	renameFile = func(oldPath, newPath string) error { return os.ErrPermission }
	err = second.StoreAtomic(dir)
	renameFile = oldRename
	if err == nil {
		t.Fatal("rename fault was not surfaced")
	}
	checkIntact("rename")

	// After hooks are restored, a normal write succeeds and replaces the manifest.
	if err := second.StoreAtomic(dir); err != nil {
		t.Fatal(err)
	}
	got, err := LoadManifest(dir)
	if err != nil || got.Name != "second" || got.CheckpointLSN != 20 {
		t.Fatalf("after recovery load=%+v err=%v", got, err)
	}
}

func TestManifestAcceptsPrevVersionAndRejectsInvalid(t *testing.T) {
	dir := t.TempDir()
	// N-1 (version 1) manifest written by an older node must still parse.
	old := &Manifest{FormatVersion: ManifestPrevFormatVersion, CollectionID: 9, Name: "legacy"}
	data, err := MarshalManifest(old)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ManifestPath(dir), data, 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := LoadManifest(dir)
	if err != nil || got == nil || got.Name != "legacy" || got.FormatVersion != ManifestPrevFormatVersion {
		t.Fatalf("N-1 load got=%+v err=%v", got, err)
	}

	// Future version rejected.
	future := &Manifest{FormatVersion: ManifestFormatVersion + 1, CollectionID: 1, Name: "future"}
	fdata, err := MarshalManifest(future)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ManifestPath(dir), fdata, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadManifest(dir); err == nil {
		t.Fatal("future manifest version accepted")
	}

	// Checksum corruption detected.
	bad := append([]byte(nil), data...)
	bad[0] ^= 0xff
	if err := os.WriteFile(ManifestPath(dir), bad, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadManifest(dir); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("corrupt manifest err=%v want KindCorrupt", err)
	}
	// Non-JSON corrupt.
	if err := os.WriteFile(ManifestPath(dir), []byte("{not-json"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadManifest(dir); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("non-json manifest err=%v want KindCorrupt", err)
	}
	// Empty collection name invalid.
	if err := (&Manifest{FormatVersion: ManifestFormatVersion, CollectionID: 1}).StoreAtomic(dir); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty name err=%v", err)
	}
}
