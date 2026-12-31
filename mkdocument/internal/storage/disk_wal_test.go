package storage

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestDiskEngineCollectionCheckpointsAndMixedLag(t *testing.T) {
	vfs := NewMemVFS()
	engine := openMemDiskEngine(t, vfs, DiskEngineOptions{})
	if err := engine.CreateCollection(DefaultCollectionOptions("a")); err != nil {
		t.Fatal(err)
	}
	if err := engine.CreateCollection(DefaultCollectionOptions("b")); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDoc("a", nil, []byte("A"), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDoc("b", nil, []byte("B"), 1); err != nil {
		t.Fatal(err)
	}
	idA, err := engine.CollectionID("a")
	if err != nil || idA == 0 {
		t.Fatalf("CollectionID(a) = %d, %v", idA, err)
	}
	idB, err := engine.CollectionID("b")
	if err != nil || idB == 0 || idB == idA {
		t.Fatalf("CollectionID(b) = %d, %v (a=%d)", idB, err, idA)
	}
	if name, ok := engine.CollectionNameByID(idA); !ok || name != "a" {
		t.Fatalf("CollectionNameByID(%d) = %q %v", idA, name, ok)
	}
	if _, err := engine.CollectionID("missing"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("CollectionID(missing) err = %v", err)
	}
	if err := engine.FlushCollectionUpTo("missing", 1); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("FlushCollectionUpTo(missing) err = %v", err)
	}

	// Flush only a -> b lags at 0, global checkpoint must stay 0.
	if err := engine.FlushCollectionUpTo("a", 10); err != nil {
		t.Fatal(err)
	}
	if cp, err := engine.CollectionCheckpoint("a"); err != nil || cp != 10 {
		t.Fatalf("a checkpoint = %d, %v", cp, err)
	}
	if got := engine.LastCheckpoint(); got != 0 {
		t.Fatalf("LastCheckpoint with lagging b = %d, want 0", got)
	}
	if got := engine.MinCollectionCheckpoint(); got != 0 {
		t.Fatalf("MinCollectionCheckpoint = %d, want 0", got)
	}
	// Advance a further, then b to 4: min is 4.
	if err := engine.FlushCollectionUpTo("a", 12); err != nil {
		t.Fatal(err)
	}
	if err := engine.FlushCollectionUpTo("b", 4); err != nil {
		t.Fatal(err)
	}
	if got := engine.LastCheckpoint(); got != 4 {
		t.Fatalf("LastCheckpoint = %d, want 4 (mixed lag)", got)
	}
	cps := engine.CollectionCheckpoints()
	if cps["a"] != 12 || cps["b"] != 4 {
		t.Fatalf("checkpoints = %v", cps)
	}
	// Flush both to 20 via global FlushUpTo.
	if err := engine.FlushUpTo(20); err != nil {
		t.Fatal(err)
	}
	if got := engine.LastCheckpoint(); got != 20 {
		t.Fatalf("LastCheckpoint after global flush = %d, want 20", got)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen restores both collection ids and the min manifest checkpoint.
	reopened := openMemDiskEngine(t, vfs, DiskEngineOptions{})
	defer reopened.Close()
	if got := reopened.LastCheckpoint(); got != 20 {
		t.Fatalf("reopened LastCheckpoint = %d, want 20", got)
	}
	if got, err := reopened.CollectionID("a"); err != nil || got != idA {
		t.Fatalf("reopened CollectionID(a) = %d, %v", got, err)
	}
	if got, err := reopened.CollectionID("b"); err != nil || got != idB {
		t.Fatalf("reopened CollectionID(b) = %d, %v", got, err)
	}
	if name, ok := reopened.CollectionNameByID(idB); !ok || name != "b" {
		t.Fatalf("reopened CollectionNameByID = %q %v", name, ok)
	}
}

// manifestFailVFS fails manifest renames for one collection directory.
type manifestFailVFS struct {
	VFS
	failCollection string
	failures       atomic.Int64
}

func (v *manifestFailVFS) Rename(oldPath, newPath string) error {
	if v.failCollection != "" && strings.Contains(filepath.ToSlash(newPath), "/"+v.failCollection+"/manifest.json") {
		v.failures.Add(1)
		return errors.New("injected manifest rename failure")
	}
	return v.VFS.Rename(oldPath, newPath)
}

func (v *manifestFailVFS) Open(name string, flag int, perm os.FileMode) (File, error) {
	// Ensure O_CREATE/open-only path failures are transparent.
	return v.VFS.Open(name, flag, perm)
}

func TestDiskEnginePartialCheckpointFailurePreservesLaggingManifest(t *testing.T) {
	base := NewMemVFS()
	fault := &manifestFailVFS{VFS: base}
	engine := openMemDiskEngine(t, fault, DiskEngineOptions{})
	if err := engine.CreateCollection(DefaultCollectionOptions("a")); err != nil {
		t.Fatal(err)
	}
	if err := engine.CreateCollection(DefaultCollectionOptions("b")); err != nil {
		t.Fatal(err)
	}
	fault.failCollection = "b"
	if _, err := engine.PutDoc("a", nil, []byte("A"), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDoc("b", nil, []byte("B"), 1); err != nil {
		t.Fatal(err)
	}
	// FlushUpTo flushes a then b (sorted); b's manifest rename fails.
	if err := engine.FlushUpTo(9); err == nil {
		t.Fatal("expected manifest failure for b")
	}
	if fault.failures.Load() == 0 {
		t.Fatal("fault was not injected")
	}
	// a persisted 9; b must remain at its durable/in-memory old checkpoint 0.
	if cp, err := engine.CollectionCheckpoint("a"); err != nil || cp != 9 {
		t.Fatalf("a checkpoint = %d, %v", cp, err)
	}
	if cp, err := engine.CollectionCheckpoint("b"); err != nil || cp != 0 {
		t.Fatalf("b checkpoint = %d, %v (in-memory manifest was advanced despite failed persist)", cp, err)
	}
	if got := engine.LastCheckpoint(); got != 0 {
		t.Fatalf("LastCheckpoint after partial failure = %d, want 0", got)
	}
	// Clear fault and retry: both catch up; WAL pruning through min is safe.
	fault.failCollection = ""
	if err := engine.FlushUpTo(9); err != nil {
		t.Fatal(err)
	}
	if got := engine.LastCheckpoint(); got != 9 {
		t.Fatalf("LastCheckpoint after retry = %d, want 9", got)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openMemDiskEngine(t, base, DiskEngineOptions{})
	defer reopened.Close()
	if got := reopened.LastCheckpoint(); got != 9 {
		t.Fatalf("reopened LastCheckpoint = %d, want 9", got)
	}
	if cp, err := reopened.CollectionCheckpoint("a"); err != nil || cp != 9 {
		t.Fatalf("reopened a = %d, %v", cp, err)
	}
	if cp, err := reopened.CollectionCheckpoint("b"); err != nil || cp != 9 {
		t.Fatalf("reopened b = %d, %v", cp, err)
	}
}

func TestDiskEngineEarlyFlushBeforeManifestCrashBoundary(t *testing.T) {
	// A failure while syncing a collection directory after data fsync but
	// before manifest persistence must leave the previous manifest checkpoint
	// authoritative and readable on reopen.
	base := NewMemVFS()
	fault := &manifestFailVFS{VFS: base}
	engine := openMemDiskEngine(t, fault, DiskEngineOptions{})
	if err := engine.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}
	fault.failCollection = "docs"
	id, err := engine.PutDoc("docs", nil, []byte("v1"), 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDoc("docs", &id, []byte("v2"), 2); err != nil {
		t.Fatal(err)
	}
	if err := engine.FlushUpTo(10); err == nil {
		t.Fatal("expected manifest failure")
	}
	if got := engine.LastCheckpoint(); got != 0 {
		t.Fatalf("LastCheckpoint on failed flush = %d, want 0", got)
	}
	// Reopen must still see v2 even though checkpoint stayed 0; recovery will
	// replay from 0 idempotently.
	fault.failCollection = ""
	reopened := openMemDiskEngine(t, base, DiskEngineOptions{})
	defer reopened.Close()
	if got := reopened.LastCheckpoint(); got != 0 {
		t.Fatalf("reopened checkpoint = %d, want 0", got)
	}
	rec, ok, err := reopened.GetDoc("docs", id, 2)
	if err != nil || !ok || string(rec.Bytes) != "v2" {
		t.Fatalf("doc after failed checkpoint: %+v ok=%v err=%v", rec, ok, err)
	}
}
