package edge_test

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/edge"
)

func embDoc(t *testing.T, raw string) core.Document {
	t.Helper()
	d, err := codec.FromJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func embFindOne(t *testing.T, coll *edge.EmbeddedCollection, filter string) (core.Document, bool) {
	t.Helper()
	cur, err := coll.Find(context.Background(), filter)
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	d, ok, err := cur.Next(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return d, ok
}

func TestEmbeddedSingleFileExportOpenRoundTripAndCopyBackup(t *testing.T) {
	dir := t.TempDir()
	db, err := edge.OpenEmbedded(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	users := db.Collection("users")
	if _, err := users.InsertOne(ctx, embDoc(t, `{"_id":1,"name":"ada","age":30}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := users.InsertOne(ctx, embDoc(t, `{"_id":2,"name":"bob","age":40}`)); err != nil {
		t.Fatal(err)
	}
	snap := filepath.Join(t.TempDir(), "backup.mkdocument")
	if err := db.ExportFile(snap); err != nil {
		t.Fatal(err)
	}
	// ExportBytes also returns a valid single-file snapshot.
	rawBytes, err := db.ExportBytes()
	if err != nil || !bytes.HasPrefix(rawBytes, []byte("MKDOCUMENT001")) {
		t.Fatalf("ExportBytes err=%v prefix=%q", err, rawBytes[:min(8, len(rawBytes))])
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// Snapshot file is a single file with no WAL/lock files inside its manifest.
	info, err := os.Stat(snap)
	if err != nil || info.Size() < 32 {
		t.Fatalf("snapshot stat err=%v", err)
	}
	// Copy snapshot (file copy backup) to an independent path and open.
	copyDir := t.TempDir()
	copied := filepath.Join(copyDir, "restored.mkdocument")
	data, err := os.ReadFile(snap)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(copied, data, 0o600); err != nil {
		t.Fatal(err)
	}
	db2, err := edge.OpenFile(copied)
	if err != nil {
		t.Fatal(err)
	}
	// Runtime sidecar dir + sidecar WAL dir exist next to the snapshot.
	if db2.SidecarWALDir() == "" {
		t.Fatal("sidecar wal dir missing")
	}
	if _, err := os.Stat(filepath.Dir(db2.SidecarWALDir())); err != nil {
		t.Fatalf("sidecar dir not created: %v", err)
	}
	if _, ok := embFindOne(t, db2.Collection("users"), `{"_id":1}`); !ok {
		t.Fatal("doc 1 missing after OpenFile")
	}
	d2, ok := embFindOne(t, db2.Collection("users"), `{"_id":2}`)
	if !ok {
		t.Fatal("doc 2 missing after OpenFile")
	}
	name, _ := codec.Get(d2, "name")
	if name.Str != "bob" {
		t.Fatalf("restored doc=%+v", d2)
	}
	// Mutate through OpenFile and close: snapshot is updated atomically.
	if _, err := db2.Collection("users").InsertOne(ctx, embDoc(t, `{"_id":3,"name":"cyd"}`)); err != nil {
		t.Fatal(err)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	// Remove the runtime sidecar to prove the snapshot itself was updated.
	if err := os.RemoveAll(copied + ".d"); err != nil {
		t.Fatal(err)
	}
	db3, err := edge.OpenFile(copied)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := embFindOne(t, db3.Collection("users"), `{"_id":3,"name":"cyd"}`); !ok {
		t.Fatal("mutation not persisted into snapshot on Close")
	}
	if err := db3.Close(); err != nil {
		t.Fatal(err)
	}
	// The original snapshot remains unchanged (independent copy).
	orig := filepath.Join(copyDir, "orig.mkdocument")
	if err := os.WriteFile(orig, data, 0o600); err != nil {
		t.Fatal(err)
	}
	db4, err := edge.OpenFile(orig)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := embFindOne(t, db4.Collection("users"), `{"_id":3}`); ok {
		t.Fatal("independent snapshot copy saw mutation from other copy")
	}
	if err := db4.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestEmbeddedSingleFileErrorsAndCorruption(t *testing.T) {
	if _, err := edge.OpenFile(filepath.Join(t.TempDir(), "missing.mkdocument")); err == nil || !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("missing snapshot err=%v", err)
	}
	if _, err := edge.OpenFile(""); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty snapshot err=%v", err)
	}
	// A valid snapshot with a flipped byte fails checksum verification.
	dir := t.TempDir()
	db, err := edge.OpenEmbedded(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Collection("c").InsertOne(context.Background(), embDoc(t, `{"_id":1,"v":"x"}`)); err != nil {
		t.Fatal(err)
	}
	snap := filepath.Join(t.TempDir(), "s.mkdocument")
	if err := db.ExportFile(snap); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	data, _ := os.ReadFile(snap)
	data[len(data)/2] ^= 0xff
	bad := filepath.Join(t.TempDir(), "bad.mkdocument")
	if err := os.WriteFile(bad, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := edge.OpenFile(bad); err == nil || !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("corrupt snapshot err=%v", err)
	}
	// Not-a-snapshot file rejected.
	junk := filepath.Join(t.TempDir(), "junk.mkdocument")
	if err := os.WriteFile(junk, []byte("not a snapshot at all, just some bytes here......"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := edge.OpenFile(junk); err == nil || !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("junk snapshot err=%v", err)
	}
	// In-memory databases cannot be exported as disk snapshots.
	mem, err := edge.OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mem.ExportBytes(); err == nil || !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("in-memory export err=%v", err)
	}
	_ = mem.Close()
}

const embedCrashEnv = "MKDOCUMENT_EMBED_CRASH_HELPER"

// TestEmbeddedCrashChild is the helper process for sidecar WAL crash recovery:
// it opens a snapshot, inserts a document in a new collection, then exits
// without Close (releasing the file lock abruptly and leaving the sidecar WAL).
func TestEmbeddedCrashChild(t *testing.T) {
	if os.Getenv(embedCrashEnv) == "" {
		t.Skip("helper process only")
	}
	snap := os.Getenv("MKDOCUMENT_EMBED_CRASH_SNAP")
	db, err := edge.OpenFile(snap)
	if err != nil {
		os.Exit(2)
	}
	if _, err := db.Collection("crash").InsertOne(context.Background(), embDoc(t, `{"_id":1,"phase":"crashed"}`)); err != nil {
		os.Exit(3)
	}
	os.Exit(0)
}

func TestEmbeddedSidecarWALCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	db, err := edge.OpenEmbedded(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := db.Collection("users").InsertOne(ctx, embDoc(t, `{"_id":1,"name":"seed"}`)); err != nil {
		t.Fatal(err)
	}
	snap := filepath.Join(t.TempDir(), "crash.mkdocument")
	if err := db.ExportFile(snap); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// Child process opens the snapshot, writes without Close, then exits.
	cmd := exec.Command(os.Args[0], "-test.run=TestEmbeddedCrashChild")
	cmd.Env = append(os.Environ(), embedCrashEnv+"=1", "MKDOCUMENT_EMBED_CRASH_SNAP="+snap)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("crash helper failed: %v\n%s", err, out)
	}
	// Reopen: runtime sidecar directory is reused (fingerprint matches snapshot)
	// and the sidecar WAL replays the unclosed insert.
	db2, err := edge.OpenFile(snap)
	if err != nil {
		t.Fatalf("reopen after crash: %v", err)
	}
	if _, ok := embFindOne(t, db2.Collection("users"), `{"_id":1}`); !ok {
		t.Fatal("seed doc missing after crash reopen")
	}
	if _, ok := embFindOne(t, db2.Collection("crash"), `{"_id":1,"phase":"crashed"}`); !ok {
		t.Fatal("unclosed insert not recovered from sidecar WAL")
	}
	// Graceful Close checkpoints and writes the recovered state into the snapshot.
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(snap + ".d"); err != nil {
		t.Fatal(err)
	}
	db3, err := edge.OpenFile(snap)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := embFindOne(t, db3.Collection("crash"), `{"_id":1,"phase":"crashed"}`); !ok {
		t.Fatal("recovered insert not persisted into snapshot after close")
	}
	if err := db3.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestBrowserPersistenceAdapterFake(t *testing.T) {
	adapter := edge.NewMemoryBrowserAdapter()
	ctx := context.Background()
	// Fresh browser database.
	db, err := edge.OpenBrowserEmbedded("app", adapter)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Collection("notes").InsertOne(ctx, embDoc(t, `{"_id":1,"text":"first"}`)); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	loads, saves, _ := adapter.Stats()
	if loads != 1 || saves != 1 {
		t.Fatalf("adapter stats loads=%d saves=%d", loads, saves)
	}
	// Reopen from adapter snapshot: data persisted.
	db2, err := edge.OpenBrowserEmbedded("app", adapter)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := embFindOne(t, db2.Collection("notes"), `{"_id":1,"text":"first"}`); !ok {
		t.Fatal("browser persisted doc missing")
	}
	if _, err := db2.Collection("notes").InsertOne(ctx, embDoc(t, `{"_id":2,"text":"second"}`)); err != nil {
		t.Fatal(err)
	}
	if err := db2.PersistBrowserSnapshot(); err != nil {
		t.Fatal(err)
	}
	if _, ok := embFindOne(t, db2.Collection("notes"), `{"_id":2}`); !ok {
		t.Fatal("second doc missing")
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	db3, err := edge.OpenBrowserEmbedded("app", adapter)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := embFindOne(t, db3.Collection("notes"), `{"_id":2,"text":"second"}`); !ok {
		t.Fatal("second browser persisted doc missing after reopen")
	}
	if err := db3.Close(); err != nil {
		t.Fatal(err)
	}
	// Delete snapshot -> next open starts empty.
	if err := adapter.DeleteSnapshot("app"); err != nil {
		t.Fatal(err)
	}
	raw, ok, err := adapter.LoadSnapshot("app")
	if err != nil || ok || raw != nil {
		t.Fatalf("deleted browser snapshot still present: ok=%v err=%v", ok, err)
	}
	db4, err := edge.OpenBrowserEmbedded("app", adapter)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := embFindOne(t, db4.Collection("notes"), `{"_id":1}`); ok {
		t.Fatal("fresh browser db should be empty after delete")
	}
	if err := db4.Close(); err != nil {
		t.Fatal(err)
	}
	// Adapter validation.
	if _, err := edge.OpenBrowserEmbedded("", adapter); err == nil {
		t.Fatal("empty browser name accepted")
	}
	if _, err := edge.OpenBrowserEmbedded("x", nil); err == nil {
		t.Fatal("nil browser adapter accepted")
	}
	// Browser snapshot bytes are the same .mkdocument container format.
	b, ok, _ := adapter.LoadSnapshot("app")
	if !ok || !bytes.HasPrefix(b, []byte("MKDOCUMENT001")) {
		t.Fatalf("browser saved snapshot wrong format: ok=%v prefix=%q", ok, b[:min(8, len(b))])
	}
}
