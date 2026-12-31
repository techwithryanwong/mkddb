package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/edge"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/repl"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

func TestAcceptanceSingleNodeRestoreAndPITRMatchLiveSnapshot(t *testing.T) {
	dataDir := t.TempDir()
	coll := "docs"
	eng := openTestEngine(t, dataDir)
	if err := eng.CreateCollection(storage.DefaultCollectionOptions(coll)); err != nil {
		t.Fatal(err)
	}
	id1, err := eng.PutDoc(coll, nil, []byte("v100-a"), 100)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := eng.PutDoc(coll, nil, []byte("x100"), 100)
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := storage.LoadManifest(filepath.Join(dataDir, "default", coll))
	if err != nil {
		t.Fatal(err)
	}
	collID := core.CollectionID(manifest.CollectionID)
	appendWALEntries(t, dataDir, collID, []struct {
		typ  wal.RecordType
		data []byte
		doc  core.DocID
		ver  uint64
	}{
		{wal.RecInsert, []byte("v100-a"), id1, 100},
		{wal.RecInsert, []byte("x100"), id2, 100},
	})

	backupDir := t.TempDir()
	if _, err := Create(dataDir, backupDir, true, false); err != nil {
		t.Fatal(err)
	}
	live := snapshotState(t, dataDir, coll)
	restored := filepath.Join(t.TempDir(), "restored")
	if err := Restore(backupDir, restored); err != nil {
		t.Fatalf("restore: %v", err)
	}
	got := snapshotState(t, restored, coll)
	if string(got[id1].data) != string(live[id1].data) || string(got[id2].data) != string(live[id2].data) {
		t.Fatalf("restored snapshot = %+v want %+v", got, live)
	}

	appendWALEntries(t, dataDir, collID, []struct {
		typ  wal.RecordType
		data []byte
		doc  core.DocID
		ver  uint64
	}{
		{wal.RecUpdate, []byte("v200"), id1, 200},
		{wal.RecInsert, []byte("z200"), 3, 200},
		{wal.RecUpdate, []byte("v300"), id1, 300},
	})
	if err := ArchiveWAL(backupDir, filepath.Join(dataDir, "wal")); err != nil {
		t.Fatal(err)
	}
	refDir := filepath.Join(t.TempDir(), "ref")
	if err := Restore(backupDir, refDir); err != nil {
		t.Fatal(err)
	}
	if err := ReplayWAL(refDir, filepath.Join(backupDir, "wal-archive", "wal"), 0, 200); err != nil {
		t.Fatal(err)
	}
	pitrDir := filepath.Join(t.TempDir(), "pitr")
	if err := PointInTime(backupDir, pitrDir, 200); err != nil {
		t.Fatalf("pitr: %v", err)
	}
	want := snapshotState(t, refDir, coll)
	pitrGot := snapshotState(t, pitrDir, coll)
	if string(pitrGot[id1].data) != string(want[id1].data) || pitrGot[id1].version != want[id1].version {
		t.Fatalf("pitr state %+v want %+v", pitrGot[id1], want[id1])
	}
	if string(pitrGot[id1].data) != "v200" {
		t.Fatalf("pitr id1 = %q want v200", pitrGot[id1].data)
	}
}

func TestAcceptanceShardedRestoreAndPITRMatchLiveSnapshot(t *testing.T) {
	shardA := t.TempDir()
	shardB := t.TempDir()
	idA := seedShard(t, shardA, "orders", []byte("order-a"), 100)
	idB := seedShard(t, shardB, "users", []byte("user-b"), 100)

	backupDir := t.TempDir()
	man, err := CreateCluster(backupDir, ClusterCreateOptions{
		IncludeIndexes: true,
		ClusterTime:    100,
		Shards: []ClusterShardSpec{
			{ShardID: "s0", DataDir: shardA, RaftIndex: 11, Membership: repl.RaftMembership{Voters: []repl.NodeID{1, 2, 3}}, Config: []byte(`{"rf":3}`)},
			{ShardID: "s1", DataDir: shardB, RaftIndex: 7, Membership: repl.RaftMembership{Voters: []repl.NodeID{1, 2, 3}}, Config: []byte(`{"rf":3}`)},
		},
	})
	if err != nil {
		t.Fatalf("CreateCluster: %v", err)
	}
	if err := VerifyCluster(backupDir); err != nil {
		t.Fatalf("VerifyCluster: %v", err)
	}
	if man.ClusterTime < 100 || len(man.Shards) != 2 {
		t.Fatalf("cluster manifest = %+v", man)
	}
	if len(man.Shards[0].Membership.Voters) != 3 {
		t.Fatalf("membership not captured: %+v", man.Shards[0].Membership)
	}

	clusterOut := filepath.Join(t.TempDir(), "cluster")
	if err := RestoreCluster(backupDir, clusterOut, ClusterRestoreOptions{}); err != nil {
		t.Fatalf("RestoreCluster: %v", err)
	}
	gotA := snapshotState(t, filepath.Join(clusterOut, "shards", "s0"), "orders")
	gotB := snapshotState(t, filepath.Join(clusterOut, "shards", "s1"), "users")
	if string(gotA[idA].data) != "order-a" || string(gotB[idB].data) != "user-b" {
		t.Fatalf("cluster restore mismatch a=%+v b=%+v", gotA[idA], gotB[idB])
	}

	single := filepath.Join(t.TempDir(), "single")
	if err := RestoreCluster(backupDir, single, ClusterRestoreOptions{SingleNode: true}); err != nil {
		t.Fatalf("single-node cluster restore: %v", err)
	}
	if string(snapshotState(t, single, "orders")[idA].data) != "order-a" {
		t.Fatal("single-node restore missing orders")
	}
	if string(snapshotState(t, single, "users")[idB].data) != "user-b" {
		t.Fatal("single-node restore missing users")
	}

	writeShardOplog(t, filepath.Join(backupDir, "shards", "s0"), "orders", idA, 200, []byte("order-a2"))
	writeShardOplog(t, filepath.Join(backupDir, "shards", "s1"), "users", idB, 200, []byte("user-b2"))
	pitrOut := filepath.Join(t.TempDir(), "pitr-cluster")
	if err := PointInTimeCluster(backupDir, pitrOut, 200, ClusterRestoreOptions{}); err != nil {
		t.Fatalf("PointInTimeCluster: %v", err)
	}
	if string(snapshotState(t, filepath.Join(pitrOut, "shards", "s0"), "orders")[idA].data) != "order-a2" {
		t.Fatal("sharded PITR did not replay shard s0")
	}
	if string(snapshotState(t, filepath.Join(pitrOut, "shards", "s1"), "users")[idB].data) != "user-b2" {
		t.Fatal("sharded PITR did not replay shard s1")
	}
}

func TestAcceptancePurgeSurvivesRestore(t *testing.T) {
	dir, ids, _ := makeRestoreDataDir(t, "docs", []uint64{10, 11, 12})
	backupDir := t.TempDir()
	if _, err := Create(dir, backupDir, false, false); err != nil {
		t.Fatal(err)
	}
	if err := AppendPurgeRecord(backupDir, PurgeRecord{Collection: "docs", DocID: ids[0], AtMS: 50, Reason: "gdpr"}); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "purged")
	if err := Restore(backupDir, out); err != nil {
		t.Fatal(err)
	}
	st := snapshotRestore(t, out, "docs")
	if !st[ids[0]].deleted {
		t.Fatalf("purged doc resurrected after restore: %+v", st[ids[0]])
	}
	if st[ids[1]].deleted || len(st[ids[1]].data) == 0 {
		t.Fatalf("live doc missing after purge restore: %+v", st[ids[1]])
	}
}

func TestAcceptanceCrashDuringBackupAndRestore(t *testing.T) {
	failData := t.TempDir()
	if err := os.MkdirAll(filepath.Join(failData, "c"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(failData, "c", "a.txt"), []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(failData, "c", "a.txt"), filepath.Join(failData, "c", "link")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	failBackup := t.TempDir()
	if _, err := Create(failData, failBackup, false, false); err == nil {
		t.Fatal("backup with symlink should fail")
	}
	if _, err := os.Stat(filepath.Join(failBackup, "manifest.json")); err == nil {
		t.Fatal("crash during backup left a manifest")
	}

	dir, ids, _ := makeRestoreDataDir(t, "docs", []uint64{10, 11})
	backupDir := t.TempDir()
	if _, err := Create(dir, backupDir, false, false); err != nil {
		t.Fatal(err)
	}
	if err := AppendPurgeRecord(backupDir, PurgeRecord{Collection: "docs", DocID: ids[0], AtMS: 1, Reason: "crash"}); err != nil {
		t.Fatal(err)
	}
	parent := t.TempDir()
	target := filepath.Join(parent, "data")
	if err := os.MkdirAll(target, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(target, "keep.txt"), []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	hookErr := core.Newf(core.KindIO, "simulated crash during restore")
	if err := RestoreWithOptions(backupDir, target, RestoreOptions{Force: true, PurgeReplay: func(PurgeRecord) error {
		return hookErr
	}}); err == nil {
		t.Fatal("restore crash hook succeeded")
	}
	if data, err := os.ReadFile(filepath.Join(target, "keep.txt")); err != nil || string(data) != "original" {
		t.Fatalf("failed restore mutated target: %v %q", err, data)
	}
}

func TestAcceptanceRollingUpgradeRollback(t *testing.T) {
	if err := RunUpgradeRollbackHarness(t.TempDir()); err != nil {
		t.Fatalf("N→N+1→rollback: %v", err)
	}
	for _, spec := range FormatSpecs() {
		if err := CheckFormat(spec.Kind, spec.Current); err != nil {
			t.Fatalf("current %s: %v", spec.Kind, err)
		}
		if err := CheckFormatForReader(spec.Kind, spec.Current+1, spec.Current); err == nil {
			t.Fatalf("old reader accepted N+1 %s", spec.Kind)
		}
	}
}

func TestAcceptanceDoctorDetectsCorruption(t *testing.T) {
	dataDir := t.TempDir()
	mustMkdocument(t, "init", "--data-dir", dataDir)
	mustMkdocument(t, "exec", "--data-dir", dataDir, `db.docs.insertOne({"_id":"a","n":1})`)
	okOut, _, code := runMkdocument(t, "doctor", "--data-dir", dataDir)
	if code != 0 || !strings.Contains(okOut, "OK") {
		t.Fatalf("healthy doctor code=%d out=%s", code, okOut)
	}
	var manifestPath string
	_ = filepath.WalkDir(dataDir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if filepath.Base(path) == "manifest.json" && manifestPath == "" && !strings.Contains(path, string(filepath.Separator)+"index"+string(filepath.Separator)) {
			manifestPath = path
		}
		return nil
	})
	if manifestPath == "" {
		t.Fatal("no collection manifest found")
	}
	if err := os.WriteFile(manifestPath, []byte("{corrupt"), 0o644); err != nil {
		t.Fatal(err)
	}
	badOut, badErr, badCode := runMkdocument(t, "doctor", "--data-dir", dataDir)
	if badCode == 0 {
		t.Fatalf("doctor succeeded on corrupt manifest: %s", badOut)
	}
	combined := badOut + badErr
	if !strings.Contains(combined, "manifest") && !strings.Contains(combined, "corrupt") {
		t.Fatalf("doctor missing corruption finding:\n%s\n%s", badOut, badErr)
	}
	if !strings.Contains(combined, "recommendation") && !strings.Contains(combined, "restore") {
		t.Fatalf("doctor missing recovery recommendation:\n%s\n%s", badOut, badErr)
	}
}

func TestAcceptanceClientsResyncOnIncarnationBump(t *testing.T) {
	dir, _, _ := makeRestoreDataDir(t, "docs", []uint64{10})
	before := ReadIncarnation(dir)
	backupDir := t.TempDir()
	if _, err := Create(dir, backupDir, false, false); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "restored")
	if err := Restore(backupDir, out); err != nil {
		t.Fatal(err)
	}
	after := ReadIncarnation(out)
	if after <= before {
		t.Fatalf("restore incarnation %d did not bump from %d", after, before)
	}

	srv, err := edge.NewSyncServer(edge.SyncServerConfig{Incarnation: before})
	if err != nil {
		t.Fatal(err)
	}
	scope := edge.Scope{ID: "s", Hash: "h1", Collections: map[string]edge.ScopeCollection{"docs": {}}}
	base, err := srv.Pull(context.Background(), "dev", scope, "", 10, 1<<20)
	if err != nil || base.Checkpoint == "" {
		t.Fatalf("baseline pull %+v err=%v", base, err)
	}
	srv.SetIncarnation(after)
	batch, err := srv.Pull(context.Background(), "dev", scope, base.Checkpoint, 10, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if !batch.ResyncRequired || batch.ResyncReason != "server_restored" {
		t.Fatalf("client did not resync after incarnation bump: %+v", batch)
	}
}

func seedShard(t *testing.T, dir, coll string, payload []byte, version uint64) core.DocID {
	t.Helper()
	eng := openTestEngine(t, dir)
	defer eng.Close()
	if err := eng.CreateCollection(storage.DefaultCollectionOptions(coll)); err != nil {
		t.Fatal(err)
	}
	id, err := eng.PutDoc(coll, nil, payload, version)
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	return id
}

func writeShardOplog(t *testing.T, backupDir, coll string, id core.DocID, ts uint64, post []byte) {
	t.Helper()
	rec := OplogFileRecord{Collection: coll, DocID: id, Version: ts, ClusterTime: ts, Op: "update", PostImage: post}
	raw, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(backupDir, "oplog.jsonl"), append(raw, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
}

var (
	mkdocumentOnce sync.Once
	mkdocumentBin  string
	mkdocumentErr  error
)

func mkdocumentBinary(t *testing.T) string {
	t.Helper()
	mkdocumentOnce.Do(func() {
		dir, err := os.MkdirTemp("", "mkdocument-accept-*")
		if err != nil {
			mkdocumentErr = err
			return
		}
		bin := filepath.Join(dir, "mkdocument")
		root, err := filepath.Abs(filepath.Join("..", ".."))
		if err != nil {
			mkdocumentErr = err
			return
		}
		cmd := exec.Command("go", "build", "-o", bin, "./cmd/mkdocument")
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			mkdocumentErr = &mkdocumentBuildError{msg: string(out), err: err}
			return
		}
		mkdocumentBin = bin
	})
	if mkdocumentErr != nil {
		t.Fatalf("build mkdocument: %v", mkdocumentErr)
	}
	return mkdocumentBin
}

type mkdocumentBuildError struct {
	msg string
	err error
}

func (e *mkdocumentBuildError) Error() string { return e.err.Error() + ": " + e.msg }

func runMkdocument(t *testing.T, args ...string) (string, string, int) {
	t.Helper()
	cmd := exec.Command(mkdocumentBinary(t), args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	code := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else {
			t.Fatalf("run mkdocument %v: %v", args, err)
		}
	}
	return stdout.String(), stderr.String(), code
}

func mustMkdocument(t *testing.T, args ...string) string {
	t.Helper()
	out, errOut, code := runMkdocument(t, args...)
	if code != 0 {
		t.Fatalf("mkdocument %v failed (%d): %s %s", args, code, out, errOut)
	}
	return out
}
