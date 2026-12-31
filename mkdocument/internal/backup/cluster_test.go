package backup

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/edge"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/repl"
)

func clusterJSONEqual(t *testing.T, a, b []byte) bool {
	t.Helper()
	var va, vb any
	if err := json.Unmarshal(a, &va); err != nil {
		t.Fatalf("parse %s: %v", a, err)
	}
	if err := json.Unmarshal(b, &vb); err != nil {
		t.Fatalf("parse %s: %v", b, err)
	}
	return reflect.DeepEqual(va, vb)
}

func TestClusterBackupRestoreMembershipConfigAndIncarnationBump(t *testing.T) {
	dirA := t.TempDir()
	dirB := t.TempDir()
	idA := seedShard(t, dirA, "orders", []byte("order-a"), 100)
	idB := seedShard(t, dirB, "users", []byte("user-b"), 100)
	if err := WriteIncarnation(dirA, 5); err != nil {
		t.Fatal(err)
	}
	if err := WriteIncarnation(dirB, 2); err != nil {
		t.Fatal(err)
	}

	backupDir := t.TempDir()
	rfConfig := []byte(`{"rf":3,"zone":"east"}`)
	membership := repl.RaftMembership{Voters: []repl.NodeID{1, 2, 3}, Learners: []repl.NodeID{4}}
	man, err := CreateCluster(backupDir, ClusterCreateOptions{
		IncludeIndexes: true,
		ClusterTime:    100,
		Shards: []ClusterShardSpec{
			{ShardID: "s0", DataDir: dirA, RaftIndex: 11, Membership: membership, Config: rfConfig},
			{ShardID: "s1", DataDir: dirB, RaftIndex: 7, Membership: membership, Config: rfConfig},
		},
	})
	if err != nil {
		t.Fatalf("CreateCluster: %v", err)
	}
	if err := VerifyCluster(backupDir); err != nil {
		t.Fatalf("VerifyCluster: %v", err)
	}
	loaded, err := LoadClusterManifest(backupDir)
	if err != nil {
		t.Fatalf("LoadClusterManifest: %v", err)
	}
	if loaded.ClusterTime < 100 || loaded.Incarnation != 5 || len(loaded.Shards) != 2 {
		t.Fatalf("cluster manifest = %+v", loaded)
	}
	if loaded.BackupID == "" || loaded.BackupID != man.BackupID {
		t.Fatalf("backup id mismatch: loaded=%q returned=%q", loaded.BackupID, man.BackupID)
	}
	for i, wantID := range []string{"s0", "s1"} {
		sh := loaded.Shards[i]
		if sh.ShardID != wantID || sh.BackupID == "" {
			t.Fatalf("shard manifest[%d] = %+v", i, sh)
		}
		if len(sh.Membership.Voters) != 3 || len(sh.Membership.Learners) != 1 {
			t.Fatalf("shard %s membership not captured: %+v", sh.ShardID, sh.Membership)
		}
		if !clusterJSONEqual(t, sh.Config, rfConfig) {
			t.Fatalf("shard %s raft config = %s want %s", sh.ShardID, sh.Config, rfConfig)
		}
	}
	if loaded.Shards[0].RaftIndex != 11 || loaded.Shards[1].RaftIndex != 7 {
		t.Fatalf("shard raft indexes = %d/%d", loaded.Shards[0].RaftIndex, loaded.Shards[1].RaftIndex)
	}
	sm0, err := LoadManifest(filepath.Join(backupDir, "shards", "s0"))
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Shards[0].CheckpointLSN != sm0.CheckpointLSN || loaded.Shards[0].ClusterTime != sm0.ClusterTime {
		t.Fatalf("shard s0 snapshot metadata mismatch: %+v vs %+v", loaded.Shards[0], sm0)
	}

	// Restore into a cluster: data, membership and config restored; incarnation
	// bumps from the previous destination incarnation.
	clusterRoot := filepath.Join(t.TempDir(), "restored-cluster")
	if err := os.MkdirAll(clusterRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := WriteIncarnation(clusterRoot, 9); err != nil {
		t.Fatal(err)
	}
	if err := RestoreCluster(backupDir, clusterRoot, ClusterRestoreOptions{RestoreOptions: RestoreOptions{Force: true}}); err != nil {
		t.Fatalf("RestoreCluster: %v", err)
	}
	if got := ReadIncarnation(clusterRoot); got != 10 {
		t.Fatalf("cluster restore incarnation = %d want 10 (bumped from 9)", got)
	}
	gotA := snapshotState(t, filepath.Join(clusterRoot, "shards", "s0"), "orders")
	gotB := snapshotState(t, filepath.Join(clusterRoot, "shards", "s1"), "users")
	if string(gotA[idA].data) != "order-a" || gotA[idA].version != 100 {
		t.Fatalf("shard s0 data/version = %+v", gotA[idA])
	}
	if string(gotB[idB].data) != "user-b" || gotB[idB].version != 100 {
		t.Fatalf("shard s1 data/version = %+v", gotB[idB])
	}
	restoredRaw, err := os.ReadFile(filepath.Join(clusterRoot, clusterManifestName))
	if err != nil {
		t.Fatalf("read restored cluster manifest: %v", err)
	}
	var restoredManifest ClusterManifest
	if err := json.Unmarshal(restoredRaw, &restoredManifest); err != nil {
		t.Fatalf("parse restored cluster manifest: %v", err)
	}
	if len(restoredManifest.Shards) != 2 || restoredManifest.Shards[0].BackupID != loaded.Shards[0].BackupID {
		t.Fatalf("restored cluster manifest mismatch: %+v", restoredManifest)
	}
	if len(restoredManifest.Shards[0].Membership.Voters) != 3 || !clusterJSONEqual(t, restoredManifest.Shards[0].Config, rfConfig) {
		t.Fatalf("restored membership/config mismatch: %+v", restoredManifest.Shards[0])
	}

	// Restore into a single node: all shard collections merged and accessible.
	single := filepath.Join(t.TempDir(), "single")
	if err := RestoreCluster(backupDir, single, ClusterRestoreOptions{SingleNode: true}); err != nil {
		t.Fatalf("single-node RestoreCluster: %v", err)
	}
	if after := ReadIncarnation(single); after <= 1 {
		t.Fatalf("single-node restore incarnation = %d did not bump", after)
	}
	if st := snapshotState(t, single, "orders"); string(st[idA].data) != "order-a" {
		t.Fatalf("single-node orders missing: %+v", st)
	}
	if st := snapshotState(t, single, "users"); string(st[idB].data) != "user-b" {
		t.Fatalf("single-node users missing: %+v", st)
	}
	// Refuses to overwrite a non-empty target without Force.
	if err := RestoreCluster(backupDir, single, ClusterRestoreOptions{SingleNode: true}); err == nil {
		t.Fatal("non-force restore over non-empty directory accepted")
	}

	// Sync clients resync with server_restored when incarnation increases.
	before := uint64(1)
	srv, err := edge.NewSyncServer(edge.SyncServerConfig{Incarnation: before})
	if err != nil {
		t.Fatal(err)
	}
	scope := edge.Scope{ID: "s", Hash: "h1"}
	base, err := srv.Pull(t.Context(), "dev", scope, "", 10, 1<<20)
	if err != nil || base.Checkpoint == "" {
		t.Fatalf("baseline pull %+v err=%v", base, err)
	}
	srv.SetIncarnation(10)
	resync, err := srv.Pull(t.Context(), "dev", scope, base.Checkpoint, 10, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if !resync.ResyncRequired || resync.ResyncReason != "server_restored" {
		t.Fatalf("client did not resync on incarnation bump: %+v", resync)
	}
}

func TestClusterVerifyDetectsTampering(t *testing.T) {
	dir := t.TempDir()
	seedShard(t, dir, "docs", []byte("payload"), 10)
	backupDir := t.TempDir()
	if _, err := CreateCluster(backupDir, ClusterCreateOptions{
		Shards: []ClusterShardSpec{{ShardID: "s0", DataDir: dir, RaftIndex: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := VerifyCluster(backupDir); err != nil {
		t.Fatalf("verify fresh: %v", err)
	}
	// Tamper the cluster manifest envelope checksum.
	manifestPath := filepath.Join(backupDir, clusterManifestName)
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	var env clusterEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatal(err)
	}
	env.Manifest = bytes.Replace(env.Manifest, []byte(`"cluster_time":`), []byte(`"cluster_time":9`), 1)
	bad, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifestPath, bad, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := VerifyCluster(backupDir); err == nil || !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("tampered cluster manifest err = %v", err)
	}
	if err := os.WriteFile(manifestPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := VerifyCluster(backupDir); err != nil {
		t.Fatalf("restored manifest verify: %v", err)
	}
	// Tamper a per-shard backup payload file: VerifyCluster detects corruption.
	victim := ""
	if err := filepath.WalkDir(filepath.Join(backupDir, "shards"), func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || victim != "" {
			return nil
		}
		if info, ierr := d.Info(); ierr == nil && info.Size() > 0 && filepath.Base(path) != "manifest.json" {
			victim = path
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if victim == "" {
		t.Fatal("no per-shard payload file found")
	}
	data, err := os.ReadFile(victim)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(victim, append(data, []byte("tamper")...), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := VerifyCluster(backupDir); err == nil || !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("tampered shard payload err = %v", err)
	}
	// Missing shard directory is also detected.
	if err := os.WriteFile(victim, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(backupDir, "shards", "s0")); err != nil {
		t.Fatal(err)
	}
	if err := VerifyCluster(backupDir); err == nil {
		t.Fatal("missing shard backup accepted")
	}
}
