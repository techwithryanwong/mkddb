package txn

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/storage"
)

func TestConcurrentCommitSnapshotsAndLease(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(1000)
	snapshots := NewSnapshotRegistryWithClock(clock)
	store := NewMemStore()
	manager := NewTxnManagerFromConfig(TxnManagerConfig{Store: store, Snapshot: snapshots, Clock: clock})
	before, err := manager.Begin()
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			if err := manager.Autocommit(context.Background(), func(tx *Transaction) error { _, err := tx.Put("c", nil, []byte("doc")); return err }); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if latest := manager.LatestCommit(); latest != 32 {
		t.Fatalf("commit sequence %d", latest)
	}
	if _, ok, err := before.Get("c", 1); ok || err != nil {
		t.Fatalf("snapshot saw future data %t %v", ok, err)
	}
	if safe := snapshots.SafeGCTs(); safe != 0 {
		t.Fatalf("active snapshot GC floor %d", safe)
	}
	clock.Add(24 * time.Hour)
	if _, _, err = before.Get("c", 1); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("expired lease error %v", err)
	}
	if safe := snapshots.SafeGCTs(); safe != 32 {
		t.Fatalf("expired snapshot GC floor %d", safe)
	}
	_ = before.Abort()
}

func TestHistoryCompactionHonorsExpiredSnapshot(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(1000)
	snapshots := NewSnapshotRegistryWithClock(clock)
	snapshots.AdvanceCommit(8)
	handle, release := snapshots.Register(2, time.Second)
	defer release()
	history, err := storage.OpenHistoryLogWithVFS(storage.NewMemVFS(), "/history")
	if err != nil {
		t.Fatal(err)
	}
	defer history.Close()
	for version := uint64(1); version <= 8; version++ {
		if _, err = history.Append(storage.HistoryRecord{DocID: 1, Version: version, PreImage: []byte{byte(version)}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = history.CompactBefore(uint64(snapshots.SafeGCTs())); err != nil {
		t.Fatal(err)
	}
	if r, err := history.ReadVersion(1, 2); err != nil || r == nil || r.Version != 2 {
		t.Fatalf("active floor record %v %v", r, err)
	}
	clock.Add(time.Second)
	if err = snapshots.Check(handle); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("lease error %v", err)
	}
	if _, err = history.CompactBefore(uint64(snapshots.SafeGCTs())); err != nil {
		t.Fatal(err)
	}
	if r, err := history.ReadVersion(1, 2); err != nil || r != nil {
		t.Fatalf("expired snapshot retained %v %v", r, err)
	}
	if r, err := history.ReadVersion(1, 8); err != nil || r == nil || r.Version != 8 {
		t.Fatalf("latest record %v %v", r, err)
	}
}

func TestInvalidRetentionRejectedAtEngineOpen(t *testing.T) {
	cfg := core.DefaultConfig()
	cfg.DataDir = "/invalid-retention"
	cfg.Sync.TombstoneRetentionSecs = 1
	if _, err := storage.OpenDiskEngineWithOptions(cfg, storage.DiskEngineOptions{VFS: storage.NewMemVFS()}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("retention validation %v", err)
	}
}

type failedCommitStore struct {
	*MemStore
	fail bool
}

func (s *failedCommitStore) CommitWAL(payload []byte, level core.DurabilityLevel) (core.LSN, error) {
	if s.fail {
		return 0, core.Newf(core.KindIO, "injected WAL fsync failure")
	}
	return s.MemStore.CommitWAL(payload, level)
}

func TestCommitWALFailurePreservesSnapshot(t *testing.T) {
	store := &failedCommitStore{MemStore: NewMemStore()}
	manager := NewTxnManager(store)
	initial, err := manager.Begin()
	if err != nil {
		t.Fatal(err)
	}
	id, err := initial.Put("docs", nil, []byte("before"))
	if err != nil {
		t.Fatal(err)
	}
	if err = initial.Commit(); err != nil {
		t.Fatal(err)
	}
	store.fail = true
	update, err := manager.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = update.Put("docs", &id, []byte("after")); err != nil {
		t.Fatal(err)
	}
	if err = update.Commit(WriteConcern{Journal: true}); !core.IsKind(err, core.KindIO) {
		t.Fatalf("WAL error %v", err)
	}
	reader, err := manager.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Abort()
	row, ok, err := reader.Get("docs", id)
	if err != nil || !ok || string(row.Bytes) != "before" || manager.LatestCommit() != 1 {
		t.Fatalf("new snapshot saw %+v %t %v", row, ok, err)
	}
}
