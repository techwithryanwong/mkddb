package txn

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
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

// ---- M7-04 isolation checker acceptance tests ----

func txnEncodeList(vals []int64) []byte {
	arr := make([]core.Value, len(vals))
	for i, v := range vals {
		arr[i] = core.Value{Kind: core.KindInt64, Int64: v}
	}
	raw, _ := codec.EncodeBSON(core.Document{{Key: "vals", Value: core.Value{Kind: core.KindArray, Array: arr}}})
	return raw
}

func txnDecodeList(t *testing.T, raw []byte) []int64 {
	t.Helper()
	doc, err := codec.DecodeBSON(raw)
	if err != nil {
		t.Fatalf("decode list doc: %v", err)
	}
	v, ok := codec.Get(doc, "vals")
	if !ok || v.Kind != core.KindArray {
		return nil
	}
	out := make([]int64, 0, len(v.Array))
	for _, ev := range v.Array {
		switch ev.Kind {
		case core.KindInt64:
			out = append(out, ev.Int64)
		case core.KindInt32:
			out = append(out, int64(ev.Int32))
		case core.KindDouble:
			out = append(out, int64(ev.Double))
		}
	}
	return out
}

func txnListToDoc(vals []int64) core.Document {
	arr := make([]core.Value, len(vals))
	for i, v := range vals {
		arr[i] = core.Value{Kind: core.KindInt64, Int64: v}
	}
	return core.Document{{Key: "vals", Value: core.Value{Kind: core.KindArray, Array: arr}}}
}

func txnSeedLists(t *testing.T, store Store, coll string, n int) *TxnManager {
	t.Helper()
	mgr := NewTxnManagerFromConfig(TxnManagerConfig{Store: store})
	for i := 1; i <= n; i++ {
		id := core.DocID(i)
		if err := mgr.Autocommit(context.Background(), func(tx *Transaction) error {
			_, err := tx.Put(coll, &id, txnEncodeList(nil))
			return err
		}); err != nil {
			t.Fatalf("seed key %d: %v", i, err)
		}
	}
	return mgr
}

func txnReadList(t *testing.T, tx *Transaction, coll string, id core.DocID) []int64 {
	t.Helper()
	rec, ok, err := tx.Get(coll, id)
	if err != nil {
		t.Fatalf("get %d: %v", id, err)
	}
	if !ok || rec.Deleted {
		return nil
	}
	return txnDecodeList(t, rec.Bytes)
}

func TestIsolationWriteSkewSnapshotAllowedSerializablePrevented(t *testing.T) {
	coll := "list"
	t.Run("snapshot isolation allows write skew", func(t *testing.T) {
		store := NewMemStore()
		mgr := txnSeedLists(t, store, coll, 2)
		tx1, err := mgr.Begin(IsolationSnapshot, ReadLocal)
		if err != nil {
			t.Fatal(err)
		}
		tx2, err := mgr.Begin(IsolationSnapshot, ReadLocal)
		if err != nil {
			t.Fatal(err)
		}
		// Both read both keys before either writes.
		r1A := txnReadList(t, tx1, coll, 1)
		r1B := txnReadList(t, tx1, coll, 2)
		r2A := txnReadList(t, tx2, coll, 1)
		r2B := txnReadList(t, tx2, coll, 2)
		id1, id2 := core.DocID(1), core.DocID(2)
		if _, err := tx1.Put(coll, &id1, txnEncodeList(append(r1A, 1))); err != nil {
			t.Fatal(err)
		}
		_ = r1B
		if _, err := tx2.Put(coll, &id2, txnEncodeList(append(r2B, 2))); err != nil {
			t.Fatal(err)
		}
		_ = r2A
		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 commit under SI: %v", err)
		}
		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 commit under SI (write skew should be allowed): %v", err)
		}
		history := ElleHistory{Txns: []ElleTxn{
			{ID: 1, Start: 1, End: 3, Reads: []ElleRead{{Key: "a", Values: nil}, {Key: "b", Values: nil}}, Appends: []ElleAppend{{Key: "a", Value: 1}}},
			{ID: 2, Start: 2, End: 4, Reads: []ElleRead{{Key: "a", Values: nil}, {Key: "b", Values: nil}}, Appends: []ElleAppend{{Key: "b", Value: 2}}},
		}}
		if rep := CheckElleListAppend(history, false); !rep.Valid {
			t.Fatalf("SI checker rejected valid SI write-skew history: %v", rep.Anomalies)
		}
		if rep := CheckElleListAppend(history, true); rep.Valid {
			t.Fatalf("serializable checker failed to detect write-skew cycle")
		}
	})
	t.Run("serializable isolation prevents write skew", func(t *testing.T) {
		store := NewMemStore()
		mgr := txnSeedLists(t, store, coll, 2)
		tx1, err := mgr.Begin(IsolationSerializable, ReadLocal)
		if err != nil {
			t.Fatal(err)
		}
		tx2, err := mgr.Begin(IsolationSerializable, ReadLocal)
		if err != nil {
			t.Fatal(err)
		}
		_ = txnReadList(t, tx1, coll, 1)
		_ = txnReadList(t, tx1, coll, 2)
		_ = txnReadList(t, tx2, coll, 1)
		_ = txnReadList(t, tx2, coll, 2)
		id1, id2 := core.DocID(1), core.DocID(2)
		if _, err := tx1.Put(coll, &id1, txnEncodeList([]int64{1})); err != nil {
			t.Fatal(err)
		}
		if _, err := tx2.Put(coll, &id2, txnEncodeList([]int64{2})); err != nil {
			t.Fatal(err)
		}
		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 serializable commit: %v", err)
		}
		err = tx2.Commit()
		if !core.IsKind(err, core.KindConflict) {
			t.Fatalf("tx2 write skew should abort under SSI, got %v", err)
		}
		// The aborted transaction's write to key 2 must not be visible.
		rec, ok, err := store.GetDoc(coll, 2, uint64(mgr.LatestCommit()))
		if err != nil || !ok {
			t.Fatalf("read key2: ok=%v err=%v", ok, err)
		}
		if got := txnDecodeList(t, rec.Bytes); len(got) != 0 {
			t.Fatalf("aborted tx2 write leaked: %v", got)
		}
		rec1, ok, err := store.GetDoc(coll, 1, uint64(mgr.LatestCommit()))
		if err != nil || !ok || len(txnDecodeList(t, rec1.Bytes)) != 1 {
			t.Fatalf("tx1 write missing: ok=%v err=%v", ok, err)
		}
	})
}

func TestIsolationLostUpdatePreventedBothLevels(t *testing.T) {
	coll := "list"
	for _, level := range []IsolationLevel{IsolationSnapshot, IsolationSerializable} {
		level := level
		t.Run(fmt.Sprintf("level-%d", level), func(t *testing.T) {
			store := NewMemStore()
			mgr := txnSeedLists(t, store, coll, 1)
			tx1, err := mgr.Begin(level, ReadLocal)
			if err != nil {
				t.Fatal(err)
			}
			tx2, err := mgr.Begin(level, ReadLocal)
			if err != nil {
				t.Fatal(err)
			}
			_ = txnReadList(t, tx1, coll, 1)
			_ = txnReadList(t, tx2, coll, 1)
			id := core.DocID(1)
			if _, err := tx1.Put(coll, &id, txnEncodeList([]int64{11})); err != nil {
				t.Fatal(err)
			}
			if _, err := tx2.Put(coll, &id, txnEncodeList([]int64{22})); err != nil {
				t.Fatal(err)
			}
			if err := tx1.Commit(); err != nil {
				t.Fatalf("first commit: %v", err)
			}
			err = tx2.Commit()
			if !core.IsKind(err, core.KindConflict) {
				t.Fatalf("lost update should conflict, got %v", err)
			}
			rec, ok, err := store.GetDoc(coll, 1, uint64(mgr.LatestCommit()))
			if err != nil || !ok {
				t.Fatalf("final read: ok=%v err=%v", ok, err)
			}
			if got := txnDecodeList(t, rec.Bytes); len(got) != 1 || got[0] != 11 {
				t.Fatalf("final doc = %v, want [11]", got)
			}
		})
	}
}

func TestIsolationCausalReadAfterCommit(t *testing.T) {
	store := NewMemStore()
	mgr := txnSeedLists(t, store, "list", 1)
	tx1, _ := mgr.Begin(IsolationSnapshot, ReadLocal)
	id := core.DocID(1)
	if _, err := tx1.Put("list", &id, txnEncodeList([]int64{7})); err != nil {
		t.Fatal(err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatal(err)
	}
	tx2, _ := mgr.Begin(IsolationSnapshot, ReadLocal)
	got := txnReadList(t, tx2, "list", 1)
	if len(got) != 1 || got[0] != 7 {
		t.Fatalf("causal read after commit got %v", got)
	}
	_ = tx2.Abort()
	// An older snapshot opened before commit must not see the write.
	// (Seed commit version is 1; tx1 committed version 2.)
	old, ok, err := store.GetDoc("list", 1, 1)
	if err != nil || !ok {
		t.Fatalf("snapshot read: ok=%v err=%v", ok, err)
	}
	if got := txnDecodeList(t, old.Bytes); len(got) != 0 {
		t.Fatalf("old snapshot saw future write: %v", got)
	}
}

func TestIsolationConcurrentWorkloadDiskEngineHistory(t *testing.T) {
	run := func(t *testing.T, level IsolationLevel, serializableCheck bool, workers, attempts int) {
		coll := "list"
		cfg := core.DefaultConfig()
		cfg.DataDir = t.TempDir()
		cfg.ReservedDiskBytes = 0
		cfg.BackgroundMaintenance = false
		cfg.Durability = core.DurabilityFast
		engine, err := storage.OpenDiskEngineWithOptions(cfg, storage.DiskEngineOptions{})
		if err != nil {
			t.Fatalf("open engine: %v", err)
		}
		defer engine.Close()
		if err := engine.CreateCollection(storage.DefaultCollectionOptions(coll)); err != nil {
			t.Fatalf("create collection: %v", err)
		}
		dstore := &diskTxnStore{DiskEngine: engine}
		mgr := txnSeedLists(t, dstore, coll, 4)
		var (
			orderMu sync.Mutex
			ts      int64
			appendV atomic.Int64
			histMu  sync.Mutex
			history []ElleTxn
			txnSeq  atomic.Uint64
			commits atomic.Int64
			aborts  atomic.Int64
		)
		errs := make(chan error, workers*attempts)
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(seed int64) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(seed))
				for a := 0; a < attempts; a++ {
					orderMu.Lock()
					ts++
					start := ts
					tx, berr := mgr.Begin(context.Background(), level, ReadLocal)
					orderMu.Unlock()
					if berr != nil {
						errs <- berr
						return
					}
					rec := ElleTxn{ID: txnSeq.Add(1) + 100, Start: start}
					perm := rng.Perm(4)[:2]
					readKeys := []core.DocID{core.DocID(perm[0] + 1), core.DocID(perm[1] + 1)}
					writeIdx := rng.Intn(2)
					valsByKey := map[core.DocID][]int64{}
					for _, id := range readKeys {
						var vals []int64
						recv, ok, gerr := tx.Get(coll, id)
						if gerr != nil {
							errs <- gerr
							return
						}
						if ok && !recv.Deleted {
							vals = txnDecodeList(t, recv.Bytes)
						}
						valsByKey[id] = vals
						rec.Reads = append(rec.Reads, ElleRead{Key: fmt.Sprintf("k%d", id), Values: vals})
					}
					// Append to one key and opportunistically to the other to
					// exercise both conflicts and read-modify-write.
					for _, wi := range []int{writeIdx} {
						id := readKeys[wi]
						val := appendV.Add(1)
						newVals := append(append([]int64(nil), valsByKey[id]...), val)
						if _, perr := tx.Put(coll, &id, txnEncodeList(newVals)); perr != nil {
							errs <- perr
							return
						}
						rec.Appends = append(rec.Appends, ElleAppend{Key: fmt.Sprintf("k%d", id), Value: val})
					}
					orderMu.Lock()
					cerr := tx.Commit()
					ts++
					rec.End = ts
					orderMu.Unlock()
					if cerr != nil {
						if !core.IsKind(cerr, core.KindConflict) {
							errs <- cerr
							return
						}
						rec.Aborted = true
						aborts.Add(1)
					} else {
						commits.Add(1)
					}
					histMu.Lock()
					history = append(history, rec)
					histMu.Unlock()
				}
			}(int64(w + 1))
		}
		wg.Wait()
		close(errs)
		for e := range errs {
			t.Fatalf("worker error: %v", e)
		}
		if commits.Load() == 0 {
			t.Fatalf("workload made no progress (aborts=%d)", aborts.Load())
		}
		rep := CheckElleListAppend(ElleHistory{Txns: history}, serializableCheck)
		if !rep.Valid {
			t.Fatalf("isolation checker found anomalies for level %d: %v", level, rep.Anomalies)
		}
		// Verify committed appends all survived in the final state and aborted
		// values never became visible.
		latest := uint64(mgr.LatestCommit())
		abortedValues := map[int64]bool{}
		committedValues := map[int64]bool{}
		for _, tx := range history {
			for _, ap := range tx.Appends {
				if tx.Aborted {
					abortedValues[ap.Value] = true
				} else {
					committedValues[ap.Value] = true
				}
			}
		}
		visible := map[int64]bool{}
		for id := core.DocID(1); id <= 4; id++ {
			recv, ok, gerr := engine.GetDoc(coll, id, storage.SnapshotTS(latest))
			if gerr != nil || !ok {
				t.Fatalf("final read key %d: ok=%v err=%v", id, ok, gerr)
			}
			for _, v := range txnDecodeList(t, recv.Bytes) {
				visible[v] = true
				if abortedValues[v] {
					t.Fatalf("aborted append value %d became visible", v)
				}
			}
		}
		for v := range committedValues {
			if !visible[v] {
				t.Fatalf("committed append value %d missing from final state", v)
			}
		}
	}
	t.Run("snapshot-isolation", func(t *testing.T) {
		run(t, IsolationSnapshot, false, 6, 8)
	})
	t.Run("serializable", func(t *testing.T) {
		run(t, IsolationSerializable, true, 4, 8)
	})
}

func TestIsolationAbortStormLivenessUnderRace(t *testing.T) {
	store := NewMemStore()
	mgr := txnSeedLists(t, store, "list", 4)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	var appendV atomic.Int64
	errs := make(chan error, 64)
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for i := 0; i < 6; i++ {
				var lastErr error
				for attempt := 0; attempt < 200; attempt++ {
					if ctx.Err() != nil {
						errs <- ctx.Err()
						return
					}
					level := IsolationSnapshot
					if (i+attempt)%2 == 1 {
						level = IsolationSerializable
					}
					tx, err := mgr.Begin(ctx, level, ReadLocal)
					if err != nil {
						lastErr = err
						continue
					}
					id := core.DocID(rng.Intn(4) + 1)
					id2 := core.DocID(rng.Intn(4) + 1)
					rec, ok, err := tx.Get("list", id)
					if err != nil {
						tx.Abort()
						lastErr = err
						continue
					}
					var vals []int64
					if ok && !rec.Deleted {
						vals = txnDecodeList(t, rec.Bytes)
					}
					if _, _, err := tx.Get("list", id2); err != nil {
						tx.Abort()
						lastErr = err
						continue
					}
					vals = append(vals, appendV.Add(1))
					if _, err := tx.Put("list", &id, txnEncodeList(vals)); err != nil {
						tx.Abort()
						lastErr = err
						continue
					}
					if err := tx.Commit(); err != nil {
						lastErr = err
						if core.IsKind(err, core.KindConflict) {
							continue
						}
						errs <- err
						return
					}
					lastErr = nil
					break
				}
				if lastErr != nil {
					errs <- lastErr
					return
				}
			}
		}(int64(w + 1))
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("abort storm error: %v", err)
	}
	if got := appendV.Load(); got == 0 {
		t.Fatal("abort storm committed no transactions")
	}
}

type diskTxnStore struct {
	*storage.DiskEngine
	lsn atomic.Uint64
}

func (d *diskTxnStore) GetDoc(coll string, id core.DocID, snapshot uint64) (storage.DocRecord, bool, error) {
	return d.DiskEngine.GetDoc(coll, id, storage.SnapshotTS(snapshot))
}

func (d *diskTxnStore) ScanDocs(coll string, snapshot uint64, fn func(storage.DocRecord) error) error {
	return d.DiskEngine.ScanDocs(coll, storage.SnapshotTS(snapshot), fn)
}

func (d *diskTxnStore) CommitWAL(payload []byte, level core.DurabilityLevel) (core.LSN, error) {
	return core.LSN(d.lsn.Add(1)), nil
}

// failApplyDiskStore wraps diskTxnStore and injects a crash mid-apply for the
// node-level WAL multi-collection commit path.
type failApplyDiskStore struct {
	*diskTxnStore
	failAt int
	calls  int
}

func (s *failApplyDiskStore) PutDoc(coll string, id *core.DocID, data []byte, version uint64) (core.DocID, error) {
	s.calls++
	if s.calls == s.failAt {
		return 0, core.Newf(core.KindIO, "injected crash during apply")
	}
	return s.DiskEngine.PutDoc(coll, id, data, version)
}

func (s *failApplyDiskStore) DeleteDoc(coll string, id core.DocID, version uint64) (bool, error) {
	s.calls++
	if s.calls == s.failAt {
		return false, core.Newf(core.KindIO, "injected crash during apply")
	}
	return s.DiskEngine.DeleteDoc(coll, id, version)
}

func TestTxnManagerMultiCollectionAtomicCrashMatrix(t *testing.T) {
	for _, boundary := range []string{"wal-write-fail", "apply-partial"} {
		t.Run(boundary, func(t *testing.T) {
			vfs := storage.NewMemVFS()
			const dataDir = "/data"
			cfg := core.DefaultConfig()
			cfg.DataDir = dataDir
			cfg.ReservedDiskBytes = 0
			cfg.BackgroundMaintenance = false
			engine, err := storage.OpenDiskEngineWithOptions(cfg, storage.DiskEngineOptions{VFS: vfs})
			if err != nil {
				t.Fatal(err)
			}
			for _, coll := range []string{"accounts", "ledger"} {
				if err := engine.CreateCollection(storage.DefaultCollectionOptions(coll)); err != nil {
					t.Fatal(err)
				}
			}
			baseStore := &diskTxnStore{DiskEngine: engine}
			var store Store = baseStore
			var applyStore *failApplyDiskStore
			if boundary == "apply-partial" {
				applyStore = &failApplyDiskStore{diskTxnStore: baseStore, failAt: 2}
				store = applyStore
			}
			failWAL := boundary == "wal-write-fail"
			committer, err := OpenNodeWALCommitter(dataDir, NodeWALOptions{
				VFS:          vfs,
				Engine:       engine,
				SegmentBytes: 256,
				FaultHook: func(stage NodeWALStage) error {
					if failWAL && stage == NodeWALBeforeCommit {
						return core.Newf(core.KindIO, "injected WAL crash before commit record")
					}
					return nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			mgr := NewTxnManagerFromConfig(TxnManagerConfig{Store: store})
			tx, err := mgr.Begin()
			if err != nil {
				t.Fatal(err)
			}
			idA, idL := core.DocID(1), core.DocID(1)
			if _, err := tx.Put("accounts", &idA, []byte("debit")); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Put("ledger", &idL, []byte("credit")); err != nil {
				t.Fatal(err)
			}
			commitErr := mgr.CommitNodeWAL(tx, committer, WriteConcern{Journal: true})
			if commitErr == nil {
				t.Fatalf("boundary %s: expected injected failure", boundary)
			}
			if err := committer.Close(); err != nil {
				t.Fatal(err)
			}
			// Before recovery the two collections may be absent (wal-write-fail)
			// or partially applied (apply-partial), never visibly committed.
			if boundary == "wal-write-fail" {
				for _, coll := range []string{"accounts", "ledger"} {
					if rec, ok, err := engine.GetDoc(coll, 1, 1); err != nil || ok {
						t.Fatalf("%s should be absent: %+v ok=%v err=%v", coll, rec, ok, err)
					}
				}
			}
			recovered := openWALTestEngine(t, vfs, dataDir)
			defer recovered.Close()
			if _, err := RecoverNodeWAL(dataDir, recovered, vfs); err != nil {
				t.Fatal(err)
			}
			if boundary == "wal-write-fail" {
				for _, coll := range []string{"accounts", "ledger"} {
					if rec, ok, err := recovered.GetDoc(coll, 1, 1); err != nil || ok {
						t.Fatalf("aborted txn leaked into %s: %+v ok=%v err=%v", coll, rec, ok, err)
					}
				}
			} else {
				for _, coll := range []string{"accounts", "ledger"} {
					rec, ok, err := recovered.GetDoc(coll, 1, 1)
					want := "debit"
					if coll == "ledger" {
						want = "credit"
					}
					if err != nil || !ok || rec.Deleted || string(rec.Bytes) != want {
						t.Fatalf("%s after recovery: %+v ok=%v err=%v", coll, rec, ok, err)
					}
				}
			}
		})
	}
}

func TestDiskEngineHistoryGCWithActiveAndExpiredSnapshots(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(1000)
	snapshots := NewSnapshotRegistryWithClock(clock)
	snapshots.AdvanceCommit(8)
	handle, release := snapshots.Register(4, time.Second)
	defer release()
	vfs := storage.NewMemVFS()
	cfg := core.DefaultConfig()
	cfg.DataDir = "/data"
	cfg.ReservedDiskBytes = 0
	cfg.BackgroundMaintenance = false
	engine, err := storage.OpenDiskEngineWithOptions(cfg, storage.DiskEngineOptions{
		VFS:      vfs,
		SafeGCTs: func() uint64 { return uint64(snapshots.SafeGCTs()) },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	if err := engine.CreateCollection(storage.DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}
	id, err := engine.PutDoc("docs", nil, []byte("v1"), 1)
	if err != nil {
		t.Fatal(err)
	}
	for v := uint64(2); v <= 8; v++ {
		if _, err := engine.PutDoc("docs", &id, []byte(fmt.Sprintf("v%d", v)), v); err != nil {
			t.Fatal(err)
		}
	}
	// Active snapshot pins history at version 2: aggressive GC is clamped.
	freed, err := engine.CompactHistory(100)
	if err != nil {
		t.Fatal(err)
	}
	if freed == 0 {
		t.Fatal("expected some history reclaimed below floor")
	}
	if rec, ok, err := engine.GetDoc("docs", id, 4); err != nil || !ok || string(rec.Bytes) != "v4" {
		t.Fatalf("active snapshot 4 lost: %+v ok=%v err=%v", rec, ok, err)
	}
	// Expire the snapshot lease; Check fails with KindTimeout and GC advances.
	clock.Add(time.Second)
	if err := snapshots.Check(handle); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("expired snapshot check err = %v", err)
	}
	safe := uint64(snapshots.SafeGCTs())
	if safe != 8 {
		t.Fatalf("SafeGCTs after expiry = %d, want 8", safe)
	}
	if _, err := engine.CompactHistory(100); err != nil {
		t.Fatal(err)
	}
	// Old version below the new floor is gone; latest snapshot still works.
	if rec, ok, err := engine.GetDoc("docs", id, 4); err != nil || (ok && string(rec.Bytes) == "v4") {
		t.Fatalf("expired snapshot version survived GC: %+v ok=%v err=%v", rec, ok, err)
	}
	if rec, ok, err := engine.GetDoc("docs", id, 8); err != nil || !ok || string(rec.Bytes) != "v8" {
		t.Fatalf("latest snapshot after GC: %+v ok=%v err=%v", rec, ok, err)
	}
}
