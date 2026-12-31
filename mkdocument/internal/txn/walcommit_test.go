package txn

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

func openWALTestEngine(t *testing.T, vfs storage.VFS, dataDir string) *storage.DiskEngine {
	t.Helper()
	cfg := core.DefaultConfig()
	cfg.DataDir = dataDir
	cfg.ReservedDiskBytes = 0
	cfg.BackgroundMaintenance = false
	engine, err := storage.OpenDiskEngineWithOptions(cfg, storage.DiskEngineOptions{VFS: vfs})
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	return engine
}

func setupWALTest(t *testing.T, vfs storage.VFS, dataDir string) (*storage.DiskEngine, *NodeWALCommitter) {
	t.Helper()
	engine := openWALTestEngine(t, vfs, dataDir)
	for _, name := range []string{"a", "b"} {
		if err := engine.CreateCollection(storage.DefaultCollectionOptions(name)); err != nil {
			t.Fatal(err)
		}
	}
	c, err := OpenNodeWALCommitter(dataDir, NodeWALOptions{
		VFS:          vfs,
		Engine:       engine,
		SegmentBytes: 256,
		BatchSize:    16,
		MaxDelay:     5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return engine, c
}

func TestNodeWALAtomicMultiCollectionCommitAndRecovery(t *testing.T) {
	vfs := storage.NewMemVFS()
	const dataDir = "/data"
	engine, c := setupWALTest(t, vfs, dataDir)
	ops := []WALCommitOp{
		{Collection: "a", Type: wal.RecInsert, DocID: 1, Version: 1, Data: []byte("A1")},
		{Collection: "b", Type: wal.RecInsert, DocID: 1, Version: 1, Data: []byte("B1")},
	}
	lsn, err := c.CommitAndApply(engine, 7, ops, core.DurabilityStrict)
	if err != nil || lsn == 0 {
		t.Fatalf("CommitAndApply = %d, %v", lsn, err)
	}
	// WAL records carry collection ids for both collections and a commit record.
	it := c.WAL().Iterator(0)
	seenColl := map[core.CollectionID]bool{}
	seenCommit := false
	for {
		rec, err := it.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		seenColl[rec.CollectionID] = true
		if rec.Type == wal.RecTxCommit && rec.TxnID == 7 && rec.HasTxn {
			seenCommit = true
		}
	}
	_ = it.Close()
	idA, _ := engine.CollectionID("a")
	idB, _ := engine.CollectionID("b")
	if !seenColl[idA] || !seenColl[idB] {
		t.Fatalf("WAL records missing collection ids a=%d b=%d: %v", idA, idB, seenColl)
	}
	if !seenCommit {
		t.Fatal("WAL missing RecTxCommit for txn 7")
	}
	for _, coll := range []string{"a", "b"} {
		rec, ok, err := engine.GetDoc(coll, 1, 1)
		if err != nil || !ok || rec.Deleted {
			t.Fatalf("%s doc not applied: %+v ok=%v err=%v", coll, rec, ok, err)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	// Crash after WAL fsync/apply but before any manifest checkpoint: reopen and
	// recover; replay must be idempotent and advance collection checkpoints.
	recovered := openWALTestEngine(t, vfs, dataDir)
	defer recovered.Close()
	report, err := RecoverNodeWAL(dataDir, recovered, vfs)
	if err != nil {
		t.Fatal(err)
	}
	if report.Checkpoint == 0 {
		t.Fatalf("recovery did not advance checkpoint: %+v", report)
	}
	for _, coll := range []string{"a", "b"} {
		if _, ok, err := recovered.GetDoc(coll, 1, 1); err != nil || !ok {
			t.Fatalf("recovered %s doc: ok=%v err=%v", coll, ok, err)
		}
	}
	second, err := RecoverNodeWAL(dataDir, recovered, vfs)
	if err != nil {
		t.Fatal(err)
	}
	if second.AppliedRecords != 0 || second.ReplayedTxns != 0 {
		t.Fatalf("second recovery was not idempotent: %+v", second)
	}

	// Commit a new batch to the WAL without applying (crash before apply):
	// reopen/recover must apply both collections atomically.
	c2, err := OpenNodeWALCommitter(dataDir, NodeWALOptions{VFS: vfs, Engine: recovered})
	if err != nil {
		t.Fatal(err)
	}
	ops2 := []WALCommitOp{
		{Collection: "a", Type: wal.RecUpdate, DocID: 1, Version: 2, Data: []byte("A2")},
		{Collection: "b", Type: wal.RecUpdate, DocID: 1, Version: 2, Data: []byte("B2")},
	}
	if _, err := c2.CommitBatch(99, ops2, core.DurabilityStrict); err != nil {
		t.Fatal(err)
	}
	if err := c2.Close(); err != nil {
		t.Fatal(err)
	}
	recovered2 := openWALTestEngine(t, vfs, dataDir)
	report2, err := RecoverNodeWAL(dataDir, recovered2, vfs)
	if err != nil {
		t.Fatal(err)
	}
	if report2.AppliedRecords != 2 {
		t.Fatalf("crash-before-apply replay applied %d records, want 2 (%+v)", report2.AppliedRecords, report2)
	}
	for _, coll := range []string{"a", "b"} {
		rec, ok, err := recovered2.GetDoc(coll, 1, 2)
		if err != nil || !ok || string(rec.Bytes) != strings.ToUpper(coll)+"2" {
			t.Fatalf("recovered2 %s doc: %+v ok=%v err=%v", coll, rec, ok, err)
		}
	}
	_ = recovered2.Close()
}

func TestNodeWALMultiCollectionCrashMatrix(t *testing.T) {
	newOps := func(version uint64, suffix string) []WALCommitOp {
		return []WALCommitOp{
			{Collection: "a", Type: wal.RecInsert, DocID: 1, Version: version, Data: []byte("A" + suffix)},
			{Collection: "b", Type: wal.RecInsert, DocID: 1, Version: version, Data: []byte("B" + suffix)},
		}
	}
	checkAbsent := func(t *testing.T, e *storage.DiskEngine) {
		t.Helper()
		for _, coll := range []string{"a", "b"} {
			if rec, ok, err := e.GetDoc(coll, 1, 1); err != nil || ok {
				t.Fatalf("%s should be absent: %+v ok=%v err=%v", coll, rec, ok, err)
			}
		}
	}
	checkPresent := func(t *testing.T, e *storage.DiskEngine, suffix string) {
		t.Helper()
		for _, coll := range []string{"a", "b"} {
			rec, ok, err := e.GetDoc(coll, 1, 1)
			want := strings.ToUpper(coll) + suffix
			if err != nil || !ok || rec.Deleted || string(rec.Bytes) != want {
				t.Fatalf("%s doc = %+v ok=%v err=%v, want %q", coll, rec, ok, err, want)
			}
		}
	}
	names := []string{"before WAL write", "after write before commit record", "before WAL fsync", "after WAL sync before apply", "partial apply across collections", "after apply before manifest"}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			vfs := storage.NewMemVFS()
			const dataDir = "/data"
			engine := openWALTestEngine(t, vfs, dataDir)
			for _, coll := range []string{"a", "b"} {
				if err := engine.CreateCollection(storage.DefaultCollectionOptions(coll)); err != nil {
					t.Fatal(err)
				}
			}
			faultStage := NodeWALStage("")
			applyStore := WALWriteStore(engine)
			switch name {
			case "before WAL write":
				faultStage = NodeWALBeforeWrite
			case "after write before commit record":
				faultStage = NodeWALAfterWriteBeforeCommit
			case "before WAL fsync":
				faultStage = NodeWALBeforeSync
			case "after WAL sync before apply":
				faultStage = NodeWALAfterSync
			case "partial apply across collections":
				applyStore = &failApplyStore{engine: engine, failAt: 2}
			case "after apply before manifest":
				// no fault: commit+apply succeeds, but no manifest flush/crash
			}
			c, err := OpenNodeWALCommitter(dataDir, NodeWALOptions{
				VFS:          vfs,
				Engine:       engine,
				SegmentBytes: 256,
				FaultHook: func(stage NodeWALStage) error {
					if faultStage != "" && stage == faultStage {
						return core.Newf(core.KindIO, "injected crash at %s", stage)
					}
					return nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			_, commitErr := c.CommitAndApply(applyStore, 11, newOps(1, "1"), core.DurabilityStrict)
			_ = c.Close()

			recovered := openWALTestEngine(t, vfs, dataDir)
			switch name {
			case "before WAL write", "after write before commit record":
				if commitErr == nil {
					t.Fatal("expected commit error")
				}
				checkAbsent(t, engine)
				report, err := RecoverNodeWAL(dataDir, recovered, vfs)
				if err != nil {
					t.Fatal(err)
				}
				if report.AppliedRecords != 0 {
					t.Fatalf("uncommitted/never-written txn replayed: %+v", report)
				}
				checkAbsent(t, recovered)
			case "before WAL fsync", "after WAL sync before apply":
				if commitErr == nil {
					t.Fatal("expected fault error at WAL sync boundary")
				}
				// The write records and commit records may be present in the
				// WAL file but were not applied before the crash. Recovery must
				// apply both collections atomically (or discard both if the
				// commit was not durable).
				checkAbsent(t, engine)
				report, err := RecoverNodeWAL(dataDir, recovered, vfs)
				if err != nil {
					t.Fatal(err)
				}
				if report.AppliedRecords != 2 {
					t.Fatalf("replayed %d records, want 2: %+v", report.AppliedRecords, report)
				}
				checkPresent(t, recovered, "1")
			case "partial apply across collections":
				if commitErr == nil {
					t.Fatal("expected apply failure")
				}
				// Physical state before recovery may be partial; after recovery
				// both collections must be present (all-or-nothing).
				recA, okA, errA := engine.GetDoc("a", 1, 1)
				recB, okB, errB := engine.GetDoc("b", 1, 1)
				if errA != nil || errB != nil || !okA || string(recA.Bytes) != "A1" || okB {
					t.Fatalf("expected partial apply before recovery: a=%+v/%v b=%+v/%v errs=%v/%v", recA, okA, recB, okB, errA, errB)
				}
				report, err := RecoverNodeWAL(dataDir, recovered, vfs)
				if err != nil {
					t.Fatal(err)
				}
				if report.AppliedRecords != 1 {
					t.Fatalf("partial apply recovery applied %d, want 1 (other idempotent): %+v", report.AppliedRecords, report)
				}
				checkPresent(t, recovered, "1")
			case "after apply before manifest":
				if commitErr != nil {
					t.Fatal(commitErr)
				}
				if got := recovered.LastCheckpoint(); got != 0 {
					t.Fatalf("manifest checkpoint advanced before recovery: %d", got)
				}
				checkPresent(t, recovered, "1")
				report, err := RecoverNodeWAL(dataDir, recovered, vfs)
				if err != nil {
					t.Fatal(err)
				}
				if report.Checkpoint == 0 {
					t.Fatalf("recovery did not persist checkpoint: %+v", report)
				}
				checkPresent(t, recovered, "1")
			}
			// Recovery is idempotent on every boundary.
			checkpointBefore := recovered.LastCheckpoint()
			report2, err := RecoverNodeWAL(dataDir, recovered, vfs)
			if err != nil {
				t.Fatal(err)
			}
			if report2.AppliedRecords != 0 || report2.ReplayedTxns != 0 {
				t.Fatalf("second recovery replayed work: %+v", report2)
			}
			if recovered.LastCheckpoint() < checkpointBefore {
				t.Fatalf("checkpoint regressed: %d -> %d", checkpointBefore, recovered.LastCheckpoint())
			}
			_ = recovered.Close()
		})
	}
}

type failApplyStore struct {
	engine *storage.DiskEngine
	calls  int
	failAt int
}

func (s *failApplyStore) PutDoc(coll string, id *core.DocID, data []byte, version uint64) (core.DocID, error) {
	s.calls++
	if s.calls == s.failAt {
		return 0, core.Newf(core.KindIO, "injected apply crash")
	}
	return s.engine.PutDoc(coll, id, data, version)
}

func (s *failApplyStore) DeleteDoc(coll string, id core.DocID, version uint64) (bool, error) {
	s.calls++
	if s.calls == s.failAt {
		return false, core.Newf(core.KindIO, "injected apply crash")
	}
	return s.engine.DeleteDoc(coll, id, version)
}

func TestNodeWALGroupCommitBatchesAcrossCollections(t *testing.T) {
	vfs := storage.NewMemVFS()
	const dataDir = "/data"
	engine, c := setupWALTest(t, vfs, dataDir)
	const n = 24
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ops := []WALCommitOp{
				{Collection: "a", Type: wal.RecInsert, DocID: core.DocID(i + 1), Version: uint64(i + 1), Data: []byte("A")},
				{Collection: "b", Type: wal.RecInsert, DocID: core.DocID(i + 1), Version: uint64(i + 1), Data: []byte("B")},
			}
			if _, err := c.CommitAndApply(engine, core.TxnID(100+i), ops, core.DurabilityBalanced); err != nil {
				errs <- err
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent commit: %v", err)
	}
	for _, coll := range []string{"a", "b"} {
		for i := 1; i <= n; i++ {
			rec, ok, err := engine.GetDoc(coll, core.DocID(i), storage.SnapshotTS(i))
			if err != nil || !ok || rec.Deleted {
				t.Fatalf("%s/%d missing after group commit: %+v ok=%v err=%v", coll, i, rec, ok, err)
			}
		}
	}
	m := c.Metrics()
	if m.Commits != n {
		t.Fatalf("commits = %d, want %d", m.Commits, n)
	}
	if m.Batches >= m.Commits {
		t.Fatalf("group commit did not batch across collections: batches=%d commits=%d", m.Batches, m.Commits)
	}
	if m.MaxBatchSize < 2 {
		t.Fatalf("max batch size = %d, want >= 2", m.MaxBatchSize)
	}
	// Strict commits must each perform their own fsync batch.
	before := c.Metrics()
	if _, err := c.CommitAndApply(engine, 900, []WALCommitOp{
		{Collection: "a", Type: wal.RecUpdate, DocID: 1, Version: 1000, Data: []byte("A-strict")},
	}, core.DurabilityStrict); err != nil {
		t.Fatal(err)
	}
	after := c.Metrics()
	if after.Fsyncs != before.Fsyncs+1 || after.SyncedBatches != before.SyncedBatches+1 {
		t.Fatalf("strict commit fsync accounting: before=%+v after=%+v", before, after)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestNodeWALSegmentRetentionRespectsLaggingCollection(t *testing.T) {
	dataDir := t.TempDir()
	engine := openWALTestEngine(t, nil, dataDir)
	defer engine.Close()
	for _, coll := range []string{"a", "b"} {
		if err := engine.CreateCollection(storage.DefaultCollectionOptions(coll)); err != nil {
			t.Fatal(err)
		}
	}
	c, err := OpenNodeWALCommitter(dataDir, NodeWALOptions{
		Engine:       engine,
		SegmentBytes: 190,
		BatchSize:    1,
		MaxDelay:     time.Microsecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// 12 multi-record transactions force several WAL segment rotations.
	for i := 1; i <= 12; i++ {
		coll := "a"
		if i%2 == 0 {
			coll = "b"
		}
		ops := []WALCommitOp{{Collection: coll, Type: wal.RecInsert, DocID: core.DocID(i), Version: uint64(i), Data: []byte("docs-" + strconv.Itoa(i))}}
		if _, err := c.CommitAndApply(engine, core.TxnID(i), ops, core.DurabilityStrict); err != nil {
			t.Fatal(err)
		}
	}
	last := c.WAL().LastLSN()
	if last < 24 {
		t.Fatalf("expected at least 24 LSNs, got %d", last)
	}
	walDir := filepath.Join(dataDir, storage.WALDirName)
	beforeSegs := listWALSegmentFiles(t, walDir)
	if len(beforeSegs) < 3 {
		t.Fatalf("expected multiple WAL segments, got %v", beforeSegs)
	}
	// Mixed lag: a covers last-2, b only covers last-8.
	lagA := last - 2
	lagB := last - 8
	if err := engine.FlushCollectionUpTo("a", lagA); err != nil {
		t.Fatal(err)
	}
	if err := engine.FlushCollectionUpTo("b", lagB); err != nil {
		t.Fatal(err)
	}
	safe, err := PruneNodeWAL(engine, c.WAL())
	if err != nil {
		t.Fatal(err)
	}
	if safe != lagB {
		t.Fatalf("safe checkpoint = %d, want min(a=%d,b=%d)=%d", safe, lagA, lagB, lagB)
	}
	afterSegs := listWALSegmentFiles(t, walDir)
	if len(afterSegs) >= len(beforeSegs) {
		t.Fatalf("expected lagging min checkpoint to delete some segments: before=%v after=%v", beforeSegs, afterSegs)
	}
	if len(afterSegs) == 0 {
		t.Fatal("active WAL segment was deleted")
	}
	// Every record above the minimum checkpoint must still be replayable.
	it := c.WAL().Iterator(0)
	var retained []core.LSN
	for {
		rec, err := it.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		retained = append(retained, rec.LSN)
	}
	_ = it.Close()
	above := 0
	for lsn := core.LSN(lagB + 1); lsn <= last; lsn++ {
		found := false
		for _, got := range retained {
			if got == lsn {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("record LSN %d above lagging checkpoint %d was dropped (retained=%v)", lsn, lagB, retained)
		}
		above++
	}
	if above != int(last-lagB) {
		t.Fatalf("unexpected retained count")
	}
	// Advance both collections and prune again; the active segment always stays.
	if err := engine.FlushCollectionUpTo("a", last); err != nil {
		t.Fatal(err)
	}
	if err := engine.FlushCollectionUpTo("b", last); err != nil {
		t.Fatal(err)
	}
	safe2, err := PruneNodeWAL(engine, c.WAL())
	if err != nil {
		t.Fatal(err)
	}
	if safe2 != last {
		t.Fatalf("second safe checkpoint = %d, want %d", safe2, last)
	}
	after2 := listWALSegmentFiles(t, walDir)
	if len(after2) == 0 {
		t.Fatal("active segment missing after second prune")
	}
	if len(after2) > len(afterSegs) {
		t.Fatalf("prune added segments: %v -> %v", afterSegs, after2)
	}
}

func listWALSegmentFiles(t *testing.T, dir string) []uint64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var ids []uint64
	for _, e := range entries {
		if e.IsDir() || !strings.HasPrefix(e.Name(), "wal.") {
			continue
		}
		id, err := strconv.ParseUint(strings.TrimPrefix(e.Name(), "wal."), 10, 64)
		if err == nil {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func TestGlobalCheckpointerFlushPruneAndFaultBoundary(t *testing.T) {
	dataDir := t.TempDir()
	engine := openWALTestEngine(t, nil, dataDir)
	defer engine.Close()
	for _, coll := range []string{"a", "b"} {
		if err := engine.CreateCollection(storage.DefaultCollectionOptions(coll)); err != nil {
			t.Fatal(err)
		}
	}
	c, err := OpenNodeWALCommitter(dataDir, NodeWALOptions{Engine: engine, SegmentBytes: 180, MaxDelay: time.Microsecond})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i := 1; i <= 8; i++ {
		ops := []WALCommitOp{
			{Collection: "a", Type: wal.RecInsert, DocID: core.DocID(i), Version: uint64(i), Data: []byte("aa-" + strconv.Itoa(i))},
			{Collection: "b", Type: wal.RecInsert, DocID: core.DocID(i), Version: uint64(i), Data: []byte("bb-" + strconv.Itoa(i))},
		}
		if _, err := c.CommitAndApply(engine, core.TxnID(i), ops, core.DurabilityStrict); err != nil {
			t.Fatal(err)
		}
	}
	g := &GlobalCheckpointer{Engine: engine, WAL: c.WAL()}
	safe, err := g.Checkpoint(0)
	if err != nil {
		t.Fatal(err)
	}
	if safe == 0 || safe != engine.LastCheckpoint() || safe != c.WAL().LastLSN() {
		t.Fatalf("global checkpoint = %d, engine=%d, wal=%d", safe, engine.LastCheckpoint(), c.WAL().LastLSN())
	}
	for _, coll := range []string{"a", "b"} {
		for i := 1; i <= 8; i++ {
			if rec, ok, err := engine.GetDoc(coll, core.DocID(i), storage.SnapshotTS(i)); err != nil || !ok || rec.Deleted {
				t.Fatalf("%s/%d after checkpoint: %+v ok=%v err=%v", coll, i, rec, ok, err)
			}
		}
	}
	// A fault before deletion must not delete segments.
	if _, err := c.CommitAndApply(engine, 50, []WALCommitOp{
		{Collection: "a", Type: wal.RecUpdate, DocID: 1, Version: 100, Data: []byte("new-a")},
	}, core.DurabilityStrict); err != nil {
		t.Fatal(err)
	}
	before := listWALSegmentFiles(t, filepath.Join(dataDir, storage.WALDirName))
	g.FaultHook = func(stage string) error {
		if stage == "before_delete" {
			return errors.New("injected before-delete fault")
		}
		return nil
	}
	if _, err := g.Checkpoint(0); err == nil {
		t.Fatal("expected before_delete fault")
	}
	afterFault := listWALSegmentFiles(t, filepath.Join(dataDir, storage.WALDirName))
	if len(afterFault) > len(before) {
		t.Fatalf("fault added WAL segments: before=%v after=%v", before, afterFault)
	}
	// Retry without the fault deletes covered segments safely.
	g.FaultHook = nil
	if _, err := g.Checkpoint(0); err != nil {
		t.Fatal(err)
	}
	if rec, ok, err := engine.GetDoc("a", 1, 100); err != nil || !ok || string(rec.Bytes) != "new-a" {
		t.Fatalf("post-checkpoint doc: %+v ok=%v err=%v", rec, ok, err)
	}
}

func TestRecoverNodeWALTornTailAndUncommittedTxn(t *testing.T) {
	dataDir := t.TempDir()
	engine := openWALTestEngine(t, nil, dataDir)
	for _, coll := range []string{"a", "b"} {
		if err := engine.CreateCollection(storage.DefaultCollectionOptions(coll)); err != nil {
			t.Fatal(err)
		}
	}
	c, err := OpenNodeWALCommitter(dataDir, NodeWALOptions{
		Engine:       engine,
		SegmentBytes: 300,
		FaultHook: func(stage NodeWALStage) error {
			if stage == NodeWALAfterWriteBeforeCommit {
				return core.Newf(core.KindIO, "crash before commit record")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, commitErr := c.CommitAndApply(engine, 21, []WALCommitOp{
		{Collection: "a", Type: wal.RecInsert, DocID: 1, Version: 1, Data: []byte("A")},
		{Collection: "b", Type: wal.RecInsert, DocID: 1, Version: 1, Data: []byte("B")},
	}, core.DurabilityStrict)
	if commitErr == nil {
		t.Fatal("expected uncommitted crash")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// Append an incomplete/torn trailing frame to the active segment; recovery
	// must discard it cleanly without applying anything.
	segs := listWALSegmentFiles(t, filepath.Join(dataDir, storage.WALDirName))
	if len(segs) == 0 {
		t.Fatal("no WAL segments")
	}
	active := filepath.Join(dataDir, storage.WALDirName, "wal."+fmtWALID(segs[len(segs)-1]))
	f, err := os.OpenFile(active, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0x10, 0x00, 0x00}); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	recovered := openWALTestEngine(t, nil, dataDir)
	defer recovered.Close()
	report, err := RecoverNodeWAL(dataDir, recovered, nil)
	if err != nil {
		t.Fatal(err)
	}
	if report.AppliedRecords != 0 || report.ReplayedTxns != 0 {
		t.Fatalf("uncommitted txn replayed: %+v", report)
	}
	for _, coll := range []string{"a", "b"} {
		if rec, ok, err := recovered.GetDoc(coll, 1, 1); err != nil || ok {
			t.Fatalf("%s resurrected: %+v ok=%v err=%v", coll, rec, ok, err)
		}
	}
	// New commits after recovery recover correctly.
	c2, err := OpenNodeWALCommitter(dataDir, NodeWALOptions{Engine: recovered})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c2.CommitAndApply(recovered, 22, []WALCommitOp{
		{Collection: "a", Type: wal.RecInsert, DocID: 1, Version: 1, Data: []byte("A2")},
		{Collection: "b", Type: wal.RecInsert, DocID: 1, Version: 1, Data: []byte("B2")},
	}, core.DurabilityStrict); err != nil {
		t.Fatal(err)
	}
	if err := c2.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openWALTestEngine(t, nil, dataDir)
	defer reopened.Close()
	if _, err := RecoverNodeWAL(dataDir, reopened, nil); err != nil {
		t.Fatal(err)
	}
	// Already applied before close; both docs present.
	for _, coll := range []string{"a", "b"} {
		if _, ok, err := reopened.GetDoc(coll, 1, 1); err != nil || !ok {
			t.Fatalf("%s missing after post-recovery commit: ok=%v err=%v", coll, ok, err)
		}
	}
	_ = engine.Close()
}

func fmtWALID(id uint64) string {
	s := strconv.FormatUint(id, 10)
	for len(s) < 6 {
		s = "0" + s
	}
	return s
}

func TestTxnManagerCommitNodeWALMultiCollection(t *testing.T) {
	vfs := storage.NewMemVFS()
	const dataDir = "/data"
	engine, c := setupWALTest(t, vfs, dataDir)
	store := &diskTxnStore{DiskEngine: engine}
	mgr := NewTxnManagerFromConfig(TxnManagerConfig{Store: store})
	tx, err := mgr.Begin()
	if err != nil {
		t.Fatal(err)
	}
	ida, idb := core.DocID(1), core.DocID(1)
	if _, err := tx.Put("a", &ida, []byte("A1")); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Put("b", &idb, []byte("B1")); err != nil {
		t.Fatal(err)
	}
	if err := mgr.CommitNodeWAL(tx, c); err != nil {
		t.Fatalf("CommitNodeWAL: %v", err)
	}
	if mgr.LatestCommit() != 1 {
		t.Fatalf("latest commit = %d, want 1", mgr.LatestCommit())
	}
	for _, coll := range []string{"a", "b"} {
		rec, ok, err := engine.GetDoc(coll, 1, 1)
		if err != nil || !ok || rec.Deleted {
			t.Fatalf("%s doc: %+v ok=%v err=%v", coll, rec, ok, err)
		}
	}
	// Aborted transaction across two collections leaves both untouched.
	tx2, err := mgr.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.Put("a", &ida, []byte("A-aborted")); err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.Put("b", &idb, []byte("B-aborted")); err != nil {
		t.Fatal(err)
	}
	if err := tx2.Abort(); err != nil {
		t.Fatal(err)
	}
	for _, coll := range []string{"a", "b"} {
		rec, ok, err := engine.GetDoc(coll, 1, 1)
		if err != nil || !ok || string(rec.Bytes) != strings.ToUpper(coll)+"1" {
			t.Fatalf("%s after abort: %+v ok=%v err=%v", coll, rec, ok, err)
		}
	}
	// Update both collections and then crash/recover from the node WAL.
	tx3, err := mgr.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx3.Put("a", &ida, []byte("A2")); err != nil {
		t.Fatal(err)
	}
	if _, err := tx3.Put("b", &idb, []byte("B2")); err != nil {
		t.Fatal(err)
	}
	if err := mgr.CommitNodeWAL(tx3, c, WriteConcern{Journal: true}); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openWALTestEngine(t, vfs, dataDir)
	defer reopened.Close()
	if _, err := RecoverNodeWAL(dataDir, reopened, vfs); err != nil {
		t.Fatal(err)
	}
	for _, coll := range []string{"a", "b"} {
		rec, ok, err := reopened.GetDoc(coll, 1, 2)
		if err != nil || !ok || string(rec.Bytes) != strings.ToUpper(coll)+"2" {
			t.Fatalf("%s after recovery: %+v ok=%v err=%v", coll, rec, ok, err)
		}
	}
}
