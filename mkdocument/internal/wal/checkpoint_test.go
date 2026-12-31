package wal

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type fakeCheckpointStorage struct {
	mu            sync.Mutex
	persisted     core.LSN
	dataFlushedTo core.LSN
	flushErr      error
	failNoPersist bool
	flushes       int
	triggers      bool
	walBytes      int64
	dirtyPages    int64
}

func (f *fakeCheckpointStorage) FlushUpTo(lsn core.LSN) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.flushes++
	if f.flushErr != nil {
		return f.flushErr
	}
	f.dataFlushedTo = lsn
	if f.failNoPersist {
		// Crash after data pages are synced but before manifest checkpoint
		// commit: the old manifest checkpoint stays authoritative.
		return core.Newf(core.KindIO, "crash before manifest")
	}
	if lsn > f.persisted {
		f.persisted = lsn
	}
	return nil
}

func (f *fakeCheckpointStorage) LastCheckpoint() Checkpoint {
	f.mu.Lock()
	defer f.mu.Unlock()
	return Checkpoint{LSN: f.persisted}
}

func (f *fakeCheckpointStorage) WALBytes() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.walBytes
}

func (f *fakeCheckpointStorage) DirtyPages() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dirtyPages
}

func makeCheckpointWAL(t *testing.T, records int) (*WAL, string) {
	t.Helper()
	root := t.TempDir()
	w, err := Open(root, Options{SegmentBytes: 80})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < records; i++ {
		r := &Record{CollectionID: 1, Type: RecInsert, Payload: []byte{byte(i)}}
		if _, err := w.Append(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	return w, root
}

func segmentIDs(t *testing.T, w *WAL) []SegmentID {
	t.Helper()
	ids, err := ListSegments(w.dir)
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

func TestCheckpointRunOnceReturnsLSN(t *testing.T) {
	w, _ := makeCheckpointWAL(t, 10)
	defer w.Close()
	storage := &fakeCheckpointStorage{}
	c := &Coordinator{WAL: w}
	cp, err := c.RunOnce(storage, 8)
	if err != nil {
		t.Fatal(err)
	}
	if cp.LSN != 8 || storage.LastCheckpoint().LSN != 8 || storage.dataFlushedTo != 8 {
		t.Fatalf("checkpoint = %+v, storage = %+v", cp, storage)
	}
	// No-op for a target at or below the persisted checkpoint.
	cp, err = c.RunOnce(storage, 5)
	if err != nil || cp.LSN != 8 || storage.flushes != 1 {
		t.Fatalf("no-op checkpoint = %+v, %v flushes=%d", cp, err, storage.flushes)
	}
	if w.LastLSN() != 10 || w.SizeBytes() == 0 {
		t.Fatalf("wal head=%d size=%d", w.LastLSN(), w.SizeBytes())
	}
}

func TestCheckpointCrashBoundariesRetainSegments(t *testing.T) {
	cases := []struct {
		name           string
		flushErr       error
		failNoPersist  bool
		faultHookStage CheckpointStage
		wantPersisted  core.LSN
	}{
		{name: "before flush", flushErr: core.Newf(core.KindIO, "boom before flush"), wantPersisted: 0},
		{name: "after flush before manifest", failNoPersist: true, wantPersisted: 0},
		{name: "fault after flush", faultHookStage: CheckpointAfterFlush, wantPersisted: 8},
		{name: "fault before manifest confirmation", faultHookStage: CheckpointAfterManifest, wantPersisted: 8},
		{name: "fault before delete", faultHookStage: CheckpointBeforeDelete, wantPersisted: 8},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w, _ := makeCheckpointWAL(t, 12)
			defer w.Close()
			before := segmentIDs(t, w)
			if len(before) < 2 {
				t.Fatalf("expected rotated segments, got %v", before)
			}
			storage := &fakeCheckpointStorage{flushErr: tc.flushErr, failNoPersist: tc.failNoPersist}
			c := &Coordinator{
				WAL: w,
				FaultHook: func(stage CheckpointStage) error {
					if stage == tc.faultHookStage {
						return core.Newf(core.KindIO, "injected fault at %s", stage)
					}
					return nil
				},
			}
			_, err := c.RunOnce(storage, 8)
			if err == nil {
				t.Fatal("expected error")
			}
			if storage.LastCheckpoint().LSN != tc.wantPersisted {
				t.Fatalf("persisted = %d want %d", storage.LastCheckpoint().LSN, tc.wantPersisted)
			}
			after := segmentIDs(t, w)
			if tc.wantPersisted == 0 {
				// No manifest advance -> every segment must remain.
				if len(after) != len(before) {
					t.Fatalf("segments deleted on failed checkpoint: before=%v after=%v", before, after)
				}
			} else {
				// Manifest advanced but deletion was faulted before running.
				if len(after) != len(before) {
					t.Fatalf("segments deleted before delete stage: before=%v after=%v", before, after)
				}
			}
			// Recovery from the persisted checkpoint still sees the remaining
			// committed records (idempotent replay from old checkpoint).
			rep, rerr := Recover(w.dir, storage.LastCheckpoint().LSN, nil)
			if rerr != nil {
				t.Fatal(rerr)
			}
			if rep.LastLSN != 12 {
				t.Fatalf("recovery last LSN = %d want 12", rep.LastLSN)
			}
		})
	}
}

func TestCheckpointDeletesOnlySegmentsBelowPersistedCheckpoint(t *testing.T) {
	w, _ := makeCheckpointWAL(t, 14)
	defer w.Close()
	before := segmentIDs(t, w)
	if len(before) < 3 {
		t.Fatalf("expected at least 3 segments, got %v", before)
	}
	storage := &fakeCheckpointStorage{}
	c := NewCoordinator(CheckpointConfig{}, storage, w)
	var deleted core.LSN
	c.DeleteSegments = func(lsn core.LSN) error {
		deleted = lsn
		return w.DeleteThrough(lsn)
	}
	// Choose a checkpoint that cuts through the middle of the WAL.
	target := core.LSN(6)
	cp, err := c.RunOnce(storage, target)
	if err != nil || cp.LSN != target || deleted != target {
		t.Fatalf("cp=%+v deleted=%d err=%v", cp, deleted, err)
	}
	after := segmentIDs(t, w)
	if len(after) >= len(before) {
		t.Fatalf("segments not deleted: before=%v after=%v", before, after)
	}
	// Every record after the checkpoint must still be recoverable.
	rep, err := Recover(w.dir, target, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rep.FirstLSN > target+1 && rep.LastLSN != 14 {
		t.Fatalf("unexpected recovery report %+v", rep)
	}
	if rep.LastLSN != 14 {
		t.Fatalf("recovery last LSN = %d want 14", rep.LastLSN)
	}
	// Deleted segment IDs must be a prefix of the original segment list.
	for _, id := range after {
		found := false
		for _, orig := range before {
			if id == orig {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("unexpected segment %d", id)
		}
	}
}

func TestCheckpointAfterDeleteFaultReturnsErrorButCheckpointIsDurable(t *testing.T) {
	w, _ := makeCheckpointWAL(t, 12)
	defer w.Close()
	storage := &fakeCheckpointStorage{}
	c := &Coordinator{
		WAL: w,
		FaultHook: func(stage CheckpointStage) error {
			if stage == CheckpointAfterDelete {
				return core.Newf(core.KindIO, "after delete")
			}
			return nil
		},
	}
	cp, err := c.RunOnce(storage, 5)
	if err == nil || cp.LSN != 5 {
		t.Fatalf("cp=%+v err=%v", cp, err)
	}
	if storage.LastCheckpoint().LSN != 5 {
		t.Fatalf("checkpoint not durable: %+v", storage.LastCheckpoint())
	}
}

func TestCheckpointConcurrentRunOnce(t *testing.T) {
	w, _ := makeCheckpointWAL(t, 20)
	defer w.Close()
	storage := &fakeCheckpointStorage{}
	c := NewCoordinator(CheckpointConfig{}, storage, w)
	const workers = 32
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			target := core.LSN(5 + i)
			cp, err := c.RunOnce(storage, target)
			if err != nil {
				errs <- err
				return
			}
			if cp.LSN < target && cp.LSN != storage.LastCheckpoint().LSN {
				errs <- errors.New("checkpoint regression")
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	got := storage.LastCheckpoint().LSN
	if got != 36 {
		t.Fatalf("final checkpoint = %d want 36", got)
	}
	// WAL can still be recovered from the final checkpoint boundary.
	if _, err := Recover(w.dir, got, nil); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointBackgroundRunAndMetrics(t *testing.T) {
	w, _ := makeCheckpointWAL(t, 10)
	defer w.Close()
	storage := &fakeCheckpointStorage{walBytes: 100, dirtyPages: 10}
	metrics := &countingMetrics{}
	c := &Coordinator{
		Config:  CheckpointConfig{Interval: time.Millisecond, WALSizeThreshold: 50, DirtyPageThreshold: 5},
		Storage: storage,
		WAL:     w,
		Metrics: metrics,
		CurrentLSN: func() core.LSN {
			return 6
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if storage.LastCheckpoint().LSN >= 6 {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("background checkpoint did not advance")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if metrics.okCount == 0 || metrics.histograms == 0 {
		t.Fatalf("metrics not recorded: %+v", metrics)
	}
}

type countingMetrics struct {
	mu         sync.Mutex
	okCount    uint64
	histograms int
}

func (m *countingMetrics) CounterAdd(name string, _ []core.Label, v uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if name == "wal_checkpoint_total" {
		m.okCount += v
	}
}
func (m *countingMetrics) GaugeSet(string, []core.Label, int64) {}
func (m *countingMetrics) HistogramRecord(string, []core.Label, float64) {
	m.mu.Lock()
	m.histograms++
	m.mu.Unlock()
}
