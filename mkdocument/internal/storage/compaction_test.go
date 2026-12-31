package storage

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestDiskEngineVacuumTombstonesReclaimsAndPreservesSnapshots(t *testing.T) {
	engine := openMemDiskEngine(t, nil, DiskEngineOptions{})
	defer engine.Close()
	if err := engine.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}
	id1, err := engine.PutDoc("docs", nil, []byte("A"), 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = engine.PutDoc("docs", &id1, []byte("A2"), 20); err != nil {
		t.Fatal(err)
	}
	if deleted, err := engine.DeleteDoc("docs", id1, 30); err != nil || !deleted {
		t.Fatalf("delete id1: %v %v", deleted, err)
	}
	id2, err := engine.PutDoc("docs", nil, []byte("B"), 40)
	if err != nil {
		t.Fatal(err)
	}
	if deleted, err := engine.DeleteDoc("docs", id2, 50); err != nil || !deleted {
		t.Fatalf("delete id2: %v %v", deleted, err)
	}
	// A low-level slot tombstone without a locator must also be reclaimable.
	lowSlot, err := engine.Put("docs", nil, []byte("low"))
	if err != nil {
		t.Fatal(err)
	}
	if deleted, err := engine.Delete("docs", lowSlot); err != nil || !deleted {
		t.Fatalf("low delete: %v %v", deleted, err)
	}

	if n, err := engine.VacuumTombstones(); err != nil || n < 3 {
		t.Fatalf("VacuumTombstones() = %d, %v; want >= 3", n, err)
	}
	if _, ok, err := engine.DocLocator("docs", id1); err != nil || ok {
		t.Fatalf("tombstone locator should be detached: ok=%v err=%v", ok, err)
	}
	// Snapshot reads must survive tombstone vacuum through MVCC history.
	checkDoc := func(id core.DocID, snap SnapshotTS, wantOK, wantDeleted bool, wantVer uint64, wantData string) {
		t.Helper()
		rec, ok, err := engine.GetDoc("docs", id, snap)
		if err != nil {
			t.Fatalf("GetDoc(%d,%d): %v", id, snap, err)
		}
		if ok != wantOK || rec.Deleted != wantDeleted || (wantOK && rec.Version != wantVer) || string(rec.Bytes) != wantData {
			t.Fatalf("GetDoc(%d,%d) = %+v ok=%v; want ok=%v deleted=%v v=%d data=%q",
				id, snap, rec, ok, wantOK, wantDeleted, wantVer, wantData)
		}
	}
	checkDoc(id1, 5, false, false, 0, "")
	checkDoc(id1, 15, true, false, 10, "A")
	checkDoc(id1, 25, true, false, 20, "A2")
	checkDoc(id1, 35, true, true, 30, "")
	checkDoc(id1, 100, true, true, 30, "")
	checkDoc(id2, 45, true, false, 40, "B")
	checkDoc(id2, 55, true, true, 50, "")

	// Reinserting the same DocID after vacuum preserves old snapshots.
	if _, err := engine.PutDoc("docs", &id1, []byte("C"), 60); err != nil {
		t.Fatal(err)
	}
	checkDoc(id1, 15, true, false, 10, "A")
	checkDoc(id1, 25, true, false, 20, "A2")
	checkDoc(id1, 45, true, true, 30, "")
	checkDoc(id1, 55, true, true, 30, "")
	checkDoc(id1, 60, true, false, 60, "C")

	// A reclaimed slot is reusable without aliasing deleted documents.
	if _, err := engine.Put("docs", nil, []byte("reused")); err != nil {
		t.Fatal(err)
	}
	checkDoc(id2, 100, true, true, 50, "")

	// Vacuum is idempotent and survives reopen.
	if n, err := engine.VacuumTombstones(); err != nil || n != 0 {
		t.Fatalf("second VacuumTombstones() = %d, %v; want 0", n, err)
	}
}

func TestDiskEngineCompactHotPacksSlotsAndPreservesLocators(t *testing.T) {
	vfs := NewMemVFS()
	engine := openMemDiskEngine(t, vfs, DiskEngineOptions{})
	opts := DefaultCollectionOptions("docs")
	opts.HotMaxBytes = 128
	opts.DocMaxBytes = 1 << 20
	if err := engine.CreateCollection(opts); err != nil {
		t.Fatal(err)
	}

	live := map[core.DocID][]byte{}
	var ids []core.DocID
	for i := 0; i < 10; i++ {
		id, err := engine.PutDoc("docs", nil, []byte(strings.Repeat("x", 4+i*2)), uint64(i+1))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
		live[id] = []byte(strings.Repeat("x", 4+i*2))
	}
	// Create holes with deletes; update a survivor; delete then update creates
	// relocated-history entries.
	for _, idx := range []int{1, 4, 6} {
		id := ids[idx]
		if deleted, err := engine.DeleteDoc("docs", id, 100+uint64(idx)); err != nil || !deleted {
			t.Fatalf("delete %d: %v %v", id, deleted, err)
		}
		delete(live, id)
	}
	// A warm document must survive hot compaction unchanged.
	warmData, err := codec.EncodeBSON(core.Document{{Key: "w", Value: core.Value{Kind: core.KindString, Str: strings.Repeat("w", 20000)}}})
	if err != nil {
		t.Fatal(err)
	}
	warmID, err := engine.PutDoc("docs", nil, warmData, 200)
	if err != nil {
		t.Fatal(err)
	}
	live[warmID] = warmData
	warmLoc, ok, err := engine.DocLocator("docs", warmID)
	if err != nil || !ok || warmLoc.Tier != TierWarm {
		t.Fatalf("warm locator: %+v ok=%v err=%v", warmLoc, ok, err)
	}

	// Snapshot an old version still needed through history.
	oldRec, ok, err := engine.GetDoc("docs", ids[0], 1)
	if err != nil || !ok || string(oldRec.Bytes) != string(live[ids[0]]) {
		t.Fatalf("pre-compact snapshot: %+v ok=%v err=%v", oldRec, ok, err)
	}

	if err := engine.CompactHot(); err != nil {
		t.Fatal(err)
	}
	// Warm locator is unchanged.
	if loc, ok, err := engine.DocLocator("docs", warmID); err != nil || !ok || loc != warmLoc {
		t.Fatalf("warm locator after compaction: %+v ok=%v err=%v", loc, ok, err)
	}
	// All live docs remain readable with stable DocID, and deleted docs stay
	// not-live.
	for id, want := range live {
		rec, ok, err := engine.GetDoc("docs", id, SnapshotTS(1<<60))
		if err != nil || !ok || rec.Deleted || !bytes.Equal(rec.Bytes, want) {
			t.Fatalf("doc %d after compaction: %+v ok=%v err=%v", id, rec, ok, err)
		}
	}
	for _, idx := range []int{1, 4, 6} {
		id := ids[idx]
		rec, ok, err := engine.GetDoc("docs", id, SnapshotTS(1<<60))
		if err != nil {
			t.Fatal(err)
		}
		if ok && !rec.Deleted {
			t.Fatalf("deleted doc %d resurrected after compaction: %+v", id, rec)
		}
	}
	// Each hot class contains live slots packed contiguously from 0.
	for width, tier := range engine.collections["docs"].hot {
		if tier.cursor == 0 {
			continue
		}
		dead := 0
		if err := tier.ScanSlots(func(slot uint64, header SlotHeader, _ []byte) error {
			if header.Status != SlotLive {
				dead++
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if dead != 0 {
			t.Fatalf("class %d still has %d non-live slots below cursor %d", width, dead, tier.cursor)
		}
	}
	if stats := engine.Stats(); stats.Docs != uint64(len(live)) {
		t.Fatalf("stats docs after compaction = %d want %d", stats.Docs, len(live))
	}

	// Reopen persistence: locators and docs survive.
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openMemDiskEngine(t, vfs, DiskEngineOptions{})
	defer reopened.Close()
	for id, want := range live {
		rec, ok, err := reopened.GetDoc("docs", id, SnapshotTS(1<<60))
		if err != nil || !ok || !bytes.Equal(rec.Bytes, want) {
			t.Fatalf("reopened doc %d: %+v ok=%v err=%v", id, rec, ok, err)
		}
	}
	oldAfter, ok, err := reopened.GetDoc("docs", ids[0], 1)
	if err != nil || !ok || !bytes.Equal(oldAfter.Bytes, oldRec.Bytes) {
		t.Fatalf("reopened history snapshot: %+v ok=%v err=%v", oldAfter, ok, err)
	}
	// New writes still work after compaction.
	newID, err := reopened.PutDoc("docs", nil, []byte("fresh"), 500)
	if err != nil {
		t.Fatal(err)
	}
	if rec, ok, err := reopened.GetDoc("docs", newID, 500); err != nil || !ok || string(rec.Bytes) != "fresh" {
		t.Fatalf("fresh doc: %+v ok=%v err=%v", rec, ok, err)
	}
}

func TestDiskEngineCompactHistoryHonorsSnapshotPinning(t *testing.T) {
	vfs := NewMemVFS()
	var safe atomic.Uint64
	safe.Store(6)
	engine := openMemDiskEngine(t, vfs, DiskEngineOptions{SafeGCTs: func() uint64 { return safe.Load() }})
	opts := DefaultCollectionOptions("docs")
	opts.HotMaxBytes = 256
	if err := engine.CreateCollection(opts); err != nil {
		t.Fatal(err)
	}
	id, err := engine.PutDoc("docs", nil, []byte("v1"), 1)
	if err != nil {
		t.Fatal(err)
	}
	for v := uint64(2); v <= 10; v++ {
		data := []byte("v" + strings.Repeat("!", int(v)-1))
		if _, err := engine.PutDoc("docs", &id, data, v); err != nil {
			t.Fatal(err)
		}
	}
	totalBefore := engine.collections["docs"].history.TotalBytes()
	// Requesting aggressive GC is clamped to the active snapshot floor (6).
	freed, err := engine.CompactHistory(100)
	if err != nil {
		t.Fatal(err)
	}
	if freed == 0 {
		t.Fatalf("expected history bytes freed, total was %d", totalBefore)
	}
	// Active snapshot at 6 and later versions remain readable.
	for v := uint64(6); v <= 10; v++ {
		rec, ok, err := engine.GetDoc("docs", id, SnapshotTS(v))
		if err != nil || !ok || rec.Version != v {
			t.Fatalf("snapshot %d: %+v ok=%v err=%v", v, rec, ok, err)
		}
	}
	// Versions below the floor may be reclaimed, but the floor keeps snapshot 6
	// reconstructible.
	if rec, ok, err := engine.GetDoc("docs", id, 3); err != nil || (ok && rec.Version != 5) {
		t.Fatalf("snapshot below floor after GC: %+v ok=%v err=%v", rec, ok, err)
	}
	// Expired/advanced floor permits further reclamation.
	safe.Store(9)
	if _, err := engine.CompactHistory(100); err != nil {
		t.Fatal(err)
	}
	if rec, ok, err := engine.GetDoc("docs", id, 9); err != nil || !ok || rec.Version != 9 {
		t.Fatalf("snapshot 9 after advanced GC: %+v ok=%v err=%v", rec, ok, err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openMemDiskEngine(t, vfs, DiskEngineOptions{SafeGCTs: func() uint64 { return safe.Load() }})
	defer reopened.Close()
	m, err := loadManifestVFS(vfs, "/data/default/docs")
	if err != nil || m == nil {
		t.Fatalf("manifest after GC: %v %v", m, err)
	}
	if m.HistoryStartVersion > 9 {
		t.Fatalf("history start version %d did not track compaction", m.HistoryStartVersion)
	}
	if rec, ok, err := reopened.GetDoc("docs", id, 9); err != nil || !ok || rec.Version != 9 {
		t.Fatalf("reopened snapshot 9: %+v ok=%v err=%v", rec, ok, err)
	}
	if rec, ok, err := reopened.GetDoc("docs", id, 10); err != nil || !ok || rec.Version != 10 {
		t.Fatalf("reopened snapshot 10: %+v ok=%v err=%v", rec, ok, err)
	}
}

type fakeMaintenanceTarget struct {
	mu           sync.Mutex
	vacuumCalls  int
	hotCalls     int
	historyCalls int
	failHot      bool
	failHotOnce  bool
	vacuumResult int
	historyFreed uint64
	lastKeepFrom uint64
	paused       bool
	vacuumDelay  time.Duration
	historyDelay time.Duration
}

func (f *fakeMaintenanceTarget) MaintenancePaused() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.paused
}

func (f *fakeMaintenanceTarget) VacuumTombstones() (int, error) {
	if f.vacuumDelay > 0 {
		time.Sleep(f.vacuumDelay)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.vacuumCalls++
	return f.vacuumResult, nil
}

func (f *fakeMaintenanceTarget) CompactHot() error {
	f.mu.Lock()
	f.hotCalls++
	if f.failHotOnce {
		f.failHotOnce = false
		f.mu.Unlock()
		return errors.New("injected compact hot failure")
	}
	fail := f.failHot
	f.mu.Unlock()
	if fail {
		return errors.New("injected compact hot failure")
	}
	return nil
}

func (f *fakeMaintenanceTarget) CompactHistory(keepFrom uint64) (uint64, error) {
	if f.historyDelay > 0 {
		time.Sleep(f.historyDelay)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.historyCalls++
	f.lastKeepFrom = keepFrom
	return f.historyFreed, nil
}

func (f *fakeMaintenanceTarget) snapshot() (vacuum, hot, history int, keepFrom uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.vacuumCalls, f.hotCalls, f.historyCalls, f.lastKeepFrom
}

func TestMaintenanceSchedulerThrottleResumeMetricsAndWatermark(t *testing.T) {
	target := &fakeMaintenanceTarget{
		failHotOnce:  true,
		vacuumResult: 3,
		historyFreed: 77,
	}
	statePath := t.TempDir() + "/maintenance.json"
	cfg := MaintenanceConfig{
		Target:                    target,
		Interval:                  time.Hour,
		ThrottleDelay:             5 * time.Millisecond,
		StatePath:                 statePath,
		SafeGCTs:                  func() uint64 { return 20 },
		HistoryRetentionWatermark: 12,
	}
	s := NewMaintenanceScheduler(cfg)
	ran, err := s.RunDue()
	if err == nil {
		t.Fatal("expected compact hot failure")
	}
	if len(ran) != 1 || ran[0] != JobVacuumTombstones {
		t.Fatalf("first run jobs = %v", ran)
	}
	// Scheduler persisted the failing job index and resumes from it in a new
	// scheduler instance (crash/restart resume).
	s2 := NewMaintenanceScheduler(cfg)
	start := time.Now()
	ran, err = s2.RunDue()
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("resumed run: %v", err)
	}
	if len(ran) != 3 || ran[0] != JobCompactHot || ran[1] != JobCompactHistory || ran[2] != JobVacuumTombstones {
		t.Fatalf("resumed jobs = %v, want [compact_hot compact_history vacuum_tombstones]", ran)
	}
	if elapsed < 2*cfg.ThrottleDelay {
		t.Fatalf("throttle not honored: elapsed %s", elapsed)
	}
	vac, hot, hist, keep := target.snapshot()
	if vac != 2 || hot != 2 || hist != 1 {
		t.Fatalf("calls vacuum=%d hot=%d history=%d", vac, hot, hist)
	}
	if keep != 12 {
		t.Fatalf("history keepFrom = %d, want min(SafeGCTs=20, watermark=12)=12", keep)
	}
	m := s2.Metrics()
	if m.JobsRun != 3 || m.Compactions != 1 || m.HistoryBytesFreed != 77 || m.LastRunUnixMs == 0 {
		t.Fatalf("metrics = %+v", m)
	}
	// Watermark above SafeGCTs clamps to the safe floor.
	target2 := &fakeMaintenanceTarget{}
	s3 := NewMaintenanceScheduler(MaintenanceConfig{
		Target:                    target2,
		Interval:                  time.Hour,
		SafeGCTs:                  func() uint64 { return 20 },
		HistoryRetentionWatermark: 25,
	})
	if _, err := s3.RunDue(); err != nil {
		t.Fatal(err)
	}
	_, _, _, keep2 := target2.snapshot()
	if keep2 != 20 {
		t.Fatalf("keepFrom with high watermark = %d, want 20", keep2)
	}
	// Watermark 0 means only SafeGCTs constrains GC.
	target3 := &fakeMaintenanceTarget{}
	s4 := NewMaintenanceScheduler(MaintenanceConfig{
		Target:   target3,
		Interval: time.Hour,
		SafeGCTs: func() uint64 { return 33 },
	})
	if _, err := s4.RunDue(); err != nil {
		t.Fatal(err)
	}
	_, _, _, keep3 := target3.snapshot()
	if keep3 != 33 {
		t.Fatalf("keepFrom with zero watermark = %d, want 33", keep3)
	}
}

func TestMaintenanceSchedulerPauseBackgroundAndSpacePause(t *testing.T) {
	// Paused target (space guard low) yields no jobs.
	pausedTarget := &fakeMaintenanceTarget{vacuumResult: 1, paused: true}
	s := NewMaintenanceScheduler(MaintenanceConfig{Target: pausedTarget, Interval: 5 * time.Millisecond})
	ran, err := s.RunDue()
	if err != nil || len(ran) != 0 {
		t.Fatalf("paused target ran=%v err=%v", ran, err)
	}
	// Manual pausing is persisted and skips background runs until resumed.
	target := &fakeMaintenanceTarget{}
	state := t.TempDir() + "/state.json"
	s2 := NewMaintenanceScheduler(MaintenanceConfig{
		Target:    target,
		Interval:  5 * time.Millisecond,
		StatePath: state,
	})
	s2.Pause()
	if !s2.Paused() {
		t.Fatal("Pause did not set paused")
	}
	// A fresh scheduler loads the paused flag from StatePath.
	s3 := NewMaintenanceScheduler(MaintenanceConfig{Target: target, Interval: 5 * time.Millisecond, StatePath: state})
	if !s3.Paused() {
		t.Fatal("paused state did not persist across scheduler restart")
	}
	s2.Resume()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s2.Start(ctx)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		v, _, _, _ := target.snapshot()
		if v > 0 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	s2.Stop()
	v, _, _, _ := target.snapshot()
	if v == 0 {
		t.Fatal("background scheduler never ran")
	}
	// Stop must be idempotent and stop further runs.
	s2.Stop()
	time.Sleep(15 * time.Millisecond)
	v1, _, _, _ := target.snapshot()
	time.Sleep(15 * time.Millisecond)
	v2, _, _, _ := target.snapshot()
	if v2 != v1 {
		t.Fatalf("scheduler kept running after Stop: %d -> %d", v1, v2)
	}
}

func TestDiskEngineMaintenanceBackgroundStartStop(t *testing.T) {
	engine := openMemDiskEngine(t, nil, DiskEngineOptions{})
	defer engine.Close()
	if err := engine.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}
	id, err := engine.PutDoc("docs", nil, []byte("v1"), 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDoc("docs", &id, []byte("v2"), 2); err != nil {
		t.Fatal(err)
	}
	if deleted, err := engine.DeleteDoc("docs", id, 3); err != nil || !deleted {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := t.TempDir() + "/maint.json"
	if err := engine.StartMaintenance(ctx, MaintenanceConfig{
		Interval:      5 * time.Millisecond,
		ThrottleDelay: time.Millisecond,
		StatePath:     state,
		SafeGCTs:      func() uint64 { return 10 },
	}); err != nil {
		t.Fatal(err)
	}
	sched := engine.MaintenanceScheduler()
	if sched == nil {
		t.Fatal("maintenance scheduler not attached")
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if m := sched.Metrics(); m.JobsRun > 0 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	engine.StopMaintenance()
	if engine.MaintenanceScheduler() != nil {
		t.Fatal("scheduler still attached after StopMaintenance")
	}
	if sched.Metrics().JobsRun == 0 {
		t.Fatal("background maintenance did not run")
	}
}

func TestMaintenanceConcurrentWithReaders(t *testing.T) {
	engine := openMemDiskEngine(t, nil, DiskEngineOptions{SafeGCTs: func() uint64 { return 1000 }})
	defer engine.Close()
	if err := engine.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}
	expected := map[core.DocID]string{}
	var deleted []core.DocID
	for i := 0; i < 24; i++ {
		id, err := engine.PutDoc("docs", nil, []byte("payload-"+strings.Repeat("x", i)), uint64(i+1))
		if err != nil {
			t.Fatal(err)
		}
		if i%3 == 0 {
			if _, err := engine.DeleteDoc("docs", id, uint64(100+i)); err != nil {
				t.Fatal(err)
			}
			deleted = append(deleted, id)
			continue
		}
		expected[id] = "payload-" + strings.Repeat("x", i)
	}
	stop := make(chan struct{})
	errs := make(chan error, 16)
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				for id, want := range expected {
					rec, ok, err := engine.GetDoc("docs", id, SnapshotTS(1<<60))
					if err != nil || !ok || rec.Deleted || string(rec.Bytes) != want {
						errs <- errors.New("reader observed inconsistent live doc")
						return
					}
				}
				seen := 0
				if err := engine.ScanDocs("docs", SnapshotTS(1<<60), func(rec DocRecord) error {
					if rec.Deleted {
						return errors.New("scan returned deleted record")
					}
					seen++
					return nil
				}); err != nil {
					errs <- err
					return
				}
				if seen != len(expected) {
					errs <- errors.New("scan count changed")
					return
				}
			}
		}()
	}
	for i := 0; i < 5; i++ {
		if _, err := engine.VacuumTombstones(); err != nil {
			t.Fatal(err)
		}
		if err := engine.CompactHot(); err != nil {
			t.Fatal(err)
		}
		if _, err := engine.CompactHistory(50); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for _, id := range deleted {
		rec, ok, err := engine.GetDoc("docs", id, SnapshotTS(1<<60))
		if err != nil {
			t.Fatal(err)
		}
		if ok && !rec.Deleted {
			t.Fatalf("deleted doc %d resurrected: %+v", id, rec)
		}
	}
}
