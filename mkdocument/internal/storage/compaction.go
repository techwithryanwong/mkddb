package storage

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// MaintenanceJob enumerates maintenance job kinds.
type MaintenanceJob uint8

const (
	JobVacuumTombstones MaintenanceJob = iota
	JobCompactHot
	JobCompactWarm
	JobCompactIndexes
	JobCompactHistory
)

func (j MaintenanceJob) String() string {
	switch j {
	case JobVacuumTombstones:
		return "vacuum_tombstones"
	case JobCompactHot:
		return "compact_hot"
	case JobCompactWarm:
		return "compact_warm"
	case JobCompactIndexes:
		return "compact_indexes"
	case JobCompactHistory:
		return "compact_history"
	default:
		return "unknown"
	}
}

// MaintenanceTarget is the storage surface maintenance jobs operate on.
type MaintenanceTarget interface {
	VacuumTombstones() (int, error)
	CompactHot() error
	CompactHistory(keepFrom uint64) (uint64, error)
}

// MaintenancePauser is optionally implemented by targets that should pause
// background maintenance while the disk-space guard is in headroom mode.
type MaintenancePauser interface {
	MaintenancePaused() bool
}

// MaintenanceConfig tunes the scheduler.
type MaintenanceConfig struct {
	// Target is an optional maintenance target carried in config.
	Target MaintenanceTarget
	// Interval between automatic RunDue invocations in background mode.
	Interval time.Duration
	// ThrottleDelay is slept (or Gosched when zero) between units of work to
	// yield to readers.
	ThrottleDelay time.Duration
	// HistoryRetentionWatermark is the oldest version retention must keep
	// (0 = no extra retention beyond SafeGCTs).
	HistoryRetentionWatermark uint64
	// SafeGCTs supplies the oldest active snapshot timestamp (injected).
	SafeGCTs func() uint64
	// StatePath optionally persists resumable scheduler state (next job and
	// pause flag) across process restarts.
	StatePath string
}

// MaintenanceMetrics reports cumulative work.
type MaintenanceMetrics struct {
	JobsRun           uint64
	VacuumedSlots     uint64
	Compactions       uint64
	HistoryBytesFreed uint64
	LastRunUnixMs     int64
}

// MaintenanceScheduler runs maintenance jobs with throttling and snapshot awareness.
type MaintenanceScheduler struct {
	runMu sync.Mutex

	mu sync.Mutex

	Target   MaintenanceTarget
	SafeGCTs func() uint64
	Config   MaintenanceConfig

	// Resumable state: index of next job to try.
	nextJob int
	// paused flag for crash/restart resume.
	paused bool

	metrics MaintenanceMetrics

	cancel  context.CancelFunc
	running bool
	done    chan struct{}
}

type maintenanceState struct {
	NextJob int  `json:"next_job"`
	Paused  bool `json:"paused"`
}

// NewMaintenanceScheduler constructs a scheduler. Accepts (target, cfg) or (cfg)
// or no args.
func NewMaintenanceScheduler(args ...interface{}) *MaintenanceScheduler {
	var target MaintenanceTarget
	cfg := MaintenanceConfig{}
	for _, a := range args {
		switch v := a.(type) {
		case MaintenanceTarget:
			target = v
		case MaintenanceConfig:
			cfg = v
		case func() uint64:
			cfg.SafeGCTs = v
		}
	}
	if target == nil {
		target = cfg.Target
	}
	if cfg.Interval <= 0 {
		cfg.Interval = time.Minute
	}
	if cfg.SafeGCTs == nil {
		cfg.SafeGCTs = func() uint64 { return 0 }
	}
	s := &MaintenanceScheduler{Target: target, SafeGCTs: cfg.SafeGCTs, Config: cfg}
	s.loadState()
	return s
}

func (s *MaintenanceScheduler) loadState() {
	if s == nil || s.Config.StatePath == "" {
		return
	}
	raw, err := os.ReadFile(s.Config.StatePath)
	if err != nil {
		return
	}
	var st maintenanceState
	if json.Unmarshal(raw, &st) != nil {
		return
	}
	if st.NextJob < 0 || st.NextJob > 2 {
		st.NextJob = 0
	}
	s.nextJob = st.NextJob
	s.paused = st.Paused
}

func (s *MaintenanceScheduler) saveStateLocked() {
	if s.Config.StatePath == "" {
		return
	}
	raw, err := json.Marshal(maintenanceState{NextJob: s.nextJob, Paused: s.paused})
	if err != nil {
		return
	}
	tmp := s.Config.StatePath + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return
	}
	_ = os.Rename(tmp, s.Config.StatePath)
}

// Paused reports whether the scheduler is paused.
func (s *MaintenanceScheduler) Paused() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.paused
}

// Resume clears the paused flag without running jobs.
func (s *MaintenanceScheduler) Resume() {
	s.mu.Lock()
	s.paused = false
	s.saveStateLocked()
	s.mu.Unlock()
}

// RunDue runs all due jobs once and returns the jobs executed.
func (s *MaintenanceScheduler) RunDue() ([]MaintenanceJob, error) {
	return s.RunDueContext(context.Background())
}

// RunDueContext runs due jobs honoring ctx cancellation.
func (s *MaintenanceScheduler) RunDueContext(ctx context.Context) ([]MaintenanceJob, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.runMu.Lock()
	defer s.runMu.Unlock()

	if p, ok := s.Target.(MaintenancePauser); ok && p.MaintenancePaused() {
		return nil, nil
	}
	s.mu.Lock()
	if s.paused {
		s.paused = false
		s.saveStateLocked()
	}
	s.mu.Unlock()

	var ran []MaintenanceJob
	jobs := []MaintenanceJob{JobVacuumTombstones, JobCompactHot, JobCompactHistory}
	// start from resumable index
	s.mu.Lock()
	start := s.nextJob
	s.mu.Unlock()
	if start < 0 || start >= len(jobs) {
		start = 0
	}
	for i := 0; i < len(jobs); i++ {
		idx := (start + i) % len(jobs)
		job := jobs[idx]
		select {
		case <-ctx.Done():
			s.mu.Lock()
			s.nextJob = idx
			s.metrics.LastRunUnixMs = time.Now().UnixMilli()
			s.saveStateLocked()
			s.mu.Unlock()
			return ran, ctx.Err()
		default:
		}
		if err := s.runJob(ctx, job); err != nil {
			s.mu.Lock()
			s.nextJob = idx
			s.metrics.LastRunUnixMs = time.Now().UnixMilli()
			s.saveStateLocked()
			s.mu.Unlock()
			return ran, err
		}
		ran = append(ran, job)
		if i < len(jobs)-1 {
			if err := s.throttle(ctx); err != nil {
				s.mu.Lock()
				s.nextJob = (idx + 1) % len(jobs)
				s.metrics.LastRunUnixMs = time.Now().UnixMilli()
				s.saveStateLocked()
				s.mu.Unlock()
				return ran, err
			}
		}
	}
	s.mu.Lock()
	s.nextJob = 0
	s.metrics.LastRunUnixMs = time.Now().UnixMilli()
	s.saveStateLocked()
	s.mu.Unlock()
	return ran, nil
}

// RunOnce alias.
func (s *MaintenanceScheduler) RunOnce() ([]MaintenanceJob, error) { return s.RunDue() }

func (s *MaintenanceScheduler) runJob(ctx context.Context, job MaintenanceJob) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	switch job {
	case JobVacuumTombstones:
		if s.Target == nil {
			return nil
		}
		n, err := s.Target.VacuumTombstones()
		if err != nil {
			return err
		}
		s.mu.Lock()
		s.metrics.VacuumedSlots += uint64(n)
		s.metrics.muUpdateJobs()
		s.mu.Unlock()
	case JobCompactHot:
		if s.Target == nil {
			return nil
		}
		if err := s.Target.CompactHot(); err != nil {
			return err
		}
		s.mu.Lock()
		s.metrics.Compactions++
		s.metrics.muUpdateJobs()
		s.mu.Unlock()
	case JobCompactHistory:
		if s.Target == nil {
			return nil
		}
		keepFrom := s.historyKeepFrom()
		freed, err := s.Target.CompactHistory(keepFrom)
		if err != nil {
			return err
		}
		s.mu.Lock()
		s.metrics.HistoryBytesFreed += freed
		s.metrics.muUpdateJobs()
		s.mu.Unlock()
	}
	return nil
}

func (m *MaintenanceMetrics) muUpdateJobs() { m.JobsRun++ }

func (s *MaintenanceScheduler) historyKeepFrom() uint64 {
	safe := s.Config.SafeGCTs
	if s.SafeGCTs != nil {
		safe = s.SafeGCTs
	}
	var keep uint64
	if safe != nil {
		keep = safe()
	}
	// Retention watermark is the oldest version that must be retained: GC can
	// only remove versions below min(SafeGCTs, watermark). Watermark 0 means
	// no extra retention constraint beyond SafeGCTs.
	if wm := s.Config.HistoryRetentionWatermark; wm > 0 && wm < keep {
		keep = wm
	}
	return keep
}

func (s *MaintenanceScheduler) throttle(ctx context.Context) error {
	if s.Config.ThrottleDelay > 0 {
		t := time.NewTimer(s.Config.ThrottleDelay)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			return nil
		}
	}
	runtime.Gosched()
	return nil
}

// Start launches a background loop.
func (s *MaintenanceScheduler) Start(ctx context.Context) {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return
	}
	s.running = true
	if ctx == nil {
		ctx = context.Background()
	}
	ctx2, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	done := make(chan struct{})
	s.done = done
	interval := s.Config.Interval
	if interval <= 0 {
		interval = time.Minute
	}
	s.mu.Unlock()
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx2.Done():
				return
			case <-ticker.C:
				s.mu.Lock()
				paused := s.paused
				s.mu.Unlock()
				if paused {
					continue
				}
				if p, ok := s.Target.(MaintenancePauser); ok && p.MaintenancePaused() {
					continue
				}
				_, _ = s.RunDueContext(ctx2)
			}
		}
	}()
}

// Stop halts the background loop and waits for it to exit.
func (s *MaintenanceScheduler) Stop() {
	s.mu.Lock()
	cancel := s.cancel
	s.cancel = nil
	done := s.done
	s.done = nil
	s.running = false
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

// Pause marks scheduler paused (for crash simulation); RunDue resumes.
func (s *MaintenanceScheduler) Pause() {
	s.mu.Lock()
	s.paused = true
	s.saveStateLocked()
	s.mu.Unlock()
}

// Metrics returns a snapshot.
func (s *MaintenanceScheduler) Metrics() MaintenanceMetrics {
	s.mu.Lock()
	defer s.mu.Unlock()
	return MaintenanceMetrics{
		JobsRun:           s.metrics.JobsRun,
		VacuumedSlots:     s.metrics.VacuumedSlots,
		Compactions:       s.metrics.Compactions,
		HistoryBytesFreed: s.metrics.HistoryBytesFreed,
		LastRunUnixMs:     s.metrics.LastRunUnixMs,
	}
}

// Vacuum is a convenience entry point.
func (s *MaintenanceScheduler) Vacuum() error {
	if s.Target == nil {
		return nil
	}
	_, err := s.Target.VacuumTombstones()
	return err
}

// CompactHot compacts hot tier.
func (s *MaintenanceScheduler) CompactHot() error {
	if s.Target == nil {
		return nil
	}
	return s.Target.CompactHot()
}

// CompactHistory runs history GC with snapshot pinning.
func (s *MaintenanceScheduler) CompactHistory() error {
	if s.Target == nil {
		return nil
	}
	_, err := s.Target.CompactHistory(s.historyKeepFrom())
	return err
}

// --- DiskEngine maintenance implementation (M1-22) ---

var _ MaintenanceTarget = (*DiskEngine)(nil)
var _ MaintenancePauser = (*DiskEngine)(nil)

// MaintenancePaused reports whether background maintenance should pause due to
// low disk space (SpaceGuard M1-26).
func (d *DiskEngine) MaintenancePaused() bool {
	if d == nil || d.guard == nil {
		return false
	}
	return d.guard.Paused()
}

// SetSafeGCTs updates the snapshot GC floor provider used by CompactHistory.
func (d *DiskEngine) SetSafeGCTs(fn func() uint64) {
	d.mu.Lock()
	d.safeGCTs = fn
	d.mu.Unlock()
}

func (d *DiskEngine) maintenanceYield() {
	if d.maintenanceThrottle > 0 {
		time.Sleep(d.maintenanceThrottle)
		return
	}
	runtime.Gosched()
}

// StartMaintenance wires and starts the optional background maintenance loop.
func (d *DiskEngine) StartMaintenance(ctx context.Context, cfg MaintenanceConfig) error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return core.Newf(core.KindIO, "disk engine is closed")
	}
	if cfg.Target == nil {
		cfg.Target = d
	}
	safe := d.safeGCTs
	if cfg.SafeGCTs == nil {
		cfg.SafeGCTs = safe
	}
	statePath := cfg.StatePath
	if statePath == "" {
		statePath = filepath.Join(d.dataDir, "maintenance.json")
		cfg.StatePath = statePath
	}
	old := d.maintScheduler
	d.maintScheduler = nil
	d.mu.Unlock()
	if old != nil {
		old.Stop()
	}
	s := NewMaintenanceScheduler(cfg)
	s.SafeGCTs = safe
	if s.SafeGCTs == nil {
		s.SafeGCTs = func() uint64 { return 0 }
	}
	d.mu.Lock()
	closed := d.closed
	d.mu.Unlock()
	if closed {
		return core.Newf(core.KindIO, "disk engine is closed")
	}
	d.maintMu.Lock()
	d.maintScheduler = s
	d.maintMu.Unlock()
	s.Start(ctx)
	return nil
}

// StopMaintenance stops the background maintenance loop, if running.
func (d *DiskEngine) StopMaintenance() {
	d.maintMu.Lock()
	s := d.maintScheduler
	d.maintScheduler = nil
	d.maintMu.Unlock()
	if s != nil {
		s.Stop()
	}
}

// MaintenanceScheduler returns the attached background scheduler (or nil).
func (d *DiskEngine) MaintenanceScheduler() *MaintenanceScheduler {
	d.maintMu.Lock()
	defer d.maintMu.Unlock()
	return d.maintScheduler
}

// VacuumTombstones reclaims tombstoned slots across every collection. For
// DocStore tombstones it first records a Deleted history entry so snapshot
// reads (including future snapshots) still observe the deletion after the slot
// is reclaimed and reused; the locator is then detached so the reclaimed slot
// cannot alias another document.
func (d *DiskEngine) VacuumTombstones() (int, error) {
	if d.MaintenancePaused() {
		return 0, nil
	}
	cps, err := d.collectionSnapshot()
	if err != nil {
		return 0, err
	}
	total := 0
	for _, cp := range cps {
		cp.mu.Lock()
		if cp.closed {
			cp.mu.Unlock()
			continue
		}
		n, err := d.vacuumCollectionLocked(cp)
		cp.mu.Unlock()
		if err != nil {
			return total, err
		}
		total += n
		d.maintenanceYield()
	}
	return total, nil
}

func slotKey(width int, slot uint64) struct {
	w int
	s uint64
} {
	return struct {
		w int
		s uint64
	}{width, slot}
}

func (d *DiskEngine) collectionHotSlotDocsLocked(cp *diskCollection) (map[struct {
	w int
	s uint64
}][]core.DocID, error) {
	bySlot := make(map[struct {
		w int
		s uint64
	}][]core.DocID)
	if cp.locator == nil {
		return bySlot, nil
	}
	for id := uint64(1); id <= cp.locator.Slots(); id++ {
		loc, ok, err := cp.locator.Lookup(core.DocID(id))
		if err != nil {
			return nil, err
		}
		if !ok || loc.Tier != TierHot {
			continue
		}
		k := slotKey(loc.ClassBytes, loc.Slot)
		bySlot[k] = append(bySlot[k], core.DocID(id))
	}
	return bySlot, nil
}

func (d *DiskEngine) vacuumCollectionLocked(cp *diskCollection) (int, error) {
	if cp.history == nil || cp.locator == nil {
		return 0, core.Newf(core.KindInternal, "collection %q handle is not initialized", cp.name)
	}
	bySlot, err := d.collectionHotSlotDocsLocked(cp)
	if err != nil {
		return 0, err
	}
	widths := make([]int, 0, len(cp.hot))
	for width := range cp.hot {
		widths = append(widths, width)
	}
	sort.Ints(widths)

	type tomb struct {
		width  int
		slot   uint64
		header SlotHeader
	}
	var tombs []tomb
	for _, width := range widths {
		tier := cp.hot[width]
		if tier == nil {
			continue
		}
		if err := tier.ScanSlots(func(slot uint64, header SlotHeader, _ []byte) error {
			if header.Status == SlotTombstone {
				tombs = append(tombs, tomb{width: width, slot: slot, header: header})
			}
			return nil
		}); err != nil {
			return 0, err
		}
	}
	// Phase 1: record tombstones in MVCC history and detach locators, then
	// fsync the locator table before any slot can be reused. A crash before the
	// sync leaves the tombstone slot intact; a crash after it leaves history
	// authoritative and the slot still unreclaimed (never aliasable).
	locatorDirty := false
	for _, t := range tombs {
		key := slotKey(t.width, t.slot)
		for _, id := range bySlot[key] {
			rec, err := cp.history.ReadVersion(id, t.header.Version)
			if err != nil {
				return 0, err
			}
			if rec == nil || rec.Version != t.header.Version || !rec.Deleted {
				if _, err := cp.history.Append(HistoryRecord{
					DocID:   id,
					Version: t.header.Version,
					Deleted: true,
				}); err != nil {
					return 0, err
				}
			}
			if err := cp.locator.Remove(id); err != nil {
				return 0, err
			}
			locatorDirty = true
		}
	}
	if locatorDirty {
		if err := cp.locator.Sync(); err != nil {
			return 0, err
		}
	}
	// Phase 2: reclaim the now-detached tombstone slots.
	reclaimed := 0
	for _, t := range tombs {
		if tier := cp.hot[t.width]; tier != nil {
			if err := tier.ReclaimSlot(t.slot); err != nil {
				return reclaimed, err
			}
		}
		reclaimed++
		if reclaimed%64 == 0 {
			d.maintenanceYield()
		}
	}
	for _, width := range widths {
		if tier := cp.hot[width]; tier != nil {
			if err := tier.Sync(); err != nil {
				return reclaimed, err
			}
		}
	}
	return reclaimed, nil
}

// CompactHot packs live hot slots per size class to the front of each tier,
// updates LocatorTable entries (DocID stays stable), records a crash-resumable
// move journal, and persists the updated manifests.
func (d *DiskEngine) CompactHot() error {
	if d.MaintenancePaused() {
		return nil
	}
	cps, err := d.collectionSnapshot()
	if err != nil {
		return err
	}
	for _, cp := range cps {
		cp.mu.Lock()
		if cp.closed {
			cp.mu.Unlock()
			continue
		}
		err := d.compactHotCollectionLocked(cp)
		cp.mu.Unlock()
		if err != nil {
			return err
		}
		d.maintenanceYield()
	}
	return nil
}

type compactionMove struct {
	Width   int      `json:"width"`
	OldSlot uint64   `json:"old_slot"`
	NewSlot uint64   `json:"new_slot"`
	DocIDs  []uint64 `json:"doc_ids,omitempty"`
}

type compactionJournal struct {
	Moves []compactionMove `json:"moves"`
	// Next is the index of the next move to execute; moves before Next have
	// completed durably. Progress is persisted after every move so crash
	// recovery never replays an earlier move over slots reused by a later one.
	Next int `json:"next"`
}

const compactionJournalName = ".compaction.journal"

func (cp *diskCollection) compactionJournalPath() string {
	return filepath.Join(cp.dir, compactionJournalName)
}

func (cp *diskCollection) writeCompactionJournal(moves []compactionMove, next int) error {
	if len(moves) == 0 {
		return nil
	}
	raw, err := json.Marshal(compactionJournal{Moves: moves, Next: next})
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode compaction journal")
	}
	path := cp.compactionJournalPath()
	tmp := path + ".tmp"
	f, err := cp.engine.vfs.Open(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "create compaction journal"))
	}
	if err := writeFullAt(f, raw, 0); err != nil {
		_ = f.Close()
		_ = cp.engine.vfs.Remove(tmp)
		return MapStorageError(core.Wrap(core.KindIO, err, "write compaction journal"))
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = cp.engine.vfs.Remove(tmp)
		return MapStorageError(core.Wrap(core.KindIO, err, "sync compaction journal"))
	}
	if err := f.Close(); err != nil {
		_ = cp.engine.vfs.Remove(tmp)
		return MapStorageError(core.Wrap(core.KindIO, err, "close compaction journal"))
	}
	if err := cp.engine.vfs.Rename(tmp, path); err != nil {
		_ = cp.engine.vfs.Remove(tmp)
		return MapStorageError(core.Wrap(core.KindIO, err, "rename compaction journal"))
	}
	if err := cp.engine.vfs.SyncDir(cp.dir); err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "sync compaction journal dir"))
	}
	return nil
}

func (cp *diskCollection) clearCompactionJournal() error {
	err := cp.engine.vfs.Remove(cp.compactionJournalPath())
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return MapStorageError(err)
	}
	return cp.engine.vfs.SyncDir(cp.dir)
}

func (cp *diskCollection) readCompactionJournal() (*compactionJournal, error) {
	path := cp.compactionJournalPath()
	f, err := cp.engine.vfs.Open(path, os.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, MapStorageError(err)
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, MapStorageError(err)
	}
	if fi.Size() < 0 || fi.Size() > 64<<20 {
		return nil, core.Newf(core.KindCorrupt, "compaction journal has invalid size %d", fi.Size())
	}
	raw := make([]byte, fi.Size())
	if len(raw) > 0 {
		if _, err := readFullAt(f, raw, 0); err != nil {
			return nil, MapStorageError(err)
		}
	}
	var j compactionJournal
	if err := json.Unmarshal(raw, &j); err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "decode compaction journal")
	}
	return &j, nil
}

func removeUint64(s []uint64, v uint64) []uint64 {
	for i, x := range s {
		if x == v {
			return append(s[:i], s[i+1:]...)
		}
	}
	return s
}

func tierRemoveFree(tier *HotTier, slot uint64) {
	tier.free = removeUint64(tier.free, slot)
}

func tierAddFree(tier *HotTier, slot uint64) {
	for _, x := range tier.free {
		if x == slot {
			return
		}
	}
	tier.free = append(tier.free, slot)
}

func liveSlotHeader(h SlotHeader, payloadLen int) SlotHeader {
	h.Status = SlotLive
	h.PayloadLen = uint16(payloadLen)
	return h
}

// executeCompactionMove performs one live-slot move with crash-safe ordering:
// copy to new slot + sync tier, update locator + sync, then clear old slot.
func (cp *diskCollection) executeCompactionMove(m compactionMove) error {
	if m.OldSlot == m.NewSlot {
		return nil
	}
	tier := cp.hot[m.Width]
	if tier == nil {
		return core.Newf(core.KindInternal, "collection %q missing hot tier %d", cp.name, m.Width)
	}
	oldHeader, err := tier.ReadSlotHeader(m.OldSlot)
	if err != nil {
		return err
	}
	if oldHeader.Status != SlotLive {
		// Already moved/reclaimed.
		return nil
	}
	payload, live, err := tier.ReadSlot(m.OldSlot)
	if err != nil {
		return err
	}
	if !live {
		return core.Newf(core.KindCorrupt, "collection %q slot %d reported live", cp.name, m.OldSlot)
	}
	data := append([]byte(nil), payload...)
	newHeader, err := tier.ReadSlotHeader(m.NewSlot)
	if err != nil {
		return err
	}
	if newHeader.Status == SlotEmpty {
		if err := tier.write(m.NewSlot, liveSlotHeader(oldHeader, len(data)), data); err != nil {
			return err
		}
		tierRemoveFree(tier, m.NewSlot)
		if err := tier.Sync(); err != nil {
			return err
		}
	} else if newHeader.Status != SlotLive {
		return core.Newf(core.KindInternal, "collection %q target slot %d has status %d", cp.name, m.NewSlot, newHeader.Status)
	}
	if len(m.DocIDs) > 0 && cp.locator != nil {
		for _, rawID := range m.DocIDs {
			id := core.DocID(rawID)
			if err := cp.locator.Put(id, Locator{Tier: TierHot, ClassBytes: m.Width, Slot: m.NewSlot}); err != nil {
				return err
			}
		}
		if err := cp.locator.Sync(); err != nil {
			return err
		}
	}
	// Clear the old slot now that the copy and locator update are durable.
	if err := tier.write(m.OldSlot, SlotHeader{Status: SlotEmpty}, nil); err != nil {
		return err
	}
	tierAddFree(tier, m.OldSlot)
	return nil
}

// resumeCompactionLocked finishes any move journal left by a crash.
func (cp *diskCollection) resumeCompactionLocked() error {
	j, err := cp.readCompactionJournal()
	if err != nil {
		return err
	}
	if j == nil {
		return nil
	}
	start := j.Next
	if start < 0 || start > len(j.Moves) {
		start = 0
	}
	for i := start; i < len(j.Moves); i++ {
		if err := cp.executeCompactionMove(j.Moves[i]); err != nil {
			return err
		}
		if err := cp.writeCompactionJournal(j.Moves, i+1); err != nil {
			return err
		}
	}
	for _, m := range j.Moves {
		if tier := cp.hot[m.Width]; tier != nil {
			if err := tier.Sync(); err != nil {
				return err
			}
		}
	}
	return cp.clearCompactionJournal()
}

func (d *DiskEngine) compactHotCollectionLocked(cp *diskCollection) error {
	if cp.locator == nil || cp.history == nil {
		return core.Newf(core.KindInternal, "collection %q handle is not initialized", cp.name)
	}
	if err := cp.resumeCompactionLocked(); err != nil {
		return err
	}
	// Reclaim tombstones first (records history + detaches locators).
	if _, err := d.vacuumCollectionLocked(cp); err != nil {
		return err
	}
	bySlot, err := d.collectionHotSlotDocsLocked(cp)
	if err != nil {
		return err
	}
	widths := make([]int, 0, len(cp.hot))
	for width := range cp.hot {
		widths = append(widths, width)
	}
	sort.Ints(widths)

	var moves []compactionMove
	liveCount := make(map[int]uint64)
	for _, width := range widths {
		tier := cp.hot[width]
		if tier == nil {
			continue
		}
		var liveSlots []uint64
		if err := tier.ScanSlots(func(slot uint64, header SlotHeader, _ []byte) error {
			if header.Status == SlotLive {
				liveSlots = append(liveSlots, slot)
			}
			return nil
		}); err != nil {
			return err
		}
		sort.Slice(liveSlots, func(i, j int) bool { return liveSlots[i] < liveSlots[j] })
		liveCount[width] = uint64(len(liveSlots))
		for target, old := range liveSlots {
			if uint64(target) == old {
				continue
			}
			var ids []uint64
			for _, id := range bySlot[slotKey(width, old)] {
				ids = append(ids, uint64(id))
			}
			moves = append(moves, compactionMove{Width: width, OldSlot: old, NewSlot: uint64(target), DocIDs: ids})
		}
	}
	if len(moves) > 0 {
		if err := cp.writeCompactionJournal(moves, 0); err != nil {
			return err
		}
		for i, m := range moves {
			if err := cp.executeCompactionMove(m); err != nil {
				return err
			}
			if err := cp.writeCompactionJournal(moves, i+1); err != nil {
				return err
			}
			d.maintenanceYield()
		}
		if err := cp.clearCompactionJournal(); err != nil {
			return err
		}
	}
	// Shrink each tier's logical cursor to the packed live count.
	for _, width := range widths {
		tier := cp.hot[width]
		if tier == nil {
			continue
		}
		n := liveCount[width]
		if n < tier.cursor {
			tier.cursor = n
			tier.free = nil
			if err := tier.header(); err != nil {
				return err
			}
			if err := tier.Sync(); err != nil {
				return err
			}
		}
	}
	return cp.flushLocked(nil)
}

// CompactHistory reclaims MVCC history versions older than keepFrom. It clamps
// keepFrom to the injected SafeGCTs floor so active snapshots are never left
// without the versions they need.
func (d *DiskEngine) CompactHistory(keepFrom uint64) (uint64, error) {
	if d.MaintenancePaused() {
		return 0, nil
	}
	d.mu.RLock()
	safeGCTs := d.safeGCTs
	d.mu.RUnlock()
	if safeGCTs != nil {
		if safe := safeGCTs(); keepFrom > safe {
			keepFrom = safe
		}
	}
	if keepFrom == 0 {
		return 0, nil
	}
	cps, err := d.collectionSnapshot()
	if err != nil {
		return 0, err
	}
	var freed uint64
	for _, cp := range cps {
		cp.mu.Lock()
		if cp.closed || cp.history == nil {
			cp.mu.Unlock()
			continue
		}
		n, err := cp.history.CompactBefore(keepFrom)
		if err != nil {
			cp.mu.Unlock()
			return freed, err
		}
		freed += n
		if cp.history != nil {
			cp.manifest.HistoryStartVersion = cp.history.HistoryStartVersion()
		}
		if err := cp.flushLocked(nil); err != nil {
			cp.mu.Unlock()
			return freed, err
		}
		cp.mu.Unlock()
		d.maintenanceYield()
	}
	return freed, nil
}
