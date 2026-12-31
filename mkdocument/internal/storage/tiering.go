package storage

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Heat-based tiering between hot / warm / cold.
//
// Heat is a decayed access count plus recency weighted by document size. Access
// tracking updates a fixed-size per-document slot in place (no per-access
// allocation; the slice grows geometrically only when new DocIDs appear).
// Placement uses hysteresis (PromoteHeat > DemoteHeat) and an optional minimum
// dwell time so steady heat does not oscillate between tiers.

// TierPolicy configures placement thresholds. Zero fields fall back to
// DefaultTierPolicy values (unless the whole policy is zero).
type TierPolicy struct {
	HotMaxBytes    int
	PromoteHeat    float64
	DemoteHeat     float64
	ColdAfterReads uint64
	// Additions (M10-04):
	WarmMaxBytes int
	ColdAfterMS  int64
	MinDwellMS   int64
}

// DefaultTierPolicy returns default thresholds.
func DefaultTierPolicy() TierPolicy {
	return TierPolicy{
		HotMaxBytes:    16 * 1024,
		PromoteHeat:    0.7,
		DemoteHeat:     0.2,
		ColdAfterReads: 2,
		WarmMaxBytes:   256 * 1024,
		ColdAfterMS:    24 * 3600 * 1000,
		MinDwellMS:     1000,
	}
}

func (p TierPolicy) normalized() TierPolicy {
	d := DefaultTierPolicy()
	if p.HotMaxBytes <= 0 {
		p.HotMaxBytes = d.HotMaxBytes
	}
	if p.WarmMaxBytes <= 0 {
		p.WarmMaxBytes = d.WarmMaxBytes
		if p.WarmMaxBytes < p.HotMaxBytes*2 {
			p.WarmMaxBytes = p.HotMaxBytes * 2
		}
	}
	if p.PromoteHeat <= 0 {
		p.PromoteHeat = d.PromoteHeat
	}
	if p.DemoteHeat <= 0 {
		p.DemoteHeat = d.DemoteHeat
	}
	if p.DemoteHeat >= p.PromoteHeat {
		// Keep a hysteresis band; if explicitly inverted, shrink the demote
		// threshold to preserve a stable band.
		p.DemoteHeat = p.PromoteHeat / 2
	}
	if p.ColdAfterReads == 0 {
		p.ColdAfterReads = d.ColdAfterReads
	}
	if p.ColdAfterMS <= 0 {
		p.ColdAfterMS = d.ColdAfterMS
	}
	if p.MinDwellMS < 0 {
		p.MinDwellMS = 0
	}
	return p
}

// Decide returns the placement target for a document and whether it should
// migrate. It enforces hysteresis: a document in the band
// [DemoteHeat, PromoteHeat) stays in its current tier.
func (p TierPolicy) Decide(current Tier, size int, heat float64, reads uint64, lastAccessMS, nowMS, lastMigrateMS int64) (Tier, bool) {
	p = p.normalized()
	if lastMigrateMS > 0 && nowMS-lastMigrateMS < p.MinDwellMS {
		return current, false
	}
	if size > p.WarmMaxBytes {
		if current == TierCold {
			return current, false
		}
		return TierCold, true
	}
	idleCold := lastAccessMS > 0 && p.ColdAfterMS > 0 && nowMS-lastAccessMS >= p.ColdAfterMS
	switch current {
	case TierHot:
		if size > p.HotMaxBytes {
			return TierWarm, true
		}
		if heat < p.DemoteHeat {
			if reads < p.ColdAfterReads && idleCold {
				return TierCold, true
			}
			return TierWarm, true
		}
		return current, false
	case TierWarm:
		if reads < p.ColdAfterReads && idleCold && heat < p.DemoteHeat {
			return TierCold, true
		}
		if size <= p.HotMaxBytes && heat >= p.PromoteHeat {
			return TierHot, true
		}
		return current, false
	case TierCold:
		if heat >= p.PromoteHeat {
			if size <= p.HotMaxBytes {
				return TierHot, true
			}
			if size <= p.WarmMaxBytes {
				return TierWarm, true
			}
		}
		return current, false
	default:
		if heat >= p.PromoteHeat && size <= p.HotMaxBytes {
			return TierHot, true
		}
		if size <= p.WarmMaxBytes {
			return TierWarm, true
		}
		return TierCold, true
	}
}

type heatEntry struct {
	seen          bool
	count         float64 // decayed-at-last-update access weight
	reads         uint64
	size          int64
	lastAccessMS  int64
	lastMigrateMS int64
}

// HeatTracker stores per-document heat without allocating per access.
type HeatTracker struct {
	mu          sync.Mutex
	halfLifeMS  float64
	entries     []heatEntry
	allocations uint64
}

// NewHeatTracker creates a tracker with the given half-life in seconds
// (<=0 defaults to 60s).
func NewHeatTracker(halfLifeSecs float64) *HeatTracker {
	if halfLifeSecs <= 0 {
		halfLifeSecs = 60
	}
	return &HeatTracker{halfLifeMS: halfLifeSecs * 1000}
}

func (h *HeatTracker) ensureLocked(id core.DocID) *heatEntry {
	idx := int(id)
	if idx <= 0 {
		idx = 1
	}
	if idx >= len(h.entries) {
		newLen := len(h.entries) * 2
		if newLen <= idx {
			newLen = idx + 1
		}
		if newLen < 16 {
			newLen = 16
		}
		grown := make([]heatEntry, newLen)
		copy(grown, h.entries)
		h.entries = grown
		h.allocations++
	}
	return &h.entries[idx]
}

func (h *HeatTracker) decayLocked(e *heatEntry, nowMS int64) float64 {
	if !e.seen {
		return 0
	}
	dt := float64(nowMS - e.lastAccessMS)
	if dt < 0 {
		dt = 0
	}
	return math.Exp(-math.Ln2 * dt / h.halfLifeMS)
}

// RecordAccess records a read or write access with an arbitrary weight.
func (h *HeatTracker) RecordAccess(docID core.DocID, size int, nowMS int64, weight float64) {
	if h == nil || docID == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	e := h.ensureLocked(docID)
	decay := h.decayLocked(e, nowMS)
	e.count = e.count*decay + weight
	e.lastAccessMS = nowMS
	e.size = int64(size)
	e.seen = true
	if weight > 0 {
		e.reads++
	}
}

// RecordRead records an access with weight 1.
func (h *HeatTracker) RecordRead(docID core.DocID, size int, nowMS int64) {
	h.RecordAccess(docID, size, nowMS, 1)
}

// RecordWrite records a write access (lower weight than a read).
func (h *HeatTracker) RecordWrite(docID core.DocID, size int, nowMS int64) {
	h.RecordAccess(docID, size, nowMS, 0.5)
}

func sizeWeight(size int64) float64 {
	if size <= 0 {
		return 1
	}
	return 1.0 / (1.0 + math.Log2(1.0+float64(size)/8192.0))
}

// Heat returns the current heat score (decayed access count + recency weighted
// by document size).
func (h *HeatTracker) Heat(docID core.DocID, nowMS int64) float64 {
	if h == nil || docID == 0 {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	idx := int(docID)
	if idx <= 0 || idx >= len(h.entries) {
		return 0
	}
	e := &h.entries[idx]
	if !e.seen {
		return 0
	}
	decay := h.decayLocked(e, nowMS)
	decayedCount := e.count * decay
	recency := decay
	return (decayedCount + recency) * sizeWeight(e.size)
}

// Reads returns the access count recorded for docID.
func (h *HeatTracker) Reads(docID core.DocID) uint64 {
	if h == nil || docID == 0 {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	idx := int(docID)
	if idx <= 0 || idx >= len(h.entries) {
		return 0
	}
	return h.entries[idx].reads
}

// LastAccessMS returns the last access time (0 when unseen).
func (h *HeatTracker) LastAccessMS(docID core.DocID) int64 {
	if h == nil || docID == 0 {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	idx := int(docID)
	if idx <= 0 || idx >= len(h.entries) {
		return 0
	}
	return h.entries[idx].lastAccessMS
}

// LastMigrationMS returns the time of the last migration for docID.
func (h *HeatTracker) LastMigrationMS(docID core.DocID) int64 {
	if h == nil || docID == 0 {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	idx := int(docID)
	if idx <= 0 || idx >= len(h.entries) {
		return 0
	}
	return h.entries[idx].lastMigrateMS
}

// MarkMigrated records the migration time and resets the per-epoch read count
// used for the ColdAfterReads placement check.
func (h *HeatTracker) MarkMigrated(docID core.DocID, nowMS int64) {
	if h == nil || docID == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	e := h.ensureLocked(docID)
	e.lastMigrateMS = nowMS
	e.reads = 0
}

// Forget drops all heat state for docID.
func (h *HeatTracker) Forget(docID core.DocID) {
	if h == nil || docID == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	idx := int(docID)
	if idx > 0 && idx < len(h.entries) {
		h.entries[idx] = heatEntry{}
	}
}

// HeapAllocations returns how many times the entry slice was grown (used to
// verify no per-access allocation).
func (h *HeatTracker) HeapAllocations() uint64 {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.allocations
}

// Len returns the number of tracked slots.
func (h *HeatTracker) Len() int {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.entries)
}

// --- tier migration ---

// MigrationRecord describes one completed tier migration.
type MigrationRecord struct {
	Collection string
	DocID      core.DocID
	From       Tier
	To         Tier
	Version    uint64
	Size       int
	AtMS       int64
}

// TierMigrator is implemented by stores that relocate a document to a target
// tier while preserving its DocID and MVCC history.
type TierMigrator interface {
	MigrateDocTier(coll string, id core.DocID, target Tier, version uint64) error
}

// TieringMetricsSnapshot is a snapshot of tiering job counters.
type TieringMetricsSnapshot struct {
	Scanned       uint64
	Migrated      uint64
	Errors        uint64
	BytesMigrated uint64
	ByTarget      map[Tier]uint64
}

// TieringJob runs bounded re-tiering batches.
type TieringJob struct {
	Policy        TierPolicy
	Collection    string
	Store         DocStore
	Heat          *HeatTracker
	Now           func() int64
	BatchSize     int
	MaxBatchBytes int64
	// SnapshotPin reports whether a document is pinned by an active snapshot
	// (pinned documents are skipped for this pass).
	SnapshotPin func(docID core.DocID) bool
	// OnMigrate is the WAL/quorum commit hook invoked after relocation.
	OnMigrate func(MigrationRecord) error

	mu            sync.Mutex
	cursor        core.DocID
	scanned       uint64
	migrated      uint64
	errs          uint64
	bytesMigrated uint64
	byTarget      map[Tier]uint64
}

var errTierBatchFull = errors.New("tier batch full")

func (t *TieringJob) nowMS() int64 {
	if t.Now != nil {
		return t.Now()
	}
	return time.Now().UnixMilli()
}

// RunBatch performs one bounded batch of re-tiering decisions and returns when
// the batch is full or the collection scan completes. Progress is cursor-based:
// a scan completing resets the cursor so the next batch starts a new pass.
func (t *TieringJob) RunBatch() error {
	if t == nil || t.Store == nil {
		return core.Newf(core.KindValidation, "tiering job requires a store")
	}
	if t.Collection == "" {
		return core.Newf(core.KindValidation, "tiering job requires a collection")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	policy := t.Policy.normalized()
	now := t.nowMS()
	if t.Heat == nil {
		t.Heat = NewHeatTracker(60)
	}
	if t.byTarget == nil {
		t.byTarget = make(map[Tier]uint64)
	}
	batchSize := t.BatchSize
	if batchSize <= 0 {
		batchSize = 64
	}
	maxBytes := t.MaxBatchBytes
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	cursor := t.cursor
	scanned := 0
	batchBytes := int64(0)
	completed := true
	var hookErr error
	scanErr := t.Store.ScanDocs(t.Collection, SnapshotTS(math.MaxUint64), func(rec DocRecord) error {
		if rec.DocID <= cursor {
			return nil
		}
		if rec.Deleted {
			cursor = rec.DocID
			return nil
		}
		if scanned >= batchSize || (scanned > 0 && batchBytes+int64(len(rec.Bytes)) > maxBytes) {
			completed = false
			return errTierBatchFull
		}
		cursor = rec.DocID
		scanned++
		batchBytes += int64(len(rec.Bytes))
		t.scanned++
		if t.SnapshotPin != nil && t.SnapshotPin(rec.DocID) {
			return nil
		}
		loc, ok, err := t.Store.DocLocator(t.Collection, rec.DocID)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		size := len(rec.Bytes)
		reads := t.Heat.Reads(rec.DocID)
		last := t.Heat.LastAccessMS(rec.DocID)
		lastMig := t.Heat.LastMigrationMS(rec.DocID)
		heat := t.Heat.Heat(rec.DocID, now)
		target, migrate := policy.Decide(loc.Tier, size, heat, reads, last, now, lastMig)
		if !migrate || target == loc.Tier {
			return nil
		}
		mig, ok := t.Store.(TierMigrator)
		if !ok {
			t.errs++
			return core.Newf(core.KindUnsupported, "store does not implement tier migration")
		}
		migErr := mig.MigrateDocTier(t.Collection, rec.DocID, target, rec.Version)
		if migErr != nil {
			t.errs++
			if core.IsKind(migErr, core.KindUnsupported) || core.IsKind(migErr, core.KindNotFound) {
				return migErr
			}
			return migErr
		}
		if t.OnMigrate != nil {
			if err := t.OnMigrate(MigrationRecord{
				Collection: t.Collection, DocID: rec.DocID, From: loc.Tier, To: target,
				Version: rec.Version, Size: size, AtMS: now,
			}); err != nil {
				t.errs++
				hookErr = err
				// Cursor has advanced past this (already-relocated) doc so the
				// next RunBatch resumes after it.
				completed = false
				return errTierBatchFull
			}
		}
		t.Heat.MarkMigrated(rec.DocID, now)
		t.migrated++
		t.bytesMigrated += uint64(size)
		t.byTarget[target]++
		return nil
	})
	if hookErr != nil {
		t.cursor = cursor
		return hookErr
	}
	if scanErr != nil && !errors.Is(scanErr, errTierBatchFull) {
		t.cursor = cursor
		return scanErr
	}
	t.cursor = cursor
	if completed {
		t.cursor = 0
	}
	return nil
}

// Metrics returns a snapshot of the job's counters.
func (t *TieringJob) Metrics() TieringMetricsSnapshot {
	if t == nil {
		return TieringMetricsSnapshot{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	bt := make(map[Tier]uint64, len(t.byTarget))
	for k, v := range t.byTarget {
		bt[k] = v
	}
	return TieringMetricsSnapshot{
		Scanned: t.scanned, Migrated: t.migrated, Errors: t.errs,
		BytesMigrated: t.bytesMigrated, ByTarget: bt,
	}
}

// Start runs RunBatch on an interval until ctx is cancelled; the returned
// channel closes when the scheduler stops (scheduler integration hook).
func (t *TieringJob) Start(ctx context.Context, interval time.Duration, onErr func(error)) <-chan struct{} {
	if interval <= 0 {
		interval = time.Second
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := t.RunBatch(); err != nil && onErr != nil {
					onErr(err)
				}
			}
		}
	}()
	return done
}

// --- DiskEngine hot/warm tier migration ---

// MigrateDocTier relocates a live document between the hot and warm tiers
// without changing its DocID or version, preserving MVCC snapshot visibility.
// The locator update is atomic and synced; a crash before the locator publish
// leaves the old copy valid, and a crash after it leaves the new copy valid.
func (d *DiskEngine) MigrateDocTier(coll string, id core.DocID, target Tier, version uint64) error {
	cp, err := d.getCollection(coll)
	if err != nil {
		return err
	}
	if id == 0 {
		return core.Newf(core.KindValidation, "DocID must be >= 1").WithCollection(coll)
	}
	if target == TierCold {
		return core.Newf(core.KindUnsupported, "cold tier migration is not available on DiskEngine").WithCollection(coll)
	}
	cp.mu.Lock()
	defer cp.mu.Unlock()
	if cp.closed {
		return core.Newf(core.KindNotFound, "collection %q is closed", coll).WithCollection(coll)
	}
	latest, ok, err := d.getDocLocked(cp, id, SnapshotTS(math.MaxUint64))
	if err != nil {
		return err
	}
	if !ok || latest.Deleted {
		return core.Newf(core.KindNotFound, "collection %q document %d not found", coll, id).WithCollection(coll)
	}
	if version != 0 && latest.Version != version {
		return core.Newf(core.KindConflict, "collection %q document %d changed version", coll, id).WithCollection(coll)
	}
	loc, ok, err := cp.locator.Lookup(id)
	if err != nil {
		return err
	}
	if !ok {
		return core.Newf(core.KindNotFound, "collection %q document %d has no locator", coll, id).WithCollection(coll)
	}
	if loc.Tier == target {
		return nil
	}
	release, err := d.reserve(int64(len(latest.Bytes)) + 2*PageSize + HistoryHeaderSize)
	if err != nil {
		return err
	}
	defer release()

	switch target {
	case TierWarm:
		if err := cp.openWarmLocked(); err != nil {
			return err
		}
		meta, err := cp.warm.WriteBlock([]SlotDoc{{Slot: SlotID(id), Bytes: latest.Bytes}})
		if err != nil {
			return err
		}
		file, err := d.vfs.Open(cp.warmVersionPath(meta.BlockID), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return MapStorageError(err)
		}
		var stamp [12]byte
		putU64LE(stamp[:8], latest.Version)
		putU32LE(stamp[8:], Checksum(stamp[:8]))
		if err := warmWrite(file, stamp[:], 0); err != nil {
			_ = file.Close()
			return err
		}
		if err := file.Sync(); err != nil {
			_ = file.Close()
			return MapStorageError(err)
		}
		if err := file.Close(); err != nil {
			return MapStorageError(err)
		}
		if err := d.vfs.SyncDir(filepath.Join(cp.dir, "warm")); err != nil {
			return MapStorageError(err)
		}
		if err := cp.locator.Put(id, Locator{Tier: TierWarm, Slot: meta.BlockID}); err != nil {
			return err
		}
		if err := cp.locator.Sync(); err != nil {
			return err
		}
		if loc.Tier == TierHot {
			if tier := cp.hot[loc.ClassBytes]; tier != nil {
				_, _ = tier.DeleteSlot(loc.Slot)
			}
		}
		return nil

	case TierHot:
		class, fits := SizeClassForLen(len(latest.Bytes))
		if !fits {
			return core.Newf(core.KindValidation, "document size %d exceeds hot tier max class", len(latest.Bytes)).WithCollection(coll)
		}
		tier, err := d.hotTierLocked(cp, class.Width, true)
		if err != nil {
			return err
		}
		slot, err := tier.WriteSlotWithHeader(nil, SlotHeader{Status: SlotLive, Version: latest.Version}, latest.Bytes)
		if err != nil {
			return err
		}
		if err := tier.Sync(); err != nil {
			return err
		}
		if err := cp.locator.Put(id, Locator{Tier: TierHot, ClassBytes: class.Width, Slot: slot}); err != nil {
			return err
		}
		if err := cp.locator.Sync(); err != nil {
			return err
		}
		return nil
	default:
		return core.Newf(core.KindUnsupported, "unsupported tier migration target %d", target)
	}
}

func putU64LE(b []byte, v uint64) {
	for i := 0; i < 8; i++ {
		b[i] = byte(v >> (8 * i))
	}
}

func putU32LE(b []byte, v uint32) {
	for i := 0; i < 4; i++ {
		b[i] = byte(v >> (8 * i))
	}
}

var _ TierMigrator = (*DiskEngine)(nil)
