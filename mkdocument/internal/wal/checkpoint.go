package wal

import (
	"context"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Checkpoint identifies a persisted checkpoint position.
type Checkpoint struct {
	LSN core.LSN
}

// Checkpointable is implemented by storage: flush all state up to lsn to stable
// storage and report the last persisted checkpoint.
type Checkpointable interface {
	FlushUpTo(lsn core.LSN) error
	LastCheckpoint() Checkpoint
}

// WALSegmentDeleter is an optional interface implemented by storage (or a WAL
// wrapper) that removes sealed WAL segments covered by a durable checkpoint.
// The node-level *WAL satisfies it through DeleteThrough.
type WALSegmentDeleter interface {
	DeleteThrough(checkpoint core.LSN) error
}

// CheckpointTriggerState is an optional interface a starvation-aware storage
// can implement so the background coordinator can evaluate WAL-size and
// dirty-page thresholds. It is deliberately separate from Checkpointable so
// the core checkpoint contract stays minimal.
type CheckpointTriggerState interface {
	WALBytes() int64
	DirtyPages() int64
}

// CheckpointConfig configures background checkpoints. Zero values fall back to
// sensible defaults, so the zero Coordinator and zero config are usable.
type CheckpointConfig struct {
	// Interval between periodic checkpoint ticks (default 60s).
	Interval time.Duration
	// WALSizeThreshold forces a checkpoint when retained WAL bytes reach it
	// (default 64 MiB).
	WALSizeThreshold int64
	// DirtyPageThreshold forces a checkpoint when dirty pages reach it
	// (default 1024).
	DirtyPageThreshold int64
}

// DefaultCheckpointConfig returns sensible checkpoint defaults.
func DefaultCheckpointConfig() CheckpointConfig {
	return CheckpointConfig{
		Interval:           60 * time.Second,
		WALSizeThreshold:   64 * 1024 * 1024,
		DirtyPageThreshold: 1024,
	}
}

// CheckpointStage identifies a boundary in a checkpoint cycle for fault
// injection in crash tests. Production leaves FaultHook nil.
type CheckpointStage string

const (
	CheckpointBeforeFlush   CheckpointStage = "before_flush"
	CheckpointAfterFlush    CheckpointStage = "after_flush"
	CheckpointAfterManifest CheckpointStage = "after_manifest"
	CheckpointBeforeDelete  CheckpointStage = "before_delete"
	CheckpointAfterDelete   CheckpointStage = "after_delete"
)

// Coordinator runs checkpoint cycles in the safe order:
//
//  1. capture the target LSN (the caller supplies it to RunOnce, or Run reads
//     it from CurrentLSN / the attached WAL);
//  2. FlushUpTo(target): flush dirty pages -> fsync data -> persist the
//     manifest checkpoint_lsn atomically;
//  3. verify the storage reports a persisted checkpoint >= target;
//  4. delete only WAL segments whose max LSN <= the persisted checkpoint.
//
// A crash before step 2 completes leaves the old manifest checkpoint in place,
// so recovery replays from the old checkpoint. A crash during step 4 is safe
// because segments below the persisted checkpoint are redundant; a crash before
// deletion simply keeps more WAL than strictly required.
type Coordinator struct {
	Config  CheckpointConfig
	Storage Checkpointable
	WAL     *WAL
	Metrics core.Metrics

	// DeleteSegments overrides WAL segment deletion (defaults to WAL, then an
	// optional WALSegmentDeleter implemented by Storage).
	DeleteSegments func(checkpoint core.LSN) error
	// CurrentLSN supplies the target LSN for background Run cycles. When nil,
	// Run uses the attached WAL head, then Storage's checkpoint.
	CurrentLSN func() core.LSN
	// WALSize and DirtyPages optionally supply trigger values for Run. When
	// nil, Run uses the attached WAL and CheckpointTriggerState on Storage.
	WALSize    func() int64
	DirtyPages func() int64
	// FaultHook is invoked at each checkpoint boundary in tests. A non-nil
	// error aborts the cycle at that exact point.
	FaultHook func(CheckpointStage) error

	mu sync.Mutex
}

// NewCoordinator creates a coordinator bound to storage and (optionally) a WAL
// whose sealed segments are deleted after durable checkpoints.
func NewCoordinator(cfg CheckpointConfig, storage Checkpointable, w *WAL) *Coordinator {
	return &Coordinator{Config: cfg, Storage: storage, WAL: w}
}

func (c *Coordinator) config() CheckpointConfig {
	cfg := c.Config
	defaults := DefaultCheckpointConfig()
	if cfg.Interval <= 0 {
		cfg.Interval = defaults.Interval
	}
	if cfg.WALSizeThreshold <= 0 {
		cfg.WALSizeThreshold = defaults.WALSizeThreshold
	}
	if cfg.DirtyPageThreshold <= 0 {
		cfg.DirtyPageThreshold = defaults.DirtyPageThreshold
	}
	return cfg
}

func (c *Coordinator) fault(stage CheckpointStage) error {
	if c.FaultHook == nil {
		return nil
	}
	if err := c.FaultHook(stage); err != nil {
		if _, ok := err.(*core.Error); ok {
			return err
		}
		return core.Wrap(core.KindIO, err, "checkpoint fault at %s", stage)
	}
	return nil
}

func (c *Coordinator) recordDuration(start time.Time) {
	if c.Metrics != nil {
		c.Metrics.HistogramRecord("wal_checkpoint_duration_seconds", nil, time.Since(start).Seconds())
	}
}

// RunOnce executes one checkpoint cycle against storage targeting target LSN.
// Concurrent calls are serialized. If target is at or below the already
// persisted checkpoint, no I/O is performed and the persisted checkpoint is
// returned. On FlushUpTo failure or a failed manifest confirmation, WAL
// segments are never deleted.
func (c *Coordinator) RunOnce(storage Checkpointable, target core.LSN) (Checkpoint, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.runOnceLocked(storage, target)
}

func (c *Coordinator) runOnceLocked(storage Checkpointable, target core.LSN) (Checkpoint, error) {
	start := time.Now()
	if storage == nil {
		return Checkpoint{}, core.Newf(core.KindValidation, "checkpoint coordinator requires storage")
	}
	last := storage.LastCheckpoint()
	if target == 0 {
		// No LSN supplied: keep the current checkpoint (no-op).
		return last, nil
	}
	if target <= last.LSN {
		return last, nil
	}

	if err := c.fault(CheckpointBeforeFlush); err != nil {
		c.countFailure(err)
		return last, err
	}
	if err := storage.FlushUpTo(target); err != nil {
		c.countFailure(err)
		return last, err
	}
	if err := c.fault(CheckpointAfterFlush); err != nil {
		c.countFailure(err)
		return storage.LastCheckpoint(), err
	}
	persisted := storage.LastCheckpoint()
	if persisted.LSN < target {
		err := core.Newf(core.KindIO, "checkpoint manifest did not persist target LSN %d (last %d)", target, persisted.LSN)
		c.countFailure(err)
		return persisted, err
	}
	if err := c.fault(CheckpointAfterManifest); err != nil {
		c.countFailure(err)
		return persisted, err
	}

	// Only now that the manifest checkpoint is durable may old WAL segments be
	// removed. DeleteThrough uses segment max LSN <= checkpoint, so records at
	// or above the checkpoint remain replayable.
	if err := c.fault(CheckpointBeforeDelete); err != nil {
		c.countFailure(err)
		return persisted, err
	}
	if err := c.deleteThrough(storage, persisted.LSN); err != nil {
		c.countFailure(err)
		return persisted, err
	}
	if err := c.fault(CheckpointAfterDelete); err != nil {
		c.countFailure(err)
		return persisted, err
	}

	if c.Metrics != nil {
		c.Metrics.CounterAdd("wal_checkpoint_total", []core.Label{{Key: "result", Value: "ok"}}, 1)
		c.Metrics.GaugeSet("wal_checkpoint_lsn", nil, int64(persisted.LSN))
		c.recordDuration(start)
	}
	return persisted, nil
}

func (c *Coordinator) countFailure(err error) {
	_ = err
	if c.Metrics != nil {
		c.Metrics.CounterAdd("wal_checkpoint_total", []core.Label{{Key: "result", Value: "error"}}, 1)
	}
}

func (c *Coordinator) deleteThrough(storage Checkpointable, lsn core.LSN) error {
	deleteFn := c.DeleteSegments
	if deleteFn == nil && c.WAL != nil {
		deleteFn = c.WAL.DeleteThrough
	}
	if deleteFn == nil {
		if d, ok := storage.(WALSegmentDeleter); ok {
			deleteFn = d.DeleteThrough
		}
	}
	if deleteFn == nil {
		return nil
	}
	if err := deleteFn(lsn); err != nil {
		if _, ok := err.(*core.Error); ok {
			return err
		}
		return core.Wrap(core.KindIO, err, "delete WAL segments through %d", lsn)
	}
	return nil
}

// Run drives background checkpoints until ctx is cancelled or a checkpoint
// cycle fails. A cycle triggers on the configured interval, or on a poll tick
// when retained WAL bytes or dirty pages reach their thresholds.
func (c *Coordinator) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.Storage == nil {
		return core.Newf(core.KindValidation, "checkpoint coordinator requires storage")
	}
	cfg := c.config()
	poll := cfg.Interval
	if poll > 100*time.Millisecond {
		poll = 100 * time.Millisecond
	}
	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	lastRun := time.Now()
	for {
		select {
		case <-ctx.Done():
			return nil
		case now := <-ticker.C:
			if !c.shouldCheckpoint(c.Storage, cfg, now.Sub(lastRun)) {
				continue
			}
			target := c.targetLSN(c.Storage)
			if target == 0 {
				lastRun = now
				continue
			}
			if _, err := c.RunOnce(c.Storage, target); err != nil {
				return err
			}
			lastRun = time.Now()
		}
	}
}

func (c *Coordinator) shouldCheckpoint(storage Checkpointable, cfg CheckpointConfig, elapsed time.Duration) bool {
	walBytes := int64(0)
	dirty := int64(0)
	if c.WALSize != nil {
		walBytes = c.WALSize()
	} else if c.WAL != nil {
		walBytes = c.WAL.SizeBytes()
	} else if s, ok := storage.(CheckpointTriggerState); ok {
		walBytes = s.WALBytes()
	}
	if c.DirtyPages != nil {
		dirty = c.DirtyPages()
	} else if s, ok := storage.(CheckpointTriggerState); ok {
		dirty = s.DirtyPages()
	}
	if c.Metrics != nil {
		c.Metrics.GaugeSet("wal_size_bytes", nil, walBytes)
		c.Metrics.GaugeSet("wal_dirty_pages", nil, dirty)
	}
	if walBytes > 0 && cfg.WALSizeThreshold > 0 && walBytes >= cfg.WALSizeThreshold {
		return true
	}
	if dirty > 0 && cfg.DirtyPageThreshold > 0 && dirty >= cfg.DirtyPageThreshold {
		return true
	}
	return elapsed >= cfg.Interval
}

func (c *Coordinator) targetLSN(storage Checkpointable) core.LSN {
	if c.CurrentLSN != nil {
		return c.CurrentLSN()
	}
	if c.WAL != nil {
		if lsn := c.WAL.LastLSN(); lsn != 0 {
			return lsn
		}
	}
	return storage.LastCheckpoint().LSN
}

// LastLSN returns the highest LSN visible through the node-level WAL, or zero
// when the WAL has no records.
func (w *WAL) LastLSN() core.LSN {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.active != nil {
		if w.active.nextLSN == 0 {
			return 0
		}
		return w.active.nextLSN - 1
	}
	if len(w.segments) > 0 {
		return w.segments[len(w.segments)-1].LastLSN
	}
	return 0
}

// SizeBytes returns the total on-disk bytes of the currently tracked segments.
func (w *WAL) SizeBytes() int64 {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	var total int64
	for _, s := range w.segments {
		total += s.Size
	}
	return total
}
