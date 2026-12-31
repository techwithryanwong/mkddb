package storage

import (
	"context"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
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

// MaintenanceConfig tunes the scheduler.
type MaintenanceConfig struct {
	// Target is an optional maintenance target carried in config.
	Target MaintenanceTarget
	// Interval between automatic RunDue invocations in background mode.
	Interval time.Duration
	// ThrottleDelay is slept (or Gosched) between units of work to yield to readers.
	ThrottleDelay time.Duration
	// HistoryRetentionWatermark is the oldest version retention must keep
	// (0 = no extra retention beyond SafeGCTs).
	HistoryRetentionWatermark uint64
	// SafeGCTs supplies the oldest active snapshot timestamp (injected).
	SafeGCTs func() uint64
}

// MaintenanceMetrics reports cumulative work.
type MaintenanceMetrics struct {
	mu                sync.Mutex
	JobsRun           uint64
	VacuumedSlots     uint64
	Compactions       uint64
	HistoryBytesFreed uint64
	LastRunUnixMs     int64
}

func (m *MaintenanceMetrics) snapshot() MaintenanceMetrics {
	m.mu.Lock()
	defer m.mu.Unlock()
	return MaintenanceMetrics{
		JobsRun:           m.JobsRun,
		VacuumedSlots:     m.VacuumedSlots,
		Compactions:       m.Compactions,
		HistoryBytesFreed: m.HistoryBytesFreed,
		LastRunUnixMs:     m.LastRunUnixMs,
	}
}

// MaintenanceScheduler runs maintenance jobs with throttling and snapshot awareness.
type MaintenanceScheduler struct {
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
	return &MaintenanceScheduler{Target: target, Config: cfg}
}

// RunDue runs all due jobs once and returns the jobs executed.
func (s *MaintenanceScheduler) RunDue() ([]MaintenanceJob, error) {
	return s.RunDueContext(context.Background())
}

// RunDueContext runs due jobs honoring ctx cancellation.
func (s *MaintenanceScheduler) RunDueContext(ctx context.Context) ([]MaintenanceJob, error) {
	s.mu.Lock()
	if s.paused {
		s.paused = false
	}
	s.mu.Unlock()

	var ran []MaintenanceJob
	jobs := []MaintenanceJob{JobVacuumTombstones, JobCompactHot, JobCompactHistory}
	// start from resumable index
	s.mu.Lock()
	start := s.nextJob
	s.mu.Unlock()
	if start >= len(jobs) {
		start = 0
	}
	for i := 0; i < len(jobs); i++ {
		idx := (start + i) % len(jobs)
		job := jobs[idx]
		select {
		case <-ctx.Done():
			s.mu.Lock()
			s.nextJob = idx
			s.mu.Unlock()
			return ran, ctx.Err()
		default:
		}
		if err := s.runJob(ctx, job); err != nil {
			s.mu.Lock()
			s.nextJob = idx
			s.mu.Unlock()
			return ran, err
		}
		ran = append(ran, job)
		s.throttle()
	}
	s.mu.Lock()
	s.nextJob = 0
	s.mu.Unlock()
	return ran, nil
}

// RunOnce alias.
func (s *MaintenanceScheduler) RunOnce() ([]MaintenanceJob, error) { return s.RunDue() }

func (s *MaintenanceScheduler) runJob(ctx context.Context, job MaintenanceJob) error {
	switch job {
	case JobVacuumTombstones:
		if s.Target == nil {
			return nil
		}
		n, err := s.Target.VacuumTombstones()
		if err != nil {
			return err
		}
		s.metrics.mu.Lock()
		s.metrics.VacuumedSlots += uint64(n)
		s.metrics.mu.Unlock()
	case JobCompactHot:
		if s.Target == nil {
			return nil
		}
		if err := s.Target.CompactHot(); err != nil {
			return err
		}
		s.metrics.mu.Lock()
		s.metrics.Compactions++
		s.metrics.mu.Unlock()
	case JobCompactHistory:
		if s.Target == nil {
			return nil
		}
		safe := s.Config.SafeGCTs
		if s.SafeGCTs != nil {
			safe = s.SafeGCTs
		}
		if safe == nil {
			safe = func() uint64 { return 0 }
		}
		keepFrom := safe()
		if s.Config.HistoryRetentionWatermark > keepFrom {
			keepFrom = s.Config.HistoryRetentionWatermark
		}
		if gc := safe(); keepFrom < gc {
			keepFrom = gc
		}
		freed, err := s.Target.CompactHistory(keepFrom)
		if err != nil {
			return err
		}
		s.metrics.mu.Lock()
		s.metrics.HistoryBytesFreed += freed
		s.metrics.mu.Unlock()
	}
	s.metrics.mu.Lock()
	s.metrics.JobsRun++
	s.metrics.mu.Unlock()
	return nil
}

func (s *MaintenanceScheduler) throttle() {
	if s.Config.ThrottleDelay > 0 {
		time.Sleep(s.Config.ThrottleDelay)
	} else {
		// yield
		// use a tiny sleep to be safe
		time.Sleep(time.Millisecond)
	}
}

// Start launches a background loop.
func (s *MaintenanceScheduler) Start(ctx context.Context) {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return
	}
	s.running = true
	ctx2, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.mu.Unlock()
	go func() {
		ticker := time.NewTicker(s.Config.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx2.Done():
				return
			case <-ticker.C:
				_, _ = s.RunDueContext(ctx2)
			}
		}
	}()
}

// Stop halts the background loop.
func (s *MaintenanceScheduler) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
	s.running = false
}

// Pause marks scheduler paused (for crash simulation); RunDue resumes.
func (s *MaintenanceScheduler) Pause() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.paused = true
}

// Metrics returns a snapshot.
func (s *MaintenanceScheduler) Metrics() MaintenanceMetrics {
	return s.metrics.snapshot()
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
	keepFrom := uint64(0)
	if s.Config.SafeGCTs != nil {
		keepFrom = s.Config.SafeGCTs()
	}
	if s.Config.HistoryRetentionWatermark > keepFrom {
		keepFrom = s.Config.HistoryRetentionWatermark
	}
	_, err := s.Target.CompactHistory(keepFrom)
	return err
}

var _ = core.KindInternal
var _ = time.Second
var _ = sync.Mutex{}
