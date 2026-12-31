package timeseries

import (
	"context"
	"math/rand"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// RetentionPolicy is a retention configuration.
//
// Retention drops whole bucket documents whose max_time is older than
// now - ExpireAfterSecs (a cheap metadata-level delete: surviving buckets are
// neither rewritten nor re-encoded).
type RetentionPolicy struct {
	ExpireAfterSecs   uint64
	BucketGranularity string
}

// RetentionMetricsSnapshot reports retention job counters.
type RetentionMetricsSnapshot struct {
	Runs           uint64
	BucketsDropped uint64
	LastRunMS      int64
	LastDropped    uint64
	LastError      string
}

// RetentionJob drops expired buckets.
type RetentionJob struct {
	Policy RetentionPolicy
	Store  *BucketStore
	Now    func() int64
	// JitterFraction adds +/- jitter to the scheduler interval (0..1, default 0.1).
	JitterFraction float64
	// Rand is an optional deterministic RNG for jitter in tests.
	Rand *rand.Rand

	mu          sync.Mutex
	runs        uint64
	dropped     uint64
	lastRun     int64
	lastDropped uint64
	lastErr     string
}

// Run drops expired buckets at nowMS, returning the number of buckets dropped.
func (j *RetentionJob) Run(nowMS int64) (uint64, error) {
	if j == nil || j.Store == nil {
		return 0, core.Newf(core.KindValidation, "retention job requires a bucket store")
	}
	if j.Policy.ExpireAfterSecs == 0 {
		return 0, core.Newf(core.KindValidation, "retention policy requires expireAfterSeconds > 0")
	}
	secs := int64(j.Policy.ExpireAfterSecs)
	cutoff := nowMS - secs*1000
	dropped, err := j.Store.DropBefore(cutoff)
	j.mu.Lock()
	j.runs++
	j.lastRun = nowMS
	j.lastDropped = dropped
	j.dropped += dropped
	if err != nil {
		j.lastErr = err.Error()
	} else {
		j.lastErr = ""
	}
	j.mu.Unlock()
	return dropped, err
}

// Metrics returns a metrics snapshot.
func (j *RetentionJob) Metrics() RetentionMetricsSnapshot {
	if j == nil {
		return RetentionMetricsSnapshot{}
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return RetentionMetricsSnapshot{Runs: j.runs, BucketsDropped: j.dropped, LastRunMS: j.lastRun, LastDropped: j.lastDropped, LastError: j.lastErr}
}

// DropBefore removes buckets whose max_time < cutoffMS and returns how many
// buckets were dropped. Buckets are removed by metadata deletion; kept buckets
// and their compressed payloads are untouched.
func (b *BucketStore) DropBefore(cutoffMS int64) (uint64, error) {
	if b == nil {
		return 0, core.Newf(core.KindValidation, "nil bucket store")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.flushAllLocked()
	var dropped uint64
	for meta, s := range b.series {
		if s == nil {
			continue
		}
		windows := make([]int64, 0, len(s.windows))
		for _, window := range s.windows {
			list := s.buckets[window]
			kept := list[:0]
			for _, bk := range list {
				if bk.info.MaxTimeMS < cutoffMS {
					dropped++
					continue
				}
				kept = append(kept, bk)
			}
			if len(kept) == 0 {
				delete(s.buckets, window)
				continue
			}
			s.buckets[window] = append([]*bucket(nil), kept...)
			windows = append(windows, window)
		}
		if len(windows) == 0 {
			delete(b.series, meta)
		} else {
			s.windows = windows
		}
	}
	return dropped, nil
}

func (j *RetentionJob) jitter(interval time.Duration) time.Duration {
	if interval <= 0 {
		interval = time.Second
	}
	f := j.JitterFraction
	if f <= 0 {
		f = 0.1
	}
	if f > 1 {
		f = 1
	}
	var r float64
	if j.Rand != nil {
		r = j.Rand.Float64()
	} else {
		r = rand.Float64()
	}
	// Multiplier in [1-f, 1+f].
	mult := 1 + f*(2*r-1)
	return time.Duration(float64(interval) * mult)
}

// Start runs the retention job on a jittered interval until ctx is cancelled.
// The returned channel closes once the background scheduler exits.
func (j *RetentionJob) Start(ctx context.Context, interval time.Duration, onErr func(error)) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		timer := time.NewTimer(j.jitter(interval))
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				var now int64
				if j.Now != nil {
					now = j.Now()
				} else {
					now = time.Now().UnixMilli()
				}
				if _, err := j.Run(now); err != nil && onErr != nil {
					onErr(err)
				}
				timer.Reset(j.jitter(interval))
			}
		}
	}()
	return done
}
