package wal

import (
	"time"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
)

// BatchConfig tunes group commit batching.
type BatchConfig struct {
	MaxBatchRecords int
	MaxDelay        time.Duration
}

// DefaultBatchConfig returns sensible batching defaults.
func DefaultBatchConfig() BatchConfig {
	return BatchConfig{MaxBatchRecords: 256, MaxDelay: 2 * time.Millisecond}
}

// GroupCommitter coalesces concurrent commits behind a leader that writes once
// and fsyncs once per batch, then wakes all waiters.
//
// TODO(M1):
//   - commit queue with per-request completion channels
//   - leader/follower election (mutex + condvar, or a single dedicated worker
//     goroutine that drains the queue — simpler in Go and cache-friendly)
//   - Strict: batch of 1, fsync per commit; Balanced: wait up to MaxDelay or
//     MaxBatchRecords then one fsync; Fast: ack after write, background fsync ~10ms;
//     Ephemeral: no fsync
//   - commit order must match LSN assignment order (commit sequencer)
//   - metrics: batch size histogram, fsync latency, queue depth, commit latency
//
// Tests: c=1 vs c=64 throughput scaling, fsync-count assertion (<= batches, not
// per commit), p99 latency under load.
type GroupCommitter struct {
	Config BatchConfig
}

// NewGroupCommitter creates a committer. TODO(M1): start background worker(s).
func NewGroupCommitter(cfg BatchConfig) *GroupCommitter {
	return &GroupCommitter{Config: cfg}
}

// Commit enqueues a commit payload and blocks until it is durable per level.
func (g *GroupCommitter) Commit(payload []byte, level core.DurabilityLevel) (core.LSN, error) {
	panic("TODO(M1): group commit submit")
}

// Close drains and stops the committer.
func (g *GroupCommitter) Close() error { panic("TODO(M1): group commit close") }
