package edge

import (
	"context"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
)

// SyncLoop is the client-side per-scope sync driver.
//
// Best-practice loop (docs/OFFLINE_SYNC.md §8): pull -> rebase pending local ops
// on top -> push -> apply per-op results -> advance checkpoint -> live stream.
// One loop runs per scope; a single-writer lock prevents concurrent loops from
// multiple tabs/instances writing the same outbox.
// TODO(M11): implement connectivity detection, debounce/batching of pushes,
// backoff+jitter, conflict callbacks, storage limits, background triggers.
type SyncLoop struct {
	Session SyncSession
	Queue   OfflineQueue
	Limits  core.SyncConfig
}

// RunOnce executes one pull/rebase/push/checkpoint cycle for the scope.
// TODO(M11): implement.
func (l *SyncLoop) RunOnce(ctx context.Context) error {
	panic("TODO(M11): sync loop run-once")
}
