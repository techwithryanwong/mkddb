package server

import "context"

// Background job leadership and fencing (task M8-10, audit G11).
//
// Only the current leader (with a valid Raft term/lease fencing token) may run
// destructive jobs: TTL sweeps, compaction, vacuum, GC, tiering, index builds,
// retention, balancer migrations, purge cleanup. Jobs fence before every batch;
// a stale leader aborts before side effects. Secondary-only jobs (replication
// apply, checkpoint) are registered with leaderOnly=false.
// TODO(M8-10): implement scheduler, leases/fencing tokens, metrics, tests.

// Job is one background maintenance job.
type Job interface {
	Name() string
	RunOnce(ctx context.Context, fence FenceToken) error
}

// FenceToken proves leadership for a specific term.
type FenceToken struct {
	Term   uint64
	NodeID uint64
	Valid  bool
}

// JobScheduler tracks and runs registered jobs under a leadership fence.
type JobScheduler struct{}

// Register adds a job; leaderOnly jobs run only with a valid leader fence.
func (s *JobScheduler) Register(job Job, leaderOnly bool) {
	panic("TODO(M8-10): register background job")
}

// RunDue runs jobs whose schedule is due and whose fence is valid, returning
// the names of jobs run.
func (s *JobScheduler) RunDue(ctx context.Context, fence FenceToken) ([]string, error) {
	panic("TODO(M8-10): run due jobs with leadership fencing")
}
