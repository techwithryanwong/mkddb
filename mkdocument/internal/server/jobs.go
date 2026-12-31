package server

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/repl"
)

// Background job leadership and fencing (task M8-10, audit G11).
//
// Only the current leader (with a valid Raft term/leader-lease fencing token)
// may run destructive jobs: TTL sweeps, compaction, vacuum, GC, tiering, index
// builds, retention, balancer migrations, purge cleanup. Jobs fence before every
// batch via FenceToken.Check; a stale leader aborts before side effects.
// Role-aware scheduling separates primary-only jobs (TTL/GC/compaction) from
// secondary-only jobs (replication apply, checkpoint); a secondary node never
// runs leader-only destructive work.

// JobNodeRole is the node's role for a fence token.
type JobNodeRole uint8

const (
	NodeRolePrimary JobNodeRole = iota
	NodeRoleSecondary
)

func (r JobNodeRole) String() string {
	if r == NodeRoleSecondary {
		return "secondary"
	}
	return "primary"
}

// JobRole classifies where a registered job may run.
type JobRole uint8

const (
	// JobRoleAny may run on either primary or secondary nodes.
	JobRoleAny JobRole = iota
	// JobRoleLeaderOnly runs only while the node holds a valid leader fence.
	JobRoleLeaderOnly
	// JobRoleSecondaryOnly runs only on secondary nodes (e.g. apply/checkpoint).
	JobRoleSecondaryOnly
)

func (r JobRole) String() string {
	switch r {
	case JobRoleLeaderOnly:
		return "leader-only"
	case JobRoleSecondaryOnly:
		return "secondary-only"
	default:
		return "any"
	}
}

// Job is one background maintenance job.
type Job interface {
	Name() string
	RunOnce(ctx context.Context, fence FenceToken) error
}

// FenceToken proves leadership (or node role) for a specific term.
type FenceToken struct {
	Term   uint64
	NodeID uint64
	Valid  bool
	// Role distinguishes primary leader tokens from secondary tokens.
	// The zero value is NodeRolePrimary.
	Role JobNodeRole
	// LeaseUntil optionally bounds the leader lease validity; zero means the
	// token is term-scoped only.
	LeaseUntil time.Time
	// guard is attached by the scheduler so Check can detect leadership changes
	// and lease expiry while a job is in flight.
	guard *fenceGuard
}

// Check verifies that the token is still the current valid fence. Jobs must
// call it before each destructive batch and abort immediately on error.
func (t FenceToken) Check() error {
	if t.guard != nil {
		return t.guard.check(t)
	}
	if t.Role == NodeRoleSecondary {
		if t.Valid {
			return staleLeader("secondary fence token must not hold a leader lease")
		}
		return nil
	}
	if !t.Valid {
		return staleLeader("no valid leader fence")
	}
	if !t.LeaseUntil.IsZero() && !time.Now().Before(t.LeaseUntil) {
		return staleLeader("leader lease expired")
	}
	return nil
}

func staleLeader(msg string) error {
	return &core.Error{
		Kind: core.KindConflict,
		Msg:  "stale leader: " + msg,
		Details: map[string]string{
			"reason": "stale_leader",
		},
	}
}

// IsStaleLeader reports whether err is a stale-leader/expired-lease error.
func IsStaleLeader(err error) bool {
	ce, ok := core.AsError(err)
	return ok && ce.Details != nil && ce.Details["reason"] == "stale_leader"
}

type fenceGuard struct {
	mu    sync.Mutex
	token FenceToken
	set   bool
	now   func() time.Time
}

func newFenceGuard(now func() time.Time) *fenceGuard {
	if now == nil {
		now = time.Now
	}
	return &fenceGuard{now: now}
}

func stripGuard(t FenceToken) FenceToken {
	t.guard = nil
	return t
}

// update unconditionally replaces the current leadership fence.
func (g *fenceGuard) update(t FenceToken) {
	t = stripGuard(t)
	g.mu.Lock()
	g.token = t
	g.set = true
	g.mu.Unlock()
}

// observe advances the fence only for the same node or a newer term, so an
// older leader's stale tick can never re-establish itself.
func (g *fenceGuard) observe(t FenceToken) {
	t = stripGuard(t)
	g.mu.Lock()
	cur := g.token
	if !g.set || t.Term > cur.Term || (t.Term == cur.Term && t.NodeID == cur.NodeID) {
		g.token = t
		g.set = true
	}
	g.mu.Unlock()
}

func (g *fenceGuard) current() (FenceToken, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.token, g.set
}

func (g *fenceGuard) check(t FenceToken) error {
	g.mu.Lock()
	cur, set := g.token, g.set
	now := g.now()
	g.mu.Unlock()
	if !set {
		return staleLeader("no current leadership fence")
	}
	if cur.Term != t.Term || cur.NodeID != t.NodeID || cur.Role != t.Role || cur.Valid != t.Valid {
		return staleLeader("leadership changed")
	}
	if t.Role == NodeRoleSecondary {
		if t.Valid || cur.Valid {
			return staleLeader("secondary fence token holds leader lease")
		}
		return nil
	}
	if !t.Valid || !cur.Valid {
		return staleLeader("node is no longer leader")
	}
	deadline := t.LeaseUntil
	if cur.LeaseUntil.After(deadline) {
		deadline = cur.LeaseUntil
	}
	if !deadline.IsZero() && !now.Before(deadline) {
		return staleLeader("leader lease expired")
	}
	return nil
}

// JobSpec registers a job with scheduling and role constraints.
type JobSpec struct {
	Job      Job
	Role     JobRole
	Interval time.Duration // 0 = run on every RunDue tick
	Timeout  time.Duration // 0 = scheduler DefaultTimeout (0 = no timeout)
}

// JobSchedulerConfig configures a JobScheduler.
type JobSchedulerConfig struct {
	// Now overrides the clock (deterministic simulation tests).
	Now func() time.Time
	// DefaultTimeout bounds each job run when JobSpec.Timeout is zero.
	DefaultTimeout time.Duration
}

// JobStat reports per-job metrics.
type JobStat struct {
	Name           string
	Role           JobRole
	Interval       time.Duration
	Runs           uint64
	Failures       uint64
	Skipped        uint64
	LastSuccess    time.Time
	LastAttempt    time.Time
	LastDuration   time.Duration
	LastError      string
	LastSkipReason string
	NextDue        time.Time
}

// SchedulerMetrics reports aggregate scheduler counters.
type SchedulerMetrics struct {
	Jobs          int
	Runs          int64
	Failures      int64
	Skipped       int64
	StaleAborts   int64
	SecondaryRuns int64
}

type scheduledJob struct {
	spec           JobSpec
	nextDue        time.Time
	runs           uint64
	failures       uint64
	skipped        uint64
	lastSuccess    time.Time
	lastAttempt    time.Time
	lastDuration   time.Duration
	lastError      string
	lastSkipReason string
}

// JobScheduler tracks and runs registered jobs under a leadership fence.
type JobScheduler struct {
	cfg   JobSchedulerConfig
	guard *fenceGuard

	mu    sync.RWMutex
	jobs  map[string]*scheduledJob
	runMu sync.Mutex

	totalRuns     atomic.Int64
	totalFailures atomic.Int64
	totalSkipped  atomic.Int64
	staleAborts   atomic.Int64
	secondaryRuns atomic.Int64
}

// NewJobScheduler creates a scheduler with cfg.
func NewJobScheduler(cfg JobSchedulerConfig) *JobScheduler {
	s := &JobScheduler{cfg: cfg}
	s.ensure()
	return s
}

func (s *JobScheduler) ensure() {
	if s.jobs == nil {
		s.jobs = make(map[string]*scheduledJob)
	}
	if s.guard == nil {
		s.guard = newFenceGuard(s.now)
	} else if s.guard.now == nil {
		s.guard.now = s.now
	}
}

func (s *JobScheduler) now() time.Time {
	if s.cfg.Now != nil {
		return s.cfg.Now()
	}
	return time.Now()
}

// Register adds a job; leaderOnly jobs run only with a valid leader fence.
// Non-leader-only jobs may run on primary or secondary nodes.
func (s *JobScheduler) Register(job Job, leaderOnly bool) {
	role := JobRoleAny
	if leaderOnly {
		role = JobRoleLeaderOnly
	}
	_ = s.RegisterSpec(JobSpec{Job: job, Role: role})
}

// RegisterSpec adds a job with explicit role/schedule constraints.
func (s *JobScheduler) RegisterSpec(spec JobSpec) error {
	s.runMu.Lock()
	defer s.runMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ensure()
	if spec.Job == nil {
		return core.Newf(core.KindValidation, "job must not be nil")
	}
	name := spec.Job.Name()
	if name == "" {
		return core.Newf(core.KindValidation, "job name must not be empty")
	}
	if spec.Interval < 0 {
		return core.Newf(core.KindValidation, "job %q interval must be >= 0", name)
	}
	if spec.Timeout < 0 {
		return core.Newf(core.KindValidation, "job %q timeout must be >= 0", name)
	}
	if _, exists := s.jobs[name]; exists {
		return core.Newf(core.KindConflict, "job %q is already registered", name)
	}
	s.jobs[name] = &scheduledJob{spec: spec}
	return nil
}

// RegisterJob is an alias for RegisterSpec.
func (s *JobScheduler) RegisterJob(spec JobSpec) error { return s.RegisterSpec(spec) }

// Unregister removes a job; it returns true when the job existed.
func (s *JobScheduler) Unregister(name string) bool {
	s.runMu.Lock()
	defer s.runMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ensure()
	if _, ok := s.jobs[name]; !ok {
		return false
	}
	delete(s.jobs, name)
	return true
}

// ListJobs returns the registered job specs sorted by name.
func (s *JobScheduler) ListJobs() []JobSpec {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ensure()
	out := make([]JobSpec, 0, len(s.jobs))
	for _, j := range s.jobs {
		out = append(out, j.spec)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Job.Name() < out[j].Job.Name() })
	return out
}

// UpdateFence installs the node's current leadership/role fence. A leadership
// change or lease expiry invalidates tokens captured by in-flight jobs.
func (s *JobScheduler) UpdateFence(token FenceToken) {
	s.mu.Lock()
	s.ensure()
	guard := s.guard
	s.mu.Unlock()
	guard.update(token)
}

// CurrentFence returns the current guard token.
func (s *JobScheduler) CurrentFence() (FenceToken, bool) {
	s.mu.Lock()
	s.ensure()
	guard := s.guard
	s.mu.Unlock()
	return guard.current()
}

func roleAllows(role JobRole, tok FenceToken) (bool, string) {
	switch role {
	case JobRoleLeaderOnly:
		if tok.Role == NodeRoleSecondary {
			return false, "secondary node cannot run leader-only job"
		}
		if !tok.Valid {
			return false, "no valid leader lease"
		}
		return true, ""
	case JobRoleSecondaryOnly:
		if tok.Role != NodeRoleSecondary {
			return false, "primary node cannot run secondary-only job"
		}
		return true, ""
	default:
		if tok.Valid || tok.Role == NodeRoleSecondary {
			return true, ""
		}
		return false, "no active node role"
	}
}

// RunDue runs jobs whose schedule is due and whose fence is valid, returning
// the names of jobs run (in deterministic name order).
func (s *JobScheduler) RunDue(ctx context.Context, fence FenceToken) ([]string, error) {
	s.runMu.Lock()
	defer s.runMu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	s.ensure()
	guard := s.guard
	s.mu.Unlock()
	guard.observe(fence)
	tok := fence
	tok.guard = guard

	s.mu.RLock()
	names := make([]string, 0, len(s.jobs))
	for name := range s.jobs {
		names = append(names, name)
	}
	s.mu.RUnlock()
	sort.Strings(names)

	now := s.now()
	var ran []string
	var firstErr error
	for _, name := range names {
		s.mu.RLock()
		j := s.jobs[name]
		if j == nil {
			s.mu.RUnlock()
			continue
		}
		if !j.nextDue.IsZero() && now.Before(j.nextDue) {
			s.mu.RUnlock()
			continue
		}
		spec := j.spec
		s.mu.RUnlock()

		if allowed, reason := roleAllows(spec.Role, tok); !allowed {
			s.recordSkip(name, reason)
			continue
		}
		if err := tok.Check(); err != nil {
			if IsStaleLeader(err) {
				s.staleAborts.Add(1)
			}
			s.recordSkip(name, err.Error())
			continue
		}
		runStart := time.Now()
		runCtx, cancel := s.jobContext(ctx, spec.Timeout)
		err := spec.Job.RunOnce(runCtx, tok)
		cancel()
		duration := time.Since(runStart)
		ran = append(ran, name)
		s.mu.Lock()
		j = s.jobs[name]
		if j != nil {
			j.runs++
			j.lastAttempt = s.now()
			j.lastDuration = duration
			if spec.Interval > 0 {
				j.nextDue = now.Add(spec.Interval)
			}
			if err != nil {
				j.failures++
				j.lastError = err.Error()
			} else {
				j.lastSuccess = j.lastAttempt
				j.lastError = ""
			}
		}
		s.mu.Unlock()
		s.totalRuns.Add(1)
		if spec.Role == JobRoleSecondaryOnly {
			s.secondaryRuns.Add(1)
		}
		if err != nil {
			s.totalFailures.Add(1)
			if IsStaleLeader(err) {
				s.staleAborts.Add(1)
			}
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return ran, firstErr
}

func (s *JobScheduler) jobContext(ctx context.Context, specTimeout time.Duration) (context.Context, context.CancelFunc) {
	timeout := specTimeout
	if timeout <= 0 {
		timeout = s.cfg.DefaultTimeout
	}
	if timeout > 0 {
		return context.WithTimeout(ctx, timeout)
	}
	return ctx, func() {}
}

func (s *JobScheduler) recordSkip(name, reason string) {
	s.mu.Lock()
	if j := s.jobs[name]; j != nil {
		j.skipped++
		j.lastSkipReason = reason
	}
	s.mu.Unlock()
	s.totalSkipped.Add(1)
}

// RunJob runs one registered job immediately under the given fence and updates
// its metrics (useful for lifecycle/manual tests).
func (s *JobScheduler) RunJob(ctx context.Context, name string, fence FenceToken) error {
	s.runMu.Lock()
	defer s.runMu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	s.ensure()
	j := s.jobs[name]
	guard := s.guard
	s.mu.Unlock()
	if j == nil {
		return core.Newf(core.KindNotFound, "job %q is not registered", name)
	}
	guard.observe(fence)
	tok := fence
	tok.guard = guard
	if allowed, reason := roleAllows(j.spec.Role, tok); !allowed {
		s.recordSkip(name, reason)
		return core.Newf(core.KindConflict, "job %q skipped: %s", name, reason)
	}
	if err := tok.Check(); err != nil {
		s.recordSkip(name, err.Error())
		if IsStaleLeader(err) {
			s.staleAborts.Add(1)
		}
		return err
	}
	runStart := time.Now()
	runCtx, cancel := s.jobContext(ctx, j.spec.Timeout)
	err := j.spec.Job.RunOnce(runCtx, tok)
	cancel()
	s.mu.Lock()
	j.runs++
	j.lastAttempt = s.now()
	j.lastDuration = time.Since(runStart)
	if err != nil {
		j.failures++
		j.lastError = err.Error()
	} else {
		j.lastSuccess = j.lastAttempt
		j.lastError = ""
	}
	s.mu.Unlock()
	s.totalRuns.Add(1)
	if j.spec.Role == JobRoleSecondaryOnly {
		s.secondaryRuns.Add(1)
	}
	if err != nil {
		s.totalFailures.Add(1)
		if IsStaleLeader(err) {
			s.staleAborts.Add(1)
		}
	}
	return err
}

// Stats returns per-job metrics sorted by name.
func (s *JobScheduler) Stats() []JobStat {
	s.mu.RLock()
	defer s.mu.RUnlock()
	s.ensure()
	out := make([]JobStat, 0, len(s.jobs))
	for name, j := range s.jobs {
		out = append(out, JobStat{
			Name:           name,
			Role:           j.spec.Role,
			Interval:       j.spec.Interval,
			Runs:           j.runs,
			Failures:       j.failures,
			Skipped:        j.skipped,
			LastSuccess:    j.lastSuccess,
			LastAttempt:    j.lastAttempt,
			LastDuration:   j.lastDuration,
			LastError:      j.lastError,
			LastSkipReason: j.lastSkipReason,
			NextDue:        j.nextDue,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Metrics returns aggregate scheduler counters.
func (s *JobScheduler) Metrics() SchedulerMetrics {
	s.mu.RLock()
	jobs := len(s.jobs)
	s.mu.RUnlock()
	return SchedulerMetrics{
		Jobs:          jobs,
		Runs:          s.totalRuns.Load(),
		Failures:      s.totalFailures.Load(),
		Skipped:       s.totalSkipped.Load(),
		StaleAborts:   s.staleAborts.Load(),
		SecondaryRuns: s.secondaryRuns.Load(),
	}
}

// JobFunc adapts a function to the Job interface.
type JobFunc struct {
	JobName string
	Fn      func(ctx context.Context, fence FenceToken) error
}

func (f JobFunc) Name() string { return f.JobName }
func (f JobFunc) RunOnce(ctx context.Context, fence FenceToken) error {
	if f.Fn == nil {
		return nil
	}
	return f.Fn(ctx, fence)
}

// BatchJob runs TotalBatches batches, checking the fence before every batch so
// a stale leader aborts before further destructive side effects.
type BatchJob struct {
	JobName      string
	TotalBatches int
	Batch        func(ctx context.Context, fence FenceToken, batch int) error
}

func (j *BatchJob) Name() string { return j.JobName }

func (j *BatchJob) RunOnce(ctx context.Context, fence FenceToken) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := fence.Check(); err != nil {
		return err
	}
	for i := 0; i < j.TotalBatches; i++ {
		if err := ctx.Err(); err != nil {
			return core.Wrap(core.KindTimeout, err, "job %q canceled", j.JobName)
		}
		if err := fence.Check(); err != nil {
			return err
		}
		if j.Batch != nil {
			if err := j.Batch(ctx, fence, i); err != nil {
				return err
			}
		}
	}
	return nil
}

// FenceFromReplicaSet derives a fencing token from the replica set's current
// term, primary and member health. Removed/unknown members get an invalid
// primary fence; secondaries get a secondary-role token.
func FenceFromReplicaSet(rs *repl.ReplicaSet, memberID int) FenceToken {
	tok := FenceToken{NodeID: uint64(memberID), Role: NodeRolePrimary}
	if rs == nil {
		return tok
	}
	st := rs.Status()
	tok.Term = st.Term
	for _, m := range st.Members {
		if m.ID != memberID {
			continue
		}
		if m.Health != 1 {
			return tok
		}
		switch m.Role {
		case repl.MemberPrimary:
			if st.Primary == memberID {
				tok.Valid = true
			}
		case repl.MemberSecondary:
			tok.Role = NodeRoleSecondary
			tok.Valid = false
		}
		return tok
	}
	return tok
}

// FenceFromRaft derives a fencing token from a Raft node's status and leader
// lease.
func FenceFromRaft(node *repl.RaftNode) FenceToken {
	tok := FenceToken{Role: NodeRolePrimary}
	if node == nil {
		return tok
	}
	st := node.Status()
	tok.Term = uint64(st.Term)
	tok.NodeID = uint64(st.ID)
	if st.Role == repl.RoleLeader && node.HasLeaderLease() {
		tok.Valid = true
		return tok
	}
	if st.Role == repl.RoleFollower {
		tok.Role = NodeRoleSecondary
		tok.Valid = false
	}
	return tok
}
