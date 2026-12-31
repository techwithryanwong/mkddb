package server

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/repl"
)

func TestJobSchedulerRegistrationLifecycle(t *testing.T) {
	s := NewJobScheduler(JobSchedulerConfig{})
	jobA := &BatchJob{JobName: "alpha", TotalBatches: 1}
	jobB := &BatchJob{JobName: "beta", TotalBatches: 1}
	if err := s.RegisterSpec(JobSpec{Job: jobA, Role: JobRoleLeaderOnly, Interval: time.Minute}); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterJob(JobSpec{Job: jobB, Role: JobRoleSecondaryOnly}); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterSpec(JobSpec{Job: jobA}); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("duplicate register err = %v", err)
	}
	if err := s.RegisterSpec(JobSpec{}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("nil job register err = %v", err)
	}
	if err := s.RegisterSpec(JobSpec{Job: JobFunc{JobName: ""}}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty name register err = %v", err)
	}
	jobs := s.ListJobs()
	if len(jobs) != 2 || jobs[0].Job.Name() != "alpha" || jobs[1].Job.Name() != "beta" {
		t.Fatalf("ListJobs = %+v", jobs)
	}
	if !s.Unregister("alpha") || s.Unregister("alpha") {
		t.Fatal("Unregister lifecycle incorrect")
	}
	if m := s.Metrics(); m.Jobs != 1 {
		t.Fatalf("metrics after unregister = %+v", m)
	}
	if err := s.RunJob(context.Background(), "missing", FenceToken{Term: 1, NodeID: 1, Valid: true}); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("RunJob missing err = %v", err)
	}
	// Legacy Register(job, leaderOnly) maps to leader-only / any roles.
	s2 := NewJobScheduler(JobSchedulerConfig{})
	s2.Register(&BatchJob{JobName: "lead"}, true)
	s2.Register(&BatchJob{JobName: "any"}, false)
	for _, spec := range s2.ListJobs() {
		switch spec.Job.Name() {
		case "lead":
			if spec.Role != JobRoleLeaderOnly {
				t.Fatalf("leaderOnly=true role=%s", spec.Role)
			}
		case "any":
			if spec.Role != JobRoleAny {
				t.Fatalf("leaderOnly=false role=%s", spec.Role)
			}
		}
	}
}

func TestJobSchedulerLeaderChangeMidJobAbortsStaleLeader(t *testing.T) {
	s := NewJobScheduler(JobSchedulerConfig{})
	started := make(chan struct{})
	release := make(chan struct{})
	var effects atomic.Int64
	var gate sync.Once
	job := &BatchJob{
		JobName:      "ttl-delete",
		TotalBatches: 4,
		Batch: func(ctx context.Context, fence FenceToken, batch int) error {
			if batch == 0 {
				gate.Do(func() {
					close(started)
					<-release
				})
			}
			effects.Add(1)
			return nil
		},
	}
	if err := s.RegisterSpec(JobSpec{Job: job, Role: JobRoleLeaderOnly}); err != nil {
		t.Fatal(err)
	}
	leader1 := FenceToken{Term: 1, NodeID: 1, Valid: true}
	s.UpdateFence(leader1)
	done := make(chan error, 1)
	go func() {
		_, err := s.RunDue(context.Background(), leader1)
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("job did not start")
	}
	// New leader elected with a higher term while the old job is mid-flight.
	s.UpdateFence(FenceToken{Term: 2, NodeID: 2, Valid: true})
	close(release)
	select {
	case err := <-done:
		if !IsStaleLeader(err) {
			t.Fatalf("stale leader job err = %v, want stale leader", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("job did not abort after leader change")
	}
	if got := effects.Load(); got != 1 {
		t.Fatalf("stale leader side effects = %d, want 1 (aborted before batch 2)", got)
	}
	if m := s.Metrics(); m.StaleAborts == 0 || m.Failures == 0 {
		t.Fatalf("stale abort metrics = %+v", m)
	}
	stats := s.Stats()
	if len(stats) != 1 || stats[0].Failures != 1 || stats[0].LastError == "" || stats[0].LastDuration <= 0 {
		t.Fatalf("job stats after abort = %+v", stats)
	}
	// A stale tick from the old leader's fence cannot run leader-only jobs.
	ran, err := s.RunDue(context.Background(), leader1)
	if err != nil || len(ran) != 0 {
		t.Fatalf("old leader tick ran=%v err=%v", ran, err)
	}
	// The new leader's scheduler completes all batches.
	effectCount := effects.Load()
	if err := s.RunJob(context.Background(), "ttl-delete", FenceToken{Term: 2, NodeID: 2, Valid: true}); err != nil {
		t.Fatalf("new leader run: %v", err)
	}
	if effects.Load()-effectCount != 4 {
		t.Fatalf("new leader effects = %d, want 4", effects.Load()-effectCount)
	}
}

func TestJobSchedulerPartitionLeaseExpiryStopsSideEffects(t *testing.T) {
	now := time.Unix(1000, 0)
	clock := func() time.Time { return now }
	s := NewJobScheduler(JobSchedulerConfig{Now: clock})
	started := make(chan struct{})
	release := make(chan struct{})
	var effects atomic.Int64
	job := &BatchJob{
		JobName:      "gc",
		TotalBatches: 3,
		Batch: func(ctx context.Context, fence FenceToken, batch int) error {
			if batch == 0 {
				close(started)
				<-release
			}
			effects.Add(1)
			return nil
		},
	}
	if err := s.RegisterSpec(JobSpec{Job: job, Role: JobRoleLeaderOnly}); err != nil {
		t.Fatal(err)
	}
	partialLeader := FenceToken{Term: 7, NodeID: 9, Valid: true, LeaseUntil: now.Add(500 * time.Millisecond)}
	s.UpdateFence(partialLeader)
	done := make(chan error, 1)
	go func() {
		_, err := s.RunDue(context.Background(), partialLeader)
		done <- err
	}()
	<-started
	// Network partition: time advances past the leader lease before batch 2.
	now = now.Add(time.Second)
	close(release)
	select {
	case err := <-done:
		if !IsStaleLeader(err) {
			t.Fatalf("partitioned leader err = %v, want stale leader", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("partitioned job did not abort")
	}
	if effects.Load() != 1 {
		t.Fatalf("partitioned leader effects = %d, want 1", effects.Load())
	}
	// With an expired token the job cannot even start.
	ran, _ := s.RunDue(context.Background(), partialLeader)
	if len(ran) != 0 {
		t.Fatalf("expired leader ran jobs: %v", ran)
	}
}

func TestJobSchedulerRoleAwareAndNoDuplicateTTLDeletes(t *testing.T) {
	s := NewJobScheduler(JobSchedulerConfig{})
	var ttlDeletes, checkpointRuns atomic.Int64
	ttl := &BatchJob{JobName: "ttl", TotalBatches: 2, Batch: func(ctx context.Context, fence FenceToken, batch int) error {
		ttlDeletes.Add(1)
		return nil
	}}
	ckpt := &BatchJob{JobName: "checkpoint", TotalBatches: 1, Batch: func(ctx context.Context, fence FenceToken, batch int) error {
		checkpointRuns.Add(1)
		return nil
	}}
	anyJob := &BatchJob{JobName: "any", TotalBatches: 1}
	if err := s.RegisterSpec(JobSpec{Job: ttl, Role: JobRoleLeaderOnly}); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterSpec(JobSpec{Job: ckpt, Role: JobRoleSecondaryOnly}); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterSpec(JobSpec{Job: anyJob, Role: JobRoleAny}); err != nil {
		t.Fatal(err)
	}
	// Primary runs leader-only + any, never secondary-only.
	ran, err := s.RunDue(context.Background(), FenceToken{Term: 1, NodeID: 1, Valid: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(ran) != 2 || ttlDeletes.Load() != 2 || checkpointRuns.Load() != 0 {
		t.Fatalf("primary ran=%v ttl=%d ckpt=%d", ran, ttlDeletes.Load(), checkpointRuns.Load())
	}
	// Secondary (same node identity) runs secondary-only + any, never leader-only TTL.
	ttlBefore := ttlDeletes.Load()
	secondary := FenceToken{Term: 1, NodeID: 1, Role: NodeRoleSecondary, Valid: false}
	s.UpdateFence(secondary)
	ran, err = s.RunDue(context.Background(), secondary)
	if err != nil {
		t.Fatal(err)
	}
	if len(ran) != 2 || ttlDeletes.Load() != ttlBefore || checkpointRuns.Load() != 1 {
		t.Fatalf("secondary ran=%v ttl=%d ckpt=%d", ran, ttlDeletes.Load(), checkpointRuns.Load())
	}
	// Invalid fence runs nothing.
	invalid := FenceToken{Term: 1, NodeID: 1, Valid: false}
	s.UpdateFence(invalid)
	ran, err = s.RunDue(context.Background(), invalid)
	if err != nil || len(ran) != 0 {
		t.Fatalf("invalid fence ran=%v err=%v", ran, err)
	}
	if m := s.Metrics(); m.SecondaryRuns != 1 || m.Skipped == 0 {
		t.Fatalf("role metrics = %+v", m)
	}

	// Two leader terms racing over the same TTL job must never delete a doc
	// twice: shared ledger records each deletion attempt id.
	var ledgerMu sync.Mutex
	ledger := map[int]int{}
	ttlJob := func(name string, start, release chan struct{}, blockFirst bool) *BatchJob {
		return &BatchJob{
			JobName:      name,
			TotalBatches: 6,
			Batch: func(ctx context.Context, fence FenceToken, batch int) error {
				if blockFirst && batch == 0 {
					close(start)
					<-release
					// Leadership may change while the batch is prepared; fence
					// again before the destructive delete side effect.
					if err := fence.Check(); err != nil {
						return err
					}
				}
				ledgerMu.Lock()
				ledger[batch]++
				ledgerMu.Unlock()
				return nil
			},
		}
	}
	oldSched := NewJobScheduler(JobSchedulerConfig{})
	newSched := NewJobScheduler(JobSchedulerConfig{})
	startCh := make(chan struct{})
	releaseCh := make(chan struct{})
	if err := oldSched.RegisterSpec(JobSpec{Job: ttlJob("ttl-global", startCh, releaseCh, true), Role: JobRoleLeaderOnly}); err != nil {
		t.Fatal(err)
	}
	if err := newSched.RegisterSpec(JobSpec{Job: ttlJob("ttl-global", startCh, releaseCh, false), Role: JobRoleLeaderOnly}); err != nil {
		t.Fatal(err)
	}
	oldFence := FenceToken{Term: 10, NodeID: 1, Valid: true}
	newFence := FenceToken{Term: 11, NodeID: 2, Valid: true}
	oldSched.UpdateFence(oldFence)
	oldDone := make(chan error, 1)
	go func() {
		_, err := oldSched.RunDue(context.Background(), oldFence)
		oldDone <- err
	}()
	<-startCh
	// Leadership moves: new leader completes all deletes in term 11.
	newSched.UpdateFence(newFence)
	if err := newSched.RunJob(context.Background(), "ttl-global", newFence); err != nil {
		t.Fatalf("new leader TTL job: %v", err)
	}
	// Old leader's fence is invalidated; its remaining batches must abort.
	oldSched.UpdateFence(FenceToken{Term: 11, NodeID: 2, Valid: true})
	close(releaseCh)
	if err := <-oldDone; !IsStaleLeader(err) {
		t.Fatalf("old leader err = %v, want stale", err)
	}
	if len(ledger) != 6 {
		t.Fatalf("ledger entries = %v, want 6 unique batches", ledger)
	}
	for i := 0; i < 6; i++ {
		if ledger[i] != 1 {
			t.Fatalf("batch %d deleted %d times (want exactly 1)", i, ledger[i])
		}
	}
}

func TestJobSchedulerIntervalsTimeoutAndMetrics(t *testing.T) {
	now := time.Unix(2000, 0)
	clock := func() time.Time { return now }
	s := NewJobScheduler(JobSchedulerConfig{Now: clock, DefaultTimeout: 20 * time.Millisecond})
	var runs atomic.Int64
	if err := s.RegisterSpec(JobSpec{
		Job: &JobFunc{JobName: "hourly", Fn: func(ctx context.Context, fence FenceToken) error {
			runs.Add(1)
			return nil
		}},
		Role:     JobRoleLeaderOnly,
		Interval: time.Hour,
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterSpec(JobSpec{
		Job: &JobFunc{JobName: "slow", Fn: func(ctx context.Context, fence FenceToken) error {
			<-ctx.Done()
			return ctx.Err()
		}},
		Role: JobRoleLeaderOnly,
	}); err != nil {
		t.Fatal(err)
	}
	fence := FenceToken{Term: 3, NodeID: 1, Valid: true}
	ran, err := s.RunDue(context.Background(), fence)
	if err == nil {
		t.Fatal("slow job should have timed out")
	}
	if len(ran) != 2 {
		t.Fatalf("first tick ran = %v, want both jobs", ran)
	}
	if runs.Load() != 1 {
		t.Fatalf("hourly runs = %d", runs.Load())
	}
	stats := s.Stats()
	if len(stats) != 2 {
		t.Fatalf("stats = %+v", stats)
	}
	byName := map[string]JobStat{}
	for _, st := range stats {
		byName[st.Name] = st
	}
	if byName["slow"].Failures != 1 || byName["slow"].LastDuration <= 0 || !byName["slow"].LastSuccess.IsZero() {
		t.Fatalf("slow stats = %+v", byName["slow"])
	}
	if byName["hourly"].Runs != 1 || byName["hourly"].Failures != 0 || byName["hourly"].LastSuccess.IsZero() || byName["hourly"].LastDuration <= 0 {
		t.Fatalf("hourly stats = %+v", byName["hourly"])
	}
	if !byName["hourly"].NextDue.Equal(now.Add(time.Hour)) {
		t.Fatalf("hourly next due = %v want %v", byName["hourly"].NextDue, now.Add(time.Hour))
	}
	// Same clock: hourly is not due, slow runs again and times out.
	ran, err = s.RunDue(context.Background(), fence)
	if err == nil || len(ran) != 1 || ran[0] != "slow" || runs.Load() != 1 {
		t.Fatalf("second tick ran=%v err=%v hourlyRuns=%d", ran, err, runs.Load())
	}
	// Advance past the interval: hourly runs again.
	now = now.Add(time.Hour)
	ran, err = s.RunDue(context.Background(), fence)
	if err == nil || len(ran) != 2 || runs.Load() != 2 {
		t.Fatalf("third tick ran=%v err=%v hourlyRuns=%d", ran, err, runs.Load())
	}
	m := s.Metrics()
	if m.Runs < 4 || m.Failures < 2 {
		t.Fatalf("aggregate metrics = %+v", m)
	}
}

func TestFenceFromReplicaSetAdapter(t *testing.T) {
	rs := repl.NewReplicaSet()
	if err := rs.Initiate(repl.ReplicaSetConfig{
		Name: "rs0",
		Members: []repl.ReplicaMember{
			{ID: 1, Host: "a:27017", Priority: 1, Votes: 1},
			{ID: 2, Host: "b:27017", Priority: 2, Votes: 1},
			{ID: 3, Host: "c:27017", Priority: 1, Votes: 1},
		},
	}); err != nil {
		t.Fatal(err)
	}
	primary := FenceFromReplicaSet(rs, 2)
	if !primary.Valid || primary.Role != NodeRolePrimary || primary.Term == 0 || primary.NodeID != 2 {
		t.Fatalf("primary fence = %+v", primary)
	}
	secondary := FenceFromReplicaSet(rs, 1)
	if secondary.Valid || secondary.Role != NodeRoleSecondary || secondary.Term != primary.Term {
		t.Fatalf("secondary fence = %+v", secondary)
	}
	unknown := FenceFromReplicaSet(rs, 99)
	if unknown.Valid {
		t.Fatalf("unknown member fence = %+v", unknown)
	}
	if err := rs.StepDown(2, time.Second); err != nil {
		t.Fatal(err)
	}
	oldPrimary := FenceFromReplicaSet(rs, 2)
	if oldPrimary.Valid && oldPrimary.Term == primary.Term && oldPrimary.Role == NodeRolePrimary {
		t.Fatalf("stepped-down primary fence still valid: %+v", oldPrimary)
	}
}

var _ = errors.New
