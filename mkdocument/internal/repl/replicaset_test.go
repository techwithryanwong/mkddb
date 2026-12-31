package repl

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func rsTestConfig() ReplicaSetConfig {
	return ReplicaSetConfig{
		Name: "rs0",
		Members: []ReplicaMember{
			{ID: 1, Host: "a:27017", Priority: 1, Votes: 1},
			{ID: 2, Host: "b:27017", Priority: 2, Votes: 1},
			{ID: 3, Host: "c:27017", Priority: 1, Votes: 1},
		},
	}
}

func rsTestMustInitiate(t *testing.T, cfg ReplicaSetConfig) *ReplicaSet {
	t.Helper()
	rs := NewReplicaSet()
	if err := rs.Initiate(cfg); err != nil {
		t.Fatalf("Initiate: %v", err)
	}
	return rs
}

func rsTestStatusMember(t *testing.T, st ReplicaSetStatus, id int) MemberStatus {
	t.Helper()
	for _, m := range st.Members {
		if m.ID == id {
			return m
		}
	}
	t.Fatalf("member %d not in status", id)
	return MemberStatus{}
}

func TestReplicaSetInitiateElectionWritesAndFencing(t *testing.T) {
	cfg := rsTestConfig()
	rs := rsTestMustInitiate(t, cfg)
	if p := rs.Primary(); p != 2 {
		t.Fatalf("primary = %d, want highest priority 2", p)
	}
	st := rs.Status()
	if st.SetName != "rs0" || st.ConfigVersion != 1 || st.Term == 0 || st.Primary != 2 {
		t.Fatalf("status = %+v", st)
	}
	if m := rsTestStatusMember(t, st, 2); m.State != "PRIMARY" || m.Health != 1 {
		t.Fatalf("primary status = %+v", m)
	}
	if m := rsTestStatusMember(t, st, 1); m.State != "SECONDARY" || m.Health != 1 {
		t.Fatalf("secondary status = %+v", m)
	}

	// Secondary rejects writes with NotPrimary (10107); primary accepts.
	if _, err := rs.Write(1, []byte("bad")); err == nil || !IsNotPrimary(err) {
		t.Fatalf("secondary write err = %v (notPrimary=%v)", err, IsNotPrimary(err))
	}
	res, err := rs.Write(2, []byte("op1"))
	if err != nil || res.Index != 1 || res.Acks < 1 || res.Term != rs.Term() {
		t.Fatalf("primary write = %+v err=%v", res, err)
	}
	for _, id := range []int{1, 2, 3} {
		idx, ok := rs.MemberAppliedIndex(id)
		if !ok || idx != 1 {
			t.Fatalf("member %d applied = %d ok=%v", id, idx, ok)
		}
		ops, err := rs.AppliedOps(id)
		if err != nil || len(ops) != 1 || string(ops[0]) != "op1" {
			t.Fatalf("member %d ops = %v err=%v", id, ops, err)
		}
	}

	// Majority write concern waits for a data-bearing secondary even when
	// quorum is maintained by an arbiter (PSA set).
	rsWait := NewReplicaSet()
	if err := rsWait.Initiate(ReplicaSetConfig{Name: "rs-wait", Members: []ReplicaMember{
		{ID: 1, Host: "a:27017", Priority: 2, Votes: 1},
		{ID: 2, Host: "b:27017", Priority: 1, Votes: 1},
		{ID: 3, Host: "arb:27017", Priority: 0, Votes: 1, ArbiterOnly: true},
	}}); err != nil {
		t.Fatal(err)
	}
	if rsWait.Primary() != 1 {
		t.Fatalf("rs-wait primary = %d", rsWait.Primary())
	}
	if err := rsWait.SetMemberHealthy(2, false); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	doneRes := make(chan ReplicaWriteResult, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		r, err := rsWait.WriteWithConcern(ctx, 1, []byte("wait-op"), ReplicaWriteConcern{Majority: true})
		doneRes <- r
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("majority write returned before secondary recovery: %v", err)
	case <-time.After(60 * time.Millisecond):
	}
	if rsWait.Primary() != 1 {
		t.Fatalf("primary lost while arbiter quorum held: %d", rsWait.Primary())
	}
	if err := rsWait.SetMemberHealthy(2, true); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("majority write after recovery: %v", err)
		}
		r := <-doneRes
		if r.Acks < 2 || r.Index != 1 {
			t.Fatalf("majority write result = %+v", r)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("majority write did not complete after recovery")
	}
	// Majority write timeout when the secondary is down.
	if err := rsWait.SetMemberHealthy(2, false); err != nil {
		t.Fatal(err)
	}
	_, err = rsWait.WriteWithConcern(context.Background(), 1, []byte("timeout-op"), ReplicaWriteConcern{Majority: true, WTimeout: 30 * time.Millisecond})
	if err == nil || !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("expected write concern timeout, got %v", err)
	}
	if err := rsWait.SetMemberHealthy(2, true); err != nil {
		t.Fatal(err)
	}

	// Explicit stepdown elects a new primary and fences the old one with
	// PrimarySteppedDown (11602) until its stepdown window expires.
	if err := rs.StepDown(2, time.Minute); err != nil {
		t.Fatalf("StepDown: %v", err)
	}
	newPrimary := rs.Primary()
	if newPrimary != 2 && newPrimary != 1 && newPrimary != 3 {
		t.Fatalf("no new primary after stepdown")
	}
	if newPrimary == 2 {
		t.Fatalf("stepped down primary re-elected immediately")
	}
	if _, err := rs.Write(2, []byte("fenced")); err == nil || !IsPrimarySteppedDown(err) {
		t.Fatalf("old primary write err = %v (steppedDown=%v)", err, IsPrimarySteppedDown(err))
	}
	if newPrimary == 1 {
		if _, err := rs.Write(3, []byte("not-primary")); err == nil || !IsNotPrimary(err) {
			t.Fatalf("non-primary write err = %v", err)
		}
	}
	if _, err := rs.Write(newPrimary, []byte("op-new")); err != nil {
		t.Fatalf("new primary write: %v", err)
	}
	// Stepdown on a non-primary fails with NotPrimary.
	other := 1
	if newPrimary == 1 {
		other = 3
	}
	if err := rs.StepDown(other, time.Second); !IsNotPrimary(err) {
		t.Fatalf("stepdown non-primary err = %v", err)
	}
	if m := rs.Metrics(); m.StepDowns == 0 || m.WritesRejected == 0 || m.ReadsRouted != 0 {
		// reads routed not expected yet; just ensure counters moved
		if m.StepDowns == 0 || m.WritesRejected == 0 {
			t.Fatalf("metrics = %+v", m)
		}
	}
}

func TestReplicaSetPrimaryFailureFailoverAndRecovery(t *testing.T) {
	rs := rsTestMustInitiate(t, rsTestConfig())
	primary := rs.Primary() // 2
	termBefore := rs.Term()
	if _, err := rs.Write(primary, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := rs.Fail(primary); err != nil {
		t.Fatal(err)
	}
	st := rs.Status()
	if st.Primary == 0 || st.Primary == primary {
		t.Fatalf("failover primary = %d", st.Primary)
	}
	if st.Term <= termBefore {
		t.Fatalf("term did not advance: %d -> %d", termBefore, st.Term)
	}
	if rsTestStatusMember(t, st, primary).Health != 0 || rsTestStatusMember(t, st, primary).State != "DOWN" {
		t.Fatalf("failed member status = %+v", rsTestStatusMember(t, st, primary))
	}
	newPrimary := st.Primary
	if _, err := rs.Write(newPrimary, []byte("b")); err != nil {
		t.Fatalf("new primary write: %v", err)
	}
	// Recover old primary: becomes secondary, catches up and rejects writes.
	if err := rs.Recover(primary); err != nil {
		t.Fatal(err)
	}
	if rs.Primary() != newPrimary {
		t.Fatalf("recovered old primary took over: primary=%d", rs.Primary())
	}
	if _, err := rs.Write(primary, []byte("c")); !IsNotPrimary(err) {
		t.Fatalf("recovered old primary write err = %v", err)
	}
	idx, _ := rs.MemberAppliedIndex(primary)
	primIdx, _ := rs.MemberAppliedIndex(newPrimary)
	if idx != primIdx {
		t.Fatalf("recovered member applied=%d primary=%d", idx, primIdx)
	}
	// Losing quorum removes the primary; writes fail.
	for _, m := range rs.Status().Members {
		if m.ID != primary && m.Health == 1 {
			if err := rs.Fail(m.ID); err != nil {
				t.Fatal(err)
			}
		}
	}
	if p := rs.Primary(); p != 0 {
		// With 1 of 3 healthy there is no majority; primary must be 0.
		t.Fatalf("primary with no quorum = %d", p)
	}
}

func TestReplicaSetReconfigHiddenDelayedAndInitialSync(t *testing.T) {
	cfg := ReplicaSetConfig{
		Name: "rs-delay",
		Members: []ReplicaMember{
			{ID: 1, Host: "a:27017", Priority: 2, Votes: 1, LatencyMS: 5},
			{ID: 2, Host: "b:27017", Priority: 1, Votes: 1, LatencyMS: 1, Tags: map[string]string{"region": "east"}},
			{ID: 3, Host: "c:27017", Priority: 0, Votes: 1, DelaySeconds: 120, LatencyMS: 10, Tags: map[string]string{"region": "west"}},
		},
	}
	rs := rsTestMustInitiate(t, cfg)
	if rs.Primary() != 1 {
		t.Fatalf("primary = %d", rs.Primary())
	}
	// Read routing: secondary avoids delayed member when maxStaleness is tight.
	id, err := rs.SelectMember(ReadPreference{Mode: ReadSecondary, MaxStalenessSeconds: 60})
	if err != nil || id != 2 {
		t.Fatalf("stale read selection = %d err=%v", id, err)
	}
	id, err = rs.SelectMember(ReadPreference{Mode: ReadSecondary, MaxStalenessSeconds: 300})
	if err != nil || (id != 2 && id != 3) {
		t.Fatalf("loose stale read selection = %d err=%v", id, err)
	}
	// Tag routing picks region west (delayed member allowed with large staleness).
	id, err = rs.SelectMember(ReadPreference{Mode: ReadSecondary, MaxStalenessSeconds: 300, TagSets: []map[string]string{{"region": "west"}}})
	if err != nil || id != 3 {
		t.Fatalf("tag read selection = %d err=%v", id, err)
	}
	// nearest uses latency.
	id, err = rs.SelectMember(ReadPreference{Mode: ReadNearest})
	if err != nil || id != 2 {
		t.Fatalf("nearest selection = %d err=%v", id, err)
	}
	// primaryPreferred/secondaryPreferred.
	if id, err := rs.SelectMember(ReadPreference{Mode: ReadPrimaryPreferred}); err != nil || id != 1 {
		t.Fatalf("primaryPreferred = %d err=%v", id, err)
	}
	if id, err := rs.SelectMember(ReadPreference{Mode: ReadSecondaryPreferred}); err != nil || id != 2 {
		t.Fatalf("secondaryPreferred = %d err=%v", id, err)
	}
	if id, err := rs.SelectMember(ReadPreference{Mode: ReadPrimary}); err != nil || id != 1 {
		t.Fatalf("primary = %d err=%v", id, err)
	}
	// Delayed member staleness reported >= delay + heartbeat.
	st := rs.Status()
	if m := rsTestStatusMember(t, st, 3); m.StalenessSeconds < 120 {
		t.Fatalf("delayed staleness = %d", m.StalenessSeconds)
	}
	// Fail normal secondary: tight stale read has no eligible member, loose picks delayed.
	if err := rs.Fail(2); err != nil {
		t.Fatal(err)
	}
	if _, err := rs.SelectMember(ReadPreference{Mode: ReadSecondary, MaxStalenessSeconds: 60}); err == nil {
		t.Fatal("expected no eligible secondary with tight staleness")
	}
	if id, err := rs.SelectMember(ReadPreference{Mode: ReadSecondary, MaxStalenessSeconds: 300}); err != nil || id != 3 {
		t.Fatalf("loose stale selection with delayed only = %d err=%v", id, err)
	}
	if err := rs.Recover(2); err != nil {
		t.Fatal(err)
	}

	// Reconfig adds a hidden member (priority 0) and a normal syncing member.
	opsBefore := uint64(0)
	for i := 0; i < 3; i++ {
		res, err := rs.Write(1, []byte{byte('a' + i)})
		if err != nil {
			t.Fatal(err)
		}
		opsBefore = res.Index
	}
	newCfg := rs.Config()
	newCfg.Version = 0 // auto increment
	newCfg.Members = append(newCfg.Members,
		ReplicaMember{ID: 4, Host: "d:27017", Priority: 0, Votes: 1, Hidden: true, LatencyMS: 0},
		ReplicaMember{ID: 5, Host: "e:27017", Priority: 1, Votes: 1, LatencyMS: 0},
	)
	if err := rs.Reconfig(newCfg); err != nil {
		t.Fatalf("Reconfig: %v", err)
	}
	if rs.Config().Version != 2 {
		t.Fatalf("config version = %d", rs.Config().Version)
	}
	st = rs.Status()
	if m := rsTestStatusMember(t, st, 4); !m.Hidden || !m.Syncing {
		t.Fatalf("hidden member status = %+v", m)
	}
	// Hidden member is never selected by read preference.
	for i := 0; i < 5; i++ {
		id, err := rs.SelectMember(ReadPreference{Mode: ReadNearest})
		if err == nil && id == 4 {
			t.Fatal("hidden member was selected for read")
		}
	}
	if m := rsTestStatusMember(t, st, 5); !m.Syncing || m.Optime != 0 {
		t.Fatalf("new member should need initial sync: %+v", m)
	}
	// Initial sync from a secondary catches up snapshot + oplog.
	if err := rs.SyncFrom(5, 2); err != nil {
		t.Fatalf("SyncFrom: %v", err)
	}
	st = rs.Status()
	m5 := rsTestStatusMember(t, st, 5)
	if m5.Syncing || m5.Optime != opsBefore {
		t.Fatalf("member 5 after sync = %+v want optime %d", m5, opsBefore)
	}
	ops, err := rs.AppliedOps(5)
	if err != nil || len(ops) != int(opsBefore) {
		t.Fatalf("member 5 ops len=%d err=%v", len(ops), err)
	}
	// Now majority write counts recovered/new members.
	res, err := rs.WriteWithConcern(context.Background(), 1, []byte("after-sync"), ReplicaWriteConcern{Majority: true, WTimeout: time.Second})
	if err != nil || res.Index != opsBefore+1 {
		t.Fatalf("majority after sync = %+v err=%v", res, err)
	}
	// Hidden member cannot be primary (priority 0 anyway); reconfig validation.
	badCfg := rs.Config()
	badCfg.Version = 0
	badCfg.Members = append([]ReplicaMember(nil), badCfg.Members...)
	badCfg.Members[0].Hidden = true
	if err := rs.Reconfig(badCfg); err == nil {
		t.Fatal("expected hidden priority validation error")
	}
	// Stale config version rejected.
	oldCfg := rs.Config()
	if err := rs.Reconfig(oldCfg); err == nil {
		t.Fatal("expected stale config version rejection")
	}
	// Removing the primary steps it down and elects a new primary.
	removeCfg := rs.Config()
	removeCfg.Version = 0
	var kept []ReplicaMember
	for _, m := range removeCfg.Members {
		if m.ID != 1 {
			kept = append(kept, m)
		}
	}
	removeCfg.Members = kept
	if err := rs.Reconfig(removeCfg); err != nil {
		t.Fatalf("reconfig remove primary: %v", err)
	}
	if rs.Primary() == 1 {
		t.Fatalf("removed primary still primary")
	}
	if _, err := rs.Write(1, []byte("x")); err == nil {
		t.Fatalf("removed member write should fail")
	}
	// Initial sync on a primary or from self errors.
	if err := rs.SyncFrom(rs.Primary(), 2); err == nil {
		t.Fatal("expected SyncFrom primary error")
	}
	if err := rs.SyncFrom(2, 2); err == nil {
		t.Fatal("expected SyncFrom self error")
	}
}

func TestReplicaSetHelloStatusValidationAndConcurrency(t *testing.T) {
	// Validation errors.
	badCases := []ReplicaSetConfig{
		{Name: "", Members: []ReplicaMember{{ID: 1, Host: "a", Votes: 1}}},
		{Name: "x", Members: nil},
		{Name: "x", Members: []ReplicaMember{{ID: 1, Host: "", Votes: 1}}},
		{Name: "x", Members: []ReplicaMember{{ID: 1, Host: "a", Votes: 1}, {ID: 1, Host: "b", Votes: 1}}},
		{Name: "x", Members: []ReplicaMember{{ID: 1, Host: "a", Votes: 1}, {ID: 2, Host: "a", Votes: 1}}},
		{Name: "x", Members: []ReplicaMember{{ID: 1, Host: "a", Votes: 1, Priority: -1}}},
		{Name: "x", Members: []ReplicaMember{{ID: 1, Host: "a", Votes: 0}}},
		{Name: "x", Members: []ReplicaMember{{ID: 1, Host: "a", Votes: 1, Hidden: true, Priority: 1}}},
		{Name: "x", Members: []ReplicaMember{{ID: 1, Host: "a", Votes: 1, ArbiterOnly: true, Priority: 1}}},
		{Name: "x", Members: []ReplicaMember{{ID: 1, Host: "a", Votes: 1, ArbiterOnly: true, DelaySeconds: 5}}},
		{Name: "x", Members: []ReplicaMember{{ID: 1, Host: "a", Votes: 1, ArbiterOnly: true}}}, // no data bearing
		{Name: "x", Members: []ReplicaMember{{ID: 1, Host: "a", Votes: 2}}},
		{Name: "x", Members: []ReplicaMember{{ID: 1, Host: "a", Votes: 1, DelaySeconds: -1}}},
	}
	for i, cfg := range badCases {
		if err := NewReplicaSet().Initiate(cfg); err == nil {
			t.Errorf("case %d: expected validation error for %+v", i, cfg)
		}
	}

	rs := rsTestMustInitiate(t, rsTestConfig())
	// Hello topology fields for primary and secondary.
	hello, err := rs.HelloDocument(2)
	if err != nil {
		t.Fatal(err)
	}
	getStr := func(doc core.Document, key string) string { v, _ := codec.Get(doc, key); return v.Str }
	getBool := func(doc core.Document, key string) bool { v, _ := codec.Get(doc, key); return v.Bool }
	if getStr(hello, "setName") != "rs0" || !getBool(hello, "isWritablePrimary") || !getBool(hello, "ismaster") || getStr(hello, "me") != "b:27017" || getStr(hello, "primary") != "b:27017" {
		t.Fatalf("primary hello = %+v", hello)
	}
	hello, _ = rs.HelloDocument(1)
	if getBool(hello, "isWritablePrimary") || !getBool(hello, "secondary") || getStr(hello, "primary") != "b:27017" {
		t.Fatalf("secondary hello = %+v", hello)
	}
	hostsVal, _ := codec.Get(hello, "hosts")
	if hostsVal.Kind != core.KindArray || len(hostsVal.Array) != 3 {
		t.Fatalf("hello hosts = %+v", hostsVal)
	}
	if _, err := rs.HelloDocument(99); err == nil {
		t.Fatal("expected error for unknown member hello")
	}
	if err := rs.PingMember(1); err != nil {
		t.Fatal(err)
	}
	if err := rs.PingMember(99); err == nil {
		t.Fatal("expected PingMember unknown error")
	}
	// ReplSetGetStatus alias.
	if st := rs.ReplSetGetStatus(); st.SetName != "rs0" || len(st.Members) != 3 {
		t.Fatalf("ReplSetGetStatus = %+v", st)
	}

	// Concurrent writes/reads/status under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if _, err := rs.Write(2, []byte{byte(n), byte(i)}); err != nil {
					errCh <- err
					return
				}
				if _, err := rs.SelectMember(ReadPreference{Mode: ReadSecondary}); err != nil {
					errCh <- err
					return
				}
				_ = rs.Status()
				rs.Metrics()
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if errors.Is(err, context.Canceled) {
			continue
		}
		t.Fatal(err)
	}
	staleCfg := rs.Config()
	staleCfg.Version = 1
	if err := rs.Reconfig(staleCfg); err == nil {
		t.Fatal("expected reconfig stale version error")
	}
}
