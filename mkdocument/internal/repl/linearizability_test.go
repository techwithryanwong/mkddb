package repl

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// M8-09: linearizability checker tests on client operations.

func TestLinearizabilityCheckerHistories(t *testing.T) {
	// Sequential read-your-writes history.
	ok, err := CheckRegisterLinearizability("0", []RegisterOperation{
		{Start: 1, End: 2, Write: true, Value: "1"},
		{Start: 3, End: 4, Value: "1"},
		{Start: 5, End: 6, Write: true, Value: "2"},
		{Start: 7, End: 8, Value: "2"},
	})
	if err != nil || !ok {
		t.Fatalf("sequential history rejected: ok=%v err=%v", ok, err)
	}

	// A read that happens strictly after a completed write must see that write.
	ok, err = CheckRegisterLinearizability("0", []RegisterOperation{
		{Start: 1, End: 2, Write: true, Value: "1"},
		{Start: 3, End: 4, Value: "0"},
	})
	if err != nil || ok {
		t.Fatalf("stale read accepted: ok=%v err=%v", ok, err)
	}

	// A read overlapping a write may observe either the old or the new value.
	for _, val := range []string{"0", "1"} {
		ok, err = CheckRegisterLinearizability("0", []RegisterOperation{
			{Start: 1, End: 4, Write: true, Value: "1"},
			{Start: 2, End: 3, Value: val},
		})
		if err != nil || !ok {
			t.Fatalf("overlapping read %q rejected: ok=%v err=%v", val, ok, err)
		}
	}

	// Overlapping concurrent writes with reads observing either order.
	ok, err = CheckRegisterLinearizability("", []RegisterOperation{
		{Start: 1, End: 4, Write: true, Value: "a"},
		{Start: 2, End: 5, Write: true, Value: "b"},
		{Start: 3, End: 6, Value: "b"},
	})
	if err != nil || !ok {
		t.Fatalf("concurrent writes history rejected: ok=%v err=%v", ok, err)
	}

	// Incomplete operations may be linearized before or after reads.
	ok, err = CheckRegisterLinearizability("0", []RegisterOperation{
		{Start: 1, End: 2, Write: true, Value: "1"},
		{Start: 3, Write: true, Value: "2"}, // incomplete: may be ignored or included
		{Start: 4, End: 5, Value: "1"},
	})
	if err != nil || !ok {
		t.Fatalf("incomplete operation rejected: ok=%v err=%v", ok, err)
	}
	ok, err = CheckRegisterLinearizability("0", []RegisterOperation{
		{Start: 1, Write: true, Value: "1"}, // incomplete must be included to explain read
		{Start: 2, End: 3, Value: "1"},
	})
	if err != nil || !ok {
		t.Fatalf("incomplete write explanation rejected: ok=%v err=%v", ok, err)
	}

	// A history observing a value never written is rejected.
	ok, err = CheckRegisterLinearizability("0", []RegisterOperation{
		{Start: 1, End: 2, Write: true, Value: "1"},
		{Start: 3, End: 4, Value: "ghost"},
	})
	if err != nil || ok {
		t.Fatalf("ghost read accepted: ok=%v err=%v", ok, err)
	}

	// Invalid intervals and checker limits.
	if _, err = CheckRegisterLinearizability("0", []RegisterOperation{{Start: 0, End: 1, Value: "0"}}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("zero start err = %v", err)
	}
	if _, err = CheckRegisterLinearizability("0", []RegisterOperation{{Start: 5, End: 3, Value: "0"}}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("backwards end err = %v", err)
	}
	tooMany := make([]RegisterOperation, 64)
	for i := range tooMany {
		tooMany[i] = RegisterOperation{Start: uint64(2*i + 1), End: uint64(2*i + 2), Write: true, Value: fmt.Sprintf("%d", i)}
	}
	if _, err = CheckRegisterLinearizability("0", tooMany); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("64-op history err = %v", err)
	}
}

// TestLinearizabilityExpectedCells checks multi-op histories including a
// real-time ordered stale read rejection and overlapping linearizable cases.
func TestLinearizabilityExpectedCells(t *testing.T) {
	history := []RegisterOperation{
		{Start: 1, End: 2, Write: true, Value: "a"},
		{Start: 3, End: 4, Write: true, Value: "b"},
		{Start: 5, End: 6, Value: "a"},
	}
	ok, err := CheckRegisterLinearizability("0", history)
	if err != nil || ok {
		t.Fatalf("history with stale final read accepted: ok=%v err=%v", ok, err)
	}
	// Fix the last read to the latest write and it becomes valid.
	history[2].Value = "b"
	ok, err = CheckRegisterLinearizability("0", history)
	if err != nil || !ok {
		t.Fatalf("valid sequential history rejected: ok=%v err=%v", ok, err)
	}
	// Overlapping writes can be linearized in either order to explain the read.
	overlap := []RegisterOperation{
		{Start: 1, End: 6, Write: true, Value: "a"},
		{Start: 2, End: 4, Value: "0"},
		{Start: 3, End: 7, Write: true, Value: "b"},
		{Start: 5, End: 8, Value: "b"},
		{Start: 9, End: 10, Value: "a"},
	}
	ok, err = CheckRegisterLinearizability("0", overlap)
	if err != nil || !ok {
		t.Fatalf("valid overlapping history rejected: ok=%v err=%v", ok, err)
	}
}

// TestLinearizabilityClientOpsAcrossReplicaSetFailover runs write/read client
// operations on a replica set through a primary failure and verifies the
// recorded history is linearizable.
func TestLinearizabilityClientOpsAcrossReplicaSetFailover(t *testing.T) {
	rs := NewReplicaSet()
	var clockMu sync.Mutex
	nowT := time.Unix(1000, 0)
	rs.SetClock(func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return nowT
	})
	if err := rs.Initiate(rsTestConfig()); err != nil {
		t.Fatal(err)
	}

	event := uint64(0)
	next := func() uint64 { event++; return event }
	history := []RegisterOperation{}
	current := ""
	committed := []string{}

	doWrite := func(val string) {
		primary := rs.Primary()
		if primary == 0 {
			t.Fatal("no primary for write")
		}
		start := next()
		res, err := rs.Write(primary, []byte(val))
		if err != nil {
			t.Fatalf("write %s on primary %d: %v", val, primary, err)
		}
		end := next()
		history = append(history, RegisterOperation{Start: start, End: end, Write: true, Value: val})
		committed = append(committed, val)
		current = val
		if res.Index != uint64(len(committed)) {
			t.Fatalf("write index = %d, want %d", res.Index, len(committed))
		}
	}
	doRead := func() string {
		pref := ReadPreference{Mode: ReadPrimaryPreferred}
		member, err := rs.SelectMember(pref)
		if err != nil {
			t.Fatalf("select read member: %v", err)
		}
		start := next()
		ops, err := rs.AppliedOps(member)
		if err != nil {
			t.Fatal(err)
		}
		val := ""
		if len(ops) > 0 {
			val = string(ops[len(ops)-1])
		}
		end := next()
		history = append(history, RegisterOperation{Start: start, End: end, Write: false, Value: val})
		if val != current {
			t.Fatalf("read on member %d returned %q, want %q", member, val, current)
		}
		return val
	}

	doWrite("w1")
	doRead()
	doWrite("w2")
	doRead()

	// Kill the primary and measure failover; the new primary must retain every
	// committed write.
	oldPrimary := rs.Primary()
	rs.mu.Lock()
	oldTerm := rs.term
	rs.mu.Unlock()
	startTime := time.Now()
	if err := rs.Fail(oldPrimary); err != nil {
		t.Fatal(err)
	}
	newPrimary := rs.Primary()
	failover := time.Since(startTime)
	if newPrimary == 0 || newPrimary == oldPrimary {
		t.Fatalf("failover did not elect a new primary: old=%d new=%d", oldPrimary, newPrimary)
	}
	if newPrimary != 2 {
		// Priority 2 member wins; if it was the failed one the highest remaining runs.
	}
	if rs.Term() <= oldTerm {
		t.Fatalf("failover did not advance term: %d -> %d", oldTerm, rs.Term())
	}
	if failover > 2*time.Second {
		t.Fatalf("replica set failover latency %v exceeds 2s BENCHMARKS target", failover)
	}
	t.Logf("replica-set failover latency: %v (BENCHMARKS target < 2s)", failover)

	// Old primary rejects writes after failover.
	if _, err := rs.Write(oldPrimary, []byte("stale")); err == nil || (!IsNotPrimary(err) && !IsPrimarySteppedDown(err)) {
		t.Fatalf("stale primary write err = %v", err)
	}
	ops, err := rs.AppliedOps(newPrimary)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 2 || string(ops[0]) != "w1" || string(ops[1]) != "w2" {
		t.Fatalf("new primary lost committed writes: %v", ops)
	}
	current = string(ops[len(ops)-1])

	doWrite("w3")
	doRead()
	doWrite("w4")
	doRead()

	// Recover the old primary and confirm it catches up.
	if err := rs.Recover(oldPrimary); err != nil {
		t.Fatal(err)
	}
	ops, err = rs.AppliedOps(oldPrimary)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != len(committed) {
		t.Fatalf("recovered member ops = %d, want %d", len(ops), len(committed))
	}
	for i, v := range committed {
		if string(ops[i]) != v {
			t.Fatalf("recovered member op %d = %q, want %q", i, string(ops[i]), v)
		}
	}

	ok, err := CheckRegisterLinearizability("", history)
	if err != nil || !ok {
		t.Fatalf("replica-set client history is not linearizable: ok=%v err=%v history=%+v", ok, err, history)
	}
}

// TestLinearizabilityRaftClientReadIndexHistory drives overlapping client
// write and read-index operations against a 3-node Raft simulation and checks
// the resulting history with the linearizability checker.
func TestLinearizabilityRaftClientReadIndexHistory(t *testing.T) {
	ids := []NodeID{1, 2, 3}
	sim, state := makeSimulation(t, ids, RaftMembership{Voters: ids}, false)
	leader := simLeader(t, sim, ids, 1)
	leaderID := leader.Status().ID

	event := uint64(0)
	next := func() uint64 { event++; return event }
	history := make([]RegisterOperation, 0, 24)
	lastCommitted := ""

	for i := 0; i < 12; i++ {
		val := fmt.Sprintf("v%d", i)
		writeStart := next()
		idx, _, err := leader.StartProposal([]byte(val))
		if err != nil {
			t.Fatalf("proposal %d: %v", i, err)
		}
		readStart := next()
		_, readCh, err := leader.startRead()
		if err != nil {
			t.Fatalf("read start %d: %v", i, err)
		}
		writeEnd, readEnd := uint64(0), uint64(0)
		readVal := ""
		for step := 0; step < 200 && (writeEnd == 0 || readEnd == 0); step++ {
			if err := sim.Advance(10*time.Millisecond, 2000); err != nil {
				t.Fatalf("advance: %v", err)
			}
			if readEnd == 0 {
				select {
				case res := <-readCh:
					if res.Err != nil {
						t.Fatalf("read barrier %d: %v", i, res.Err)
					}
					readVal = string(state[leaderID].value)
					readEnd = next()
				default:
				}
			}
			if writeEnd == 0 && leader.Status().Applied >= idx {
				writeEnd = next()
			}
		}
		if writeEnd == 0 || readEnd == 0 {
			t.Fatalf("iteration %d did not complete (writeEnd=%d readEnd=%d)", i, writeEnd, readEnd)
		}
		// A completed write in this single-leader sequence must be applied and
		// become the latest committed value.
		lastCommitted = val
		history = append(history,
			RegisterOperation{Start: writeStart, End: writeEnd, Write: true, Value: val},
			RegisterOperation{Start: readStart, End: readEnd, Write: false, Value: readVal},
		)
		if readVal != lastCommitted && readVal != fmt.Sprintf("v%d", i-1) && !(i == 0 && readVal == "") {
			t.Fatalf("iteration %d read unexpected value %q (last committed %q)", i, readVal, lastCommitted)
		}
	}
	if len(history) > 63 {
		t.Fatalf("test history too large for checker: %d", len(history))
	}
	ok, err := CheckRegisterLinearizability("", history)
	if err != nil || !ok {
		t.Fatalf("Raft read-index client history is not linearizable: ok=%v err=%v", ok, err)
	}
}

// TestRegisterCheckerConcurrentClientsOverlaps checks that concurrent client
// read/write histories from ReplicaSet operations satisfy linearizability even
// when a read races a write.
func TestRegisterCheckerConcurrentClientsOverlaps(t *testing.T) {
	rs := rsTestMustInitiate(t, rsTestConfig())
	primary := rs.Primary()

	var mu sync.Mutex
	var seq atomic.Uint64
	next := func() uint64 { return seq.Add(1) }
	history := []RegisterOperation{}
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := 0; i < 8; i++ {
			val := fmt.Sprintf("c%d", i)
			start := next()
			if _, err := rs.Write(primary, []byte(val)); err != nil {
				t.Errorf("write %d: %v", i, err)
				return
			}
			end := next()
			mu.Lock()
			history = append(history, RegisterOperation{Start: start, End: end, Write: true, Value: val})
			mu.Unlock()
		}
	})
	wg.Go(func() {
		for i := 0; i < 8; i++ {
			start := next()
			ops, err := rs.AppliedOps(primary)
			if err != nil {
				t.Errorf("read ops: %v", err)
				return
			}
			val := ""
			if len(ops) > 0 {
				val = string(ops[len(ops)-1])
			}
			end := next()
			mu.Lock()
			history = append(history, RegisterOperation{Start: start, End: end, Write: false, Value: val})
			mu.Unlock()
		}
	})
	wg.Wait()
	if len(history) > 63 {
		t.Fatalf("history too large: %d", len(history))
	}
	ok, err := CheckRegisterLinearizability("", history)
	if err != nil || !ok {
		t.Fatalf("concurrent read/write history is not linearizable: ok=%v err=%v", ok, err)
	}
	// Verify all writes were applied in order.
	ops, _ := rs.AppliedOps(primary)
	if len(ops) != 8 {
		t.Fatalf("applied ops = %d, want 8", len(ops))
	}
	for i, op := range ops {
		if string(op) != fmt.Sprintf("c%d", i) {
			t.Fatalf("applied op %d = %q", i, op)
		}
	}
}

var (
	_ = context.Background
	_ = errors.New
)
