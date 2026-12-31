package repl

import (
	"bytes"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

type simRegister struct {
	value          []byte
	last           LogIndex
	paddedSnapshot bool
}

func (r *simRegister) Apply(index LogIndex, _ Term, data []byte) error {
	if index <= r.last {
		return fmt.Errorf("apply order %d after %d", index, r.last)
	}
	r.last = index
	r.value = bytes.Clone(data)
	return nil
}
func (r *simRegister) Snapshot() ([]byte, error) {
	if r.paddedSnapshot {
		return append(append(bytes.Clone(r.value), 0), make([]byte, 1100000)...), nil
	}
	return bytes.Clone(r.value), nil
}
func (r *simRegister) RestoreSnapshot(data []byte) error {
	if r.paddedSnapshot {
		data = bytes.TrimRight(data, "\x00")
	}
	r.value = bytes.Clone(data)
	return nil
}

func makeSimulation(t *testing.T, ids []NodeID, membership RaftMembership, padded bool) (*RaftSimulation, map[NodeID]*simRegister) {
	t.Helper()
	state := make(map[NodeID]*simRegister)
	sim, err := NewRaftSimulation(t.TempDir(), 29, func(id NodeID) ApplyStateMachine {
		r := &simRegister{paddedSnapshot: padded}
		state[id] = r
		return r
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := sim.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, id := range ids {
		cfg := DefaultRaftConfig()
		cfg.NodeID = id
		cfg.Seed = 77
		cfg.Membership = membership
		if err = sim.Add(cfg); err != nil {
			t.Fatal(err)
		}
	}
	return sim, state
}

func simStep(t *testing.T, sim *RaftSimulation, steps int) {
	t.Helper()
	for range steps {
		if err := sim.Advance(10*time.Millisecond, 2500); err != nil {
			t.Fatal(err)
		}
	}
}
func simLeader(t *testing.T, sim *RaftSimulation, ids []NodeID, minTerm Term) *RaftNode {
	t.Helper()
	for range 180 {
		simStep(t, sim, 1)
		leaders := map[Term]NodeID{}
		for _, id := range sim.ids {
			if node := sim.Node(id); node != nil {
				status := node.Status()
				if status.Role == RoleLeader {
					if old := leaders[status.Term]; old != 0 && old != id {
						t.Fatalf("two leaders in term %d: %d and %d", status.Term, old, id)
					}
					leaders[status.Term] = id
				}
			}
		}
		for _, id := range ids {
			if n := sim.Node(id); n != nil && n.Status().Role == RoleLeader && n.Status().Term >= minTerm {
				return n
			}
		}
	}
	for _, id := range sim.ids {
		if n := sim.Node(id); n != nil {
			t.Log(n.Status())
		}
	}
	t.Fatal("no leader elected")
	return nil
}
func simPropose(t *testing.T, sim *RaftSimulation, node *RaftNode, value string) LogIndex {
	t.Helper()
	index, _, err := node.StartProposal([]byte(value))
	if err != nil {
		t.Fatal(err)
	}
	for range 100 {
		simStep(t, sim, 1)
		if node.Status().Applied >= index {
			return index
		}
	}
	t.Fatalf("proposal %d did not commit: %+v", index, node.Status())
	return 0
}

func TestRaftPartitionSnapshotAndLinearizability(t *testing.T) {
	ids := []NodeID{1, 2, 3}
	sim, state := makeSimulation(t, ids, RaftMembership{Voters: ids}, true)
	sim.Faults(45, 190, true)
	first := simLeader(t, sim, ids, 1)
	firstID, term := first.Status().ID, first.Status().Term
	a := simPropose(t, sim, first, "first")
	simStep(t, sim, 40)
	var other []NodeID
	for _, id := range ids {
		if id != firstID {
			other = append(other, id)
		}
	}
	sim.Partition([]NodeID{firstID}, other)
	_, read, err := first.startRead()
	if err != nil {
		t.Fatal(err)
	}
	lost, _, err := first.StartProposal([]byte("uncommitted"))
	if err != nil {
		t.Fatal(err)
	}
	second := simLeader(t, sim, other, term+1)
	if first.Status().Applied >= lost {
		t.Fatal("minority committed a write")
	}
	select {
	case result := <-read:
		t.Fatalf("minority read barrier completed: %+v", result)
	default:
	}
	if string(state[second.Status().ID].value) != "first" {
		t.Fatal("new leader lost committed write")
	}
	b := simPropose(t, sim, second, "second")
	_, barrier, err := second.startRead()
	if err != nil {
		t.Fatal(err)
	}
	simStep(t, sim, 30)
	select {
	case result := <-barrier:
		if result.Err != nil || result.Index < b {
			t.Fatalf("bad read barrier %+v", result)
		}
	default:
		t.Fatal("majority read did not complete")
	}
	readValue := string(state[second.Status().ID].value)
	ok, err := CheckRegisterLinearizability("", []RegisterOperation{
		{Start: 1, End: 2, Write: true, Value: "first"}, {Start: 3, Write: true, Value: "uncommitted"},
		{Start: 4, End: 5, Write: true, Value: "second"}, {Start: 6, End: 7, Value: readValue},
	})
	if !ok || err != nil || a >= b || readValue != "second" {
		t.Fatalf("history failed %v %v read %q", ok, err, readValue)
	}
	if err = second.Snapshot(); err != nil {
		t.Fatal(err)
	}
	if err = sim.Crash(firstID); err != nil {
		t.Fatal(err)
	}
	if err = sim.Rejoin(firstID); err != nil {
		t.Fatal(err)
	}
	sim.Heal()
	sim.Faults(0, 100, true)
	simStep(t, sim, 80)
	for _, id := range ids {
		if string(state[id].value) != "second" {
			t.Fatalf("node %d converged to %q", id, state[id].value)
		}
	}
	if sim.Node(firstID).Status().Snapshot < b {
		t.Fatal("lagging member did not install chunked snapshot")
	}
	if err = sim.Crash(firstID); err != nil {
		t.Fatal(err)
	}
	if err = sim.Rejoin(firstID); err != nil {
		t.Fatal(err)
	}
	if string(state[firstID].value) != "second" {
		t.Fatal("snapshot was lost after reopen")
	}
}

func TestRaftJointMembershipAndTransfer(t *testing.T) {
	old := []NodeID{1, 2, 3}
	next := []NodeID{3, 4, 5}
	sim, _ := makeSimulation(t, []NodeID{1, 2, 3, 4, 5}, RaftMembership{Voters: old, Learners: []NodeID{4, 5}}, false)
	leader := simLeader(t, sim, old, 1)
	simPropose(t, sim, leader, "initial")
	sim.Partition(old, []NodeID{4, 5})
	index, err := leader.ChangeMembership(RaftMembership{Voters: next, Learners: []NodeID{2}})
	if err != nil {
		t.Fatal(err)
	}
	simStep(t, sim, 30)
	if leader.Status().Commit >= index {
		t.Fatal("joint membership committed without new majority")
	}
	if _, err = leader.ChangeMembership(RaftMembership{Voters: old}); err == nil {
		t.Fatal("accepted second concurrent joint config")
	}
	sim.Heal()
	simStep(t, sim, 100)
	current := simLeader(t, sim, next, 1)
	if s := current.Status(); !slices.Equal(s.Voters, next) || len(s.JointVoters) != 0 || !slices.Equal(s.Learners, []NodeID{2}) {
		t.Fatalf("final membership %+v", s)
	}
	simPropose(t, sim, current, "final")
	simStep(t, sim, 20)
	var target NodeID
	for _, id := range next {
		if id != current.Status().ID {
			target = id
			break
		}
	}
	term := current.Status().Term
	if err = current.TransferLeadership(target); err != nil {
		t.Fatal(err)
	}
	transferred := simLeader(t, sim, []NodeID{target}, term+1)
	if transferred.Status().ID != target {
		t.Fatal("transfer did not elect target")
	}
	simPropose(t, sim, transferred, "transferred")
	// All active voters have matching terms and commands on every common index.
	simStep(t, sim, 30)
	for _, id := range next {
		a, b := sim.Node(id), transferred
		for i := LogIndex(1); i <= min(a.Status().Last, b.Status().Last); i++ {
			x, xok, xe := a.log.Entry(i)
			y, yok, ye := b.log.Entry(i)
			if xe != nil || ye != nil || !xok || !yok || x.Term != y.Term || !bytes.Equal(x.Command, y.Command) {
				t.Fatalf("log mismatch node %d index %d", id, i)
			}
		}
	}
}

func TestRaftSingleVoterConcurrentProposals(t *testing.T) {
	sim, _ := makeSimulation(t, []NodeID{1}, RaftMembership{Voters: []NodeID{1}}, false)
	n := simLeader(t, sim, []NodeID{1}, 1)
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			if _, err := n.Propose([]byte(fmt.Sprint(i))); err != nil {
				t.Error(err)
			}
			if index, err := n.ReadIndex(); err != nil || index == 0 {
				t.Errorf("read index %d %v", index, err)
			}
		})
	}
	wg.Wait()
	if s := n.Status(); s.Commit != 13 || s.Applied != s.Commit {
		t.Fatalf("status %+v", s)
	}
}

func TestRegisterCheckerRejectsStaleAndAllowsOverlap(t *testing.T) {
	ok, err := CheckRegisterLinearizability("0", []RegisterOperation{{Start: 1, End: 2, Write: true, Value: "1"}, {Start: 3, End: 4, Value: "0"}})
	if err != nil || ok {
		t.Fatalf("stale read accepted %v %v", ok, err)
	}
	ok, err = CheckRegisterLinearizability("0", []RegisterOperation{{Start: 1, End: 4, Write: true, Value: "1"}, {Start: 2, End: 3, Value: "0"}})
	if err != nil || !ok {
		t.Fatalf("overlap rejected %v %v", ok, err)
	}
}

func TestRaftOverwritesUncommittedConflictingSuffix(t *testing.T) {
	ids := []NodeID{1, 2, 3}
	sim, state := makeSimulation(t, ids, RaftMembership{Voters: ids}, false)
	leader := simLeader(t, sim, ids, 1)
	simPropose(t, sim, leader, "retained")
	simStep(t, sim, 15)
	old := leader.Status()
	var majority []NodeID
	for _, id := range ids {
		if id != old.ID {
			majority = append(majority, id)
		}
	}
	sim.Partition([]NodeID{old.ID}, majority)
	lost, _, err := leader.StartProposal([]byte("uncommitted"))
	if err != nil {
		t.Fatal(err)
	}
	newLeader := simLeader(t, sim, majority, old.Term+1)
	index := simPropose(t, sim, newLeader, "committed")
	sim.Heal()
	simStep(t, sim, 40)
	if string(state[old.ID].value) != "committed" || leader.Status().Commit != index {
		t.Fatal("former leader did not converge")
	}
	entry, ok, err := leader.log.Entry(lost)
	if err != nil || !ok || entry.Term == old.Term || bytes.Contains(entry.Command, []byte("uncommitted")) {
		t.Fatalf("incorrect surviving suffix %+v %v %v", entry, ok, err)
	}
}
