package repl

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"sort"
	"testing"
	"time"
)

// M8-09: replica-set chaos & linearizability acceptance.
//
// This file exercises deterministic seeded fault scenarios over the in-process
// Raft simulation harness: kill/partition/rejoin of the leader, failover latency
// against the BENCHMARKS <2s target, replication lag metrics, convergence with
// no committed write lost, and harness cleanup/determinism. Oplog and
// change-stream acceptance (including resume across restarts) lives in
// oplog_test.go and changestream_test.go.

const (
	// BENCHMARKS.md: 3-node replica set failover target < 2s.
	chaosFailoverTarget = 2 * time.Second
	chaosStep           = 10 * time.Millisecond
)

// chaosState tracks the full applied command history of a simulated node.
type chaosState struct {
	last   LogIndex
	values []string
	padded bool
}

type chaosSnapshot struct {
	Last   LogIndex `json:"last"`
	Values []string `json:"values"`
}

func (s *chaosState) Apply(index LogIndex, _ Term, data []byte) error {
	if index <= s.last {
		return fmt.Errorf("out-of-order apply %d after %d", index, s.last)
	}
	s.last = index
	s.values = append(s.values, string(data))
	return nil
}

func (s *chaosState) Snapshot() ([]byte, error) {
	b, err := json.Marshal(chaosSnapshot{Last: s.last, Values: s.values})
	if err != nil {
		return nil, err
	}
	if s.padded {
		b = append(b, make([]byte, 1_100_000)...)
	}
	return b, nil
}

func (s *chaosState) RestoreSnapshot(data []byte) error {
	data = bytes.TrimRight(data, "\x00")
	var snap chaosSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return err
	}
	s.last = snap.Last
	s.values = append([]string(nil), snap.Values...)
	return nil
}

func (s *chaosState) Value() string {
	if len(s.values) == 0 {
		return ""
	}
	return s.values[len(s.values)-1]
}

func (s *chaosState) Values() []string { return append([]string(nil), s.values...) }

type chaosCluster struct {
	sim   *RaftSimulation
	ids   []NodeID
	state map[NodeID]*chaosState
	seed  uint64
}

func newChaosCluster(t *testing.T, seed uint64, ids []NodeID, padded bool) *chaosCluster {
	t.Helper()
	c := &chaosCluster{ids: append([]NodeID(nil), ids...), state: map[NodeID]*chaosState{}, seed: seed}
	sim, err := NewRaftSimulation(t.TempDir(), seed, func(id NodeID) ApplyStateMachine {
		st := &chaosState{padded: padded}
		c.state[id] = st
		return st
	})
	if err != nil {
		t.Fatalf("new simulation: %v", err)
	}
	c.sim = sim
	t.Cleanup(func() {
		if err := sim.Close(); err != nil {
			t.Errorf("simulation close: %v", err)
		}
	})
	for _, id := range ids {
		cfg := DefaultRaftConfig()
		cfg.NodeID = id
		cfg.Seed = seed
		cfg.Membership = RaftMembership{Voters: ids}
		if err := sim.Add(cfg); err != nil {
			t.Fatalf("add node %d: %v", id, err)
		}
	}
	return c
}

// findLeader returns the highest-term live leader, excluding id. It enforces
// the Raft safety invariant of at most one leader per term.
func (c *chaosCluster) findLeader(t *testing.T, exclude NodeID, minTerm Term) *RaftNode {
	t.Helper()
	var found *RaftNode
	leadersByTerm := map[Term]NodeID{}
	for _, id := range c.ids {
		n := c.sim.Node(id)
		if n == nil {
			continue
		}
		st := n.Status()
		if st.Failure != nil || st.Role != RoleLeader || id == exclude || st.Term < minTerm {
			continue
		}
		if prev, ok := leadersByTerm[st.Term]; ok && prev != id {
			t.Fatalf("split brain: two leaders in term %d: %d and %d", st.Term, prev, id)
		}
		leadersByTerm[st.Term] = id
		if found == nil || st.Term > found.Status().Term {
			found = n
		}
	}
	return found
}

// waitLeader advances the simulation until a leader (excluding exclude) is
// elected, returning the simulated failover latency.
func (c *chaosCluster) waitLeader(t *testing.T, exclude NodeID, minTerm Term, maxSteps int) (*RaftNode, time.Duration) {
	t.Helper()
	start := c.sim.Now()
	for step := 0; step < maxSteps; step++ {
		if n := c.findLeader(t, exclude, minTerm); n != nil {
			return n, c.sim.Now().Sub(start)
		}
		if err := c.sim.Advance(chaosStep, 4000); err != nil {
			t.Fatalf("advance: %v", err)
		}
	}
	t.Fatalf("no leader elected within %d steps (sim time %v)", maxSteps, c.sim.Now())
	return nil, 0
}

func (c *chaosCluster) advance(t *testing.T, steps int) {
	t.Helper()
	for i := 0; i < steps; i++ {
		if err := c.sim.Advance(chaosStep, 4000); err != nil {
			t.Fatalf("advance: %v", err)
		}
	}
}

func (c *chaosCluster) converge(t *testing.T, maxSteps int) []string {
	t.Helper()
	for step := 0; step < maxSteps; step++ {
		if err := c.sim.Advance(20*time.Millisecond, 6000); err != nil {
			t.Fatalf("converge advance: %v", err)
		}
		ready := true
		haveRef := false
		var ref []string
		for _, id := range c.ids {
			n := c.sim.Node(id)
			if n == nil {
				ready = false
				break
			}
			st := n.Status()
			if st.Failure != nil || st.Applied < st.Commit {
				ready = false
				break
			}
			vals := c.state[id].Values()
			if !haveRef {
				ref, haveRef = vals, true
			} else if !slices.Equal(ref, vals) {
				ready = false
				break
			}
		}
		if ready {
			return ref
		}
	}
	for _, id := range c.ids {
		if n := c.sim.Node(id); n != nil {
			t.Logf("node %d status=%+v values=%v", id, n.Status(), c.state[id].Values())
		} else {
			t.Logf("node %d crashed", id)
		}
	}
	t.Fatalf("cluster did not converge within %d steps", maxSteps)
	return nil
}

func chaosCommandPayload(e RaftEntry) ([]byte, bool) {
	if len(e.Command) == 0 || e.Command[0] != raftCommand {
		return nil, false
	}
	return e.Command[1:], true
}

// chaosHistory tracks client operations, confirmed committed writes, pending
// uncommitted proposals, and the register linearizability history.
type chaosHistory struct {
	event     uint64
	ops       []RegisterOperation
	pending   map[chaosPendingKey]chaosPending
	confirmed map[chaosPendingKey]string
}

type chaosPendingKey struct {
	index LogIndex
	term  Term
}

type chaosPending struct {
	index LogIndex
	term  Term
	value string
	start uint64
}

func newChaosHistory() *chaosHistory {
	return &chaosHistory{
		pending:   map[chaosPendingKey]chaosPending{},
		confirmed: map[chaosPendingKey]string{},
	}
}

func (h *chaosHistory) nextEvent() uint64 {
	h.event++
	return h.event
}

// observe updates pending proposals against the leader's current log/commit.
func (h *chaosHistory) observe(leader *RaftNode) {
	if leader == nil || leader.log == nil {
		return
	}
	st := leader.Status()
	if st.Failure != nil {
		return
	}
	for key, p := range h.pending {
		e, ok, err := leader.log.Entry(p.index)
		if err != nil {
			continue
		}
		if ok {
			payload, isCmd := chaosCommandPayload(e)
			if e.Term != p.term || !isCmd || string(payload) != p.value {
				// Overwritten by another leader's suffix: the proposal was never
				// committed and its client never received success.
				delete(h.pending, key)
				continue
			}
			if st.Commit >= p.index && st.Applied >= p.index {
				h.confirmed[key] = p.value
				end := h.nextEvent()
				h.ops = append(h.ops, RegisterOperation{Start: p.start, End: end, Write: true, Value: p.value})
				delete(h.pending, key)
			}
		} else if st.Last > p.index {
			// Entry compacted into a snapshot without being observed; if it had
			// committed it would already have been applied/confirmed.
			delete(h.pending, key)
		}
	}
}

func (h *chaosHistory) writeConfirmed(t *testing.T, c *chaosCluster, leaderPtr **RaftNode, val string) {
	t.Helper()
	for attempt := 0; attempt < 8; attempt++ {
		leader := *leaderPtr
		if leader == nil {
			l, _ := c.waitLeader(t, 0, 1, 500)
			*leaderPtr = l
			leader = l
		}
		start := h.nextEvent()
		idx, term, err := leader.StartProposal([]byte(val))
		if err != nil {
			*leaderPtr = nil
			continue
		}
		key := chaosPendingKey{index: idx, term: term}
		h.pending[key] = chaosPending{index: idx, term: term, value: val, start: start}
		for step := 0; step < 250; step++ {
			if err := c.sim.Advance(chaosStep, 4000); err != nil {
				t.Fatalf("advance: %v", err)
			}
			if nl := c.findLeader(t, 0, 1); nl != nil {
				*leaderPtr = nl
				h.observe(nl)
			} else {
				h.observe(*leaderPtr)
			}
			if _, done := h.confirmed[key]; done {
				return
			}
			if _, abandoned := h.pending[key]; !abandoned {
				break // overwritten; retry the client write
			}
		}
		// If the proposal is still pending, continue advancing after electing a
		// stable leader rather than silently dropping the client operation.
		if _, still := h.pending[key]; still {
			if l := c.findLeader(t, 0, 1); l != nil {
				h.observe(l)
				if _, done := h.confirmed[key]; done {
					return
				}
			}
		} else {
			continue
		}
	}
	t.Fatalf("write %q did not commit after retries (pending=%d confirmed=%d)", val, len(h.pending), len(h.confirmed))
}

// readBarrier performs a linearizable read via ReadIndex and records it.
func (h *chaosHistory) readBarrier(t *testing.T, c *chaosCluster, leaderPtr **RaftNode) string {
	t.Helper()
	for attempt := 0; attempt < 6; attempt++ {
		leader := *leaderPtr
		if leader == nil {
			l, _ := c.waitLeader(t, 0, 1, 500)
			*leaderPtr = l
			leader = l
		}
		id := leader.Status().ID
		start := h.nextEvent()
		if _, ch, err := leader.startRead(); err != nil {
			*leaderPtr = nil
			continue
		} else {
			for step := 0; step < 100; step++ {
				if err := c.sim.Advance(chaosStep, 4000); err != nil {
					t.Fatalf("advance: %v", err)
				}
				select {
				case res := <-ch:
					if res.Err != nil {
						*leaderPtr = nil
						step = 100 // retry with a stable leader
						continue
					}
					val := c.state[id].Value()
					end := h.nextEvent()
					h.ops = append(h.ops, RegisterOperation{Start: start, End: end, Write: false, Value: val})
					return val
				default:
				}
			}
		}
	}
	t.Fatal("read index barrier did not complete")
	return ""
}

func sortedConfirmed(h *chaosHistory) []string {
	keys := make([]chaosPendingKey, 0, len(h.confirmed))
	for k := range h.confirmed {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].index < keys[j].index })
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = h.confirmed[k]
	}
	return out
}

func assertNoCommittedWriteLost(t *testing.T, confirmed, final []string) {
	t.Helper()
	if len(confirmed) == 0 {
		t.Fatal("no committed writes were recorded")
	}
	pos := 0
	for _, val := range confirmed {
		found := false
		for pos < len(final) {
			if final[pos] == val {
				found = true
				pos++
				break
			}
			pos++
		}
		if !found {
			t.Fatalf("committed write %q lost from final state %v (confirmed %v)", val, final, confirmed)
		}
	}
}

// TestChaosKillRejoinLeaderSeeded exercises seeded kill/rejoin leader scenarios
// across different fault rates and snapshot padding, measuring failover
// latency and verifying no committed write is lost.
func TestChaosKillRejoinLeaderSeeded(t *testing.T) {
	ids := []NodeID{1, 2, 3}
	var latencies []time.Duration
	for seed := uint64(1); seed <= 4; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			c := newChaosCluster(t, seed*1000+7, ids, seed%2 == 0)
			c.sim.Faults(uint32(8+seed*3), uint32(20+seed*5), seed%3 == 0)
			leader, _ := c.waitLeader(t, 0, 1, 200)
			h := newChaosHistory()

			h.writeConfirmed(t, c, &leader, fmt.Sprintf("s%d-w0", seed))
			read1 := h.readBarrier(t, c, &leader)
			if read1 != fmt.Sprintf("s%d-w0", seed) {
				t.Fatalf("read after write = %q", read1)
			}

			for round := 0; round < 2; round++ {
				cur := leader.Status()
				oldID, oldTerm := cur.ID, cur.Term
				if err := c.sim.Crash(oldID); err != nil {
					t.Fatalf("crash leader %d: %v", oldID, err)
				}
				newLeader, latency := c.waitLeader(t, oldID, oldTerm+1, 600)
				if latency > chaosFailoverTarget {
					t.Fatalf("failover latency %v exceeds BENCHMARKS target %v", latency, chaosFailoverTarget)
				}
				latencies = append(latencies, latency)
				leader = newLeader
				h.observe(leader)
				t.Logf("seed %d round %d: crash node %d -> leader %d in %v", seed, round, oldID, leader.Status().ID, latency)

				// Client succeeds on the new primary and reads its own write.
				val := fmt.Sprintf("s%d-r%d", seed, round)
				h.writeConfirmed(t, c, &leader, val)
				if got := h.readBarrier(t, c, &leader); got != val {
					t.Fatalf("read after failover = %q, want %q", got, val)
				}

				// Rejoin the crashed node and ensure it catches up.
				if err := c.sim.Rejoin(oldID); err != nil {
					t.Fatalf("rejoin %d: %v", oldID, err)
				}
				c.advance(t, 50)
				if oldNode := c.sim.Node(oldID); oldNode == nil || oldNode.Status().Failure != nil {
					t.Fatalf("rejoined node %d unavailable", oldID)
				} else if got := c.state[oldID].Value(); got != val {
					// Allow additional ticks for catch-up replication under packet loss.
					c.advance(t, 100)
					if got := c.state[oldID].Value(); got != val {
						t.Fatalf("rejoined node %d state = %q, want %q (status %+v)", oldID, got, val, oldNode.Status())
					}
				}
				leader = c.findLeader(t, 0, 1)
				if leader == nil {
					leader, _ = c.waitLeader(t, 0, 1, 600)
				}
			}

			// Clear faults and verify convergence and no committed write loss.
			c.sim.Faults(0, 0, false)
			c.sim.Heal()
			final := c.converge(t, 600)
			assertNoCommittedWriteLost(t, sortedConfirmed(h), final)
			if len(h.ops) > 63 {
				t.Fatalf("history has %d ops, checker limit 63", len(h.ops))
			}
			ok, err := CheckRegisterLinearizability("", h.ops)
			if err != nil || !ok {
				t.Fatalf("chaos client history not linearizable: ok=%v err=%v ops=%+v", ok, err, h.ops)
			}
			if len(h.pending) != 0 {
				t.Logf("unresolved pending proposals after convergence: %d (overwritten eventually)", len(h.pending))
			}
		})
	}
	reportFailoverLatencies(t, "kill/rejoin", latencies)
}

// TestChaosPartitionRejoinLeaderSeeded isolates the leader from the majority,
// verifies the old leader cannot commit, measures the new leader's failover
// latency, checks replication lag, and verifies convergence after healing.
func TestChaosPartitionRejoinLeaderSeeded(t *testing.T) {
	ids := []NodeID{1, 2, 3}
	var latencies []time.Duration
	for seed := uint64(1); seed <= 3; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			c := newChaosCluster(t, seed*777+11, ids, seed%2 == 1)
			c.sim.Faults(6, 15, true)
			leader, _ := c.waitLeader(t, 0, 1, 200)
			h := newChaosHistory()

			h.writeConfirmed(t, c, &leader, fmt.Sprintf("p%d-before", seed))
			old := leader.Status()
			oldID, oldTerm := old.ID, old.Term
			majority := make([]NodeID, 0, len(ids)-1)
			for _, id := range ids {
				if id != oldID {
					majority = append(majority, id)
				}
			}
			c.sim.Partition([]NodeID{oldID}, majority)

			// The isolated leader may append locally but cannot commit.
			isolatedVal := fmt.Sprintf("p%d-isolated", seed)
			isolatedIdx, _, err := leader.StartProposal([]byte(isolatedVal))
			if err != nil {
				t.Fatalf("isolated proposal: %v", err)
			}
			newLeader, latency := c.waitLeader(t, oldID, oldTerm+1, 600)
			if latency > chaosFailoverTarget {
				t.Fatalf("partition failover latency %v exceeds target %v", latency, chaosFailoverTarget)
			}
			latencies = append(latencies, latency)
			leader = newLeader
			t.Logf("seed %d: isolated node %d -> leader %d in %v", seed, oldID, leader.Status().ID, latency)

			// Old leader's uncommitted write must not be committed anywhere.
			if s := c.sim.Node(oldID).Status(); s.Commit >= isolatedIdx {
				t.Fatalf("isolated leader committed %q without quorum (commit=%d index=%d)", isolatedVal, s.Commit, isolatedIdx)
			}

			// New leader commits a write; the partition minority lags behind.
			newVal := fmt.Sprintf("p%d-after", seed)
			h.writeConfirmed(t, c, &leader, newVal)
			leaderApplied := leader.Status().Applied
			oldNode := c.sim.Node(oldID)
			lag := int64(leaderApplied) - int64(oldNode.Status().Applied)
			if lag <= 0 {
				// Advance the majority a little so the lag is observable even
				// if the minority kept up before the partition.
				h.writeConfirmed(t, c, &leader, fmt.Sprintf("p%d-after2", seed))
				leaderApplied = leader.Status().Applied
				lag = int64(leaderApplied) - int64(oldNode.Status().Applied)
			}
			t.Logf("seed %d: replication lag during partition = %d entries", seed, lag)
			if lag <= 0 {
				t.Fatalf("expected positive replication lag for isolated leader, got %d", lag)
			}

			// Heal and converge; the uncommitted isolated write is discarded.
			c.sim.Faults(0, 0, false)
			c.sim.Heal()
			final := c.converge(t, 800)
			assertNoCommittedWriteLost(t, sortedConfirmed(h), final)
			for _, v := range final {
				if v == isolatedVal {
					t.Fatalf("uncommitted isolated write %q was resurrected in final state %v", isolatedVal, final)
				}
			}
			if len(h.ops) > 63 {
				t.Fatalf("history has %d ops", len(h.ops))
			}
			ok, err := CheckRegisterLinearizability("", h.ops)
			if err != nil || !ok {
				t.Fatalf("partition client history not linearizable: ok=%v err=%v ops=%+v", ok, err, h.ops)
			}
		})
	}
	reportFailoverLatencies(t, "partition/rejoin", latencies)
}

func reportFailoverLatencies(t *testing.T, name string, latencies []time.Duration) {
	t.Helper()
	if len(latencies) == 0 {
		return
	}
	var total time.Duration
	minL, maxL := latencies[0], latencies[0]
	for _, l := range latencies {
		total += l
		if l < minL {
			minL = l
		}
		if l > maxL {
			maxL = l
		}
	}
	avg := time.Duration(int64(total) / int64(len(latencies)))
	t.Logf("%s failover latency metrics: samples=%d min=%v avg=%v max=%v target=%v", name, len(latencies), minL, avg, maxL, chaosFailoverTarget)
	if maxL > chaosFailoverTarget {
		t.Fatalf("%s max failover latency %v exceeds BENCHMARKS target %v", name, maxL, chaosFailoverTarget)
	}
}

// TestChaosRandomFaultScheduleSeeded runs a randomized seeded action schedule
// (crashes, partitions, rejoins, fault rates) and asserts no committed write is
// lost and the cluster converges.
func TestChaosRandomFaultScheduleSeeded(t *testing.T) {
	ids := []NodeID{1, 2, 3}
	for seed := uint64(1); seed <= 3; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			c := newChaosCluster(t, seed*31337+5, ids, seed == 2)
			c.sim.Faults(uint32(10+seed*5), uint32(30+seed*10), true)
			leader, _ := c.waitLeader(t, 0, 1, 300)
			h := newChaosHistory()
			nextRand := randV2(seed * 99)
			crashed := map[NodeID]bool{}
			for round := 0; round < 6; round++ {
				// Bring back any crashed nodes so the cluster can make progress.
				for _, id := range ids {
					if crashed[id] {
						if err := c.sim.Rejoin(id); err != nil {
							t.Fatalf("rejoin %d: %v", id, err)
						}
						delete(crashed, id)
					}
				}
				c.sim.Heal()
				if l := c.findLeader(t, 0, 1); l != nil {
					leader = l
				} else {
					leader, _ = c.waitLeader(t, 0, 1, 500)
				}
				// Do a client write+read under the current fault environment.
				val := fmt.Sprintf("f%d-r%d", seed, round)
				h.writeConfirmed(t, c, &leader, val)
				if got := h.readBarrier(t, c, &leader); got != val {
					t.Fatalf("round %d read = %q, want %q", round, got, val)
				}
				// Random fault injection based on seed.
				action := nextRand() % 4
				switch action {
				case 0:
					// Crash the current leader, elect a new one.
					cur := leader.Status()
					if err := c.sim.Crash(cur.ID); err != nil {
						t.Fatalf("crash %d: %v", cur.ID, err)
					}
					crashed[cur.ID] = true
					c.waitLeader(t, cur.ID, cur.Term+1, 600)
				case 1:
					// Partition one node away from the other two then heal.
					target := ids[nextRand()%uint64(len(ids))]
					var rest []NodeID
					for _, id := range ids {
						if id != target {
							rest = append(rest, id)
						}
					}
					c.sim.Partition([]NodeID{target}, rest)
					c.advance(t, 15)
				case 2:
					// Crash a follower, then rejoin it on the next round.
					for _, id := range ids {
						if id != leader.Status().ID && !crashed[id] {
							if err := c.sim.Crash(id); err != nil {
								t.Fatalf("crash follower %d: %v", id, err)
							}
							crashed[id] = true
							break
						}
					}
				case 3:
					// Change fault rates.
					c.sim.Faults(uint32(nextRand()%40), uint32(100+nextRand()%200), true)
				}
			}
			for _, id := range ids {
				if crashed[id] {
					if err := c.sim.Rejoin(id); err != nil {
						t.Fatalf("rejoin %d: %v", id, err)
					}
					delete(crashed, id)
				}
			}
			c.sim.Faults(0, 0, false)
			c.sim.Heal()
			final := c.converge(t, 800)
			assertNoCommittedWriteLost(t, sortedConfirmed(h), final)
			if len(h.ops) <= 63 {
				ok, err := CheckRegisterLinearizability("", h.ops)
				if err != nil || !ok {
					t.Fatalf("random fault client history not linearizable: ok=%v err=%v", ok, err)
				}
			}
		})
	}
}

// randV2 is a tiny deterministic PRNG helper (LCG) for seeded action selection.
func randV2(seed uint64) func() uint64 {
	state := seed | 1
	return func() uint64 {
		state = state*6364136223846793005 + 1442695040888963407
		return state >> 33
	}
}

// TestReplicationLagMetrics drives both the replica set coordinator and the
// Raft simulation through follower lag and recovery, verifying measurable lag
// before recovery and zero lag after catch-up.
func TestReplicationLagMetrics(t *testing.T) {
	// ReplicaSet coordinator lag metrics.
	rs := rsTestMustInitiate(t, rsTestConfig())
	primary := rs.Primary()
	if primary == 0 {
		t.Fatal("no primary")
	}
	if _, err := rs.Write(primary, []byte("op1")); err != nil {
		t.Fatal(err)
	}
	if _, err := rs.Write(primary, []byte("op2")); err != nil {
		t.Fatal(err)
	}
	// Fail a secondary (not the primary) so replication to it stops.
	lagging := 1
	if lagging == primary {
		lagging = 3
	}
	if err := rs.Fail(lagging); err != nil {
		t.Fatal(err)
	}
	if _, err := rs.Write(primary, []byte("op3")); err != nil {
		t.Fatal(err)
	}
	st := rs.Status()
	var primaryOptime, lagOptime uint64
	for _, m := range st.Members {
		switch m.ID {
		case primary:
			primaryOptime = m.Optime
		case lagging:
			lagOptime = m.Optime
		}
	}
	rsLag := primaryOptime - lagOptime
	t.Logf("replica set replication lag metrics: primary_optime=%d lagging_optime=%d lag=%d entries", primaryOptime, lagOptime, rsLag)
	if rsLag != 1 {
		t.Fatalf("replica set lag = %d, want 1 un-replicated write", rsLag)
	}
	if err := rs.Recover(lagging); err != nil {
		t.Fatal(err)
	}
	st = rs.Status()
	primaryOptime, lagOptime = 0, 0
	for _, m := range st.Members {
		switch m.ID {
		case primary:
			primaryOptime = m.Optime
		case lagging:
			lagOptime = m.Optime
		}
	}
	if primaryOptime != lagOptime {
		t.Fatalf("recovered replica set member still lags: primary=%d member=%d", primaryOptime, lagOptime)
	}
	t.Logf("replica set replication lag after catch-up: 0")

	// Raft simulation lag between leader/follower under partition.
	ids := []NodeID{1, 2, 3}
	c := newChaosCluster(t, 4242, ids, false)
	c.sim.Faults(0, 0, false)
	leader, _ := c.waitLeader(t, 0, 1, 200)
	leaderID := leader.Status().ID
	if _, _, err := c.sim.Node(leaderID).StartProposal([]byte("lag0")); err != nil {
		t.Fatal(err)
	}
	c.advance(t, 30)
	followerID := ids[0]
	if followerID == leaderID {
		followerID = ids[1]
	}
	c.sim.Partition([]NodeID{leaderID}, []NodeID{followerID, ids[2]})
	// Wait for a new leader among the majority.
	oldTerm := c.sim.Node(leaderID).Status().Term
	majorityLeader, _ := c.waitLeader(t, leaderID, oldTerm+1, 600)
	if _, _, err := majorityLeader.StartProposal([]byte("lag1")); err != nil {
		t.Fatal(err)
	}
	c.advance(t, 40)
	raftLag := int64(c.sim.Node(leaderID).Status().Applied) - int64(c.sim.Node(followerID).Status().Applied)
	if raftLag < 0 {
		raftLag = -raftLag
	}
	t.Logf("raft replication lag metrics: isolated leader applied=%d follower applied=%d lag=%d entries",
		c.sim.Node(leaderID).Status().Applied, c.sim.Node(followerID).Status().Applied, raftLag)
	if raftLag <= 0 {
		t.Fatalf("expected positive raft replication lag, got %d", raftLag)
	}
	c.sim.Heal()
	c.advance(t, 120)
	leaderStatus := c.sim.Node(majorityLeader.Status().ID).Status()
	followerStatus := c.sim.Node(followerID).Status()
	lagAfter := int64(leaderStatus.Applied) - int64(followerStatus.Applied)
	if lagAfter < 0 {
		lagAfter = -lagAfter
	}
	if lagAfter != 0 {
		t.Fatalf("raft follower lag after heal = %d", lagAfter)
	}
	t.Logf("raft replication lag after heal: 0")
}

// TestSimulationHarnessDeterminismAndCleanup verifies the deterministic
// in-process simulation harness produces the same election/failover decisions
// for the same seed and cleans up its owned temp directory.
func TestSimulationHarnessDeterminismAndCleanup(t *testing.T) {
	ids := []NodeID{1, 2, 3}
	runOnce := func(seed uint64) ([]NodeID, []string, Term) {
		c := newChaosCluster(t, seed, ids, false)
		c.sim.Faults(15, 30, true)
		leader, _ := c.waitLeader(t, 0, 1, 200)
		history := []NodeID{leader.Status().ID}
		h := newChaosHistory()
		h.writeConfirmed(t, c, &leader, "det-0")
		cur := leader.Status()
		start := c.sim.Now()
		if err := c.sim.Crash(cur.ID); err != nil {
			t.Fatal(err)
		}
		newLeader, _ := c.waitLeader(t, cur.ID, cur.Term+1, 600)
		history = append(history, newLeader.Status().ID)
		t.Logf("seed %d failover took %v", seed, c.sim.Now().Sub(start))
		leader = newLeader
		h.writeConfirmed(t, c, &leader, "det-1")
		if err := c.sim.Rejoin(cur.ID); err != nil {
			t.Fatal(err)
		}
		c.sim.Faults(0, 0, false)
		c.sim.Heal()
		final := c.converge(t, 800)
		return history, final, leader.Status().Term
	}
	h1, v1, term1 := runOnce(12345)
	h2, v2, term2 := runOnce(12345)
	if !slices.Equal(h1, h2) || !slices.Equal(v1, v2) || term1 != term2 {
		t.Fatalf("simulation not deterministic for seed: history %v/%v values %v/%v term %d/%d", h1, h2, v1, v2, term1, term2)
	}
	if !slices.Contains(v1, "det-0") || !slices.Contains(v1, "det-1") {
		t.Fatalf("deterministic run lost writes: %v", v1)
	}
	for _, id := range ids {
		_ = id
	}
	// Owned-directory cleanup: empty dir creates a temp directory removed by Close.
	sim, err := NewRaftSimulation("", 5, func(NodeID) ApplyStateMachine { return &chaosState{} })
	if err != nil {
		t.Fatal(err)
	}
	ownedDir := sim.dir
	if ownedDir == "" {
		t.Fatal("owned simulation has no temp dir")
	}
	cfg := DefaultRaftConfig()
	cfg.NodeID = 1
	cfg.Membership = RaftMembership{Voters: []NodeID{1}}
	if err := sim.Add(cfg); err != nil {
		t.Fatal(err)
	}
	if err := sim.Close(); err != nil {
		t.Fatalf("close owned simulation: %v", err)
	}
	if _, err := os.Stat(ownedDir); !os.IsNotExist(err) {
		t.Fatalf("owned simulation directory %q not removed on Close: %v", ownedDir, err)
	}
}
