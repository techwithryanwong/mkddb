package repl

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock() *testClock { return &testClock{now: time.Unix(1000, 0)} }
func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}
func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type testSM struct {
	mu       sync.Mutex
	applied  []string
	pad      int
	restores atomic.Int32
}

func (s *testSM) Apply(index LogIndex, term Term, command []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applied = append(s.applied, string(command))
	return nil
}
func (s *testSM) Snapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	type snap struct {
		Applied []string `json:"applied"`
		Pad     string   `json:"pad,omitempty"`
	}
	data, err := json.Marshal(snap{Applied: s.applied})
	if err != nil {
		return nil, err
	}
	if s.pad > len(data) {
		// Padding is appended inside a valid JSON object by rebuilding it.
		pad := strings.Repeat("x", s.pad-len(data))
		data, err = json.Marshal(snap{Applied: s.applied, Pad: pad})
		return data, err
	}
	return data, nil
}
func (s *testSM) RestoreSnapshot(data []byte) error {
	var snap struct {
		Applied []string `json:"applied"`
	}
	if err := json.Unmarshal(data, &snap); err != nil {
		return err
	}
	s.mu.Lock()
	s.applied = snap.Applied
	s.mu.Unlock()
	s.restores.Add(1)
	return nil
}
func (s *testSM) contents() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.applied...)
}

type testClusterNode struct {
	id        NodeID
	mr        *MultiRaft
	transport *InMemoryTransport
}

type testCluster struct {
	t     *testing.T
	clock *testClock
	net   *InMemoryNetwork
	nodes map[NodeID]*testClusterNode
	order []NodeID
	seeds map[core.ShardID]map[NodeID]*testSM
	pad   int
	mu    sync.Mutex
}

func newTestCluster(t *testing.T, ids []NodeID, initialGroups []core.ShardID) *testCluster {
	t.Helper()
	c := &testCluster{t: t, clock: newTestClock(), net: NewInMemoryNetwork(), nodes: map[NodeID]*testClusterNode{}, seeds: map[core.ShardID]map[NodeID]*testSM{}, order: append([]NodeID(nil), ids...)}
	var voters []NodeID = append([]NodeID(nil), ids...)
	for _, id := range ids {
		dir := t.TempDir()
		factory := func(shard core.ShardID) ApplyStateMachine {
			// Factory is called during creation and on restart; keep one SM per
			// (node, shard) for assertions.
			return c.smFor(id, shard)
		}
		mr, err := NewMultiRaft(MultiRaftConfig{
			NodeID:             id,
			Dir:                dir,
			StateMachine:       factory,
			Now:                c.clock.Now,
			Seed:               uint64(id) * 17,
			ElectionTimeoutMin: 100 * time.Millisecond,
			ElectionTimeoutMax: 140 * time.Millisecond,
			HeartbeatInterval:  30 * time.Millisecond,
			RequestTimeout:     5 * time.Second,
			MetadataMembership: RaftMembership{Voters: voters},
		})
		if err != nil {
			t.Fatal(err)
		}
		node := &testClusterNode{id: id, mr: mr}
		node.transport = c.net.Register(id, mr.TransportHandler())
		c.nodes[id] = node
	}
	for _, g := range initialGroups {
		reg := GroupRegistration{ShardID: g, Voters: voters}
		for _, id := range ids {
			n := c.nodes[id]
			if err := n.mr.CreateGroup(GroupConfig{ShardID: g, Membership: RaftMembership{Voters: voters}, Apply: c.smFor(id, g)}); err != nil {
				t.Fatalf("create group %d on %d: %v", g, id, err)
			}
			n.mr.metaSM.mu.Lock()
			n.mr.metaSM.groups[g] = reg
			n.mr.metaSM.mu.Unlock()
		}
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			_ = n.mr.Close()
		}
	})
	return c
}

func (c *testCluster) smFor(id NodeID, shard core.ShardID) *testSM {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.seeds[shard] == nil {
		c.seeds[shard] = map[NodeID]*testSM{}
	}
	sm := c.seeds[shard][id]
	if sm == nil {
		sm = &testSM{pad: c.pad}
		c.seeds[shard][id] = sm
	}
	return sm
}

func (c *testCluster) sm(id NodeID, shard core.ShardID) *testSM {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.seeds[shard][id]
}

func (c *testCluster) partition(id NodeID) {
	n := c.nodes[id]
	c.net.Unregister(id)
	n.transport.Close()
}

func (c *testCluster) heal(id NodeID) {
	n := c.nodes[id]
	n.transport = c.net.Register(id, n.mr.TransportHandler())
}

func (c *testCluster) pump(rounds int) {
	c.t.Helper()
	ctx := context.Background()
	for i := 0; i < rounds; i++ {
		c.clock.Advance(10 * time.Millisecond)
		for _, id := range c.order {
			if n := c.nodes[id]; n != nil {
				if err := n.mr.Tick(); err != nil {
					c.t.Logf("tick %d: %v", id, err)
				}
			}
		}
		for pass := 0; pass < 2; pass++ {
			for _, id := range c.order {
				n := c.nodes[id]
				if n == nil || n.transport == nil {
					continue
				}
				if err := n.mr.SendPending(ctx, n.transport); err != nil && !core.IsKind(err, core.KindNotFound) {
					c.t.Logf("send %d: %v", id, err)
				}
			}
		}
	}
}

func (c *testCluster) waitLeader(shard core.ShardID, timeout int) NodeID {
	c.t.Helper()
	for i := 0; i < timeout; i++ {
		c.pump(1)
		for _, id := range c.order {
			n := c.nodes[id]
			if n == nil || n.mr == nil {
				continue
			}
			if node, ok := n.mr.Group(shard); ok {
				st := node.Status()
				if st.Role == RoleLeader && st.Leader == id {
					return id
				}
			}
		}
	}
	c.t.Fatalf("no leader elected for group %d", shard)
	return 0
}

func (c *testCluster) leaderOf(shard core.ShardID) NodeID {
	for _, id := range c.order {
		if n, ok := c.nodes[id].mr.Group(shard); ok {
			st := n.Status()
			if st.Role == RoleLeader {
				return id
			}
		}
	}
	return 0
}

func (c *testCluster) propose(shard core.ShardID, command []byte) (uint64, error) {
	c.t.Helper()
	leader := c.leaderOf(shard)
	if leader == 0 {
		c.t.Fatalf("no leader for group %d", shard)
	}
	node, _ := c.nodes[leader].mr.Group(shard)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	type result struct {
		idx uint64
		err error
	}
	ch := make(chan result, 1)
	go func() {
		idx, err := node.ProposeContext(ctx, command)
		ch <- result{idx, err}
	}()
	for i := 0; i < 200; i++ {
		select {
		case r := <-ch:
			return r.idx, r.err
		default:
		}
		c.pump(1)
	}
	return 0, errors.New("propose timed out during pump")
}

func TestMultiRaftTwoGroupsElectionsProposalsRoutingAndRemoval(t *testing.T) {
	c := newTestCluster(t, []NodeID{1, 2, 3}, []core.ShardID{7, 9})
	l7 := c.waitLeader(7, 100)
	l9 := c.waitLeader(9, 100)
	if l7 == 0 || l9 == 0 {
		t.Fatal("groups did not elect leaders")
	}
	// Groups can have independent leaders (same deterministic seeds may elect
	// same node; both must still have a leader and propose independently).
	if _, err := c.propose(7, []byte("group7-a")); err != nil {
		t.Fatalf("propose group7: %v", err)
	}
	if _, err := c.propose(9, []byte("group9-a")); err != nil {
		t.Fatalf("propose group9: %v", err)
	}
	if _, err := c.propose(7, []byte("group7-b")); err != nil {
		t.Fatalf("propose group7 b: %v", err)
	}
	c.pump(10)
	for _, id := range []NodeID{1, 2, 3} {
		got7 := c.sm(id, 7).contents()
		if strings.Join(got7, ",") != "group7-a,group7-b" {
			t.Fatalf("node %d group7 state = %v", id, got7)
		}
		got9 := c.sm(id, 9).contents()
		if strings.Join(got9, ",") != "group9-a" {
			t.Fatalf("node %d group9 state = %v", id, got9)
		}
	}
	// RPC routing: unknown group -> NotFound; valid group routes to RaftNode.
	leaderNode := c.nodes[c.leaderOf(7)]
	if _, err := leaderNode.mr.HandleGroupRPC(7, []byte("not-a-raft-message")); err == nil || core.IsKind(err, core.KindNotFound) {
		t.Fatalf("valid group should route to Raft parser, got %v", err)
	}
	if _, err := leaderNode.mr.HandleGroupRPC(999, []byte("x")); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("unknown group error = %v", err)
	}
	if _, err := leaderNode.mr.HandleMultiplexedRPC(EncodeGroupRPC(999, []byte("x"))); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("multiplexed unknown group error = %v", err)
	}
	if err := leaderNode.mr.HandleTransportMessage(2, MsgRPC, EncodeGroupRPC(999, []byte("x"))); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("transport unknown group error = %v", err)
	}
	// Multiplexed RPC envelope round trip and corruption checks.
	payload := EncodeGroupRPC(7, []byte("rpcbytes"))
	shard, body, err := DecodeGroupRPC(payload)
	if err != nil || shard != 7 || string(body) != "rpcbytes" {
		t.Fatalf("decode envelope = %d %q %v", shard, body, err)
	}
	if _, _, err := DecodeGroupRPC([]byte("bad")); err == nil {
		t.Fatal("bad envelope should fail")
	}

	// Group creation/removal through metadata group config changes.
	ml := c.waitLeader(MetadataGroup, 100)
	_ = ml
	// Add group 11 via metadata config change.
	type result struct {
		idx uint64
		err error
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	ch := make(chan result, 1)
	go func() {
		idx, err := c.nodes[ml].mr.ProposeGroupConfig(ctx, GroupRegistration{ShardID: 11, Voters: []NodeID{1, 2, 3}})
		ch <- result{idx, err}
	}()
	var addRes result
	gotAdd := false
	for i := 0; i < 300; i++ {
		select {
		case addRes = <-ch:
			gotAdd = true
		default:
			c.pump(1)
			continue
		}
		break
	}
	if !gotAdd {
		t.Fatal("propose create group did not complete during pump")
	}
	cancel()
	if addRes.err != nil {
		t.Fatalf("propose create group: %v", addRes.err)
	}
	if lid := c.waitLeader(11, 120); lid == 0 {
		t.Fatal("group 11 did not elect a leader")
	}
	if _, err := c.propose(11, []byte("group11-a")); err != nil {
		t.Fatalf("propose group11: %v", err)
	}
	c.pump(10)
	for _, id := range []NodeID{1, 2, 3} {
		if reg, ok := c.nodes[id].mr.GroupRegistrationOf(11); !ok || reg.ShardID != 11 {
			t.Fatalf("node %d missing metadata registration for group 11", id)
		}
		if got := c.sm(id, 11).contents(); len(got) != 1 || got[0] != "group11-a" {
			t.Fatalf("node %d group11 state = %v", id, got)
		}
		ids := c.nodes[id].mr.GroupIDs()
		found := false
		for _, gid := range ids {
			if gid == 11 {
				found = true
			}
		}
		if !found {
			t.Fatalf("node %d group registry = %v", id, ids)
		}
	}
	// Remove group 7 via metadata config change; routing then rejects it.
	removeCtx, removeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer removeCancel()
	ch = make(chan result, 1)
	go func() {
		idx, err := c.nodes[ml].mr.ProposeRemoveGroup(removeCtx, 7)
		ch <- result{idx, err}
	}()
	var remRes result
	gotRem := false
	for i := 0; i < 300; i++ {
		select {
		case remRes = <-ch:
			gotRem = true
		default:
			c.pump(1)
			continue
		}
		break
	}
	if !gotRem {
		t.Fatal("propose remove group did not complete during pump")
	}
	if remRes.err != nil {
		t.Fatalf("propose remove group: %v", remRes.err)
	}
	c.pump(5)
	for _, id := range []NodeID{1, 2, 3} {
		if _, ok := c.nodes[id].mr.Group(7); ok {
			t.Fatalf("node %d still has group 7", id)
		}
		if _, err := c.nodes[id].mr.HandleGroupRPC(7, []byte("x")); !core.IsKind(err, core.KindNotFound) {
			t.Fatalf("node %d group 7 route error = %v", id, err)
		}
	}
	if err := c.nodes[1].mr.GroupSnapshot(999); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("snapshot unknown group error = %v", err)
	}
}

func TestMultiRaftSnapshotRestoreThrottleAndFollowerReadStaleness(t *testing.T) {
	ids := []NodeID{1, 2, 3}
	clock := newTestClock()
	network := NewInMemoryNetwork()
	sms := map[NodeID]*testSM{}
	nodes := map[NodeID]*testClusterNode{}
	var voters = []NodeID{1, 2, 3}
	for _, id := range ids {
		sm := &testSM{pad: 1200 * 1024} // > 1 MiB snapshot chunk -> multiple chunks
		sms[id] = sm
		mr, err := NewMultiRaft(MultiRaftConfig{
			NodeID: id, Dir: t.TempDir(), Now: clock.Now, Seed: uint64(id) * 31,
			ElectionTimeoutMin: 100 * time.Millisecond, ElectionTimeoutMax: 140 * time.Millisecond,
			HeartbeatInterval: 30 * time.Millisecond, RequestTimeout: 5 * time.Second,
			SnapshotEvery:      1,
			MetadataMembership: RaftMembership{Voters: voters},
			StateMachine:       func(shard core.ShardID) ApplyStateMachine { return sms[id] },
			SnapshotThrottle:   SnapshotThrottleConfig{MaxChunksPerWindow: 1, Window: 25 * time.Millisecond},
		})
		if err != nil {
			t.Fatal(err)
		}
		tr := network.Register(id, mr.TransportHandler())
		nodes[id] = &testClusterNode{id: id, mr: mr, transport: tr}
	}
	defer func() {
		for _, n := range nodes {
			_ = n.mr.Close()
		}
	}()
	if err := nodes[1].mr.CreateGroup(GroupConfig{ShardID: 5, Membership: RaftMembership{Voters: voters}, Apply: sms[1]}); err != nil {
		t.Fatal(err)
	}
	if err := nodes[2].mr.CreateGroup(GroupConfig{ShardID: 5, Membership: RaftMembership{Voters: voters}, Apply: sms[2]}); err != nil {
		t.Fatal(err)
	}
	if err := nodes[3].mr.CreateGroup(GroupConfig{ShardID: 5, Membership: RaftMembership{Voters: voters}, Apply: sms[3]}); err != nil {
		t.Fatal(err)
	}
	// Partition node 3 before election so nodes 1/2 elect a leader and commit
	// while node 3 is offline; then heal and force a snapshot transfer.
	network.Unregister(3)
	nodes[3].transport.Close()

	ctx := context.Background()
	advancePump := func(rounds int) {
		for i := 0; i < rounds; i++ {
			clock.Advance(10 * time.Millisecond)
			for _, id := range ids {
				n := nodes[id]
				if n == nil || n.transport == nil {
					continue
				}
				if err := n.mr.Tick(); err != nil {
					t.Logf("tick %d: %v", id, err)
				}
			}
			for pass := 0; pass < 2; pass++ {
				for _, id := range ids {
					n := nodes[id]
					if n == nil || n.transport == nil || n.transport.closed.Load() {
						continue
					}
					_ = n.mr.SendPending(ctx, n.transport)
				}
			}
		}
	}
	var leader NodeID
	for i := 0; i < 150 && leader == 0; i++ {
		advancePump(1)
		for _, id := range []NodeID{1, 2} {
			if node, ok := nodes[id].mr.Group(5); ok {
				st := node.Status()
				if st.Role == RoleLeader {
					leader = id
				}
			}
		}
	}
	if leader == 0 {
		t.Fatal("no leader among 1,2 while node 3 partitioned")
	}
	// Propose and snapshot while node 3 is offline.
	leaderNode, _ := nodes[leader].mr.Group(5)
	ch := make(chan error, 1)
	go func() {
		_, err := leaderNode.ProposeContext(ctx, []byte("snap-1"))
		ch <- err
	}()
	for i := 0; i < 150; i++ {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatal(err)
			}
			i = 1000
		default:
			advancePump(1)
		}
	}
	if err := leaderNode.Snapshot(); err != nil {
		t.Fatal(err)
	}
	// Compact log beyond node 3's progress: propose another command after
	// snapshot so leader's progress for node 3 lags and snapshot transfer is
	// required.
	ch = make(chan error, 1)
	go func() {
		_, err := leaderNode.ProposeContext(ctx, []byte("snap-2"))
		ch <- err
	}()
	for i := 0; i < 150; i++ {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatal(err)
			}
			i = 1000
		default:
			advancePump(1)
		}
	}
	// Heal node 3 and pump; snapshot transfer with 1 MiB chunks must be
	// throttled to 1 chunk per window.
	nodes[3].transport = network.Register(3, nodes[3].mr.TransportHandler())
	// Pump once: expect at most one snapshot chunk sent and one throttled.
	advancePump(1)
	stats := nodes[leader].mr.SnapshotThrottleStats()
	if stats.ChunksSent == 0 {
		// Snapshot may not have started on the first round; pump a few more.
		for i := 0; i < 20 && stats.ChunksSent == 0; i++ {
			advancePump(1)
			stats = nodes[leader].mr.SnapshotThrottleStats()
		}
	}
	if stats.ChunksSent == 0 {
		t.Fatal("snapshot transfer did not start")
	}
	// Eventually (after multiple windows) node 3 restores the snapshot and has
	// the full state.
	for i := 0; i < 200; i++ {
		advancePump(1)
		got := sms[3].contents()
		if len(got) == 2 && got[0] == "snap-1" && got[1] == "snap-2" {
			break
		}
	}
	got3 := sms[3].contents()
	if len(got3) != 2 || got3[0] != "snap-1" || got3[1] != "snap-2" {
		t.Fatalf("node 3 state after snapshot restore = %v", got3)
	}
	if nodes[leader].mr.SnapshotThrottleStats().ChunksSent < 2 {
		// snapshot > 1 MiB with 1 MiB chunk should require at least 2 chunks
		t.Fatalf("snapshot stats = %+v (expected multiple chunks)", nodes[leader].mr.SnapshotThrottleStats())
	}

	// Leader lease and ReadIndex.
	advancePump(5)
	if !leaderNode.HasLeaderLease() && !nodes[leader].mr.HasLeaderLease(5) {
		// Lease is established after a heartbeat quorum probe; pump enough.
		for i := 0; i < 20 && !nodes[leader].mr.HasLeaderLease(5); i++ {
			advancePump(1)
		}
	}
	if !nodes[leader].mr.HasLeaderLease(5) || nodes[leader].mr.LeaderLeaseRemaining(5) <= 0 {
		t.Fatalf("leader lease not established")
	}
	readCh := make(chan resultIdx, 1)
	go func() {
		idx, err := nodes[leader].mr.ReadIndex(ctx, 5)
		readCh <- resultIdx{idx, err}
	}()
	var rr resultIdx
	for i := 0; i < 150; i++ {
		select {
		case rr = <-readCh:
			i = 1000
		default:
			advancePump(1)
		}
	}
	if rr.err != nil || rr.idx == 0 {
		t.Fatalf("leader ReadIndex = %d %v", rr.idx, rr.err)
	}

	// Follower read with bounded staleness.
	var follower NodeID
	for _, id := range ids {
		if id != leader {
			follower = id
			break
		}
	}
	// Pump a heartbeat so follower leaderContact is fresh.
	advancePump(2)
	res, err := nodes[follower].mr.FollowerRead(ctx, 5, 200*time.Millisecond)
	if err != nil {
		t.Fatalf("fresh follower read: %v", err)
	}
	if res.FromLeader || res.Leader == 0 || res.Index == 0 || res.ServedBy != follower {
		t.Fatalf("follower read result = %+v", res)
	}
	if _, err := nodes[follower].mr.FollowerRead(ctx, 5, 0); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("zero staleness follower read = %v", err)
	}
	// Advance clock past bound without delivering heartbeats.
	clock.Advance(time.Second)
	if _, err := nodes[follower].mr.FollowerRead(ctx, 5, 200*time.Millisecond); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("stale follower read = %v", err)
	}
	// Leader FollowerRead serves via ReadIndex.
	readCh = make(chan resultIdx, 1)
	go func() {
		r, err := nodes[leader].mr.FollowerRead(ctx, 5, time.Second)
		readCh <- resultIdx{LogIndex(r.Index), err}
	}()
	var lr resultIdx
	for i := 0; i < 150; i++ {
		select {
		case lr = <-readCh:
			i = 1000
		default:
			// If stale leader lease/election triggered by clock jump, wait for
			// re-election and refresh.
			advancePump(1)
		}
	}
	if lr.err != nil {
		t.Fatalf("leader follower-read: %v", lr.err)
	}
}

type resultIdx struct {
	idx LogIndex
	err error
}
