package repl

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// MultiRaft runs one Raft group per shard (shard id = group id) plus a metadata
// group (shard 0) that stores shard/group configuration.
//
// Group creation and removal flow through metadata-group config changes:
// ProposeCreateGroup/ProposeRemoveGroup append a metadata Raft command; every
// node's metadata state machine applies it by opening/closing the corresponding
// local Raft group. Groups can also be bootstrapped locally for tests and
// initial cluster formation.
//
// RPC envelopes carry the group id so a node can route inbound frames to the
// right RaftNode; frames for unknown groups are rejected with KindNotFound.
type MultiRaft struct {
	cfg    MultiRaftConfig
	dir    string
	smu    sync.Mutex
	mu     sync.RWMutex
	groups map[core.ShardID]*raftGroup
	metaSM *metadataSM
	closed bool

	snapshotChunksSent      atomic.Uint64
	snapshotChunksThrottled atomic.Uint64
	snapshotBytesSent       atomic.Uint64
	snapshotPendingTotal    atomic.Uint64
}

// MetadataGroup is the reserved shard/group id for cluster metadata.
const MetadataGroup core.ShardID = 0

const groupRPCHeaderSize = 8
const groupRPCMagic = "MKRG"

// GroupRegistration describes one shard group's membership.
type GroupRegistration struct {
	ShardID  core.ShardID `json:"shard"`
	Voters   []NodeID     `json:"voters,omitempty"`
	Learners []NodeID     `json:"learners,omitempty"`
}

// MultiRaftConfig configures a MultiRaft node.
type MultiRaftConfig struct {
	NodeID             NodeID
	Dir                string
	StateMachine       func(core.ShardID) ApplyStateMachine
	Now                func() time.Time
	Seed               uint64
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	MaxAppendEntries   int
	RequestTimeout     time.Duration
	SnapshotEvery      LogIndex
	MetadataMembership RaftMembership
	InitialGroups      []GroupRegistration
	SnapshotThrottle   SnapshotThrottleConfig
}

// GroupConfig configures a locally created group.
type GroupConfig struct {
	ShardID    core.ShardID
	Membership RaftMembership
	Apply      ApplyStateMachine
}

// SnapshotThrottleConfig bounds snapshot chunk transfer rate. Zero values
// disable throttling.
type SnapshotThrottleConfig struct {
	MaxChunksPerWindow int
	MaxBytesPerWindow  int64
	Window             time.Duration
}

// SnapshotThrottleStats reports snapshot chunk throttling counters.
type SnapshotThrottleStats struct {
	ChunksSent      uint64
	ChunksThrottled uint64
	BytesSent       uint64
	Pending         uint64
}

// FollowerReadResult reports the local state used to serve a bounded-staleness
// follower read (or leader ReadIndex read).
type FollowerReadResult struct {
	Index      LogIndex
	Term       Term
	Leader     NodeID
	ServedBy   NodeID
	Applied    LogIndex
	Staleness  time.Duration
	FromLeader bool
}

type raftGroup struct {
	id      core.ShardID
	node    *RaftNode
	log     *RaftLog
	dir     string
	smu     sync.Mutex
	pending []RaftMessage
	snapWin time.Time
	snapN   int
	snapB   int64
}

type metadataCommand struct {
	Op       string       `json:"op"` // create_group, remove_group
	Shard    core.ShardID `json:"shard"`
	Voters   []NodeID     `json:"voters,omitempty"`
	Learners []NodeID     `json:"learners,omitempty"`
}

type metadataSM struct {
	owner  *MultiRaft
	mu     sync.Mutex
	groups map[core.ShardID]GroupRegistration
}

func newMetadataSM(owner *MultiRaft) *metadataSM {
	return &metadataSM{owner: owner, groups: make(map[core.ShardID]GroupRegistration)}
}

func (s *metadataSM) Apply(index LogIndex, term Term, command []byte) error {
	var cmd metadataCommand
	if err := json.Unmarshal(command, &cmd); err != nil {
		return core.Wrap(core.KindCorrupt, err, "invalid metadata group command")
	}
	switch cmd.Op {
	case "create_group":
		reg := GroupRegistration{ShardID: cmd.Shard, Voters: cmd.Voters, Learners: cmd.Learners}
		s.mu.Lock()
		s.groups[cmd.Shard] = reg
		s.mu.Unlock()
		return s.owner.createGroupFromConfig(reg)
	case "remove_group":
		s.mu.Lock()
		delete(s.groups, cmd.Shard)
		s.mu.Unlock()
		return s.owner.removeGroupFromConfig(cmd.Shard)
	default:
		return core.Newf(core.KindValidation, "unknown metadata group command %q", cmd.Op)
	}
}

func (s *metadataSM) Snapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := make([]GroupRegistration, 0, len(s.groups))
	for _, reg := range s.groups {
		list = append(list, reg)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ShardID < list[j].ShardID })
	return json.Marshal(list)
}

func (s *metadataSM) RestoreSnapshot(data []byte) error {
	var list []GroupRegistration
	if len(data) > 0 {
		if err := json.Unmarshal(data, &list); err != nil {
			return core.Wrap(core.KindCorrupt, err, "invalid metadata group snapshot")
		}
	}
	s.mu.Lock()
	s.groups = make(map[core.ShardID]GroupRegistration, len(list))
	for _, reg := range list {
		if reg.ShardID == MetadataGroup {
			s.mu.Unlock()
			return core.Newf(core.KindCorrupt, "metadata snapshot must not contain the metadata group")
		}
		s.groups[reg.ShardID] = reg
	}
	s.mu.Unlock()
	for _, reg := range list {
		if err := s.owner.createGroupFromConfig(reg); err != nil {
			return err
		}
	}
	return nil
}

// NewMultiRaft constructs a node with a metadata group (id 0) and any initial
// groups configured in cfg.
func NewMultiRaft(cfg MultiRaftConfig) (*MultiRaft, error) {
	if cfg.Dir == "" {
		return nil, core.Newf(core.KindValidation, "MultiRaft requires a data directory")
	}
	if cfg.NodeID == 0 {
		cfg.NodeID = 1
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.MetadataMembership.Voters == nil && cfg.MetadataMembership.Learners == nil {
		cfg.MetadataMembership = RaftMembership{Voters: []NodeID{cfg.NodeID}}
	}
	if cfg.SnapshotThrottle.Window <= 0 {
		cfg.SnapshotThrottle.Window = time.Second
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, core.Wrap(core.KindIO, err, "create MultiRaft directory")
	}
	m := &MultiRaft{cfg: cfg, dir: cfg.Dir, groups: make(map[core.ShardID]*raftGroup)}
	m.metaSM = newMetadataSM(m)
	meta, err := m.openGroup(MetadataGroup, cfg.MetadataMembership, m.metaSM)
	if err != nil {
		return nil, err
	}
	m.groups[MetadataGroup] = meta
	for _, reg := range cfg.InitialGroups {
		if reg.ShardID == MetadataGroup {
			m.Close()
			return nil, core.Newf(core.KindValidation, "initial group cannot use metadata group id 0")
		}
		m.metaSM.mu.Lock()
		m.metaSM.groups[reg.ShardID] = reg
		m.metaSM.mu.Unlock()
		if err := m.createGroupFromConfig(reg); err != nil {
			_ = m.Close()
			return nil, err
		}
	}
	return m, nil
}

func (m *MultiRaft) groupRaftConfig(shard core.ShardID, membership RaftMembership) RaftConfig {
	cfg := RaftConfig{
		NodeID:             m.cfg.NodeID,
		ElectionTimeoutMin: m.cfg.ElectionTimeoutMin,
		ElectionTimeoutMax: m.cfg.ElectionTimeoutMax,
		HeartbeatInterval:  m.cfg.HeartbeatInterval,
		MaxAppendEntries:   m.cfg.MaxAppendEntries,
		RequestTimeout:     m.cfg.RequestTimeout,
		SnapshotEvery:      m.cfg.SnapshotEvery,
		Now:                m.cfg.Now,
		Seed:               m.cfg.Seed + uint64(shard)*1000003,
		Membership:         membership,
	}
	return cfg
}

func (m *MultiRaft) openGroup(shard core.ShardID, membership RaftMembership, sm ApplyStateMachine) (*raftGroup, error) {
	if sm == nil {
		return nil, core.Newf(core.KindValidation, "Raft group %d requires a state machine", shard)
	}
	dir := filepath.Join(m.dir, "groups", fmt.Sprintf("%d", shard))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, core.Wrap(core.KindIO, err, "create Raft group directory %d", shard)
	}
	log, err := OpenRaftLog(dir)
	if err != nil {
		return nil, err
	}
	cfg := m.groupRaftConfig(shard, membership)
	cfg.NodeID = m.cfg.NodeID
	node, err := NewRaftNode(cfg, log, sm)
	if err != nil {
		_ = log.Close()
		return nil, err
	}
	return &raftGroup{id: shard, node: node, log: log, dir: dir}, nil
}

// CreateGroup opens a local shard group without a metadata config proposal.
// Use ProposeCreateGroup to replicate group creation through the metadata group.
func (m *MultiRaft) CreateGroup(cfg GroupConfig) error {
	if cfg.ShardID == MetadataGroup {
		return core.Newf(core.KindValidation, "group id 0 is reserved for metadata")
	}
	sm := cfg.Apply
	if sm == nil && m.cfg.StateMachine != nil {
		sm = m.cfg.StateMachine(cfg.ShardID)
	}
	if sm == nil {
		return core.Newf(core.KindValidation, "group %d requires an ApplyStateMachine", cfg.ShardID)
	}
	if cfg.Membership.Voters == nil && cfg.Membership.Learners == nil {
		cfg.Membership = RaftMembership{Voters: []NodeID{m.cfg.NodeID}}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return core.Newf(core.KindIO, "MultiRaft is closed")
	}
	if _, exists := m.groups[cfg.ShardID]; exists {
		return core.Newf(core.KindConflict, "Raft group %d already exists", cfg.ShardID)
	}
	g, err := m.openGroup(cfg.ShardID, cfg.Membership, sm)
	if err != nil {
		return err
	}
	m.groups[cfg.ShardID] = g
	return nil
}

func (m *MultiRaft) createGroupFromConfig(reg GroupRegistration) error {
	if reg.ShardID == MetadataGroup {
		return core.Newf(core.KindValidation, "group id 0 is reserved for metadata")
	}
	if len(reg.Voters) == 0 && len(reg.Learners) == 0 {
		reg.Voters = []NodeID{m.cfg.NodeID}
	}
	cfg := GroupConfig{ShardID: reg.ShardID, Membership: RaftMembership{Voters: reg.Voters, Learners: reg.Learners}}
	if m.cfg.StateMachine != nil {
		cfg.Apply = m.cfg.StateMachine(reg.ShardID)
	}
	err := m.CreateGroup(cfg)
	if err != nil && core.IsKind(err, core.KindConflict) {
		return nil // idempotent config apply / restart
	}
	return err
}

func (m *MultiRaft) removeGroupFromConfig(shard core.ShardID) error {
	err := m.RemoveGroup(shard)
	if core.IsKind(err, core.KindNotFound) {
		return nil
	}
	return err
}

// RemoveGroup closes and unregisters a shard group (locally).
func (m *MultiRaft) RemoveGroup(shard core.ShardID) error {
	if shard == MetadataGroup {
		return core.Newf(core.KindValidation, "cannot remove the metadata group")
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return core.Newf(core.KindIO, "MultiRaft is closed")
	}
	g, ok := m.groups[shard]
	if !ok {
		m.mu.Unlock()
		return core.Newf(core.KindNotFound, "unknown Raft group %d", shard)
	}
	delete(m.groups, shard)
	m.mu.Unlock()
	return g.log.Close()
}

func encodeMetadataCommand(cmd metadataCommand) ([]byte, error) {
	return json.Marshal(cmd)
}

// ProposeGroupConfig replicates a group create/remove command through the
// metadata group's Raft log. Every node applies the command to its local group
// registry when the metadata entry commits.
func (m *MultiRaft) ProposeGroupConfig(ctx context.Context, reg GroupRegistration) (uint64, error) {
	if reg.ShardID == MetadataGroup {
		return 0, core.Newf(core.KindValidation, "group id 0 is reserved for metadata")
	}
	if len(reg.Voters) == 0 && len(reg.Learners) == 0 {
		reg.Voters = []NodeID{m.cfg.NodeID}
	}
	cmd, err := encodeMetadataCommand(metadataCommand{Op: "create_group", Shard: reg.ShardID, Voters: reg.Voters, Learners: reg.Learners})
	if err != nil {
		return 0, err
	}
	meta, err := m.groupNode(MetadataGroup)
	if err != nil {
		return 0, err
	}
	return meta.ProposeContext(ctx, cmd)
}

// ProposeRemoveGroup replicates removal of a group via the metadata group.
func (m *MultiRaft) ProposeRemoveGroup(ctx context.Context, shard core.ShardID) (uint64, error) {
	if shard == MetadataGroup {
		return 0, core.Newf(core.KindValidation, "cannot remove the metadata group")
	}
	cmd, err := encodeMetadataCommand(metadataCommand{Op: "remove_group", Shard: shard})
	if err != nil {
		return 0, err
	}
	meta, err := m.groupNode(MetadataGroup)
	if err != nil {
		return 0, err
	}
	return meta.ProposeContext(ctx, cmd)
}

func (m *MultiRaft) groupNode(shard core.ShardID) (*RaftNode, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return nil, core.Newf(core.KindIO, "MultiRaft is closed")
	}
	g, ok := m.groups[shard]
	if !ok {
		return nil, core.Newf(core.KindNotFound, "unknown Raft group %d", shard).WithDetail("resource", "raft_group").WithDetail("shard", fmt.Sprintf("%d", shard))
	}
	return g.node, nil
}

// Group returns the RaftNode for a shard group.
func (m *MultiRaft) Group(shard core.ShardID) (*RaftNode, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	g, ok := m.groups[shard]
	if !ok {
		return nil, false
	}
	return g.node, true
}

// GroupIDs returns the registered group ids in ascending order.
func (m *MultiRaft) GroupIDs() []core.ShardID {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ids := make([]core.ShardID, 0, len(m.groups))
	for id := range m.groups {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// GroupRegistrationOf returns the local metadata config for a group, if known.
func (m *MultiRaft) GroupRegistrationOf(shard core.ShardID) (GroupRegistration, bool) {
	m.metaSM.mu.Lock()
	defer m.metaSM.mu.Unlock()
	reg, ok := m.metaSM.groups[shard]
	return reg, ok
}

// Status returns group status.
func (m *MultiRaft) Status(shard core.ShardID) (RaftStatus, error) {
	n, err := m.groupNode(shard)
	if err != nil {
		return RaftStatus{}, err
	}
	return n.Status(), nil
}

// Propose proposes a command to a group leader.
func (m *MultiRaft) Propose(ctx context.Context, shard core.ShardID, command []byte) (uint64, error) {
	n, err := m.groupNode(shard)
	if err != nil {
		return 0, err
	}
	return n.ProposeContext(ctx, command)
}

// ReadIndex confirms leadership with a quorum and returns the linearizable
// read index for a group.
func (m *MultiRaft) ReadIndex(ctx context.Context, shard core.ShardID) (LogIndex, error) {
	n, err := m.groupNode(shard)
	if err != nil {
		return 0, err
	}
	idx, err := n.ReadIndexContext(ctx)
	return LogIndex(idx), err
}

// HasLeaderLease reports whether a group leader currently has a lease under
// the configured election timers.
func (m *MultiRaft) HasLeaderLease(shard core.ShardID) bool {
	n, ok := m.Group(shard)
	if !ok {
		return false
	}
	return n.HasLeaderLease()
}

// FollowerRead serves a read from a follower if its local state is within
// maxStaleness of the last leader contact, or from the leader using ReadIndex.
// Returns the applied index that is safe to read at.
func (m *MultiRaft) FollowerRead(ctx context.Context, shard core.ShardID, maxStaleness time.Duration) (FollowerReadResult, error) {
	n, err := m.groupNode(shard)
	if err != nil {
		return FollowerReadResult{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return FollowerReadResult{}, core.Wrap(core.KindTimeout, err, "follower read canceled")
	}
	n.mu.Lock()
	if n.failure != nil {
		err := n.failure
		n.mu.Unlock()
		return FollowerReadResult{}, err
	}
	role := n.Role
	if role == RoleLeader {
		n.mu.Unlock()
		idx, err := n.ReadIndexContext(ctx)
		if err != nil {
			return FollowerReadResult{}, err
		}
		n.mu.Lock()
		res := FollowerReadResult{
			Index: LogIndex(idx), Term: n.Term, Leader: n.Config.NodeID, ServedBy: n.Config.NodeID,
			Applied: n.applied, FromLeader: true,
		}
		res.Staleness = 0
		n.mu.Unlock()
		return res, nil
	}
	if role != RoleFollower || n.leader == 0 || n.leaderContact.IsZero() {
		n.mu.Unlock()
		return FollowerReadResult{}, core.Newf(core.KindConflict, "no leader available for follower read")
	}
	if maxStaleness <= 0 {
		n.mu.Unlock()
		return FollowerReadResult{}, core.Newf(core.KindConflict, "follower reads require a positive max staleness bound")
	}
	now := n.clock()
	stale := now.Sub(n.leaderContact)
	if stale > maxStaleness {
		n.mu.Unlock()
		return FollowerReadResult{}, core.Newf(core.KindTimeout, "follower read staleness %s exceeds bound %s", stale, maxStaleness)
	}
	res := FollowerReadResult{
		Index: n.applied, Term: n.Term, Leader: n.leader, ServedBy: n.Config.NodeID,
		Applied: n.applied, Staleness: stale,
	}
	n.mu.Unlock()
	return res, nil
}

// LeaderLeaseRemaining reports remaining leader lease duration (zero when not
// leader or lease expired).
func (m *MultiRaft) LeaderLeaseRemaining(shard core.ShardID) time.Duration {
	n, ok := m.Group(shard)
	if !ok {
		return 0
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.Role != RoleLeader || !n.clock().Before(n.leaseUntil) {
		return 0
	}
	return n.leaseUntil.Sub(n.clock())
}

// Tick advances timers for all groups.
func (m *MultiRaft) Tick() error {
	m.mu.RLock()
	ids := make([]core.ShardID, 0, len(m.groups))
	nodes := make([]*RaftNode, 0, len(m.groups))
	for id, g := range m.groups {
		ids = append(ids, id)
		nodes = append(nodes, g.node)
	}
	m.mu.RUnlock()
	type pair struct {
		id core.ShardID
		n  *RaftNode
	}
	pairs := make([]pair, len(ids))
	for i := range ids {
		pairs[i] = pair{ids[i], nodes[i]}
	}
	sort.Slice(pairs, func(i, j int) bool { return pairs[i].id < pairs[j].id })
	var errs []error
	for _, p := range pairs {
		errs = append(errs, p.n.Tick())
	}
	return errors.Join(errs...)
}

// TickGroup advances timers for one group.
func (m *MultiRaft) TickGroup(shard core.ShardID) error {
	n, err := m.groupNode(shard)
	if err != nil {
		return err
	}
	return n.Tick()
}

// Group RPC envelope: magic "MKRG" (4) | shard u32 LE (4) | raft RPC bytes.

// EncodeGroupRPC wraps a Raft RPC with its group id for multiplexed transport.
func EncodeGroupRPC(shard core.ShardID, rpc []byte) []byte {
	out := make([]byte, groupRPCHeaderSize+len(rpc))
	copy(out[:4], groupRPCMagic)
	binary.LittleEndian.PutUint32(out[4:8], uint32(shard))
	copy(out[groupRPCHeaderSize:], rpc)
	return out
}

// DecodeGroupRPC splits a multiplexed group RPC envelope.
func DecodeGroupRPC(data []byte) (core.ShardID, []byte, error) {
	if len(data) < groupRPCHeaderSize || string(data[:4]) != groupRPCMagic {
		return 0, nil, core.Newf(core.KindCorrupt, "invalid multi-raft group RPC envelope")
	}
	shard := core.ShardID(binary.LittleEndian.Uint32(data[4:8]))
	return shard, data[groupRPCHeaderSize:], nil
}

// HandleGroupRPC routes an RPC addressed to a shard group. Unknown group ids
// return KindNotFound. The RPC body is an encoded RaftMessage handled with
// request/reply semantics (RaftNode.HandleRPC).
func (m *MultiRaft) HandleGroupRPC(shard core.ShardID, rpc []byte) ([]byte, error) {
	n, err := m.groupNode(shard)
	if err != nil {
		return nil, err
	}
	return n.HandleRPC(rpc)
}

// HandleMultiplexedRPC decodes a group envelope and routes it via
// HandleGroupRPC (request/reply semantics).
func (m *MultiRaft) HandleMultiplexedRPC(payload []byte) ([]byte, error) {
	shard, rpc, err := DecodeGroupRPC(payload)
	if err != nil {
		return nil, err
	}
	return m.HandleGroupRPC(shard, rpc)
}

// HandleTransportMessage is the MessageHandler for symmetric transports
// (Step semantics). Replies and new outbound messages are drained by
// SendPending.
func (m *MultiRaft) HandleTransportMessage(from NodeID, msgType MsgType, payload []byte) error {
	if msgType != MsgRPC {
		return core.Newf(core.KindValidation, "unexpected multi-raft transport message type %d", msgType)
	}
	shard, rpc, err := DecodeGroupRPC(payload)
	if err != nil {
		return err
	}
	n, err := m.groupNode(shard)
	if err != nil {
		return err
	}
	return n.ReceiveMessage(from, MsgRPC, rpc)
}

// TransportHandler returns a transport MessageHandler for this MultiRaft node.
func (m *MultiRaft) TransportHandler() MessageHandler { return m.HandleTransportMessage }

func (m *MultiRaft) sendMessage(ctx context.Context, transport RaftMessageSender, shard core.ShardID, msg RaftMessage) error {
	payload, err := EncodeRaftMessage(msg)
	if err != nil {
		return err
	}
	return transport.SendMessage(ctx, msg.To, MsgRPC, EncodeGroupRPC(shard, payload))
}

func (m *MultiRaft) drainPendingSnapshot(g *raftGroup, ctx context.Context, transport RaftMessageSender) error {
	th := m.cfg.SnapshotThrottle
	now := m.cfg.Now()
	g.smu.Lock()
	defer g.smu.Unlock()
	if len(g.pending) == 0 {
		return nil
	}
	if th.Window <= 0 {
		th.Window = time.Second
	}
	if g.snapWin.IsZero() || now.Sub(g.snapWin) >= th.Window {
		g.snapWin = now
		g.snapN = 0
		g.snapB = 0
	}
	var firstErr error
	for len(g.pending) > 0 {
		msg := g.pending[0]
		if msg.Kind == raftInstall {
			if th.MaxChunksPerWindow > 0 && g.snapN >= th.MaxChunksPerWindow {
				m.snapshotChunksThrottled.Add(1)
				break
			}
			if th.MaxBytesPerWindow > 0 && g.snapB+int64(len(msg.Data)) > th.MaxBytesPerWindow {
				m.snapshotChunksThrottled.Add(1)
				break
			}
		}
		if err := m.sendMessage(ctx, transport, g.id, msg); err != nil {
			firstErr = err
			break
		}
		g.pending = g.pending[1:]
		if msg.Kind == raftInstall {
			g.snapN++
			g.snapB += int64(len(msg.Data))
			m.snapshotChunksSent.Add(1)
			m.snapshotBytesSent.Add(uint64(len(msg.Data)))
		}
	}
	if len(g.pending) > 0 {
		m.snapshotPendingTotal.Store(uint64(len(g.pending)))
	} else {
		m.snapshotPendingTotal.Store(0)
	}
	return firstErr
}

func (m *MultiRaft) sendPendingGroup(ctx context.Context, transport RaftMessageSender, g *raftGroup) error {
	if ctx == nil {
		ctx = context.Background()
	}
	msgs := g.node.DrainMessages()
	var errs []error
	// Snapshot install chunks are appended to the throttled queue; other
	// messages are sent immediately to preserve election/heartbeat liveness.
	g.smu.Lock()
	for _, msg := range msgs {
		if msg.Kind == raftInstall {
			g.pending = append(g.pending, msg)
			continue
		}
		g.smu.Unlock()
		errs = append(errs, m.sendMessage(ctx, transport, g.id, msg))
		g.smu.Lock()
	}
	g.smu.Unlock()
	if err := m.drainPendingSnapshot(g, ctx, transport); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// SendPending drains all group outboxes through transport, applying the
// per-node snapshot throttling configuration. Drive Tick and SendPending
// periodically.
func (m *MultiRaft) SendPending(ctx context.Context, transport RaftMessageSender) error {
	if transport == nil {
		return core.Newf(core.KindValidation, "MultiRaft transport is required")
	}
	m.mu.RLock()
	groups := make([]*raftGroup, 0, len(m.groups))
	for _, g := range m.groups {
		groups = append(groups, g)
	}
	m.mu.RUnlock()
	sort.Slice(groups, func(i, j int) bool { return groups[i].id < groups[j].id })
	var errs []error
	for _, g := range groups {
		errs = append(errs, m.sendPendingGroup(ctx, transport, g))
	}
	return errors.Join(errs...)
}

// SendPendingGroup drains one group's outbox through transport.
func (m *MultiRaft) SendPendingGroup(ctx context.Context, shard core.ShardID, transport RaftMessageSender) error {
	if transport == nil {
		return core.Newf(core.KindValidation, "MultiRaft transport is required")
	}
	m.mu.RLock()
	g, ok := m.groups[shard]
	m.mu.RUnlock()
	if !ok {
		return core.Newf(core.KindNotFound, "unknown Raft group %d", shard)
	}
	return m.sendPendingGroup(ctx, transport, g)
}

// SnapshotThrottleStats returns snapshot transfer throttling counters.
func (m *MultiRaft) SnapshotThrottleStats() SnapshotThrottleStats {
	return SnapshotThrottleStats{
		ChunksSent:      m.snapshotChunksSent.Load(),
		ChunksThrottled: m.snapshotChunksThrottled.Load(),
		BytesSent:       m.snapshotBytesSent.Load(),
		Pending:         m.snapshotPendingTotal.Load(),
	}
}

// GroupSnapshot triggers a state-machine snapshot for a group.
func (m *MultiRaft) GroupSnapshot(shard core.ShardID) error {
	n, err := m.groupNode(shard)
	if err != nil {
		return err
	}
	return n.Snapshot()
}

// Close closes all group logs.
func (m *MultiRaft) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	groups := make([]*raftGroup, 0, len(m.groups))
	for _, g := range m.groups {
		groups = append(groups, g)
	}
	m.groups = make(map[core.ShardID]*raftGroup)
	m.mu.Unlock()
	var errs []error
	for _, g := range groups {
		errs = append(errs, g.log.Close())
	}
	return errors.Join(errs...)
}
