package repl

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Role is a Raft role.
type Role uint8

const (
	RoleFollower Role = iota
	RoleCandidate
	RoleLeader
)

// Term is a Raft term number.
type Term uint64

// NodeID identifies a Raft node/member.
type NodeID uint64

// LogIndex is a Raft log index.
type LogIndex uint64

// RaftConfig configures a Raft node.
type RaftConfig struct {
	NodeID             NodeID
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	MaxAppendEntries   int
	Membership         RaftMembership
	Now                func() time.Time
	Seed               uint64
	RequestTimeout     time.Duration
	SnapshotEvery      LogIndex
}

// DefaultRaftConfig returns defaults.
func DefaultRaftConfig() RaftConfig {
	return RaftConfig{
		NodeID:             1,
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		MaxAppendEntries:   512,
	}
}

// ApplyStateMachine is implemented by the storage and document layers.
// Restart restores the last snapshot and replays committed commands. A
// separately durable state machine must checkpoint or deduplicate by index.
type ApplyStateMachine interface {
	Apply(index LogIndex, term Term, command []byte) error
	Snapshot() ([]byte, error)
	RestoreSnapshot(snapshot []byte) error
}

// RaftMembership contains the current (or proposed joint) voters and learners.
type RaftMembership struct {
	Voters   []NodeID
	Learners []NodeID
}

type raftMembership struct {
	Old      []NodeID
	New      []NodeID // nonempty while a joint configuration is active
	Learners []NodeID
}

func canonicalMembership(m RaftMembership) (RaftMembership, error) {
	out := RaftMembership{slices.Clone(m.Voters), slices.Clone(m.Learners)}
	if len(out.Voters) == 0 || len(out.Voters)+len(out.Learners) > 256 {
		return RaftMembership{}, core.Newf(core.KindValidation, "invalid Raft membership size")
	}
	slices.Sort(out.Voters)
	slices.Sort(out.Learners)
	seen := make(map[NodeID]bool)
	for _, nodes := range [][]NodeID{out.Voters, out.Learners} {
		for _, id := range nodes {
			if id == 0 || seen[id] {
				return RaftMembership{}, core.Newf(core.KindValidation, "invalid or duplicate Raft member %d", id)
			}
			seen[id] = true
		}
	}
	return out, nil
}
func (c raftMembership) voter(id NodeID) bool {
	return slices.Contains(c.Old, id) || slices.Contains(c.New, id)
}
func (c raftMembership) member(id NodeID) bool { return c.voter(id) || slices.Contains(c.Learners, id) }
func (c raftMembership) nodes() []NodeID {
	ids := append(slices.Clone(c.Old), c.New...)
	ids = append(ids, c.Learners...)
	slices.Sort(ids)
	return slices.Compact(ids)
}
func (c raftMembership) quorum(yes func(NodeID) bool) bool {
	for _, voters := range [][]NodeID{c.Old, c.New} {
		if len(voters) == 0 {
			continue
		}
		count := 0
		for _, id := range voters {
			if yes(id) {
				count++
			}
		}
		if count <= len(voters)/2 {
			return false
		}
	}
	return len(c.Old) > 0
}

const (
	raftPreVote uint8 = iota + 1
	raftPreVoteReply
	raftVote
	raftVoteReply
	raftAppend
	raftAppendReply
	raftInstall
	raftInstallReply
	raftProbe
	raftProbeReply
	raftTimeoutNow
)
const (
	raftCommand byte = iota
	raftNoOp
	raftJoint
	raftFinal
)
const raftSnapshotMax = 64 << 20
const raftCommandMax = 8 << 20

// RaftMessage is a transport-neutral envelope. Senders must be authenticated
// by the transport. From is checked against the transport identity by Step.
type RaftMessage struct {
	SnapshotCRC         uint32 `json:",omitempty"`
	Kind                uint8
	From, To            NodeID
	Term, Campaign      Term
	Sequence            uint64
	Prev                LogIndex
	PrevTerm            Term
	Commit, Match, Hint LogIndex
	Success             bool
	Entries             []RaftEntry
	SnapIndex           LogIndex
	SnapTerm            Term
	Offset, Total       uint32
	Data                []byte
}

type raftProgress struct {
	next, match LogIndex
	snapshot    LogIndex
	offset      uint32
}
type raftSnapshot struct {
	Index      LogIndex
	Term       Term
	Membership raftMembership
	State      []byte
}
type raftSnapshotTransfer struct {
	crc                uint32
	from               NodeID
	term, snapshotTerm Term
	index              LogIndex
	total              uint32
	bytes              []byte
}
type raftNodeDisk struct {
	Commit   LogIndex
	Snapshot *raftSnapshot
}
type raftReadRound struct {
	start  time.Time
	votes  map[NodeID]bool
	result chan RaftReadResult
	lease  bool
}

type RaftReadResult struct {
	Index LogIndex
	Err   error
}

type RaftStatus struct {
	ID, Leader                      NodeID
	Term                            Term
	Role                            Role
	Commit, Applied, Last, Snapshot LogIndex
	Voters, JointVoters, Learners   []NodeID
	Failure                         error
}

// RaftNode is driven by Tick and inbound Step calls. DrainMessages hands
// outbound messages to the transport without holding the node lock. Status
// gives a race-safe view of public state. Applications serialize state machine
// reads with their own Apply implementation and wait for a ReadIndex barrier.
type RaftNode struct {
	snapshotCRC  uint32
	finalPending bool
	Config       RaftConfig
	Term         Term
	Role         Role

	mu                                                            sync.Mutex
	log                                                           *RaftLog
	sm                                                            ApplyStateMachine
	random                                                        *rand.Rand
	vote, leader                                                  NodeID
	deadline, heartbeat, leaderContact, leaseUntil, transferUntil time.Time
	clock                                                         func() time.Time
	campaign                                                      Term
	campaignSequence                                              uint64
	votes                                                         map[NodeID]bool
	preVoting                                                     bool
	commit, applied                                               LogIndex
	currentTermReady                                              LogIndex
	committed, effective                                          raftMembership
	progress                                                      map[NodeID]*raftProgress
	reads                                                         map[uint64]*raftReadRound
	sequence, leaseRound                                          uint64
	snapshot                                                      *raftSnapshot
	snapshotWire                                                  []byte
	incoming                                                      raftSnapshotTransfer
	out                                                           []RaftMessage
	change                                                        chan struct{}
	failure                                                       error
}

func NewRaftNode(cfg RaftConfig, log *RaftLog, sm ApplyStateMachine) (*RaftNode, error) {
	if log == nil || sm == nil {
		return nil, core.Newf(core.KindValidation, "Raft log and state machine are required")
	}
	d := DefaultRaftConfig()
	if cfg.NodeID == 0 {
		cfg.NodeID = d.NodeID
	}
	if cfg.ElectionTimeoutMin == 0 {
		cfg.ElectionTimeoutMin = d.ElectionTimeoutMin
	}
	if cfg.ElectionTimeoutMax == 0 {
		cfg.ElectionTimeoutMax = d.ElectionTimeoutMax
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = d.HeartbeatInterval
	}
	if cfg.MaxAppendEntries == 0 {
		cfg.MaxAppendEntries = d.MaxAppendEntries
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = 5 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.HeartbeatInterval <= 0 || cfg.ElectionTimeoutMin <= cfg.HeartbeatInterval ||
		cfg.ElectionTimeoutMax < cfg.ElectionTimeoutMin || cfg.MaxAppendEntries < 1 || cfg.MaxAppendEntries > core.MaxInflightAppendEntries || cfg.RequestTimeout < 0 {
		return nil, core.Newf(core.KindValidation, "invalid Raft timing or batch limits")
	}
	if len(cfg.Membership.Voters) == 0 && len(cfg.Membership.Learners) == 0 {
		cfg.Membership.Voters = []NodeID{cfg.NodeID}
	}
	initial, err := canonicalMembership(cfg.Membership)
	if err != nil {
		return nil, err
	}
	cfg.Membership = initial
	state, err := log.State()
	if err != nil {
		return nil, err
	}
	n := &RaftNode{Config: cfg, Term: state.CurrentTerm, vote: state.VotedFor, log: log, sm: sm, clock: cfg.Now,
		random:    rand.New(rand.NewPCG(cfg.Seed+uint64(cfg.NodeID), uint64(cfg.NodeID))),
		committed: raftMembership{Old: initial.Voters, Learners: initial.Learners}, change: make(chan struct{}),
		reads: make(map[uint64]*raftReadRound)}
	n.resetElection(n.clock())
	if err = n.restoreDisk(); err != nil {
		return nil, err
	}
	return n, nil
}

func (n *RaftNode) Status() RaftStatus {
	n.mu.Lock()
	defer n.mu.Unlock()
	s := RaftStatus{ID: n.Config.NodeID, Leader: n.leader, Term: n.Term, Role: n.Role, Commit: n.commit, Applied: n.applied, Failure: n.failure,
		Voters: slices.Clone(n.effective.Old), JointVoters: slices.Clone(n.effective.New), Learners: slices.Clone(n.effective.Learners)}
	if n.log != nil {
		s.Last = n.log.LastIndex()
		s.Snapshot = n.log.BaseIndex()
	}
	return s
}

func (n *RaftNode) resetElection(now time.Time) {
	delta := n.Config.ElectionTimeoutMax - n.Config.ElectionTimeoutMin
	wait := n.Config.ElectionTimeoutMin
	if delta > 0 {
		wait += time.Duration(n.random.Int64N(int64(delta)))
	}
	n.deadline = now.Add(wait)
}

func (n *RaftNode) signal() {
	close(n.change)
	n.change = make(chan struct{})
}
func (n *RaftNode) fail(err error) error {
	if err != nil && n.failure == nil {
		n.failure = err
		n.Role = RoleFollower
		n.leader = 0
		n.out = nil
		n.finishReads(err)
		n.signal()
	}
	return err
}

func (n *RaftNode) emit(to NodeID, m RaftMessage) {
	m.From, m.To, m.Term = n.Config.NodeID, to, n.Term
	n.out = append(n.out, m)
}

func (n *RaftNode) DrainMessages() []RaftMessage {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := n.out
	n.out = nil
	return out
}

// Tick advances election and heartbeat timers using the injected clock.
func (n *RaftNode) Tick() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.log == nil {
		return core.Newf(core.KindValidation, "Raft node is not initialized")
	}
	if n.failure != nil {
		return n.failure
	}
	now := n.clock()
	if n.Role == RoleLeader {
		if !now.Before(n.heartbeat) {
			n.heartbeat = now.Add(n.Config.HeartbeatInterval)
			if err := n.replicate(); err != nil {
				return n.fail(err)
			}
			n.renewLease(now)
		}
		return nil
	}
	if !now.Before(n.deadline) && n.effective.voter(n.Config.NodeID) {
		return n.fail(n.beginPreVote(now))
	}
	return nil
}

func (n *RaftNode) beginPreVote(now time.Time) error {
	if n.Term == math.MaxUint64 {
		return core.Newf(core.KindInternal, "Raft term exhausted")
	}
	n.resetElection(now)
	n.preVoting = true
	n.campaign = n.Term + 1
	n.campaignSequence++
	n.votes = map[NodeID]bool{n.Config.NodeID: true}
	if n.effective.quorum(func(id NodeID) bool { return n.votes[id] }) {
		return n.beginElection(now)
	}
	for _, id := range n.effective.nodes() {
		if id != n.Config.NodeID && n.effective.voter(id) {
			n.emit(id, RaftMessage{Kind: raftPreVote, Campaign: n.campaign, Sequence: n.campaignSequence, Prev: n.log.LastIndex(), PrevTerm: n.log.LastTerm()})
		}
	}
	return nil
}

func (n *RaftNode) beginElection(now time.Time) error {
	if n.Term == math.MaxUint64 {
		return core.Newf(core.KindInternal, "Raft term exhausted")
	}
	if err := n.log.SaveTermAndVote(n.Term+1, n.Config.NodeID); err != nil {
		return err
	}
	n.Term++
	n.vote = n.Config.NodeID
	n.Role = RoleCandidate
	n.leader = 0
	n.preVoting = false
	n.leaderContact = time.Time{}
	n.resetElection(now)
	n.votes = map[NodeID]bool{n.Config.NodeID: true}
	n.signal()
	if n.effective.quorum(func(id NodeID) bool { return n.votes[id] }) {
		return n.becomeLeader(now)
	}
	for _, id := range n.effective.nodes() {
		if id != n.Config.NodeID && n.effective.voter(id) {
			n.emit(id, RaftMessage{Kind: raftVote, Prev: n.log.LastIndex(), PrevTerm: n.log.LastTerm()})
		}
	}
	return nil
}

func (n *RaftNode) becomeLeader(now time.Time) error {
	n.Role, n.leader = RoleLeader, n.Config.NodeID
	n.progress = make(map[NodeID]*raftProgress)
	n.updateProgress()
	pos, err := n.appendEntry(raftNoOp, nil)
	if err != nil {
		return err
	}
	n.currentTermReady = pos
	n.heartbeat = now.Add(n.Config.HeartbeatInterval)
	n.signal()
	if err = n.advanceCommit(); err != nil {
		return err
	}
	if n.Role != RoleLeader {
		return nil
	}
	n.renewLease(now)
	return n.replicate()
}

func (n *RaftNode) follow(term Term, leader NodeID, now time.Time) error {
	if term > n.Term {
		if err := n.log.SaveTermAndVote(term, 0); err != nil {
			return err
		}
		n.Term, n.vote = term, 0
		n.leaderContact = time.Time{}
	}
	if n.Role != RoleFollower || n.leader != leader {
		n.finishReads(core.Newf(core.KindConflict, "Raft leadership changed"))
		n.out = nil
		n.signal()
	}
	n.Role, n.leader = RoleFollower, leader
	n.preVoting = false
	n.leaseUntil, n.transferUntil = time.Time{}, time.Time{}
	n.resetElection(now)
	if leader != 0 {
		n.leaderContact = now
	}
	return nil
}

func (n *RaftNode) logUpToDate(m RaftMessage) bool {
	term := n.log.LastTerm()
	return m.PrevTerm > term || (m.PrevTerm == term && m.Prev >= n.log.LastIndex())
}

// Step consumes an authenticated RPC. Transport send failures are recovered by
// the next heartbeat or election round.
func (n *RaftNode) Step(from NodeID, m RaftMessage) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.stepMessage(from, m)
}

func (n *RaftNode) stepMessage(from NodeID, m RaftMessage) error {
	if n.log == nil {
		return core.Newf(core.KindValidation, "Raft node is not initialized")
	}
	if n.failure != nil {
		return n.failure
	}
	if from == 0 || from != m.From || from == n.Config.NodeID || m.To != n.Config.NodeID || m.Kind < raftPreVote || m.Kind > raftTimeoutNow {
		return core.Newf(core.KindValidation, "invalid Raft message envelope")
	}
	if err := n.validateMessage(m); err != nil {
		return err
	}
	return n.fail(n.step(m))
}

func (n *RaftNode) validateMessage(m RaftMessage) error {
	if m.Term == 0 {
		switch m.Kind {
		case raftVote, raftAppend, raftInstall, raftProbe, raftTimeoutNow:
			return core.Newf(core.KindValidation, "Raft request has term zero")
		}
	}
	if m.Kind == raftAppend {
		if m.Prev == math.MaxUint64 || len(m.Entries) > core.MaxInflightAppendEntries {
			return core.Newf(core.KindValidation, "oversized Raft append")
		}
		total := 0
		for i, e := range m.Entries {
			total += len(e.Command)
			if total > raftCommandMax+1 || e.Index != m.Prev+1+LogIndex(i) || e.Index == math.MaxUint64 || e.Term == 0 || e.Term > m.Term || len(e.Command) == 0 {
				return core.Newf(core.KindValidation, "invalid Raft append entries")
			}
			if _, err := membershipEntry(e); err != nil {
				return err
			}
		}
	}
	if m.Kind == raftInstall && (m.SnapIndex == 0 || m.SnapIndex == math.MaxUint64 || m.SnapTerm == 0 || m.SnapTerm > m.Term || m.Total == 0 || m.Total > raftSnapshotMax ||
		m.Offset > m.Total || len(m.Data) == 0 || len(m.Data) > core.RaftSnapshotChunkBytes || uint64(len(m.Data)) > uint64(m.Total-m.Offset)) {
		return core.Newf(core.KindValidation, "invalid Raft snapshot chunk")
	}
	return nil
}

func (n *RaftNode) step(m RaftMessage) error {
	now := n.clock()
	if m.Kind == raftPreVote {
		hearingLeader := n.Role == RoleLeader || (!n.leaderContact.IsZero() && now.Sub(n.leaderContact) < n.Config.ElectionTimeoutMin)
		yes := !hearingLeader && m.Campaign > n.Term && n.effective.voter(n.Config.NodeID) && n.effective.voter(m.From) && n.logUpToDate(m)
		n.emit(m.From, RaftMessage{Kind: raftPreVoteReply, Campaign: m.Campaign, Sequence: m.Sequence, Success: yes})
		return nil
	}
	leaderTraffic := m.Kind == raftAppend || m.Kind == raftInstall || m.Kind == raftProbe
	// A lagging member may not yet have the newer configuration that elected
	// the sender. Only leader traffic may cross this membership boundary.
	if !leaderTraffic && !n.effective.member(m.From) {
		return nil
	}
	if m.Term > n.Term {
		if err := n.follow(m.Term, 0, now); err != nil {
			return err
		}
	}
	if m.Kind == raftPreVoteReply {
		if n.preVoting && n.Role != RoleLeader && m.Campaign == n.campaign && m.Sequence == n.campaignSequence && m.Success && n.effective.voter(m.From) {
			n.votes[m.From] = true
			if n.effective.quorum(func(id NodeID) bool { return n.votes[id] }) {
				return n.beginElection(now)
			}
		}
		return nil
	}
	if m.Term < n.Term {
		replies := map[uint8]uint8{raftVote: raftVoteReply, raftAppend: raftAppendReply, raftInstall: raftInstallReply, raftProbe: raftProbeReply}
		if kind := replies[m.Kind]; kind != 0 {
			n.emit(m.From, RaftMessage{Kind: kind, Sequence: m.Sequence, Prev: m.Prev, SnapIndex: m.SnapIndex})
		}
		return nil
	}
	switch m.Kind {
	case raftVote:
		yes := n.effective.voter(m.From) && n.effective.voter(n.Config.NodeID) && (n.vote == 0 || n.vote == m.From) && n.logUpToDate(m)
		if yes {
			if n.vote != m.From {
				if err := n.log.SaveTermAndVote(n.Term, m.From); err != nil {
					return err
				}
			}
			n.vote = m.From
			n.preVoting = false
			n.resetElection(now)
		}
		n.emit(m.From, RaftMessage{Kind: raftVoteReply, Success: yes})
	case raftVoteReply:
		if n.Role == RoleCandidate && m.Success && n.effective.voter(m.From) {
			n.votes[m.From] = true
			if n.effective.quorum(func(id NodeID) bool { return n.votes[id] }) {
				return n.becomeLeader(now)
			}
		}
	case raftAppend, raftProbe, raftInstall:
		if n.Role == RoleLeader && m.From != n.Config.NodeID {
			return nil
		}
		if err := n.follow(n.Term, m.From, now); err != nil {
			return err
		}
		switch m.Kind {
		case raftAppend:
			err := n.handleAppend(m)
			if err == nil && n.Role == RoleFollower && n.leader == m.From {
				// State-machine applies run inside handleAppend and may block for
				// longer than the election timeout (e.g. durable WAL fsync). Reset
				// the election timer from completion time so a busy follower does
				// not campaign despite having just processed leader heartbeats.
				after := n.clock()
				n.leaderContact = after
				n.resetElection(after)
			}
			return err
		case raftInstall:
			err := n.handleSnapshot(m)
			if err == nil && n.Role == RoleFollower && n.leader == m.From {
				after := n.clock()
				n.leaderContact = after
				n.resetElection(after)
			}
			return err
		case raftProbe:
			n.emit(m.From, RaftMessage{Kind: raftProbeReply, Sequence: m.Sequence, Success: true})
		}
	case raftAppendReply:
		if n.Role == RoleLeader {
			return n.handleAppendReply(m)
		}
	case raftInstallReply:
		if n.Role == RoleLeader {
			return n.handleSnapshotReply(m)
		}
	case raftProbeReply:
		if n.Role == RoleLeader && m.Success {
			if r := n.reads[m.Sequence]; r != nil {
				r.votes[m.From] = true
				n.completeReads(now)
			}
		}
	case raftTimeoutNow:
		if n.leader == m.From && n.effective.voter(n.Config.NodeID) && n.effective.voter(m.From) &&
			n.log.LastIndex() >= m.Prev && n.log.TermMatches(m.Prev, m.PrevTerm) {
			return n.beginElection(now)
		}
	}
	return nil
}

func (n *RaftNode) handleAppend(m RaftMessage) error {
	prev, ok := n.log.TermAt(m.Prev)
	if m.Prev == 0 && n.log.BaseIndex() == 0 {
		ok = true
	}
	if !ok || prev != m.PrevTerm {
		hint := n.log.LastIndex() + 1
		if m.Prev < n.log.BaseIndex() {
			hint = n.log.BaseIndex() + 1
		}
		if ok && m.Prev >= n.log.BaseIndex() {
			hint = m.Prev
			for hint > n.log.BaseIndex()+1 {
				term, _ := n.log.TermAt(hint - 1)
				if term != prev {
					break
				}
				hint--
			}
		}
		n.emit(m.From, RaftMessage{Kind: raftAppendReply, Prev: m.Prev, Hint: hint})
		return nil
	}
	for _, e := range m.Entries {
		if e.Index > n.commit {
			break
		}
		if term, ok := n.log.TermAt(e.Index); !ok || term != e.Term {
			return core.Newf(core.KindCorrupt, "Raft tried to replace committed entry")
		}
	}
	if err := n.log.AppendEntries(m.Entries); err != nil {
		return err
	}
	match := m.Prev + LogIndex(len(m.Entries))
	if next := min(m.Commit, match); next > n.commit {
		if err := n.setCommit(next); err != nil {
			return err
		}
	}
	if err := n.refreshMembership(); err != nil {
		return err
	}
	n.emit(m.From, RaftMessage{Kind: raftAppendReply, Success: true, Prev: m.Prev, Match: match})
	return nil
}

func (n *RaftNode) handleAppendReply(m RaftMessage) error {
	p := n.progress[m.From]
	if p == nil {
		return nil
	}
	if m.Success {
		if m.Match < m.Prev || m.Match > n.log.LastIndex() {
			return nil
		}
		old := p.match
		if m.Match > p.match {
			p.match = m.Match
			p.next = p.match + 1
		}
		before := n.commit
		if err := n.advanceCommit(); err != nil {
			return err
		}
		if n.Role != RoleLeader {
			return nil
		}
		if n.commit > before {
			return n.replicate()
		}
		if p.match > old && p.next <= n.log.LastIndex() {
			return n.sendAppend(m.From, p)
		}
	} else if m.Prev+1 == p.next && m.Prev >= p.match && p.next > p.match+1 {
		p.next = max(p.match+1, min(p.next-1, max(1, m.Hint)))
		return n.sendAppend(m.From, p)
	}
	return nil
}

func (n *RaftNode) updateProgress() {
	if n.Role != RoleLeader {
		return
	}
	for _, id := range n.effective.nodes() {
		if id == n.Config.NodeID {
			continue
		}
		if n.progress[id] == nil {
			n.progress[id] = &raftProgress{next: n.log.LastIndex() + 1}
		}
	}
	for id := range n.progress {
		if !n.effective.member(id) {
			delete(n.progress, id)
		}
	}
}

func (n *RaftNode) replicate() error {
	for _, id := range n.effective.nodes() {
		if p := n.progress[id]; p != nil {
			if err := n.sendAppend(id, p); err != nil {
				return err
			}
		}
	}
	return nil
}

func (n *RaftNode) sendAppend(id NodeID, p *raftProgress) error {
	if p.next <= n.log.BaseIndex() {
		return n.sendSnapshot(id, p)
	}
	prev := p.next - 1
	term, ok := n.log.TermAt(prev)
	if prev != 0 && !ok {
		return core.Newf(core.KindCorrupt, "missing Raft previous index %d", prev)
	}
	// Bound aggregate command data before JSON serialization and avoid reading a
	// batch of very large commands into memory just to truncate it.
	var entries []RaftEntry
	size := 0
	for i := p.next; i <= n.log.LastIndex() && len(entries) < n.Config.MaxAppendEntries; i++ {
		entry, ok, err := n.log.Entry(i)
		if err != nil {
			return err
		}
		if !ok {
			return core.Newf(core.KindCorrupt, "missing Raft entry %d", i)
		}
		if len(entry.Command) > raftCommandMax+1-size {
			break
		}
		size += len(entry.Command)
		entries = append(entries, entry)
	}
	n.emit(id, RaftMessage{Kind: raftAppend, Prev: prev, PrevTerm: term, Commit: n.commit, Entries: entries})
	return nil
}

func (n *RaftNode) appendEntry(kind byte, data []byte) (LogIndex, error) {
	last := n.log.LastIndex()
	if last >= math.MaxUint64-1 {
		return 0, core.Newf(core.KindInternal, "Raft log index exhausted")
	}
	entry := RaftEntry{Index: last + 1, Term: n.Term, Command: append([]byte{kind}, data...)}
	return entry.Index, n.log.Append([]RaftEntry{entry})
}

func membershipEntry(e RaftEntry) (RaftMembership, error) {
	if len(e.Command) == 0 {
		return RaftMembership{}, core.Newf(core.KindCorrupt, "empty Raft entry")
	}
	switch e.Command[0] {
	case raftCommand:
		return RaftMembership{}, nil
	case raftNoOp:
		if len(e.Command) == 1 {
			return RaftMembership{}, nil
		}
	case raftJoint, raftFinal:
		var m RaftMembership
		if len(e.Command) <= 16<<10 && json.Unmarshal(e.Command[1:], &m) == nil {
			return canonicalMembership(m)
		}
	}
	return RaftMembership{}, core.Newf(core.KindCorrupt, "invalid Raft log entry")
}

func jointMembership(current raftMembership, next RaftMembership) raftMembership {
	return raftMembership{Old: current.Old, New: next.Voters, Learners: next.Learners}
}

func equalMembership(a, b raftMembership) bool {
	return slices.Equal(a.Old, b.Old) && slices.Equal(a.New, b.New) && slices.Equal(a.Learners, b.Learners)
}

func (n *RaftNode) refreshMembership() error {
	current := n.committed
	n.finalPending = false
	for i := n.applied + 1; i <= n.log.LastIndex(); i++ {
		e, ok, err := n.log.Entry(i)
		if err != nil {
			return err
		}
		if !ok {
			return core.Newf(core.KindCorrupt, "missing Raft membership entry")
		}
		if len(e.Command) > 0 && e.Command[0] == raftFinal {
			n.finalPending = true
		}
		if len(e.Command) > 0 && e.Command[0] == raftJoint {
			next, err := membershipEntry(e)
			if err != nil {
				return err
			}
			current = jointMembership(current, next)
		}
	}
	if !equalMembership(current, n.effective) {
		n.effective = current
		n.leaseUntil = time.Time{}
		n.finishReads(core.Newf(core.KindConflict, "Raft membership changed"))
		n.updateProgress()
	}
	return nil
}

func (n *RaftNode) setCommit(index LogIndex) error {
	if index <= n.commit {
		return nil
	}
	if err := n.writeDisk(raftNodeDisk{Commit: index, Snapshot: n.snapshot}); err != nil {
		return err
	}
	n.commit = index
	if err := n.applyCommitted(); err != nil {
		return err
	}
	if err := n.refreshMembership(); err != nil {
		return err
	}
	if n.Config.SnapshotEvery > 0 && n.applied-n.log.BaseIndex() >= n.Config.SnapshotEvery {
		if err := n.takeSnapshot(); err != nil {
			return err
		}
	}
	return nil
}

func (n *RaftNode) applyCommitted() error {
	for n.applied < n.commit {
		i := n.applied + 1
		e, ok, err := n.log.Entry(i)
		if err != nil {
			return err
		}
		if !ok {
			return core.Newf(core.KindCorrupt, "committed Raft entry %d missing", i)
		}
		membership, err := membershipEntry(e)
		if err != nil {
			return err
		}
		switch e.Command[0] {
		case raftCommand:
			if err = n.sm.Apply(i, e.Term, bytes.Clone(e.Command[1:])); err != nil {
				return err
			}
		case raftJoint:
			n.committed = jointMembership(n.committed, membership)
		case raftFinal:
			n.committed = raftMembership{Old: membership.Voters, Learners: membership.Learners}
		}
		n.applied = i
	}
	n.signal()
	return nil
}

func (n *RaftNode) advanceCommit() error {
	for n.Role == RoleLeader {
		for i := n.log.LastIndex(); i > n.commit; i-- {
			term, _ := n.log.TermAt(i)
			if term != n.Term {
				continue
			}
			yes := n.effective.quorum(func(id NodeID) bool {
				if id == n.Config.NodeID {
					return true
				}
				p := n.progress[id]
				return p != nil && p.match >= i
			})
			if yes {
				if err := n.setCommit(i); err != nil {
					return err
				}
				break
			}
		}
		if !n.effective.voter(n.Config.NodeID) {
			// Propagate the final configuration before giving up leadership.
			if err := n.replicate(); err != nil {
				return err
			}
			out := n.out
			err := n.follow(n.Term, 0, n.clock())
			n.out = out
			return err
		}
		if len(n.committed.New) == 0 || n.finalPending {
			break
		}
		// A committed joint configuration is followed by a final entry. Continue
		// using both majorities until that final entry is committed.
		final, _ := json.Marshal(RaftMembership{Voters: n.committed.New, Learners: n.committed.Learners})
		if _, err := n.appendEntry(raftFinal, final); err != nil {
			return err
		}
		n.finalPending = true
	}
	n.completeReads(n.clock())
	return nil
}

func (n *RaftNode) StartProposal(command []byte) (LogIndex, Term, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(command) > raftCommandMax {
		return 0, 0, core.Newf(core.KindValidation, "Raft command too large")
	}
	return n.startProposal(raftCommand, command)
}

func (n *RaftNode) startProposal(kind byte, command []byte) (LogIndex, Term, error) {
	if n.failure != nil {
		return 0, 0, n.failure
	}
	if n.Role != RoleLeader || n.log == nil || n.clock().Before(n.transferUntil) {
		return 0, n.Term, core.Newf(core.KindConflict, "Raft node is not accepting leader proposals")
	}
	index, err := n.appendEntry(kind, command)
	if err == nil && kind == raftJoint {
		err = n.refreshMembership()
	}
	if err == nil {
		err = n.advanceCommit()
	}
	if err == nil && n.Role == RoleLeader {
		err = n.replicate()
	}
	return index, n.Term, n.fail(err)
}

func (n *RaftNode) Propose(command []byte) (uint64, error) {
	timeout := n.Config.RequestTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return n.ProposeContext(ctx, command)
}

func (n *RaftNode) ProposeContext(ctx context.Context, command []byte) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	i, term, err := n.StartProposal(command)
	if err != nil {
		return 0, err
	}
	for {
		n.mu.Lock()
		if n.failure != nil {
			err = n.failure
			n.mu.Unlock()
			return 0, err
		}
		if n.applied >= i && n.Term == term {
			n.mu.Unlock()
			return uint64(i), nil
		}
		if n.Term != term || n.Role != RoleLeader {
			n.mu.Unlock()
			return 0, core.Newf(core.KindConflict, "Raft leadership changed before proposal completed")
		}
		change := n.change
		n.mu.Unlock()
		select {
		case <-change:
		case <-ctx.Done():
			return 0, core.Wrap(core.KindTimeout, ctx.Err(), "Raft proposal deadline")
		}
	}
}

func (n *RaftNode) ChangeMembership(next RaftMembership) (LogIndex, error) {
	next, err := canonicalMembership(next)
	if err != nil {
		return 0, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.effective.New) > 0 {
		return 0, core.Newf(core.KindConflict, "Raft membership change already pending")
	}
	b, err := json.Marshal(next)
	if err != nil {
		return 0, err
	}
	i, _, err := n.startProposal(raftJoint, b)
	return i, err
}

func (n *RaftNode) TransferLeadership(target NodeID) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	p := n.progress[target]
	if n.Role != RoleLeader || !n.effective.voter(target) || p == nil || p.match != n.log.LastIndex() {
		return core.Newf(core.KindConflict, "Raft transfer requires a caught-up voter")
	}
	n.transferUntil = n.clock().Add(n.Config.ElectionTimeoutMax)
	n.emit(target, RaftMessage{Kind: raftTimeoutNow, Prev: n.log.LastIndex(), PrevTerm: n.log.LastTerm()})
	return nil
}
func (n *RaftNode) StepDown() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.log == nil {
		return core.Newf(core.KindValidation, "Raft node is not initialized")
	}
	return n.fail(n.follow(n.Term, 0, n.clock()))
}

func (n *RaftNode) newReadRound(now time.Time, lease bool) (uint64, chan RaftReadResult) {
	n.sequence++
	var result chan RaftReadResult
	if !lease {
		result = make(chan RaftReadResult, 1)
	}
	n.reads[n.sequence] = &raftReadRound{start: now, votes: map[NodeID]bool{n.Config.NodeID: true}, result: result, lease: lease}
	for _, id := range n.effective.nodes() {
		if id != n.Config.NodeID && n.effective.voter(id) {
			n.emit(id, RaftMessage{Kind: raftProbe, Sequence: n.sequence})
		}
	}
	return n.sequence, result
}

func (n *RaftNode) renewLease(now time.Time) {
	// A heartbeat may be faster than a network RTT. Retain the outstanding
	// probe until it is answered or can no longer establish a valid lease.
	if round := n.reads[n.leaseRound]; round != nil && now.Sub(round.start) < n.Config.ElectionTimeoutMin {
		for _, id := range n.effective.nodes() {
			if id != n.Config.NodeID && n.effective.voter(id) && !round.votes[id] {
				n.emit(id, RaftMessage{Kind: raftProbe, Sequence: n.leaseRound})
			}
		}
	} else {
		delete(n.reads, n.leaseRound)
		n.leaseRound, _ = n.newReadRound(now, true)
	}
	n.completeReads(now)
}

func (n *RaftNode) completeReads(now time.Time) {
	if n.Role != RoleLeader || n.currentTermReady == 0 || n.applied < n.currentTermReady {
		return
	}
	for id, r := range n.reads {
		if !n.effective.quorum(func(id NodeID) bool { return r.votes[id] }) {
			continue
		}
		expiry := r.start.Add(n.Config.ElectionTimeoutMin)
		if expiry.After(now) && expiry.After(n.leaseUntil) {
			n.leaseUntil = expiry
		}
		if !r.lease {
			r.result <- RaftReadResult{Index: n.applied}
			close(r.result)
		}
		delete(n.reads, id)
	}
}

func (n *RaftNode) finishReads(err error) {
	for id, r := range n.reads {
		if !r.lease {
			r.result <- RaftReadResult{Err: err}
			close(r.result)
		}
		delete(n.reads, id)
	}
}

// HasLeaderLease reports recent quorum contact under the configured timer.
// ReadIndex independently confirms current leadership with a quorum.
func (n *RaftNode) HasLeaderLease() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.Role == RoleLeader && n.clock().Before(n.leaseUntil)
}

func (n *RaftNode) startRead() (uint64, <-chan RaftReadResult, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.failure != nil {
		return 0, nil, n.failure
	}
	if n.Role != RoleLeader {
		return 0, nil, core.Newf(core.KindConflict, "Raft read requires leader")
	}
	if len(n.reads) >= 128 {
		return 0, nil, core.Newf(core.KindOverloaded, "too many Raft read barriers")
	}
	now := n.clock()
	id, result := n.newReadRound(now, false)
	n.completeReads(now)
	return id, result, nil
}

func (n *RaftNode) ReadIndex() (uint64, error) {
	timeout := n.Config.RequestTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return n.ReadIndexContext(ctx)
}

func (n *RaftNode) ReadIndexContext(ctx context.Context) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	id, result, err := n.startRead()
	if err != nil {
		return 0, err
	}
	select {
	case r := <-result:
		return uint64(r.Index), r.Err
	case <-ctx.Done():
		n.mu.Lock()
		delete(n.reads, id)
		n.mu.Unlock()
		return 0, core.Wrap(core.KindTimeout, ctx.Err(), "Raft read barrier deadline")
	}
}

func EncodeRaftMessage(m RaftMessage) ([]byte, error) {
	data, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	if len(data) > MaxTransportPayload {
		return nil, core.Newf(core.KindValidation, "Raft RPC too large")
	}
	return data, nil
}

func DecodeRaftMessage(b []byte) (RaftMessage, error) {
	var m RaftMessage
	if len(b) == 0 || len(b) > MaxTransportPayload {
		return m, core.Newf(core.KindValidation, "invalid Raft RPC size")
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return m, core.Wrap(core.KindValidation, err, "invalid Raft RPC")
	}
	return m, nil
}

// RaftMessageSender is implemented by the TCP and in-memory transports.
type RaftMessageSender interface {
	SendMessage(context.Context, NodeID, MsgType, []byte) error
}

// ReceiveMessage is the transport handler for a single Raft group.
func (n *RaftNode) ReceiveMessage(from NodeID, kind MsgType, payload []byte) error {
	if kind != MsgRPC {
		return core.Newf(core.KindValidation, "unexpected Raft transport message type")
	}
	m, err := DecodeRaftMessage(payload)
	if err != nil {
		return err
	}
	return n.Step(from, m)
}

// SendPending sends the current outbox through the supplied transport. Drive
// Tick and SendPending periodically even when a transfer fails so Raft can retry.
func (n *RaftNode) SendPending(ctx context.Context, transport RaftMessageSender) error {
	if transport == nil {
		return core.Newf(core.KindValidation, "Raft transport is required")
	}
	var result error
	for _, m := range n.DrainMessages() {
		payload, err := EncodeRaftMessage(m)
		if err == nil {
			err = transport.SendMessage(ctx, m.To, MsgRPC, payload)
		}
		result = errors.Join(result, err)
	}
	return result
}

// HandleRPC adapts encoded request/reply RPCs. Additional messages generated
// by processing the RPC remain available through DrainMessages. A symmetric
// transport should use Step and drain all messages instead.
func (n *RaftNode) HandleRPC(rpc []byte) ([]byte, error) {
	m, err := DecodeRaftMessage(rpc)
	if err != nil {
		return nil, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err = n.stepMessage(m.From, m); err != nil {
		return nil, err
	}
	expected := map[uint8]uint8{raftPreVote: raftPreVoteReply, raftVote: raftVoteReply, raftAppend: raftAppendReply, raftInstall: raftInstallReply, raftProbe: raftProbeReply}
	for i := len(n.out) - 1; i >= 0; i-- {
		reply := n.out[i]
		if reply.To == m.From && expected[m.Kind] == reply.Kind && reply.Sequence == m.Sequence && (reply.Kind != raftAppendReply || reply.Prev == m.Prev) && (reply.Kind != raftInstallReply || reply.SnapIndex == m.SnapIndex) {
			b, err := EncodeRaftMessage(reply)
			n.out = slices.Delete(n.out, i, i+1)
			return b, err
		}
	}
	return nil, nil
}

func (n *RaftNode) Snapshot() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.failure != nil {
		return n.failure
	}
	if n.log == nil {
		return core.Newf(core.KindValidation, "Raft node is not initialized")
	}
	return n.fail(n.takeSnapshot())
}

func goodSnapshot(s *raftSnapshot) bool {
	if s == nil || s.Index == 0 || s.Index == math.MaxUint64 || s.Term == 0 {
		return false
	}
	for _, voters := range [][]NodeID{s.Membership.Old, s.Membership.New} {
		if len(voters) == 0 {
			continue
		}
		if _, err := canonicalMembership(RaftMembership{Voters: voters}); err != nil {
			return false
		}
	}
	if len(s.Membership.Old) == 0 {
		return false
	}
	voters := s.Membership.Old
	if len(s.Membership.New) > 0 {
		voters = s.Membership.New
	}
	_, err := canonicalMembership(RaftMembership{Voters: voters, Learners: s.Membership.Learners})
	return err == nil
}

func (n *RaftNode) takeSnapshot() error {
	if n.applied == 0 || n.applied == n.log.BaseIndex() {
		return nil
	}
	term, ok := n.log.TermAt(n.applied)
	if !ok {
		return core.Newf(core.KindCorrupt, "Raft snapshot index missing")
	}
	b, err := n.sm.Snapshot()
	if err != nil {
		return err
	}
	if len(b) > raftSnapshotMax*3/4-4096 {
		return core.Newf(core.KindValidation, "Raft state machine snapshot exceeds size limit")
	}
	snapshot := &raftSnapshot{Index: n.applied, Term: term, Membership: n.committed, State: bytes.Clone(b)}
	if err = n.storeSnapshot(snapshot, n.commit); err != nil {
		return err
	}
	return n.log.Compact(snapshot.Index, snapshot.Term)
}

func (n *RaftNode) storeSnapshot(s *raftSnapshot, commit LogIndex) error {
	wire, err := json.Marshal(s)
	if err != nil {
		return err
	}
	if len(wire) > raftSnapshotMax {
		return core.Newf(core.KindValidation, "Raft snapshot exceeds size limit")
	}
	if err = n.writeDisk(raftNodeDisk{Commit: commit, Snapshot: s}); err != nil {
		return err
	}
	n.snapshot, n.snapshotWire, n.snapshotCRC = s, wire, coreChecksum(wire)
	return nil
}

func (n *RaftNode) sendSnapshot(id NodeID, p *raftProgress) error {
	s := n.snapshot
	if s == nil {
		return core.Newf(core.KindCorrupt, "Raft compacted log has no snapshot")
	}
	if p.snapshot != s.Index {
		p.snapshot = s.Index
		p.offset = 0
	}
	if p.offset >= uint32(len(n.snapshotWire)) {
		p.offset = 0
	}
	end := min(uint32(len(n.snapshotWire)), p.offset+core.RaftSnapshotChunkBytes)
	n.emit(id, RaftMessage{Kind: raftInstall, SnapshotCRC: n.snapshotCRC, SnapIndex: s.Index, SnapTerm: s.Term, Offset: p.offset, Total: uint32(len(n.snapshotWire)), Data: n.snapshotWire[p.offset:end]})
	return nil
}

func (n *RaftNode) handleSnapshot(m RaftMessage) error {
	reply := RaftMessage{Kind: raftInstallReply, SnapIndex: m.SnapIndex, SnapTerm: m.SnapTerm, Success: true}
	if m.SnapIndex <= n.commit {
		reply.Offset = m.Total
		n.emit(m.From, reply)
		return nil
	}
	transfer := &n.incoming
	if transfer.from != m.From || transfer.term != m.Term || transfer.index != m.SnapIndex || transfer.snapshotTerm != m.SnapTerm || transfer.total != m.Total || transfer.crc != m.SnapshotCRC {
		*transfer = raftSnapshotTransfer{from: m.From, term: m.Term, index: m.SnapIndex, snapshotTerm: m.SnapTerm, total: m.Total, crc: m.SnapshotCRC}
	}
	if m.Offset == uint32(len(transfer.bytes)) {
		transfer.bytes = append(transfer.bytes, m.Data...)
	}
	reply.Offset = uint32(len(transfer.bytes))
	if reply.Offset == m.Total {
		var snapshot raftSnapshot
		if coreChecksum(transfer.bytes) != transfer.crc || json.Unmarshal(transfer.bytes, &snapshot) != nil || !goodSnapshot(&snapshot) || snapshot.Index != m.SnapIndex || snapshot.Term != m.SnapTerm {
			*transfer = raftSnapshotTransfer{}
			// Reject malformed snapshot data before changing persistent state.
			return nil
		}
		if err := n.storeSnapshot(&snapshot, snapshot.Index); err != nil {
			return err
		}
		if err := n.log.installSnapshotBase(snapshot.Index, snapshot.Term); err != nil {
			return err
		}
		if err := n.sm.RestoreSnapshot(bytes.Clone(snapshot.State)); err != nil {
			return err
		}
		n.applied, n.commit, n.committed = snapshot.Index, snapshot.Index, snapshot.Membership
		*transfer = raftSnapshotTransfer{}
		if err := n.refreshMembership(); err != nil {
			return err
		}
		n.signal()
	}
	n.emit(m.From, reply)
	return nil
}

func (n *RaftNode) handleSnapshotReply(m RaftMessage) error {
	p := n.progress[m.From]
	s := n.snapshot
	if p == nil || s == nil || !m.Success || m.SnapIndex != p.snapshot || m.SnapIndex != s.Index || m.SnapTerm != s.Term ||
		m.Offset > uint32(len(n.snapshotWire)) {
		return nil
	}
	if m.Offset == uint32(len(n.snapshotWire)) {
		p.match = max(p.match, s.Index)
		p.next = p.match + 1
		return n.sendAppend(m.From, p)
	}
	if m.Offset > p.offset+core.RaftSnapshotChunkBytes {
		return nil
	}
	if m.Offset != p.offset {
		p.offset = m.Offset
		return n.sendSnapshot(m.From, p)
	}
	return nil
}

func (n *RaftNode) diskPath() string { return filepath.Join(n.log.dir, "raft.node") }

func (n *RaftNode) writeDisk(d raftNodeDisk) error {
	b, err := json.Marshal(d)
	if err != nil {
		return err
	}
	dir := filepath.Dir(n.diskPath())
	temp, err := os.CreateTemp(dir, ".raft-node-*")
	if err != nil {
		return core.Wrap(core.KindIO, err, "create Raft node state")
	}
	defer os.Remove(temp.Name())
	var header [4]byte
	binary.LittleEndian.PutUint32(header[:], coreChecksum(b))
	err = raftWriteFullAt(temp, header[:], 0)
	if err == nil {
		err = raftWriteFullAt(temp, b, 4)
	}
	if err == nil {
		err = raftFsyncFile(temp)
	}
	if err = errors.Join(err, temp.Close()); err != nil {
		return core.Wrap(core.KindIO, err, "persist Raft node state")
	}
	if err = raftRenameFile(temp.Name(), n.diskPath()); err != nil {
		return core.Wrap(core.KindIO, err, "replace Raft node state")
	}
	return raftSyncDir(dir)
}

func (n *RaftNode) restoreDisk() error {
	var disk raftNodeDisk
	f, err := os.Open(n.diskPath())
	if err == nil {
		b, e := io.ReadAll(io.LimitReader(f, raftSnapshotMax+(1<<12)))
		_ = f.Close()
		if e != nil {
			return e
		}
		if len(b) < 4 || len(b) >= raftSnapshotMax+(1<<12) || binary.LittleEndian.Uint32(b) != coreChecksum(b[4:]) || json.Unmarshal(b[4:], &disk) != nil {
			return core.Newf(core.KindCorrupt, "invalid Raft node state")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if disk.Snapshot != nil {
		s := disk.Snapshot
		if !goodSnapshot(s) || s.Term > n.Term || s.Index < n.log.BaseIndex() || s.Index > disk.Commit {
			return core.Newf(core.KindCorrupt, "Raft persisted snapshot does not match log")
		}
		if err = n.log.installSnapshotBase(s.Index, s.Term); err != nil {
			return err
		}
		if err = n.sm.RestoreSnapshot(bytes.Clone(s.State)); err != nil {
			return err
		}
		n.applied, n.committed, n.snapshot = s.Index, s.Membership, s
		n.snapshotWire, err = json.Marshal(s)
		if err != nil {
			return err
		}
		n.snapshotCRC = coreChecksum(n.snapshotWire)
	} else if n.log.BaseIndex() != 0 {
		return core.Newf(core.KindCorrupt, "missing Raft state machine snapshot")
	}
	if disk.Commit > n.log.LastIndex() {
		return core.Newf(core.KindCorrupt, "Raft commit exceeds log")
	}
	n.commit = disk.Commit
	if err = n.applyCommitted(); err != nil {
		return err
	}
	return n.refreshMembership()
}

func (l *RaftLog) TermMatches(index LogIndex, term Term) bool {
	t, ok := l.TermAt(index)
	return (ok && t == term) || (index == 0 && term == 0 && l.BaseIndex() == 0)
}

// installSnapshotBase keeps a matching suffix, otherwise drops only the
// conflicting suffix before advancing the durable base. The node's snapshot
// must already be durable so restart can finish this operation.
func (l *RaftLog) installSnapshotBase(index LogIndex, term Term) error {
	if l.TermMatches(index, term) {
		return l.Compact(index, term)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if index <= l.baseIdx {
		return core.Newf(core.KindCorrupt, "Raft snapshot conflicts with persisted base")
	}
	if err := l.truncateSuffixLocked(index + 1); err != nil {
		return err
	}
	if err := l.writeMetaLocked(l.state, index, term); err != nil {
		return err
	}
	for _, seg := range l.segs {
		_ = seg.file.Close()
		_ = os.Remove(seg.path)
	}
	l.segs = nil
	l.baseIdx, l.baseTrm, l.lastIdx, l.lastTrm = index, term, index, term
	return raftSyncDir(l.dir)
}
