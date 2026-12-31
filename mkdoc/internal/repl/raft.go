package repl

import "time"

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

// ApplyStateMachine is implemented by the storage+doc layer.
type ApplyStateMachine interface {
	Apply(index LogIndex, term Term, command []byte) error
	Snapshot() ([]byte, error)
	RestoreSnapshot(snapshot []byte) error
}

// RaftNode is the Raft consensus core (hand-rolled; revisit hashicorp/raft if
// the M8 timeline slips).
//
// TODO(M8):
//   - persistent state: currentTerm, votedFor, and a dedicated Raft log
//     (append + truncate suffix + fsync before replying to RPCs; NOT the storage WAL)
//   - volatile: commitIndex, lastApplied, leader state (nextIndex[], matchIndex[])
//   - RPCs: RequestVote (with PreVote), AppendEntries (batch + compact), InstallSnapshot
//   - election timer randomized (150-300ms), heartbeat (50ms), leader lease for
//     linearizable reads + ReadIndex
//   - commit rule: replicate to majority on current term; apply in order to state machine
//   - snapshotting: trigger on log size; InstallSnapshot streaming chunks
//   - membership changes: joint consensus (safe) — add/remove voter/learner
//   - leader transfer/stepdown, disruption handling
//   - tests: deterministic simulation harness in Go (in-process network with
//     partitions, clock skew, crash/rejoin, message reorder/duplicate);
//     linearizability checker
type RaftNode struct {
	Config RaftConfig
	Term   Term
	Role   Role
}

// Propose proposes a command; it returns once committed+applied (or error).
func (n *RaftNode) Propose(command []byte) (uint64, error) { panic("TODO(M8): Raft propose") }

// ReadIndex performs a linearizable read barrier on the leader.
func (n *RaftNode) ReadIndex() (uint64, error) { panic("TODO(M8): Raft ReadIndex") }

// HandleRPC handles an inbound RPC and returns the reply.
func (n *RaftNode) HandleRPC(rpc []byte) ([]byte, error) { panic("TODO(M8): Raft RPC handler") }
