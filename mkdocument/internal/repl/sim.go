package repl

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type simMember struct {
	config RaftConfig
	node   *RaftNode
	log    *RaftLog
}

// RaftSimulation is a deterministic, manually driven network. Simulation
// methods are single-threaded. Its fake clock can be read by concurrent clients.
type RaftSimulation struct {
	dir             string
	ownedDir        bool
	clockMu         sync.RWMutex
	now             time.Time
	random          *rand.Rand
	members         map[NodeID]*simMember
	ids             []NodeID
	queue           []RaftMessage
	blocked         map[[2]NodeID]bool
	factory         func(NodeID) ApplyStateMachine
	drop, duplicate uint32
	reorder         bool
}

func NewRaftSimulation(dir string, seed uint64, factory func(NodeID) ApplyStateMachine) (*RaftSimulation, error) {
	if factory == nil {
		return nil, core.Newf(core.KindValidation, "Raft simulation requires a state machine factory")
	}
	owned := dir == ""
	if owned {
		var err error
		dir, err = os.MkdirTemp("", "mkdocument-raft-sim-")
		if err != nil {
			return nil, err
		}
	}
	return &RaftSimulation{dir: dir, ownedDir: owned, now: time.Unix(1, 0), random: rand.New(rand.NewPCG(seed, seed+1)),
		members: make(map[NodeID]*simMember), blocked: make(map[[2]NodeID]bool), factory: factory}, nil
}

func (s *RaftSimulation) Now() time.Time {
	s.clockMu.RLock()
	defer s.clockMu.RUnlock()
	return s.now
}
func (s *RaftSimulation) Add(cfg RaftConfig) error {
	if cfg.NodeID == 0 || s.members[cfg.NodeID] != nil {
		return core.Newf(core.KindValidation, "invalid or duplicate simulation node")
	}
	cfg.Now = s.Now
	s.members[cfg.NodeID] = &simMember{config: cfg}
	if err := s.Rejoin(cfg.NodeID); err != nil {
		delete(s.members, cfg.NodeID)
		return err
	}
	s.ids = append(s.ids, cfg.NodeID)
	sort.Slice(s.ids, func(i, j int) bool { return s.ids[i] < s.ids[j] })
	return nil
}
func (s *RaftSimulation) Node(id NodeID) *RaftNode {
	if m := s.members[id]; m != nil {
		return m.node
	}
	return nil
}
func (s *RaftSimulation) Crash(id NodeID) error {
	member := s.members[id]
	if member == nil || member.node == nil {
		return nil
	}
	member.node.mu.Lock()
	member.node.fail(core.Newf(core.KindIO, "simulated Raft crash"))
	member.node.mu.Unlock()
	err := member.log.Close()
	member.node, member.log = nil, nil
	queue := s.queue[:0]
	for _, message := range s.queue {
		if message.From != id && message.To != id {
			queue = append(queue, message)
		}
	}
	clear(s.queue[len(queue):])
	s.queue = queue
	return err
}

func (s *RaftSimulation) Rejoin(id NodeID) error {
	m := s.members[id]
	if m == nil || m.node != nil {
		return core.Newf(core.KindValidation, "simulation node unavailable for rejoin")
	}
	path := filepath.Join(s.dir, fmt.Sprintf("node-%d", id))
	log, err := OpenRaftLog(path)
	if err != nil {
		return err
	}
	node, err := NewRaftNode(m.config, log, s.factory(id))
	if err != nil {
		_ = log.Close()
		return err
	}
	m.log, m.node = log, node
	return nil
}

func (s *RaftSimulation) Partition(left, right []NodeID) {
	for _, a := range left {
		for _, b := range right {
			s.blocked[[2]NodeID{a, b}] = true
			s.blocked[[2]NodeID{b, a}] = true
		}
	}
}
func (s *RaftSimulation) Heal() { clear(s.blocked) }

// Faults specifies deterministic per-thousand drop and duplicate rates.
func (s *RaftSimulation) Faults(drop, duplicate uint32, reorder bool) {
	s.drop, s.duplicate, s.reorder = min(drop, 1000), min(duplicate, 1000), reorder
}

func (s *RaftSimulation) Collect() {
	for _, id := range s.ids {
		if node := s.Node(id); node != nil {
			for _, message := range node.DrainMessages() {
				if s.blocked[[2]NodeID{message.From, message.To}] || s.random.Uint32N(1000) < s.drop {
					continue
				}
				s.queue = append(s.queue, message)
				if s.random.Uint32N(1000) < s.duplicate {
					s.queue = append(s.queue, message)
				}
			}
		}
	}
}

func (s *RaftSimulation) Pending() int { return len(s.queue) }

func (s *RaftSimulation) Deliver(index int) error {
	if index < 0 || index >= len(s.queue) {
		return core.Newf(core.KindValidation, "invalid simulation message index")
	}
	m := s.queue[index]
	copy(s.queue[index:], s.queue[index+1:])
	s.queue[len(s.queue)-1] = RaftMessage{}
	s.queue = s.queue[:len(s.queue)-1]
	if s.blocked[[2]NodeID{m.From, m.To}] {
		return nil
	}
	if node := s.Node(m.To); node != nil {
		// Use the wire envelope so payload aliasing cannot mask protocol bugs.
		data, err := EncodeRaftMessage(m)
		if err != nil {
			return err
		}
		copy, err := DecodeRaftMessage(data)
		if err != nil {
			return err
		}
		if err = node.Step(m.From, copy); err != nil {
			return err
		}
	}
	s.Collect()
	return nil
}

func (s *RaftSimulation) Pump(limit int) error {
	s.Collect()
	for n := 0; len(s.queue) > 0 && n < limit; n++ {
		index := 0
		if s.reorder {
			index = s.random.IntN(len(s.queue))
		}
		if err := s.Deliver(index); err != nil {
			return err
		}
	}
	return nil
}

func (s *RaftSimulation) Advance(delta time.Duration, deliveryLimit int) error {
	if delta < 0 {
		return core.Newf(core.KindValidation, "simulation clock cannot move backward")
	}
	s.clockMu.Lock()
	s.now = s.now.Add(delta)
	s.clockMu.Unlock()
	for _, id := range s.ids {
		if node := s.Node(id); node != nil {
			if err := node.Tick(); err != nil {
				return err
			}
		}
	}
	return s.Pump(deliveryLimit)
}

func (s *RaftSimulation) Close() error {
	for _, id := range s.ids {
		if err := s.Crash(id); err != nil {
			return err
		}
	}
	if s.ownedDir {
		return os.RemoveAll(s.dir)
	}
	return nil
}

// RegisterOperation describes a single-register history. Start and End are
// ordered event numbers. End == 0 denotes an incomplete operation whose effect
// may be included if it explains a completed read.
type RegisterOperation struct {
	Start, End uint64
	Write      bool
	Value      string
}

// CheckRegisterLinearizability searches legal sequential histories for up to
// 63 operations. Reads must see the latest preceding write or the initial value.
func CheckRegisterLinearizability(initial string, history []RegisterOperation) (bool, error) {
	if len(history) > 63 {
		return false, core.Newf(core.KindValidation, "register history exceeds checker limit")
	}
	required := uint64(0)
	prereqs := make([]uint64, len(history))
	for i, op := range history {
		if op.Start == 0 || (op.End != 0 && op.End < op.Start) {
			return false, core.Newf(core.KindValidation, "invalid register history interval")
		}
		if op.End != 0 {
			required |= 1 << i
		}
		for j, before := range history {
			if i != j && before.End != 0 && before.End < op.Start {
				prereqs[i] |= 1 << j
			}
		}
	}
	type state struct {
		done  uint64
		value string
	}
	failed := make(map[state]bool)
	var search func(state) bool
	search = func(s state) bool {
		if s.done&required == required {
			return true
		}
		if failed[s] {
			return false
		}
		for i, op := range history {
			bit := uint64(1) << i
			if s.done&bit != 0 || s.done&prereqs[i] != prereqs[i] || (!op.Write && (op.End == 0 || op.Value != s.value)) {
				continue
			}
			next := state{s.done | bit, s.value}
			if op.Write {
				next.value = op.Value
			}
			if search(next) {
				return true
			}
		}
		failed[s] = true
		return false
	}
	return search(state{value: strings.Clone(initial)}), nil
}
