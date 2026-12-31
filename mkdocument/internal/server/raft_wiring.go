package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/protocol"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/repl"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// Replica-set mode wiring (task M8-08).
//
// --replset <name> starts:
//   - one MultiRaft node (metadata group + user-data group 1) over the Raft TCP
//     transport (with the node TLS hook when configured)
//   - a replica-set coordinator for membership/reconfig/admin command semantics
//   - a replicated state machine that applies committed commands to the node's
//     docService storage/WAL (and records oplog commits through the OplogHook)
//   - a replicaEngine implementing protocol.Engine: writes are leader-only
//     (NotPrimary 10107 redirect), reads honour read preference on secondaries,
//     replica admin commands are routed to the replica-set coordinator
//   - dynamic hello topology fields (setName/me/primary/hosts/secondary/
//     isWritablePrimary/topologyVersion) derived from the runtime Raft role
//   - durable cluster metadata in <data_dir>/replset.json plus the Raft log
//     under <data_dir>/raft
//   - graceful stepdown + transport close on shutdown

// ReplicaDataGroup is the Raft group id owning user data.
const ReplicaDataGroup core.ShardID = 1

func parseReplicaNodeMap(raw string) (map[uint64]string, error) {
	out := make(map[uint64]string)
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return out, nil
	}
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		idStr, addr, ok := strings.Cut(part, "=")
		if !ok || strings.TrimSpace(addr) == "" {
			return nil, fmt.Errorf("invalid node mapping %q (want id=host:port)", part)
		}
		id, err := strconv.ParseUint(strings.TrimSpace(idStr), 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("invalid node id in %q", part)
		}
		if _, dup := out[id]; dup {
			return nil, fmt.Errorf("duplicate node id %d", id)
		}
		out[id] = strings.TrimSpace(addr)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("node map must not be empty")
	}
	return out, nil
}

type replicaCommand struct {
	ID   uint64 `json:"id"`
	DB   string `json:"db"`
	Cmd  string `json:"cmd"`
	Args []byte `json:"args"`
}

type applyResult struct {
	reply protocol.WireDoc
	err   error
}

type replicaApplyTask struct {
	index     repl.LogIndex
	term      repl.Term
	cmd       replicaCommand
	malformed bool
}

// replicaStateMachine applies committed Raft commands to the local storage
// state machine (docService over DiskEngine + node WAL). Execution is handed to
// a single ordered worker goroutine so slow durable writes (WAL fsync) never
// block Raft heartbeats/election timers inside the Raft apply loop.
type replicaStateMachine struct {
	w *ReplicaWiring
}

func (sm *replicaStateMachine) Apply(index repl.LogIndex, term repl.Term, command []byte) error {
	var cmd replicaCommand
	malformed := false
	if err := json.Unmarshal(command, &cmd); err != nil {
		// Malformed command bytes must not wedge the Raft apply loop.
		malformed = true
	}
	w := sm.w
	w.applyMu.Lock()
	w.applyQueue = append(w.applyQueue, replicaApplyTask{index: index, term: term, cmd: cmd, malformed: malformed})
	if w.applyCond != nil {
		w.applyCond.Signal()
	}
	w.applyMu.Unlock()
	return nil
}

func (w *ReplicaWiring) applyLoop() {
	defer w.applyWG.Done()
	for {
		w.applyMu.Lock()
		for len(w.applyQueue) == 0 && !w.applyClosing {
			w.applyCond.Wait()
		}
		if len(w.applyQueue) == 0 && w.applyClosing {
			w.applyMu.Unlock()
			return
		}
		task := w.applyQueue[0]
		w.applyQueue[0] = replicaApplyTask{}
		w.applyQueue = w.applyQueue[1:]
		if len(w.applyQueue) == 0 {
			w.applyQueue = nil
		}
		w.applyRunning = true
		w.applyMu.Unlock()

		if !task.malformed {
			reply, err := w.service.RunCommand(context.Background(), nil, task.cmd.DB, task.cmd.Cmd, protocol.WireDoc(task.cmd.Args))
			if err != nil && core.IsKind(err, core.KindDuplicateKey) {
				// Idempotent replay of an already-applied insert keeps convergence.
			}
			if task.cmd.ID != 0 {
				w.pendingMu.Lock()
				ch := w.pending[task.cmd.ID]
				w.pendingMu.Unlock()
				if ch != nil {
					select {
					case ch <- applyResult{reply: reply, err: err}:
					default:
					}
				}
			}
		}
		w.noteApplied(task.index, task.term)
		w.applyMu.Lock()
		w.applyRunning = false
		w.applyCond.Broadcast()
		w.applyMu.Unlock()
	}
}

func (w *ReplicaWiring) waitApplyIdle() {
	w.applyMu.Lock()
	for w.applyRunning || len(w.applyQueue) > 0 {
		w.applyCond.Wait()
	}
	w.applyMu.Unlock()
}

func (sm *replicaStateMachine) Snapshot() ([]byte, error) { return sm.w.snapshot() }
func (sm *replicaStateMachine) RestoreSnapshot(data []byte) error {
	return sm.w.restoreSnapshot(data)
}

type replicaSnapshotDoc struct {
	ID      core.DocID `json:"id"`
	Version uint64     `json:"version"`
	Data    []byte     `json:"data"`
}

type replicaSnapshotColl struct {
	DB   string                `json:"db"`
	Name string                `json:"name"`
	Opts doc.CollectionOptions `json:"opts"`
	Docs []replicaSnapshotDoc  `json:"docs"`
}

type replicaSnapshotFile struct {
	Collections []replicaSnapshotColl `json:"collections"`
}

func (w *ReplicaWiring) snapshot() ([]byte, error) {
	w.waitApplyIdle()
	var snap replicaSnapshotFile
	for _, entry := range w.node.Catalog.Collections() {
		collKey := entry.Database + "." + entry.Name
		sc := replicaSnapshotColl{DB: entry.Database, Name: entry.Name, Opts: entry.Options}
		err := w.node.Disk.ScanDocs(collKey, math.MaxUint64, func(rec storage.DocRecord) error {
			if rec.Deleted {
				return nil
			}
			sc.Docs = append(sc.Docs, replicaSnapshotDoc{ID: rec.DocID, Version: rec.Version, Data: append([]byte(nil), rec.Bytes...)})
			return nil
		})
		if err != nil {
			return nil, err
		}
		snap.Collections = append(snap.Collections, sc)
	}
	return json.Marshal(snap)
}

func (w *ReplicaWiring) restoreSnapshot(data []byte) error {
	var snap replicaSnapshotFile
	if len(data) > 0 {
		if err := json.Unmarshal(data, &snap); err != nil {
			return core.Wrap(core.KindCorrupt, err, "decode replica snapshot")
		}
	}
	// Drop cached handles so they reinitialize from restored storage.
	w.service.mu.Lock()
	w.service.handles = make(map[string]*doc.CollectionHandle)
	w.service.managers = make(map[string]*index.Manager)
	w.service.ids = make(map[string]uint64)
	w.service.mu.Unlock()
	for _, sc := range snap.Collections {
		opts := sc.Opts
		if opts.Name == "" {
			opts.Name = sc.Name
		}
		entry, err := w.node.Catalog.GetCollection(sc.DB, sc.Name)
		if err != nil || entry == nil {
			entry, err = w.node.Catalog.CreateCollection(sc.DB, sc.Name, opts)
			if err != nil && !core.IsKind(err, core.KindDuplicateKey) {
				return err
			}
		}
		collKey := sc.DB + "." + sc.Name
		if err := w.node.Disk.AttachCollection(collKey); err != nil {
			return err
		}
		for _, d := range sc.Docs {
			id := d.ID
			if _, err := w.node.Disk.PutDoc(collKey, &id, d.Data, d.Version); err != nil {
				return err
			}
		}
	}
	return nil
}

// ReplicaWiring is the per-node replica-set runtime.
type ReplicaWiring struct {
	node    *Node
	opts    Options
	service *docService
	engine  *replicaEngine

	name        string
	nodeID      repl.NodeID
	memberID    int
	raftAddr    string
	peers       map[repl.NodeID]string
	voters      []repl.NodeID
	memberHosts map[int]string
	processID   core.ObjectID
	metaPath    string

	transport  *repl.TCPTransport
	multi      *repl.MultiRaft
	replicaSet *repl.ReplicaSet
	sm         *replicaStateMachine

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	sendWake chan struct{}

	applyMu      sync.Mutex
	applyCond    *sync.Cond
	applyQueue   []replicaApplyTask
	applyRunning bool
	applyClosing bool
	applyWG      sync.WaitGroup

	pendingMu sync.Mutex
	pending   map[uint64]chan applyResult
	nextID    atomic.Uint64

	oplogMu   sync.Mutex
	oplog     []doc.DocumentChange
	oplogPath string

	appliedMu sync.Mutex
	lastIndex repl.LogIndex
	lastTerm  repl.Term

	topoMu   sync.Mutex
	lastTopo int64

	startOnce sync.Once
	closeOnce sync.Once
	closeErr  error

	mu     sync.RWMutex
	closed bool
}

// newReplicaWiring constructs and starts the replica-set runtime for a node.
func newReplicaWiring(n *Node, opts Options) (*ReplicaWiring, error) {
	if strings.TrimSpace(opts.ReplSet) == "" {
		return nil, core.Newf(core.KindValidation, "replica set name is required")
	}
	if opts.NodeID == 0 {
		opts.NodeID = 1
	}
	dataDir := n.Config.DataDir
	name := strings.TrimSpace(opts.ReplSet)
	nodeID := repl.NodeID(opts.NodeID)

	peers, err := parseReplicaNodeMap(opts.RaftPeers)
	if err != nil {
		return nil, core.Wrap(core.KindValidation, err, "invalid raft peers")
	}
	hostMap, err := parseReplicaNodeMap(opts.ReplSetMembers)
	if err != nil {
		return nil, core.Wrap(core.KindValidation, err, "invalid replset members")
	}
	// Derive member hosts from the raft peers when not explicitly configured.
	if len(hostMap) == 0 {
		for id, addr := range peers {
			hostMap[id] = addr
		}
	}
	if _, ok := hostMap[uint64(nodeID)]; !ok {
		self := ""
		if len(n.Config.Listen) > 0 {
			self = n.Config.Listen[0]
		}
		if self == "" {
			self = opts.RaftBind
		}
		if self == "" {
			self = "127.0.0.1:0"
		}
		hostMap[uint64(nodeID)] = self
	}
	raftBind := strings.TrimSpace(opts.RaftBind)
	if raftBind == "" {
		raftBind = "127.0.0.1:0"
	}
	peers[uint64(nodeID)] = raftBind
	voters := make([]repl.NodeID, 0, len(peers))
	for id := range peers {
		voters = append(voters, repl.NodeID(id))
	}
	sort.Slice(voters, func(i, j int) bool { return voters[i] < voters[j] })

	memberHosts := make(map[int]string, len(hostMap))
	for id, host := range hostMap {
		memberHosts[int(id)] = host
	}

	w := &ReplicaWiring{
		node:        n,
		opts:        opts,
		service:     n.service,
		name:        name,
		nodeID:      nodeID,
		memberID:    int(nodeID),
		raftAddr:    raftBind,
		peers:       make(map[repl.NodeID]string, len(peers)),
		voters:      voters,
		memberHosts: memberHosts,
		processID:   core.NewObjectID(),
		metaPath:    filepath.Join(dataDir, "replset.json"),
		pending:     make(map[uint64]chan applyResult),
		oplogPath:   filepath.Join(dataDir, "oplog.log"),
	}
	for id, addr := range peers {
		w.peers[repl.NodeID(id)] = addr
	}
	w.engine = &replicaEngine{wiring: w}
	w.sm = &replicaStateMachine{w: w}
	w.applyCond = sync.NewCond(&w.applyMu)
	w.sendWake = make(chan struct{}, 1)
	// Install the oplog hook into the write path before any state-machine apply.
	n.oplogHook = w

	// Replica-set coordinator (membership/metadata/commands).
	rs := repl.NewReplicaSet()
	w.replicaSet = rs
	loaded, err := w.loadMetadata()
	if err != nil {
		return nil, err
	}
	if loaded != nil {
		if loaded.SetName != "" && loaded.SetName != name {
			return nil, core.Newf(core.KindValidation, "data dir belongs to replica set %q, not %q", loaded.SetName, name)
		}
		if err := rs.Initiate(loaded.Config); err != nil && !core.IsKind(err, core.KindConflict) {
			return nil, err
		}
		for _, m := range loaded.Config.Members {
			w.memberHosts[m.ID] = m.Host
		}
	} else {
		cfg := repl.ReplicaSetConfig{Name: name, Version: 1, ProtocolVersion: 1, Term: 1}
		ids := make([]int, 0, len(memberHosts))
		for id := range memberHosts {
			ids = append(ids, id)
		}
		sort.Ints(ids)
		for _, id := range ids {
			cfg.Members = append(cfg.Members, repl.ReplicaMember{ID: id, Host: memberHosts[id], Priority: 1, Votes: 1})
		}
		if err := rs.Initiate(cfg); err != nil {
			return nil, err
		}
		if err := w.saveMetadata(); err != nil {
			return nil, err
		}
	}

	// Raft transport with TLS hook.
	transportPeers := make(map[repl.NodeID]string, len(w.peers))
	for id, addr := range w.peers {
		transportPeers[id] = addr
	}
	w.transport = repl.NewTCPTransport(repl.TransportConfig{
		ClusterID:  name,
		NodeID:     nodeID,
		ListenAddr: raftBind,
		TLSConfig:  n.tlsConfig,
		Peers:      transportPeers,
		Handler: func(from repl.NodeID, msgType repl.MsgType, payload []byte) error {
			w.mu.RLock()
			m := w.multi
			closed := w.closed
			w.mu.RUnlock()
			if closed || m == nil {
				return core.Newf(core.KindOverloaded, "replica node is not ready")
			}
			return m.HandleTransportMessage(from, msgType, payload)
		},
	})

	// MultiRaft: metadata group (0) + user-data group (1).
	multiCfg := repl.MultiRaftConfig{
		NodeID: nodeID,
		Dir:    filepath.Join(dataDir, "raft"),
		StateMachine: func(shard core.ShardID) repl.ApplyStateMachine {
			if shard == ReplicaDataGroup {
				return w.sm
			}
			return nil
		},
		Seed:               uint64(nodeID),
		ElectionTimeoutMin: 500 * time.Millisecond,
		ElectionTimeoutMax: 1000 * time.Millisecond,
		HeartbeatInterval:  100 * time.Millisecond,
		RequestTimeout:     5 * time.Second,
		MetadataMembership: repl.RaftMembership{Voters: voters},
		InitialGroups:      []repl.GroupRegistration{{ShardID: ReplicaDataGroup, Voters: voters}},
	}
	m, err := repl.NewMultiRaft(multiCfg)
	if err != nil {
		_ = w.transport.Close()
		return nil, err
	}
	w.multi = m

	w.ctx, w.cancel = context.WithCancel(context.Background())
	if err := w.transport.Start(); err != nil {
		_ = m.Close()
		return nil, err
	}
	w.startOnce.Do(func() {
		w.applyWG.Add(1)
		go w.applyLoop()
		w.wg.Add(2)
		go w.tickLoop()
		go w.sendLoop()
	})
	return w, nil
}

func (w *ReplicaWiring) tickLoop() {
	defer w.wg.Done()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-ticker.C:
		}
		_ = w.multi.Tick()
		w.syncTopology()
		select {
		case w.sendWake <- struct{}{}:
		default:
		}
	}
}

// sendLoop drains Raft outboxes through the transport asynchronously so a dead
// peer's reconnect backoff never stalls Raft timers/heartbeat scheduling.
func (w *ReplicaWiring) sendLoop() {
	defer w.wg.Done()
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-w.sendWake:
		}
		sendCtx, cancel := context.WithTimeout(w.ctx, 100*time.Millisecond)
		_ = w.multi.SendPending(sendCtx, w.transport)
		cancel()
	}
}

// syncTopology keeps the replica-set coordinator health/role observations and
// topology counter in sync with the Raft leader.
func (w *ReplicaWiring) syncTopology() {
	st := w.raftStatus()
	if st.Leader == 0 {
		return
	}
	// Mark the Raft leader healthy in the coordinator; other members are kept
	// healthy until the Raft election moves leadership.
	if err := w.replicaSet.SetMemberHealthy(int(st.Leader), true); err != nil {
		return
	}
	w.topoMu.Lock()
	if int64(st.Term) > w.lastTopo {
		w.lastTopo = int64(st.Term)
	}
	w.topoMu.Unlock()
}

// Close gracefully steps down (when leader), stops the transport and closes the
// Raft log groups. It is idempotent.
func (w *ReplicaWiring) Close(ctx context.Context) error {
	if w == nil {
		return nil
	}
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closed = true
		m := w.multi
		w.mu.Unlock()
		// Graceful stepdown: relinquish leadership before closing the transport so
		// remaining voters can elect a new primary promptly.
		if m != nil {
			if n, ok := m.Group(ReplicaDataGroup); ok {
				if status := n.Status(); status.Role == repl.RoleLeader {
					_ = n.StepDown()
				}
			}
		}
		if w.cancel != nil {
			w.cancel()
		}
		w.wg.Wait()
		var errs []error
		if w.transport != nil {
			errs = append(errs, w.transport.Close())
		}
		if m != nil {
			errs = append(errs, m.Close())
		}
		// Drain the ordered state-machine queue now that no new Raft applies can
		// arrive, then unblock any remaining in-flight command waiters.
		w.applyMu.Lock()
		w.applyClosing = true
		w.applyCond.Broadcast()
		w.applyMu.Unlock()
		w.applyWG.Wait()
		w.pendingMu.Lock()
		for id, ch := range w.pending {
			select {
			case ch <- applyResult{err: core.Newf(core.KindOverloaded, "replica node is shutting down")}:
			default:
			}
			delete(w.pending, id)
		}
		w.pendingMu.Unlock()
		w.closeErr = errors.Join(errs...)
	})
	return w.closeErr
}

// --- metadata persistence ---

type replicaMetadata struct {
	Version int                   `json:"version"`
	SetName string                `json:"set"`
	NodeID  uint64                `json:"node_id"`
	Config  repl.ReplicaSetConfig `json:"config"`
}

func (w *ReplicaWiring) loadMetadata() (*replicaMetadata, error) {
	data, err := os.ReadFile(w.metaPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, core.Wrap(core.KindIO, err, "read replica-set metadata")
	}
	var meta replicaMetadata
	if err := json.Unmarshal(data, &meta); err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "decode replica-set metadata")
	}
	return &meta, nil
}

func (w *ReplicaWiring) saveMetadata() error {
	cfg := w.replicaSet.Config()
	meta := replicaMetadata{
		Version: 1,
		SetName: w.name,
		NodeID:  uint64(w.nodeID),
		Config:  cfg,
	}
	data, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	tmp := w.metaPath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return core.Wrap(core.KindIO, err, "write replica-set metadata")
	}
	if err := os.Rename(tmp, w.metaPath); err != nil {
		return core.Wrap(core.KindIO, err, "rename replica-set metadata")
	}
	return nil
}

// --- leadership / status helpers ---

func (w *ReplicaWiring) raftStatus() repl.RaftStatus {
	if w == nil {
		return repl.RaftStatus{}
	}
	w.mu.RLock()
	m := w.multi
	w.mu.RUnlock()
	if m == nil {
		return repl.RaftStatus{}
	}
	st, err := m.Status(ReplicaDataGroup)
	if err != nil {
		return repl.RaftStatus{}
	}
	return st
}

// IsLeader reports whether this node is the current Raft leader for user data.
func (w *ReplicaWiring) IsLeader() bool {
	st := w.raftStatus()
	return st.Role == repl.RoleLeader && st.ID == w.nodeID
}

// LeaderID returns the current Raft leader node id (0 when unknown).
func (w *ReplicaWiring) LeaderID() uint64 { return uint64(w.raftStatus().Leader) }

// Term returns the current Raft term.
func (w *ReplicaWiring) Term() uint64 { return uint64(w.raftStatus().Term) }

// WaitLeader blocks until a leader is known (or ctx/timeout expires).
func (w *ReplicaWiring) WaitLeader(ctx context.Context, timeout time.Duration) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	deadline := time.Now().Add(timeout)
	for {
		if id := w.LeaderID(); id != 0 {
			return id, nil
		}
		if time.Now().After(deadline) {
			return 0, core.Newf(core.KindTimeout, "timed out waiting for replica-set leader")
		}
		select {
		case <-ctx.Done():
			return 0, core.Wrap(core.KindTimeout, ctx.Err(), "wait for leader canceled")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// WaitForApplied blocks until the local state machine has applied at least index.
func (w *ReplicaWiring) WaitForApplied(ctx context.Context, index repl.LogIndex, timeout time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	deadline := time.Now().Add(timeout)
	for {
		if w.AppliedIndex() >= uint64(index) {
			return nil
		}
		if time.Now().After(deadline) {
			return core.Newf(core.KindTimeout, "timed out waiting for applied index %d (have %d)", index, w.AppliedIndex())
		}
		select {
		case <-ctx.Done():
			return core.Wrap(core.KindTimeout, ctx.Err(), "wait for applied index canceled")
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// StepDown voluntarily steps down from leadership.
func (w *ReplicaWiring) StepDown() error {
	w.mu.RLock()
	m := w.multi
	w.mu.RUnlock()
	if m == nil {
		return core.Newf(core.KindValidation, "replica node is not initialized")
	}
	if n, ok := m.Group(ReplicaDataGroup); ok {
		if st := n.Status(); st.Role == repl.RoleLeader {
			return n.StepDown()
		}
	}
	return nil
}

func (w *ReplicaWiring) noteApplied(index repl.LogIndex, term repl.Term) {
	w.appliedMu.Lock()
	if index > w.lastIndex {
		w.lastIndex = index
		w.lastTerm = term
	}
	w.appliedMu.Unlock()
}

// AppliedIndex returns the last state-machine applied index.
func (w *ReplicaWiring) AppliedIndex() uint64 {
	w.appliedMu.Lock()
	defer w.appliedMu.Unlock()
	return uint64(w.lastIndex)
}

// --- Engine wrapper ---

func replicaNotPrimaryError(msg string) error {
	if msg == "" {
		msg = "not primary"
	}
	return &core.Error{Kind: core.KindConflict, Msg: msg, Details: map[string]string{
		"reason": "not_primary", "mongo_code": "10107", "mongo_code_name": "NotPrimary",
	}}
}

type replicaEngine struct {
	wiring *ReplicaWiring
}

func (e *replicaEngine) RunCommand(ctx context.Context, sess *protocol.Session, db, cmd string, args protocol.WireDoc) (protocol.WireDoc, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	lower := strings.ToLower(cmd)
	if isReplicaAdminCommandName(lower) {
		reply, err := e.wiring.handleReplicaAdmin(ctx, lower, args)
		if err != nil {
			return nil, err
		}
		return encodeWSReply(reply)
	}
	docArgs, derr := codec.DecodeBSON(args)
	if derr != nil {
		return nil, core.Wrap(core.KindCorrupt, derr, "decode command arguments")
	}
	if isReplicaWriteCommand(lower, docArgs) {
		if !e.wiring.IsLeader() {
			return nil, replicaNotPrimaryError("not primary; writes are accepted by the replica-set primary only")
		}
		propArgs := args
		if lower == "insert" {
			if normalized, nerr := normalizeInsertIDs(docArgs); nerr == nil {
				if raw, encErr := codec.EncodeBSON(normalized); encErr == nil {
					propArgs = protocol.WireDoc(raw)
				}
			}
		}
		return e.wiring.propose(ctx, db, cmd, propArgs)
	}
	// Reads: leader serves all; secondaries serve unless an explicit "primary"
	// read preference was requested (NotPrimary redirect).
	if explicitPrimaryReadPreference(docArgs) && !e.wiring.IsLeader() {
		return nil, replicaNotPrimaryError("not primary; primary read preference requires the primary")
	}
	return e.wiring.service.RunCommand(ctx, sess, db, cmd, args)
}

func encodeWSReply(doc core.Document) (protocol.WireDoc, error) {
	raw, err := codec.EncodeBSON(doc)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "encode command reply")
	}
	return protocol.WireDoc(raw), nil
}

func (w *ReplicaWiring) propose(ctx context.Context, db, cmd string, args protocol.WireDoc) (protocol.WireDoc, error) {
	id := w.nextID.Add(1)
	ch := make(chan applyResult, 1)
	w.pendingMu.Lock()
	w.pending[id] = ch
	w.pendingMu.Unlock()
	defer func() {
		w.pendingMu.Lock()
		delete(w.pending, id)
		w.pendingMu.Unlock()
	}()
	payload, err := json.Marshal(replicaCommand{ID: id, DB: db, Cmd: cmd, Args: []byte(args)})
	if err != nil {
		return nil, err
	}
	_, perr := w.multi.Propose(ctx, ReplicaDataGroup, payload)
	if perr != nil {
		return nil, mapReplicaProposalError(perr)
	}
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case res := <-ch:
		if res.err != nil {
			return res.reply, res.err
		}
		return res.reply, nil
	case <-ctx.Done():
		return nil, core.Wrap(core.KindTimeout, ctx.Err(), "replset write canceled")
	case <-timer.C:
		return nil, core.Newf(core.KindTimeout, "replset write timed out waiting for apply")
	}
}

func mapReplicaProposalError(err error) error {
	if err == nil {
		return nil
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "leadership") || strings.Contains(msg, "leader proposals") ||
		strings.Contains(msg, "not leader") || strings.Contains(msg, "not primary") {
		return replicaNotPrimaryError(err.Error())
	}
	return err
}

func isReplicaWriteCommand(lower string, docArgs core.Document) bool {
	switch lower {
	case "insert", "update", "delete", "findandmodify", "bulkwrite",
		"create", "drop", "collmod", "renamecollection",
		"createindexes", "dropindexes":
		return true
	case "aggregate":
		v, ok := docArgValue(docArgs, "pipeline")
		if !ok {
			return false
		}
		return valueContainsStageAny(v, "$out", "$merge")
	}
	return false
}

func valueContainsStageAny(v core.Value, stages ...string) bool {
	set := make(map[string]bool, len(stages))
	for _, s := range stages {
		set[s] = true
	}
	return valueContainsStageSet(v, set)
}

func valueContainsStageSet(v core.Value, stages map[string]bool) bool {
	switch v.Kind {
	case core.KindDocument:
		for _, f := range v.Doc {
			if stages[f.Key] {
				return true
			}
			if valueContainsStageSet(f.Value, stages) {
				return true
			}
		}
	case core.KindArray:
		for _, el := range v.Array {
			if valueContainsStageSet(el, stages) {
				return true
			}
		}
	}
	return false
}

func explicitPrimaryReadPreference(docArgs core.Document) bool {
	v, ok := docArgValue(docArgs, "$readPreference")
	if !ok || v.Kind != core.KindDocument {
		return false
	}
	mv, ok := codec.Get(v.Doc, "mode")
	if !ok || mv.Kind != core.KindString {
		return false
	}
	return mv.Str == "primary"
}

func normalizeInsertIDs(docArgs core.Document) (core.Document, error) {
	out := docArgs.Clone()
	for i := range out {
		if !strings.EqualFold(out[i].Key, "documents") {
			continue
		}
		if out[i].Value.Kind != core.KindArray {
			continue
		}
		arr := out[i].Value.Array
		for j := range arr {
			if arr[j].Kind != core.KindDocument {
				continue
			}
			doc := arr[j].Doc
			if _, ok := codec.Get(doc, "_id"); !ok {
				newDoc := make(core.Document, 0, len(doc)+1)
				newDoc = append(newDoc, core.Field{Key: "_id", Value: core.Value{Kind: core.KindObjectIDValue, OID: core.NewObjectID()}})
				newDoc = append(newDoc, doc...)
				arr[j] = core.Value{Kind: core.KindDocument, Doc: newDoc}
			}
		}
		out[i].Value = core.Value{Kind: core.KindArray, Array: arr}
	}
	return out, nil
}

// --- hello topology ---

// HelloConfig returns the live topology fields for hello/isMaster replies.
func (w *ReplicaWiring) HelloConfig() protocol.HelloConfig {
	st := w.raftStatus()
	isPrimary := st.Role == repl.RoleLeader && st.ID == w.nodeID
	isSecondary := !isPrimary && st.ID == w.nodeID
	leaderID := int(st.Leader)
	w.mu.RLock()
	hostsCopy := make(map[int]string, len(w.memberHosts))
	for id, h := range w.memberHosts {
		hostsCopy[id] = h
	}
	w.mu.RUnlock()
	primaryHost := ""
	if leaderID != 0 {
		primaryHost = hostsCopy[leaderID]
	}
	me := hostsCopy[w.memberID]
	ids := make([]int, 0, len(hostsCopy))
	for id := range hostsCopy {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	hosts := make([]string, 0, len(ids))
	for _, id := range ids {
		if h := hostsCopy[id]; h != "" {
			hosts = append(hosts, h)
		}
	}
	w.topoMu.Lock()
	counter := int64(st.Term)
	if counter < w.lastTopo {
		counter = w.lastTopo
	}
	if counter > w.lastTopo {
		w.lastTopo = counter
	}
	w.topoMu.Unlock()
	topo := core.Document{
		{Key: "processId", Value: core.Value{Kind: core.KindObjectIDValue, OID: w.processID}},
		{Key: "counter", Value: core.Value{Kind: core.KindInt64, Int64: counter}},
	}
	return protocol.HelloConfig{
		SetName:           w.name,
		Me:                me,
		Primary:           primaryHost,
		Hosts:             hosts,
		IsWritablePrimary: &isPrimary,
		Secondary:         &isSecondary,
		TopologyVersion:   topo,
	}
}

// HelloDynamic supplies live hello fields through protocol HelloConfig.Dynamic.
func (w *ReplicaWiring) HelloDynamic() func() protocol.HelloConfig {
	return w.HelloConfig
}

// --- replica-set admin commands ---

func isReplicaAdminCommandName(lower string) bool {
	switch lower {
	case "replsetinitiate", "replsetreconfig", "replsetgetstatus",
		"replsetstepdown", "replsetsyncfrom", "replsetgetconfig":
		return true
	}
	return false
}

func (w *ReplicaWiring) handleReplicaAdmin(ctx context.Context, lower string, args protocol.WireDoc) (core.Document, error) {
	docArgs, err := codec.DecodeBSON(args)
	if err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "decode replica admin command")
	}
	switch lower {
	case "replsetgetstatus":
		return w.statusDocument(), nil
	case "replsetgetconfig":
		return okConfigDocument(w.replicaSet.Config()), nil
	case "replsetinitiate":
		cfgVal, ok := findCommandArg(docArgs)
		if !ok || cfgVal.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "replSetInitiate requires a configuration document")
		}
		cfg, perr := parseReplicaSetConfigDocument(cfgVal.Doc, w.name)
		if perr != nil {
			return nil, perr
		}
		if err := w.replicaSet.Initiate(cfg); err != nil {
			// replSetInitiate is idempotent when the cluster was already initiated
			// by --replset startup with the same membership configuration.
			if !core.IsKind(err, core.KindConflict) || !sameReplicaMembers(w.replicaSet.Config(), cfg) {
				return nil, err
			}
		}
		w.applyConfigHosts(cfg)
		if err := w.saveMetadata(); err != nil {
			return nil, err
		}
		return core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}, nil
	case "replsetreconfig":
		cfgVal, ok := findCommandArg(docArgs)
		if !ok || cfgVal.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "replSetReconfig requires a configuration document")
		}
		cfg, perr := parseReplicaSetConfigDocument(cfgVal.Doc, w.name)
		if perr != nil {
			return nil, perr
		}
		if err := w.replicaSet.Reconfig(cfg); err != nil {
			return nil, err
		}
		w.applyConfigHosts(cfg)
		if err := w.saveMetadata(); err != nil {
			return nil, err
		}
		return core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}, nil
	case "replsetstepdown":
		secs := int64(60)
		if v, ok := findCommandArg(docArgs); ok {
			if n, ok := numericInt64Val(v); ok && n > 0 {
				secs = n
			}
		}
		_ = w.StepDown()
		_ = w.replicaSet.StepDown(w.memberID, time.Duration(secs)*time.Second)
		return core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}, nil
	case "replsetsyncfrom":
		// Raft handles replication automatically; accept the admin command.
		return core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}, nil
	}
	return nil, core.Newf(core.KindUnsupported, "unsupported replica admin command %s", lower)
}

func findCommandArg(docArgs core.Document) (core.Value, bool) {
	if len(docArgs) == 0 {
		return core.Value{}, false
	}
	return docArgs[0].Value, true
}

func numericInt64Val(v core.Value) (int64, bool) {
	switch v.Kind {
	case core.KindInt32:
		return int64(v.Int32), true
	case core.KindInt64:
		return v.Int64, true
	case core.KindDouble:
		return int64(v.Double), true
	default:
		return 0, false
	}
}

func (w *ReplicaWiring) applyConfigHosts(cfg repl.ReplicaSetConfig) {
	next := make(map[int]string, len(cfg.Members))
	for _, m := range cfg.Members {
		next[m.ID] = m.Host
	}
	w.mu.Lock()
	w.memberHosts = next
	w.mu.Unlock()
}

func sameReplicaMembers(a, b repl.ReplicaSetConfig) bool {
	if a.Name != b.Name || len(a.Members) != len(b.Members) {
		return false
	}
	am := make(map[int]repl.ReplicaMember, len(a.Members))
	for _, m := range a.Members {
		am[m.ID] = m
	}
	for _, m := range b.Members {
		other, ok := am[m.ID]
		if !ok || other.Host != m.Host || other.Priority != m.Priority || other.Votes != m.Votes ||
			other.ArbiterOnly != m.ArbiterOnly || other.Hidden != m.Hidden {
			return false
		}
	}
	return true
}

func parseReplicaSetConfigDocument(d core.Document, defaultName string) (repl.ReplicaSetConfig, error) {
	cfg := repl.ReplicaSetConfig{ProtocolVersion: 1, Version: 1}
	if v, ok := codec.Get(d, "_id"); ok && v.Kind == core.KindString && v.Str != "" {
		cfg.Name = v.Str
	} else if v, ok := codec.Get(d, "name"); ok && v.Kind == core.KindString && v.Str != "" {
		cfg.Name = v.Str
	}
	if cfg.Name == "" {
		cfg.Name = defaultName
	}
	if v, ok := codec.Get(d, "version"); ok {
		if n, ok := numericInt64Val(v); ok && n > 0 {
			cfg.Version = uint64(n)
		}
	}
	if v, ok := codec.Get(d, "term"); ok {
		if n, ok := numericInt64Val(v); ok && n >= 0 {
			cfg.Term = uint64(n)
		}
	}
	membersVal, ok := codec.Get(d, "members")
	if !ok || membersVal.Kind != core.KindArray || len(membersVal.Array) == 0 {
		return repl.ReplicaSetConfig{}, core.Newf(core.KindValidation, "replica-set config requires a non-empty members array")
	}
	for _, entry := range membersVal.Array {
		if entry.Kind != core.KindDocument {
			return repl.ReplicaSetConfig{}, core.Newf(core.KindValidation, "replica-set member must be a document")
		}
		md := entry.Doc
		var m repl.ReplicaMember
		if v, ok := codec.Get(md, "_id"); ok {
			if n, ok := numericInt64Val(v); ok {
				m.ID = int(n)
			}
		} else if v, ok := codec.Get(md, "id"); ok {
			if n, ok := numericInt64Val(v); ok {
				m.ID = int(n)
			}
		}
		if v, ok := codec.Get(md, "host"); ok && v.Kind == core.KindString {
			m.Host = v.Str
		}
		m.Priority = 1
		m.Votes = 1
		if v, ok := codec.Get(md, "priority"); ok {
			switch v.Kind {
			case core.KindDouble:
				m.Priority = v.Double
			default:
				if n, ok := numericInt64Val(v); ok {
					m.Priority = float64(n)
				}
			}
		}
		if v, ok := codec.Get(md, "votes"); ok {
			if n, ok := numericInt64Val(v); ok {
				m.Votes = int(n)
			}
		}
		if v, ok := codec.Get(md, "arbiterOnly"); ok && v.Kind == core.KindBool {
			m.ArbiterOnly = v.Bool
		}
		if v, ok := codec.Get(md, "hidden"); ok && v.Kind == core.KindBool {
			m.Hidden = v.Bool
		}
		if v, ok := codec.Get(md, "delaySeconds"); ok {
			if n, ok := numericInt64Val(v); ok {
				m.DelaySeconds = n
			}
		}
		if v, ok := codec.Get(md, "tags"); ok && v.Kind == core.KindDocument {
			m.Tags = make(map[string]string, len(v.Doc))
			for _, f := range v.Doc {
				if f.Value.Kind == core.KindString {
					m.Tags[f.Key] = f.Value.Str
				}
			}
		}
		cfg.Members = append(cfg.Members, m)
	}
	return cfg, nil
}

func okConfigDocument(cfg repl.ReplicaSetConfig) core.Document {
	members := make([]core.Value, 0, len(cfg.Members))
	for _, m := range cfg.Members {
		md := core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: int32(m.ID)}},
			{Key: "host", Value: core.Value{Kind: core.KindString, Str: m.Host}},
			{Key: "priority", Value: core.Value{Kind: core.KindDouble, Double: m.Priority}},
			{Key: "votes", Value: core.Value{Kind: core.KindInt32, Int32: int32(m.Votes)}},
		}
		if m.ArbiterOnly {
			md = append(md, core.Field{Key: "arbiterOnly", Value: core.Value{Kind: core.KindBool, Bool: true}})
		}
		if m.Hidden {
			md = append(md, core.Field{Key: "hidden", Value: core.Value{Kind: core.KindBool, Bool: true}})
		}
		members = append(members, core.Value{Kind: core.KindDocument, Doc: md})
	}
	confDoc := core.Document{
		{Key: "_id", Value: core.Value{Kind: core.KindString, Str: cfg.Name}},
		{Key: "version", Value: core.Value{Kind: core.KindInt64, Int64: int64(cfg.Version)}},
		{Key: "term", Value: core.Value{Kind: core.KindInt64, Int64: int64(cfg.Term)}},
		{Key: "protocolVersion", Value: core.Value{Kind: core.KindInt32, Int32: int32(cfg.ProtocolVersion)}},
		{Key: "members", Value: core.Value{Kind: core.KindArray, Array: members}},
	}
	return core.Document{
		{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}},
		{Key: "config", Value: core.Value{Kind: core.KindDocument, Doc: confDoc}},
	}
}

func (w *ReplicaWiring) statusDocument() core.Document {
	st := w.raftStatus()
	cfg := w.replicaSet.Config()
	leaderID := int(st.Leader)
	w.mu.RLock()
	hosts := make(map[int]string, len(w.memberHosts))
	for id, h := range w.memberHosts {
		hosts[id] = h
	}
	w.mu.RUnlock()
	ids := make([]int, 0, len(cfg.Members))
	seen := map[int]bool{}
	for _, m := range cfg.Members {
		if !seen[m.ID] {
			seen[m.ID] = true
			ids = append(ids, m.ID)
		}
	}
	for id := range hosts {
		if !seen[id] {
			ids = append(ids, id)
		}
	}
	sort.Ints(ids)
	members := make([]core.Value, 0, len(ids))
	for _, id := range ids {
		host := hosts[id]
		for _, m := range cfg.Members {
			if m.ID == id {
				host = m.Host
				break
			}
		}
		state := int32(2)
		stateStr := "SECONDARY"
		if id == leaderID {
			state = 1
			stateStr = "PRIMARY"
		}
		md := core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: int32(id)}},
			{Key: "name", Value: core.Value{Kind: core.KindString, Str: host}},
			{Key: "health", Value: core.Value{Kind: core.KindDouble, Double: 1}},
			{Key: "state", Value: core.Value{Kind: core.KindInt32, Int32: state}},
			{Key: "stateStr", Value: core.Value{Kind: core.KindString, Str: stateStr}},
			{Key: "uptime", Value: core.Value{Kind: core.KindInt64, Int64: int64(time.Since(w.node.StartedAt).Seconds())}},
			{Key: "optime", Value: core.Value{Kind: core.KindInt64, Int64: int64(st.Applied)}},
		}
		members = append(members, core.Value{Kind: core.KindDocument, Doc: md})
	}
	myState := int32(2)
	if st.Role == repl.RoleLeader && st.ID == w.nodeID {
		myState = 1
	}
	nowMs := time.Now().UnixMilli()
	return core.Document{
		{Key: "set", Value: core.Value{Kind: core.KindString, Str: w.name}},
		{Key: "date", Value: core.Value{Kind: core.KindDateTime, TimeMs: nowMs}},
		{Key: "myState", Value: core.Value{Kind: core.KindInt32, Int32: myState}},
		{Key: "term", Value: core.Value{Kind: core.KindInt64, Int64: int64(st.Term)}},
		{Key: "configVersion", Value: core.Value{Kind: core.KindInt64, Int64: int64(cfg.Version)}},
		{Key: "members", Value: core.Value{Kind: core.KindArray, Array: members}},
		{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}},
	}
}

// --- oplog hook (OplogHook into the write path) ---

// OnCommit implements doc.OplogHook, recording committed document changes.
func (w *ReplicaWiring) OnCommit(changes []doc.DocumentChange) error {
	if len(changes) == 0 {
		return nil
	}
	w.oplogMu.Lock()
	defer w.oplogMu.Unlock()
	for _, ch := range changes {
		w.oplog = append(w.oplog, ch)
		if w.oplogPath != "" {
			rec := map[string]any{
				"collection": ch.Collection,
				"docId":      uint64(ch.DocID),
				"version":    ch.Version,
			}
			if ch.After != nil {
				if raw, err := codec.ToExtendedJSON(ch.After); err == nil {
					rec["after"] = json.RawMessage(raw)
				}
			}
			if line, err := json.Marshal(rec); err == nil {
				if f, ferr := os.OpenFile(w.oplogPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); ferr == nil {
					_, _ = f.Write(append(line, '\n'))
					_ = f.Close()
				}
			}
		}
	}
	return nil
}

// OplogEntries returns a copy of recorded oplog changes.
func (w *ReplicaWiring) OplogEntries() []doc.DocumentChange {
	if w == nil {
		return nil
	}
	w.oplogMu.Lock()
	defer w.oplogMu.Unlock()
	return append([]doc.DocumentChange(nil), w.oplog...)
}

// Engine returns the protocol.Engine for replica-set mode.
func (w *ReplicaWiring) Engine() protocol.Engine { return w.engine }

// MultiRaft exposes the underlying MultiRaft node for tests/diagnostics.
func (w *ReplicaWiring) MultiRaft() *repl.MultiRaft { return w.multi }

// ReplicaSet exposes the replica-set coordinator.
func (w *ReplicaWiring) ReplicaSet() *repl.ReplicaSet { return w.replicaSet }

// Transport exposes the Raft TCP transport.
func (w *ReplicaWiring) Transport() *repl.TCPTransport { return w.transport }

// NodeID returns this node's replica/raft member id.
func (w *ReplicaWiring) NodeID() uint64 { return uint64(w.nodeID) }

// MemberHost returns the advertised Mongo host for a member id.
func (w *ReplicaWiring) MemberHost(id int) string {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.memberHosts[id]
}

// MetadataPath returns the path of the persisted cluster metadata file.
func (w *ReplicaWiring) MetadataPath() string { return w.metaPath }
