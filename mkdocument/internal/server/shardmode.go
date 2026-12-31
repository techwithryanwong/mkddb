package server

// Sharded-cluster mode wiring (task M9-06).
//
// A shard node (--shard / --mode shard) starts:
//   - a MultiRaft node whose metadata + replicated config group (ShardConfigGroup)
//     voter set is the configured shard-node peers; the config group carries the
//     cluster.shards/collection/chunk metadata (shard.ClusterConfig) and survives
//     leader failover through normal Raft election
//   - a local per-shard data Raft group plus a ChunkManager backed by the
//     replicated config store
//   - a Mongo-wire engine that serves local shard data through docService and
//     internal cluster admin/config commands (clusterGetConfig,
//     clusterApplyConfig, shardCollection, addShard, listShards)
//
// A router node (--router / --mode router) starts:
//   - a mongos-like protocol.Engine that watches config metadata epochs from
//     shard hosts, caches/persists metadata for restarts, and routes write/read
//     commands to the owning shard by shard key (targeted) or scatter-gathers
//     across all shards with reply merging (find/count/aggregate/update/delete)
//   - admin command forwarding: shardCollection creates replicated sharded
//     collection metadata (chunk layout across the registered shards),
//     addShard/listShards update/read cluster config.

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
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
	"github.com/techwithryanwong/mkddb/mkdocument/internal/protocol"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/query"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/repl"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/shard"
)

const (
	// DefaultShardedClusterID is the default cluster identifier for config Raft
	// transport and metadata.
	DefaultShardedClusterID = "mkdocument-sharded"
	// ShardConfigGroup is the reserved MultiRaft group id carrying the replicated
	// cluster metadata (config.shards/collections/chunks).
	ShardConfigGroup core.ShardID = 0xFFFFFFFE
)

func parseShardHostMap(raw string) (map[core.ShardID]string, error) {
	out := make(map[core.ShardID]string)
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return out, nil
	}
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		idStr, host, ok := strings.Cut(part, "=")
		if !ok || strings.TrimSpace(host) == "" {
			return nil, fmt.Errorf("invalid shard host %q (want shardID=host:port)", part)
		}
		id, err := strconv.ParseUint(strings.TrimSpace(idStr), 10, 32)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("invalid shard id in %q", part)
		}
		if _, dup := out[core.ShardID(id)]; dup {
			return nil, fmt.Errorf("duplicate shard id %d", id)
		}
		out[core.ShardID(id)] = strings.TrimSpace(host)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("shard host map must not be empty")
	}
	return out, nil
}

func parseJoinAddrs(raw string) ([]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	seen := map[string]bool{}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if seen[part] {
			continue
		}
		seen[part] = true
		out = append(out, part)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("invalid --join value %q", raw)
	}
	return out, nil
}

func cloneShardConfig(cfg shard.ClusterConfig) shard.ClusterConfig {
	raw, err := json.Marshal(cfg)
	if err != nil {
		return cfg
	}
	var out shard.ClusterConfig
	if err := json.Unmarshal(raw, &out); err != nil {
		return cfg
	}
	return out
}

// --- replicated config state machine -------------------------------------

type configApplyCommand struct {
	ExpectedVersion uint64              `json:"expected_version"`
	OpID            string              `json:"op_id"`
	Next            shard.ClusterConfig `json:"next"`
}

type configSnapshotFile struct {
	Has    bool                `json:"has"`
	Config shard.ClusterConfig `json:"config"`
}

type raftConfigSM struct {
	mu        sync.RWMutex
	cfg       shard.ClusterConfig
	has       bool
	lastOpID  string
	lastOpOK  bool
	lastOpErr string
}

func (sm *raftConfigSM) snapshot() shard.ClusterConfig {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return cloneShardConfig(sm.cfg)
}

func (sm *raftConfigSM) hasConfig() bool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return sm.has
}

func (sm *raftConfigSM) appliedOK(opID string) bool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return sm.lastOpID == opID && sm.lastOpOK
}

func (sm *raftConfigSM) Apply(_ repl.LogIndex, _ repl.Term, command []byte) error {
	var cmd configApplyCommand
	if err := json.Unmarshal(command, &cmd); err != nil {
		return nil
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if !sm.has || sm.cfg.Version == cmd.ExpectedVersion {
		next := cloneShardConfig(cmd.Next)
		if next.Version <= cmd.ExpectedVersion {
			next.Version = cmd.ExpectedVersion + 1
		}
		if next.Epoch <= sm.cfg.Epoch {
			next.Epoch = sm.cfg.Epoch + 1
		}
		if next.Shards == nil {
			next.Shards = map[core.ShardID]shard.ShardInfo{}
		}
		if next.Collections == nil {
			next.Collections = map[string]shard.CollectionConfig{}
		}
		sm.cfg = next
		sm.has = true
		sm.lastOpID = cmd.OpID
		sm.lastOpOK = true
		sm.lastOpErr = ""
		return nil
	}
	sm.lastOpID = cmd.OpID
	sm.lastOpOK = false
	sm.lastOpErr = "stale_config"
	return nil
}

func (sm *raftConfigSM) Snapshot() ([]byte, error) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return json.Marshal(configSnapshotFile{Has: sm.has, Config: sm.cfg})
}

func (sm *raftConfigSM) RestoreSnapshot(data []byte) error {
	if len(data) == 0 {
		sm.mu.Lock()
		sm.cfg = shard.ClusterConfig{}
		sm.has = false
		sm.mu.Unlock()
		return nil
	}
	var snap configSnapshotFile
	if err := json.Unmarshal(data, &snap); err != nil {
		return core.Wrap(core.KindCorrupt, err, "decode config-group snapshot")
	}
	sm.mu.Lock()
	sm.cfg = snap.Config
	sm.has = snap.Has || snap.Config.Version > 0
	sm.mu.Unlock()
	return nil
}

type shardGroupSM struct{}

func (sm *shardGroupSM) Apply(_ repl.LogIndex, _ repl.Term, _ []byte) error { return nil }
func (sm *shardGroupSM) Snapshot() ([]byte, error)                          { return []byte("{}"), nil }
func (sm *shardGroupSM) RestoreSnapshot(_ []byte) error                     { return nil }

type configApplyResult struct {
	OK        bool
	ErrorCode string
	Message   string
	Config    shard.ClusterConfig
}

func (r configApplyResult) configVersion() uint64 { return r.Config.Version }

// --- shard node wiring ----------------------------------------------------

// ShardNodeWiring is the sharded-cluster runtime for a shard node.
type ShardNodeWiring struct {
	node       *Node
	opts       Options
	nodeID     repl.NodeID
	shardID    core.ShardID
	clusterID  string
	raftAddr   string
	ownWire    string
	peers      map[repl.NodeID]string
	voters     []repl.NodeID
	shardHosts map[core.ShardID]string
	dataDir    string

	transport *repl.TCPTransport
	multi     *repl.MultiRaft
	configSM  *raftConfigSM
	shardSM   *shardGroupSM
	store     *raftConfigStore
	chunks    *shard.ChunkManager
	engine    *shardNodeEngine

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	opSeq atomic.Uint64

	mu        sync.RWMutex
	closed    bool
	closeOnce sync.Once
	closeErr  error
}

type raftConfigStore struct {
	w *ShardNodeWiring
}

func (s *raftConfigStore) Load() (shard.ClusterConfig, error) {
	return s.w.configSnapshot(), nil
}

func (s *raftConfigStore) CompareAndSwap(expectedVersion uint64, next shard.ClusterConfig) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res := s.w.applyConfigCluster(ctx, expectedVersion, next)
	if res.OK {
		return nil
	}
	if res.ErrorCode == "stale_config" {
		return core.Newf(core.KindConflict, "stale config version %d (current %d)", expectedVersion, res.Config.Version).
			WithDetail("reason", "stale_config")
	}
	return core.Newf(core.KindOverloaded, "config update failed: %s (%s)", res.ErrorCode, res.Message)
}

func newShardNodeWiring(n *Node, opts Options) (*ShardNodeWiring, error) {
	clusterID := strings.TrimSpace(opts.ClusterID)
	if clusterID == "" {
		clusterID = DefaultShardedClusterID
	}
	nodeID := repl.NodeID(opts.NodeID)
	if nodeID == 0 {
		nodeID = 1
	}
	shardID := core.ShardID(opts.ShardID)
	if shardID == 0 {
		if opts.NodeID > uint64(^uint32(0)) {
			return nil, core.Newf(core.KindValidation, "shard id is required")
		}
		shardID = core.ShardID(opts.NodeID)
	}
	if shardID == 0 || shardID == ShardConfigGroup {
		return nil, core.Newf(core.KindValidation, "invalid shard id %d", shardID)
	}
	hosts, err := parseShardHostMap(opts.ShardHosts)
	if err != nil {
		return nil, core.Wrap(core.KindValidation, err, "invalid --shard-hosts")
	}
	peers, err := parseReplicaNodeMap(opts.RaftPeers)
	if err != nil {
		return nil, core.Wrap(core.KindValidation, err, "invalid --raft-peers")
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

	ownWire := ""
	if len(n.Config.Listen) > 0 {
		ownWire = strings.TrimSpace(n.Config.Listen[0])
	}
	dataDir := n.Config.DataDir
	w := &ShardNodeWiring{
		node:       n,
		opts:       opts,
		nodeID:     nodeID,
		shardID:    shardID,
		clusterID:  clusterID,
		raftAddr:   raftBind,
		ownWire:    ownWire,
		peers:      make(map[repl.NodeID]string, len(peers)),
		voters:     voters,
		shardHosts: hosts,
		dataDir:    dataDir,
		configSM:   &raftConfigSM{},
		shardSM:    &shardGroupSM{},
	}
	for id, addr := range peers {
		w.peers[repl.NodeID(id)] = addr
	}
	w.store = &raftConfigStore{w: w}

	transportPeers := make(map[repl.NodeID]string, len(w.peers))
	for id, addr := range w.peers {
		transportPeers[id] = addr
	}
	w.transport = repl.NewTCPTransport(repl.TransportConfig{
		ClusterID:  clusterID,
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
				return core.Newf(core.KindOverloaded, "shard node is not ready")
			}
			return m.HandleTransportMessage(from, msgType, payload)
		},
	})

	initialGroups := []repl.GroupRegistration{
		{ShardID: ShardConfigGroup, Voters: voters},
		{ShardID: shardID, Voters: []repl.NodeID{nodeID}},
	}
	multiCfg := repl.MultiRaftConfig{
		NodeID: nodeID,
		Dir:    filepath.Join(dataDir, "shard-raft"),
		StateMachine: func(id core.ShardID) repl.ApplyStateMachine {
			switch id {
			case ShardConfigGroup:
				return w.configSM
			case shardID:
				return w.shardSM
			default:
				return nil
			}
		},
		Seed:               uint64(nodeID),
		ElectionTimeoutMin: 250 * time.Millisecond,
		ElectionTimeoutMax: 500 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		RequestTimeout:     5 * time.Second,
		MetadataMembership: repl.RaftMembership{Voters: voters},
		InitialGroups:      initialGroups,
	}
	m, err := repl.NewMultiRaft(multiCfg)
	if err != nil {
		_ = w.transport.Close()
		return nil, err
	}
	w.multi = m

	if err := w.transport.Start(); err != nil {
		_ = m.Close()
		return nil, err
	}
	data := shard.NewMemoryShardData()
	cm, err := shard.NewChunkManager(w.store, data)
	if err != nil {
		_ = w.transport.Close()
		_ = m.Close()
		return nil, err
	}
	w.chunks = cm
	w.engine = &shardNodeEngine{w: w}

	w.ctx, w.cancel = context.WithCancel(context.Background())
	w.wg.Add(1)
	go w.tickLoop()
	if opts.BootstrapCluster {
		w.wg.Add(1)
		go w.bootstrapLoop()
	}
	return w, nil
}

func (w *ShardNodeWiring) tickLoop() {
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
		sendCtx, cancel := context.WithTimeout(w.ctx, 250*time.Millisecond)
		_ = w.multi.SendPending(sendCtx, w.transport)
		cancel()
	}
}

func (w *ShardNodeWiring) bootstrapLoop() {
	defer w.wg.Done()
	initial := initialClusterConfig(w.shardHosts, w.shardID, w.ownWire)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		if w.configVersion() > 0 {
			return
		}
		ctx, cancel := context.WithTimeout(w.ctx, 2*time.Second)
		res := w.applyConfigCluster(ctx, 0, initial)
		cancel()
		if res.OK {
			return
		}
		if res.ErrorCode == "stale_config" {
			return
		}
		select {
		case <-w.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func initialClusterConfig(hosts map[core.ShardID]string, fallbackShard core.ShardID, fallbackHost string) shard.ClusterConfig {
	cfg := shard.ClusterConfig{
		Version:     1,
		Epoch:       1,
		Shards:      map[core.ShardID]shard.ShardInfo{},
		Collections: map[string]shard.CollectionConfig{},
	}
	for id, host := range hosts {
		if id == 0 || strings.TrimSpace(host) == "" {
			continue
		}
		cfg.Shards[id] = shard.ShardInfo{ID: id, Host: strings.TrimSpace(host)}
	}
	if len(cfg.Shards) == 0 && fallbackShard != 0 && fallbackHost != "" {
		cfg.Shards[fallbackShard] = shard.ShardInfo{ID: fallbackShard, Host: fallbackHost}
	}
	return cfg
}

func (w *ShardNodeWiring) configSnapshot() shard.ClusterConfig {
	return w.configSM.snapshot()
}

func (w *ShardNodeWiring) configVersion() uint64 { return w.configSM.snapshot().Version }

// NodeID returns this shard node's Raft node id.
func (w *ShardNodeWiring) NodeID() repl.NodeID { return w.nodeID }

// ShardID returns the shard id hosted by this node.
func (w *ShardNodeWiring) ShardID() core.ShardID { return w.shardID }

// MultiRaft returns the underlying MultiRaft runtime.
func (w *ShardNodeWiring) MultiRaft() *repl.MultiRaft { return w.multi }

// ChunkManager returns the chunk manager backed by the replicated config store.
func (w *ShardNodeWiring) ChunkManager() *shard.ChunkManager { return w.chunks }

// ConfigSnapshot returns a copy of the replicated cluster metadata.
func (w *ShardNodeWiring) ConfigSnapshot() shard.ClusterConfig { return w.configSnapshot() }

// ConfigVersion returns the applied replicated config version.
func (w *ShardNodeWiring) ConfigVersion() uint64 { return w.configVersion() }

// ConfigLeaderID returns the current config-group Raft leader id (0 if unknown).
func (w *ShardNodeWiring) ConfigLeaderID() repl.NodeID {
	if w == nil || w.multi == nil {
		return 0
	}
	if n, ok := w.multi.Group(ShardConfigGroup); ok {
		return n.Status().Leader
	}
	return 0
}

// Engine returns the shard-node protocol engine.
func (w *ShardNodeWiring) Engine() protocol.Engine { return w.engine }

// WaitConfig blocks until replicated metadata has version > 0 or ctx expires.
func (w *ShardNodeWiring) WaitConfig(ctx context.Context) error {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if w.configVersion() > 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return core.Wrap(core.KindTimeout, ctx.Err(), "wait for shard cluster config")
		case <-ticker.C:
		}
	}
}

func (w *ShardNodeWiring) clusterHostCandidates() []string {
	cfg := w.configSnapshot()
	seen := map[string]bool{}
	var out []string
	add := func(h string) {
		h = strings.TrimSpace(h)
		if h == "" || seen[h] {
			return
		}
		seen[h] = true
		out = append(out, h)
	}
	ids := make([]core.ShardID, 0, len(w.shardHosts))
	for id := range w.shardHosts {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		add(w.shardHosts[id])
	}
	for _, sh := range sortedShardInfos(cfg.Shards) {
		add(sh.Host)
	}
	return out
}

func sortedShardInfos(m map[core.ShardID]shard.ShardInfo) []shard.ShardInfo {
	out := make([]shard.ShardInfo, 0, len(m))
	for _, sh := range m {
		out = append(out, sh)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func sortedShardIDs(m map[core.ShardID]shard.ShardInfo) []core.ShardID {
	ids := make([]core.ShardID, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func (w *ShardNodeWiring) applyConfigCluster(ctx context.Context, expected uint64, next shard.ClusterConfig) configApplyResult {
	if w == nil || w.multi == nil {
		return configApplyResult{ErrorCode: "error", Message: "shard node is not running"}
	}
	if node, ok := w.multi.Group(ShardConfigGroup); ok && node.Status().Role == repl.RoleLeader {
		res := w.applyConfigLocal(ctx, expected, next)
		if res.OK || res.ErrorCode == "stale_config" || res.ErrorCode == "timeout" {
			return res
		}
		if res.ErrorCode != "not_leader" {
			return res
		}
	}
	last := configApplyResult{ErrorCode: "not_leader", Message: "no reachable config-group leader"}
	for _, host := range w.clusterHostCandidates() {
		if sameWireHost(host, w.ownWire) {
			continue
		}
		reply, err := wireCommandCall(ctx, host, buildClusterApplyConfigDoc(expected, next, true))
		if err != nil {
			continue
		}
		res := parseConfigApplyReply(reply)
		if res.OK || res.ErrorCode == "stale_config" {
			return res
		}
		if res.ErrorCode == "not_leader" {
			last = res
			continue
		}
		return res
	}
	return last
}

func (w *ShardNodeWiring) applyConfigLocal(ctx context.Context, expected uint64, next shard.ClusterConfig) configApplyResult {
	cur := w.configSnapshot()
	if cur.Version != expected {
		return configApplyResult{ErrorCode: "stale_config", Config: cur, Message: "stale configuration version"}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}
	node, ok := w.multi.Group(ShardConfigGroup)
	if !ok || node.Status().Role != repl.RoleLeader {
		return configApplyResult{ErrorCode: "not_leader", Config: cur, Message: "not config-group leader"}
	}
	nextCopy := cloneShardConfig(next)
	nextCopy.Version = expected + 1
	if nextCopy.Version <= expected {
		nextCopy.Version = expected + 1
	}
	if nextCopy.Epoch <= cur.Epoch {
		nextCopy.Epoch = cur.Epoch + 1
	}
	opID := fmt.Sprintf("%d-%d", uint64(w.nodeID), w.opSeq.Add(1))
	cmd := configApplyCommand{ExpectedVersion: expected, OpID: opID, Next: nextCopy}
	raw, err := json.Marshal(cmd)
	if err != nil {
		return configApplyResult{ErrorCode: "error", Message: err.Error(), Config: cur}
	}
	if _, err := w.multi.Propose(ctx, ShardConfigGroup, raw); err != nil {
		code := "error"
		msg := err.Error()
		if core.IsKind(err, core.KindTimeout) || errors.Is(err, context.DeadlineExceeded) {
			code = "timeout"
		} else if core.IsKind(err, core.KindConflict) || strings.Contains(strings.ToLower(msg), "leader") {
			code = "not_leader"
		}
		return configApplyResult{ErrorCode: code, Message: msg, Config: w.configSnapshot()}
	}
	if !w.configSM.appliedOK(opID) {
		return configApplyResult{ErrorCode: "stale_config", Config: w.configSnapshot(), Message: "configuration changed concurrently"}
	}
	applied := w.configSnapshot()
	return configApplyResult{OK: true, Config: applied, Message: "ok"}
}

func sameWireHost(a, b string) bool {
	a, b = strings.TrimSpace(a), strings.TrimSpace(b)
	if a == "" || b == "" {
		return false
	}
	if a == b {
		return true
	}
	// Treat localhost/127.0.0.1 with the same port as the same host.
	ha, pa, ea := net.SplitHostPort(a)
	hb, pb, eb := net.SplitHostPort(b)
	if ea != nil || eb != nil || pa != pb {
		return false
	}
	if isLoopbackHost(ha) && isLoopbackHost(hb) {
		return true
	}
	return false
}

func isLoopbackHost(h string) bool {
	h = strings.Trim(h, "[]")
	if strings.EqualFold(h, "localhost") {
		return true
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

func buildClusterApplyConfigDoc(expected uint64, next shard.ClusterConfig, noForward bool) core.Document {
	cfgRaw, _ := json.Marshal(next)
	return core.Document{
		{Key: "clusterApplyConfig", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "expectedVersion", Value: core.Value{Kind: core.KindInt64, Int64: int64(expected)}},
		{Key: "configJSON", Value: core.Value{Kind: core.KindString, Str: string(cfgRaw)}},
		{Key: "noForward", Value: core.Value{Kind: core.KindBool, Bool: noForward}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}
}

func parseConfigApplyReply(reply core.Document) configApplyResult {
	res := configApplyResult{OK: wireReplyOK(reply)}
	if v, ok := docFieldCI(reply, "errorCode"); ok && v.Kind == core.KindString {
		res.ErrorCode = v.Str
	}
	if v, ok := docFieldCI(reply, "errmsg"); ok && v.Kind == core.KindString {
		res.Message = v.Str
	}
	if v, ok := docFieldCI(reply, "configJSON"); ok && v.Kind == core.KindString && strings.TrimSpace(v.Str) != "" {
		var cfg shard.ClusterConfig
		if err := json.Unmarshal([]byte(v.Str), &cfg); err == nil {
			res.Config = cfg
		}
	}
	return res
}

// Close stops the shard-node runtime, stepping down config-group leadership
// before closing the transport and MultiRaft stores.
func (w *ShardNodeWiring) Close(ctx context.Context) error {
	if w == nil {
		return nil
	}
	w.closeOnce.Do(func() {
		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			return
		}
		w.closed = true
		m := w.multi
		w.mu.Unlock()
		if m != nil {
			if n, ok := m.Group(ShardConfigGroup); ok && n.Status().Role == repl.RoleLeader {
				_ = n.StepDown()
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
		w.closeErr = errors.Join(errs...)
	})
	return w.closeErr
}

// --- wire client ----------------------------------------------------------

func wireCommandCall(ctx context.Context, host string, doc core.Document) (core.Document, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	host = strings.TrimSpace(host)
	if host == "" {
		return nil, core.Newf(core.KindValidation, "empty host")
	}
	dialer := net.Dialer{Timeout: 3 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", host)
	if err != nil {
		return nil, core.Wrap(core.KindOverloaded, err, "dial shard host %s", host)
	}
	defer conn.Close()
	deadline := time.Now().Add(5 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = conn.SetDeadline(deadline)
	rawDoc, err := codec.EncodeBSON(doc)
	if err != nil {
		return nil, core.Wrap(core.KindValidation, err, "encode wire command")
	}
	msg := protocol.WireMessage{
		Header: protocol.WireHeader{RequestID: 1, OpCode: protocol.OpMsg},
		Msg:    &protocol.WireMsg{Body: protocol.WireDoc(rawDoc)},
	}
	raw, err := protocol.EncodeWire(msg)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "encode wire message")
	}
	if _, err := conn.Write(raw); err != nil {
		return nil, core.Wrap(core.KindOverloaded, err, "write wire command to %s", host)
	}
	reply, err := protocol.ReadWire(conn)
	if err != nil {
		return nil, core.Wrap(core.KindOverloaded, err, "read wire reply from %s", host)
	}
	var body []byte
	switch reply.Header.OpCode {
	case protocol.OpMsg:
		if reply.Msg != nil {
			body = reply.Msg.Body
		}
	case protocol.OpReply:
		if reply.Reply != nil && len(reply.Reply.Documents) > 0 {
			body = reply.Reply.Documents[0]
		}
	}
	if len(body) == 0 {
		return nil, core.Newf(core.KindCorrupt, "empty wire reply from %s", host)
	}
	out, err := codec.DecodeBSON(body)
	if err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "decode wire reply from %s", host)
	}
	return out, nil
}

func wireReplyOK(reply core.Document) bool {
	v, ok := docFieldCI(reply, "ok")
	if !ok {
		return false
	}
	switch v.Kind {
	case core.KindDouble:
		return v.Double != 0
	case core.KindInt32:
		return v.Int32 != 0
	case core.KindInt64:
		return v.Int64 != 0
	case core.KindBool:
		return v.Bool
	}
	return false
}

func wireReplyError(reply core.Document) error {
	code := 0
	if v, ok := docFieldCI(reply, "code"); ok {
		switch v.Kind {
		case core.KindInt32:
			code = int(v.Int32)
		case core.KindInt64:
			code = int(v.Int64)
		case core.KindDouble:
			code = int(v.Double)
		}
	}
	msg := "shard command failed"
	if v, ok := docFieldCI(reply, "errmsg"); ok && v.Kind == core.KindString && v.Str != "" {
		msg = v.Str
	}
	if code != 0 {
		return protocol.NewCodeError(code, msg)
	}
	return core.Newf(core.KindInternal, "%s", msg)
}

func withWireDB(doc core.Document, db string) core.Document {
	if db == "" {
		db = "admin"
	}
	out := make(core.Document, 0, len(doc)+1)
	var found bool
	for _, f := range doc {
		if f.Key == "$db" {
			f.Value = core.Value{Kind: core.KindString, Str: db}
			found = true
		}
		out = append(out, f)
	}
	if !found {
		out = append(out, core.Field{Key: "$db", Value: core.Value{Kind: core.KindString, Str: db}})
	}
	return out
}

// --- document field helpers ----------------------------------------------

func docFieldCI(doc core.Document, key string) (core.Value, bool) {
	for _, f := range doc {
		if f.Key == key {
			return f.Value, true
		}
	}
	for _, f := range doc {
		if strings.EqualFold(f.Key, key) {
			return f.Value, true
		}
	}
	return core.Value{}, false
}

func docFirstFieldString(doc core.Document) (string, bool) {
	if len(doc) == 0 {
		return "", false
	}
	if doc[0].Value.Kind == core.KindString {
		return doc[0].Value.Str, true
	}
	return "", false
}

func docInt64CI(doc core.Document, key string) (int64, bool) {
	v, ok := docFieldCI(doc, key)
	if !ok {
		return 0, false
	}
	switch v.Kind {
	case core.KindInt32:
		return int64(v.Int32), true
	case core.KindInt64:
		return v.Int64, true
	case core.KindDouble:
		return int64(v.Double), true
	}
	return 0, false
}

func docBoolCI(doc core.Document, key string) (bool, bool) {
	v, ok := docFieldCI(doc, key)
	if !ok || v.Kind != core.KindBool {
		return false, false
	}
	return v.Bool, true
}

func replaceDocField(doc core.Document, key string, val core.Value) core.Document {
	out := make(core.Document, len(doc))
	copy(out, doc)
	for i := range out {
		if strings.EqualFold(out[i].Key, key) {
			out[i].Value = val
			return out
		}
	}
	return append(out, core.Field{Key: key, Value: val})
}

func removeDocFields(doc core.Document, keys ...string) core.Document {
	drop := make(map[string]bool, len(keys))
	for _, k := range keys {
		drop[strings.ToLower(k)] = true
	}
	out := make(core.Document, 0, len(doc))
	for _, f := range doc {
		if drop[strings.ToLower(f.Key)] {
			continue
		}
		out = append(out, f)
	}
	return out
}

func encodeDocReply(reply core.Document) (protocol.WireDoc, error) {
	raw, err := codec.EncodeBSON(reply)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "encode command reply")
	}
	return protocol.WireDoc(raw), nil
}

// --- shard node engine ----------------------------------------------------

type shardNodeEngine struct {
	w *ShardNodeWiring
}

func (e *shardNodeEngine) RunCommand(ctx context.Context, sess *protocol.Session, db, cmd string, args protocol.WireDoc) (protocol.WireDoc, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	docArgs, err := codec.DecodeBSON(args)
	if err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "decode command arguments")
	}
	switch strings.ToLower(cmd) {
	case "clustergetconfig":
		cfg := e.w.configSnapshot()
		raw, _ := json.Marshal(cfg)
		reply := okReply(
			core.Field{Key: "version", Value: core.Value{Kind: core.KindInt64, Int64: int64(cfg.Version)}},
			core.Field{Key: "epoch", Value: core.Value{Kind: core.KindInt64, Int64: int64(cfg.Epoch)}},
			core.Field{Key: "configJSON", Value: core.Value{Kind: core.KindString, Str: string(raw)}},
			core.Field{Key: "shardId", Value: core.Value{Kind: core.KindInt32, Int32: int32(e.w.shardID)}},
			core.Field{Key: "leader", Value: core.Value{Kind: core.KindInt64, Int64: int64(e.w.ConfigLeaderID())}},
		)
		return encodeDocReply(reply)
	case "clusterapplyconfig":
		return e.handleClusterApplyConfig(ctx, docArgs)
	case "shardcollection":
		return e.handleShardCollection(ctx, docArgs)
	case "addshard":
		return e.handleAddShard(ctx, docArgs)
	case "listshards":
		cfg := e.w.configSnapshot()
		return encodeDocReply(listShardsReply(cfg))
	default:
		return e.w.node.service.RunCommand(ctx, sess, db, cmd, args)
	}
}

func configApplyReplyDoc(res configApplyResult, extra ...core.Field) core.Document {
	if res.OK {
		raw, _ := json.Marshal(res.Config)
		fields := []core.Field{
			{Key: "version", Value: core.Value{Kind: core.KindInt64, Int64: int64(res.Config.Version)}},
			{Key: "epoch", Value: core.Value{Kind: core.KindInt64, Int64: int64(res.Config.Epoch)}},
			{Key: "configJSON", Value: core.Value{Kind: core.KindString, Str: string(raw)}},
		}
		fields = append(fields, extra...)
		return okReply(fields...)
	}
	code := res.ErrorCode
	if code == "" {
		code = "error"
	}
	fields := []core.Field{
		{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 0}},
		{Key: "errorCode", Value: core.Value{Kind: core.KindString, Str: code}},
		{Key: "errmsg", Value: core.Value{Kind: core.KindString, Str: res.Message}},
	}
	if len(res.Config.Shards) > 0 || res.Config.Version > 0 {
		raw, _ := json.Marshal(res.Config)
		fields = append(fields,
			core.Field{Key: "version", Value: core.Value{Kind: core.KindInt64, Int64: int64(res.Config.Version)}},
			core.Field{Key: "epoch", Value: core.Value{Kind: core.KindInt64, Int64: int64(res.Config.Epoch)}},
			core.Field{Key: "configJSON", Value: core.Value{Kind: core.KindString, Str: string(raw)}},
		)
	}
	return core.Document(fields)
}

func (e *shardNodeEngine) handleClusterApplyConfig(ctx context.Context, docArgs core.Document) (protocol.WireDoc, error) {
	expected, _ := docInt64CI(docArgs, "expectedVersion")
	if expected < 0 {
		return nil, core.Newf(core.KindValidation, "expectedVersion must be non-negative")
	}
	cfgVal, ok := docFieldCI(docArgs, "configJSON")
	if !ok || cfgVal.Kind != core.KindString {
		return nil, core.Newf(core.KindValidation, "configJSON is required")
	}
	var next shard.ClusterConfig
	if err := json.Unmarshal([]byte(cfgVal.Str), &next); err != nil {
		return nil, core.Wrap(core.KindValidation, err, "decode cluster config")
	}
	noForward, _ := docBoolCI(docArgs, "noForward")
	var res configApplyResult
	if noForward {
		res = e.w.applyConfigLocal(ctx, uint64(expected), next)
	} else {
		res = e.w.applyConfigCluster(ctx, uint64(expected), next)
	}
	return encodeDocReply(configApplyReplyDoc(res))
}

func (e *shardNodeEngine) handleShardCollection(ctx context.Context, docArgs core.Document) (protocol.WireDoc, error) {
	ns, ok := docFirstFieldString(docArgs)
	if !ok || !strings.Contains(ns, ".") {
		return nil, core.Newf(core.KindValidation, "shardCollection requires a db.collection namespace")
	}
	spec, err := parseShardKeyFromCommand(docArgs)
	if err != nil {
		return nil, err
	}
	cur := e.w.configSnapshot()
	next, err := buildShardedCollectionConfig(cur, ns, spec)
	if err != nil {
		return nil, err
	}
	res := e.w.applyConfigCluster(ctx, cur.Version, next)
	extra := []core.Field{{Key: "namespace", Value: core.Value{Kind: core.KindString, Str: ns}}}
	return encodeDocReply(configApplyReplyDoc(res, extra...))
}

func (e *shardNodeEngine) handleAddShard(ctx context.Context, docArgs core.Document) (protocol.WireDoc, error) {
	host, ok := docFirstFieldString(docArgs)
	if !ok || strings.TrimSpace(host) == "" {
		return nil, core.Newf(core.KindValidation, "addShard requires a shard host")
	}
	var requested *core.ShardID
	if id, ok := docInt64CI(docArgs, "shardId"); ok && id > 0 {
		if id > int64(^uint32(0)) {
			return nil, core.Newf(core.KindValidation, "invalid shardId %d", id)
		}
		sid := core.ShardID(id)
		requested = &sid
	}
	cur := e.w.configSnapshot()
	next, err := buildAddedShardConfig(cur, strings.TrimSpace(host), requested)
	if err != nil {
		return nil, err
	}
	res := e.w.applyConfigCluster(ctx, cur.Version, next)
	var extra []core.Field
	if res.OK {
		for _, sh := range res.Config.Shards {
			if sh.Host == strings.TrimSpace(host) {
				extra = append(extra,
					core.Field{Key: "shardId", Value: core.Value{Kind: core.KindInt32, Int32: int32(sh.ID)}},
					core.Field{Key: "host", Value: core.Value{Kind: core.KindString, Str: sh.Host}},
				)
				break
			}
		}
	}
	return encodeDocReply(configApplyReplyDoc(res, extra...))
}

func listShardsReply(cfg shard.ClusterConfig) core.Document {
	shards := sortedShardInfos(cfg.Shards)
	docs := make([]core.Document, 0, len(shards))
	for _, sh := range shards {
		state := "online"
		if sh.Draining {
			state = "draining"
		}
		docs = append(docs, core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: int32(sh.ID)}},
			{Key: "host", Value: core.Value{Kind: core.KindString, Str: sh.Host}},
			{Key: "state", Value: core.Value{Kind: core.KindString, Str: state}},
		})
	}
	return okReply(core.Field{Key: "shards", Value: toDocArray(docs)})
}

// --- sharded collection / shard config helpers ----------------------------

func parseShardKeyFromCommand(docArgs core.Document) (shard.ShardKeySpec, error) {
	keyVal, ok := docFieldCI(docArgs, "key")
	if !ok || keyVal.Kind != core.KindDocument || len(keyVal.Doc) == 0 {
		return shard.ShardKeySpec{}, core.Newf(core.KindValidation, "shardCollection requires a key document")
	}
	spec := shard.ShardKeySpec{Strategy: shard.ShardHashed}
	for _, f := range keyVal.Doc {
		if strings.HasPrefix(f.Key, "$") {
			continue
		}
		spec.Fields = append(spec.Fields, f.Key)
		switch f.Value.Kind {
		case core.KindString:
			if !strings.EqualFold(f.Value.Str, "hashed") {
				return shard.ShardKeySpec{}, core.Newf(core.KindValidation, "invalid shard key direction %q", f.Value.Str)
			}
			spec.Strategy = shard.ShardHashed
		case core.KindInt32, core.KindInt64, core.KindDouble:
			if !isRangeKeyDirection(f.Value) {
				return shard.ShardKeySpec{}, core.Newf(core.KindValidation, "shard key direction must be 1 or -1")
			}
			spec.Strategy = shard.ShardRange
		default:
			return shard.ShardKeySpec{}, core.Newf(core.KindValidation, "invalid shard key value for %q", f.Key)
		}
	}
	if len(spec.Fields) == 0 {
		return shard.ShardKeySpec{}, core.Newf(core.KindValidation, "shard key must not be empty")
	}
	if err := spec.Validate(); err != nil {
		return shard.ShardKeySpec{}, err
	}
	return spec, nil
}

func isRangeKeyDirection(v core.Value) bool {
	var d float64
	switch v.Kind {
	case core.KindInt32:
		d = float64(v.Int32)
	case core.KindInt64:
		d = float64(v.Int64)
	case core.KindDouble:
		d = v.Double
	default:
		return false
	}
	return d == 1 || d == -1
}

func uint64HashBytes(h uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, h)
	return b
}

func shardRouteKey(spec shard.ShardKeySpec, encoded []byte) []byte {
	if spec.Strategy == shard.ShardHashed {
		return uint64HashBytes(spec.HashKey(encoded))
	}
	out := make([]byte, len(encoded))
	copy(out, encoded)
	return out
}

func initialChunksForShards(shards []core.ShardID, spec shard.ShardKeySpec) ([]shard.Chunk, error) {
	if len(shards) == 0 {
		return nil, core.Newf(core.KindOverloaded, "no shards registered in cluster config")
	}
	if spec.Strategy != shard.ShardHashed || len(shards) == 1 {
		return []shard.Chunk{{Shard: shards[0], Epoch: 1}}, nil
	}
	total := new(big.Int).Lsh(big.NewInt(1), 64)
	count := big.NewInt(int64(len(shards)))
	step := new(big.Int).Div(total, count)
	chunks := make([]shard.Chunk, 0, len(shards))
	var prev []byte
	for i, sid := range shards {
		var max []byte
		if i < len(shards)-1 {
			boundary := new(big.Int).Mul(step, big.NewInt(int64(i+1)))
			max = uint64HashBytes(boundary.Uint64())
		}
		chunks = append(chunks, shard.Chunk{Min: prev, Max: max, Shard: sid, Epoch: 1})
		prev = max
	}
	return chunks, nil
}

// buildShardedCollectionConfig returns the next cluster config that registers
// a sharded collection with chunks distributed over all registered shards.
func buildShardedCollectionConfig(cur shard.ClusterConfig, ns string, spec shard.ShardKeySpec) (shard.ClusterConfig, error) {
	if err := spec.Validate(); err != nil {
		return shard.ClusterConfig{}, err
	}
	next := cloneShardConfig(cur)
	if next.Shards == nil {
		next.Shards = map[core.ShardID]shard.ShardInfo{}
	}
	if next.Collections == nil {
		next.Collections = map[string]shard.CollectionConfig{}
	}
	if _, exists := next.Collections[ns]; exists {
		return shard.ClusterConfig{}, protocol.NewCodeError(protocol.CodeNamespaceExists, "collection already sharded: "+ns)
	}
	shards := sortedShardIDs(next.Shards)
	chunks, err := initialChunksForShards(shards, spec)
	if err != nil {
		return shard.ClusterConfig{}, err
	}
	next.Collections[ns] = shard.CollectionConfig{
		Namespace: ns,
		Epoch:     1,
		ShardKey:  spec,
		Chunks:    chunks,
	}
	next.Version = cur.Version + 1
	next.Epoch = cur.Epoch + 1
	return next, nil
}

func buildAddedShardConfig(cur shard.ClusterConfig, host string, requested *core.ShardID) (shard.ClusterConfig, error) {
	host = strings.TrimSpace(host)
	if host == "" {
		return shard.ClusterConfig{}, core.Newf(core.KindValidation, "shard host is required")
	}
	next := cloneShardConfig(cur)
	if next.Shards == nil {
		next.Shards = map[core.ShardID]shard.ShardInfo{}
	}
	if next.Collections == nil {
		next.Collections = map[string]shard.CollectionConfig{}
	}
	if requested != nil {
		if *requested == 0 || *requested == ShardConfigGroup {
			return shard.ClusterConfig{}, core.Newf(core.KindValidation, "invalid shard id %d", *requested)
		}
		if existing, ok := next.Shards[*requested]; ok {
			if existing.Host == host {
				return next, nil
			}
			return shard.ClusterConfig{}, protocol.NewCodeError(protocol.CodeConflictingOperation, "shard id already registered")
		}
		next.Shards[*requested] = shard.ShardInfo{ID: *requested, Host: host}
		next.Version = cur.Version + 1
		next.Epoch = cur.Epoch + 1
		return next, nil
	}
	for _, sh := range next.Shards {
		if sh.Host == host {
			return next, nil
		}
	}
	maxID := core.ShardID(0)
	for id := range next.Shards {
		if id > maxID {
			maxID = id
		}
	}
	id := maxID + 1
	if id == ShardConfigGroup {
		id++
	}
	next.Shards[id] = shard.ShardInfo{ID: id, Host: host}
	next.Version = cur.Version + 1
	next.Epoch = cur.Epoch + 1
	return next, nil
}

// --- router wiring --------------------------------------------------------

// RouterWiring is the mongos-like runtime for a router node.
type RouterWiring struct {
	node         *Node
	opts         Options
	clusterID    string
	metadataPath string
	knownAddrs   []string
	engine       *routerEngine

	mu         sync.RWMutex
	cfg        shard.ClusterConfig
	has        bool
	lastConfig string
	lastErr    error

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	closeOnce sync.Once
	closed    bool
}

func newRouterWiring(n *Node, opts Options) (*RouterWiring, error) {
	clusterID := strings.TrimSpace(opts.ClusterID)
	if clusterID == "" {
		clusterID = DefaultShardedClusterID
	}
	hosts, err := parseShardHostMap(opts.ShardHosts)
	if err != nil {
		return nil, core.Wrap(core.KindValidation, err, "invalid --shard-hosts")
	}
	seeds, err := parseJoinAddrs(opts.JoinAddr)
	if err != nil {
		return nil, core.Wrap(core.KindValidation, err, "invalid --join")
	}
	seen := map[string]bool{}
	var known []string
	add := func(h string) {
		h = strings.TrimSpace(h)
		if h == "" || seen[h] {
			return
		}
		seen[h] = true
		known = append(known, h)
	}
	ids := make([]core.ShardID, 0, len(hosts))
	for id := range hosts {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		add(hosts[id])
	}
	for _, s := range seeds {
		add(s)
	}
	if len(known) == 0 {
		return nil, core.Newf(core.KindValidation, "router requires --shard-hosts or --join")
	}
	w := &RouterWiring{
		node:         n,
		opts:         opts,
		clusterID:    clusterID,
		metadataPath: filepath.Join(n.Config.DataDir, "router-metadata.json"),
		knownAddrs:   known,
	}
	w.engine = &routerEngine{w: w}
	if err := w.loadCachedMetadata(); err != nil {
		return nil, err
	}
	w.ctx, w.cancel = context.WithCancel(context.Background())
	w.wg.Add(1)
	go w.watchLoop()
	return w, nil
}

func (w *RouterWiring) loadCachedMetadata() error {
	raw, err := os.ReadFile(w.metadataPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return core.Wrap(core.KindIO, err, "read router metadata cache")
	}
	var file struct {
		Config shard.ClusterConfig `json:"config"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		return nil
	}
	if file.Config.Version > 0 {
		cfgJSON, _ := json.Marshal(file.Config)
		w.mu.Lock()
		w.cfg = file.Config
		w.has = true
		w.lastConfig = string(cfgJSON)
		w.mu.Unlock()
		w.addKnownHosts(file.Config)
	}
	return nil
}

func (w *RouterWiring) addKnownHosts(cfg shard.ClusterConfig) {
	w.mu.Lock()
	defer w.mu.Unlock()
	seen := map[string]bool{}
	for _, a := range w.knownAddrs {
		seen[a] = true
	}
	for _, sh := range sortedShardInfos(cfg.Shards) {
		host := strings.TrimSpace(sh.Host)
		if host == "" || seen[host] {
			continue
		}
		seen[host] = true
		w.knownAddrs = append(w.knownAddrs, host)
	}
}

func (w *RouterWiring) candidateAddrs() []string {
	w.mu.RLock()
	defer w.mu.RUnlock()
	out := make([]string, len(w.knownAddrs))
	copy(out, w.knownAddrs)
	return out
}

func (w *RouterWiring) watchLoop() {
	defer w.wg.Done()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-ticker.C:
		}
		ctx, cancel := context.WithTimeout(w.ctx, 2*time.Second)
		_ = w.refreshMetadata(ctx)
		cancel()
	}
}

// RefreshMetadata polls shard hosts for the current config group metadata and
// updates the cached/persisted metadata when the version or epoch advances.
func (w *RouterWiring) RefreshMetadata(ctx context.Context) error {
	return w.refreshMetadata(ctx)
}

func (w *RouterWiring) refreshMetadata(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var lastErr error
	for _, addr := range w.candidateAddrs() {
		reply, err := wireCommandCall(ctx, addr, core.Document{
			{Key: "clusterGetConfig", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
			{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
		})
		if err != nil {
			lastErr = err
			continue
		}
		if !wireReplyOK(reply) {
			lastErr = wireReplyError(reply)
			continue
		}
		cfgVal, ok := docFieldCI(reply, "configJSON")
		if !ok || cfgVal.Kind != core.KindString {
			lastErr = core.Newf(core.KindCorrupt, "clusterGetConfig reply missing configJSON")
			continue
		}
		var cfg shard.ClusterConfig
		if err := json.Unmarshal([]byte(cfgVal.Str), &cfg); err != nil {
			lastErr = core.Wrap(core.KindCorrupt, err, "decode cluster config")
			continue
		}
		if cfg.Version == 0 {
			lastErr = core.Newf(core.KindNotFound, "cluster metadata is not bootstrapped yet")
			continue
		}
		w.setMetadata(cfg)
		return nil
	}
	w.mu.Lock()
	w.lastErr = lastErr
	w.mu.Unlock()
	if lastErr != nil {
		return lastErr
	}
	return core.Newf(core.KindOverloaded, "no shard host reachable")
}

func (w *RouterWiring) setMetadata(cfg shard.ClusterConfig) {
	raw, _ := json.Marshal(cfg)
	rawStr := string(raw)
	w.mu.Lock()
	changed := !w.has || w.cfg.Version != cfg.Version || w.cfg.Epoch != cfg.Epoch || w.lastConfig != rawStr
	w.cfg = cfg
	w.has = true
	w.lastConfig = rawStr
	w.lastErr = nil
	w.mu.Unlock()
	if changed {
		w.addKnownHosts(cfg)
		_ = persistRouterMetadata(w.metadataPath, cfg)
	}
}

func persistRouterMetadata(path string, cfg shard.ClusterConfig) error {
	if path == "" {
		return nil
	}
	raw, err := json.Marshal(struct {
		Config shard.ClusterConfig `json:"config"`
	}{Config: cfg})
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func (w *RouterWiring) metadataSnapshot() (shard.ClusterConfig, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return cloneShardConfig(w.cfg), w.has && w.cfg.Version > 0
}

func (w *RouterWiring) metadata(ctx context.Context) (shard.ClusterConfig, error) {
	if cfg, ok := w.metadataSnapshot(); ok {
		return cfg, nil
	}
	if err := w.refreshMetadata(ctx); err != nil {
		return shard.ClusterConfig{}, core.Wrap(core.KindOverloaded, err, "cluster metadata unavailable")
	}
	cfg, ok := w.metadataSnapshot()
	if !ok {
		return shard.ClusterConfig{}, core.Newf(core.KindOverloaded, "cluster metadata unavailable")
	}
	return cfg, nil
}

// ConfigSnapshot returns a copy of the router's cached metadata.
func (w *RouterWiring) ConfigSnapshot() shard.ClusterConfig {
	cfg, _ := w.metadataSnapshot()
	return cfg
}

// ConfigVersion returns the cached metadata version.
func (w *RouterWiring) ConfigVersion() uint64 {
	cfg, _ := w.metadataSnapshot()
	return cfg.Version
}

// MetadataPath returns the metadata cache path.
func (w *RouterWiring) MetadataPath() string { return w.metadataPath }

// Engine returns the router protocol engine.
func (w *RouterWiring) Engine() protocol.Engine { return w.engine }

// WaitMetadata blocks until cached metadata version > 0 or ctx expires.
func (w *RouterWiring) WaitMetadata(ctx context.Context) error {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if cfg, ok := w.metadataSnapshot(); ok && cfg.Version > 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return core.Wrap(core.KindTimeout, ctx.Err(), "wait for router metadata")
		case <-ticker.C:
		}
	}
}

// Close stops the router metadata watcher.
func (w *RouterWiring) Close() error {
	if w == nil {
		return nil
	}
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closed = true
		w.mu.Unlock()
		if w.cancel != nil {
			w.cancel()
		}
		w.wg.Wait()
	})
	return nil
}

func (w *RouterWiring) applyConfigUpdate(ctx context.Context, mutate func(cur *shard.ClusterConfig) error) (shard.ClusterConfig, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		cur, err := w.metadata(ctx)
		if err != nil {
			return shard.ClusterConfig{}, err
		}
		next := cloneShardConfig(cur)
		if err := mutate(&next); err != nil {
			return shard.ClusterConfig{}, err
		}
		if next.Version <= cur.Version {
			next.Version = cur.Version + 1
		}
		if next.Epoch <= cur.Epoch {
			next.Epoch = cur.Epoch + 1
		}
		if next.Shards == nil {
			next.Shards = map[core.ShardID]shard.ShardInfo{}
		}
		if next.Collections == nil {
			next.Collections = map[string]shard.CollectionConfig{}
		}
		nextJSON, _ := json.Marshal(next)
		addrs := w.hostTargets(cur)
		var stale bool
		for _, addr := range addrs {
			reply, cerr := wireCommandCall(ctx, addr, core.Document{
				{Key: "clusterApplyConfig", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
				{Key: "expectedVersion", Value: core.Value{Kind: core.KindInt64, Int64: int64(cur.Version)}},
				{Key: "configJSON", Value: core.Value{Kind: core.KindString, Str: string(nextJSON)}},
				{Key: "noForward", Value: core.Value{Kind: core.KindBool, Bool: false}},
				{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
			})
			if cerr != nil {
				lastErr = cerr
				continue
			}
			res := parseConfigApplyReply(reply)
			if res.OK {
				if res.Config.Version >= next.Version {
					next = res.Config
				}
				w.setMetadata(next)
				return next, nil
			}
			if res.ErrorCode == "stale_config" {
				lastErr = core.Newf(core.KindConflict, "metadata changed concurrently")
				stale = true
				break
			}
			if res.ErrorCode == "not_leader" {
				lastErr = core.Newf(core.KindOverloaded, "redirection to config leader failed")
				continue
			}
			if res.ErrorCode == "timeout" {
				lastErr = core.Newf(core.KindTimeout, "config update timed out")
				continue
			}
			return shard.ClusterConfig{}, core.Newf(core.KindInternal, "config update failed: %s", res.Message)
		}
		if stale {
			_ = w.refreshMetadata(ctx)
			continue
		}
	}
	if lastErr == nil {
		lastErr = core.Newf(core.KindOverloaded, "failed to update cluster metadata")
	}
	return shard.ClusterConfig{}, lastErr
}

func (w *RouterWiring) hostTargets(cfg shard.ClusterConfig) []string {
	seen := map[string]bool{}
	var out []string
	add := func(h string) {
		h = strings.TrimSpace(h)
		if h == "" || seen[h] {
			return
		}
		seen[h] = true
		out = append(out, h)
	}
	for _, sh := range sortedShardInfos(cfg.Shards) {
		add(sh.Host)
	}
	for _, a := range w.candidateAddrs() {
		add(a)
	}
	return out
}

// --- router engine --------------------------------------------------------

type routerEngine struct {
	w *RouterWiring
}

func (e *routerEngine) RunCommand(ctx context.Context, sess *protocol.Session, db, cmd string, args protocol.WireDoc) (protocol.WireDoc, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	docArgs, err := codec.DecodeBSON(args)
	if err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "decode command arguments")
	}
	switch strings.ToLower(cmd) {
	case "shardcollection":
		return e.handleShardCollection(ctx, docArgs)
	case "addshard":
		return e.handleAddShard(ctx, docArgs)
	case "listshards":
		return e.handleListShards(ctx)
	case "clustergetconfig":
		cfg, err := e.w.metadata(ctx)
		if err != nil {
			return nil, err
		}
		raw, _ := json.Marshal(cfg)
		return encodeDocReply(okReply(
			core.Field{Key: "version", Value: core.Value{Kind: core.KindInt64, Int64: int64(cfg.Version)}},
			core.Field{Key: "epoch", Value: core.Value{Kind: core.KindInt64, Int64: int64(cfg.Epoch)}},
			core.Field{Key: "configJSON", Value: core.Value{Kind: core.KindString, Str: string(raw)}},
		))
	case "insert":
		return e.handleInsert(ctx, db, cmd, docArgs)
	case "find":
		return e.handleFind(ctx, db, cmd, docArgs)
	case "count":
		return e.handleCount(ctx, db, cmd, docArgs)
	case "update":
		return e.handleUpdate(ctx, db, cmd, docArgs)
	case "delete":
		return e.handleDelete(ctx, db, cmd, docArgs)
	case "aggregate":
		return e.handleAggregate(ctx, db, cmd, docArgs)
	case "createindexes", "dropindexes":
		return e.handleIndexCommand(ctx, db, cmd, docArgs)
	case "listindexes":
		return e.handleListIndexes(ctx, db, cmd, docArgs)
	case "create":
		return e.handleCreate(ctx, db, cmd, docArgs)
	case "drop":
		return e.handleDrop(ctx, db, cmd, docArgs)
	case "listcollections":
		return e.handleListCollections(ctx, db)
	case "listdatabases":
		return e.handleListDatabases(ctx)
	default:
		return nil, core.Newf(core.KindUnsupported, "command %q is not supported by the router", cmd)
	}
}

func (e *routerEngine) handleShardCollection(ctx context.Context, docArgs core.Document) (protocol.WireDoc, error) {
	ns, ok := docFirstFieldString(docArgs)
	if !ok || !strings.Contains(ns, ".") {
		return nil, core.Newf(core.KindValidation, "shardCollection requires a db.collection namespace")
	}
	spec, err := parseShardKeyFromCommand(docArgs)
	if err != nil {
		return nil, err
	}
	cfg, err := e.w.applyConfigUpdate(ctx, func(cur *shard.ClusterConfig) error {
		if _, exists := cur.Collections[ns]; exists {
			return protocol.NewCodeError(protocol.CodeNamespaceExists, "collection already sharded: "+ns)
		}
		next, berr := buildShardedCollectionConfig(*cur, ns, spec)
		if berr != nil {
			return berr
		}
		*cur = next
		return nil
	})
	if err != nil {
		return nil, err
	}
	collCfg := cfg.Collections[ns]
	reply := okReply(
		core.Field{Key: "namespace", Value: core.Value{Kind: core.KindString, Str: ns}},
		core.Field{Key: "chunks", Value: core.Value{Kind: core.KindInt32, Int32: int32(len(collCfg.Chunks))}},
		core.Field{Key: "version", Value: core.Value{Kind: core.KindInt64, Int64: int64(cfg.Version)}},
		core.Field{Key: "epoch", Value: core.Value{Kind: core.KindInt64, Int64: int64(cfg.Epoch)}},
	)
	return encodeDocReply(reply)
}

func (e *routerEngine) handleAddShard(ctx context.Context, docArgs core.Document) (protocol.WireDoc, error) {
	host, ok := docFirstFieldString(docArgs)
	if !ok || strings.TrimSpace(host) == "" {
		return nil, core.Newf(core.KindValidation, "addShard requires a shard host")
	}
	var requested *core.ShardID
	if id, ok := docInt64CI(docArgs, "shardId"); ok && id > 0 {
		if id > int64(^uint32(0)) {
			return nil, core.Newf(core.KindValidation, "invalid shardId %d", id)
		}
		sid := core.ShardID(id)
		requested = &sid
	}
	cfg, err := e.w.applyConfigUpdate(ctx, func(cur *shard.ClusterConfig) error {
		next, berr := buildAddedShardConfig(*cur, strings.TrimSpace(host), requested)
		if berr != nil {
			return berr
		}
		*cur = next
		return nil
	})
	if err != nil {
		return nil, err
	}
	fields := []core.Field{
		{Key: "version", Value: core.Value{Kind: core.KindInt64, Int64: int64(cfg.Version)}},
		{Key: "epoch", Value: core.Value{Kind: core.KindInt64, Int64: int64(cfg.Epoch)}},
		{Key: "host", Value: core.Value{Kind: core.KindString, Str: strings.TrimSpace(host)}},
	}
	for _, sh := range cfg.Shards {
		if sh.Host == strings.TrimSpace(host) {
			fields = append(fields, core.Field{Key: "shardId", Value: core.Value{Kind: core.KindInt32, Int32: int32(sh.ID)}})
			break
		}
	}
	return encodeDocReply(okReply(fields...))
}

func (e *routerEngine) handleListShards(ctx context.Context) (protocol.WireDoc, error) {
	cfg, err := e.w.metadata(ctx)
	if err != nil {
		return nil, err
	}
	return encodeDocReply(listShardsReply(cfg))
}

func (e *routerEngine) callShard(ctx context.Context, host, db string, docArgs core.Document) (core.Document, error) {
	reply, err := wireCommandCall(ctx, host, withWireDB(docArgs, db))
	if err != nil {
		return nil, err
	}
	if !wireReplyOK(reply) {
		return nil, wireReplyError(reply)
	}
	return reply, nil
}

func routerCursorReply(db, coll string, docs []core.Document) core.Document {
	cursorDoc := core.Document{
		{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: 0}},
		{Key: "ns", Value: core.Value{Kind: core.KindString, Str: db + "." + coll}},
		{Key: "firstBatch", Value: toDocArray(docs)},
	}
	return okReply(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: cursorDoc}})
}

func replyDocs(reply core.Document) []core.Document {
	curVal, ok := docFieldCI(reply, "cursor")
	if !ok || curVal.Kind != core.KindDocument {
		return nil
	}
	fb, ok := docFieldCI(curVal.Doc, "firstBatch")
	if !ok || fb.Kind != core.KindArray {
		return nil
	}
	out := make([]core.Document, 0, len(fb.Array))
	for _, item := range fb.Array {
		if item.Kind == core.KindDocument {
			out = append(out, item.Doc)
		}
	}
	return out
}

func lookupShardHost(cfg shard.ClusterConfig, id core.ShardID) (string, error) {
	sh, ok := cfg.Shards[id]
	if !ok || strings.TrimSpace(sh.Host) == "" {
		return "", core.Newf(core.KindNotFound, "shard %d is not registered", id)
	}
	return sh.Host, nil
}

func allShardIDs(cfg shard.ClusterConfig) []core.ShardID {
	return sortedShardIDs(cfg.Shards)
}

func collectionShardIDs(coll shard.CollectionConfig) []core.ShardID {
	seen := map[core.ShardID]bool{}
	out := make([]core.ShardID, 0)
	for _, ch := range coll.Chunks {
		if !seen[ch.Shard] {
			seen[ch.Shard] = true
			out = append(out, ch.Shard)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func firstShardID(cfg shard.ClusterConfig) (core.ShardID, bool) {
	ids := sortedShardIDs(cfg.Shards)
	if len(ids) == 0 {
		return 0, false
	}
	return ids[0], true
}

func chunkForShardKey(coll shard.CollectionConfig, key []byte) (core.ShardID, bool) {
	for _, ch := range coll.Chunks {
		if ch.Contains(key) {
			return ch.Shard, true
		}
	}
	return 0, false
}

// routeFilterShards chooses target shards for a query/update/delete predicate.
// It returns a targeted shard list when the predicate pins the shard key
// (equality / extractable bounds), otherwise all registered shards.
func routeFilterShards(cfg shard.ClusterConfig, coll shard.CollectionConfig, filter core.Document) ([]core.ShardID, bool) {
	spec := coll.ShardKey
	if spec.Strategy != shard.ShardHashed && spec.Strategy != shard.ShardRange {
		spec.Strategy = shard.ShardHashed
	}
	if len(filter) > 0 {
		if encoded, err := spec.Extract(filter); err == nil {
			if sid, ok := chunkForShardKey(coll, shardRouteKey(spec, encoded)); ok {
				return []core.ShardID{sid}, true
			}
		}
	}
	if len(filter) > 0 {
		if bounds, err := spec.ExtractBoundsFromDocument(filter); err == nil {
			shards := shardsForBounds(spec, coll, bounds)
			if len(shards) > 0 || bounds.Empty {
				return shards, true
			}
		}
	}
	out := collectionShardIDs(coll)
	if len(out) == 0 {
		out = allShardIDs(cfg)
	}
	return out, false
}

func shardsForBounds(spec shard.ShardKeySpec, coll shard.CollectionConfig, bounds shard.ShardKeyBounds) []core.ShardID {
	if bounds.Empty {
		return nil
	}
	if len(bounds.Alternatives) > 0 {
		seen := map[core.ShardID]bool{}
		var out []core.ShardID
		for _, alt := range bounds.Alternatives {
			for _, id := range shardsForBounds(spec, coll, alt) {
				if !seen[id] {
					seen[id] = true
					out = append(out, id)
				}
			}
		}
		return out
	}
	if bounds.Exact && bounds.HasMin && len(bounds.Min) > 0 {
		if sid, ok := chunkForShardKey(coll, shardRouteKey(spec, bounds.Min)); ok {
			return []core.ShardID{sid}
		}
	}
	if spec.Strategy == shard.ShardHashed {
		seen := map[core.ShardID]bool{}
		var out []core.ShardID
		for _, ch := range coll.Chunks {
			if !seen[ch.Shard] {
				seen[ch.Shard] = true
				out = append(out, ch.Shard)
			}
		}
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return out
	}
	seen := map[core.ShardID]bool{}
	var out []core.ShardID
	for _, ch := range coll.Chunks {
		if chunkOverlapsQueryBounds(ch, bounds) {
			if !seen[ch.Shard] {
				seen[ch.Shard] = true
				out = append(out, ch.Shard)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func chunkOverlapsQueryBounds(ch shard.Chunk, bounds shard.ShardKeyBounds) bool {
	if bounds.HasMin && len(bounds.Min) > 0 && ch.Max != nil {
		cmp := bytes.Compare(ch.Max, bounds.Min)
		if cmp < 0 || cmp == 0 {
			return false
		}
	}
	if bounds.HasMax && len(bounds.Max) > 0 && ch.Min != nil {
		cmp := bytes.Compare(ch.Min, bounds.Max)
		if cmp > 0 {
			return false
		}
		if cmp == 0 && bounds.MaxExclusive {
			return false
		}
	}
	return true
}

func routeDocumentShards(cfg shard.ClusterConfig, ns string, doc core.Document) ([]core.ShardID, error) {
	coll, ok := cfg.Collections[ns]
	if !ok {
		id, has := firstShardID(cfg)
		if !has {
			return nil, core.Newf(core.KindOverloaded, "no shards registered in cluster config")
		}
		return []core.ShardID{id}, nil
	}
	spec := coll.ShardKey
	if len(spec.Fields) == 0 {
		spec.Fields = []string{"_id"}
	}
	if spec.Strategy != shard.ShardHashed && spec.Strategy != shard.ShardRange {
		spec.Strategy = shard.ShardHashed
	}
	encoded, err := spec.Extract(doc)
	if err != nil {
		return nil, core.Wrap(core.KindValidation, err, "document missing shard key")
	}
	sid, ok := chunkForShardKey(coll, shardRouteKey(spec, encoded))
	if !ok {
		return nil, core.Newf(core.KindValidation, "document shard key does not map to any chunk")
	}
	return []core.ShardID{sid}, nil
}

func extractMatchFilterFromPipeline(pipelineVal core.Value) core.Document {
	if pipelineVal.Kind != core.KindArray || len(pipelineVal.Array) == 0 {
		return nil
	}
	first := pipelineVal.Array[0]
	if first.Kind != core.KindDocument {
		return nil
	}
	mv, ok := docFieldCI(first.Doc, "$match")
	if !ok || mv.Kind != core.KindDocument {
		return nil
	}
	return mv.Doc
}

func (e *routerEngine) handleInsert(ctx context.Context, db, cmd string, docArgs core.Document) (protocol.WireDoc, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "insert requires collection name")
	}
	ns := db + "." + coll
	docsVal, ok := docFieldCI(docArgs, "documents")
	if !ok || docsVal.Kind != core.KindArray {
		return nil, core.Newf(core.KindValidation, "insert requires documents array")
	}
	cfg, err := e.w.metadata(ctx)
	if err != nil {
		return nil, err
	}
	groups := map[core.ShardID][]core.Document{}
	var order []core.ShardID
	for _, item := range docsVal.Array {
		if item.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "documents entries must be documents")
		}
		shards, rerr := routeDocumentShards(cfg, ns, item.Doc)
		if rerr != nil {
			return nil, rerr
		}
		sid := shards[0]
		if _, exists := groups[sid]; !exists {
			order = append(order, sid)
		}
		groups[sid] = append(groups[sid], item.Doc)
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	total := int32(0)
	var insertedIDs []core.Value
	for _, sid := range order {
		host, herr := lookupShardHost(cfg, sid)
		if herr != nil {
			return nil, herr
		}
		forward := removeDocFields(docArgs, "documents")
		forward = replaceDocField(forward, "documents", toDocArray(groups[sid]))
		reply, serr := e.callShard(ctx, host, db, forward)
		if serr != nil {
			return nil, serr
		}
		if n, ok := docInt64CI(reply, "n"); ok {
			total += int32(n)
		} else {
			total += int32(len(groups[sid]))
		}
		if v, ok := docFieldCI(reply, "insertedIds"); ok && v.Kind == core.KindArray {
			insertedIDs = append(insertedIDs, v.Array...)
		}
	}
	return encodeDocReply(okReply(
		core.Field{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: total}},
		core.Field{Key: "insertedIds", Value: core.Value{Kind: core.KindArray, Array: insertedIDs}},
	))
}

func (e *routerEngine) handleFind(ctx context.Context, db, cmd string, docArgs core.Document) (protocol.WireDoc, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "find requires collection name")
	}
	ns := db + "." + coll
	cfg, err := e.w.metadata(ctx)
	if err != nil {
		return nil, err
	}
	filter := core.Document{}
	if fv, ok := docFieldCI(docArgs, "filter"); ok && fv.Kind == core.KindDocument {
		filter = fv.Doc
	}
	var shards []core.ShardID
	if collCfg, ok := cfg.Collections[ns]; ok {
		shards, _ = routeFilterShards(cfg, collCfg, filter)
	} else {
		shards = allShardIDs(cfg)
	}
	sortVal, hasSort := docFieldCI(docArgs, "sort")
	skip, _ := docInt64CI(docArgs, "skip")
	limit, _ := docInt64CI(docArgs, "limit")

	forward := removeDocFields(docArgs, "skip", "limit", "sort")
	forward = replaceDocField(forward, "singleBatch", core.Value{Kind: core.KindBool, Bool: true})
	forward = replaceDocField(forward, "batchSize", core.Value{Kind: core.KindInt32, Int32: 1000000})

	var merged []core.Document
	for _, sid := range shards {
		host, herr := lookupShardHost(cfg, sid)
		if herr != nil {
			return nil, herr
		}
		reply, serr := e.callShard(ctx, host, db, forward)
		if serr != nil {
			return nil, serr
		}
		merged = append(merged, replyDocs(reply)...)
	}
	if hasSort && sortVal.Kind == core.KindDocument && len(sortVal.Doc) > 0 {
		sortRouterDocs(merged, sortVal.Doc)
	}
	if skip > 0 {
		if int(skip) >= len(merged) {
			merged = nil
		} else {
			merged = merged[skip:]
		}
	}
	if limit > 0 && int64(len(merged)) > limit {
		merged = merged[:limit]
	}
	return encodeDocReply(routerCursorReply(db, coll, merged))
}

type routerSortField struct {
	path codec.Path
	dir  int
}

func sortRouterDocs(docs []core.Document, sortDoc core.Document) {
	var fields []routerSortField
	for _, f := range sortDoc {
		p, err := codec.ParsePath(f.Key)
		if err != nil {
			continue
		}
		dir := 1
		switch f.Value.Kind {
		case core.KindInt32:
			if f.Value.Int32 < 0 {
				dir = -1
			}
		case core.KindInt64:
			if f.Value.Int64 < 0 {
				dir = -1
			}
		case core.KindDouble:
			if f.Value.Double < 0 {
				dir = -1
			}
		default:
			continue
		}
		fields = append(fields, routerSortField{path: p, dir: dir})
	}
	if len(fields) == 0 {
		return
	}
	sort.SliceStable(docs, func(i, j int) bool {
		for _, sf := range fields {
			a, aok := codec.GetPath(docs[i], sf.path)
			b, bok := codec.GetPath(docs[j], sf.path)
			if !aok {
				a = core.Value{Kind: core.KindNull}
			}
			if !bok {
				b = core.Value{Kind: core.KindNull}
			}
			cmp := core.CompareBSON(a, b)
			if sf.dir < 0 {
				cmp = -cmp
			}
			if cmp != 0 {
				return cmp < 0
			}
		}
		return false
	})
}

func (e *routerEngine) handleCount(ctx context.Context, db, cmd string, docArgs core.Document) (protocol.WireDoc, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "count requires collection name")
	}
	ns := db + "." + coll
	cfg, err := e.w.metadata(ctx)
	if err != nil {
		return nil, err
	}
	filter := core.Document{}
	if qv, ok := docFieldCI(docArgs, "query"); ok && qv.Kind == core.KindDocument {
		filter = qv.Doc
	} else if fv, ok := docFieldCI(docArgs, "filter"); ok && fv.Kind == core.KindDocument {
		filter = fv.Doc
	}
	var shards []core.ShardID
	if collCfg, ok := cfg.Collections[ns]; ok {
		shards, _ = routeFilterShards(cfg, collCfg, filter)
	} else {
		shards = allShardIDs(cfg)
	}
	total := int64(0)
	for _, sid := range shards {
		host, herr := lookupShardHost(cfg, sid)
		if herr != nil {
			return nil, herr
		}
		reply, serr := e.callShard(ctx, host, db, docArgs)
		if serr != nil {
			return nil, serr
		}
		if n, ok := docInt64CI(reply, "n"); ok {
			total += n
		}
	}
	return encodeDocReply(okReply(core.Field{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: int32(total)}}))
}

func (e *routerEngine) handleUpdate(ctx context.Context, db, cmd string, docArgs core.Document) (protocol.WireDoc, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "update requires collection name")
	}
	ns := db + "." + coll
	updatesVal, ok := docFieldCI(docArgs, "updates")
	if !ok || updatesVal.Kind != core.KindArray {
		return nil, core.Newf(core.KindValidation, "update requires updates array")
	}
	cfg, err := e.w.metadata(ctx)
	if err != nil {
		return nil, err
	}
	var matched, modified, upserted int64
	var upsertedDocs []core.Document
	for _, item := range updatesVal.Array {
		if item.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "updates entries must be documents")
		}
		q := core.Document{}
		if qv, ok := docFieldCI(item.Doc, "q"); ok && qv.Kind == core.KindDocument {
			q = qv.Doc
		}
		upsert, _ := docBoolCI(item.Doc, "upsert")
		var shards []core.ShardID
		if collCfg, ok := cfg.Collections[ns]; ok {
			shards, _ = routeFilterShards(cfg, collCfg, q)
		} else if upsert {
			if uv, ok := docFieldCI(item.Doc, "u"); ok && uv.Kind == core.KindDocument {
				rs, rerr := routeDocumentShards(cfg, ns, uv.Doc)
				if rerr != nil {
					return nil, rerr
				}
				shards = rs
			}
		} else {
			if id, has := firstShardID(cfg); has {
				shards = []core.ShardID{id}
			}
		}
		if len(shards) == 0 {
			if id, has := firstShardID(cfg); has {
				shards = []core.ShardID{id}
			}
		}
		// Unsharded writes go to the primary (lowest id) shard.
		if _, sharded := cfg.Collections[ns]; !sharded {
			if id, has := firstShardID(cfg); has {
				shards = []core.ShardID{id}
			}
		}
		for _, sid := range shards {
			host, herr := lookupShardHost(cfg, sid)
			if herr != nil {
				return nil, herr
			}
			forward := removeDocFields(docArgs, "updates")
			forward = replaceDocField(forward, "updates", toDocArray([]core.Document{item.Doc}))
			reply, serr := e.callShard(ctx, host, db, forward)
			if serr != nil {
				return nil, serr
			}
			if n, ok := docInt64CI(reply, "n"); ok {
				matched += n
			}
			if n, ok := docInt64CI(reply, "nModified"); ok {
				modified += n
			}
			if v, ok := docFieldCI(reply, "upserted"); ok {
				switch v.Kind {
				case core.KindInt32:
					upserted += int64(v.Int32)
				case core.KindInt64:
					upserted += v.Int64
				case core.KindDouble:
					upserted += int64(v.Double)
				case core.KindArray:
					upserted += int64(len(v.Array))
					for _, uv := range v.Array {
						if uv.Kind == core.KindDocument {
							upsertedDocs = append(upsertedDocs, uv.Doc)
						}
					}
				}
			}
		}
	}
	fields := []core.Field{
		{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: int32(matched)}},
		{Key: "nModified", Value: core.Value{Kind: core.KindInt32, Int32: int32(modified)}},
	}
	if upserted > 0 {
		fields = append(fields, core.Field{Key: "upserted", Value: core.Value{Kind: core.KindInt32, Int32: int32(upserted)}})
	}
	_ = upsertedDocs
	return encodeDocReply(okReply(fields...))
}

func (e *routerEngine) handleDelete(ctx context.Context, db, cmd string, docArgs core.Document) (protocol.WireDoc, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "delete requires collection name")
	}
	ns := db + "." + coll
	deletesVal, ok := docFieldCI(docArgs, "deletes")
	if !ok || deletesVal.Kind != core.KindArray {
		return nil, core.Newf(core.KindValidation, "delete requires deletes array")
	}
	cfg, err := e.w.metadata(ctx)
	if err != nil {
		return nil, err
	}
	total := int64(0)
	for _, item := range deletesVal.Array {
		if item.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "deletes entries must be documents")
		}
		q := core.Document{}
		if qv, ok := docFieldCI(item.Doc, "q"); ok && qv.Kind == core.KindDocument {
			q = qv.Doc
		}
		var shards []core.ShardID
		if collCfg, ok := cfg.Collections[ns]; ok {
			shards, _ = routeFilterShards(cfg, collCfg, q)
		} else {
			shards = allShardIDs(cfg)
		}
		for _, sid := range shards {
			host, herr := lookupShardHost(cfg, sid)
			if herr != nil {
				return nil, herr
			}
			forward := removeDocFields(docArgs, "deletes")
			forward = replaceDocField(forward, "deletes", toDocArray([]core.Document{item.Doc}))
			reply, serr := e.callShard(ctx, host, db, forward)
			if serr != nil {
				return nil, serr
			}
			if n, ok := docInt64CI(reply, "n"); ok {
				total += n
			}
		}
	}
	return encodeDocReply(okReply(core.Field{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: int32(total)}}))
}

func (e *routerEngine) fetchAllDocs(ctx context.Context, cfg shard.ClusterConfig, db, coll string) ([]core.Document, error) {
	ns := db + "." + coll
	var shards []core.ShardID
	if collCfg, ok := cfg.Collections[ns]; ok {
		seen := map[core.ShardID]bool{}
		for _, ch := range collCfg.Chunks {
			if !seen[ch.Shard] {
				seen[ch.Shard] = true
				shards = append(shards, ch.Shard)
			}
		}
		sort.Slice(shards, func(i, j int) bool { return shards[i] < shards[j] })
	} else {
		shards = allShardIDs(cfg)
	}
	findArgs := core.Document{
		{Key: "find", Value: core.Value{Kind: core.KindString, Str: coll}},
		{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
		{Key: "batchSize", Value: core.Value{Kind: core.KindInt32, Int32: 1000000}},
		{Key: "singleBatch", Value: core.Value{Kind: core.KindBool, Bool: true}},
	}
	var docs []core.Document
	for _, sid := range shards {
		host, herr := lookupShardHost(cfg, sid)
		if herr != nil {
			return nil, herr
		}
		reply, serr := e.callShard(ctx, host, db, findArgs)
		if serr != nil {
			return nil, serr
		}
		docs = append(docs, replyDocs(reply)...)
	}
	return docs, nil
}

func (e *routerEngine) handleAggregate(ctx context.Context, db, cmd string, docArgs core.Document) (protocol.WireDoc, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "aggregate requires collection name")
	}
	pipelineVal, ok := docFieldCI(docArgs, "pipeline")
	if !ok || pipelineVal.Kind != core.KindArray {
		return nil, core.Newf(core.KindValidation, "aggregate requires pipeline array")
	}
	cfg, err := e.w.metadata(ctx)
	if err != nil {
		return nil, err
	}
	ns := db + "." + coll
	var shards []core.ShardID
	if collCfg, ok := cfg.Collections[ns]; ok {
		if match := extractMatchFilterFromPipeline(pipelineVal); match != nil {
			shards, _ = routeFilterShards(cfg, collCfg, match)
		} else {
			shards = collectionShardIDs(collCfg)
			if len(shards) == 0 {
				shards = allShardIDs(cfg)
			}
		}
	} else {
		shards = allShardIDs(cfg)
	}
	var input []core.Document
	if len(shards) > 0 {
		findArgs := core.Document{
			{Key: "find", Value: core.Value{Kind: core.KindString, Str: coll}},
			{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
			{Key: "batchSize", Value: core.Value{Kind: core.KindInt32, Int32: 1000000}},
			{Key: "singleBatch", Value: core.Value{Kind: core.KindBool, Bool: true}},
		}
		for _, sid := range shards {
			host, herr := lookupShardHost(cfg, sid)
			if herr != nil {
				return nil, herr
			}
			reply, serr := e.callShard(ctx, host, db, findArgs)
			if serr != nil {
				return nil, serr
			}
			input = append(input, replyDocs(reply)...)
		}
	}
	stages, err := query.StagesFromValue(pipelineVal)
	if err != nil {
		return nil, err
	}
	opts := query.PipelineOptions{
		Collection: coll,
		Collections: func(ctx context.Context, name string) ([]core.Document, error) {
			targetDB, targetColl := db, name
			if d, c, ok := strings.Cut(name, "."); ok {
				targetDB, targetColl = d, c
			}
			return e.fetchAllDocs(ctx, cfg, targetDB, targetColl)
		},
		QueryID: "router-agg-" + coll,
		NowMS:   time.Now().UnixMilli(),
	}
	out, err := query.ExecutePipeline(ctx, stages, input, opts)
	if err != nil {
		return nil, err
	}
	batchSize := int64(1000000)
	if cv, ok := docFieldCI(docArgs, "cursor"); ok && cv.Kind == core.KindDocument {
		if n, ok := docInt64CI(cv.Doc, "batchSize"); ok && n > 0 {
			batchSize = n
		}
	}
	if batchSize > 0 && int64(len(out)) > batchSize {
		out = out[:batchSize]
	}
	return encodeDocReply(routerCursorReply(db, coll, out))
}

func (e *routerEngine) handleIndexCommand(ctx context.Context, db, cmd string, docArgs core.Document) (protocol.WireDoc, error) {
	cfg, err := e.w.metadata(ctx)
	if err != nil {
		return nil, err
	}
	ids := allShardIDs(cfg)
	if len(ids) == 0 {
		return nil, core.Newf(core.KindOverloaded, "no shards registered in cluster config")
	}
	for _, sid := range ids {
		host, herr := lookupShardHost(cfg, sid)
		if herr != nil {
			return nil, herr
		}
		if _, serr := e.callShard(ctx, host, db, docArgs); serr != nil {
			return nil, serr
		}
	}
	return encodeDocReply(okReply())
}

func (e *routerEngine) handleListIndexes(ctx context.Context, db, cmd string, docArgs core.Document) (protocol.WireDoc, error) {
	cfg, err := e.w.metadata(ctx)
	if err != nil {
		return nil, err
	}
	id, ok := firstShardID(cfg)
	if !ok {
		return nil, core.Newf(core.KindOverloaded, "no shards registered in cluster config")
	}
	host, err := lookupShardHost(cfg, id)
	if err != nil {
		return nil, err
	}
	reply, err := e.callShard(ctx, host, db, docArgs)
	if err != nil {
		return nil, err
	}
	return encodeDocReply(reply)
}

func (e *routerEngine) handleCreate(ctx context.Context, db, cmd string, docArgs core.Document) (protocol.WireDoc, error) {
	cfg, err := e.w.metadata(ctx)
	if err != nil {
		return nil, err
	}
	id, ok := firstShardID(cfg)
	if !ok {
		return nil, core.Newf(core.KindOverloaded, "no shards registered in cluster config")
	}
	host, err := lookupShardHost(cfg, id)
	if err != nil {
		return nil, err
	}
	reply, err := e.callShard(ctx, host, db, docArgs)
	if err != nil {
		return nil, err
	}
	return encodeDocReply(reply)
}

func (e *routerEngine) handleDrop(ctx context.Context, db, cmd string, docArgs core.Document) (protocol.WireDoc, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "drop requires collection name")
	}
	ns := db + "." + coll
	cfg, err := e.w.metadata(ctx)
	if err != nil {
		return nil, err
	}
	if _, sharded := cfg.Collections[ns]; sharded {
		if _, err := e.w.applyConfigUpdate(ctx, func(cur *shard.ClusterConfig) error {
			delete(cur.Collections, ns)
			return nil
		}); err != nil {
			return nil, err
		}
	}
	ids := allShardIDs(cfg)
	for _, sid := range ids {
		host, herr := lookupShardHost(cfg, sid)
		if herr != nil {
			continue
		}
		_, _ = e.callShard(ctx, host, db, docArgs)
	}
	return encodeDocReply(okReply())
}

func (e *routerEngine) handleListCollections(ctx context.Context, db string) (protocol.WireDoc, error) {
	cfg, err := e.w.metadata(ctx)
	if err != nil {
		return nil, err
	}
	prefix := db + "."
	docs := []core.Document{}
	names := make([]string, 0)
	for ns := range cfg.Collections {
		if strings.HasPrefix(ns, prefix) {
			names = append(names, strings.TrimPrefix(ns, prefix))
		}
	}
	sort.Strings(names)
	for _, name := range names {
		docs = append(docs, core.Document{
			{Key: "name", Value: core.Value{Kind: core.KindString, Str: name}},
			{Key: "type", Value: core.Value{Kind: core.KindString, Str: "collection"}},
		})
	}
	cursorDoc := core.Document{
		{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: 0}},
		{Key: "ns", Value: core.Value{Kind: core.KindString, Str: db + ".$cmd.listCollections"}},
		{Key: "firstBatch", Value: toDocArray(docs)},
	}
	return encodeDocReply(okReply(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: cursorDoc}}))
}

func (e *routerEngine) handleListDatabases(ctx context.Context) (protocol.WireDoc, error) {
	cfg, err := e.w.metadata(ctx)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for ns := range cfg.Collections {
		db, _, ok := strings.Cut(ns, ".")
		if ok && !seen[db] {
			seen[db] = true
		}
	}
	dbs := make([]string, 0, len(seen))
	for db := range seen {
		dbs = append(dbs, db)
	}
	sort.Strings(dbs)
	docs := make([]core.Document, 0, len(dbs))
	for _, db := range dbs {
		docs = append(docs, core.Document{{Key: "name", Value: core.Value{Kind: core.KindString, Str: db}}})
	}
	return encodeDocReply(okReply(core.Field{Key: "databases", Value: toDocArray(docs)}))
}
