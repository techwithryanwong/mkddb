package server

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/repl"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/shard"
)

func TestShardedClusterFlagsParsingAndValidation(t *testing.T) {
	env := envLookup(nil)
	opts, err := ParseArgs([]string{
		"--shard",
		"--node-id", "2",
		"--shard-id", "2",
		"--cluster-id", "cluster-a",
		"--raft-bind", "127.0.0.1:0",
		"--shard-peers", "1=127.0.0.1:1,2=127.0.0.1:2,3=127.0.0.1:3",
		"--shard-hosts", "1=127.0.0.1:3001,2=127.0.0.1:3002,3=127.0.0.1:3003",
		"--bootstrap",
	}, env)
	if err != nil {
		t.Fatalf("ParseArgs --shard: %v", err)
	}
	if opts.Mode != ModeShard || opts.ShardID != 2 || opts.NodeID != 2 || opts.ClusterID != "cluster-a" || !opts.BootstrapCluster {
		t.Fatalf("shard opts = %+v", opts)
	}
	if !strings.Contains(opts.RaftPeers, "1=127.0.0.1:1") {
		t.Fatalf("shard-peers not applied: %q", opts.RaftPeers)
	}

	opts, err = ParseArgs([]string{
		"--router",
		"--join", "127.0.0.1:3001,127.0.0.1:3002",
		"--shard-hosts", "1=127.0.0.1:3001,2=127.0.0.1:3002",
	}, env)
	if err != nil {
		t.Fatalf("ParseArgs --router: %v", err)
	}
	if opts.Mode != ModeRouter || opts.ClusterID != DefaultShardedClusterID || opts.JoinAddr == "" || opts.ShardHosts == "" {
		t.Fatalf("router opts = %+v", opts)
	}

	// Router with --join only is valid.
	if _, err := ParseArgs([]string{"--router", "--join", "127.0.0.1:3001"}, env); err != nil {
		t.Fatalf("router join-only: %v", err)
	}

	bad := [][]string{
		{"--shard", "--router"},
		{"--mode", "router", "--shard"},
		{"--mode", "shard", "--router"},
		{"--router"},
		{"--shard", "--shard-id", "0"},
		{"--shard", "--shard-hosts", "1="},
		{"--shard", "--shard-hosts", "bad"},
		{"--router", "--join", " , "},
		{"--router", "--bootstrap", "--join", "127.0.0.1:1"},
		{"--shard", "--replset", "rs0"},
		{"--shard", "--raft-peers", "1=127.0.0.1:1", "--shard-peers", "2=127.0.0.1:2"},
	}
	for _, args := range bad {
		if _, err := ParseArgs(args, env); err == nil {
			t.Fatalf("ParseArgs(%v) succeeded, want error", args)
		}
	}
}

type shardTestNode struct {
	node     *Node
	opts     Options
	dataDir  string
	wireAddr string
	raftAddr string
}

func shardTestOptions(t *testing.T, dataDir, wireAddr, raftAddr, peers, shardHosts string, nodeID, shardID uint32, bootstrap bool) Options {
	t.Helper()
	opts := DefaultOptions()
	opts.Config = core.DefaultConfig()
	opts.Config.DataDir = dataDir
	opts.Config.Listen = []string{wireAddr}
	opts.Config.BackgroundMaintenance = false
	opts.Mode = ModeShard
	opts.NodeID = uint64(nodeID)
	opts.ShardID = shardID
	opts.ClusterID = "shard-e2e"
	opts.RaftBind = raftAddr
	opts.RaftPeers = peers
	opts.ShardHosts = shardHosts
	opts.BootstrapCluster = bootstrap
	opts.AuthMode = AuthDisabled
	opts.Workers = 1
	opts.CommandPoolSize = 0
	return opts
}

func routerTestOptions(t *testing.T, dataDir, wireAddr, shardHosts string) Options {
	t.Helper()
	opts := DefaultOptions()
	opts.Config = core.DefaultConfig()
	opts.Config.DataDir = dataDir
	opts.Config.Listen = []string{wireAddr}
	opts.Config.BackgroundMaintenance = false
	opts.Mode = ModeRouter
	opts.ClusterID = "shard-e2e"
	opts.ShardHosts = shardHosts
	opts.NodeID = 99
	opts.AuthMode = AuthDisabled
	opts.Workers = 1
	opts.CommandPoolSize = 0
	return opts
}

func waitConfigLeader(t *testing.T, nodes []*shardTestNode, exclude repl.NodeID, timeout time.Duration) *shardTestNode {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		for _, sn := range nodes {
			if sn == nil || sn.node == nil || sn.node.Shard == nil {
				continue
			}
			lid := sn.node.Shard.ConfigLeaderID()
			if lid == 0 || repl.NodeID(sn.node.Shard.NodeID()) != lid || lid == exclude {
				continue
			}
			// Require a quorum of live nodes to report this config leader or
			// the leader itself to have a stable status.
			agreed := 1
			for _, other := range nodes {
				if other == nil || other == sn || other.node == nil || other.node.Shard == nil {
					continue
				}
				if other.node.Shard.ConfigLeaderID() == lid {
					agreed++
				}
			}
			active := 0
			for _, other := range nodes {
				if other != nil && other.node != nil && other.node.Shard != nil {
					active++
				}
			}
			if agreed >= (active/2)+1 {
				return sn
			}
		}
		if time.Now().After(deadline) {
			for _, sn := range nodes {
				if sn == nil || sn.node == nil || sn.node.Shard == nil {
					t.Logf("shard node <down>")
					continue
				}
				t.Logf("shard node id=%d leader=%d version=%d", sn.node.Shard.NodeID(), sn.node.Shard.ConfigLeaderID(), sn.node.Shard.ConfigVersion())
			}
			t.Fatalf("no config-group leader elected within %s", timeout)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func waitAllConfigVersion(t *testing.T, nodes []*shardTestNode, minVersion uint64, timeout time.Duration) uint64 {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		minV := ^uint64(0)
		var maxV uint64
		active := 0
		for _, sn := range nodes {
			if sn == nil || sn.node == nil || sn.node.Shard == nil {
				continue
			}
			v := sn.node.Shard.ConfigVersion()
			if v < minV {
				minV = v
			}
			if v > maxV {
				maxV = v
			}
			active++
		}
		if active > 0 && minV == maxV && minV >= minVersion {
			return minV
		}
		if time.Now().After(deadline) {
			for _, sn := range nodes {
				if sn == nil || sn.node == nil || sn.node.Shard == nil {
					continue
				}
				t.Logf("node %d config version=%d", sn.node.Shard.NodeID(), sn.node.Shard.ConfigVersion())
			}
			t.Fatalf("config versions did not converge to >= %d", minVersion)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestShardedClusterThreeShardsRouterWireE2E(t *testing.T) {
	const nShards = 3
	dirs := make([]string, nShards)
	wires := make([]string, nShards)
	rafts := make([]string, nShards)
	var peerParts, hostParts []string
	for i := 0; i < nShards; i++ {
		dirs[i] = t.TempDir()
		wires[i] = fmt.Sprintf("127.0.0.1:%d", freeTCPPort(t))
		rafts[i] = fmt.Sprintf("127.0.0.1:%d", freeTCPPort(t))
		peerParts = append(peerParts, fmt.Sprintf("%d=%s", i+1, rafts[i]))
		hostParts = append(hostParts, fmt.Sprintf("%d=%s", i+1, wires[i]))
	}
	peers := strings.Join(peerParts, ",")
	shardHosts := strings.Join(hostParts, ",")

	shards := make([]*shardTestNode, nShards)
	for i := 0; i < nShards; i++ {
		opts := shardTestOptions(t, dirs[i], wires[i], rafts[i], peers, shardHosts, uint32(i+1), uint32(i+1), i == 0)
		n, err := StartNode(opts)
		if err != nil {
			t.Fatalf("start shard node %d: %v", i+1, err)
		}
		shards[i] = &shardTestNode{node: n, opts: opts, dataDir: dirs[i], wireAddr: wires[i], raftAddr: rafts[i]}
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, sn := range shards {
			if sn != nil && sn.node != nil {
				_ = sn.node.Shutdown(ctx)
			}
		}
	}()

	for i, sn := range shards {
		if sn.node.Shard == nil {
			t.Fatalf("shard node %d missing shard wiring", i+1)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := sn.node.Shard.WaitConfig(ctx)
		cancel()
		if err != nil {
			t.Fatalf("shard node %d wait config: %v", i+1, err)
		}
		groups := sn.node.Shard.MultiRaft().GroupIDs()
		hasConfig, hasData := false, false
		for _, g := range groups {
			if g == ShardConfigGroup {
				hasConfig = true
			}
			if g == sn.node.Shard.ShardID() {
				hasData = true
			}
		}
		if !hasConfig || !hasData {
			t.Fatalf("node %d MultiRaft groups = %v want config+shard groups", i+1, groups)
		}
		if sn.node.Shard.ChunkManager() == nil {
			t.Fatalf("node %d missing chunk manager", i+1)
		}
	}
	waitConfigLeader(t, shards, 0, 10*time.Second)
	waitAllConfigVersion(t, shards, 1, 10*time.Second)

	routerDir := t.TempDir()
	routerWire := fmt.Sprintf("127.0.0.1:%d", freeTCPPort(t))
	routerOpts := routerTestOptions(t, routerDir, routerWire, shardHosts)
	routerNode, err := StartNode(routerOpts)
	if err != nil {
		t.Fatalf("start router: %v", err)
	}
	routerNodes := []*Node{routerNode}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, rn := range routerNodes {
			if rn != nil {
				_ = rn.Shutdown(ctx)
			}
		}
	}()
	if routerNode.Router == nil {
		t.Fatal("router node missing router wiring")
	}
	{
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := routerNode.Router.WaitMetadata(ctx)
		cancel()
		if err != nil {
			t.Fatalf("router wait metadata: %v", err)
		}
	}

	conn := dialWire(t, routerWire)
	defer conn.close()

	// Admin command forwarding: listShards + shardCollection.
	listShards := conn.mustCommand(core.Document{
		{Key: "listShards", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}, 5*time.Second)
	if !wireOK(t, listShards) {
		t.Fatalf("listShards failed: %+v", listShards)
	}
	if v, ok := codec.Get(listShards, "shards"); !ok || v.Kind != core.KindArray || len(v.Array) != nShards {
		t.Fatalf("listShards = %+v", listShards)
	}
	shardReply := conn.mustCommand(core.Document{
		{Key: "shardCollection", Value: core.Value{Kind: core.KindString, Str: "shop.orders"}},
		{Key: "key", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "status", Value: core.Value{Kind: core.KindString, Str: "hashed"}},
		}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}, 5*time.Second)
	if !wireOK(t, shardReply) {
		t.Fatalf("shardCollection failed: %+v", shardReply)
	}
	if v, ok := codec.Get(shardReply, "chunks"); !ok || v.Kind != core.KindInt32 || v.Int32 != nShards {
		t.Fatalf("shardCollection chunks = %+v", shardReply)
	}

	// Pick status values whose hashes land on each of the three chunks.
	spec := shard.ShardKeySpec{Fields: []string{"status"}, Strategy: shard.ShardHashed}
	chunks, err := initialChunksForShards([]core.ShardID{1, 2, 3}, spec)
	if err != nil {
		t.Fatal(err)
	}
	statusForShard := func(target core.ShardID, start int) string {
		for i := start; i < start+100000; i++ {
			s := fmt.Sprintf("s%05d", i)
			doc := core.Document{{Key: "status", Value: core.Value{Kind: core.KindString, Str: s}}}
			encoded, eerr := spec.Extract(doc)
			if eerr != nil {
				continue
			}
			h := spec.HashKey(encoded)
			key := make([]byte, 8)
			binary.BigEndian.PutUint64(key, h)
			for _, ch := range chunks {
				if ch.Shard == target && ch.Contains(key) {
					return s
				}
			}
		}
		t.Fatalf("could not find status for shard %d", target)
		return ""
	}
	for sid := core.ShardID(1); sid <= 3; sid++ {
		statusForShard(sid, int(sid)*10000)
	}

	var docs []core.Document
	for sid := core.ShardID(1); sid <= 3; sid++ {
		for j := 0; j < 3; j++ {
			status := statusForShard(sid, int(sid)*10000+j*137)
			docs = append(docs, core.Document{
				{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "doc-" + status}},
				{Key: "status", Value: core.Value{Kind: core.KindString, Str: status}},
				{Key: "v", Value: core.Value{Kind: core.KindInt32, Int32: int32(j + 1)}},
			})
		}
	}
	insertReply := conn.mustCommand(core.Document{
		{Key: "insert", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "documents", Value: toDocArray(docs)},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "shop"}},
	}, 10*time.Second)
	if !wireOK(t, insertReply) {
		t.Fatalf("router insert failed: %+v", insertReply)
	}
	if v, ok := codec.Get(insertReply, "n"); !ok || v.Int32 != int32(len(docs)) {
		t.Fatalf("router insert n = %+v want %d", insertReply, len(docs))
	}

	// Verify data actually landed on every shard node.
	for i, sn := range shards {
		sc := dialWire(t, sn.wireAddr)
		reply := sc.mustCommand(core.Document{
			{Key: "find", Value: core.Value{Kind: core.KindString, Str: "orders"}},
			{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
			{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "shop"}},
		}, 5*time.Second)
		sc.close()
		if !wireOK(t, reply) {
			t.Fatalf("direct shard %d find failed: %+v", i+1, reply)
		}
		batch := testReplyDocs(t, reply)
		if len(batch) == 0 {
			t.Fatalf("shard %d received no documents from router inserts", i+1)
		}
	}

	// Scatter-gather find returns all docs; targeted find returns one doc.
	findAll := conn.mustCommand(core.Document{
		{Key: "find", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "shop"}},
	}, 10*time.Second)
	if !wireOK(t, findAll) {
		t.Fatalf("router findAll failed: %+v", findAll)
	}
	allDocs := testReplyDocs(t, findAll)
	if len(allDocs) != len(docs) {
		t.Fatalf("router findAll returned %d docs, want %d", len(allDocs), len(docs))
	}
	targetStatus := docs[0][1].Value.Str
	findOne := conn.mustCommand(core.Document{
		{Key: "find", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "status", Value: core.Value{Kind: core.KindString, Str: targetStatus}},
		}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "shop"}},
	}, 10*time.Second)
	if !wireOK(t, findOne) {
		t.Fatalf("router targeted find failed: %+v", findOne)
	}
	oneDocs := testReplyDocs(t, findOne)
	if len(oneDocs) != 1 {
		t.Fatalf("targeted find returned %d docs, want 1", len(oneDocs))
	}

	countAll := conn.mustCommand(core.Document{
		{Key: "count", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "query", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "shop"}},
	}, 10*time.Second)
	if !wireOK(t, countAll) {
		t.Fatalf("router count failed: %+v", countAll)
	}
	if v, ok := codec.Get(countAll, "n"); !ok || v.Int32 != int32(len(docs)) {
		t.Fatalf("router count = %+v want %d", countAll, len(docs))
	}

	// Targeted update.
	updateReply := conn.mustCommand(core.Document{
		{Key: "update", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "updates", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
			{Kind: core.KindDocument, Doc: core.Document{
				{Key: "q", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
					{Key: "status", Value: core.Value{Kind: core.KindString, Str: targetStatus}},
				}}},
				{Key: "u", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
					{Key: "$set", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
						{Key: "tag", Value: core.Value{Kind: core.KindString, Str: "updated"}},
					}}},
				}}},
				{Key: "multi", Value: core.Value{Kind: core.KindBool, Bool: false}},
				{Key: "upsert", Value: core.Value{Kind: core.KindBool, Bool: false}},
			}},
		}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "shop"}},
	}, 10*time.Second)
	if !wireOK(t, updateReply) {
		t.Fatalf("router update failed: %+v", updateReply)
	}
	if v, ok := codec.Get(updateReply, "n"); !ok || v.Int32 != 1 {
		t.Fatalf("router update n = %+v want 1", updateReply)
	}

	aggReply := conn.mustCommand(core.Document{
		{Key: "aggregate", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "pipeline", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
			{Kind: core.KindDocument, Doc: core.Document{
				{Key: "$match", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
					{Key: "tag", Value: core.Value{Kind: core.KindString, Str: "updated"}},
				}}},
			}},
		}}},
		{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "shop"}},
	}, 10*time.Second)
	if !wireOK(t, aggReply) {
		t.Fatalf("router aggregate failed: %+v", aggReply)
	}
	if got := len(testReplyDocs(t, aggReply)); got != 1 {
		t.Fatalf("router aggregate docs = %d want 1", got)
	}

	// Broadcast createIndexes to every shard.
	idxReply := conn.mustCommand(core.Document{
		{Key: "createIndexes", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "indexes", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
			{Kind: core.KindDocument, Doc: core.Document{
				{Key: "key", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
					{Key: "status", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
				}}},
				{Key: "name", Value: core.Value{Kind: core.KindString, Str: "by_status"}},
			}},
		}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "shop"}},
	}, 10*time.Second)
	if !wireOK(t, idxReply) {
		t.Fatalf("router createIndexes failed: %+v", idxReply)
	}

	// Targeted delete.
	deleteStatus := docs[1][1].Value.Str
	deleteReply := conn.mustCommand(core.Document{
		{Key: "delete", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "deletes", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
			{Kind: core.KindDocument, Doc: core.Document{
				{Key: "q", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
					{Key: "status", Value: core.Value{Kind: core.KindString, Str: deleteStatus}},
				}}},
				{Key: "limit", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
			}},
		}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "shop"}},
	}, 10*time.Second)
	if !wireOK(t, deleteReply) {
		t.Fatalf("router delete failed: %+v", deleteReply)
	}
	if v, ok := codec.Get(deleteReply, "n"); !ok || v.Int32 != 1 {
		t.Fatalf("router delete n = %+v want 1", deleteReply)
	}

	// Direct shard admin addShard updates replicated metadata; the router watcher
	// observes the epoch/version bump.
	waitAllConfigVersion(t, shards, routerNode.Router.ConfigVersion(), 5*time.Second)
	versionBefore := routerNode.Router.ConfigVersion()
	adminConn := dialWire(t, wires[0])
	addReply := adminConn.mustCommand(core.Document{
		{Key: "addShard", Value: core.Value{Kind: core.KindString, Str: wires[0]}},
		{Key: "shardId", Value: core.Value{Kind: core.KindInt32, Int32: 4}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}, 5*time.Second)
	adminConn.close()
	if !wireOK(t, addReply) {
		t.Fatalf("direct shard addShard failed: %+v", addReply)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		cfg := routerNode.Router.ConfigSnapshot()
		if cfg.Version > versionBefore && len(cfg.Shards) == 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("router did not watch metadata epoch bump: version=%d shards=%d", cfg.Version, len(cfg.Shards))
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Router restart reloads persisted metadata and continues routing.
	conn.close()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := routerNode.Shutdown(shutdownCtx); err != nil {
		shutdownCancel()
		t.Fatalf("router shutdown: %v", err)
	}
	shutdownCancel()
	routerWire2 := fmt.Sprintf("127.0.0.1:%d", freeTCPPort(t))
	routerOpts2 := routerTestOptions(t, routerDir, routerWire2, shardHosts)
	routerNode2, err := StartNode(routerOpts2)
	if err != nil {
		t.Fatalf("restart router: %v", err)
	}
	routerNodes = append(routerNodes, routerNode2)
	if _, err := os.Stat(routerNode2.Router.MetadataPath()); err != nil {
		t.Fatalf("router metadata cache missing: %v", err)
	}
	{
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := routerNode2.Router.WaitMetadata(ctx)
		cancel()
		if err != nil {
			t.Fatalf("restarted router wait metadata: %v", err)
		}
	}
	if routerNode2.Router.ConfigVersion() < versionBefore {
		t.Fatalf("restarted router metadata version = %d want >= %d", routerNode2.Router.ConfigVersion(), versionBefore)
	}
	conn2 := dialWire(t, routerWire2)
	defer conn2.close()
	findAfterRestart := conn2.mustCommand(core.Document{
		{Key: "find", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "shop"}},
	}, 10*time.Second)
	if !wireOK(t, findAfterRestart) {
		t.Fatalf("find after router restart failed: %+v", findAfterRestart)
	}
	if got := len(testReplyDocs(t, findAfterRestart)); got != len(docs)-1 {
		t.Fatalf("find after router restart returned %d docs, want %d", got, len(docs)-1)
	}
	listAfterRestart := conn2.mustCommand(core.Document{
		{Key: "listShards", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}, 5*time.Second)
	if v, ok := codec.Get(listAfterRestart, "shards"); !ok || v.Kind != core.KindArray || len(v.Array) != 4 {
		t.Fatalf("listShards after restart = %+v", listAfterRestart)
	}
	conn2.close()

	// Config replication survives shard config-leader failover.
	waitAllConfigVersion(t, shards, versionBefore, 5*time.Second)
	leader := waitConfigLeader(t, shards, 0, 10*time.Second)
	leaderID := repl.NodeID(leader.node.Shard.NodeID())
	versionBeforeFailover := leader.node.Shard.ConfigVersion()
	killCtx, killCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := leader.node.Shutdown(killCtx); err != nil {
		killCancel()
		t.Fatalf("shutdown config leader: %v", err)
	}
	killCancel()
	for i, sn := range shards {
		if sn == leader {
			shards[i] = nil
		}
	}
	newLeader := waitConfigLeader(t, shards, leaderID, 10*time.Second)
	if newLeader == nil {
		t.Fatal("config group did not fail over")
	}
	for _, sn := range shards {
		if sn == nil || sn.node.Shard == nil {
			continue
		}
		cfg := sn.node.Shard.ConfigSnapshot()
		if cfg.Version < versionBeforeFailover {
			t.Fatalf("remaining node %d lost config version: %d < %d", sn.node.Shard.NodeID(), cfg.Version, versionBeforeFailover)
		}
		if _, ok := cfg.Collections["shop.orders"]; !ok {
			t.Fatalf("remaining node %d missing replicated collection metadata", sn.node.Shard.NodeID())
		}
	}
	// Config updates still work through a surviving shard host: shardCollection
	// for a second collection is proposed to the newly elected config leader.
	conn3 := dialWire(t, routerWire2)
	createItems := conn3.mustCommand(core.Document{
		{Key: "shardCollection", Value: core.Value{Kind: core.KindString, Str: "shop.items"}},
		{Key: "key", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}, 10*time.Second)
	conn3.close()
	if !wireOK(t, createItems) {
		t.Fatalf("shardCollection after config failover failed: %+v", createItems)
	}
	if v, ok := codec.Get(createItems, "chunks"); !ok || v.Kind != core.KindInt32 || v.Int32 < 1 {
		t.Fatalf("shardCollection after failover reply = %+v", createItems)
	}
	// Replicated metadata including the new collection reaches remaining nodes.
	deadline = time.Now().Add(10 * time.Second)
	for {
		allHave := true
		for _, sn := range shards {
			if sn == nil || sn.node.Shard == nil {
				continue
			}
			cfg := sn.node.Shard.ConfigSnapshot()
			if _, ok := cfg.Collections["shop.items"]; !ok {
				allHave = false
				break
			}
		}
		if allHave {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("new collection metadata did not replicate after config-leader failover")
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func testReplyDocs(t *testing.T, reply core.Document) []core.Document {
	t.Helper()
	curVal, ok := codec.Get(reply, "cursor")
	if !ok || curVal.Kind != core.KindDocument {
		t.Fatalf("reply missing cursor: %+v", reply)
	}
	fb, ok := codec.Get(curVal.Doc, "firstBatch")
	if !ok || fb.Kind != core.KindArray {
		t.Fatalf("reply missing firstBatch: %+v", reply)
	}
	out := make([]core.Document, 0, len(fb.Array))
	for _, v := range fb.Array {
		if v.Kind == core.KindDocument {
			out = append(out, v.Doc)
		}
	}
	return out
}

func TestShardKeyConfigHelpers(t *testing.T) {
	// Hashed chunk layout covers the full key space across shards without gaps.
	spec := shard.ShardKeySpec{Fields: []string{"status"}, Strategy: shard.ShardHashed}
	chunks, err := initialChunksForShards([]core.ShardID{1, 2, 3}, spec)
	if err != nil {
		t.Fatal(err)
	}
	if len(chunks) != 3 {
		t.Fatalf("chunks = %d want 3", len(chunks))
	}
	if chunks[0].Min != nil || chunks[2].Max != nil {
		t.Fatalf("chunk bounds not open-ended: %+v", chunks)
	}
	for i := 1; i < len(chunks); i++ {
		if !strings.EqualFold(fmt.Sprintf("%x", chunks[i-1].Max), fmt.Sprintf("%x", chunks[i].Min)) {
			t.Fatalf("chunk boundary mismatch: %x vs %x", chunks[i-1].Max, chunks[i].Min)
		}
	}
	// Every hash lands in exactly one chunk.
	seenShards := map[core.ShardID]bool{}
	for i := 0; i < 500; i++ {
		key := uint64HashBytes(spec.HashKey([]byte(fmt.Sprintf("k-%d", i))))
		count := 0
		for _, ch := range chunks {
			if ch.Contains(key) {
				count++
				seenShards[ch.Shard] = true
			}
		}
		if count != 1 {
			t.Fatalf("hash key matched %d chunks", count)
		}
	}
	if len(seenShards) < 2 {
		t.Fatalf("hashed keys did not distribute across shards: %v", seenShards)
	}

	// Collection config builder registers chunks and rejects duplicate namespace.
	base := shard.ClusterConfig{
		Version: 1,
		Epoch:   1,
		Shards: map[core.ShardID]shard.ShardInfo{
			1: {ID: 1, Host: "h1"}, 2: {ID: 2, Host: "h2"}, 3: {ID: 3, Host: "h3"},
		},
		Collections: map[string]shard.CollectionConfig{},
	}
	next, err := buildShardedCollectionConfig(base, "db.coll", spec)
	if err != nil {
		t.Fatal(err)
	}
	if next.Version != 2 || next.Epoch != 2 || len(next.Collections["db.coll"].Chunks) != 3 {
		t.Fatalf("next config = %+v", next)
	}
	if _, err := buildShardedCollectionConfig(next, "db.coll", spec); err == nil {
		t.Fatal("duplicate shardCollection should fail")
	}
	// addShard assigns the next id and rejects requested-id conflicts.
	added, err := buildAddedShardConfig(base, "h4", nil)
	if err != nil || len(added.Shards) != 4 {
		t.Fatalf("addShard next = %+v err=%v", added, err)
	}
	ids := make([]int, 0, len(added.Shards))
	for id := range added.Shards {
		ids = append(ids, int(id))
	}
	sort.Ints(ids)
	if ids[0] != 1 || ids[3] != 4 {
		t.Fatalf("added shard ids = %v", ids)
	}
	conflict := core.ShardID(1)
	if _, err := buildAddedShardConfig(base, "other", &conflict); err == nil {
		t.Fatal("duplicate requested shard id should conflict")
	}
}
