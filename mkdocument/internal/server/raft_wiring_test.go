package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/protocol"
)

// wireTestConn is a tiny Mongo wire client for replica-set e2e tests.
type wireTestConn struct {
	t     *testing.T
	conn  net.Conn
	reqID int32
	addr  string
}

func dialWire(t *testing.T, addr string) *wireTestConn {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	return &wireTestConn{t: t, conn: c, addr: addr}
}

func (c *wireTestConn) close() { _ = c.conn.Close() }

func (c *wireTestConn) command(doc core.Document, timeout time.Duration) (core.Document, error) {
	c.t.Helper()
	body, err := codec.EncodeBSON(doc)
	if err != nil {
		return nil, err
	}
	c.reqID++
	raw, err := protocol.EncodeWire(protocol.WireMessage{
		Header: protocol.WireHeader{RequestID: c.reqID, OpCode: protocol.OpMsg},
		Msg:    &protocol.WireMsg{Body: protocol.WireDoc(body)},
	})
	if err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	_ = c.conn.SetDeadline(time.Now().Add(timeout))
	if _, err := c.conn.Write(raw); err != nil {
		return nil, err
	}
	msg, err := protocol.ReadWire(c.conn)
	if err != nil {
		return nil, err
	}
	if msg.Msg == nil {
		return nil, fmt.Errorf("unexpected wire reply opcode %d", msg.Header.OpCode)
	}
	return codec.DecodeBSON(msg.Msg.Body)
}

func (c *wireTestConn) mustCommand(doc core.Document, timeout time.Duration) core.Document {
	c.t.Helper()
	reply, err := c.command(doc, timeout)
	if err != nil {
		c.t.Fatalf("command %s on %s: %v", doc[0].Key, c.addr, err)
	}
	return reply
}

func wireOK(t *testing.T, reply core.Document) bool {
	t.Helper()
	v, ok := codec.Get(reply, "ok")
	if !ok {
		return false
	}
	if v.Kind == core.KindDouble && v.Double == 1 {
		return true
	}
	if v.Kind == core.KindInt32 && v.Int32 == 1 {
		return true
	}
	if v.Kind == core.KindInt64 && v.Int64 == 1 {
		return true
	}
	return false
}

func wireErrCode(reply core.Document) int {
	if v, ok := codec.Get(reply, "code"); ok {
		switch v.Kind {
		case core.KindInt32:
			return int(v.Int32)
		case core.KindInt64:
			return int(v.Int64)
		case core.KindDouble:
			return int(v.Double)
		}
	}
	return 0
}

var reservedTestPorts sync.Map

func reserveTestPort(port int) bool {
	_, loaded := reservedTestPorts.LoadOrStore(port, struct{}{})
	return !loaded
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	for i := 0; i < 64; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := ln.Addr().(*net.TCPAddr).Port
		_ = ln.Close()
		if port <= 0 || port >= 65535 {
			continue
		}
		if !reserveTestPort(port) {
			continue
		}
		// StartNode also binds the companion sync HTTP port (wire+1).
		if !reserveTestPort(port + 1) {
			continue
		}
		syncLn, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port+1))
		if err != nil {
			continue
		}
		_ = syncLn.Close()
		return port
	}
	t.Fatal("could not allocate a free TCP port with a free companion sync port")
	return 0
}

type replicaTestNode struct {
	node     *Node
	opts     Options
	dataDir  string
	wireAddr string
	raftAddr string
}

func replicaTestOptions(t *testing.T, dataDir, wireAddr, raftAddr, peers, members string, id uint64) Options {
	t.Helper()
	opts := DefaultOptions()
	opts.Config = core.DefaultConfig()
	opts.Config.DataDir = dataDir
	opts.Config.Listen = []string{wireAddr}
	opts.Config.BackgroundMaintenance = false
	opts.Mode = ModeReplicaSet
	opts.ReplSet = "rs-test"
	opts.NodeID = id
	opts.RaftBind = raftAddr
	opts.RaftPeers = peers
	opts.ReplSetMembers = members
	opts.AuthMode = AuthDisabled
	opts.Workers = 1
	opts.CommandPoolSize = 0
	return opts
}

func startReplicaCluster(t *testing.T, dirs []string, wireAddrs, raftAddrs []string) []*replicaTestNode {
	t.Helper()
	var peersParts, memberParts []string
	for i := range wireAddrs {
		peersParts = append(peersParts, fmt.Sprintf("%d=%s", i+1, raftAddrs[i]))
		memberParts = append(memberParts, fmt.Sprintf("%d=%s", i+1, wireAddrs[i]))
	}
	peers := strings.Join(peersParts, ",")
	members := strings.Join(memberParts, ",")
	nodes := make([]*replicaTestNode, 0, len(dirs))
	for i := range dirs {
		opts := replicaTestOptions(t, dirs[i], wireAddrs[i], raftAddrs[i], peers, members, uint64(i+1))
		n, err := StartNode(opts)
		if err != nil {
			for _, prev := range nodes {
				if prev != nil && prev.node != nil {
					_ = prev.node.Shutdown(context.Background())
				}
			}
			t.Fatalf("start replica node %d: %v", i+1, err)
		}
		if n.Replica == nil {
			t.Fatalf("node %d missing replica wiring", i+1)
		}
		nodes = append(nodes, &replicaTestNode{
			node: n, opts: opts, dataDir: dirs[i], wireAddr: wireAddrs[i], raftAddr: raftAddrs[i],
		})
	}
	return nodes
}

func waitClusterLeader(t *testing.T, nodes []*replicaTestNode, exclude uint64, timeout time.Duration) *replicaTestNode {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var stableLeader *replicaTestNode
	var stableID uint64
	stableSince := time.Now()
	active := 0
	for _, rn := range nodes {
		if rn != nil && rn.node != nil {
			active++
		}
	}
	for {
		var leader *replicaTestNode
		leaderID := uint64(0)
		for _, rn := range nodes {
			if rn == nil || rn.node == nil {
				continue
			}
			w := rn.node.Replica
			if w != nil && w.IsLeader() {
				if leader != nil && leaderID != w.NodeID() {
					// Two nodes claim leadership during a term transition; wait.
					leader = nil
					break
				}
				leader = rn
				leaderID = w.NodeID()
			}
		}
		agreed := leader != nil && leaderID != exclude
		if agreed {
			for _, rn := range nodes {
				if rn == nil || rn.node == nil || rn == leader {
					continue
				}
				if rn.node.Replica.LeaderID() != leaderID {
					agreed = false
					break
				}
			}
		}
		if agreed {
			if stableLeader == leader && stableID == leaderID {
				if time.Since(stableSince) >= 150*time.Millisecond {
					return leader
				}
			} else {
				stableLeader = leader
				stableID = leaderID
				stableSince = time.Now()
			}
		} else {
			stableLeader = nil
			stableID = 0
			stableSince = time.Now()
		}
		if time.Now().After(deadline) {
			states := make([]string, 0, len(nodes))
			for _, rn := range nodes {
				if rn == nil || rn.node == nil {
					states = append(states, "down")
					continue
				}
				w := rn.node.Replica
				states = append(states, fmt.Sprintf("node=%d leader=%d term=%d roleLeader=%v", w.NodeID(), w.LeaderID(), w.Term(), w.IsLeader()))
			}
			t.Fatalf("no stable replica-set leader among %d active nodes within %s: %s", active, timeout, strings.Join(states, "; "))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func findDocOn(t *testing.T, addr, db, coll string, id int) (bool, core.Document) {
	t.Helper()
	c := dialWire(t, addr)
	defer c.close()
	filterDoc := core.Document{
		{Key: "find", Value: core.Value{Kind: core.KindString, Str: coll}},
		{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: int32(id)}},
		}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: db}},
	}
	reply, err := c.command(filterDoc, 3*time.Second)
	if err != nil {
		return false, nil
	}
	if !wireOK(t, reply) {
		return false, reply
	}
	curV, ok := codec.Get(reply, "cursor")
	if !ok || curV.Kind != core.KindDocument {
		return false, reply
	}
	fb, ok := codec.Get(curV.Doc, "firstBatch")
	if !ok || fb.Kind != core.KindArray || len(fb.Array) == 0 {
		return false, reply
	}
	return true, fb.Array[0].Doc
}

func waitDocOn(t *testing.T, addr, db, coll string, id int, timeout time.Duration) core.Document {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ok, doc := findDocOn(t, addr, db, coll, id)
		if ok {
			return doc
		}
		if time.Now().After(deadline) {
			t.Fatalf("doc %s.%s _id=%d not visible on %s within %s", db, coll, id, addr, timeout)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestReplicaSetModeWiringThreeNodeE2E(t *testing.T) {
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	var wires, rafts []string
	for i := 0; i < 3; i++ {
		wires = append(wires, fmt.Sprintf("127.0.0.1:%d", freeTCPPort(t)))
		rafts = append(rafts, fmt.Sprintf("127.0.0.1:%d", freeTCPPort(t)))
	}
	nodes := startReplicaCluster(t, dirs, wires, rafts)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, rn := range nodes {
			if rn != nil && rn.node != nil {
				_ = rn.node.Shutdown(ctx)
			}
		}
	}()

	leader := waitClusterLeader(t, nodes, 0, 10*time.Second)
	leaderID := leader.node.Replica.NodeID()
	if leaderID == 0 {
		t.Fatal("leader id is zero")
	}
	followers := make([]*replicaTestNode, 0, 2)
	for _, rn := range nodes {
		if rn != leader {
			followers = append(followers, rn)
		}
	}
	if len(followers) != 2 {
		t.Fatalf("expected 2 followers, got %d", len(followers))
	}

	// Hello topology fields are live from the runtime.
	lconn := dialWire(t, leader.wireAddr)
	lhello := lconn.mustCommand(core.Document{
		{Key: "hello", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}, 3*time.Second)
	lconn.close()
	if !wireOK(t, lhello) {
		t.Fatalf("leader hello failed: %+v", lhello)
	}
	if v, _ := codec.Get(lhello, "setName"); v.Kind != core.KindString || v.Str != "rs-test" {
		t.Fatalf("leader hello setName = %+v", v)
	}
	if v, _ := codec.Get(lhello, "isWritablePrimary"); v.Kind != core.KindBool || !v.Bool {
		t.Fatalf("leader hello isWritablePrimary = %+v", v)
	}
	if v, _ := codec.Get(lhello, "primary"); v.Kind != core.KindString || v.Str != leader.wireAddr {
		t.Fatalf("leader hello primary = %+v want %s", v, leader.wireAddr)
	}
	if v, _ := codec.Get(lhello, "me"); v.Kind != core.KindString || v.Str != leader.wireAddr {
		t.Fatalf("leader hello me = %+v", v)
	}
	if v, _ := codec.Get(lhello, "topologyVersion"); v.Kind != core.KindDocument || len(v.Doc) == 0 {
		t.Fatalf("leader hello topologyVersion = %+v", v)
	}

	fconn := dialWire(t, followers[0].wireAddr)
	fhello := fconn.mustCommand(core.Document{
		{Key: "hello", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}, 3*time.Second)
	if v, _ := codec.Get(fhello, "isWritablePrimary"); v.Kind != core.KindBool || v.Bool {
		t.Fatalf("follower hello isWritablePrimary = %+v", v)
	}
	if v, _ := codec.Get(fhello, "secondary"); v.Kind != core.KindBool || !v.Bool {
		t.Fatalf("follower hello secondary = %+v", v)
	}
	if v, _ := codec.Get(fhello, "primary"); v.Kind != core.KindString || v.Str != leader.wireAddr {
		t.Fatalf("follower hello primary = %+v want %s", v, leader.wireAddr)
	}
	if v, _ := codec.Get(fhello, "hosts"); v.Kind != core.KindArray || len(v.Array) != 3 {
		t.Fatalf("follower hello hosts = %+v", v)
	}

	// Leader write via wire replicates to followers (acks + state machine apply).
	lconn = dialWire(t, leader.wireAddr)
	insReply := lconn.mustCommand(core.Document{
		{Key: "insert", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "documents", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
			{Kind: core.KindDocument, Doc: core.Document{
				{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
				{Key: "v", Value: core.Value{Kind: core.KindString, Str: "one"}},
			}},
			{Kind: core.KindDocument, Doc: core.Document{
				{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 2}},
				{Key: "v", Value: core.Value{Kind: core.KindString, Str: "two"}},
			}},
		}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "db"}},
	}, 5*time.Second)
	if !wireOK(t, insReply) {
		t.Fatalf("leader insert failed: %+v", insReply)
	}
	for _, f := range followers {
		doc := waitDocOn(t, f.wireAddr, "db", "orders", 1, 5*time.Second)
		if v, _ := codec.Get(doc, "v"); v.Kind != core.KindString || v.Str != "one" {
			t.Fatalf("replicated doc = %+v", doc)
		}
		waitDocOn(t, f.wireAddr, "db", "orders", 2, 5*time.Second)
	}
	// Oplog commit hook captured the writes on the leader.
	if entries := leader.node.Replica.OplogEntries(); len(entries) < 2 {
		t.Fatalf("oplog hook entries = %d want >= 2", len(entries))
	}

	// Secondary rejects writes with NotPrimary 10107.
	secReply, err := fconn.command(core.Document{
		{Key: "insert", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "documents", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
			{Kind: core.KindDocument, Doc: core.Document{
				{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 99}},
			}},
		}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "db"}},
	}, 3*time.Second)
	if err != nil {
		t.Fatalf("secondary write: %v", err)
	}
	if wireOK(t, secReply) || wireErrCode(secReply) != 10107 {
		t.Fatalf("secondary write reply = %+v want code 10107", secReply)
	}

	// Secondary reads: allowed with secondary read preference; rejected for
	// explicit primary read preference; primary connection succeeds.
	secFind := fconn.mustCommand(core.Document{
		{Key: "find", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
		{Key: "$readPreference", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "mode", Value: core.Value{Kind: core.KindString, Str: "secondary"}},
		}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "db"}},
	}, 3*time.Second)
	if !wireOK(t, secFind) {
		t.Fatalf("secondary read with secondary pref = %+v", secFind)
	}
	primFind, err := fconn.command(core.Document{
		{Key: "find", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
		{Key: "$readPreference", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "mode", Value: core.Value{Kind: core.KindString, Str: "primary"}},
		}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "db"}},
	}, 3*time.Second)
	if err != nil {
		t.Fatalf("secondary primary-pref read: %v", err)
	}
	if wireOK(t, primFind) || wireErrCode(primFind) != 10107 {
		t.Fatalf("secondary primary-pref read = %+v want 10107", primFind)
	}
	fconn.close()

	// Replica admin commands route to the ReplicaSet coordinator.
	statusReply := lconn.mustCommand(core.Document{
		{Key: "replSetGetStatus", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}, 3*time.Second)
	if !wireOK(t, statusReply) {
		t.Fatalf("replSetGetStatus failed: %+v", statusReply)
	}
	if v, _ := codec.Get(statusReply, "set"); v.Kind != core.KindString || v.Str != "rs-test" {
		t.Fatalf("replSetGetStatus set = %+v", v)
	}
	if v, _ := codec.Get(statusReply, "myState"); v.Kind != core.KindInt32 || v.Int32 != 1 {
		t.Fatalf("replSetGetStatus myState = %+v", v)
	}
	if v, _ := codec.Get(statusReply, "members"); v.Kind != core.KindArray || len(v.Array) != 3 {
		t.Fatalf("replSetGetStatus members = %+v", v)
	}
	cfgReply := lconn.mustCommand(core.Document{
		{Key: "replSetGetConfig", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}, 3*time.Second)
	if !wireOK(t, cfgReply) {
		t.Fatalf("replSetGetConfig failed: %+v", cfgReply)
	}
	// Reconfig bumps version and persists metadata.
	var membersArr []core.Value
	for i := 0; i < 3; i++ {
		membersArr = append(membersArr, core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: int32(i + 1)}},
			{Key: "host", Value: core.Value{Kind: core.KindString, Str: wires[i]}},
			{Key: "priority", Value: core.Value{Kind: core.KindDouble, Double: 1}},
		}})
	}
	reconfigReply := lconn.mustCommand(core.Document{
		{Key: "replSetReconfig", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "rs-test"}},
			{Key: "version", Value: core.Value{Kind: core.KindInt64, Int64: 2}},
			{Key: "members", Value: core.Value{Kind: core.KindArray, Array: membersArr}},
		}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}, 3*time.Second)
	if !wireOK(t, reconfigReply) {
		t.Fatalf("replSetReconfig failed: %+v", reconfigReply)
	}
	if cfg := leader.node.Replica.ReplicaSet().Config(); cfg.Version != 2 {
		t.Fatalf("reconfig version = %d want 2", cfg.Version)
	}
	// Cluster metadata is persisted on disk.
	for i, rn := range nodes {
		data, rerr := os.ReadFile(rn.node.Replica.MetadataPath())
		if rerr != nil {
			t.Fatalf("read metadata node %d: %v", i+1, rerr)
		}
		var meta map[string]any
		if jerr := json.Unmarshal(data, &meta); jerr != nil {
			t.Fatalf("decode metadata node %d: %v", i+1, jerr)
		}
		if meta["set"] != "rs-test" {
			t.Fatalf("metadata node %d set = %v", i+1, meta["set"])
		}
	}
	lconn.close()

	// Kill (graceful shutdown) the primary -> remaining nodes elect a new primary.
	leaderAddr := leader.wireAddr
	deadID := leaderID
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := leader.node.Shutdown(shutdownCtx); err != nil {
		shutdownCancel()
		t.Fatalf("leader shutdown: %v", err)
	}
	shutdownCancel()
	// Remove the dead leader from the active list.
	for i, rn := range nodes {
		if rn == leader {
			nodes[i] = nil
		}
	}
	newLeader := waitClusterLeader(t, nodes, deadID, 10*time.Second)
	if newLeader == nil || newLeader.wireAddr == leaderAddr {
		t.Fatal("failover did not elect a new primary")
	}
	// New primary accepts writes and has the replicated data.
	nconn := dialWire(t, newLeader.wireAddr)
	ins2 := nconn.mustCommand(core.Document{
		{Key: "insert", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "documents", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
			{Kind: core.KindDocument, Doc: core.Document{
				{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 3}},
				{Key: "v", Value: core.Value{Kind: core.KindString, Str: "three"}},
			}},
		}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "db"}},
	}, 5*time.Second)
	if !wireOK(t, ins2) {
		t.Fatalf("new primary insert failed: %+v", ins2)
	}
	nconn.close()
	if ok, _ := findDocOn(t, newLeader.wireAddr, "db", "orders", 1); !ok {
		t.Fatal("new primary missing pre-failover doc")
	}
	// Remaining secondary replicates the new write.
	var remainingSecondary *replicaTestNode
	for _, rn := range nodes {
		if rn != nil && rn != newLeader {
			remainingSecondary = rn
		}
	}
	if remainingSecondary == nil {
		t.Fatal("missing remaining secondary")
	}
	waitDocOn(t, remainingSecondary.wireAddr, "db", "orders", 3, 5*time.Second)

	// Hello on secondary advertises the new primary.
	sconn := dialWire(t, remainingSecondary.wireAddr)
	shello := sconn.mustCommand(core.Document{
		{Key: "hello", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}, 3*time.Second)
	sconn.close()
	if v, _ := codec.Get(shello, "primary"); v.Kind != core.KindString || v.Str != newLeader.wireAddr {
		t.Fatalf("secondary hello after failover primary = %+v want %s", v, newLeader.wireAddr)
	}
	if v, _ := codec.Get(shello, "isWritablePrimary"); v.Kind != core.KindBool || v.Bool {
		t.Fatalf("secondary hello isWritablePrimary = %+v", v)
	}

	// Graceful shutdown of the rest.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, rn := range nodes {
		if rn == nil || rn.node == nil {
			continue
		}
		if err := rn.node.Shutdown(ctx); err != nil {
			t.Fatalf("shutdown node %d: %v", rn.node.Replica.NodeID(), err)
		}
	}
}

func TestReplicaSetFlagsAndMetadataParsing(t *testing.T) {
	opts, err := ParseArgs([]string{
		"--data-dir", t.TempDir(),
		"--bind", "127.0.0.1:0",
		"--replset", "rs0",
		"--node-id", "2",
		"--raft-bind", "127.0.0.1:27001",
		"--raft-peers", "1=127.0.0.1:27000,2=127.0.0.1:27001,3=127.0.0.1:27002",
		"--replset-members", "1=127.0.0.1:27100,2=127.0.0.1:27101,3=127.0.0.1:27102",
		"--auth", "disabled",
	}, nil)
	if err != nil {
		t.Fatalf("ParseArgs replset: %v", err)
	}
	if opts.Mode != ModeReplicaSet || opts.ReplSet != "rs0" || opts.NodeID != 2 {
		t.Fatalf("parsed options = mode %v replset %q node %d", opts.Mode, opts.ReplSet, opts.NodeID)
	}
	if opts.RaftBind != "127.0.0.1:27001" || opts.RaftPeers == "" || opts.ReplSetMembers == "" {
		t.Fatalf("raft flags not parsed: %+v", opts)
	}
	if _, err := parseReplicaNodeMap("1=a:1,1=b:2"); err == nil {
		t.Fatal("duplicate node id accepted")
	}
	if _, err := parseReplicaNodeMap("bogus"); err == nil {
		t.Fatal("malformed peer accepted")
	}
	// --mode replset without --replset gives a clear error.
	if _, err := ParseArgs([]string{"--mode", "replset"}, nil); err == nil || !strings.Contains(err.Error(), "replset") {
		t.Fatalf("replset without name error = %v", err)
	}
}

func TestReplicaSetNodeRestartLoadsPersistedMetadata(t *testing.T) {
	dir := t.TempDir()
	wireAddr := fmt.Sprintf("127.0.0.1:%d", freeTCPPort(t))
	raftAddr := fmt.Sprintf("127.0.0.1:%d", freeTCPPort(t))
	peers := fmt.Sprintf("1=%s", raftAddr)
	members := fmt.Sprintf("1=%s", wireAddr)
	opts := replicaTestOptions(t, dir, wireAddr, raftAddr, peers, members, 1)
	opts.ReplSet = "rs-single"

	n1, err := StartNode(opts)
	if err != nil {
		t.Fatalf("first start: %v", err)
	}
	if n1.Replica == nil {
		t.Fatal("missing replica wiring")
	}
	deadline := time.Now().Add(5 * time.Second)
	for !n1.Replica.IsLeader() {
		if time.Now().After(deadline) {
			t.Fatal("single-node replica set did not elect itself leader")
		}
		time.Sleep(20 * time.Millisecond)
	}
	c := dialWire(t, wireAddr)
	ins := c.mustCommand(core.Document{
		{Key: "insert", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "documents", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
			{Kind: core.KindDocument, Doc: core.Document{
				{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
				{Key: "v", Value: core.Value{Kind: core.KindString, Str: "persisted"}},
			}},
		}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "db"}},
	}, 5*time.Second)
	if !wireOK(t, ins) {
		t.Fatalf("insert failed: %+v", ins)
	}
	c.close()
	// Persisted metadata file exists before shutdown.
	if _, statErr := os.Stat(n1.Replica.MetadataPath()); statErr != nil {
		t.Fatalf("metadata file missing: %v", statErr)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := n1.Shutdown(shutdownCtx); err != nil {
		cancel()
		t.Fatalf("shutdown: %v", err)
	}
	cancel()

	// Restart on the same data directory; metadata reload must not re-initiate
	// or reject the set, storage/WAL recovery keeps the committed document.
	n2, err := StartNode(opts)
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = n2.Shutdown(ctx)
	}()
	if n2.Replica == nil {
		t.Fatal("restart missing replica wiring")
	}
	if got := n2.Replica.ReplicaSet().Config().Name; got != "rs-single" {
		t.Fatalf("restarted replica set name = %q", got)
	}
	deadline = time.Now().Add(5 * time.Second)
	for !n2.Replica.IsLeader() {
		if time.Now().After(deadline) {
			t.Fatal("restarted single-node replica set did not become leader")
		}
		time.Sleep(20 * time.Millisecond)
	}
	ok, doc := findDocOn(t, wireAddr, "db", "orders", 1)
	if !ok {
		t.Fatal("persisted document missing after restart")
	}
	if v, _ := codec.Get(doc, "v"); v.Kind != core.KindString || v.Str != "persisted" {
		t.Fatalf("restarted doc = %+v", doc)
	}
	// Metadata is still valid and set name matches.
	data, err := os.ReadFile(n2.Replica.MetadataPath())
	if err != nil {
		t.Fatal(err)
	}
	var meta map[string]any
	if err := json.Unmarshal(data, &meta); err != nil {
		t.Fatal(err)
	}
	if meta["set"] != "rs-single" {
		t.Fatalf("metadata set = %v", meta["set"])
	}
}
