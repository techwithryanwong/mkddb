package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/protocol"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

func testNodeOptions(t *testing.T) Options {
	t.Helper()
	opts := DefaultOptions()
	opts.Config.DataDir = t.TempDir()
	opts.Config.Listen = []string{"127.0.0.1:0"}
	return opts
}

func startTestNode(t *testing.T, mutate func(*Options)) *Node {
	t.Helper()
	opts := testNodeOptions(t)
	if mutate != nil {
		mutate(&opts)
	}
	n, err := StartNode(opts)
	if err != nil {
		t.Fatalf("StartNode: %v", err)
	}
	return n
}

func stopTestNode(t *testing.T, n *Node) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := n.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

func testSendCommand(t *testing.T, conn net.Conn, reqID int32, doc core.Document) core.Document {
	t.Helper()
	body, err := codec.EncodeBSON(doc)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := protocol.EncodeWire(protocol.WireMessage{
		Header: protocol.WireHeader{RequestID: reqID, OpCode: protocol.OpMsg},
		Msg:    &protocol.WireMsg{Body: protocol.WireDoc(body)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(raw); err != nil {
		t.Fatalf("write wire command: %v", err)
	}
	msg, err := protocol.ReadWire(conn)
	if err != nil {
		t.Fatalf("read wire reply: %v", err)
	}
	var replyBody []byte
	switch msg.Header.OpCode {
	case protocol.OpMsg:
		replyBody = msg.Msg.Body
	case protocol.OpReply:
		if len(msg.Reply.Documents) == 0 {
			t.Fatal("empty OP_REPLY")
		}
		replyBody = msg.Reply.Documents[0]
	default:
		t.Fatalf("unexpected reply opcode %d", msg.Header.OpCode)
	}
	reply, err := codec.DecodeBSON(replyBody)
	if err != nil {
		t.Fatalf("decode reply BSON: %v", err)
	}
	return reply
}

func replyOK(t *testing.T, reply core.Document) float64 {
	t.Helper()
	v, ok := testDocGet(reply, "ok")
	if !ok {
		t.Fatalf("reply missing ok: %v", reply)
	}
	switch v.Kind {
	case core.KindDouble:
		return v.Double
	case core.KindInt32:
		return float64(v.Int32)
	case core.KindInt64:
		return float64(v.Int64)
	default:
		t.Fatalf("unexpected ok type: %+v", v)
		return 0
	}
}

func TestBootstrapGOMEMLIMITComputationTable(t *testing.T) {
	const mib = int64(1 << 20)
	const gib = int64(1 << 30)
	cases := []struct {
		name   string
		cgroup int64
		budget int64
		want   int64
	}{
		{"none", 0, 0, 0},
		{"budget only small", 0, 100 * mib, 164 * mib},
		{"budget default 512MiB", 0, 512 * mib, 640 * mib},
		{"budget 1GiB", 0, 1024 * mib, 1280 * mib},
		{"cgroup 1GiB wins over budget", gib, 512 * mib, 912680550},
		{"cgroup 512MiB", 512 * mib, 1024 * mib, 456340275},
		{"cgroup 2GiB", 2 * gib, 0, 1825361100},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ComputeGOMEMLIMIT(tc.cgroup, tc.budget); got != tc.want {
				t.Fatalf("ComputeGOMEMLIMIT(%d,%d) = %d, want %d", tc.cgroup, tc.budget, got, tc.want)
			}
		})
	}
	if got := ComputeGOMEMLIMIT(0, math.MaxInt64); got != math.MaxInt64 {
		t.Fatalf("overflow fallback = %d, want MaxInt64", got)
	}

	// cgroup v2 file parsing.
	v2 := t.TempDir()
	if err := os.WriteFile(filepath.Join(v2, "memory.max"), []byte("1073741824\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := ReadCgroupMemoryLimitFrom(v2); got != 1073741824 {
		t.Fatalf("v2 limit = %d", got)
	}
	// memory.max="max" means unlimited (0), even if v1 file also present.
	if err := os.WriteFile(filepath.Join(v2, "memory.max"), []byte("max\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(v2, "memory"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(v2, "memory", "memory.limit_in_bytes"), []byte("536870912"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := ReadCgroupMemoryLimitFrom(v2); got != 0 {
		t.Fatalf("v2 unlimited should return 0, got %d", got)
	}
	// v1-only directory parses limit_in_bytes; huge sentinel means unlimited.
	v1 := t.TempDir()
	if err := os.MkdirAll(filepath.Join(v1, "memory"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(v1, "memory", "memory.limit_in_bytes"), []byte("536870912"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := ReadCgroupMemoryLimitFrom(v1); got != 536870912 {
		t.Fatalf("v1 limit = %d", got)
	}
	if err := os.WriteFile(filepath.Join(v1, "memory", "memory.limit_in_bytes"), []byte("9223372036854771712"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := ReadCgroupMemoryLimitFrom(v1); got != 0 {
		t.Fatalf("v1 unlimited sentinel = %d, want 0", got)
	}
	if got := ReadCgroupMemoryLimitFrom(t.TempDir()); got != 0 {
		t.Fatalf("missing cgroup files = %d, want 0", got)
	}
}

func TestBootstrapStartShutdownWireAndRestartRecovery(t *testing.T) {
	opts := testNodeOptions(t)
	dataDir := opts.Config.DataDir
	n, err := StartNode(opts)
	if err != nil {
		t.Fatalf("StartNode: %v", err)
	}
	if len(n.Addrs()) != 1 || n.Addr() == nil {
		t.Fatalf("listener addresses = %v", n.Addrs())
	}
	addr := n.Addr().String()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	// Handshake served locally by the protocol layer.
	hello := testSendCommand(t, conn, 1, core.Document{
		{Key: "hello", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	})
	if replyOK(t, hello) != 1 {
		t.Fatalf("hello reply = %v", hello)
	}
	if v, ok := testDocGet(hello, "isWritablePrimary"); !ok || v.Kind != core.KindBool || !v.Bool {
		t.Fatalf("hello isWritablePrimary = %+v ok=%v", v, ok)
	}
	// Insert through the wire, then read it back through the wire.
	row := core.Document{
		{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "u1"}},
		{Key: "name", Value: core.Value{Kind: core.KindString, Str: "Alice"}},
	}
	insertReply := testSendCommand(t, conn, 2, core.Document{
		{Key: "insert", Value: core.Value{Kind: core.KindString, Str: "users"}},
		{Key: "documents", Value: core.Value{Kind: core.KindArray, Array: []core.Value{{Kind: core.KindDocument, Doc: row}}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "app"}},
	})
	if replyOK(t, insertReply) != 1 {
		t.Fatalf("insert reply = %v", insertReply)
	}
	findReply := testSendCommand(t, conn, 3, core.Document{
		{Key: "find", Value: core.Value{Kind: core.KindString, Str: "users"}},
		{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "app"}},
	})
	if replyOK(t, findReply) != 1 {
		t.Fatalf("find reply = %v", findReply)
	}
	curVal, _ := testDocGet(findReply, "cursor")
	batchVal, ok := testDocGet(curVal.Doc, "firstBatch")
	if !ok || batchVal.Kind != core.KindArray || len(batchVal.Array) != 1 {
		t.Fatalf("find firstBatch = %+v ok=%v", batchVal, ok)
	}
	if idVal, _ := testDocGet(batchVal.Array[0].Doc, "_id"); idVal.Str != "u1" {
		t.Fatalf("find returned _id = %+v", idVal)
	}
	_ = conn.Close()

	stopTestNode(t, n)
	// After shutdown the port is closed and the data-dir lock is released.
	if c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err == nil {
		_ = c.Close()
		t.Fatal("listener still accepting after shutdown")
	}

	// Restart on the same data dir (ephemeral port) and verify committed data.
	opts2 := opts
	opts2.Config.Listen = []string{"127.0.0.1:0"}
	opts2.validated = true
	n2, err := StartNode(opts2)
	if err != nil {
		t.Fatalf("restart StartNode: %v", err)
	}
	defer stopTestNode(t, n2)
	conn2, err := net.DialTimeout("tcp", n2.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial restarted node: %v", err)
	}
	defer conn2.Close()
	find2 := testSendCommand(t, conn2, 1, core.Document{
		{Key: "find", Value: core.Value{Kind: core.KindString, Str: "users"}},
		{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "app"}},
	})
	if replyOK(t, find2) != 1 {
		t.Fatalf("find after restart reply = %v", find2)
	}
	cur2, _ := testDocGet(find2, "cursor")
	batch2, _ := testDocGet(cur2.Doc, "firstBatch")
	if len(batch2.Array) != 1 || batch2.Array[0].Doc[0].Value.Str != "u1" {
		t.Fatalf("data not recovered after restart: %+v", batch2)
	}
	_ = dataDir
}

func TestBootstrapDataDirLockConflict(t *testing.T) {
	opts := testNodeOptions(t)
	n1, err := StartNode(opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := StartNode(opts); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("second node on same data dir err = %v, want KindConflict", err)
	} else if ce, ok := core.AsError(err); !ok || ce.Details["reason"] != "data_dir_locked" {
		t.Fatalf("lock error details = %v", err)
	}
	stopTestNode(t, n1)
	n2, err := StartNode(opts)
	if err != nil {
		t.Fatalf("restart after lock release: %v", err)
	}
	stopTestNode(t, n2)
}

func TestBootstrapNonLoopbackSecureDefaultsAndUnimplementedModes(t *testing.T) {
	// Non-loopback without TLS/auth is rejected before binding.
	opts := testNodeOptions(t)
	opts.Config.Listen = []string{"0.0.0.0:0"}
	if _, err := StartNode(opts); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("non-loopback without TLS err = %v, want validation", err)
	}
	// Non-loopback with TLS but no admin user is rejected by secure-default
	// policy (M5-15 first-admin requirement), and the data lock is released.
	certPEM, keyPEM, err := security.GenerateSelfSignedCert("localhost", []string{"localhost"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	tlsOpts := DefaultOptions()
	tlsOpts.Config.DataDir = dir
	tlsOpts.Config.Listen = []string{"0.0.0.0:0"}
	tlsOpts.TLSCert = certPath
	tlsOpts.TLSKey = keyPath
	if _, err := StartNode(tlsOpts); !core.IsKind(err, core.KindValidation) || !strings.Contains(err.Error(), "admin") {
		t.Fatalf("non-loopback TLS without admin err = %v, want admin validation", err)
	}
	// Lock was released by the failed start: a loopback node can use the dir.
	loopOpts := tlsOpts
	loopOpts.Config.Listen = []string{"127.0.0.1:0"}
	loopOpts.TLSCert, loopOpts.TLSKey = "", ""
	n, err := StartNode(loopOpts)
	if err != nil {
		t.Fatalf("StartNode after failed non-loopback start: %v", err)
	}
	stopTestNode(t, n)

	// Explicit --insecure-allow-remote override starts with a warning and audit
	// record.
	insecureOpts := testNodeOptions(t)
	insecureOpts.Config.Listen = []string{"0.0.0.0:0"}
	insecureOpts.InsecureAllowRemote = true
	nInsecure, err := StartNode(insecureOpts)
	if err != nil {
		t.Fatalf("insecure remote StartNode: %v", err)
	}
	foundWarn := false
	for _, w := range nInsecure.Warnings {
		if strings.Contains(w, "insecure") {
			foundWarn = true
		}
	}
	if !foundWarn {
		t.Fatalf("insecure override warning missing: %v", nInsecure.Warnings)
	}
	if nInsecure.Audit == nil || len(nInsecure.Audit.Entries()) == 0 {
		t.Fatalf("insecure override not recorded in audit log")
	}
	stopTestNode(t, nInsecure)

	// Unknown cluster modes return a clear unsupported error. Sharded modes
	// dispatch to their runtime wiring (M9-06); replica-set mode requires
	// --replset.
	unknownMode := NodeMode(250)
	mopt := testNodeOptions(t)
	mopt.Mode = unknownMode
	if _, err := StartNode(mopt); !core.IsKind(err, core.KindUnsupported) || !strings.Contains(err.Error(), "unknown server mode") {
		t.Fatalf("unknown mode err = %v, want unsupported mode error", err)
	}
	shardOpts := testNodeOptions(t)
	shardOpts.Mode = ModeShard
	shardOpts.NodeID = 1
	shardOpts.ShardID = 1
	shardNode, err := StartNode(shardOpts)
	if err != nil {
		t.Fatalf("shard mode start: %v", err)
	}
	if shardNode.Shard == nil || shardNode.Shard.ChunkManager() == nil {
		t.Fatal("shard mode missing shard node wiring")
	}
	stopTestNode(t, shardNode)
	routerOpts := testNodeOptions(t)
	routerOpts.Mode = ModeRouter
	if _, err := StartNode(routerOpts); err == nil || !strings.Contains(err.Error(), "--shard-hosts or --join") {
		t.Fatalf("router mode without hosts err = %v, want join/bootstrap requirement", err)
	}
	replOpts := testNodeOptions(t)
	replOpts.Mode = ModeReplicaSet
	if _, err := StartNode(replOpts); err == nil || !strings.Contains(err.Error(), "--replset") {
		t.Fatalf("replset mode without --replset err = %v, want --replset requirement", err)
	}
}

func TestBootstrapTLSListenerAndReload(t *testing.T) {
	certPEM, keyPEM, err := security.GenerateSelfSignedCert("localhost", []string{"localhost"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	opts := testNodeOptions(t)
	opts.TLSCert = certPath
	opts.TLSKey = keyPath
	n, err := StartNode(opts)
	if err != nil {
		t.Fatalf("StartNode TLS: %v", err)
	}
	defer stopTestNode(t, n)
	if n.reloader == nil {
		t.Fatal("TLS reloader not configured")
	}
	before := n.reloader.ReloadCount()
	conn, err := tls.Dial("tcp", n.Addr().String(), &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13})
	if err != nil {
		t.Fatalf("TLS dial: %v", err)
	}
	hello := testSendCommand(t, conn, 1, core.Document{
		{Key: "hello", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	})
	if replyOK(t, hello) != 1 {
		t.Fatalf("TLS hello reply = %v", hello)
	}
	_ = conn.Close()
	// SIGHUP path reloads certificates.
	if err := n.Reload(); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if n.reloader.ReloadCount() <= before {
		t.Fatalf("certificate reload count did not increase: %d <= %d", n.reloader.ReloadCount(), before)
	}
}

func TestBootstrapWALRecoveryReplaysCommittedRecord(t *testing.T) {
	dir := t.TempDir()
	cfg := core.DefaultConfig()
	cfg.DataDir = dir
	cfg.Listen = []string{"127.0.0.1:0"}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	catalog, err := doc.OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.CreateCollection("app", "docs", doc.DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}
	entries := catalog.Collections()
	if len(entries) != 1 {
		t.Fatalf("catalog entries = %+v", entries)
	}
	collID := entries[0].ID
	disk, err := storage.OpenDiskEngine(cfg)
	if err != nil {
		t.Fatal(err)
	}
	w, err := wal.Open(dir, wal.Options{SegmentBytes: cfg.WALSegmentBytes})
	if err != nil {
		t.Fatal(err)
	}
	row := core.Document{
		{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "wal-row"}},
		{Key: "v", Value: core.Value{Kind: core.KindInt32, Int32: 42}},
	}
	raw, err := codec.EncodeBSON(row)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Append(&wal.Record{
		CollectionID: core.CollectionID(collID),
		Type:         wal.RecInsert,
		Payload:      wal.EncodeInsertPayload(wal.InsertPayload{DocID: 7, Version: 1, Data: raw}),
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen with the bootstrap WAL recovery hook: committed WAL record must
	// reappear in the doc store even though it was never flushed to pages.
	catalog2, err := doc.OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	disk2, err := storage.OpenDiskEngineWithOptions(cfg, storage.DiskEngineOptions{
		WALRecovery: storage.WALRecoveryFunc(func(engine *storage.DiskEngine) error {
			rep, rerr := restoreWAL(engine, catalog2, dir)
			if rerr != nil {
				return rerr
			}
			if rep.ReplayedRecords == 0 {
				return nil
			}
			return nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer disk2.Close()
	rec, found, err := disk2.GetDoc("app.docs", 7, storage.SnapshotTS(math.MaxUint64))
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("WAL-replayed document not found after reopen")
	}
	got, err := codec.DecodeBSON(rec.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if idVal, ok := testDocGet(got, "_id"); !ok || idVal.Str != "wal-row" {
		t.Fatalf("replayed doc = %v", got)
	}
	if vVal, ok := testDocGet(got, "v"); !ok || vVal.Int32 != 42 {
		t.Fatalf("replayed value = %+v", vVal)
	}
	_ = bytes.Equal
}
