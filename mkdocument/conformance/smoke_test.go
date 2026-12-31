package conformance

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Go driver smoke test (task M5-14).
//
// Run locally:
//
//	MKDOCUMENT_CONFORMANCE=1 go test ./conformance -run TestGoDriverSmoke -v
//
// The test builds ./cmd/mkdocumentd, seeds a SCRAM user, starts mkdocumentd on an
// ephemeral loopback port + temp data dir and drives connect/handshake/CRUD/
// indexes/aggregate/cursor/auth with the pinned Go driver. When
// MKDOCUMENT_CONFORMANCE_URI is set, it connects to that running server instead
// (active auth assertion is skipped unless MKDOCUMENT_CONFORMANCE_USERNAME/PASSWORD
// are provided).

var (
	buildMu   sync.Mutex
	builtBin  string
	buildRoot string
	buildErr  error
)

func repoRoot() string {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "."
	}
	return filepath.Dir(filepath.Dir(file))
}

func ensureMkdocumentdBinary() (string, error) {
	buildMu.Lock()
	defer buildMu.Unlock()
	if builtBin != "" || buildErr != nil {
		return builtBin, buildErr
	}
	if bin := os.Getenv("MKDOCUMENT_BIN"); bin != "" {
		builtBin = bin
		return builtBin, nil
	}
	dir, err := os.MkdirTemp("", "mkdocumentd-conformance-*")
	if err != nil {
		return "", err
	}
	buildRoot = dir
	bin := filepath.Join(dir, "mkdocumentd")
	cmd := exec.Command("go", "build", "-o", bin, "./cmd/mkdocumentd")
	cmd.Dir = repoRoot()
	out, err := cmd.CombinedOutput()
	if err != nil {
		buildErr = fmt.Errorf("build mkdocumentd: %v\n%s", err, out)
		return "", buildErr
	}
	builtBin = bin
	return builtBin, nil
}

type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type serverInstance struct {
	uri     string
	addr    string
	pid     int
	dataDir string
	cmd     *exec.Cmd
	output  *safeBuffer
	managed bool
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func seedUser(t *testing.T, dataDir, username, password string) {
	t.Helper()
	store, err := security.OpenUserStore(filepath.Join(dataDir, "users.json"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateUserWithPassword(username, "admin", password, []string{"root"}); err != nil {
		t.Fatal(err)
	}
}

func startServer(t *testing.T, withAuth bool) *serverInstance {
	t.Helper()
	if uri := strings.TrimSpace(os.Getenv("MKDOCUMENT_CONFORMANCE_URI")); uri != "" {
		host := strings.TrimPrefix(uri, "mongodb://")
		if i := strings.IndexByte(host, '/'); i >= 0 {
			host = host[:i]
		}
		if i := strings.IndexByte(host, '@'); i >= 0 {
			host = host[i+1:]
		}
		if i := strings.Index(host, ","); i >= 0 {
			host = host[:i]
		}
		return &serverInstance{uri: uri, addr: host}
	}
	bin, err := ensureMkdocumentdBinary()
	if err != nil {
		t.Fatal(err)
	}
	dataDir := t.TempDir()
	if withAuth {
		seedUser(t, dataDir, "smoke", "secret")
	}
	port := freePort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	args := []string{"--data-dir", dataDir, "--bind", addr, "--mode", "standalone"}
	if !withAuth {
		args = append(args, "--auth", "disabled")
	}
	cmd := exec.Command(bin, args...)
	cmd.Env = append(filteredEnv(), "MKDOCUMENT_DATA_DIR="+dataDir)
	out := &safeBuffer{}
	cmd.Stdout = out
	cmd.Stderr = out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	srv := &serverInstance{
		uri:     fmt.Sprintf("mongodb://%s/", addr),
		addr:    addr,
		pid:     cmd.Process.Pid,
		dataDir: dataDir,
		cmd:     cmd,
		output:  out,
		managed: true,
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Signal(syscall.SIGTERM)
		}
		done := make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
		if t.Failed() {
			t.Logf("mkdocumentd output:\n%s", out.String())
		}
	})
	// Wait for the wire listener to accept TCP connections.
	deadline := time.Now().Add(15 * time.Second)
	for {
		conn, derr := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if derr == nil {
			_ = conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("mkdocumentd did not start on %s: %v\n%s", addr, derr, out.String())
		}
		if cmd.ProcessState != nil && cmd.ProcessState.Exited() {
			t.Fatalf("mkdocumentd exited early: %s", out.String())
		}
		time.Sleep(25 * time.Millisecond)
	}
	return srv
}

func filteredEnv() []string {
	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "MKDOCUMENT_") && !strings.HasPrefix(kv, "MKDOCUMENT_CONFORMANCE") {
			continue
		}
		env = append(env, kv)
	}
	return env
}

func connectClient(t *testing.T, uri, username, password string) *mongo.Client {
	t.Helper()
	opts := options.Client().ApplyURI(uri).
		SetAppName("mkdocument-conformance").
		SetServerSelectionTimeout(8 * time.Second).
		SetConnectTimeout(5 * time.Second).
		SetDirect(true)
	if username != "" {
		opts.SetAuth(options.Credential{
			Username:      username,
			Password:      password,
			AuthSource:    "admin",
			AuthMechanism: "SCRAM-SHA-256",
		})
	}
	client, err := mongo.Connect(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = client.Disconnect(context.Background())
	})
	return client
}

func TestGoDriverSmoke(t *testing.T) {
	if os.Getenv("MKDOCUMENT_CONFORMANCE") != "1" {
		t.Skip("set MKDOCUMENT_CONFORMANCE=1 to run the Go driver smoke test against live mkdocumentd")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	externalURI := strings.TrimSpace(os.Getenv("MKDOCUMENT_CONFORMANCE_URI"))
	srv := startServer(t, externalURI == "")
	username, password := "smoke", "secret"
	if externalURI != "" {
		username = os.Getenv("MKDOCUMENT_CONFORMANCE_USERNAME")
		password = os.Getenv("MKDOCUMENT_CONFORMANCE_PASSWORD")
	}

	// --- handshake / basic commands (auth) ---
	client := connectClient(t, srv.uri, username, password)
	if err := client.Ping(ctx, nil); err != nil {
		t.Fatalf("ping: %v", err)
	}
	admin := client.Database("admin")
	var hello bson.M
	if err := admin.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		t.Fatalf("hello: %v", err)
	}
	if hello["ok"] != 1.0 || hello["isWritablePrimary"] != true {
		t.Fatalf("hello reply = %v", hello)
	}
	if hello["topologyVersion"] == nil {
		t.Fatalf("hello reply missing topologyVersion: %v", hello)
	}
	var buildInfo bson.M
	if err := admin.RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&buildInfo); err != nil {
		t.Fatalf("buildInfo: %v", err)
	}
	if buildInfo["version"] == nil || buildInfo["versionArray"] == nil {
		t.Fatalf("buildInfo reply = %v", buildInfo)
	}
	var params bson.M
	if err := admin.RunCommand(ctx, bson.D{
		{Key: "getParameter", Value: 1},
		{Key: "featureCompatibilityVersion", Value: 1},
		{Key: "maxSessions", Value: 1},
		{Key: "logicalSessionRefreshMillis", Value: 1},
	}).Decode(&params); err != nil {
		t.Fatalf("getParameter: %v", err)
	}
	if params["maxSessions"] == nil || params["featureCompatibilityVersion"] == nil {
		t.Fatalf("getParameter reply = %v", params)
	}
	var status bson.M
	if err := admin.RunCommand(ctx, bson.D{{Key: "serverStatus", Value: 1}}).Decode(&status); err != nil {
		t.Fatalf("serverStatus: %v", err)
	}
	if status["ok"] != 1.0 {
		t.Fatalf("serverStatus reply = %v", status)
	}

	// --- authentication is required when a user exists ---
	if externalURI == "" || username != "" {
		unauth := connectClient(t, srv.uri, "", "")
		db := unauth.Database("conformance_auth")
		_, err := db.Collection("denied").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}})
		if err == nil {
			t.Fatal("unauthenticated insert succeeded on auth-enabled server")
		}
		var cmdErr mongo.CommandError
		if errors.As(err, &cmdErr) && cmdErr.Code != 18 && cmdErr.Code != 13 {
			t.Fatalf("unauthenticated error code = %d (%v)", cmdErr.Code, err)
		}
	}

	// --- CRUD + cursor + aggregate + indexes ---
	db := client.Database("conformance")
	coll := db.Collection("orders")
	if err := coll.Drop(ctx); err != nil {
		// NamespaceNotFound is fine on a fresh server.
		t.Logf("drop pre-existing collection: %v", err)
	}
	const totalDocs = 120
	docs := make([]any, 0, totalDocs)
	for i := 0; i < totalDocs; i++ {
		docs = append(docs, bson.D{
			{Key: "_id", Value: i},
			{Key: "sku", Value: fmt.Sprintf("SKU-%04d", i)},
			{Key: "status", Value: fmt.Sprintf("s%d", i%5)},
			{Key: "group", Value: i % 5},
			{Key: "total", Value: i * 3},
		})
	}
	if _, err := coll.InsertMany(ctx, docs); err != nil {
		t.Fatalf("insertMany: %v", err)
	}
	var one bson.M
	if err := coll.FindOne(ctx, bson.D{{Key: "_id", Value: 7}}).Decode(&one); err != nil {
		t.Fatalf("findOne: %v", err)
	}
	if one["sku"] != "SKU-0007" || one["total"] != int32(21) && one["total"] != int64(21) && one["total"] != 21.0 {
		t.Fatalf("findOne doc = %v", one)
	}
	if _, err := coll.UpdateOne(ctx, bson.D{{Key: "_id", Value: 7}}, bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "shipped"}}}}); err != nil {
		t.Fatalf("updateOne: %v", err)
	}
	if _, err := coll.DeleteOne(ctx, bson.D{{Key: "_id", Value: 8}}); err != nil {
		t.Fatalf("deleteOne: %v", err)
	}
	count, err := coll.CountDocuments(ctx, bson.D{})
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != totalDocs-1 {
		t.Fatalf("count = %d want %d", count, totalDocs-1)
	}

	// Cursor iteration across batches exercises getMore.
	cur, err := coll.Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetBatchSize(50))
	if err != nil {
		t.Fatalf("find: %v", err)
	}
	defer func() { _ = cur.Close(ctx) }()
	if cur.ID() == 0 {
		t.Fatalf("cursor id = 0; expected server-side cursor for 249 docs with batchSize 50")
	}
	seen := 0
	prevID := int64(-1)
	for cur.Next(ctx) {
		var doc bson.M
		if err := cur.Decode(&doc); err != nil {
			t.Fatalf("cursor decode: %v", err)
		}
		id, _ := doc["_id"].(int32)
		if int(id) <= int(prevID) {
			t.Fatalf("cursor not sorted: _id %d after %d", id, prevID)
		}
		prevID = int64(id)
		seen++
	}
	if err := cur.Err(); err != nil {
		t.Fatalf("cursor error: %v", err)
	}
	if seen != totalDocs-1 {
		t.Fatalf("cursor returned %d docs want %d", seen, totalDocs-1)
	}

	// Aggregation: group/count/sum/sort.
	aggCur, err := coll.Aggregate(ctx, bson.A{
		bson.D{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: "$status"},
			{Key: "n", Value: bson.D{{Key: "$sum", Value: 1}}},
			{Key: "total", Value: bson.D{{Key: "$sum", Value: "$total"}}},
		}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}}}},
	})
	if err != nil {
		t.Fatalf("aggregate: %v", err)
	}
	var aggRows []bson.M
	if err := aggCur.All(ctx, &aggRows); err != nil {
		t.Fatalf("aggregate decode: %v", err)
	}
	if len(aggRows) != 6 {
		t.Fatalf("aggregate rows = %d want 6: %v", len(aggRows), aggRows)
	}
	var sumN, sumTotal int64
	for _, row := range aggRows {
		switch v := row["n"].(type) {
		case int32:
			sumN += int64(v)
		case int64:
			sumN += v
		case float64:
			sumN += int64(v)
		}
		switch v := row["total"].(type) {
		case int32:
			sumTotal += int64(v)
		case int64:
			sumTotal += v
		case float64:
			sumTotal += int64(v)
		}
	}
	wantTotal := int64(0)
	for i := 0; i < totalDocs; i++ {
		if i == 8 {
			continue
		}
		wantTotal += int64(i * 3)
	}
	if sumN != int64(totalDocs-1) || sumTotal != wantTotal {
		t.Fatalf("aggregate sums = (%d,%d) want (%d,%d)", sumN, sumTotal, totalDocs-1, wantTotal)
	}

	// Indexes: create/list/drop and unique enforcement.
	idxName, err := coll.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "sku", Value: 1}},
		Options: options.Index().SetName("sku_1").SetUnique(true),
	})
	if err != nil {
		t.Fatalf("create index: %v", err)
	}
	if idxName != "sku_1" {
		t.Fatalf("created index name = %q", idxName)
	}
	idxCur, err := coll.Indexes().List(ctx)
	if err != nil {
		t.Fatalf("list indexes: %v", err)
	}
	var idxDocs []bson.M
	if err := idxCur.All(ctx, &idxDocs); err != nil {
		t.Fatalf("list indexes decode: %v", err)
	}
	foundIdx := false
	for _, ix := range idxDocs {
		if ix["name"] == "sku_1" {
			foundIdx = true
		}
	}
	if !foundIdx {
		t.Fatalf("listIndexes missing sku_1: %v", idxDocs)
	}
	// Duplicate sku must be rejected by the unique index.
	_, dupErr := coll.InsertOne(ctx, bson.D{
		{Key: "_id", Value: 9999},
		{Key: "sku", Value: "SKU-0007"},
		{Key: "status", Value: "dup"},
	})
	if dupErr == nil {
		t.Fatal("duplicate unique key insert succeeded")
	}
	var dupCmdErr mongo.CommandError
	if errors.As(dupErr, &dupCmdErr) && dupCmdErr.Code != 11000 {
		t.Logf("duplicate insert error code = %d: %v", dupCmdErr.Code, dupErr)
	}
	if err := coll.Indexes().DropOne(ctx, "sku_1"); err != nil {
		t.Fatalf("drop index: %v", err)
	}
	if err := coll.Drop(ctx); err != nil {
		t.Fatalf("drop collection: %v", err)
	}
}
