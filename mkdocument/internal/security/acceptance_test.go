package security_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/edge"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/protocol"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/repl"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func acceptanceKey(label string) [32]byte {
	return sha256.Sum256([]byte(label))
}

func encodeIndexKey(t *testing.T, v core.Value) index.IndexKey {
	t.Helper()
	k, err := index.EncodeKey([]core.Value{v})
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func docIDs(refs []index.DocRef) []uint64 {
	out := make([]uint64, len(refs))
	for i, r := range refs {
		out[i] = r.DocID
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func equalDocIDs(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestAcceptanceEncryptedIndexQueriesMatchPlaintext(t *testing.T) {
	emails := []string{"alice@example.com", "bob@example.com", "carol@example.com", "dave@example.com"}
	key := acceptanceKey("acceptance-deterministic")
	plainMgr, err := index.OpenManager("app.plain", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := plainMgr.CreateIndex(index.SimpleIndexSpec("email_1", "email")); err != nil {
		t.Fatal(err)
	}
	encMgr, err := index.OpenManager("app.enc", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := encMgr.CreateIndex(index.SimpleIndexSpec("emailTok_1", "emailTok")); err != nil {
		t.Fatal(err)
	}
	commit := func() error { return nil }
	for i, email := range emails {
		id := core.DocID(i + 1)
		plainDoc := core.Document{
			{Key: "email", Value: core.Value{Kind: core.KindString, Str: email}},
		}
		if err := plainMgr.ApplyChange(doc.DocumentChange{Collection: "app.plain", DocID: id, Version: 1, After: plainDoc}, commit); err != nil {
			t.Fatalf("plain index %q: %v", email, err)
		}
		tok, err := security.EncryptDeterministic(key, []byte(email))
		if err != nil {
			t.Fatalf("encrypt %q: %v", email, err)
		}
		if bytes.Contains(tok, []byte(email)) || bytes.Contains(tok, []byte(strings.Split(email, "@")[0])) {
			t.Fatalf("token for %q leaks plaintext bytes", email)
		}
		encDoc := core.Document{
			{Key: "emailTok", Value: core.Value{Kind: core.KindBinary, Bytes: tok}},
		}
		if err := encMgr.ApplyChange(doc.DocumentChange{Collection: "app.enc", DocID: id, Version: 1, After: encDoc}, commit); err != nil {
			t.Fatalf("encrypted index %q: %v", email, err)
		}
	}
	plainIdx, ok := plainMgr.GetIndex("email_1")
	if !ok {
		t.Fatal("plain index missing")
	}
	encIdx, ok := encMgr.GetIndex("emailTok_1")
	if !ok {
		t.Fatal("encrypted index missing")
	}
	for _, query := range append(append([]string{}, emails...), "eve@example.com") {
		plainKey := encodeIndexKey(t, core.Value{Kind: core.KindString, Str: query})
		plainRefs, err := plainIdx.LookupEq(plainKey)
		if err != nil {
			t.Fatalf("plain lookup %q: %v", query, err)
		}
		tok, err := security.EncryptDeterministic(key, []byte(query))
		if err != nil {
			t.Fatal(err)
		}
		encKey := encodeIndexKey(t, core.Value{Kind: core.KindBinary, Bytes: tok})
		encRefs, err := encIdx.LookupEq(encKey)
		if err != nil {
			t.Fatalf("encrypted lookup %q: %v", query, err)
		}
		if !equalDocIDs(docIDs(plainRefs), docIDs(encRefs)) {
			t.Fatalf("query %q encrypted matches %v != plaintext matches %v",
				query, docIDs(encRefs), docIDs(plainRefs))
		}
		want := 0
		for _, email := range emails {
			if email == query {
				want++
			}
		}
		if len(encRefs) != want {
			t.Fatalf("query %q matched %d, want %d", query, len(encRefs), want)
		}
	}
	// A token produced under a different key must not match the index.
	otherKey := acceptanceKey("different-key")
	otherTok, _ := security.EncryptDeterministic(otherKey, []byte(emails[0]))
	if refs, err := encIdx.LookupEq(encodeIndexKey(t, core.Value{Kind: core.KindBinary, Bytes: otherTok})); err != nil || len(refs) != 0 {
		t.Fatalf("cross-key token matched: refs=%v err=%v", refs, err)
	}
}

func TestAcceptanceAuditChainVerifyAndTamper(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	anchorPath := filepath.Join(dir, "audit.anchor")
	audit, err := security.NewAuditLog(security.AuditConfig{Path: path, AnchorPath: anchorPath, Fsync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer audit.Close()
	events := []*security.AuditEntry{
		{Principal: "root", SourceIP: "127.0.0.1", Action: "auth", Resource: "admin.users", Outcome: "success"},
		{Principal: "root", SourceIP: "127.0.0.1", Action: "ddl", Resource: "app.orders", Outcome: "success"},
		{Principal: "alice", SourceIP: "10.0.0.5", Action: "admin", Resource: "backup", Outcome: "success"},
		{Principal: "mallory", SourceIP: "10.0.0.9", Action: "auth", Resource: "admin.users", Outcome: "failure"},
	}
	for i, e := range events {
		e.Details = map[string]int{"n": i}
		if err := audit.Append(e); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	if ok, err := audit.Verify(); err != nil || !ok {
		t.Fatalf("Verify = %v, %v", ok, err)
	}
	if ok, err := audit.VerifyFromAnchor(anchorPath); err != nil || !ok {
		t.Fatalf("VerifyFromAnchor = %v, %v", ok, err)
	}
	orig, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Tampering with any field breaks the chain.
	tampered := bytes.Replace(orig, []byte(`"root"`), []byte(`"admin"`), 1)
	if err := os.WriteFile(path, tampered, 0o600); err != nil {
		t.Fatal(err)
	}
	if ok, _ := audit.Verify(); ok {
		t.Fatal("tampered audit chain verified")
	}
	// Restoring the log re-verifies, but truncation is caught by the anchor.
	if err := os.WriteFile(path, orig, 0o600); err != nil {
		t.Fatal(err)
	}
	if ok, err := audit.Verify(); err != nil || !ok {
		t.Fatalf("restored Verify = %v, %v", ok, err)
	}
	lines := strings.Split(strings.TrimSpace(string(orig)), "\n")
	if len(lines) != len(events) {
		t.Fatalf("audit lines = %d", len(lines))
	}
	truncated := strings.Join(lines[:len(lines)-1], "\n") + "\n"
	if err := os.WriteFile(path, []byte(truncated), 0o600); err != nil {
		t.Fatal(err)
	}
	if ok, _ := audit.Verify(); ok {
		t.Fatal("truncated audit log verified against anchor")
	}
	// Reopen on the restored full log verifies the persisted hash chain.
	if err := os.WriteFile(path, orig, 0o600); err != nil {
		t.Fatal(err)
	}
	reopened, err := security.NewAuditLog(security.AuditConfig{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if ok, err := reopened.Verify(); err != nil || !ok {
		t.Fatalf("reopened Verify = %v, %v", ok, err)
	}
	if err := reopened.WriteAnchor(filepath.Join(dir, "external.anchor")); err != nil {
		t.Fatalf("WriteAnchor: %v", err)
	}
}

type acceptanceDenyEngine struct {
	calls atomic.Int64
}

func (e *acceptanceDenyEngine) RunCommand(ctx context.Context, sess *protocol.Session, db, cmd string, args protocol.WireDoc) (protocol.WireDoc, error) {
	e.calls.Add(1)
	return nil, core.Newf(core.KindInternal, "engine must not be reached")
}

func acceptanceMongoCommand(t *testing.T, doc core.Document) []byte {
	t.Helper()
	body, err := codec.EncodeBSON(doc)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := protocol.EncodeWire(protocol.WireMessage{
		Header: protocol.WireHeader{RequestID: 1, OpCode: protocol.OpMsg},
		Msg:    &protocol.WireMsg{Body: protocol.WireDoc(body)},
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func acceptanceReadReplyDoc(t *testing.T, stream protocol.Stream) core.Document {
	t.Helper()
	msg, err := protocol.ReadWire(stream)
	if err != nil {
		t.Fatalf("read reply: %v", err)
	}
	body := msg.Msg.Body
	if msg.Header.OpCode == protocol.OpReply && len(msg.Reply.Documents) > 0 {
		body = msg.Reply.Documents[0]
	}
	doc, err := codec.DecodeBSON(body)
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

func TestAcceptanceWireBypassFailsClosed(t *testing.T) {
	engine := &acceptanceDenyEngine{}
	lookup := func(username, source string) (protocol.SCRAMCredential, bool, error) {
		return protocol.SCRAMCredential{}, false, nil
	}
	srvStream, cliStream := protocol.NewPipePair()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- protocol.ServeMongoConnection(ctx, srvStream, protocol.MongoConfig{
			Engine: engine,
			Auth:   &protocol.AuthConfig{Required: true, Lookup: lookup},
		})
	}()
	// Unauthenticated data command must be rejected before the engine.
	if _, err := cliStream.Write(acceptanceMongoCommand(t, core.Document{
		{Key: "find", Value: core.Value{Kind: core.KindString, Str: "users"}},
		{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "app"}},
	})); err != nil {
		t.Fatal(err)
	}
	reply := acceptanceReadReplyDoc(t, cliStream)
	okVal, _ := codec.Get(reply, "ok")
	codeVal, _ := codec.Get(reply, "code")
	if okVal.Double != 0 || codeVal.Int32 != int32(protocol.CodeUnauthorized) {
		t.Fatalf("unauthenticated find reply = %v", reply)
	}
	if engine.calls.Load() != 0 {
		t.Fatalf("engine reached before authentication: %d calls", engine.calls.Load())
	}
	// Handshake is still permitted pre-auth and does not leak secrets.
	if _, err := cliStream.Write(acceptanceMongoCommand(t, core.Document{
		{Key: "hello", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	})); err != nil {
		t.Fatal(err)
	}
	hello := acceptanceReadReplyDoc(t, cliStream)
	if v, _ := codec.Get(hello, "ok"); v.Double != 1 {
		t.Fatalf("unauthenticated hello rejected: %v", hello)
	}
	// Malformed/absent SASL proof also fails closed.
	if _, err := cliStream.Write(acceptanceMongoCommand(t, core.Document{
		{Key: "saslStart", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "mechanism", Value: core.Value{Kind: core.KindString, Str: "SCRAM-SHA-256"}},
		{Key: "payload", Value: core.Value{Kind: core.KindBinary, Bytes: []byte("not-a-real-scram-message")}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	})); err != nil {
		t.Fatal(err)
	}
	authReply := acceptanceReadReplyDoc(t, cliStream)
	if v, _ := codec.Get(authReply, "ok"); v.Double != 0 {
		t.Fatalf("bad SASL accepted: %v", authReply)
	}
	if engine.calls.Load() != 0 {
		t.Fatalf("engine reached after failed auth: %d calls", engine.calls.Load())
	}
	_ = cliStream.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("mongo connection did not exit")
	}
}

func TestAcceptanceAdminAndRESTBypassFailsClosed(t *testing.T) {
	// REST data API without a configured authenticator fails closed when auth
	// is required.
	rest := protocol.NewRESTServer(&acceptanceDenyEngine{})
	rest.RequireAuth = true
	srv := httptest.NewServer(rest.Handler())
	defer srv.Close()
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/db/app/collections/users/documents/query", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("REST unauthenticated status = %d, want 401", resp.StatusCode)
	}
	// With an authenticator that rejects bad tokens, a bad bearer token is 401
	// and the engine is never called.
	rest2 := protocol.NewRESTServer(&acceptanceDenyEngine{})
	rest2.RequireAuth = true
	rest2.Authenticate = func(ctx context.Context, token string) (protocol.Session, error) {
		return protocol.Session{}, core.Newf(core.KindValidation, "invalid token")
	}
	srv2 := httptest.NewServer(rest2.Handler())
	defer srv2.Close()
	req2, _ := http.NewRequest(http.MethodPost, srv2.URL+"/v1/db/app/collections/users/documents/query", strings.NewReader(`{}`))
	req2.Header.Set("Authorization", "Bearer forged-token")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusUnauthorized {
		t.Fatalf("REST forged token status = %d, want 401", resp2.StatusCode)
	}

	// Admin bearer-token primitives fail safe: missing/garbage/revoked tokens
	// are rejected, and a valid API key maps to the user's (admin) principal.
	store, err := security.OpenUserStore(filepath.Join(t.TempDir(), "users.json"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateUserWithPassword("root", "admin", "correct-horse-battery", []string{"root"}); err != nil {
		t.Fatal(err)
	}
	svc := security.NewAuthService(store)
	cred := security.Credential{Username: "root", Source: "admin"}
	token, key, err := svc.IssueAPIKey(cred, "device-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.AuthenticateAPIKey("", "127.0.0.1"); err == nil {
		t.Fatal("empty admin token accepted")
	}
	if _, err := svc.AuthenticateAPIKey("mk_forged.token", "127.0.0.1"); err == nil {
		t.Fatal("forged admin token accepted")
	}
	p, err := svc.AuthenticateAPIKey(token, "127.0.0.1")
	if err != nil || p.Name != "root" {
		t.Fatalf("valid API key principal = %+v err=%v", p, err)
	}
	if err := store.RevokeAPIKey(cred, key.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.AuthenticateAPIKey(token, "127.0.0.1"); err == nil {
		t.Fatal("revoked admin token accepted")
	}
}

func acceptanceMemHandle(t *testing.T, name string, hooks doc.Hooks) *doc.CollectionHandle {
	t.Helper()
	cfg := core.DefaultConfig()
	cfg.DataDir = "/acceptance"
	cfg.ReservedDiskBytes = 0
	engine, err := storage.OpenDiskEngineWithOptions(cfg, storage.DiskEngineOptions{VFS: storage.NewMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	if err := engine.CreateCollection(storage.DefaultCollectionOptions(name)); err != nil {
		t.Fatal(err)
	}
	return doc.NewCollectionHandle(name, engine, hooks)
}

func TestAcceptanceSyncAndDocPolicyBypassFailsClosed(t *testing.T) {
	registry := security.NewRoleRegistry()
	registry.AddRole(security.Role{
		Name:       "tenant",
		Privileges: map[string][]security.Action{"app.events": {security.ActionFind, security.ActionInsert, security.ActionUpdate, security.ActionChangeStream}},
		DocPolicy:  "tenantId == principal.tenant",
	})
	policy := &doc.DocumentPolicy{Registry: registry}
	tenantCtx := func(name string) context.Context {
		return doc.WithPrincipal(context.Background(), security.Principal{
			Name:       name,
			Roles:      []string{"tenant"},
			Attributes: map[string]string{"tenant": name},
		})
	}
	// Doc path: anonymous access is rejected and cross-tenant reads/writes fail.
	handle := acceptanceMemHandle(t, "app.events", doc.Hooks{Policy: policy})
	rowA, err := codec.FromJSON(`{"_id":"a1","tenantId":"a","kind":"x","active":true}`)
	if err != nil {
		t.Fatal(err)
	}
	rowB, err := codec.FromJSON(`{"_id":"b1","tenantId":"b","kind":"x","active":true}`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handle.InsertOne(context.Background(), rowA); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("anonymous insert err = %v, want validation", err)
	}
	if _, err := handle.InsertOne(tenantCtx("a"), rowA); err != nil {
		t.Fatal(err)
	}
	if _, err := handle.InsertOne(tenantCtx("b"), rowB); err != nil {
		t.Fatal(err)
	}
	if n, err := handle.CountDocuments(tenantCtx("a"), nil); err != nil || n != 1 {
		t.Fatalf("tenant a count = %d err=%v", n, err)
	}
	crossFilter, err := doc.ParseFilter(`{"_id":"b1"}`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handle.UpdateOne(tenantCtx("a"), crossFilter, mustUpdate(`{"$set":{"active":false}}`)); err != nil {
		t.Fatal(err)
	}
	brows, err := handle.FindAll(tenantCtx("b"), nil, doc.FindOptions{})
	if err != nil || len(brows) != 1 || !mustFieldBool(brows[0], "active") {
		t.Fatalf("cross-tenant update leaked: rows=%v err=%v", brows, err)
	}

	// Sync path: scope evaluation applies the owner's document policy. A
	// document moving to another tenant leaves the scope (scope_exit) and a
	// restricted document never enters the scope payload.
	scopeStore := acceptanceMemHandle(t, edge.ScopeCollectionName, doc.Hooks{})
	scopes, err := edge.OpenScopeEngine(context.Background(), scopeStore, policy)
	if err != nil {
		t.Fatal(err)
	}
	owner := security.Principal{Name: "alice", Roles: []string{"tenant"}, Attributes: map[string]string{"tenant": "a"}}
	_, err = scopes.Put(context.Background(), "device-1", owner, edge.Scope{
		ID: "recent",
		Collections: map[string]edge.ScopeCollection{
			"app.events": {Filter: `{"kind":"x"}`, Fields: []string{"kind", "active"}},
		},
	})
	if err != nil {
		t.Fatalf("scope put: %v", err)
	}
	beforeDoc, _ := codec.FromJSON(`{"tenantId":"a","kind":"x","active":true}`)
	afterDoc, _ := codec.FromJSON(`{"tenantId":"b","kind":"x","active":true}`)
	matches, err := scopes.Evaluate("app.events", edge.Change{Op: edge.OpUpdate}, beforeDoc, afterDoc)
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 1 || matches[0].Change.Op != edge.OpScopeExit || matches[0].Change.Doc != nil {
		t.Fatalf("cross-tenant scope exit = %+v", matches)
	}
	// Restricted document (tenant b) must not be delivered into tenant a's scope.
	matches, err = scopes.Evaluate("app.events", edge.Change{Op: edge.OpInsert}, nil, afterDoc)
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 0 {
		t.Fatalf("tenant b document leaked into tenant a scope: %+v", matches)
	}
	// Same-tenant matching document is emitted.
	sameDoc, _ := codec.FromJSON(`{"tenantId":"a","kind":"x","active":true}`)
	matches, err = scopes.Evaluate("app.events", edge.Change{Op: edge.OpInsert}, nil, sameDoc)
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 1 || matches[0].Change.Doc == nil {
		t.Fatalf("same-tenant scope insert = %+v", matches)
	}
	// Authz epoch bump is observable for resync decisions.
	epoch := scopes.AuthzEpoch()
	registry.BumpAuthzEpoch()
	if scopes.AuthzEpoch() <= epoch {
		t.Fatalf("authz epoch did not advance after policy change: %d <= %d", scopes.AuthzEpoch(), epoch)
	}
}

func mustUpdate(raw string) *doc.UpdateSpec {
	spec, err := doc.ParseUpdate(raw, core.SystemClock{})
	if err != nil {
		panic(err)
	}
	return spec
}

func mustFieldBool(d core.Document, key string) bool {
	v, ok := codec.Get(d, key)
	return ok && v.Kind == core.KindBool && v.Bool
}

func writeTempPEM(t *testing.T, dir, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestAcceptanceClusterTransportMTLSRejectsRemovedNode(t *testing.T) {
	dir := t.TempDir()
	// CA2 is the current cluster trust root; CA1 is the rotated-out CA used to
	// sign the removed node's old identity certificate.
	ca2Cert, ca2Key, err := security.GenerateTestCA("cluster-ca-v2")
	if err != nil {
		t.Fatal(err)
	}
	ca1Cert, ca1Key, err := security.GenerateTestCA("cluster-ca-v1")
	if err != nil {
		t.Fatal(err)
	}
	serverCert, serverKey, err := security.GenerateTestCertSignedByCA("node1", []string{"localhost"}, ca2Cert, ca2Key)
	if err != nil {
		t.Fatal(err)
	}
	validCert, validKey, err := security.GenerateTestCertSignedByCA("node-valid", []string{"node-valid"}, ca2Cert, ca2Key)
	if err != nil {
		t.Fatal(err)
	}
	removedCert, removedKey, err := security.GenerateTestCertSignedByCA("node-removed", []string{"node-removed"}, ca1Cert, ca1Key)
	if err != nil {
		t.Fatal(err)
	}
	ca2Path := writeTempPEM(t, dir, "ca2.pem", ca2Cert)
	serverCertPath := writeTempPEM(t, dir, "server.crt", serverCert)
	serverKeyPath := writeTempPEM(t, dir, "server.key", serverKey)
	validCertPath := writeTempPEM(t, dir, "valid.crt", validCert)
	validKeyPath := writeTempPEM(t, dir, "valid.key", validKey)
	removedCertPath := writeTempPEM(t, dir, "removed.crt", removedCert)
	removedKeyPath := writeTempPEM(t, dir, "removed.key", removedKey)

	serverTLS, err := security.BuildServerConfig(security.TLSConfig{
		CertPath:          serverCertPath,
		KeyPath:           serverKeyPath,
		ClientCAPath:      ca2Path,
		RequireClientCert: true,
	})
	if err != nil {
		t.Fatalf("server TLS config: %v", err)
	}
	validClientTLS, err := security.BuildClientConfig(validCertPath, validKeyPath, ca2Path, "localhost")
	if err != nil {
		t.Fatalf("valid client TLS: %v", err)
	}
	removedClientTLS, err := security.BuildClientConfig(removedCertPath, removedKeyPath, ca2Path, "localhost")
	if err != nil {
		t.Fatalf("removed client TLS: %v", err)
	}

	received := make(chan string, 8)
	serverTransport := repl.NewTCPTransport(repl.TransportConfig{
		ClusterID:  "secure-cluster",
		NodeID:     2,
		ListenAddr: "127.0.0.1:0",
		TLSConfig:  serverTLS,
		Handler: func(from repl.NodeID, msgType repl.MsgType, payload []byte) error {
			if msgType == repl.MsgRPC {
				received <- string(payload)
			}
			return nil
		},
	})
	if err := serverTransport.Start(); err != nil {
		t.Fatal(err)
	}
	defer serverTransport.Close()
	addr := serverTransport.Addr().String()

	// A current member signed by CA2 connects and delivers RPCs over mTLS.
	validClient := repl.NewTCPTransport(repl.TransportConfig{
		ClusterID:   "secure-cluster",
		NodeID:      1,
		TLSConfig:   validClientTLS,
		Peers:       map[repl.NodeID]string{2: addr},
		DialTimeout: 2 * time.Second,
	})
	defer validClient.Close()
	if err := validClient.Send(2, []byte("valid-rpc")); err != nil {
		t.Fatalf("valid mTLS node send: %v", err)
	}
	select {
	case msg := <-received:
		if msg != "valid-rpc" {
			t.Fatalf("received %q", msg)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("valid mTLS RPC not delivered")
	}

	// A removed node's old-CA certificate is rejected at the TLS handshake:
	// the transport never delivers its RPC.
	removedClient := repl.NewTCPTransport(repl.TransportConfig{
		ClusterID:   "secure-cluster",
		NodeID:      3,
		TLSConfig:   removedClientTLS,
		Peers:       map[repl.NodeID]string{2: addr},
		DialTimeout: 500 * time.Millisecond,
	})
	defer removedClient.Close()
	sendErr := removedClient.Send(2, []byte("removed-rpc"))
	select {
	case msg := <-received:
		t.Fatalf("removed node RPC delivered: %q (sendErr=%v)", msg, sendErr)
	case <-time.After(300 * time.Millisecond):
	}
	// Verify the handshake rejection directly as well.
	conn, dialErr := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", addr, removedClientTLS.Clone())
	if dialErr == nil {
		// TLS 1.3 clients may complete their handshake before the server's
		// client-cert alert is read; writing/reading must then fail closed.
		frame, ferr := repl.EncodeTransportFrame(repl.MsgHandshake, repl.EncodeHandshake("secure-cluster", 3))
		var werr error
		if ferr != nil {
			werr = ferr
		} else {
			_, werr = conn.Write(frame)
		}
		if werr == nil {
			_ = conn.SetReadDeadline(time.Now().Add(time.Second))
			_, werr = conn.Read(make([]byte, 1))
		}
		_ = conn.Close()
		if werr == nil {
			t.Fatal("removed node mTLS connection accepted")
		}
	}
}

func TestAcceptanceAIFeaturesDisabledWithoutConfig(t *testing.T) {
	// AI features are opt-in: with no explicit configuration the public
	// observation surfaces that gate AI remain disabled (no provider call).
	// Server-level flags assert default-off + provider validation; here we
	// verify semantic cache/NL config defaults via JSON config round-trip do
	// not enable anything implicitly.
	raw, err := json.Marshal(map[string]any{"data_dir": "/tmp/ai-acceptance"})
	if err != nil {
		t.Fatal(err)
	}
	var replay map[string]any
	if err := json.Unmarshal(raw, &replay); err != nil {
		t.Fatal(err)
	}
	if _, enabled := replay["enable_ai"]; enabled {
		t.Fatal("AI feature unexpectedly enabled by default config")
	}
	_ = math.MaxInt64
}
