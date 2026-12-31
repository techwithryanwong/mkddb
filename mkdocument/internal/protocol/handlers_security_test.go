package protocol

import (
	"context"
	"encoding/base64"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

type fakeAuditEvent struct {
	Principal string
	Action    string
	Resource  string
	Outcome   string
	Details   any
}

type fakeAudit struct {
	mu     sync.Mutex
	events []fakeAuditEvent
}

func (f *fakeAudit) Emit(principal, sourceIP, action, resource, outcome string, details any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, fakeAuditEvent{Principal: principal, Action: action, Resource: resource, Outcome: outcome, Details: details})
	return nil
}

func (f *fakeAudit) entries() []fakeAuditEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeAuditEvent(nil), f.events...)
}

type fakeAuthz struct {
	mu      sync.Mutex
	allowed bool
	calls   []string
}

func (f *fakeAuthz) Allows(p security.Principal, resource string, action security.Action) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, p.Name+":"+resource+":"+action.String())
	return f.allowed
}

func securityTestSession(name string, roles ...string) *Session {
	sess := &Session{ID: sessionTestID(50)}
	SetSessionPrincipal(sess, security.Principal{
		Name:       name,
		Roles:      roles,
		Attributes: map[string]string{"source": "admin"},
	}, true)
	return sess
}

func newSecurityTestStore(t *testing.T) *security.UserStore {
	t.Helper()
	store, err := security.OpenUserStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CreateUser(security.User{Username: "root", Source: "admin", Roles: []string{"root"}}, "rootpw"); err != nil {
		t.Fatal(err)
	}
	return store
}

func TestSecurityUserCommandsEndToEnd(t *testing.T) {
	ctx := context.Background()
	store := newSecurityTestStore(t)
	audit := security.NewMemoryAuditLog()
	eng := &fakeEngine{}
	d := NewDispatcher(eng, WithSecurity(SecurityConfig{
		Users: store,
		Authz: security.NewRoleRegistry(),
		Audit: audit,
	}))
	root := securityTestSession("root", "root")

	// createUser with string and document role specs plus customData.
	create := mustDocJSON(t, `{"createUser":"alice","pwd":"secret","roles":["readWrite",{"role":"read","db":"app"}],"customData":{"team":"x"},"$db":"admin"}`)
	reply, err := d.HandleCommand(ctx, root, "admin", "createUser", create)
	if err != nil {
		t.Fatalf("createUser: %v", err)
	}
	if v := docValue(t, reply, "ok"); v.Double != 1 {
		t.Fatalf("createUser ok = %+v", v)
	}
	u, ok, err := store.Lookup("alice", "admin")
	if err != nil || !ok {
		t.Fatalf("lookup alice: ok=%v err=%v", ok, err)
	}
	if !security.CheckPassword(u, "secret") || len(u.Roles) != 2 || string(u.CustomData) == "" {
		t.Fatalf("stored alice = %+v", u)
	}
	if len(eng.calls) != 0 {
		t.Fatalf("user command reached engine: %d calls", len(eng.calls))
	}
	// Duplicate user fails and is audited as a failure.
	_, err = d.HandleCommand(ctx, root, "admin", "createUser", create)
	if err == nil {
		t.Fatal("duplicate createUser succeeded")
	}
	if code, _, _ := MapError(err); code != CodeDuplicateKey {
		t.Fatalf("duplicate createUser code = %d", code)
	}

	// usersInfo lists users without credential material.
	infoReply, err := d.HandleCommand(ctx, root, "admin", "usersInfo", mustDocJSON(t, `{"usersInfo":1,"$db":"admin"}`))
	if err != nil {
		t.Fatalf("usersInfo: %v", err)
	}
	usersVal := docValue(t, infoReply, "users")
	if usersVal.Kind != core.KindArray || len(usersVal.Array) != 2 {
		t.Fatalf("usersInfo = %+v", usersVal)
	}
	foundAlice := false
	for _, uv := range usersVal.Array {
		if uv.Kind != core.KindDocument {
			t.Fatalf("usersInfo entry = %+v", uv)
		}
		if userV, ok := codec.Get(uv.Doc, "user"); ok && userV.Str == "alice" {
			foundAlice = true
			if _, ok := codec.Get(uv.Doc, "roles"); !ok {
				t.Fatalf("usersInfo alice missing roles: %+v", uv.Doc)
			}
			for _, f := range uv.Doc {
				switch f.Key {
				case "salt", "storedKey", "serverKey", "pwd":
					t.Fatalf("usersInfo leaked field %q", f.Key)
				}
			}
		}
	}
	if !foundAlice {
		t.Fatalf("usersInfo missing alice: %+v", usersVal)
	}
	// usersInfo by username and document selector.
	one, err := d.HandleCommand(ctx, root, "admin", "usersInfo", mustDocJSON(t, `{"usersInfo":{"user":"alice","db":"admin"},"$db":"admin"}`))
	if err != nil {
		t.Fatal(err)
	}
	if arr := docValue(t, one, "users").Array; len(arr) != 1 {
		t.Fatalf("usersInfo selector len = %d", len(arr))
	}
	// updateUser rotates password and roles.
	if _, err := d.HandleCommand(ctx, root, "admin", "updateUser", mustDocJSON(t, `{"updateUser":"alice","pwd":"newpass","roles":["read"],"$db":"admin"}`)); err != nil {
		t.Fatalf("updateUser: %v", err)
	}
	u, _, _ = store.Lookup("alice", "admin")
	if security.CheckPassword(u, "secret") || !security.CheckPassword(u, "newpass") {
		t.Fatal("updateUser did not rotate password")
	}
	if len(u.Roles) != 1 || u.Roles[0] != "read" {
		t.Fatalf("updateUser roles = %v", u.Roles)
	}
	// grantRoles/revokeRoles (including Mongo aliases).
	if _, err := d.HandleCommand(ctx, root, "admin", "grantRolesToUser", mustDocJSON(t, `{"grantRolesToUser":"alice","roles":["dbAdmin"],"$db":"admin"}`)); err != nil {
		t.Fatalf("grantRolesToUser: %v", err)
	}
	u, _, _ = store.Lookup("alice", "admin")
	if !containsString(u.Roles, "dbAdmin") {
		t.Fatalf("grantRoles roles = %v", u.Roles)
	}
	if _, err := d.HandleCommand(ctx, root, "admin", "revokeRolesFromUser", mustDocJSON(t, `{"revokeRolesFromUser":"alice","roles":["read"],"$db":"admin"}`)); err != nil {
		t.Fatalf("revokeRolesFromUser: %v", err)
	}
	u, _, _ = store.Lookup("alice", "admin")
	if containsString(u.Roles, "read") || !containsString(u.Roles, "dbAdmin") {
		t.Fatalf("revokeRoles roles = %v", u.Roles)
	}
	// dropUser removes the user; dropping again reports UserNotFound (11).
	if _, err := d.HandleCommand(ctx, root, "admin", "dropUser", mustDocJSON(t, `{"dropUser":"alice","$db":"admin"}`)); err != nil {
		t.Fatalf("dropUser: %v", err)
	}
	if _, ok, _ := store.Lookup("alice", "admin"); ok {
		t.Fatal("dropped user still present")
	}
	_, err = d.HandleCommand(ctx, root, "admin", "dropUser", mustDocJSON(t, `{"dropUser":"alice","$db":"admin"}`))
	if err == nil {
		t.Fatal("drop missing user succeeded")
	}
	if code, _, _ := MapError(err); code != 11 {
		t.Fatalf("drop missing user code = %d want 11", code)
	}
	// Audit log contains DCL success and failure entries.
	entries, err := audit.Search(security.AuditFilter{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	seenCreateSuccess, seenCreateFailure, seenDrop := false, false, false
	for _, e := range entries {
		switch {
		case e.Action == "createUser" && e.Outcome == "success":
			seenCreateSuccess = true
		case e.Action == "createUser" && e.Outcome == "failure":
			seenCreateFailure = true
		case e.Action == "dropUser" && e.Outcome == "success":
			seenDrop = true
		}
		if e.Principal != "root" {
			t.Fatalf("audit principal = %q want root", e.Principal)
		}
	}
	if !seenCreateSuccess || !seenCreateFailure || !seenDrop {
		t.Fatalf("audit events missing: success=%v failure=%v drop=%v entries=%+v",
			seenCreateSuccess, seenCreateFailure, seenDrop, entries)
	}
}

func containsString(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}

func TestSecurityRBACAuthorizerAuditAndUnauthorized(t *testing.T) {
	ctx := context.Background()
	store := newSecurityTestStore(t)
	eng := &fakeEngine{}
	audit := &fakeAudit{}
	authz := &fakeAuthz{allowed: true}
	d := NewDispatcher(eng, WithSecurity(SecurityConfig{Users: store, Authz: authz, Audit: audit}))

	// Unauthenticated commands fail closed with code 13.
	sess := &Session{ID: sessionTestID(51)}
	_, err := d.HandleCommand(ctx, sess, "app", "find", mustDocJSON(t, `{"find":"c","$db":"app"}`))
	if code, _, _ := MapError(err); code != CodeUnauthorized {
		t.Fatalf("unauthenticated code = %d err=%v", code, err)
	}
	// Pre-auth handshake/ping still work.
	if _, err := d.HandleCommand(ctx, sess, "admin", "ping", mustDocJSON(t, `{"ping":1,"$db":"admin"}`)); err != nil {
		t.Fatalf("ping with security enabled: %v", err)
	}
	// Authorized principal is evaluated per command and resource.
	root := securityTestSession("root", "root")
	if _, err := d.HandleCommand(ctx, root, "app", "find", mustDocJSON(t, `{"find":"c","$db":"app"}`)); err != nil {
		t.Fatalf("authorized find: %v", err)
	}
	if len(eng.calls) != 1 {
		t.Fatalf("engine calls = %d want 1", len(eng.calls))
	}
	authz.mu.Lock()
	if len(authz.calls) == 0 || authz.calls[len(authz.calls)-1] != "root:app.c:find" {
		t.Fatalf("authz calls = %v", authz.calls)
	}
	authz.mu.Unlock()
	// Denied by authorizer -> code 13 and audited failure for admin command.
	authz.allowed = false
	_, err = d.HandleCommand(ctx, root, "admin", "createUser", mustDocJSON(t, `{"createUser":"eve","pwd":"x","$db":"admin"}`))
	if code, _, _ := MapError(err); code != CodeUnauthorized {
		t.Fatalf("denied code = %d err=%v", code, err)
	}
	if _, ok, _ := store.Lookup("eve", "admin"); ok {
		t.Fatal("denied createUser created user")
	}
	ev := audit.entries()
	foundDenied := false
	for _, e := range ev {
		if e.Action == "createUser" && e.Outcome == "failure" {
			foundDenied = true
		}
	}
	if !foundDenied {
		t.Fatalf("denied command not audited: %+v", ev)
	}
	authz.allowed = true
	// Explicit $audit records success for normally unaudited command.
	_, err = d.HandleCommand(ctx, root, "app", "insert", mustDocJSON(t, `{"insert":"c","documents":[{"a":1}],"$audit":true,"$db":"app"}`))
	if err != nil {
		t.Fatalf("audited insert: %v", err)
	}
	ev = audit.entries()
	foundInsert := false
	for _, e := range ev {
		if e.Action == "insert" && e.Outcome == "success" {
			foundInsert = true
		}
	}
	if !foundInsert {
		t.Fatalf("explicit $audit insert not audited: %+v", ev)
	}
}

func TestSecurityRoleBasedAuthorizationWithoutAuthorizer(t *testing.T) {
	ctx := context.Background()
	store := newSecurityTestStore(t)
	if err := store.CreateUser(security.User{Username: "reader", Source: "admin", Roles: []string{"read"}}, "pw"); err != nil {
		t.Fatal(err)
	}
	eng := &fakeEngine{}
	d := NewDispatcher(eng, WithSecurity(SecurityConfig{
		Users: store,
		Authz: security.NewRoleRegistry(),
	}))
	reader := securityTestSession("reader", "read")
	if _, err := d.HandleCommand(ctx, reader, "app", "find", mustDocJSON(t, `{"find":"c","$db":"app"}`)); err != nil {
		t.Fatalf("reader find should be allowed: %v", err)
	}
	_, err := d.HandleCommand(ctx, reader, "app", "insert", mustDocJSON(t, `{"insert":"c","documents":[{"a":1}],"$db":"app"}`))
	if code, _, _ := MapError(err); code != CodeUnauthorized {
		t.Fatalf("reader insert code = %d err=%v", code, err)
	}
	if len(eng.calls) != 1 {
		t.Fatalf("engine calls = %d want 1", len(eng.calls))
	}
	// Non-admin cannot run user administration.
	_, err = d.HandleCommand(ctx, reader, "admin", "usersInfo", mustDocJSON(t, `{"usersInfo":1,"$db":"admin"}`))
	if code, _, _ := MapError(err); code != CodeUnauthorized {
		t.Fatalf("reader usersInfo code = %d err=%v", code, err)
	}
	// Admin can.
	root := securityTestSession("root", "root")
	if _, err := d.HandleCommand(ctx, root, "admin", "usersInfo", mustDocJSON(t, `{"usersInfo":1,"$db":"admin"}`)); err != nil {
		t.Fatalf("root usersInfo: %v", err)
	}
}

func TestSecurityBootstrapAllowBootstrapCreateUser(t *testing.T) {
	ctx := context.Background()
	store, err := security.OpenUserStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	d := NewDispatcher(&fakeEngine{}, WithSecurity(SecurityConfig{Users: store, AllowBootstrap: true}))
	// Without AllowBootstrap a fresh store rejects unauthenticated createUser.
	strict := NewDispatcher(&fakeEngine{}, WithSecurity(SecurityConfig{Users: store}))
	_, err = strict.HandleCommand(ctx, &Session{}, "admin", "createUser", mustDocJSON(t, `{"createUser":"first","pwd":"pw","roles":["root"],"$db":"admin"}`))
	if code, _, _ := MapError(err); code != CodeUnauthorized {
		t.Fatalf("strict bootstrap code = %d err=%v", code, err)
	}
	if _, err := d.HandleCommand(ctx, &Session{}, "admin", "createUser", mustDocJSON(t, `{"createUser":"first","pwd":"pw","roles":["root"],"$db":"admin"}`)); err != nil {
		t.Fatalf("bootstrap createUser: %v", err)
	}
	// Window closes once a user exists.
	_, err = d.HandleCommand(ctx, &Session{}, "admin", "createUser", mustDocJSON(t, `{"createUser":"second","pwd":"pw","$db":"admin"}`))
	if code, _, _ := MapError(err); code != CodeUnauthorized {
		t.Fatalf("second unauthenticated createUser code = %d err=%v", code, err)
	}
}

func TestSecuritySASLDefaultLookupPrincipalAndAudit(t *testing.T) {
	ctx := context.Background()
	store := newSecurityTestStore(t)
	if err := store.CreateUser(security.User{Username: "alice", Source: "admin", Roles: []string{"readWrite"}}, "s3cret"); err != nil {
		t.Fatal(err)
	}
	audit := &fakeAudit{}
	eng := &fakeEngine{}
	d := NewDispatcher(eng, WithSecurity(SecurityConfig{
		Users: store,
		Authz: security.NewRoleRegistry(),
		Audit: audit,
	}))
	sess := &Session{ID: sessionTestID(60)}
	clientNonce := "secNonce123"
	clientFirst := "n=alice,r=" + clientNonce
	start := core.Document{
		{Key: "saslStart", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "mechanism", Value: core.Value{Kind: core.KindString, Str: "SCRAM-SHA-256"}},
		{Key: "payload", Value: core.Value{Kind: core.KindBinary, Bytes: []byte("n,," + clientFirst), Subtype: 0}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}
	reply, err := d.HandleCommand(ctx, sess, "admin", "saslStart", start)
	if err != nil {
		t.Fatalf("saslStart: %v", err)
	}
	sfVal := docValue(t, reply, "payload")
	serverFirst := string(sfVal.Bytes)
	attrs, err := parseSCRAMAttrs(serverFirst)
	if err != nil {
		t.Fatal(err)
	}
	salt, err := base64.StdEncoding.DecodeString(attrs["s"])
	if err != nil {
		t.Fatal(err)
	}
	withoutProof := "c=biws,r=" + attrs["r"]
	proof, _, _ := clientProof("s3cret", salt, security.DefaultSCRAMIterations, clientFirst+","+serverFirst+","+withoutProof)
	cont := core.Document{
		{Key: "saslContinue", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "conversationId", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "payload", Value: core.Value{Kind: core.KindBinary, Bytes: []byte(withoutProof + ",p=" + proof), Subtype: 0}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}
	reply2, err := d.HandleCommand(ctx, sess, "admin", "saslContinue", cont)
	if err != nil {
		t.Fatalf("saslContinue: %v", err)
	}
	if v := docValue(t, reply2, "done"); v.Kind != core.KindBool || !v.Bool {
		t.Fatalf("sasl done = %+v", v)
	}
	p, auth := GetSessionPrincipal(sess)
	if !auth || p.Name != "alice" || !containsString(p.Roles, "readWrite") {
		t.Fatalf("principal after SASL = %+v auth=%v", p, auth)
	}
	// Authenticated readWrite user can write, but cannot create users.
	if _, err := d.HandleCommand(ctx, sess, "app", "insert", mustDocJSON(t, `{"insert":"c","documents":[{"a":1}],"$db":"app"}`)); err != nil {
		t.Fatalf("alice insert: %v", err)
	}
	_, err = d.HandleCommand(ctx, sess, "admin", "createUser", mustDocJSON(t, `{"createUser":"bob","pwd":"x","$db":"admin"}`))
	if code, _, _ := MapError(err); code != CodeUnauthorized {
		t.Fatalf("alice createUser code = %d err=%v", code, err)
	}
	// Failed SASL proof is audited.
	badSess := &Session{ID: sessionTestID(61)}
	if _, err := d.HandleCommand(ctx, badSess, "admin", "saslStart", core.Document{
		{Key: "saslStart", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "mechanism", Value: core.Value{Kind: core.KindString, Str: "SCRAM-SHA-256"}},
		{Key: "payload", Value: core.Value{Kind: core.KindBinary, Bytes: []byte("n,," + clientFirst), Subtype: 0}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}); err != nil {
		t.Fatalf("bad session saslStart: %v", err)
	}
	badCont := core.Document{
		{Key: "saslContinue", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "conversationId", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "payload", Value: core.Value{Kind: core.KindBinary, Bytes: []byte(withoutProof + ",p=AAAA"), Subtype: 0}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}
	if _, err := d.HandleCommand(ctx, badSess, "admin", "saslContinue", badCont); err == nil {
		t.Fatal("bad SCRAM proof accepted")
	}
	// Auth audit entries: one success, one failure.
	success, failure := false, false
	for _, e := range audit.entries() {
		if e.Action == "auth.scram" && e.Outcome == "success" && e.Principal == "alice" {
			success = true
		}
		if e.Action == "auth.scram" && e.Outcome == "failure" {
			failure = true
		}
	}
	if !success || !failure {
		t.Fatalf("auth audit missing: success=%v failure=%v entries=%+v", success, failure, audit.entries())
	}
}

func TestSecurityCommandValidationErrors(t *testing.T) {
	ctx := context.Background()
	store := newSecurityTestStore(t)
	d := NewDispatcher(&fakeEngine{}, WithSecurity(SecurityConfig{Users: store}))
	root := securityTestSession("root", "root")
	bad := []string{
		`{"createUser":"u","$db":"admin"}`,
		`{"createUser":"","pwd":"x","$db":"admin"}`,
		`{"createUser":"u","pwd":"x","mechanisms":["MONGODB-X509"],"$db":"admin"}`,
		`{"createUser":"u","pwd":"x","roles":"read","$db":"admin"}`,
		`{"createUser":"u","pwd":"x","unknown":1,"$db":"admin"}`,
		`{"updateUser":"u","$db":"admin","extra":true}`,
		`{"dropUser":123,"$db":"admin"}`,
		`{"usersInfo":2,"$db":"admin"}`,
		`{"usersInfo":{"forAllDBs":true,"db":"admin"},"$db":"admin"}`,
		`{"grantRoles":"u","roles":[],"bogus":1,"$db":"admin"}`,
		`{"grantRoles":"u","$db":"admin"}`,
	}
	for i, js := range bad {
		if _, err := d.HandleCommand(ctx, root, "admin", "", mustDocJSON(t, js)); err == nil {
			t.Fatalf("bad command %d accepted: %s", i, js)
		}
	}
	// Unsupported store configuration returns a clear error.
	noStore := NewDispatcher(&fakeEngine{})
	_, err := noStore.HandleCommand(ctx, root, "admin", "createUser", mustDocJSON(t, `{"createUser":"u","pwd":"x","$db":"admin"}`))
	if err == nil {
		t.Fatal("createUser without store succeeded")
	}
	if code, _, _ := MapError(err); code == 0 {
		t.Fatalf("no-store error code = %d", code)
	}
	// Custom data round-trips in usersInfo.
	if _, err := d.HandleCommand(ctx, root, "admin", "createUser", mustDocJSON(t, `{"createUser":"carol","pwd":"pw","customData":{"tier":2,"tags":["a","b"]},"$db":"admin"}`)); err != nil {
		t.Fatal(err)
	}
	u, ok, _ := store.Lookup("carol", "admin")
	if !ok || len(u.CustomData) == 0 {
		t.Fatalf("customData not stored: %+v", u)
	}
	info, err := d.HandleCommand(ctx, root, "admin", "usersInfo", mustDocJSON(t, `{"usersInfo":"carol","$db":"admin"}`))
	if err != nil {
		t.Fatal(err)
	}
	arr := docValue(t, info, "users").Array
	if len(arr) != 1 {
		t.Fatalf("usersInfo carol = %+v", arr)
	}
	if _, ok := codec.Get(arr[0].Doc, "customData"); !ok {
		t.Fatalf("customData missing from usersInfo: %+v", arr[0].Doc)
	}
}
