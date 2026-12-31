package security

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestDeriveSCRAMKnownVector(t *testing.T) {
	salt, _ := base64.StdEncoding.DecodeString("W22ZaJ0SNY7soEsUEjb6gQ==")
	cred, err := DeriveSCRAM("pencil", salt, 4096)
	if err != nil {
		t.Fatal(err)
	}
	wantStored := "586e5df283e6dceb5c3e791d8b8528ec191e664045ce971792e2e6b5bb13e2a6"
	wantServer := "c1f3cbc1c13a9d35a14c0990eed97629ea225863e566a4314ab99f3f00e5d9d5"
	if hex.EncodeToString(cred.StoredKey) != wantStored {
		t.Fatalf("storedKey = %x want %s", cred.StoredKey, wantStored)
	}
	if hex.EncodeToString(cred.ServerKey) != wantServer {
		t.Fatalf("serverKey = %x want %s", cred.ServerKey, wantServer)
	}
	if cred.Iterations != 4096 || len(cred.StoredKey) != sha256.Size {
		t.Fatalf("credential metadata wrong: %+v", cred)
	}
	st, sv, err := DeriveSCRAMKeys("pencil", salt, 4096)
	if err != nil || hex.EncodeToString(st) != wantStored || hex.EncodeToString(sv) != wantServer {
		t.Fatalf("DeriveSCRAMKeys mismatch: %v %x %x", err, st, sv)
	}
	other, _ := DeriveSCRAM("wrong-password", salt, 4096)
	if hex.EncodeToString(other.StoredKey) == wantStored {
		t.Fatal("different password produced same stored key")
	}
	if _, err := DeriveSCRAM("x", salt, 0); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("zero iterations err=%v", err)
	}
}

func TestUserStoreCRUDPersistenceAndPermissions(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "users.json")
	store, err := OpenUserStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if store.Count() != 0 {
		t.Fatal("new store not empty")
	}
	u := User{Username: "alice", Source: "admin", Roles: []string{"readWrite"}, APIKeys: []APIKey{{ID: "k1", Prefix: "mk_1", Hash: "abc"}}}
	if err := store.CreateUser(u, "s3cret"); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateUser(u, "other"); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("duplicate user err=%v want duplicate key", err)
	}
	got, ok, err := store.Lookup("alice")
	if err != nil || !ok {
		t.Fatalf("lookup: ok=%v err=%v", ok, err)
	}
	if got.Source != "admin" || got.Iterations != DefaultSCRAMIterations || len(got.Salt) == 0 || len(got.StoredKey) != 32 || len(got.ServerKey) != 32 {
		t.Fatalf("stored user fields wrong: %+v", got)
	}
	if !CheckPassword(got, "s3cret") {
		t.Fatal("correct password did not verify")
	}
	if CheckPassword(got, "wrong") {
		t.Fatal("wrong password verified")
	}
	// SCRAM derivation matches stored credential.
	derived, err := DeriveSCRAM("s3cret", got.Salt, got.Iterations)
	if err != nil || hex.EncodeToString(derived.StoredKey) != hex.EncodeToString(got.StoredKey) {
		t.Fatalf("stored key does not match derivation: %v", err)
	}
	if len(got.APIKeys) != 1 || got.APIKeys[0].ID != "k1" || got.APIKeys[0].Hash != "abc" {
		t.Fatal("api key placeholder not stored")
	}
	// UsersInfo redacts credentials.
	infos, err := store.UsersInfo("alice")
	if err != nil || len(infos) != 1 {
		t.Fatalf("UsersInfo: %+v err=%v", infos, err)
	}
	if len(infos[0].Salt) != 0 || len(infos[0].StoredKey) != 0 || len(infos[0].ServerKey) != 0 {
		t.Fatal("UsersInfo leaked SCRAM keys")
	}
	if len(infos[0].Roles) != 1 || infos[0].Roles[0] != "readWrite" {
		t.Fatalf("UsersInfo roles = %v", infos[0].Roles)
	}
	// File permissions and no plaintext password.
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("users.json mode = %o want 0600", fi.Mode().Perm())
	}
	raw, _ := os.ReadFile(path)
	if strings.Contains(string(raw), "s3cret") {
		t.Fatal("users.json contains plaintext password")
	}
	// Update roles without password keeps verifier.
	if err := store.UpdateUser(User{Username: "alice", Source: "admin", Roles: []string{"dbAdmin"}}, ""); err != nil {
		t.Fatal(err)
	}
	got2, _, _ := store.Lookup("alice")
	if !CheckPassword(got2, "s3cret") {
		t.Fatal("role update broke password")
	}
	if len(got2.Roles) != 1 || got2.Roles[0] != "dbAdmin" {
		t.Fatalf("roles not updated: %v", got2.Roles)
	}
	// Update password rotates salt/keys.
	oldSalt := append([]byte(nil), got2.Salt...)
	if err := store.UpdateUser(User{Username: "alice", Source: "admin"}, "newpass"); err != nil {
		t.Fatal(err)
	}
	got3, _, _ := store.Lookup("alice")
	if CheckPassword(got3, "s3cret") || !CheckPassword(got3, "newpass") {
		t.Fatal("password rotation failed")
	}
	if string(got3.Salt) == string(oldSalt) {
		t.Fatal("salt not rotated")
	}
	// Reopen persists.
	store2, err := OpenUserStore(dir) // directory convenience path
	if err != nil {
		t.Fatal(err)
	}
	got4, ok, _ := store2.Lookup("alice", "admin")
	if !ok || !CheckPassword(got4, "newpass") || len(got4.Roles) != 1 || got4.Roles[0] != "dbAdmin" {
		t.Fatalf("reopen lost user: ok=%v %+v", ok, got4)
	}
	if store2.Path() != path {
		t.Fatalf("directory resolved to %q want %q", store2.Path(), path)
	}
	// Drop user persists.
	if err := store2.DropUser("alice"); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := store2.Lookup("alice"); ok {
		t.Fatal("dropped user still present")
	}
	if err := store2.DropUser("alice"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("drop missing err=%v", err)
	}
	// Validation errors.
	if err := store2.CreateUser(User{Username: ""}, "pw"); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty username err=%v", err)
	}
	if err := store2.CreateUser(User{Username: "bob"}, ""); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty password err=%v", err)
	}
	if err := store2.UpdateUser(User{Username: "ghost"}, "pw"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("update missing err=%v", err)
	}
}

func TestUserStoreAuthServiceAndCorruption(t *testing.T) {
	dir := t.TempDir()
	store, err := OpenUserStore(filepath.Join(dir, "users.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CreateUser(User{Username: "bob", Roles: []string{"read"}}, "hunter2"); err != nil {
		t.Fatal(err)
	}
	svc := NewAuthService(store)
	p, err := svc.Authenticate(Credential{Username: "bob", Source: "admin"}, []byte("hunter2"))
	if err != nil || p.Name != "bob" || len(p.Roles) != 1 || p.Roles[0] != "read" {
		t.Fatalf("authenticate: %+v err=%v", p, err)
	}
	if _, err := svc.Authenticate(Credential{Username: "bob"}, []byte("wrong")); err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Fatalf("wrong auth err=%v", err)
	}
	if _, err := svc.Authenticate(Credential{Username: "missing"}, []byte("x")); err == nil {
		t.Fatal("missing user authenticated")
	}
	var nilSvc AuthService
	if _, err := nilSvc.Authenticate(Credential{Username: "bob"}, []byte("hunter2")); err == nil {
		t.Fatal("nil service authenticated")
	}
	// Corrupt users file is KindCorrupt.
	_, err = store.CreateUserWithPassword("carol", "", "pw", []string{"read"}, 1000)
	if err != nil {
		t.Fatalf("convenience create: %v", err)
	}
	badPath := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badPath, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenUserStore(badPath); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("corrupt store err=%v", err)
	}
	// Concurrent reads/writes race test.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				_, _, _ = store.Lookup("bob")
				_, _ = store.UsersInfo("")
				_, _, _ = store.GetSCRAM("bob")
			}
		}(g)
	}
	wg.Wait()
}

func TestAuthBootstrapLoopbackFirstAdminAndPersistence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "users.json")
	store, err := OpenUserStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if e := store.AuthzEpoch(); e != 1 {
		t.Fatalf("initial authz epoch = %d want 1", e)
	}
	boot, err := NewAuthBootstrap(store, BootstrapPolicy{Loopback: true})
	if err != nil {
		t.Fatalf("loopback bootstrap should be allowed: %v", err)
	}
	st := boot.State()
	if !st.BootstrapWindow || st.AuthRequired || st.Users != 0 || st.HasAdmin {
		t.Fatalf("unexpected initial state: %+v", st)
	}
	if !boot.WindowOpen() {
		t.Fatal("window should be open")
	}
	u, err := boot.CreateFirstAdminUser("root", "s3cret-admin")
	if err != nil {
		t.Fatalf("create first admin: %v", err)
	}
	if u.Username != "root" || u.Source != "admin" || len(u.Roles) != 1 || u.Roles[0] != "root" {
		t.Fatalf("first admin user = %+v", u)
	}
	st = boot.State()
	if st.BootstrapWindow || !st.AuthRequired || !st.HasAdmin || st.Users != 1 || st.AuthzEpoch != 2 {
		t.Fatalf("state after first admin: %+v", st)
	}
	// Second first-admin creation is blocked.
	if err := boot.CreateFirstAdmin("another", "pw"); err == nil {
		t.Fatal("second first-admin creation succeeded")
	}
	if err := boot.CreateFirstAdmin("root", "pw"); err == nil {
		t.Fatal("duplicate first-admin succeeded")
	}
	// Restart: reopen sees admin, window closed, auth required, persisted password works.
	store2, err := OpenUserStore(path)
	if err != nil {
		t.Fatal(err)
	}
	boot2, err := NewAuthBootstrap(store2, BootstrapPolicy{Loopback: true})
	if err != nil {
		t.Fatal(err)
	}
	st2 := boot2.State()
	if st2.BootstrapWindow || boot2.WindowOpen() || !st2.AuthRequired || !st2.HasAdmin || st2.Users != 1 {
		t.Fatalf("state after restart: %+v", st2)
	}
	got, ok, err := store2.Lookup("root")
	if err != nil || !ok || !CheckPassword(got, "s3cret-admin") {
		t.Fatalf("persisted admin invalid: ok=%v err=%v", ok, err)
	}
	if err := boot2.CreateFirstAdmin("x", "y"); err == nil {
		t.Fatal("window reopened on restart")
	}

	// Explicit auth-disabled loopback is allowed even with users.
	bootOff, err := NewAuthBootstrap(store2, BootstrapPolicy{Loopback: true, AuthDisabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if st := bootOff.State(); st.AuthRequired {
		t.Fatalf("auth disabled loopback should not require auth: %+v", st)
	}
}

func TestAuthBootstrapNonLoopbackAndSecureDefaults(t *testing.T) {
	store, _ := OpenUserStore(filepath.Join(t.TempDir(), "users.json"))
	// Non-loopback without TLS refuses.
	if _, err := NewAuthBootstrap(store, BootstrapPolicy{Loopback: false, TLSEnabled: false}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("remote no TLS err=%v", err)
	}
	// Non-loopback with TLS but no admin refuses and never opens localhost window.
	if _, err := NewAuthBootstrap(store, BootstrapPolicy{Loopback: false, TLSEnabled: true}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("remote no admin err=%v", err)
	}
	// Non-admin user does not satisfy admin requirement.
	if _, err := store.CreateUserWithPassword("bob", "admin", "pw", []string{"read"}); err != nil {
		t.Fatal(err)
	}
	if _, err := NewAuthBootstrap(store, BootstrapPolicy{Loopback: false, TLSEnabled: true}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("remote with non-admin user accepted: %v", err)
	}
	// Create admin offline then remote TLS starts (fresh store for first admin).
	var err2 error
	store, err2 = OpenUserStore(filepath.Join(t.TempDir(), "users2.json"))
	if err2 != nil {
		t.Fatal(err2)
	}
	if _, err := BootstrapAdminOffline(store, "root", "admin-pw"); err != nil {
		t.Fatal(err)
	}
	boot, err := NewAuthBootstrap(store, BootstrapPolicy{Loopback: false, TLSEnabled: true})
	if err != nil {
		t.Fatalf("remote with TLS+admin should start: %v", err)
	}
	st := boot.State()
	if !st.AuthRequired || st.BootstrapWindow || st.InsecureOverride || !st.HasAdmin {
		t.Fatalf("remote state wrong: %+v", st)
	}
	if boot.WindowOpen() {
		t.Fatal("remote listener must never open localhost window")
	}
	if err := boot.CreateFirstAdmin("x", "y"); err == nil {
		t.Fatal("remote first-admin creation succeeded")
	}
	// Explicit insecure override allows startup with warning state.
	bootInsecure, err := NewAuthBootstrap(store, BootstrapPolicy{Loopback: false, TLSEnabled: false, InsecureAllowRemote: true})
	if err != nil {
		t.Fatalf("insecure override rejected: %v", err)
	}
	if st := bootInsecure.State(); !st.InsecureOverride {
		t.Fatalf("insecure state missing override: %+v", st)
	}
	if bootInsecure.WindowOpen() {
		t.Fatal("insecure remote opened localhost window")
	}
}

func TestAuthBootstrapAdminGatedUserCreation(t *testing.T) {
	store, _ := OpenUserStore(filepath.Join(t.TempDir(), "users.json"))
	boot, err := NewAuthBootstrap(store, BootstrapPolicy{Loopback: true})
	if err != nil {
		t.Fatal(err)
	}
	// Cannot create a user via admin path before any admin exists.
	if err := boot.CreateUser(Principal{Name: "root", Roles: []string{"root"}}, User{Username: "bob"}, "pw"); err == nil {
		t.Fatal("admin creation succeeded with no stored admin")
	}
	if _, err := boot.CreateFirstAdminUser("root", "admin-pw"); err != nil {
		t.Fatal(err)
	}
	// Unauthenticated / non-admin principals blocked.
	if err := boot.CreateUser(Principal{}, User{Username: "bob"}, "pw"); err == nil {
		t.Fatal("empty principal allowed")
	}
	if err := boot.CreateUser(Principal{Name: "root", Roles: []string{"read"}}, User{Username: "bob"}, "pw"); err == nil {
		t.Fatal("non-admin principal allowed")
	}
	if err := boot.CreateUser(Principal{Name: "ghost", Roles: []string{"root"}}, User{Username: "bob"}, "pw"); err == nil {
		t.Fatal("unknown actor allowed")
	}
	// Authenticated admin (via AuthService) can create a second user.
	svc := NewAuthService(store)
	admin, err := svc.Authenticate(Credential{Username: "root", Source: "admin"}, []byte("admin-pw"))
	if err != nil {
		t.Fatal(err)
	}
	if err := boot.CreateUser(admin, User{Username: "bob", Roles: []string{"readWrite"}}, "bob-pw"); err != nil {
		t.Fatalf("authenticated admin user creation failed: %v", err)
	}
	if _, ok, _ := store.Lookup("bob"); !ok {
		t.Fatal("bob not created")
	}
	// Duplicate creation error propagates.
	if err := boot.CreateUser(admin, User{Username: "bob"}, "pw"); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("duplicate bob err=%v", err)
	}
	// Second non-admin authenticated user cannot create users.
	bobSvc := NewAuthService(store)
	bob, err := bobSvc.Authenticate(Credential{Username: "bob"}, []byte("bob-pw"))
	if err != nil {
		t.Fatal(err)
	}
	if err := boot.CreateUser(bob, User{Username: "carol"}, "pw"); err == nil {
		t.Fatal("non-admin authenticated user created a user")
	}
}

func TestAuthBootstrapOfflineCLIAndCollectionBackend(t *testing.T) {
	// Offline CLI path creates only the first admin.
	store, _ := OpenUserStore(filepath.Join(t.TempDir(), "users.json"))
	u, err := BootstrapAdminOffline(store, "admin", "pw1")
	if err != nil {
		t.Fatal(err)
	}
	if u.Username != "admin" || len(u.Roles) != 1 || u.Roles[0] != "root" {
		t.Fatalf("offline admin = %+v", u)
	}
	if _, err := BootstrapAdminOffline(store, "second", "pw2"); err == nil {
		t.Fatal("offline second user creation succeeded")
	}
	if _, err := BootstrapFirstAdmin(store, "second", "pw2"); err == nil {
		t.Fatal("BootstrapFirstAdmin alias allowed second user")
	}

	// Canonical admin.system.users collection backend (fake collection).
	if SystemUsersNamespace != "admin.system.users" {
		t.Fatalf("system users namespace = %q", SystemUsersNamespace)
	}
	coll := &fakeUserCollection{users: nil}
	cstore, err := OpenUserStoreWithCollection(coll)
	if err != nil {
		t.Fatal(err)
	}
	if cstore.Count() != 0 || cstore.AuthzEpoch() != 1 {
		t.Fatalf("new collection store state: count=%d epoch=%d", cstore.Count(), cstore.AuthzEpoch())
	}
	cboot, err := NewAuthBootstrap(cstore, BootstrapPolicy{Loopback: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cboot.CreateFirstAdminUser("root", "pw"); err != nil {
		t.Fatalf("collection first admin: %v", err)
	}
	if len(coll.users) != 1 || coll.saveCalls == 0 {
		t.Fatalf("collection backend not persisted: %+v saves=%d", coll.users, coll.saveCalls)
	}
	// Reopen from the same collection retains admin and closes the window.
	cstore2, err := OpenUserStoreWithCollection(coll)
	if err != nil {
		t.Fatal(err)
	}
	cboot2, err := NewAuthBootstrap(cstore2, BootstrapPolicy{Loopback: true})
	if err != nil {
		t.Fatal(err)
	}
	if cboot2.WindowOpen() || !cboot2.State().HasAdmin {
		t.Fatalf("collection reopen state: %+v", cboot2.State())
	}
	if _, ok, _ := cstore2.Lookup("root"); !ok {
		t.Fatal("root missing after collection reopen")
	}
	if _, err := BootstrapAdminOffline(cstore2, "second", "pw"); err == nil {
		t.Fatal("offline second admin on collection succeeded")
	}
	// Web/embedded fallback path with directory argument.
	dirStore, err := OpenUserStore(t.TempDir())
	if err != nil {
		t.Fatalf("embedded dir store: %v", err)
	}
	if !strings.HasSuffix(dirStore.Path(), "users.json") {
		t.Fatalf("embedded dir store path = %q", dirStore.Path())
	}
	if dirStore.AuthzEpoch() < 1 {
		t.Fatalf("embedded epoch = %d", dirStore.AuthzEpoch())
	}
	// Epoch increments and persists through mutations.
	s2, _ := OpenUserStore(filepath.Join(t.TempDir(), "u.json"))
	e0 := s2.AuthzEpoch()
	if err := s2.CreateUser(User{Username: "a", Roles: []string{"read"}}, "pw"); err != nil {
		t.Fatal(err)
	}
	e1 := s2.AuthzEpoch()
	if e1 != e0+1 {
		t.Fatalf("epoch after create = %d want %d", e1, e0+1)
	}
	if err := s2.UpdateUser(User{Username: "a", Roles: []string{"readWrite"}}, ""); err != nil {
		t.Fatal(err)
	}
	e2 := s2.AuthzEpoch()
	if e2 != e1+1 {
		t.Fatalf("epoch after update = %d", e2)
	}
	if err := s2.DropUser("a"); err != nil {
		t.Fatal(err)
	}
	e3 := s2.AuthzEpoch()
	if e3 != e2+1 {
		t.Fatalf("epoch after drop = %d", e3)
	}
	reopened, err := OpenUserStore(s2.Path())
	if err != nil {
		t.Fatal(err)
	}
	if reopened.AuthzEpoch() != e3 {
		t.Fatalf("epoch after reopen = %d want %d", reopened.AuthzEpoch(), e3)
	}
}

func TestAuthBootstrapConcurrentFirstAdminRace(t *testing.T) {
	store, _ := OpenUserStore(filepath.Join(t.TempDir(), "users.json"))
	boot, err := NewAuthBootstrap(store, BootstrapPolicy{Loopback: true})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var successes int32
	var mu sync.Mutex
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			if _, err := boot.CreateFirstAdminUser("root", "pw"); err == nil {
				mu.Lock()
				successes++
				mu.Unlock()
			}
		}(g)
	}
	wg.Wait()
	if successes != 1 {
		t.Fatalf("concurrent first-admin creations succeeded %d times, want 1", successes)
	}
	if store.Count() != 1 || !store.HasAdmin() {
		t.Fatalf("store state after race: count=%d hasAdmin=%v", store.Count(), store.HasAdmin())
	}
}

type fakeUserCollection struct {
	mu        sync.Mutex
	users     []User
	saveCalls int
}

func (f *fakeUserCollection) LoadUsers() ([]User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]User, len(f.users))
	for i := range f.users {
		out[i] = cloneUser(f.users[i])
	}
	return out, nil
}

func (f *fakeUserCollection) SaveUsers(users []User) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.saveCalls++
	f.users = make([]User, len(users))
	for i := range users {
		f.users[i] = cloneUser(users[i])
	}
	return nil
}

func TestCredentialLifecycleAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	cred := Credential{Username: "device-owner"}
	store, err := OpenUserStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.CreateUser(User{Username: cred.Username, CustomData: []byte(`{"team":"one"}`)}, "secret-not-stored"); err != nil {
		t.Fatal(err)
	}
	if err = store.GrantRoles(cred, "read", "write", "read"); err != nil {
		t.Fatal(err)
	}
	if err = store.RevokeRoles(cred, "write"); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(500, 0)
	wiped := false
	var events []AuthEvent
	options := AuthOptions{Now: func() time.Time { return now }, Audit: func(e AuthEvent) { events = append(events, e) }, WipeDevice: func(c Credential, id string) error {
		wiped = c == cred && id == "device"
		return nil
	}}
	service := NewAuthService(store, options)
	api, key, err := service.IssueAPIKey(cred, "device")
	if err != nil || key.Hash != "" {
		t.Fatalf("API key issued: %v", err)
	}
	token, err := service.IssueSession(cred, "device", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	expiring, err := service.IssueSession(cred, "other", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(store.Path())
	if err != nil || strings.Contains(string(raw), api) || strings.Contains(string(raw), token) || strings.Contains(string(raw), "secret-not-stored") || !strings.Contains(string(raw), `"SCRAM-SHA-256"`) {
		t.Fatal("unexpected persisted authentication material")
	}
	reopened, err := OpenUserStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	service = NewAuthService(reopened, options)
	if principal, err := service.AuthenticateAPIKey(api, "127.0.0.1"); err != nil || len(principal.Roles) != 1 || principal.Roles[0] != "read" {
		t.Fatalf("API auth %+v %v", principal, err)
	}
	if p, err := service.AuthenticateSession(token, ""); err != nil || p.Name != cred.Username {
		t.Fatalf("session auth %+v %v", p, err)
	}
	if p, err := service.Authenticate(cred, []byte("secret-not-stored")); err != nil || p.Name != cred.Username {
		t.Fatalf("SCRAM-backed auth %+v %v", p, err)
	}
	now = now.Add(time.Second)
	if _, err = service.AuthenticateSession(expiring, ""); err == nil {
		t.Fatal("expired token authenticated")
	}
	other, err := service.IssueSession(cred, "other", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err = reopened.RevokeSession(cred, other); err != nil {
		t.Fatal(err)
	}
	if _, err = service.AuthenticateSession(other, ""); err == nil {
		t.Fatal("revoked session authenticated")
	}
	if err = service.RevokeDevice(cred, "device"); err != nil || !wiped {
		t.Fatalf("wipe %v %v", wiped, err)
	}
	if _, err = service.AuthenticateAPIKey(api, ""); err == nil {
		t.Fatal("revoked device API key authenticated")
	}
	if _, err = service.AuthenticateSession(token, ""); err == nil {
		t.Fatal("revoked device session authenticated")
	}
	info, err := reopened.UsersInfo(cred.Username)
	if err != nil || len(info) != 1 || info[0].APIKeys[0].Hash != "" || info[0].Mechanisms != nil || len(info[0].Sessions) != 0 || info[0].AuthzEpoch <= 1 {
		t.Fatalf("public user info %+v %v", info, err)
	}
	var custom map[string]string
	if err = json.Unmarshal(info[0].CustomData, &custom); err != nil || custom["team"] != "one" {
		t.Fatalf("wrong user custom data %q: %v", info[0].CustomData, err)
	}
	independent, record, err := service.IssueAPIKey(cred, "")
	if err != nil {
		t.Fatal(err)
	}
	if err = reopened.RevokeAPIKey(cred, record.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = service.AuthenticateAPIKey(independent, ""); err == nil {
		t.Fatal("revoked API key authenticated")
	}
	if len(events) == 0 {
		t.Fatal("authentication audit hooks not invoked")
	}
}

func TestArgon2idSecretAndBoundedVerifier(t *testing.T) {
	verifier, err := HashSecret([]byte("non-wire"))
	if err != nil || VerifySecret([]byte("different"), verifier) || !VerifySecret([]byte("non-wire"), verifier) {
		t.Fatalf("Argon2id verification failed: %v", err)
	}
	if VerifySecret([]byte("non-wire"), strings.Replace(verifier, "65536", "999999999", 1)) {
		t.Fatal("unbounded verifier accepted")
	}
}

func TestAuthThrottlePerUserAndPerIP(t *testing.T) {
	store, err := OpenUserStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cred := Credential{Username: "person"}
	if err = store.CreateUser(User{Username: cred.Username}, "correct"); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(500, 0)
	service := NewAuthService(store, AuthOptions{Now: func() time.Time { return now }})
	for range 5 {
		if _, err = service.AuthenticateFromIP(cred, []byte("bad"), "127.0.0.1:1000"); !core.IsKind(err, core.KindValidation) {
			t.Fatalf("failure %v", err)
		}
	}
	if _, err = service.AuthenticateFromIP(cred, []byte("correct"), "127.0.0.2:443"); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("distributed attack wasn't throttled %v", err)
	}
	now = now.Add(time.Second)
	if _, err = service.Authenticate(cred, []byte("correct")); err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		attempt, err := service.BeginAttempt(Credential{Username: fmt.Sprintf("user-%d", i)}, "127.0.0.3:1234", "scram")
		if err != nil {
			t.Fatal(err)
		}
		attempt(false)
	}
	if _, err = service.BeginAttempt(Credential{Username: "elsewhere"}, "127.0.0.3:4321", "scram"); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("IP throttle %v", err)
	}
}

func TestUserStoreMigratesLegacySCRAMRecord(t *testing.T) {
	dir := t.TempDir()
	verifier, err := DeriveSCRAM("legacy-password", []byte("legacy-salt-1234"), DefaultSCRAMIterations)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "users.json")
	legacy := User{Username: "legacy", Source: "admin", Salt: verifier.Salt, Iterations: verifier.Iterations, StoredKey: verifier.StoredKey, ServerKey: verifier.ServerKey}
	b, err := json.Marshal(userFile{Version: 1, Users: []User{legacy}})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	store, err := OpenUserStore(path)
	if err != nil {
		t.Fatal(err)
	}
	cred := Credential{Username: "legacy"}
	if _, err = NewAuthService(store).Authenticate(cred, []byte("legacy-password")); err != nil {
		t.Fatal(err)
	}
	if err = store.GrantRoles(cred, "read"); err != nil {
		t.Fatal(err)
	}
	store, err = OpenUserStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if p, err := NewAuthService(store).Authenticate(cred, []byte("legacy-password")); err != nil || len(p.Roles) != 1 || p.Roles[0] != "read" {
		t.Fatalf("migrated user %+v %v", p, err)
	}
}
