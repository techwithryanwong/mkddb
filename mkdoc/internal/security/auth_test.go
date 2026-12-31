package security

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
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
