package mkadmin_test

import (
	"path/filepath"
	"testing"
	"time"

	"world.local/playground/internal/mkadmin"
)

func TestAccountStoreLifecycleAndPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "users.json")
	store, err := mkadmin.LoadAccountStore(path)
	if err == nil {
		t.Fatal("expected missing users file error")
	}
	store = mkadmin.NewAccountStore(path)
	if _, err := store.Create("admin", "adminpw", "admin"); err != nil {
		t.Fatalf("create admin: %v", err)
	}
	if _, err := store.Create("editor", "editorpw", "editor"); err != nil {
		t.Fatalf("create editor: %v", err)
	}
	if _, err := store.Create("viewer", "viewerpw", "readonly"); err != nil {
		t.Fatalf("create viewer: %v", err)
	}
	if _, err := store.Create("admin", "x", "admin"); err == nil {
		t.Fatal("expected duplicate account error")
	}
	if _, err := store.Create("bad role", "x", "superuser"); err == nil {
		t.Fatal("expected invalid username/role error")
	}
	if _, err := store.Create("someone", "x", "superuser"); err == nil {
		t.Fatal("expected invalid role error")
	}
	// Persistence round-trip.
	loaded, err := mkadmin.LoadAccountStore(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if loaded.Count() != 3 {
		t.Fatalf("loaded %d accounts, want 3", loaded.Count())
	}
	if acct, ok := loaded.Authenticate("editor", "editorpw"); !ok || acct.Role != mkadmin.RoleEditor {
		t.Fatalf("authenticate editor: %+v ok=%v", acct, ok)
	}
	if _, ok := loaded.Authenticate("editor", "wrong"); ok {
		t.Fatal("authenticate accepted wrong password")
	}
	// Disabled accounts cannot authenticate.
	disabled := true
	if _, err := loaded.Update("viewer", "", nil, &disabled); err != nil {
		t.Fatalf("disable viewer: %v", err)
	}
	if _, ok := loaded.Authenticate("viewer", "viewerpw"); ok {
		t.Fatal("disabled account authenticated")
	}
	// Cannot remove the last active admin.
	if _, err := loaded.Update("admin", "", strPtr(mkadmin.RoleEditor), nil); err == nil {
		t.Fatal("expected last-admin protection on demote")
	}
	if err := loaded.Delete("admin"); err == nil {
		t.Fatal("expected last-admin protection on delete")
	}
	// With two admins, one can be deleted/demoted.
	if _, err := loaded.Create("admin2", "pw2", "admin"); err != nil {
		t.Fatalf("create admin2: %v", err)
	}
	if _, err := loaded.Update("admin", "", strPtr(mkadmin.RoleEditor), nil); err != nil {
		t.Fatalf("demote admin: %v", err)
	}
	if err := loaded.Delete("editor"); err != nil {
		t.Fatalf("delete editor: %v", err)
	}
	// Password change works.
	if _, err := loaded.Update("admin2", "newpw", nil, nil); err != nil {
		t.Fatalf("update password: %v", err)
	}
	if _, ok := loaded.Authenticate("admin2", "newpw"); !ok {
		t.Fatal("new password failed")
	}
	if _, ok := loaded.Authenticate("admin2", "pw2"); ok {
		t.Fatal("old password still accepted")
	}
}

func strPtr(s string) *string { return &s }

func TestLoginLimiter(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	lim := mkadmin.NewLoginLimiter(3, time.Minute, 2*time.Minute)
	lim.SetClock(func() time.Time { return now })
	key := "user|127.0.0.1"
	if d := lim.Locked(key); d != 0 {
		t.Fatalf("unexpected lock: %v", d)
	}
	lim.Fail(key)
	lim.Fail(key)
	if d := lim.Locked(key); d != 0 {
		t.Fatalf("locked too early: %v", d)
	}
	lim.Fail(key)
	if d := lim.Locked(key); d <= 0 || d > 2*time.Minute {
		t.Fatalf("expected lock, got %v", d)
	}
	now = now.Add(time.Minute)
	if d := lim.Locked(key); d <= 0 {
		t.Fatalf("expected still locked, got %v", d)
	}
	now = now.Add(2 * time.Minute)
	if d := lim.Locked(key); d != 0 {
		t.Fatalf("expected lock expiry, got %v", d)
	}
	// Failures outside the window reset.
	lim.Fail(key)
	now = now.Add(2 * time.Minute)
	lim.Fail(key)
	lim.Fail(key)
	if d := lim.Locked(key); d != 0 {
		t.Fatalf("stale failures counted: %v", d)
	}
	lim.Fail(key)
	if d := lim.Locked(key); d <= 0 {
		t.Fatal("expected lock after 3 fresh failures")
	}
	lim.Reset(key)
	if d := lim.Locked(key); d != 0 {
		t.Fatalf("reset did not clear lock: %v", d)
	}
}
