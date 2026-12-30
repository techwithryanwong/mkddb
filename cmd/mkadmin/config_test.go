package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadConfigFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mkadmin.json")
	content := `{
  "listen": "127.0.0.1:9090",
  "dsn": "root@tcp(127.0.0.1:3306)/",
  "read_only": true,
  "max_rows": 250,
  "query_timeout": "12s",
  "audit_log": "/tmp/audit.log",
  "audit_log_max_mb": 5,
  "slow_query_log": "/tmp/slow.log",
  "users_file": "/tmp/users.json",
  "login_max_attempts": 7,
  "login_window": "5m",
  "login_lockout": "90s"
}`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	fc, err := loadConfigFile(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if fc.Listen != "127.0.0.1:9090" || fc.DSN != "root@tcp(127.0.0.1:3306)/" || fc.ReadOnly == nil || !*fc.ReadOnly {
		t.Fatalf("config parse: %+v", fc)
	}
	if fc.MaxRows == nil || *fc.MaxRows != 250 || fc.SlowQueryLog != "/tmp/slow.log" || fc.UsersFile != "/tmp/users.json" {
		t.Fatalf("config fields: %+v", fc)
	}
	d, err := parseDurationConfig("query_timeout", fc.QueryTimeout)
	if err != nil || d != 12*time.Second {
		t.Fatalf("query_timeout = %v err=%v", d, err)
	}
	if d, err := parseDurationConfig("login_lockout", fc.LoginLockout); err != nil || d != 90*time.Second {
		t.Fatalf("login_lockout = %v err=%v", d, err)
	}
	if _, err := parseDurationConfig("bad", "not-a-duration"); err == nil {
		t.Fatal("expected invalid duration error")
	}
	// Unknown keys are rejected.
	if err := os.WriteFile(path, []byte(`{"unknown_key": 1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfigFile(path); err == nil {
		t.Fatal("expected unknown key error")
	}
	// Missing file is an error; empty path falls back to env/nil.
	os.Unsetenv("MKADMIN_CONFIG")
	if fc, err := loadConfigFile(""); err != nil || fc != nil {
		t.Fatalf("empty config path: %+v err=%v", fc, err)
	}
	if _, err := loadConfigFile(filepath.Join(dir, "missing.json")); err == nil {
		t.Fatal("expected missing config error")
	}
}
