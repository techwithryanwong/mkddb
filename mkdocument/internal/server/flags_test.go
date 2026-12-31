package server

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeTempConfigFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mkdocument.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func envLookup(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

func TestFlagsHelpOutput(t *testing.T) {
	_, err := ParseArgs([]string{"--help"}, envLookup(nil))
	if !errors.Is(err, ErrHelp) {
		t.Fatalf("--help err = %v, want ErrHelp", err)
	}
	out := Usage()
	for _, want := range []string{
		"mkdocumentd", "--data-dir", "--bind", "--mode", "--config", "--tls-cert",
		"--tls-key", "--insecure-allow-remote", "--admin-token-file",
		"--admin-cookie-samesite", "--enable-ai", "--ai-provider",
		"--command-pool-size", "--help",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("usage output missing %q:\n%s", want, out)
		}
	}
	// -h also requests help.
	if _, err := ParseArgs([]string{"-h"}, envLookup(nil)); !errors.Is(err, ErrHelp) {
		t.Fatalf("-h err = %v", err)
	}
}

func TestFlagsEnvConfigPrecedence(t *testing.T) {
	cfgPath := writeTempConfigFile(t, `{
		"data_dir": "/tmp/from-file",
		"hot_max_bytes": 2048,
		"listen": ["127.0.0.1:28001"],
		"max_connections": 77
	}`)
	env := map[string]string{
		"MKDOCUMENT_DATA_DIR":        "/tmp/from-env",
		"MKDOCUMENT_HOT_MAX_BYTES":   "4096",
		"MKDOCUMENT_LISTEN":          "127.0.0.1:28002",
		"MKDOCUMENT_MAX_CONNECTIONS": "88",
	}
	opts, err := ParseArgs([]string{
		"--config", cfgPath,
		"--data-dir", "/tmp/from-flag",
		"--hot-max-bytes=8192",
		"--query-timeout", "12s",
		"--max-connections", "99",
	}, envLookup(env))
	if err != nil {
		t.Fatalf("ParseArgs: %v", err)
	}
	if opts.Config.DataDir != "/tmp/from-flag" {
		t.Fatalf("data_dir = %q, want flag", opts.Config.DataDir)
	}
	if opts.Config.HotMaxBytes != 8192 {
		t.Fatalf("hot_max_bytes = %d, want flag 8192", opts.Config.HotMaxBytes)
	}
	// --max-connections flag beats env 88.
	if opts.Config.MaxConnections != 99 {
		t.Fatalf("max_connections = %d, want flag 99", opts.Config.MaxConnections)
	}
	// Env beats file for listen.
	if len(opts.Config.Listen) != 1 || opts.Config.Listen[0] != "127.0.0.1:28002" {
		t.Fatalf("listen = %v, want env 127.0.0.1:28002", opts.Config.Listen)
	}
	if opts.Config.QueryTimeout != 12*time.Second {
		t.Fatalf("query_timeout = %s, want 12s", opts.Config.QueryTimeout)
	}
	// Untouched fields keep defaults.
	def := coreDefaultConfigForTest()
	if opts.Config.DocMaxBytes != def.DocMaxBytes || opts.Config.MemoryBudgetBytes != def.MemoryBudgetBytes {
		t.Fatalf("defaults lost: %+v", opts.Config)
	}

	// File-only values apply when env/flag absent.
	opts2, err := ParseArgs([]string{"--config=" + cfgPath}, envLookup(nil))
	if err != nil {
		t.Fatal(err)
	}
	if opts2.Config.DataDir != "/tmp/from-file" || opts2.Config.HotMaxBytes != 2048 || opts2.Config.MaxConnections != 77 {
		t.Fatalf("file values not applied: %+v", opts2.Config)
	}
	if opts2.ConfigFile != cfgPath {
		t.Fatalf("ConfigFile = %q", opts2.ConfigFile)
	}

	// MKDOCUMENT_CONFIG env selects config file when --config absent.
	opts3, err := ParseArgs(nil, envLookup(map[string]string{"MKDOCUMENT_CONFIG": cfgPath}))
	if err != nil {
		t.Fatal(err)
	}
	if opts3.Config.DataDir != "/tmp/from-file" {
		t.Fatalf("MKDOCUMENT_CONFIG env not applied: %+v", opts3.Config)
	}
}

func coreDefaultConfigForTest() (def struct {
	DocMaxBytes       int
	MemoryBudgetBytes int64
}) {
	opts := DefaultOptions()
	return struct {
		DocMaxBytes       int
		MemoryBudgetBytes int64
	}{opts.Config.DocMaxBytes, opts.Config.MemoryBudgetBytes}
}

func TestFlagsSecurityDefaultsAndTLS(t *testing.T) {
	// Default is loopback with auto auth and TLS disabled.
	opts, err := ParseArgs(nil, envLookup(nil))
	if err != nil {
		t.Fatal(err)
	}
	if opts.AuthMode != AuthAuto || opts.IsNonLoopback() {
		t.Fatalf("defaults auth=%s nonLoopback=%v", opts.AuthMode, opts.IsNonLoopback())
	}
	if AllLoopback(opts.Config.Listen) != true {
		t.Fatalf("default listen should be loopback: %v", opts.Config.Listen)
	}

	cases := []struct {
		name    string
		args    []string
		wantErr bool
	}{
		{"non-loopback without tls rejected", []string{"--bind", "0.0.0.0:27017"}, true},
		{"non-loopback auth disabled rejected", []string{"--bind", "0.0.0.0:27017", "--auth", "disabled"}, true},
		{"non-loopback tls configured accepted", []string{"--bind", "0.0.0.0:27017", "--tls-cert", "/tmp/cert.pem", "--tls-key", "/tmp/key.pem"}, false},
		{"non-loopback insecure override accepted", []string{"--bind", "0.0.0.0:27017", "--insecure-allow-remote"}, false},
		{"tls cert without key rejected", []string{"--tls-cert", "/tmp/cert.pem"}, true},
		{"tls key without cert rejected", []string{"--tls-key", "/tmp/key.pem"}, true},
		{"tls ca without cert rejected", []string{"--tls-ca", "/tmp/ca.pem"}, true},
		{"client cert without ca rejected", []string{"--tls-require-client-cert"}, true},
		{"invalid auth mode", []string{"--auth", "maybe"}, true},
		{"invalid bind empty", []string{"--bind", " , "}, true},
		{"ipv6 loopback accepted", []string{"--bind", "[::1]:27017"}, false},
		{"empty host bind is non-loopback", []string{"--bind", ":27017"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseArgs(tc.args, envLookup(nil))
			if tc.wantErr && err == nil {
				t.Fatalf("args %v expected error", tc.args)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("args %v unexpected error: %v", tc.args, err)
			}
		})
	}

	// Explicit auth required on loopback is allowed and reflected.
	reqOpts, err := ParseArgs([]string{"--auth", "required"}, envLookup(nil))
	if err != nil || reqOpts.AuthMode != AuthRequired {
		t.Fatalf("auth required opts=%+v err=%v", reqOpts, err)
	}
	disOpts, err := ParseArgs([]string{"--auth", "disabled"}, envLookup(nil))
	if err != nil || disOpts.AuthMode != AuthDisabled {
		t.Fatalf("auth disabled opts=%+v err=%v", disOpts, err)
	}

	// Mode parsing and runtime flags.
	withMode, err := ParseArgs([]string{"--mode", "shard", "--workers", "4", "--command-pool-size", "8", "--command-pool-timeout", "250ms"}, envLookup(nil))
	if err != nil {
		t.Fatal(err)
	}
	if withMode.Mode != ModeShard || withMode.Workers != 4 || withMode.CommandPoolSize != 8 || withMode.CommandPoolTimeout != 250*time.Millisecond {
		t.Fatalf("parsed runtime opts = %+v", withMode)
	}
	if _, err := ParseArgs([]string{"--mode", "bogus"}, envLookup(nil)); err == nil {
		t.Fatal("invalid mode accepted")
	}
	if _, err := ParseArgs([]string{"--workers", "0"}, envLookup(nil)); err == nil {
		t.Fatal("workers 0 accepted")
	}
}

func TestFlagsAdminTokenCookieAndAI(t *testing.T) {
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "admin.token")
	rawToken := "super-secret-admin-token-0123456789"
	if err := os.WriteFile(tokenPath, []byte(rawToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	opts, err := ParseArgs([]string{"--admin-token-file", tokenPath}, envLookup(nil))
	if err != nil {
		t.Fatalf("ParseArgs admin token: %v", err)
	}
	if opts.AdminTokenHash == "" || strings.Contains(opts.AdminTokenHash, rawToken) {
		t.Fatalf("admin token hash = %q (must not contain raw token)", opts.AdminTokenHash)
	}
	if !strings.HasPrefix(opts.AdminTokenHash, "$argon2id$") {
		t.Fatalf("admin token not hashed with Argon2id: %q", opts.AdminTokenHash)
	}
	cookie := opts.AdminSessionCookie("session-1")
	if cookie.Name != "mkdocument_admin" || !cookie.HttpOnly || !cookie.Secure || cookie.SameSite != http.SameSiteStrictMode {
		t.Fatalf("admin cookie attributes = %+v", cookie)
	}
	if cookie.Value != "session-1" || cookie.Path != "/" {
		t.Fatalf("admin cookie fields = %+v", cookie)
	}

	// Cookie SameSite must remain Strict; Secure cannot be disabled remotely.
	if _, err := ParseArgs([]string{"--admin-cookie-samesite", "lax"}, envLookup(nil)); err == nil {
		t.Fatal("SameSite=Lax accepted")
	}
	if _, err := ParseArgs([]string{"--admin-cookie-samesite", "None"}, envLookup(nil)); err == nil {
		t.Fatal("SameSite=None accepted")
	}
	if _, err := ParseArgs([]string{"--admin-cookie-secure=false", "--bind", "0.0.0.0:27017", "--insecure-allow-remote"}, envLookup(nil)); err == nil {
		t.Fatal("insecure admin cookie accepted on non-loopback")
	}
	loopOpts, err := ParseArgs([]string{"--admin-cookie-secure=false"}, envLookup(nil))
	if err != nil || loopOpts.AdminCookieSecure {
		t.Fatalf("loopback insecure cookie flag: opts=%+v err=%v", loopOpts, err)
	}

	// Token file permission and length checks.
	badPerm := filepath.Join(dir, "bad.token")
	if err := os.WriteFile(badPerm, []byte(rawToken), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseArgs([]string{"--admin-token-file", badPerm}, envLookup(nil)); err == nil {
		t.Fatal("world-readable token file accepted")
	}
	shortPath := filepath.Join(dir, "short.token")
	if err := os.WriteFile(shortPath, []byte("short"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseArgs([]string{"--admin-token-file", shortPath}, envLookup(nil)); err == nil {
		t.Fatal("short admin token accepted")
	}

	// AI features are disabled by default and require explicit provider config.
	def, err := ParseArgs(nil, envLookup(nil))
	if err != nil {
		t.Fatal(err)
	}
	if def.AIEnabled || def.AISemanticCache || def.AIProvider != "" {
		t.Fatalf("AI defaults not off: %+v", def)
	}
	if _, err := ParseArgs([]string{"--enable-ai"}, envLookup(nil)); err == nil {
		t.Fatal("--enable-ai without provider accepted")
	}
	if _, err := ParseArgs([]string{"--ai-semantic-cache"}, envLookup(nil)); err == nil {
		t.Fatal("semantic cache without enable accepted")
	}
	aiOpts, err := ParseArgs([]string{"--enable-ai", "--ai-provider", "mock", "--ai-semantic-cache"}, envLookup(nil))
	if err != nil {
		t.Fatalf("valid AI config rejected: %v", err)
	}
	if !aiOpts.AIEnabled || aiOpts.AIProvider != "mock" || !aiOpts.AISemanticCache {
		t.Fatalf("AI opts = %+v", aiOpts)
	}
	keyPath := filepath.Join(dir, "ai.key")
	if err := os.WriteFile(keyPath, []byte("mock-key"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseArgs([]string{"--enable-ai", "--ai-provider", "mock", "--ai-api-key-file", keyPath}, envLookup(nil)); err != nil {
		t.Fatalf("AI key file rejected: %v", err)
	}
	badKey := filepath.Join(dir, "ai-bad.key")
	if err := os.WriteFile(badKey, []byte("mock-key"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseArgs([]string{"--enable-ai", "--ai-provider", "mock", "--ai-api-key-file", badKey}, envLookup(nil)); err == nil {
		t.Fatal("world-readable AI key file accepted")
	}
}

func TestFlagsInvalidInputs(t *testing.T) {
	cases := [][]string{
		{"--nope"},
		{"--data-dir"},
		{"--max-connections", "abc"},
		{"--memory-budget-bytes", "NaN"},
		{"--query-timeout", "soon"},
		{"--snapshot-lease", "later"},
		{"--durability", "sometimes"},
		{"--background-maintenance", "maybe"},
		{"serve"},
		{"--bind"},
		{"--admin-session-ttl", "never"},
	}
	for _, args := range cases {
		if _, err := ParseArgs(args, envLookup(nil)); err == nil {
			t.Fatalf("args %v accepted, want error", args)
		}
	}
	if _, err := ParseArgs([]string{"--config", filepath.Join(t.TempDir(), "missing.json")}, envLookup(nil)); err == nil {
		t.Fatal("missing config file accepted")
	}
}
