package server

import (
	"crypto/tls"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/protocol"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

func TestSecurityAdminTokenCookieFlagsAndAIDefaults(t *testing.T) {
	// Defaults: AI off, admin cookie secure+HttpOnly+Strict, no token hash.
	def := DefaultOptions()
	if def.AIEnabled || def.AISemanticCache || def.AIProvider != "" {
		t.Fatalf("AI features default must be off: %+v", def)
	}
	if !def.AdminCookieSecure || !strings.EqualFold(def.AdminCookieSameSite, "Strict") {
		t.Fatalf("admin cookie defaults insecure: %+v", def)
	}
	c := def.AdminSessionCookie("tok")
	if !c.HttpOnly || !c.Secure || c.SameSite != http.SameSiteStrictMode {
		t.Fatalf("default admin cookie attrs = %+v", c)
	}

	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "admin.token")
	raw := "admin-token-with-sufficient-entropy-42"
	if err := os.WriteFile(tokenPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	opts, err := ParseArgs([]string{"--admin-token-file", tokenPath, "--admin-cookie-name", "mkdocument_ui"}, envLookup(nil))
	if err != nil {
		t.Fatalf("ParseArgs: %v", err)
	}
	if opts.AdminTokenHash == "" || strings.Contains(opts.AdminTokenHash, raw) {
		t.Fatalf("admin token hash = %q", opts.AdminTokenHash)
	}
	if !strings.HasPrefix(opts.AdminTokenHash, "$argon2id$") {
		t.Fatalf("admin token must be stored/validated as Argon2id hash, got %q", opts.AdminTokenHash)
	}
	cookie := opts.AdminSessionCookie("abc")
	if cookie.Name != "mkdocument_ui" || !cookie.HttpOnly || !cookie.Secure || cookie.SameSite != http.SameSiteStrictMode {
		t.Fatalf("admin cookie = %+v", cookie)
	}
	// Non-Strict SameSite and insecure non-loopback cookies are rejected.
	if _, err := ParseArgs([]string{"--admin-cookie-samesite", "lax"}, envLookup(nil)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("SameSite=lax err = %v", err)
	}
	if _, err := ParseArgs([]string{"--admin-cookie-secure=false", "--bind", "0.0.0.0:27017", "--insecure-allow-remote"}, envLookup(nil)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("insecure remote cookie err = %v", err)
	}

	// AI features require explicit opt-in plus a configured provider.
	if _, err := ParseArgs([]string{"--enable-ai"}, envLookup(nil)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("--enable-ai without provider err = %v", err)
	}
	if _, err := ParseArgs([]string{"--ai-semantic-cache"}, envLookup(nil)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("semantic cache without enable err = %v", err)
	}
	aiOpts, err := ParseArgs([]string{"--enable-ai", "--ai-provider", "mock", "--ai-semantic-cache"}, envLookup(nil))
	if err != nil {
		t.Fatalf("explicit AI config rejected: %v", err)
	}
	if !aiOpts.AIEnabled || !aiOpts.AISemanticCache || aiOpts.AIProvider != "mock" {
		t.Fatalf("AI opts = %+v", aiOpts)
	}

	// A node started with defaults reports AI disabled.
	n := startTestNode(t, nil)
	defer stopTestNode(t, n)
	if n.Options.AIEnabled || n.Options.AIEnabledNow() {
		t.Fatalf("node AI enabled without config")
	}
}

func TestSecuritySecureDefaultsE2EAndWireAuthBypass(t *testing.T) {
	// Non-loopback without TLS/auth is rejected at parse and start.
	if _, err := ParseArgs([]string{"--bind", "0.0.0.0:27017"}, envLookup(nil)); err == nil {
		t.Fatal("non-loopback without TLS/auth parsed")
	}
	opts := testNodeOptions(t)
	opts.Config.Listen = []string{"0.0.0.0:0"}
	if _, err := StartNode(opts); err == nil {
		t.Fatal("non-loopback node started without TLS/auth")
	}

	// With an existing admin user and TLS, non-loopback secure defaults apply:
	// auth is required and the listener speaks TLS.
	dir := t.TempDir()
	store, err := security.OpenUserStore(filepath.Join(dir, "users.json"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := security.BootstrapAdminOffline(store, "root", "correct-horse-battery"); err != nil {
		t.Fatalf("BootstrapAdminOffline: %v", err)
	}
	certPEM, keyPEM, err := security.GenerateSelfSignedCert("localhost", []string{"localhost"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	secureOpts := DefaultOptions()
	secureOpts.Config.DataDir = dir
	secureOpts.Config.Listen = []string{"127.0.0.1:0"}
	secureOpts.TLSCert = certPath
	secureOpts.TLSKey = keyPath
	n, err := StartNode(secureOpts)
	if err != nil {
		t.Fatalf("StartNode with existing users + TLS: %v", err)
	}
	if !n.AuthState.AuthRequired {
		t.Fatalf("auth must be required when users exist: %+v", n.AuthState)
	}
	// Wire bypass: unauthenticated command is rejected with 13 before reaching
	// the engine, while hello remains available.
	conn, err := tls.Dial("tcp", n.Addr().String(), &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13})
	if err != nil {
		t.Fatalf("TLS dial: %v", err)
	}
	findReply := testSendCommand(t, conn, 1, core.Document{
		{Key: "find", Value: core.Value{Kind: core.KindString, Str: "users"}},
		{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "app"}},
	})
	if replyOK(t, findReply) != 0 {
		t.Fatalf("unauthenticated find succeeded: %v", findReply)
	}
	if code, ok := testDocGet(findReply, "code"); !ok || code.Int32 != int32(protocol.CodeUnauthorized) {
		t.Fatalf("unauthenticated find code = %+v ok=%v, want %d", code, ok, protocol.CodeUnauthorized)
	}
	helloReply := testSendCommand(t, conn, 2, core.Document{
		{Key: "hello", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	})
	if replyOK(t, helloReply) != 1 {
		t.Fatalf("hello failed under auth: %v", helloReply)
	}
	_ = conn.Close()
	stopTestNode(t, n)

	// Loopback with no users defaults to auth off (localhost first-admin window).
	loopDir := t.TempDir()
	loopOpts := DefaultOptions()
	loopOpts.Config.DataDir = loopDir
	loopOpts.Config.Listen = []string{"127.0.0.1:0"}
	nLoop, err := StartNode(loopOpts)
	if err != nil {
		t.Fatal(err)
	}
	if nLoop.AuthState.AuthRequired || !nLoop.AuthState.BootstrapWindow {
		t.Fatalf("loopback defaults state = %+v", nLoop.AuthState)
	}
	loopConn, err := net.DialTimeout("tcp", nLoop.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	loopFind := testSendCommand(t, loopConn, 1, core.Document{
		{Key: "find", Value: core.Value{Kind: core.KindString, Str: "users"}},
		{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "app"}},
	})
	if replyOK(t, loopFind) != 1 {
		t.Fatalf("loopback default find failed: %v", loopFind)
	}
	_ = loopConn.Close()
	stopTestNode(t, nLoop)
}
