package main

import (
	"os"
	"path/filepath"
	"testing"

	"world.local/playground/internal/mkddb/mysqlwire"
)

func TestExternalAuthCLIHelpers(t *testing.T) {
	dir := t.TempDir()
	accountsFile := filepath.Join(dir, "pam-accounts.txt")
	if err := os.WriteFile(accountsFile, []byte("# comment\nalice:secret\nbob:pa:ss\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	accounts, err := parsePAMAccountsFile(accountsFile)
	if err != nil {
		t.Fatalf("parsePAMAccountsFile: %v", err)
	}
	if accounts["alice"] != "secret" || accounts["bob"] != "pa:ss" || len(accounts) != 2 {
		t.Fatalf("parsed accounts=%v", accounts)
	}
	badFile := filepath.Join(dir, "bad.txt")
	if err := os.WriteFile(badFile, []byte("missing-colon\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := parsePAMAccountsFile(badFile); err == nil {
		t.Fatal("expected error for malformed PAM accounts file")
	}
	urls := splitCSVFlag("ldap://a:389, ldap://b:636,,")
	if len(urls) != 2 || urls[0] != "ldap://a:389" || urls[1] != "ldap://b:636" {
		t.Fatalf("splitCSVFlag=%v", urls)
	}

	srv := mysqlwire.NewServer(nil, "127.0.0.1:0")
	defer srv.Close()
	if err := applyCLIExternalAuth(srv, cliExternalAuthConfig{ldapSet: true}); err == nil {
		t.Fatal("expected LDAP config error without URLs")
	}
	if err := applyCLIExternalAuth(srv, cliExternalAuthConfig{
		pamSet:          true,
		pamService:      "mysql",
		pamAccountsFile: accountsFile,
	}); err != nil {
		t.Fatalf("configure PAM from CLI: %v", err)
	}
	if err := applyCLIExternalAuth(srv, cliExternalAuthConfig{kerberosSet: true}); err == nil {
		t.Fatal("expected Kerberos config error without verify command")
	}
}
