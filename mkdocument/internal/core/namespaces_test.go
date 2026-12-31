package core

import (
	"strings"
	"testing"
)

func TestValidateDatabaseName(t *testing.T) {
	for _, s := range []string{"app", "my_db", "db-1", "A1"} {
		if err := ValidateDatabaseName(s); err != nil {
			t.Errorf("ValidateDatabaseName(%q) = %v, want nil", s, err)
		}
	}
	for _, bad := range []string{"", "   ", strings.Repeat("a", 64), "a/b", "a\\b", "a.b", "a\"b", "a$b", "a*b", "a<b", "a>b", "a:b", "a|b", "a?b", "a\x00b"} {
		if err := ValidateDatabaseName(bad); !IsKind(err, KindValidation) {
			t.Errorf("ValidateDatabaseName(%q) err=%v, want validation", bad, err)
		}
	}
	if err := ValidateDatabaseName(strings.Repeat("a", 63)); err != nil {
		t.Errorf("63-byte db name should be valid: %v", err)
	}
}

func TestValidateCollectionName(t *testing.T) {
	for _, s := range []string{"users", "users.archive", "_events", strings.Repeat("c", MaxCollectionNameBytes)} {
		if err := ValidateCollectionName("app", s); err != nil {
			t.Errorf("ValidateCollectionName(%q) = %v, want nil", s, err)
		}
	}
	bad := []string{
		"", strings.Repeat("c", MaxCollectionNameBytes+1), "a\x00b", "a$b",
		"system.users", "system.profile", "_sync_scopes", "oplog.rs", "__keyVault",
		"config.chunks",
	}
	for _, s := range bad {
		if err := ValidateCollectionName("app", s); !IsKind(err, KindValidation) {
			t.Errorf("ValidateCollectionName(%q) err=%v, want validation", s, err)
		}
	}
	if err := ValidateNamespace("admin", "users"); !IsKind(err, KindValidation) {
		t.Errorf("reserved db namespace DDL must be rejected: %v", err)
	}
	if err := ValidateNamespace("app", "users"); err != nil {
		t.Errorf("valid namespace rejected: %v", err)
	}
}

func TestReservedNamespaceClassification(t *testing.T) {
	for _, db := range []string{"admin", "local", "config"} {
		if !IsSystemDatabase(db) {
			t.Errorf("%s should be system database", db)
		}
	}
	if IsSystemDatabase("app") {
		t.Fatal("app should not be system database")
	}
	cases := []struct {
		db, coll string
		want     bool
	}{
		{"local", "oplog.rs", true},
		{"config", "chunks", true},
		{"config", "anything", true},
		{"admin", "system.users", true},
		{"app", "system.profile", true},
		{"app", "system.views", true},
		{"app", "_sync_scopes", true},
		{"app", "sync_sessions", true},
		{"app", "sessions", true},
		{"app", "idempotency", true},
		{"app", "purge_log", true},
		{"app", "users", false},
		{"encryption", "__keyVault", true},
	}
	for _, tc := range cases {
		if got := IsSystemCollection(tc.db, tc.coll); got != tc.want {
			t.Errorf("IsSystemCollection(%s,%s)=%v want %v", tc.db, tc.coll, got, tc.want)
		}
	}
	// Policy metadata.
	spec, ok := SystemCollectionPolicy("local", "oplog.rs")
	if !ok || !spec.Hidden || !spec.DDLProtected || spec.UserWritable {
		t.Fatalf("oplog policy = %+v ok=%v", spec, ok)
	}
	if !IsDDLProtected("admin", "system.users") || IsDDLProtected("app", "users") {
		t.Fatal("DDL protection mismatch")
	}
	if !IsHiddenNamespace("config", "chunks") || IsHiddenNamespace("app", "users") {
		t.Fatal("hidden namespace mismatch")
	}
	// Generic system.* fallback gets conservative protected policy.
	if spec, ok := SystemCollectionPolicy("app", "system.custom"); !ok || !spec.DDLProtected || !spec.Hidden {
		t.Fatalf("generic system policy = %+v ok=%v", spec, ok)
	}
}
