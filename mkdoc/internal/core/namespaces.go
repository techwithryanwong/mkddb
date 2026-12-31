package core

import "strings"

// Reserved system databases and collections (task M2-16, audit G7).
// These are owned by the server/engine, hidden from users where applicable, and
// protected from user DDL. Persisted system collections use a dedicated catalog
// entry (not a normal user collection) once M2-08 wires this in.
const (
	SystemDBAdmin  = "admin"
	SystemDBLocal  = "local"
	SystemDBConfig = "config"
)

// ReservedSystemCollections lists well-known system collection names. Some are
// per-database; callers should use IsSystemCollection/IsReservedCollection.
var ReservedSystemCollections = []string{
	"oplog.rs",
	"_sync_scopes",
	"system.profile",
	"system.users",
	"system.indexes",
	"__keyVault",
	"sync_sessions",
	"idempotency",
	"purge_log",
}

// IsSystemDatabase reports whether name is a reserved system database.
func IsSystemDatabase(name string) bool {
	switch name {
	case SystemDBAdmin, SystemDBLocal, SystemDBConfig:
		return true
	default:
		return false
	}
}

// IsSystemCollection reports whether db.coll is an engine-owned system
// namespace (including per-db system.* and local.oplog.rs / encryption vault).
func IsSystemCollection(db, coll string) bool {
	if IsReservedCollection(coll) {
		return true
	}
	if db == SystemDBLocal && coll == "oplog.rs" {
		return true
	}
	if coll == "__keyVault" {
		return true
	}
	return strings.HasPrefix(coll, "system.")
}

// IsReservedCollection reports whether coll is reserved in any database.
func IsReservedCollection(coll string) bool {
	for _, c := range ReservedSystemCollections {
		if coll == c {
			return true
		}
	}
	if strings.HasPrefix(coll, "system.") {
		return true
	}
	return false
}

// ValidateDatabaseName validates a user database name (MongoDB-like subset:
// non-empty, <= 63 bytes, no / \ . " $ * < > : | ? NUL or whitespace-only).
// Exact MongoDB limits are pinned by task M2-18 tests.
func ValidateDatabaseName(name string) error {
	if name == "" {
		return Newf(KindValidation, "database name must not be empty")
	}
	if len(name) > 63 {
		return Newf(KindValidation, "database name too long (%d > 63 bytes)", len(name))
	}
	if strings.ContainsAny(name, `/\."$*<>:|?`+"\x00") {
		return Newf(KindValidation, "invalid character in database name %q", name)
	}
	return nil
}

// ValidateCollectionName validates a user collection name (non-empty, <= 120
// bytes, no NUL, no '$' unless a reserved system collection, and must not start
// with "system." for user DDL).
func ValidateCollectionName(db, coll string) error {
	if coll == "" {
		return Newf(KindValidation, "collection name must not be empty")
	}
	if len(coll) > 120 {
		return Newf(KindValidation, "collection name too long (%d > 120 bytes)", len(coll))
	}
	if strings.ContainsRune(coll, '\x00') {
		return Newf(KindValidation, "invalid NUL in collection name")
	}
	if IsSystemCollection(db, coll) {
		return Newf(KindValidation, "collection name %q is reserved", coll)
	}
	if strings.ContainsRune(coll, '$') {
		return Newf(KindValidation, "invalid '$' in user collection name %q", coll)
	}
	if strings.HasPrefix(coll, "system.") {
		return Newf(KindValidation, "user collection name must not start with %q", "system.")
	}
	return nil
}
