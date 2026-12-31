package core

import "strings"

// Reserved system databases and collections (task M2-16, audit G7).
// These are owned by the server/engine, hidden from users where applicable, and
// protected from user DDL. Persisted system collections use a dedicated catalog
// entry (not a normal user collection) once M2-08 wires this in.
const (
	SystemDBAdmin      = "admin"
	SystemDBLocal      = "local"
	SystemDBConfig     = "config"
	SystemDBEncrypt    = "encryption"
	SystemCollOplog    = "oplog.rs"
	SystemCollScope    = "_sync_scopes"
	SystemCollProfile  = "system.profile"
	SystemCollUsers    = "system.users"
	SystemCollKeyVault = "__keyVault"
)

// ReservedSystemCollections lists well-known system collection names. Some are
// per-database; callers should use IsSystemCollection/IsReservedCollection.
var ReservedSystemCollections = []string{
	"oplog.rs",
	"_sync_scopes",
	"system.profile",
	"system.users",
	"system.indexes",
	"system.views",
	"__keyVault",
	"sync_sessions",
	"sessions",
	"idempotency",
	"purge_log",
}

// SystemCollectionSpec describes the classification and access/DDL policy for a
// reserved system collection (M2-16 user-visible / DDL-protection metadata).
type SystemCollectionSpec struct {
	Database     string // specific database, or "*" for any database
	Collection   string // collection name; suffix "*" means prefix match
	Hidden       bool   // hidden from listDatabases/listCollections
	DDLProtected bool   // user create/drop/rename denied
	UserReadable bool   // ordinary user CRUD/driver reads permitted
	UserWritable bool   // ordinary user writes permitted
	Purpose      string
}

// SystemCollections is the authoritative inventory of engine-owned collections.
var SystemCollections = []SystemCollectionSpec{
	{Database: SystemDBLocal, Collection: SystemCollOplog, Hidden: true, DDLProtected: true, UserReadable: false, UserWritable: false, Purpose: "replication oplog / change streams"},
	{Database: SystemDBConfig, Collection: "*", Hidden: true, DDLProtected: true, UserReadable: false, UserWritable: false, Purpose: "cluster/chunk configuration"},
	{Database: SystemDBAdmin, Collection: "system.users", Hidden: true, DDLProtected: true, UserReadable: false, UserWritable: false, Purpose: "user credentials"},
	{Database: SystemDBAdmin, Collection: "system.roles", Hidden: true, DDLProtected: true, UserReadable: false, UserWritable: false, Purpose: "RBAC roles"},
	{Database: SystemDBEncrypt, Collection: SystemCollKeyVault, Hidden: true, DDLProtected: true, UserReadable: false, UserWritable: false, Purpose: "encryption key vault"},
	{Database: "*", Collection: "_sync_scopes", Hidden: true, DDLProtected: true, UserReadable: false, UserWritable: false, Purpose: "offline sync scopes"},
	{Database: "*", Collection: "sync_sessions", Hidden: true, DDLProtected: true, UserReadable: false, UserWritable: false, Purpose: "offline sync sessions"},
	{Database: "*", Collection: "sessions", Hidden: true, DDLProtected: true, UserReadable: false, UserWritable: false, Purpose: "logical sessions"},
	{Database: "*", Collection: "idempotency", Hidden: true, DDLProtected: true, UserReadable: false, UserWritable: false, Purpose: "retryable write / sync idempotency"},
	{Database: "*", Collection: "purge_log", Hidden: true, DDLProtected: true, UserReadable: false, UserWritable: false, Purpose: "offline sync purge tombstones"},
	{Database: "*", Collection: "system.profile", Hidden: false, DDLProtected: true, UserReadable: true, UserWritable: false, Purpose: "profiler output"},
	{Database: "*", Collection: "system.indexes", Hidden: true, DDLProtected: true, UserReadable: false, UserWritable: false, Purpose: "legacy index catalog"},
	{Database: "*", Collection: "system.views", Hidden: true, DDLProtected: true, UserReadable: false, UserWritable: false, Purpose: "view definitions"},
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

// IsReservedDatabase reports whether name is a reserved database (including the
// encryption key-vault database). User DDL against it is protected.
func IsReservedDatabase(name string) bool {
	return IsSystemDatabase(name) || name == SystemDBEncrypt
}

// IsSystemCollection reports whether db.coll is an engine-owned system
// namespace (including per-db system.* and local.oplog.rs / encryption vault).
func IsSystemCollection(db, coll string) bool {
	if IsReservedCollection(coll) {
		return true
	}
	if db == SystemDBLocal && coll == SystemCollOplog {
		return true
	}
	if db == SystemDBConfig {
		return true
	}
	if db == SystemDBEncrypt && coll == SystemCollKeyVault {
		return true
	}
	if coll == SystemCollKeyVault {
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

// SystemCollectionPolicy returns the policy metadata for db.coll when it is a
// system namespace. The bool reports whether a matching entry exists (generic
// system.* names still return a conservative protected default).
func SystemCollectionPolicy(db, coll string) (SystemCollectionSpec, bool) {
	for _, spec := range SystemCollections {
		dbMatch := spec.Database == "*" || spec.Database == db
		if !dbMatch {
			continue
		}
		if spec.Collection == "*" {
			return spec, true
		}
		if strings.HasSuffix(spec.Collection, "*") {
			if strings.HasPrefix(coll, strings.TrimSuffix(spec.Collection, "*")) {
				return spec, true
			}
		} else if spec.Collection == coll {
			return spec, true
		}
	}
	if IsSystemCollection(db, coll) {
		return SystemCollectionSpec{
			Database:     db,
			Collection:   coll,
			Hidden:       true,
			DDLProtected: true,
			UserReadable: false,
			UserWritable: false,
			Purpose:      "reserved system namespace",
		}, true
	}
	return SystemCollectionSpec{}, false
}

// IsHiddenNamespace reports whether db.coll should be hidden from user-facing
// listCollections/listDatabases output.
func IsHiddenNamespace(db, coll string) bool {
	if IsHiddenDatabase(db) {
		return true
	}
	if spec, ok := SystemCollectionPolicy(db, coll); ok {
		return spec.Hidden
	}
	return false
}

// IsHiddenDatabase reports whether the database is hidden from
// listDatabases (config/encryption are internal; admin/local are visible to
// authorized admin users in MongoDB, so only internal ones are hidden).
func IsHiddenDatabase(db string) bool {
	return db == SystemDBConfig || db == SystemDBEncrypt
}

// IsDDLProtected reports whether user DDL (create/drop/rename/collMod) is
// denied for db.coll.
func IsDDLProtected(db, coll string) bool {
	if IsReservedDatabase(db) {
		return true
	}
	if spec, ok := SystemCollectionPolicy(db, coll); ok {
		return spec.DDLProtected
	}
	return false
}

// ValidateDatabaseName validates a user database name (MongoDB rules:
// non-empty, <64 bytes, no / \ . " $ * < > : | ? or NUL, not whitespace-only).
func ValidateDatabaseName(name string) error {
	if name == "" {
		return Newf(KindValidation, "database name must not be empty")
	}
	if strings.TrimSpace(name) == "" {
		return Newf(KindValidation, "database name must not be whitespace-only")
	}
	if len(name) > MaxDatabaseNameBytes {
		return Newf(KindValidation, "database name too long (%d > %d bytes)", len(name), MaxDatabaseNameBytes)
	}
	if strings.ContainsAny(name, `/\."$*<>:|?`+"\x00") {
		return Newf(KindValidation, "invalid character in database name %q", name)
	}
	return nil
}

// ValidateCollectionName validates a user collection name (non-empty,
// <=255 bytes, no NUL, no '$' unless a reserved system collection, and must
// not start with "system." or be a reserved name for user DDL).
func ValidateCollectionName(db, coll string) error {
	if coll == "" {
		return Newf(KindValidation, "collection name must not be empty")
	}
	if len(coll) > MaxCollectionNameBytes {
		return Newf(KindValidation, "collection name too long (%d > %d bytes)", len(coll), MaxCollectionNameBytes)
	}
	if strings.ContainsRune(coll, '\x00') {
		return Newf(KindValidation, "invalid NUL in collection name")
	}
	if IsReservedDatabase(db) {
		return Newf(KindValidation, "database %q is reserved", db)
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
	if strings.HasPrefix(coll, "config.") {
		return Newf(KindValidation, "user collection name must not start with %q", "config.")
	}
	return nil
}

// ValidateNamespace validates a database and collection pair for user DDL.
func ValidateNamespace(db, coll string) error {
	if err := ValidateDatabaseName(db); err != nil {
		return err
	}
	if IsDDLProtected(db, coll) {
		return Newf(KindValidation, "namespace %s.%s is reserved", db, coll)
	}
	return ValidateCollectionName(db, coll)
}
