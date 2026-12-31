package security

// Authorization: RBAC + ABAC + document-level security (row-level security).
//
// Roles & privileges:
//   - role: set of privileges + inherited roles
//   - privilege: {resource: {cluster | db | collection}, actions: [...]}
//     actions: find, insert, update, remove, createCollection, dropCollection,
//     createIndex, view, changeStream, admin...
//   - built-ins: root, readWriteAnyDatabase, readAnyDatabase, dbAdmin, read, readWrite
//   - ABAC attributes: tenant id, region, department from principal + document
//     fields; policy rules `allow/deny if attr == value`
//   - document-level security: collection policy compiled into an implicit filter
//     ANDed with every read/update/delete (e.g. `{tenantId: principal.tenant}`);
//     writes validate the policy on the resulting doc; error on violation
//   - tenant isolation: separate namespaces or shared with mandatory tenant key
//
// TODO(M12): implement; compile policies to internal/doc filters once per query;
// tests for bypass attempts (aggregation $lookup, change streams, index-only
// scans, count, distinct must all enforce).

// Principal is an authenticated identity.
type Principal struct {
	Name       string
	Roles      []string
	Attributes map[string]string
}

// Action is an authorized operation.
type Action uint8

const (
	ActionFind Action = iota
	ActionInsert
	ActionUpdate
	ActionRemove
	ActionCreateCollection
	ActionDropCollection
	ActionCreateIndex
	ActionAdmin
	ActionChangeStream
	ActionView
)

// Role is a named set of privileges.
type Role struct {
	Name       string
	Privileges map[string][]Action // resource -> allowed actions
	Inherits   []string
	// DocPolicy is a document-level policy expression (compiled to a filter).
	DocPolicy string
}

// Allows checks whether the role permits action on resource.
func (r Role) Allows(resource string, action Action) bool { panic("TODO(M12): RBAC check") }
