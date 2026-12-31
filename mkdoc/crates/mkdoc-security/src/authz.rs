//! Authorization: RBAC + ABAC + document-level security (row-level security).
//!
//! Roles & privileges:
//! - role: set of privileges + inherited roles
//! - privilege: `{ resource: { cluster | db | collection }, actions: [...] }`
//!   actions: find, insert, update, remove, createCollection, dropCollection,
//!   createIndex, dropIndex, view, changeStream, admin...
//! - built-ins: root, readWriteAnyDatabase, readAnyDatabase, dbAdmin, read, readWrite
//! - ABAC attributes: tenant id, region, department from principal + document
//!   fields; policy rules `allow/deny if attr == value`
//! - document-level security: collection policy compiled into an implicit filter
//!   ANDed with every read/update/delete (e.g. `{ tenantId: principal.tenant }`);
//!   writes validate policy on the resulting doc; error on violation
//! - tenant isolation: separate namespaces or shared with mandatory tenant key
//!
//! TODO(M12): implement; compile policies to `mkdoc_doc::filters` predicates once
//! per query; tests for bypass attempts (aggregation `$lookup`, change streams,
//! index-only scans, count, distinct must all enforce).

use mkdoc_core::Result;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Principal {
    pub name: String,
    pub roles: Vec<String>,
    pub attributes: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Find,
    Insert,
    Update,
    Remove,
    CreateCollection,
    DropCollection,
    CreateIndex,
    Admin,
    ChangeStream,
    View,
}

#[derive(Debug, Clone)]
pub struct Role {
    pub name: String,
    pub privileges: Vec<(String, Vec<Action>)>,
    pub inherits: Vec<String>,
    /// Document-level policy expression (compiled to filter) if any.
    pub doc_policy: Option<String>,
}

impl Role {
    /// TODO(M12): check a privilege for a resource/action.
    pub fn allows(&self, _resource: &str, _action: &Action) -> bool {
        todo!("M12: RBAC check")
    }
}
