//! SQL wire frontend (pgwire / MySQL-protocol compatible) for the SQL-for-documents
//! syntax. Lowest priority (M12+); the internal SQL parser lives in
//! `mkdoc_query::frontend_sql` and the wire is just framing/auth/session.
//!
//! TODO(M12): pick pgwire (Postgres protocol) first: startup message, simple query,
//! extended query (parse/bind/execute), auth (SCRAM-SHA-256, cleartext), row
//! description/data rows, errors. Map SQLSTATE from mkdoc_core::Error.

use mkdoc_core::Result;

pub fn serve_sql_connection(_stream: &mut dyn crate::transport::Stream) -> Result<()> {
    todo!("M12: SQL wire frontend")
}
