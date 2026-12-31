//! # mkdoc-protocol
//!
//! Network frontends over the query/doc layer:
//! - `mongo`: MongoDB wire protocol (OP_MSG, OP_QUERY, OP_REPLY, OP_COMPRESSED,
//!   hello/isMaster, SCRAM-SHA-256 / x.509 auth, sessions, retryable writes,
//!   cursors/getMore, transactions, CRUD + aggregation + index commands)
//! - `auth`: SCRAM-SHA-256 implementation, auth plugin registry
//! - `cursor`: server-side cursors (batch streaming, timeouts, killCursors)
//! - `error_codes`: Mongo error code/label mapping
//! - `sql`: SQL wire frontend (pgwire/MySQL-compatible, later)
//! - `rest`: HTTP/REST + gRPC gateway (JSON commands, SSE change streams)
//! - `redis`: RESP compat shim (optional, for cache workloads)
//! - `transport`: listeners (TCP/Unix, SO_REUSEPORT, thread-per-core accept loops),
//!   TLS hooks, connection limits, graceful shutdown
//! - `compression`: zstd/snappy/zlib framed compression
//!
//! Planned deps: `sha2`, `hmac`, `pbkdf2`, `base64`, `rand`, `zstd`, `flate2`,
//! `snap`, `tokio` (control-plane only if needed) or std thread-per-core.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod auth;
pub mod compression;
pub mod cursor;
pub mod error_codes;
pub mod mongo;
pub mod redis;
pub mod rest;
pub mod sql;
pub mod transport;

pub use transport::ListenerConfig;
