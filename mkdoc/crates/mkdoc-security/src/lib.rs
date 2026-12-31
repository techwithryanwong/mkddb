//! # mkdoc-security
//!
//! - `tls`: TLS 1.3 listeners, mTLS, certificate rotation
//! - `encryption`: at-rest encryption (AES-256-GCM per page/block) with key
//!   hierarchy + KMS adapter + rotation
//! - `field_encryption`: client-side field-level encryption (CSFLE-like)
//! - `searchable`: searchable encryption — deterministic encryption for equality
//!   and order-preserving encryption for range queries on encrypted fields, with
//!   encrypted index keys (unique differentiator for regulated workloads)
//! - `auth`: user credentials, password hashing (Argon2id), MFA hooks, API keys,
//!   session tokens
//! - `authz`: RBAC + ABAC, document-level security policies (compiled to filters),
//!   per-tenant isolation
//! - `audit`: tamper-evident audit log (hash chain) of auth/DDL/DML/admin events
//! - `ratelimit`: rate limiting, IP allowlists, query cost limits, per-tenant
//!   resource governance + admission control
//!
//! Planned deps: `rustls`, `aes-gcm`, `argon2`, `sha2`, `hmac`, `rand`,
//! `zeroize`, `base64`.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod audit;
pub mod auth;
pub mod authz;
pub mod encryption;
pub mod field_encryption;
pub mod ratelimit;
pub mod searchable;
pub mod tls;

pub use authz::{Action, Principal, Role};
