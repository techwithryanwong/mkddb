//! # mkdoc-server
//!
//! `mkdocd` daemon bootstrap:
//! - `bootstrap`: node modes — single-node, replica-set member, shard node,
//!   router (mongos-like); config/flag loading; data dir lock (flock) to prevent
//!   two processes on one dir; cluster join/initial sync
//! - `runtime`: thread-per-core pool (shard ownership), SO_REUSEPORT accept loops,
//!   connection dispatch, graceful shutdown (drain, checkpoint, unlock)
//! - listeners: Mongo wire (default :27017), admin HTTP, SQL wire (later)
//!
//! TODO(M5): implement bootstrap + runtime; TODO(M8): replica set & shard modes.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod bootstrap;
pub mod runtime;
