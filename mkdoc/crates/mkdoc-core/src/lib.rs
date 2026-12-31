//! # mkdoc-core
//!
//! Shared leaf crate: errors, identifiers, BSON-like `Value`, configuration,
//! clocks (including hybrid logical clocks for multi-region), and durability levels.
//! Everything else in the workspace may depend on this crate; it must depend on nothing.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod clock;
pub mod config;
pub mod durability;
pub mod error;
pub mod ids;
pub mod metrics;
pub mod value;

pub use durability::DurabilityLevel;
pub use error::{Error, Result};
pub use ids::{CollectionId, Lsn, ObjectId, ShardId, TxnId};
pub use value::Value;
