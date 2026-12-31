//! # mkdoc-codec
//!
//! Document model and wire/file encodings:
//! - `bson`: BSON (binary) encode/decode with strict size limits and zero-copy decode paths.
//! - `json`: relaxed & extended JSON mapping (`$oid`, `$date`, `$numberLong`, ...).
//! - `doc`: ordered `Document` with cached size and lookup indexes.
//! - `path`: field path parsing, extraction, mutation, wildcard expansion.
//! - `codec`: `Codec` trait unifying encodings.
//!
//! Planned deps: `serde`, `serde_json`, `bson`, `rand`.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod bson;
pub mod codec;
pub mod doc;
pub mod json;
pub mod path;

pub use doc::Document;
pub use path::Path;
