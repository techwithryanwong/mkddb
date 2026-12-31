//! Shard key definition, hashing, extraction, and validation.
//!
//! TODO(M9):
//! - key path(s) + strategy: Hashed (default for monotonic `_id`) or Range
//! - `hash(value) -> u64` (stable, e.g. wyhash/xxhash or SHA-256 truncated)
//! - shard key validation on insert/update (immutable unless resharding; document
//!   must include shard key; `_id` uniqueness via hashed `_id` optional)
//! - uniqueness enforcement: unique secondary indexes must include shard key
//!   prefix, or be enforced per-shard only (document the tradeoff like Mongo)
//! - bounds extraction from query predicates for pruning + `explain` shard info

use mkdoc_core::Result;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShardKeyStrategy {
    Hashed,
    Range,
}

#[derive(Debug, Clone)]
pub struct ShardKeySpec {
    pub fields: Vec<String>,
    pub strategy: ShardKeyStrategy,
}

impl ShardKeySpec {
    /// TODO(M9): stable hash of encoded key tuple.
    pub fn hash_key(&self, _key_bytes: &[u8]) -> u64 {
        todo!("M9: shard key hashing")
    }

    /// TODO(M9): extract key from a document and validate it is present/valid.
    pub fn extract(&self, _doc: &mkdoc_codec::Document) -> Result<Vec<u8>> {
        todo!("M9: shard key extraction")
    }
}
