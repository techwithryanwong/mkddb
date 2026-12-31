//! Cold tier: object storage backend with local block cache.
//!
//! TODO(M10):
//! - `ObjectStore` trait: get/put/delete/list/head; impls: LocalFsStore, S3Store, GcsStore
//! - block keys: `<db>/<collection>/blocks/<block_id>.blk` (immutable objects)
//! - local cache directory with LRU eviction and pinning for active queries
//! - async upload/download with retry/backoff and checksum verification
//! - manifest reflects which blocks are remote; restore = download manifest + blocks
//! - prefetch based on query planner access patterns

use mkdoc_core::Result;

pub trait ObjectStore: Send + Sync {
    fn get(&self, key: &str) -> Result<Vec<u8>>;
    fn put(&self, key: &str, bytes: &[u8]) -> Result<()>;
    fn delete(&self, key: &str) -> Result<()>;
    fn list(&self, prefix: &str) -> Result<Vec<String>>;
}

pub struct LocalObjectStore {
    pub root: std::path::PathBuf,
}

impl ObjectStore for LocalObjectStore {
    fn get(&self, _key: &str) -> Result<Vec<u8>> {
        todo!("M10: local object store get")
    }
    fn put(&self, _key: &str, _bytes: &[u8]) -> Result<()> {
        todo!("M10: local object store put")
    }
    fn delete(&self, _key: &str) -> Result<()> {
        todo!("M10: local object store delete")
    }
    fn list(&self, _prefix: &str) -> Result<Vec<String>> {
        todo!("M10: local object store list")
    }
}
