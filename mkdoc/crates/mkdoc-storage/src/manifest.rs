//! Collection manifest: durable metadata for a collection.
//!
//! `manifest.json` fields:
//! - format_version, collection_id, name, options (size class, tiers, durability)
//! - schema/validator version, indexes list (IndexSpecs)
//! - checkpoint_lsn, catalog_epoch
//! - tier file inventory (hot-*.dat, warm blocks, cold refs)
//!
//! Written atomically: write `manifest.json.tmp`, fsync, rename, fsync dir.
//! TODO(M1): implement with serde_json; add checksum or keep JSON + crc sidecar.

use mkdoc_core::{Lsn, Result};

#[derive(Debug, Clone)]
pub struct Manifest {
    pub format_version: u32,
    pub collection_id: u64,
    pub name: String,
    pub checkpoint_lsn: Lsn,
    pub catalog_epoch: u64,
}

impl Manifest {
    /// TODO(M1): load from `<dir>/manifest.json` (or return default if absent).
    pub fn load(_collection_dir: &std::path::Path) -> Result<Option<Manifest>> {
        todo!("M1: manifest load")
    }

    /// TODO(M1): atomic write via tmp + fsync + rename + dir fsync.
    pub fn store_atomic(&self, _collection_dir: &std::path::Path) -> Result<()> {
        todo!("M1: manifest atomic store")
    }
}
