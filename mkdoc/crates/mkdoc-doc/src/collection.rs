//! Collection metadata/options and lifecycle.
//!
//! A collection is a catalog entry referencing: storage tables (hot size classes /
//! warm blocks), index definitions, a validator, durability tier, doc size caps,
//! and (optional) time-series options.
//!
//! TODO(M2): implement `Catalog` (persistent list of collections + epoch, loaded at
//! startup, updated on DDL with atomic manifest swap + WAL DDL record).
//! TODO: `create`, `drop`, `rename`, `collMod` (change validator/TTL/hidden etc.).
//! TODO: validation of index specs (e.g. can't have two indexes with same name,
//! TTL only on single-field date index with no compound).

use mkdoc_core::{DurabilityLevel, Result};

#[derive(Debug, Clone)]
pub struct CollectionOptions {
    pub name: String,
    pub hot_max_bytes: usize,
    pub doc_max_bytes: usize,
    pub durability: DurabilityLevel,
    /// JSON Schema (`$jsonSchema`) text, if validation enabled.
    pub validator: Option<String>,
    /// Optional time-series config (`timeField`, `granularity`, `metaField`).
    pub timeseries: Option<TimeSeriesOptions>,
    /// Storage mode: BTree-oriented fixed slots (default) or LSM (M10).
    pub storage_mode: StorageMode,
    /// Allow documents larger than hot_max_bytes to spill to warm tier.
    pub allow_warm_tier: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StorageMode {
    #[default]
    Hybrid,
    Lsm,
}

#[derive(Debug, Clone)]
pub struct TimeSeriesOptions {
    pub time_field: String,
    pub meta_field: Option<String>,
    pub granularity: String,
}

impl CollectionOptions {
    pub fn new(name: impl Into<String>) -> Self {
        CollectionOptions {
            name: name.into(),
            hot_max_bytes: 16 * 1024,
            doc_max_bytes: 16 * 1024 * 1024,
            durability: DurabilityLevel::Balanced,
            validator: None,
            timeseries: None,
            storage_mode: StorageMode::Hybrid,
            allow_warm_tier: true,
        }
    }
}

pub struct Collection {
    pub id: u64,
    pub options: CollectionOptions,
    // TODO(M2): storage handles per size class, index manager, validator, stats
}

impl Collection {
    pub fn name(&self) -> &str {
        &self.options.name
    }

    /// TODO(M2): open existing collection (load manifest, indexes, validator).
    pub fn open(_db_dir: &std::path::Path, _name: &str) -> Result<Self> {
        todo!("M2: Collection::open")
    }
}
