//! Storage engine abstraction + implementations (disk + in-memory).

use std::collections::BTreeMap;
use std::sync::RwLock;

use mkdoc_core::{DurabilityLevel, Result};

/// Snapshot read timestamp (from `mkdoc-txn`; opaque u64 here to avoid a cycle).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct SnapshotTs(pub u64);

/// Physical slot id within a collection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct SlotId(pub u64);

#[derive(Debug, Clone)]
pub struct CollectionOptions {
    pub name: String,
    /// Max hot-tier document size in bytes (default 16 KiB).
    pub hot_max_bytes: usize,
    /// Absolute max document size (larger docs -> warm tier / error).
    pub doc_max_bytes: usize,
    pub durability: DurabilityLevel,
    /// Whether documents > hot_max_bytes spill to the warm tier or are rejected.
    pub allow_warm_tier: bool,
}

impl CollectionOptions {
    pub fn new(name: impl Into<String>) -> Self {
        CollectionOptions {
            name: name.into(),
            hot_max_bytes: 16 * 1024,
            doc_max_bytes: 16 * 1024 * 1024,
            durability: DurabilityLevel::Balanced,
            allow_warm_tier: true,
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct EngineStats {
    pub collections: u64,
    pub docs: u64,
    pub hot_bytes: u64,
    pub warm_bytes: u64,
    pub cold_bytes: u64,
    pub wal_bytes: u64,
}

/// Core storage interface. All higher layers (doc, txn, index, query) go through this.
///
/// TODO(M1): finalize method signatures with txn/visibility parameters (snapshot ts,
/// writer txn id) — currently simplified for the skeleton.
pub trait StorageEngine: Send + Sync {
    fn create_collection(&self, opts: CollectionOptions) -> Result<()>;
    fn drop_collection(&self, name: &str) -> Result<()>;
    fn list_collections(&self) -> Result<Vec<String>>;
    fn collection_exists(&self, name: &str) -> Result<bool>;

    /// Point read of a document by slot under `snapshot`.
    fn get(&self, coll: &str, slot: SlotId, snapshot: SnapshotTs) -> Result<Option<Vec<u8>>>;

    /// Insert (slot = None -> allocate) or replace (slot = Some) a document.
    /// Returns the slot used.
    fn put(&self, coll: &str, slot: Option<SlotId>, bytes: &[u8]) -> Result<SlotId>;

    /// Delete a document, returning whether a live doc existed.
    fn delete(&self, coll: &str, slot: SlotId) -> Result<bool>;

    /// Full scan in slot order (used-bitmap skipping).
    fn scan(&self, coll: &str, snapshot: SnapshotTs) -> Result<Vec<(SlotId, Vec<u8>)>>;

    /// Flush dirty state (used by checkpoint).
    fn flush(&self) -> Result<()>;

    fn stats(&self) -> EngineStats;
}

/// In-memory engine used by embedded ephemeral mode and unit tests.
/// TODO(M1): implement MVCC/versioning hooks (or leave simple for tests only).
pub struct MemEngine {
    collections: RwLock<BTreeMap<String, Vec<Option<Vec<u8>>>>>,
}

impl MemEngine {
    pub fn new() -> Self {
        MemEngine {
            collections: RwLock::new(BTreeMap::new()),
        }
    }
}

impl StorageEngine for MemEngine {
    fn create_collection(&self, opts: CollectionOptions) -> Result<()> {
        let mut cols = self.collections.write().unwrap();
        cols.entry(opts.name).or_default();
        Ok(())
    }

    fn drop_collection(&self, name: &str) -> Result<()> {
        self.collections.write().unwrap().remove(name);
        Ok(())
    }

    fn list_collections(&self) -> Result<Vec<String>> {
        Ok(self.collections.read().unwrap().keys().cloned().collect())
    }

    fn collection_exists(&self, name: &str) -> Result<bool> {
        Ok(self.collections.read().unwrap().contains_key(name))
    }

    fn get(&self, coll: &str, slot: SlotId, _snapshot: SnapshotTs) -> Result<Option<Vec<u8>>> {
        let cols = self.collections.read().unwrap();
        Ok(cols
            .get(coll)
            .and_then(|v| v.get(slot.0 as usize))
            .and_then(|o| o.clone()))
    }

    fn put(&self, coll: &str, slot: Option<SlotId>, bytes: &[u8]) -> Result<SlotId> {
        let mut cols = self.collections.write().unwrap();
        let v = cols.entry(coll.to_string()).or_default();
        let idx = match slot {
            Some(s) => {
                let i = s.0 as usize;
                if i >= v.len() {
                    v.resize(i + 1, None);
                }
                i
            }
            None => {
                v.push(Some(bytes.to_vec()));
                return Ok(SlotId((v.len() - 1) as u64));
            }
        };
        v[idx] = Some(bytes.to_vec());
        Ok(SlotId(idx as u64))
    }

    fn delete(&self, coll: &str, slot: SlotId) -> Result<bool> {
        let mut cols = self.collections.write().unwrap();
        let Some(v) = cols.get_mut(coll) else {
            return Ok(false);
        };
        let i = slot.0 as usize;
        if i < v.len() && v[i].take().is_some() {
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn scan(&self, coll: &str, _snapshot: SnapshotTs) -> Result<Vec<(SlotId, Vec<u8>)>> {
        let cols = self.collections.read().unwrap();
        Ok(cols
            .get(coll)
            .map(|v| {
                v.iter()
                    .enumerate()
                    .filter_map(|(i, d)| d.clone().map(|b| (SlotId(i as u64), b)))
                    .collect()
            })
            .unwrap_or_default())
    }

    fn flush(&self) -> Result<()> {
        Ok(())
    }

    fn stats(&self) -> EngineStats {
        let cols = self.collections.read().unwrap();
        let mut docs = 0u64;
        let mut bytes = 0u64;
        for v in cols.values() {
            for d in v.iter().flatten() {
                docs += 1;
                bytes += d.len() as u64;
            }
        }
        EngineStats {
            collections: cols.len() as u64,
            docs,
            hot_bytes: bytes,
            ..Default::default()
        }
    }
}

/// Disk engine — TODO(M1): full implementation over hot/warm/cold tiers + WAL.
pub struct DiskEngine {
    // TODO(M1): data_dir, catalog, hot tier registry, wal handle, checkpoint state
}

impl DiskEngine {
    /// TODO(M1): open or create the data directory, run WAL recovery, load manifests.
    pub fn open(_config: &mkdoc_core::config::Config) -> Result<Self> {
        todo!("M1: DiskEngine::open")
    }
}
