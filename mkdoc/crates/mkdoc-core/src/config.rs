//! Engine configuration. All options have sane defaults and can be overridden by
//! file (`mkdoc.toml`), env vars, CLI flags, or programmatically (embedded).
//!
//! TODO(M1): add validation (`Config::validate`), conflict detection between
//! options (e.g. hot_max_bytes vs size classes), and JSON/TOML loaders.
//! TODO: hot-reloadable vs restart-required split.

use std::path::PathBuf;
use std::time::Duration;

use crate::durability::DurabilityLevel;

#[derive(Debug, Clone)]
pub struct Config {
    /// Data directory (embedded mode) or node data directory (server mode).
    pub data_dir: PathBuf,
    /// Documents larger than this go to the warm (columnar) tier.
    pub hot_max_bytes: usize,
    /// Absolute document size cap.
    pub doc_max_bytes: usize,
    /// Default durability for collections without an explicit override.
    pub durability: DurabilityLevel,
    /// Size of a WAL segment before rotation.
    pub wal_segment_bytes: u64,
    /// Maximum number of concurrent client connections.
    pub max_connections: usize,
    /// Global memory budget for caches/query memory (bytes).
    pub memory_budget_bytes: usize,
    /// Default query timeout.
    pub query_timeout: Duration,
    /// Whether to run the compaction/vacuum background workers.
    pub background_maintenance: bool,
    /// Listener addresses (server mode); plural for multiple transports.
    pub listen: Vec<String>,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            data_dir: PathBuf::from("./mkdoc-data"),
            hot_max_bytes: 16 * 1024,
            doc_max_bytes: 16 * 1024 * 1024,
            durability: DurabilityLevel::Balanced,
            wal_segment_bytes: 64 * 1024 * 1024,
            max_connections: 1024,
            memory_budget_bytes: 512 * 1024 * 1024,
            query_timeout: Duration::from_secs(30),
            background_maintenance: true,
            listen: vec!["127.0.0.1:27017".to_string()],
        }
    }
}
