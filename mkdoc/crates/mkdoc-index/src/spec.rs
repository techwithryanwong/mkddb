//! Index specification (what the user asks for) and planner-facing metadata.
//!
//! Maps 1:1 onto Mongo `createIndex` semantics plus vector/search extensions.

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexKind {
    BTree,
    Hash,
    Multikey,
    Text,
    Vector,
    Geo2d,
    Geo2dsphere,
    Bitmap,
    Wildcard,
    /// Functional/expression index: key derived via expression, not raw path.
    Functional,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SortDir {
    Asc,
    Desc,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexField {
    /// Field path (or expression for `Functional`).
    pub path: String,
    pub dir: SortDir,
}

#[derive(Debug, Clone, PartialEq)]
pub enum VectorMetric {
    Cosine,
    Dot,
    L2,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VectorParams {
    pub dim: usize,
    pub metric: VectorMetric,
    pub m: usize,
    pub ef_construction: usize,
    /// IVF-PQ params (used when kind = IVF-PQ or large corpus).
    pub nlist: usize,
    pub nprobe: usize,
    /// Scalar quantization: None, Int8, Binary.
    pub quantizer: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GeoParams {
    /// "2d" or "2dsphere"
    pub kind: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IndexSpec {
    pub name: String,
    pub keys: Vec<IndexField>,
    pub kind: IndexKind,
    pub unique: bool,
    pub sparse: bool,
    /// Serialized MQL filter: only docs matching are indexed.
    pub partial_filter: Option<String>,
    /// TTL: delete docs this many seconds after the date field value.
    pub expire_after_secs: Option<u64>,
    /// Hidden from the planner (still maintained).
    pub hidden: bool,
    pub collation: Option<String>,
    /// Wildcard index projection (include/exclude paths).
    pub wildcard_projection: Option<Vec<String>>,
    /// Text index field weights.
    pub weights: Vec<(String, u32)>,
    pub default_language: Option<String>,
    pub vector: Option<VectorParams>,
    pub geo: Option<GeoParams>,
}

impl IndexSpec {
    /// Convenience constructor for a simple single-field B+tree index.
    pub fn simple(name: impl Into<String>, path: impl Into<String>) -> Self {
        IndexSpec {
            name: name.into(),
            keys: vec![IndexField {
                path: path.into(),
                dir: SortDir::Asc,
            }],
            kind: IndexKind::BTree,
            unique: false,
            sparse: false,
            partial_filter: None,
            expire_after_secs: None,
            hidden: false,
            collation: None,
            wildcard_projection: None,
            weights: Vec::new(),
            default_language: None,
            vector: None,
            geo: None,
        }
    }
}
