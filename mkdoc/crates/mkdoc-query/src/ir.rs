//! Logical IR shared by MQL and SQL frontends.
//!
//! The IR is independent of the wire protocol. A planner turns `LogicalPlan`
//! into an executable physical plan (in `executor.rs`).

/// Scalar/expression IR. `Todo(String)` keeps the skeleton flexible; replace with
/// a real expression tree (Literal, FieldRef, BinaryOp, Call, AggRef, ...) in M4.
#[derive(Debug, Clone)]
pub enum PlanExpr {
    Literal(mkdoc_core::Value),
    Field(String),
    Expr(String),
}

#[derive(Debug, Clone)]
pub enum LogicalPlan {
    /// Full scan of a collection under a snapshot (used-slot bitmap skipping).
    Scan {
        collection: String,
    },
    /// Index access path: bounds encoded as an opaque spec evaluated by planner.
    IndexScan {
        collection: String,
        index: String,
        bounds: String,
    },
    /// Intersection/union of multiple index scans.
    IndexIntersect {
        collection: String,
        indexes: Vec<String>,
        bounds: String,
    },
    IndexUnion {
        collection: String,
        indexes: Vec<String>,
        bounds: String,
    },
    Filter {
        input: Box<LogicalPlan>,
        predicate: String,
    },
    Project {
        input: Box<LogicalPlan>,
        spec: String,
    },
    Sort {
        input: Box<LogicalPlan>,
        keys: String,
    },
    TopK {
        input: Box<LogicalPlan>,
        keys: String,
        limit: u64,
        offset: u64,
    },
    Aggregate {
        input: Box<LogicalPlan>,
        group: Option<String>,
        aggs: Vec<String>,
    },
    Distinct {
        input: Box<LogicalPlan>,
        field: String,
    },
    DistinctScan {
        collection: String,
        field: String,
    },
    Unwind {
        input: Box<LogicalPlan>,
        path: String,
        preserve_null: bool,
    },
    Lookup {
        left: Box<LogicalPlan>,
        right_collection: String,
        local_field: String,
        foreign_field: String,
        as_field: String,
    },
    Window {
        input: Box<LogicalPlan>,
        spec: String,
    },
    Union {
        inputs: Vec<LogicalPlan>,
    },
    /// M6: vector ANN search with optional metadata filter + projection.
    VectorSearch {
        collection: String,
        index: String,
        k: usize,
    },
    /// M6: BM25 full-text search.
    TextSearch {
        collection: String,
        index: String,
        query: String,
    },
    /// M6: geo query (near/within/intersects).
    GeoSearch {
        collection: String,
        index: String,
        query: String,
    },
    /// M6/M4: graph traversal (edges collection/documents).
    Traverse {
        start: String,
        depth: u32,
    },
    /// M8: change stream over oplog (resume token).
    ChangeStream {
        collection: Option<String>,
        resume_token: Option<Vec<u8>>,
    },
    /// Materialization barrier (blocking operator: sort/group spill etc.).
    Materialize {
        input: Box<LogicalPlan>,
    },
    /// Raw command fallback: count/distinct/collStats etc.
    Command {
        name: String,
        args: String,
    },
}
