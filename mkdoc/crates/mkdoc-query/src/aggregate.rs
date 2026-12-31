//! Aggregation pipeline operators and aggregation expressions.
//!
//! Pipeline stages to support (M4):
//! `$match $project $addFields $set $unset $group $sort $limit $skip $unwind
//!  $lookup $count $facet $unionWith $out $merge $replaceRoot $replaceWith
//!  $sortByCount $sample $bucket $bucketAuto $redact`
//! Expression operators: field paths, literals, `$cond $switch $ifNull $let`,
//! arithmetic, comparison, boolean, string, array, date, set, type conversion,
//! accumulators (`$sum $avg $min $max $first $last $push $addToSet $stdDevPop
//! $percentile $median`), window (`$sum/$avg/...` over partitions + `$rank`).
//!
//! TODO(M4): implement lowering into `LogicalPlan` + physical operators; reuse
//! hash-group, top-K, window, streaming group kernels from the executor.
//! TODO: `$out`/`$merge` write back through the document layer (transactional).

use mkdoc_core::Result;

#[derive(Debug, Clone)]
pub enum PipelineStage {
    Match(String),
    Project(String),
    AddFields(String),
    Group(String),
    Sort(String),
    Limit(u64),
    Skip(u64),
    Unwind { path: String, preserve_null: bool },
    Lookup { from: String, as_field: String },
    Count(String),
    UnionWith(String),
    Out(String),
    Merge(String),
    Other { name: String, args: String },
}

/// TODO(M4): fold stages into one LogicalPlan.
pub fn lower(_stages: &[PipelineStage]) -> Result<crate::ir::LogicalPlan> {
    todo!("M4: pipeline lowering")
}
