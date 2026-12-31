package query

// MQL -> LogicalPlan frontend (primary query language).
//
// Parses Mongo-style filter documents, projection, sort, and aggregation
// pipeline JSON into LogicalPlan. This file only translates; it never touches
// storage.
//
// TODO(M4): implement:
//   - filter doc -> plan predicate with operator validation and error messages
//   - find command: filter/projection/sort/skip/limit/batchSize/singleBatch/
//     maxTimeMS/allowDiskUse/hint/collation/comment
//   - aggregate pipeline: stage-by-stage lowering ($match,$project,$group,...)
//   - expression language: field paths, literals, $cond/$ifNull/$switch, math,
//     string, date, array, type conversion, accumulators, window accumulators
//   - $lookup (from/localField/foreignField/as, pipeline form), $unwind
//   - $facet, $bucket, $sortByCount, $replaceRoot, $sample
//   - M6: $search, $vectorSearch (with filter, limit, numCandidates)
//   - $changeStream for change streams

// ParseFind parses a find command JSON into a logical plan.
func ParseFind(commandJSON string) (LogicalPlan, error) {
	panic("TODO(M4): MQL find -> LogicalPlan")
}

// ParseAggregate parses an aggregate command (pipeline stages) into a logical plan.
func ParseAggregate(commandJSON string) (LogicalPlan, error) {
	panic("TODO(M4): MQL aggregate pipeline -> LogicalPlan")
}
