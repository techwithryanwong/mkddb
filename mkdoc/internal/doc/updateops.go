package doc

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// UpdateSpec is a parsed update document or pipeline.
//
// Supported operators:
// $set, $unset, $inc, $mul, $min, $max, $rename, $setOnInsert, $currentDate,
// $bit, $push (with $each,$slice,$sort,$position), $pop, $pull, $pullAll,
// $addToSet ($each). Pipeline updates (aggregation pipeline as update) — M4.
//
// TODO(M2): implement path-based mutation with full Mongo semantics:
//   - errors: field conflict (two operators on same path), cannot create field in
//     a scalar, positional `$` operator (later), array index out of range grows array
//   - $inc numeric promotion rules (int overflow -> long/double as Mongo does)
//   - $currentDate {$type: "timestamp"|"date"}
//   - $push modifiers applied in order (position, sort, slice)
//   - returns (new_doc, modified); dirty-path list for incremental index
//     maintenance (only touch indexes whose paths intersect dirty fields)
//
// Planned tests: table-driven operator semantics vs Mongo reference outputs;
// nested path fuzzing.
type UpdateSpec struct {
	Raw string
}

// Apply applies the update to doc and reports whether anything changed.
func (u UpdateSpec) Apply(doc *core.Document) (bool, error) {
	panic("TODO(M2): apply update operators")
}
