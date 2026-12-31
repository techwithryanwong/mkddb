package doc

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// Projection implements include/exclude, `_id` special-casing, `$slice`,
// `$elemMatch`, and (M4) aggregation-expression computed fields.
//
// Rules (Mongo-compatible):
//   - inclusion vs exclusion cannot be mixed except `_id: 0` with inclusions
//   - empty projection = full document
//   - positional `$` projection (later)
//   - `$slice` on arrays (positive/negative/take-skip)
//
// TODO(M2): implement projection tree + Apply; covered-index projection pushdown
// in the planner (projection served from index keys without fetching the doc).
type Projection struct {
	Raw string // serialized projection spec; empty = full document
}

// Apply projects doc according to the spec.
func (p Projection) Apply(doc core.Document) (core.Document, error) {
	panic("TODO(M2): projection apply")
}
