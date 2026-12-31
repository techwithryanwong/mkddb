package doc

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// Filter is a parsed MQL filter.
//
// Supported operators (M2/M4):
//   - comparison: $eq $ne $gt $gte $lt $lte $in $nin
//   - logical: $and $or $nor $not
//   - element: $exists $type
//   - evaluation: $regex (options i/m/s/x) — Go's regexp package is RE2, NOT
//     PCRE: lookahead/lookbehind/backreferences and other PCRE-only constructs
//     are rejected with a clear validation error (documented in
//     docs/COMPATIBILITY.md). A PCRE2 engine can be added later behind a build
//     tag if compatibility demands it. Also $mod, $expr (aggregation expression)
//   - array: $all $elemMatch $size
//   - bitwise: $bitsAllSet $bitsAnySet $bitsAllClear $bitsAnyClear (later)
//   - $text (M6), $near/$geoWithin/$geoIntersects (M6), $where (not supported)
//
// Semantics to get right (differential-tested against Mongo):
//   - an array field matches if any element matches a scalar predicate
//   - $ne/$nin on arrays must check that no element matches
//   - missing vs null distinctions for $exists, $eq: null, $type
//   - dotted paths through arrays (fan-out), numeric indexes
//   - BSON type comparison order, numeric cross-type equality (1 == 1.0 == 1L)
//   - collation-aware string comparison when an index/collection has a collation
//
// The evaluator is compiled once per query into a closure tree or bytecode VM;
// a raw-BSON fast path avoids full decode for simple predicates.
//
// TODO(M2): replace Raw with a parsed filter tree (encoding/json + operator
// validation with size/depth limits to prevent DoS).
type Filter struct {
	Raw string
}

// ParseFilter parses an MQL filter string.
func ParseFilter(mql string) (*Filter, error) { panic("TODO(M2): parse MQL filter") }

// Match evaluates the filter against a decoded document.
func (f *Filter) Match(doc core.Document) (bool, error) { panic("TODO(M2): filter evaluation") }
