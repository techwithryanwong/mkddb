package index

import (
	"math"
	"sort"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// IndexCandidate describes a candidate access path for the query planner.
type IndexCandidate struct {
	IndexName     string
	EstimatedCost float64
	// Covering is true when the query projection can be answered from the index
	// keys alone.
	Covering bool
	// ProvidesSort is true when the index provides the requested sort order.
	ProvidesSort bool
}

// PlannerKey is a lightweight ordered key summary (cycle-free view of an index
// key for planners outside this package).
type PlannerKey struct {
	Path string
	Desc bool
}

// IndexSummary is the planner-facing summary of an index spec plus optional
// statistics. Query planners convert index specs into summaries to avoid
// depending on implementation details.
type IndexSummary struct {
	Name            string
	Kind            IndexKind
	Keys            []PlannerKey
	Unique          bool
	Sparse          bool
	Hidden          bool
	PartialFilter   string
	ExpireAfterSecs *int64
	EntryCount      uint64
	Bytes           uint64
	Height          int
}

// SummarizeIndex converts an IndexSpec and optional stats into an IndexSummary.
func SummarizeIndex(spec IndexSpec, stats IndexStats) IndexSummary {
	keys := make([]PlannerKey, len(spec.Keys))
	for i, k := range spec.Keys {
		keys[i] = PlannerKey{Path: k.Path, Desc: k.Dir == Desc}
	}
	height := EstimateIndexHeight(stats.Entries)
	if height <= 0 {
		height = 1
	}
	return IndexSummary{
		Name:            spec.Name,
		Kind:            spec.Kind,
		Keys:            keys,
		Unique:          spec.Unique,
		Sparse:          spec.Sparse,
		Hidden:          spec.Hidden,
		PartialFilter:   spec.PartialFilter,
		ExpireAfterSecs: spec.ExpireAfterSecs,
		EntryCount:      stats.Entries,
		Bytes:           stats.Bytes,
		Height:          height,
	}
}

// EstimateIndexHeight estimates a B-tree-like index height from entry count
// (fanout 128): <=128 entries is height 1, each further 128x adds one level.
func EstimateIndexHeight(entries uint64) int {
	if entries == 0 {
		return 1
	}
	height := 1
	capacity := uint64(128)
	for capacity < entries {
		capacity *= 128
		height++
	}
	return height
}

// PredicateFieldSummary is one simple predicate condition extracted from a
// query predicate. Op is one of "eq", "gt", "gte", "lt", "lte", "in".
type PredicateFieldSummary struct {
	Path   string
	Op     string
	Values []core.Value
}

// PredicateSummary is a planner-facing predicate description. Fields are the
// top-level conjunctive conditions; Or (when non-empty) describes a top-level
// disjunction of branch field sets.
type PredicateSummary struct {
	Fields []PredicateFieldSummary
	Or     [][]PredicateFieldSummary
}

// SortKeySummary is one requested sort key.
type SortKeySummary struct {
	Path string
	Desc bool
}

// BoundSummary is one index field bound.
type BoundSummary struct {
	Field         string
	Low           core.Value
	High          core.Value
	HasLow        bool
	HasHigh       bool
	LowInclusive  bool
	HighInclusive bool
	Prefix        bool
}

// BoundsSummary is the selection bounds for one index candidate.
type BoundsSummary struct {
	Fields  []BoundSummary
	Reverse bool
}

// CandidateMatch reports why/how an index matched a query.
type CandidateMatch struct {
	Index          IndexSummary
	Bounds         *BoundsSummary
	PrefixMatch    int
	EqualityPrefix int
	Covering       bool
	ProvidesSort   bool
	ReverseSort    bool
}

type fieldConds struct {
	eq      bool
	eqVal   core.Value
	in      []core.Value
	hasLow  bool
	low     core.Value
	lowInc  bool
	hasHigh bool
	high    core.Value
	highInc bool
}

func conditionsByPath(pred PredicateSummary) map[string]*fieldConds {
	out := map[string]*fieldConds{}
	for _, f := range pred.Fields {
		c := out[f.Path]
		if c == nil {
			c = &fieldConds{}
			out[f.Path] = c
		}
		switch normalizePredOp(f.Op) {
		case "eq":
			if len(f.Values) > 0 {
				if !c.eq {
					c.eq = true
					c.eqVal = f.Values[0]
				} else if !core.EqualBSON(c.eqVal, f.Values[0]) {
					// Contradictory equalities: mark as impossible by leaving
					// first value (selectivity handled by cost model); planner
					// will still do exact residual filtering.
				}
			}
		case "in":
			c.in = append(c.in, f.Values...)
		case "gt", "gte":
			if len(f.Values) > 0 {
				v := f.Values[0]
				inc := normalizePredOp(f.Op) == "gte"
				if !c.hasLow {
					c.low, c.lowInc, c.hasLow = v, inc, true
				} else {
					cmp := core.CompareBSON(v, c.low)
					if cmp > 0 {
						c.low, c.lowInc = v, inc
					} else if cmp == 0 && !inc {
						c.lowInc = false
					}
				}
			}
		case "lt", "lte":
			if len(f.Values) > 0 {
				v := f.Values[0]
				inc := normalizePredOp(f.Op) == "lte"
				if !c.hasHigh {
					c.high, c.highInc, c.hasHigh = v, inc, true
				} else {
					cmp := core.CompareBSON(v, c.high)
					if cmp < 0 {
						c.high, c.highInc = v, inc
					} else if cmp == 0 && !inc {
						c.highInc = false
					}
				}
			}
		}
	}
	return out
}

func normalizePredOp(op string) string {
	switch op {
	case "$eq", "eq", "=":
		return "eq"
	case "$ne", "ne":
		return "ne"
	case "$gt", "gt", ">":
		return "gt"
	case "$gte", "gte", ">=":
		return "gte"
	case "$lt", "lt", "<":
		return "lt"
	case "$lte", "lte", "<=":
		return "lte"
	case "$in", "in":
		return "in"
	}
	return op
}

// MatchIndex matches an index summary against a conjunctive predicate, sort,
// and set of required output fields. required == nil means all fields are
// required (the index cannot be covering); required == &[]string{} (empty
// non-nil) means no document fields are needed (covering is possible).
func MatchIndex(idx IndexSummary, pred PredicateSummary, sorts []SortKeySummary, required []string) (CandidateMatch, bool) {
	conds := conditionsByPath(pred)
	match := CandidateMatch{Index: idx}
	var bounds []BoundSummary
	inPrefix := true
	for _, key := range idx.Keys {
		if !inPrefix {
			break
		}
		c := conds[key.Path]
		if c == nil {
			break
		}
		if c.eq {
			bounds = append(bounds, BoundSummary{
				Field: key.Path, Low: c.eqVal, High: c.eqVal,
				HasLow: true, HasHigh: true, LowInclusive: true, HighInclusive: true, Prefix: true,
			})
			match.PrefixMatch++
			match.EqualityPrefix++
			continue
		}
		if len(c.in) == 1 {
			v := c.in[0]
			bounds = append(bounds, BoundSummary{
				Field: key.Path, Low: v, High: v,
				HasLow: true, HasHigh: true, LowInclusive: true, HighInclusive: true, Prefix: true,
			})
			match.PrefixMatch++
			match.EqualityPrefix++
			continue
		}
		if c.hasLow || c.hasHigh {
			b := BoundSummary{Field: key.Path, Low: c.low, High: c.high, HasLow: c.hasLow, HasHigh: c.hasHigh, LowInclusive: c.lowInc, HighInclusive: c.highInc}
			if b.HasLow && b.HasHigh && core.CompareBSON(b.Low, b.High) == 0 && b.LowInclusive && b.HighInclusive {
				b.Prefix = true
				match.EqualityPrefix++
			}
			bounds = append(bounds, b)
			match.PrefixMatch++
			break
		}
		break
	}
	if match.PrefixMatch > 0 {
		match.Bounds = &BoundsSummary{Fields: bounds}
	}
	// Sort satisfaction.
	if len(sorts) > 0 && len(idx.Keys) >= len(sorts) {
		direct := true
		for i, sk := range sorts {
			if idx.Keys[i].Path != sk.Path || idx.Keys[i].Desc != sk.Desc {
				direct = false
				break
			}
		}
		if direct {
			match.ProvidesSort = true
		} else {
			rev := true
			for i, sk := range sorts {
				if idx.Keys[i].Path != sk.Path || idx.Keys[i].Desc == sk.Desc {
					rev = false
					break
				}
			}
			if rev {
				match.ProvidesSort = true
				match.ReverseSort = true
				if match.Bounds != nil {
					match.Bounds.Reverse = true
				}
			}
		}
	}
	// Covering: every required output field is available in the index key paths.
	covering := required != nil
	if covering {
		for _, req := range required {
			if req == "" {
				continue
			}
			found := false
			for _, k := range idx.Keys {
				if k.Path == req || len(k.Path) > len(req) && k.Path[:len(req)] == req && k.Path[len(req)] == '.' {
					found = true
					break
				}
			}
			if !found {
				covering = false
				break
			}
		}
	}
	match.Covering = covering
	if match.PrefixMatch == 0 && !match.ProvidesSort {
		return CandidateMatch{}, false
	}
	return match, true
}

// Candidates enumerates indexes for a collection and scores candidates. The
// pure structural matching lives in MatchIndex; this legacy helper returns one
// candidate per index with a default sort by estimated height (callers with
// query predicates should use MatchIndex).
func Candidates(indexes []IndexSpec) []IndexCandidate {
	out := make([]IndexCandidate, 0, len(indexes))
	for _, spec := range indexes {
		summary := SummarizeIndex(spec, IndexStats{})
		out = append(out, IndexCandidate{
			IndexName:     summary.Name,
			EstimatedCost: float64(summary.Height),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].IndexName < out[j].IndexName })
	return out
}

// Cost helpers used by simple planning outside the query package.

// SelectivityFromNDV returns the equality selectivity 1/NDV for an index.
func SelectivityFromNDV(ndv uint64) float64 {
	if ndv == 0 {
		return 0.1
	}
	return math.Max(1/float64(ndv), 1e-9)
}
