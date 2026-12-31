package observe

// Recommendation is one index-advisor suggestion.
type Recommendation struct {
	Collection              string
	Action                  string
	EstimatedImprovementPct float32
	Rationale               string
}

// Advisor analyzes query logs + stats and recommends indexes.
//
// Inputs: query log shapes (filter predicates + sort + projections), stats,
// existing indexes, per-query cost. Output: recommendations:
//   - create index (with spec, estimated benefit from selectivity/cardinality)
//   - drop unused / duplicate index (usage counters = 0 over the window)
//   - convert to a covering index; use a different index order
//   - auto-approve mode: create the index in the background (online build) after
//     a threshold of slow queries; always version/audit recommendations; user can
//     reject/apply
//
// TODO(M12): implement shape normalization + candidate generation (single-field,
// compound equality+sort prefixes, multikey detection) + benefit simulation via
// stats; recommend endpoint in the admin API.
type Advisor struct{}

// Analyze produces recommendations.
func (a *Advisor) Analyze() ([]Recommendation, error) {
	panic("TODO(M12): index advisor")
}
