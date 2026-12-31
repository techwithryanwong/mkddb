package index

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

// Candidates enumerates indexes for a collection and scores candidates.
// TODO(M4): implement; pure functions over query predicates (defined in
// internal/query; to avoid an import cycle this may move into internal/query or
// take a small interface).
func Candidates(indexes []IndexSpec) []IndexCandidate {
	panic("TODO(M4): index candidate enumeration + costing")
}
