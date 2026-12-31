package doc

// SortSpec is a sort specification: direction per path, collation, array sort
// semantics, mapping to index-provided order / top-K heap.
//
// TODO(M2/M4): parse sort doc `{"a": 1, "b": -1}` into []SortKey; comparator
// using BSON order + collation; multiple keys on array fields error like Mongo;
// the planner detects when an index satisfies the sort (prefix/direction) and
// avoids a blocking sort; top-K heap when limit is present.
type SortSpec struct {
	Raw string
}

// ParseSort parses a sort specification.
func ParseSort(raw string) (*SortSpec, error) { panic("TODO(M2): parse sort spec") }
