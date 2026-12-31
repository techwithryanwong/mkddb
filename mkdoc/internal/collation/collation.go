// Package collation implements the documented ICU-style collation subset used by
// filters, sorting, grouping, distinct, and index key encoding (COMPATIBILITY.md;
// task M2-15, audit G4).
package collation

// Collation describes a Mongo-compatible collation specification.
// TODO(M2-15): implement Parse/sort keys via golang.org/x/text/collate (or a
// deterministic sort-key generator) and document the supported locale subset.
type Collation struct {
	Locale          string
	Strength        int
	CaseLevel       bool
	CaseFirst       string // "off" | "upper" | "lower"
	NumericOrdering bool
	Alternate       string // "non-ignorable" | "shifted"
	MaxVariable     string // "punct" | "space"
	Normalization   bool
	Backwards       bool
}

// Parse parses a JSON collation document such as {"locale":"en","strength":2}.
func Parse(spec string) (Collation, error) {
	panic("TODO(M2-15): parse collation spec")
}

// SortKey returns a deterministic, comparable sort key for s under c.
func (c Collation) SortKey(s string) []byte {
	panic("TODO(M2-15): collation sort key")
}

// Compare compares two strings under c (-1, 0, +1).
func Compare(a, b string, c Collation) int {
	panic("TODO(M2-15): collation compare")
}
