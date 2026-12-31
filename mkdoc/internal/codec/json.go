package codec

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// TODO(M2): JSON <-> Document mapping using encoding/json (with a custom
// decoder that preserves field order if needed). Support both relaxed and
// extended JSON ($oid, $date, $numberLong, $numberDecimal, $binary,
// $regularExpression). Used by CLI, import/export, REST, and admin UI.

// ToRelaxedJSON renders a document as relaxed extended JSON.
func ToRelaxedJSON(doc core.Document) (string, error) {
	panic("TODO(M2): Document -> relaxed JSON")
}

// ToExtendedJSON renders a document as canonical extended JSON.
func ToExtendedJSON(doc core.Document) (string, error) {
	panic("TODO(M2): Document -> extended JSON")
}

// FromJSON parses relaxed or extended JSON into a document.
func FromJSON(text string) (core.Document, error) {
	panic("TODO(M2): JSON -> Document")
}
