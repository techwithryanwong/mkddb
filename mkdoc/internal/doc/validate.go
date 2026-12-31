package doc

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// Validator implements JSON-Schema document validation (`$jsonSchema`).
//
// TODO(M2): JSON Schema subset used by Mongo: bsonType (incl. multiple types),
// required, properties, additionalProperties, patternProperties, min/max,
// minLength/maxLength, pattern, enum, items, minItems/maxItems, uniqueItems,
// allOf/anyOf/oneOf/not, description. Validation levels: strict / moderate
// (only update valid docs) / off. Error envelope: core.KindValidation with JSON
// pointer + message, mapping to Mongo error code 121.
type Validator struct {
	SchemaJSON string
}

// CompileValidator compiles a schema (cached parsed structure per collection epoch).
func CompileValidator(schemaJSON string) (*Validator, error) {
	panic("TODO(M2): compile $jsonSchema")
}

// Validate checks doc against the compiled schema.
func (v *Validator) Validate(doc core.Document) error { panic("TODO(M2): validate document") }
