//! JSON-Schema document validation (`$jsonSchema`), collection option.
//!
//! TODO(M2): JSON Schema subset used by Mongo: bsonType (incl. multiple types),
//! required, properties, additionalProperties, patternProperties, min/max,
//! minLength/maxLength, pattern, enum, items, minItems/maxItems, uniqueItems,
//! allOf/anyOf/oneOf/not, description. Validation levels: strict / moderate
//! (only update valid docs) / off. Error envelope: `Error::Validation` with JSON
//! pointer + message mapping to Mongo error code 121.

use mkdoc_core::Result;

use mkdoc_codec::Document;

#[derive(Debug, Clone)]
pub struct Validator {
    pub schema_json: String,
}

impl Validator {
    /// TODO(M2): compile schema (cache parsed structure per collection epoch).
    pub fn compile(_schema_json: &str) -> Result<Validator> {
        todo!("M2: compile $jsonSchema")
    }

    pub fn validate(&self, _doc: &Document) -> Result<()> {
        todo!("M2: validate document")
    }
}
