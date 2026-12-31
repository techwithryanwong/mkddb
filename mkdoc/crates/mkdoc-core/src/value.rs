//! The canonical in-memory BSON-like value model.
//!
//! TODO(M2): move this into `mkdoc-codec` (with encoding/decoding) or keep it here
//! and re-export; decide once codec exists (avoid duplicate `Document` type).
//! TODO: total comparison order matching BSON type order + collation hooks.
//! TODO: numeric cross-type comparison (Int32/Int64/Double/Decimal128) without
//! precision loss; Decimal128 representation.
//! TODO: canonical hash for grouping/indexing.

/// Ordered document as key/value pairs (order preserved for BSON round-trip).
pub type Document = Vec<(String, Value)>;

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int32(i32),
    Int64(i64),
    Double(f64),
    /// TODO: proper Decimal128 (16 bytes) + arithmetic.
    Decimal128(String),
    String(String),
    ObjectId([u8; 12]),
    /// Milliseconds since Unix epoch (BSON DateTime).
    DateTime(i64),
    Binary(Vec<u8>),
    Array(Vec<Value>),
    Document(Document),
    /// TODO: Regex(pattern, options), Timestamp, Uuid, MinKey/MaxKey.
    Regex(String),
}

impl Value {
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Null => "null",
            Value::Bool(_) => "bool",
            Value::Int32(_) => "int",
            Value::Int64(_) => "long",
            Value::Double(_) => "double",
            Value::Decimal128(_) => "decimal",
            Value::String(_) => "string",
            Value::ObjectId(_) => "objectId",
            Value::DateTime(_) => "date",
            Value::Binary(_) => "binData",
            Value::Array(_) => "array",
            Value::Document(_) => "object",
            Value::Regex(_) => "regex",
        }
    }
}

/// TODO: implement BSON comparison order:
/// MinKey < Null < Numbers < String < Object < Array < BinData < ObjectId <
/// Bool < Date < Timestamp < Regex < MaxKey.
impl PartialOrd for Value {
    fn partial_cmp(&self, _other: &Self) -> Option<std::cmp::Ordering> {
        todo!("M2: BSON total ordering")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn type_names_match_bson_names() {
        assert_eq!(Value::Int64(1).type_name(), "long");
        assert_eq!(Value::String("x".into()).type_name(), "string");
        assert_eq!(Value::Array(vec![]).type_name(), "array");
    }
}
