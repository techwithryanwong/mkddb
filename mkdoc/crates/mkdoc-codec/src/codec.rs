//! `Codec` trait unifying wire/file encodings for a collection.

use mkdoc_core::Result;

use crate::doc::Document;

pub trait Codec: Send + Sync {
    fn encode(&self, doc: &Document) -> Result<Vec<u8>>;
    fn decode(&self, bytes: &[u8]) -> Result<Document>;
    fn name(&self) -> &'static str;
}

/// TODO(M2): BsonCodec / JsonCodec impls.
pub struct BsonCodec;

impl Codec for BsonCodec {
    fn encode(&self, doc: &Document) -> Result<Vec<u8>> {
        crate::bson::encode(doc)
    }
    fn decode(&self, bytes: &[u8]) -> Result<Document> {
        crate::bson::decode(bytes)
    }
    fn name(&self) -> &'static str {
        "bson"
    }
}
