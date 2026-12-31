package codec

import "github.com/techwithryanwong/mkddb/mkdocument/internal/core"

// Get returns a top-level field value.
func Get(doc core.Document, key string) (core.Value, bool) {
	for _, f := range doc {
		if f.Key == key {
			return f.Value, true
		}
	}
	return core.Value{}, false
}

// Set inserts or replaces a top-level field, preserving position on replace.
func Set(doc *core.Document, key string, value core.Value) {
	for i := range *doc {
		if (*doc)[i].Key == key {
			(*doc)[i].Value = value
			return
		}
	}
	*doc = append(*doc, core.Field{Key: key, Value: value})
}

// Remove deletes a top-level field, returning whether it existed.
func Remove(doc *core.Document, key string) bool {
	for i := range *doc {
		if (*doc)[i].Key == key {
			copy((*doc)[i:], (*doc)[i+1:])
			(*doc)[len(*doc)-1] = core.Field{}
			*doc = (*doc)[:len(*doc)-1]
			return true
		}
	}
	return false
}

// EncodedSize returns the exact BSON byte count, or zero for invalid documents.
func EncodedSize(doc core.Document) int {
	encoder := bsonEncoder{max: core.MaxDocumentBytes, countOnly: true}
	if encoder.document(doc, 0) != nil {
		return 0
	}
	return encoder.len()
}

func DeepClone(doc core.Document) core.Document { return doc.Clone() }

// CanonicalHash matches BSON comparison equality, including equal numeric types.
func CanonicalHash(doc core.Document) uint64 {
	return core.HashValue(core.Value{Kind: core.KindDocument, Doc: doc})
}

func Equal(a, b core.Document) bool {
	return core.EqualBSON(core.Value{Kind: core.KindDocument, Doc: a}, core.Value{Kind: core.KindDocument, Doc: b})
}
