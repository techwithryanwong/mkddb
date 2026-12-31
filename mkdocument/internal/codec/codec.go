// Package codec implements the document model helpers and encodings:
// BSON (wire/file), relaxed & extended JSON, field paths, and Document
// construction/lookup/mutation.
//
// Design decision (D4/D6): the canonical stored form of `_doc` is BSON bytes
// (smaller, full type fidelity, zero-copy decode potential); JSON is only used
// at API boundaries, CLI import/export, and the REST frontend.
//
// TODO(M2): hand-rolled BSON codec (preferred for zero-copy + strict allocation
// limits) or the official `go.mongodb.org/mongo-driver/bson` package. Decide in
// M2; the skeleton has zero external dependencies.
package codec

import "github.com/techwithryanwong/mkddb/mkdocument/internal/core"

// Codec unifies an encoding for a collection.
type Codec interface {
	Encode(doc core.Document) ([]byte, error)
	Decode(bytes []byte) (core.Document, error)
	Name() string
}

// BSONCodec is the canonical document codec.
type BSONCodec struct{}

func (BSONCodec) Encode(doc core.Document) ([]byte, error) { return EncodeBSON(doc) }
func (BSONCodec) Decode(b []byte) (core.Document, error)   { return DecodeBSON(b) }
func (BSONCodec) Name() string                             { return "bson" }
