package core

import "fmt"

// ValueKind enumerates BSON-compatible document value kinds.
type ValueKind uint8

const (
	KindNull ValueKind = iota
	KindBool
	KindInt32
	KindInt64
	KindDouble
	KindDecimal128
	KindString
	KindObjectIDValue
	KindDateTime
	KindBinary
	KindArray
	KindDocument
	KindRegex
	// TODO: MinKey, MaxKey, Timestamp, UUID (subtype of binary).
)

// Value is the canonical in-memory BSON-like value.
// TODO(M2): numeric cross-type comparison (Int32/Int64/Double/Decimal128) without
// precision loss; BSON total ordering; canonical hash for grouping/indexing;
// Decimal128 representation + arithmetic.
type Value struct {
	Kind    ValueKind
	Bool    bool
	Int32   int32
	Int64   int64
	Double  float64
	Decimal string // TODO: proper 16-byte Decimal128
	Str     string
	OID     ObjectID
	TimeMs  int64 // milliseconds since Unix epoch (BSON DateTime)
	Bytes   []byte
	Array   []Value
	Doc     Document
	Regex   string
}

// Document is an ordered list of fields (order preserved for BSON round-trip).
type Document []Field

// Field is one key/value pair of a document.
type Field struct {
	Key   string
	Value Value
}

// TypeName returns the Mongo/BSON type name for this value.
func (v Value) TypeName() string {
	switch v.Kind {
	case KindNull:
		return "null"
	case KindBool:
		return "bool"
	case KindInt32:
		return "int"
	case KindInt64:
		return "long"
	case KindDouble:
		return "double"
	case KindDecimal128:
		return "decimal"
	case KindString:
		return "string"
	case KindObjectIDValue:
		return "objectId"
	case KindDateTime:
		return "date"
	case KindBinary:
		return "binData"
	case KindArray:
		return "array"
	case KindDocument:
		return "object"
	case KindRegex:
		return "regex"
	default:
		return fmt.Sprintf("unknown(%d)", v.Kind)
	}
}

// CompareBSON implements the BSON comparison order. TODO(M2): implement full
// total order: MinKey < Null < Numbers < String < Object < Array < BinData <
// ObjectId < Bool < Date < Timestamp < Regex < MaxKey, with numeric cross-type
// comparison and collation hooks.
func CompareBSON(a, b Value) int {
	panic("TODO(M2): BSON total ordering")
}
