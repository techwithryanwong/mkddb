package index

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// IndexKey is an encoded order-preserving index key.
//
// Encoding must preserve BSON comparison order for range scans:
//   - numeric values normalized across Int32/Int64/Double/Decimal128
//   - strings encoded with collation sort keys (or raw UTF-8 for simple collation)
//   - type tags: 0x01 MinKey ... 0xFF MaxKey per BSON order
//   - composite tuples: field0 bytes + 0x00 separator + field1 bytes ...
//   - descending directions: invert bytes (or store SortDir and scan backwards)
//
// TODO(M3): implement EncodeKey(values, dirs) and a decoder; property test:
// for any a, b: bytes.Compare(Encode(a), Encode(b)) matches core.CompareBSON(a, b).
type IndexKey struct {
	Bytes []byte
}

// EncodeKey encodes a tuple of values into an order-preserving key.
func EncodeKey(values []core.Value) (IndexKey, error) {
	panic("TODO(M3): order-preserving key encoding")
}
