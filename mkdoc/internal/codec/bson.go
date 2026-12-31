package codec

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// MaxBSONBytes is the BSON spec document cap (16 MiB); the engine may enforce a
// lower per-collection cap from core.Config/CollectionOptions.
const MaxBSONBytes = 16 * 1024 * 1024

// TODO(M2): implement the full BSON codec with:
//   - element types: double 0x01, string 0x02, document 0x03, array 0x04,
//     binary 0x05, objectid 0x07, bool 0x08, datetime 0x09, null 0x0A, regex 0x0B,
//     int32 0x10, timestamp 0x11, int64 0x12, decimal128 0x13, minkey/maxkey
//   - size cap check BEFORE allocation (untrusted client input)
//   - zero-copy decode ONLY inside internal batch scans where the source buffer
//     is pinned for the scan's lifetime (Go strings are immutable; aliasing via
//     unsafe.String is allowed only behind an internal API — public DecodeBSON
//     COPIES strings/binary into owned memory so pooled buffers can be reused
//     safely). See docs/COMPATIBILITY.md + ARCHITECTURE.md "Zero-copy rules".
//   - decode into pooled buffers on the hot read path (copying out owned values)
//   - canonical re-encode for size checks/uniqueness
//   - fuzz target: arbitrary bytes -> no panic, bounded allocations

// EncodeBSON encodes a document to BSON bytes.
func EncodeBSON(doc core.Document) ([]byte, error) {
	panic("TODO(M2): BSON encode")
}

// DecodeBSON decodes BSON bytes into a document.
func DecodeBSON(b []byte) (core.Document, error) {
	panic("TODO(M2): BSON decode")
}
