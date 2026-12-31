package storage

// Warm tier: compressed block store for large or cold documents.
//
// Scope clarification (D19): for arbitrary schemaless documents the warm tier is
// a ZSTD-compressed block store with a per-block offset index, not a full
// columnar engine. A block stores the encoded documents in block order plus:
//
//	header: magic, block_id, doc_count, codec ids, compressed_len, crc32c
//	offset index: doc_id delta + payload offsets (varint)
//	block-level zone map (min/max of extracted top-level fields) + bloom filter
//	payload: ZSTD (optional dictionary for common strings/keys)
//
// True columnar layout (per-field columns, RLE/delta encodings) is used for
// time-series buckets (internal/timeseries) and collections that declare a typed
// schema/paths. Queries over the block store use vectorized decode of surviving
// docs. The "HTAP" advantage comes from the vectorized executor + block pruning,
// not from magically columnar-izing schemaless documents.
//
// TODO(M10): implement with github.com/klauspost/compress/zstd; target block
// size 1-4 MiB; doc-level offset index for point lookups; dictionary dedup for
// JSON keys / common strings; per-block zone maps + bloom for pruning.
type ColumnEncoding uint8

const (
	EncPlain ColumnEncoding = iota
	EncDictionary
	EncRLE
	EncDelta
	EncZstd
)

// WarmBlockMeta describes one columnar block.
type WarmBlockMeta struct {
	BlockID       uint64
	DocCount      uint32
	CompressedLen uint32
	RawLen        uint32
	MinDocID      uint64
	MaxDocID      uint64
}

// WarmTier manages warm-tier block files.
type WarmTier struct{}

// WriteBlock writes a batch of (slot, payload) documents as one compressed
// columnar block and returns its metadata. TODO(M10): implement.
func (w *WarmTier) WriteBlock(docs []SlotDoc) (WarmBlockMeta, error) {
	panic("TODO(M10): warm-tier block write")
}

// ReadDoc reads one document by doc/slot id via the block offset index.
// TODO(M10): implement.
func (w *WarmTier) ReadDoc(docID uint64) ([]byte, bool, error) {
	panic("TODO(M10): warm-tier point read")
}
