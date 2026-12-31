package storage

// Warm tier: columnar compressed blocks for large or cold documents.
//
// Block format sketch:
//
//	header: magic, block_id, doc_count, encoding ids, compressed_len, crc32c
//	columns:
//	  - doc_id / slot delta-encoded
//	  - payload offsets (varint)
//	  - payload bytes (ZSTD, optional dictionary)
//	  - per-column zone map (min/max) + bloom filter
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
