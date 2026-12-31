package storage

// Low-level encodings: varint, bitpacking, dictionary, RLE, delta, ZSTD wrapper,
// checksums.
//
// TODO(M1): CRC32C via hash/crc32 with the Castagnoli table (hardware-accelerated).
// TODO(M10): columnar encodings + ZSTD (github.com/klauspost/compress/zstd),
// feature-gated so the skeleton stays stdlib-only.

// Checksum returns the CRC32C of b. TODO(M1): implement.
func Checksum(b []byte) uint32 { panic("TODO(M1): CRC32C checksum") }

// Compress compresses b with zstd. TODO(M10): implement.
func Compress(b []byte) ([]byte, error) { panic("TODO(M10): zstd compress") }

// Decompress decompresses b into exactly rawLen bytes. TODO(M10): implement.
func Decompress(b []byte, rawLen int) ([]byte, error) { panic("TODO(M10): zstd decompress") }

// WriteVarint appends uvarint v to out. TODO(M10): implement (binary.PutUvarint).
func WriteVarint(out *[]byte, v uint64) { panic("TODO(M10): varint encode") }

// ReadVarint reads a uvarint from b, returning (value, bytes consumed).
// TODO(M10): implement (binary.Uvarint with truncation checks).
func ReadVarint(b []byte) (uint64, int, error) { panic("TODO(M10): varint decode") }
