package protocol

// Wire compression: zstd / snappy / zlib frames (Mongo OP_COMPRESSED).
// Negotiated in hello via `compression: [...]`.
//
// TODO(M5): zstd (default), snappy (driver parity), zlib; compressor id mapping
// (0 noop, 1 snappy, 2 zlib, 3 zstd); frame size limits; decompress with bounded
// allocation (untrusted input).

// Compressor is a wire compression algorithm.
type Compressor uint8

const (
	CompNoop Compressor = iota
	CompSnappy
	CompZlib
	CompZstd
)

// Compress compresses bytes with algo.
func Compress(algo Compressor, b []byte) ([]byte, error) { panic("TODO(M5): wire compression") }

// Decompress decompresses bytes, failing if output would exceed maxOut.
func Decompress(algo Compressor, b []byte, maxOut int) ([]byte, error) {
	panic("TODO(M5): wire decompression (bounded)")
}
