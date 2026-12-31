package timeseries

// Time-series compression: delta-of-delta for timestamps, Gorilla XOR / Chimp
// for floating-point values, delta + zigzag varint for integers, RLE for constant
// columns. Columnar, chunked (128-value blocks) for random access.
//
// TODO(M10): implement codecs + tests: round-trip exactness for all float64 bit
// patterns (including NaN/inf/-0.0), compression ratio targets (>= 5x typical
// metrics data), random-access decode within a block.

// EncodeTimestamps appends delta-of-delta encoded timestamps to out.
func EncodeTimestamps(ts []int64, out *[]byte) { panic("TODO(M10): delta-of-delta timestamp encoding") }

// DecodeTimestamps decodes count timestamps from bytes.
func DecodeTimestamps(b []byte, count int) ([]int64, error) {
	panic("TODO(M10): timestamp decoding")
}
