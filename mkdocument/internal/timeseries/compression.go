package timeseries

import (
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Time-series compression codecs (task M10-05):
//   - delta-of-delta timestamps (Gorilla-style bucket coding)
//   - Gorilla XOR float64 values (exact bit patterns incl. NaN/Inf/-0)
//   - delta + zigzag varint int64 columns
//   - RLE constant columns
//
// All multi-value columns are split into independent blocks of at most
// CompressionBlockSize values; every encoded block is length-prefixed so random
// access can skip blocks without decoding them.

const (
	CompressionBlockSize = 128
	maxBlockPayload      = 1 << 20
	maxColumnCount       = 1 << 26
)

type bitWriter struct {
	buf   []byte
	cur   byte
	nbits uint8
}

func (w *bitWriter) writeBit(b uint8) {
	if b&1 != 0 {
		w.cur |= 1 << (7 - w.nbits)
	}
	w.nbits++
	if w.nbits == 8 {
		w.buf = append(w.buf, w.cur)
		w.cur = 0
		w.nbits = 0
	}
}

func (w *bitWriter) writeBits(val uint64, n int) {
	for i := n - 1; i >= 0; i-- {
		w.writeBit(uint8(val >> uint(i)))
	}
}

func (w *bitWriter) finish() []byte {
	if w.nbits > 0 {
		w.buf = append(w.buf, w.cur)
		w.cur = 0
		w.nbits = 0
	}
	return w.buf
}

type bitReader struct {
	buf    []byte
	bitPos int
}

func (r *bitReader) readBit() (uint8, error) {
	if r.bitPos >= len(r.buf)*8 {
		return 0, core.Newf(core.KindCorrupt, "compressed bitstream truncated")
	}
	byteIdx := r.bitPos / 8
	bitIdx := 7 - (r.bitPos % 8)
	r.bitPos++
	return (r.buf[byteIdx] >> uint(bitIdx)) & 1, nil
}

func (r *bitReader) readBits(n int) (uint64, error) {
	if n < 0 || n > 64 {
		return 0, core.Newf(core.KindCorrupt, "invalid bit read length %d", n)
	}
	var v uint64
	for i := 0; i < n; i++ {
		b, err := r.readBit()
		if err != nil {
			return 0, err
		}
		v = (v << 1) | uint64(b)
	}
	return v, nil
}

func zigzagEncode(v int64) uint64 { return uint64(v<<1) ^ uint64(v>>63) }
func zigzagDecode(u uint64) int64 { return int64(u>>1) ^ -int64(u&1) }

func appendBlock(out *[]byte, payload []byte) error {
	if len(payload) > maxBlockPayload {
		return core.Newf(core.KindValidation, "compressed block payload %d exceeds max %d", len(payload), maxBlockPayload)
	}
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], uint64(len(payload)))
	*out = append(*out, tmp[:n]...)
	*out = append(*out, payload...)
	return nil
}

func nextBlock(data []byte, pos *int) ([]byte, error) {
	if *pos >= len(data) {
		return nil, core.Newf(core.KindCorrupt, "compressed block missing")
	}
	n, used := binary.Uvarint(data[*pos:])
	if used <= 0 {
		return nil, core.Newf(core.KindCorrupt, "invalid compressed block length prefix")
	}
	if n > maxBlockPayload {
		return nil, core.Newf(core.KindCorrupt, "compressed block length %d exceeds max %d", n, maxBlockPayload)
	}
	start := *pos + used
	end := start + int(n)
	if end > len(data) || end < start {
		return nil, core.Newf(core.KindCorrupt, "compressed block truncated: need %d bytes", n)
	}
	*pos = end
	return data[start:end], nil
}

func validateCount(count int) error {
	if count < 0 {
		return core.Newf(core.KindValidation, "negative value count %d", count)
	}
	if count > maxColumnCount {
		return core.Newf(core.KindValidation, "value count %d exceeds limit %d", count, maxColumnCount)
	}
	return nil
}

// EncodeTimestamps appends delta-of-delta encoded timestamps to out.
func EncodeTimestamps(ts []int64, out *[]byte) {
	for start := 0; start < len(ts); start += CompressionBlockSize {
		end := start + CompressionBlockSize
		if end > len(ts) {
			end = len(ts)
		}
		payload := encodeTimestampBlock(ts[start:end])
		_ = appendBlock(out, payload)
	}
}

func encodeTimestampBlock(ts []int64) []byte {
	payload := make([]byte, 0, len(ts))
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], zigzagEncode(ts[0]))
	payload = append(payload, tmp[:n]...)
	if len(ts) == 1 {
		return payload
	}
	prevDelta := int64(uint64(ts[1]) - uint64(ts[0]))
	n = binary.PutUvarint(tmp[:], zigzagEncode(prevDelta))
	payload = append(payload, tmp[:n]...)
	if len(ts) == 2 {
		return payload
	}
	bw := &bitWriter{}
	prev := ts[1]
	for i := 2; i < len(ts); i++ {
		delta := int64(uint64(ts[i]) - uint64(prev))
		dod := int64(uint64(delta) - uint64(prevDelta))
		switch {
		case dod == 0:
			bw.writeBit(0)
		case dod >= -63 && dod <= 64:
			bw.writeBits(0b10, 2)
			bw.writeBits(uint64(dod+63), 7)
		case dod >= -255 && dod <= 256:
			bw.writeBits(0b110, 3)
			bw.writeBits(uint64(dod+255), 9)
		case dod >= -2047 && dod <= 2048:
			bw.writeBits(0b1110, 4)
			bw.writeBits(uint64(dod+2047), 12)
		default:
			bw.writeBits(0b1111, 4)
			bw.writeBits(uint64(dod), 64)
		}
		prev = ts[i]
		prevDelta = delta
	}
	payload = append(payload, bw.finish()...)
	return payload
}

func decodeTimestampBlock(payload []byte, count int) ([]int64, error) {
	if count <= 0 {
		return nil, nil
	}
	pos := 0
	readVarint := func() (uint64, error) {
		if pos >= len(payload) {
			return 0, core.Newf(core.KindCorrupt, "timestamp block varint truncated")
		}
		v, n := binary.Uvarint(payload[pos:])
		if n <= 0 {
			return 0, core.Newf(core.KindCorrupt, "invalid timestamp block varint")
		}
		pos += n
		return v, nil
	}
	first, err := readVarint()
	if err != nil {
		return nil, err
	}
	out := make([]int64, count)
	out[0] = zigzagDecode(first)
	if count == 1 {
		return out, nil
	}
	d0, err := readVarint()
	if err != nil {
		return nil, err
	}
	prevDelta := zigzagDecode(d0)
	out[1] = int64(uint64(out[0]) + uint64(prevDelta))
	if count == 2 {
		return out, nil
	}
	br := &bitReader{buf: payload[pos:]}
	prev := out[1]
	for i := 2; i < count; i++ {
		b, err := br.readBit()
		if err != nil {
			return nil, err
		}
		var dod int64
		if b == 0 {
			dod = 0
		} else {
			b, err = br.readBit()
			if err != nil {
				return nil, err
			}
			switch b {
			case 0:
				v, err := br.readBits(7)
				if err != nil {
					return nil, err
				}
				dod = int64(v) - 63
			default:
				b, err = br.readBit()
				if err != nil {
					return nil, err
				}
				if b == 0 {
					v, err := br.readBits(9)
					if err != nil {
						return nil, err
					}
					dod = int64(v) - 255
				} else {
					b, err = br.readBit()
					if err != nil {
						return nil, err
					}
					if b == 0 {
						v, err := br.readBits(12)
						if err != nil {
							return nil, err
						}
						dod = int64(v) - 2047
					} else {
						v, err := br.readBits(64)
						if err != nil {
							return nil, err
						}
						dod = int64(v)
					}
				}
			}
		}
		delta := int64(uint64(prevDelta) + uint64(dod))
		cur := int64(uint64(prev) + uint64(delta))
		out[i] = cur
		prev = cur
		prevDelta = delta
	}
	return out, nil
}

// DecodeTimestamps decodes count timestamps from b.
func DecodeTimestamps(b []byte, count int) ([]int64, error) {
	if err := validateCount(count); err != nil {
		return nil, err
	}
	if count == 0 {
		return []int64{}, nil
	}
	out := make([]int64, 0, count)
	pos := 0
	for len(out) < count {
		n := count - len(out)
		if n > CompressionBlockSize {
			n = CompressionBlockSize
		}
		payload, err := nextBlock(b, &pos)
		if err != nil {
			return nil, err
		}
		block, err := decodeTimestampBlock(payload, n)
		if err != nil {
			return nil, err
		}
		out = append(out, block...)
	}
	return out, nil
}

// DecodeTimestampsAt decodes one timestamp at index from the encoded stream by
// skipping earlier blocks (random access within/across blocks).
func DecodeTimestampsAt(b []byte, count, index int) (int64, error) {
	if err := validateCount(count); err != nil {
		return 0, err
	}
	if index < 0 || index >= count {
		return 0, core.Newf(core.KindValidation, "index %d out of range [0,%d)", index, count)
	}
	pos := 0
	blockStart := 0
	for blockStart <= index {
		n := count - blockStart
		if n > CompressionBlockSize {
			n = CompressionBlockSize
		}
		payload, err := nextBlock(b, &pos)
		if err != nil {
			return 0, err
		}
		if index < blockStart+n {
			block, err := decodeTimestampBlock(payload, n)
			if err != nil {
				return 0, err
			}
			return block[index-blockStart], nil
		}
		blockStart += n
	}
	return 0, core.Newf(core.KindValidation, "index %d out of range", index)
}

// EncodeFloats appends Gorilla XOR-encoded float64 values to out (exact bit
// patterns, including NaN payloads, infinities and -0).
func EncodeFloats(vals []float64, out *[]byte) {
	for start := 0; start < len(vals); start += CompressionBlockSize {
		end := start + CompressionBlockSize
		if end > len(vals) {
			end = len(vals)
		}
		_ = appendBlock(out, encodeFloatBlock(vals[start:end]))
	}
}

func encodeFloatBlock(vals []float64) []byte {
	if len(vals) == 0 {
		return nil
	}
	payload := make([]byte, 0, 8+len(vals)*2)
	var first [8]byte
	binary.LittleEndian.PutUint64(first[:], math.Float64bits(vals[0]))
	payload = append(payload, first[:]...)
	if len(vals) == 1 {
		return payload
	}
	bw := &bitWriter{}
	prev := math.Float64bits(vals[0])
	haveWindow := false
	var prevLeading uint64
	var prevTrailing uint64
	var prevSigLen uint64
	for i := 1; i < len(vals); i++ {
		cur := math.Float64bits(vals[i])
		xor := cur ^ prev
		if xor == 0 {
			bw.writeBit(0)
		} else {
			bw.writeBit(1)
			leading := uint64(bits.LeadingZeros64(xor))
			if leading > 31 {
				leading = 31
			}
			trailing := uint64(bits.TrailingZeros64(xor))
			sigLen := uint64(64) - leading - trailing
			if haveWindow && leading >= prevLeading && trailing >= prevTrailing {
				bw.writeBit(0)
				bw.writeBits(xor>>prevTrailing, int(prevSigLen))
			} else {
				bw.writeBit(1)
				bw.writeBits(leading, 5)
				bw.writeBits(sigLen-1, 6)
				bw.writeBits(xor>>trailing, int(sigLen))
				prevLeading = leading
				prevTrailing = trailing
				prevSigLen = sigLen
				haveWindow = true
			}
		}
		prev = cur
	}
	payload = append(payload, bw.finish()...)
	return payload
}

func decodeFloatBlock(payload []byte, count int) ([]float64, error) {
	if count <= 0 {
		return nil, nil
	}
	if len(payload) < 8 {
		return nil, core.Newf(core.KindCorrupt, "float block missing first value")
	}
	out := make([]float64, count)
	prev := binary.LittleEndian.Uint64(payload[0:8])
	out[0] = math.Float64frombits(prev)
	if count == 1 {
		if len(payload) != 8 {
			return nil, core.Newf(core.KindCorrupt, "trailing bytes in float block")
		}
		return out, nil
	}
	br := &bitReader{buf: payload[8:]}
	haveWindow := false
	var prevLeading uint64
	var prevTrailing uint64
	var prevSigLen uint64
	for i := 1; i < count; i++ {
		control, err := br.readBit()
		if err != nil {
			return nil, err
		}
		var cur uint64
		if control == 0 {
			cur = prev
		} else {
			control2, err := br.readBit()
			if err != nil {
				return nil, err
			}
			if control2 == 0 {
				if !haveWindow {
					return nil, core.Newf(core.KindCorrupt, "float XOR window reused before definition")
				}
				field, err := br.readBits(int(prevSigLen))
				if err != nil {
					return nil, err
				}
				cur = prev ^ (field << prevTrailing)
			} else {
				leading, err := br.readBits(5)
				if err != nil {
					return nil, err
				}
				sigMinus1, err := br.readBits(6)
				if err != nil {
					return nil, err
				}
				sigLen := sigMinus1 + 1
				if leading+sigLen > 64 {
					return nil, core.Newf(core.KindCorrupt, "invalid float XOR window leading=%d sigLen=%d", leading, sigLen)
				}
				field, err := br.readBits(int(sigLen))
				if err != nil {
					return nil, err
				}
				trailing := 64 - leading - sigLen
				cur = prev ^ (field << trailing)
				prevLeading, prevTrailing, prevSigLen = leading, trailing, sigLen
				haveWindow = true
				_ = prevLeading
			}
		}
		out[i] = math.Float64frombits(cur)
		prev = cur
	}
	return out, nil
}

// EncodeFloat64s is an alias for EncodeFloats.
func EncodeFloat64s(vals []float64, out *[]byte) { EncodeFloats(vals, out) }

// DecodeFloats decodes count Gorilla XOR-encoded float64 values.
func DecodeFloats(b []byte, count int) ([]float64, error) {
	if err := validateCount(count); err != nil {
		return nil, err
	}
	if count == 0 {
		return []float64{}, nil
	}
	out := make([]float64, 0, count)
	pos := 0
	for len(out) < count {
		n := count - len(out)
		if n > CompressionBlockSize {
			n = CompressionBlockSize
		}
		payload, err := nextBlock(b, &pos)
		if err != nil {
			return nil, err
		}
		block, err := decodeFloatBlock(payload, n)
		if err != nil {
			return nil, err
		}
		out = append(out, block...)
	}
	return out, nil
}

// DecodeFloat64s is an alias for DecodeFloats.
func DecodeFloat64s(b []byte, count int) ([]float64, error) { return DecodeFloats(b, count) }

// DecodeFloatsAt decodes one float value by block index.
func DecodeFloatsAt(b []byte, count, index int) (float64, error) {
	if err := validateCount(count); err != nil {
		return 0, err
	}
	if index < 0 || index >= count {
		return 0, core.Newf(core.KindValidation, "index %d out of range [0,%d)", index, count)
	}
	pos := 0
	blockStart := 0
	for blockStart <= index {
		n := count - blockStart
		if n > CompressionBlockSize {
			n = CompressionBlockSize
		}
		payload, err := nextBlock(b, &pos)
		if err != nil {
			return 0, err
		}
		if index < blockStart+n {
			block, err := decodeFloatBlock(payload, n)
			if err != nil {
				return 0, err
			}
			return block[index-blockStart], nil
		}
		blockStart += n
	}
	return 0, core.Newf(core.KindValidation, "index %d out of range", index)
}

// EncodeInt64s appends delta+zigzag-varint encoded int64 values to out.
func EncodeInt64s(vals []int64, out *[]byte) {
	for start := 0; start < len(vals); start += CompressionBlockSize {
		end := start + CompressionBlockSize
		if end > len(vals) {
			end = len(vals)
		}
		payload := encodeInt64Block(vals[start:end])
		_ = appendBlock(out, payload)
	}
}

func encodeInt64Block(vals []int64) []byte {
	payload := make([]byte, 0, len(vals)*2)
	var tmp [binary.MaxVarintLen64]byte
	if len(vals) == 0 {
		return payload
	}
	n := binary.PutUvarint(tmp[:], zigzagEncode(vals[0]))
	payload = append(payload, tmp[:n]...)
	prev := vals[0]
	for i := 1; i < len(vals); i++ {
		delta := int64(uint64(vals[i]) - uint64(prev))
		n = binary.PutUvarint(tmp[:], zigzagEncode(delta))
		payload = append(payload, tmp[:n]...)
		prev = vals[i]
	}
	return payload
}

func decodeInt64Block(payload []byte, count int) ([]int64, error) {
	if count <= 0 {
		return nil, nil
	}
	pos := 0
	readVarint := func() (uint64, error) {
		if pos >= len(payload) {
			return 0, core.Newf(core.KindCorrupt, "int64 block varint truncated")
		}
		v, n := binary.Uvarint(payload[pos:])
		if n <= 0 {
			return 0, core.Newf(core.KindCorrupt, "invalid int64 block varint")
		}
		pos += n
		return v, nil
	}
	first, err := readVarint()
	if err != nil {
		return nil, err
	}
	out := make([]int64, count)
	out[0] = zigzagDecode(first)
	prev := out[0]
	for i := 1; i < count; i++ {
		d, err := readVarint()
		if err != nil {
			return nil, err
		}
		prev = int64(uint64(prev) + uint64(zigzagDecode(d)))
		out[i] = prev
	}
	return out, nil
}

// DecodeInt64s decodes count delta+zigzag encoded int64 values.
func DecodeInt64s(b []byte, count int) ([]int64, error) {
	if err := validateCount(count); err != nil {
		return nil, err
	}
	if count == 0 {
		return []int64{}, nil
	}
	out := make([]int64, 0, count)
	pos := 0
	for len(out) < count {
		n := count - len(out)
		if n > CompressionBlockSize {
			n = CompressionBlockSize
		}
		payload, err := nextBlock(b, &pos)
		if err != nil {
			return nil, err
		}
		block, err := decodeInt64Block(payload, n)
		if err != nil {
			return nil, err
		}
		out = append(out, block...)
	}
	return out, nil
}

// DecodeInt64sAt decodes one int64 value by index.
func DecodeInt64sAt(b []byte, count, index int) (int64, error) {
	if err := validateCount(count); err != nil {
		return 0, err
	}
	if index < 0 || index >= count {
		return 0, core.Newf(core.KindValidation, "index %d out of range [0,%d)", index, count)
	}
	pos := 0
	blockStart := 0
	for blockStart <= index {
		n := count - blockStart
		if n > CompressionBlockSize {
			n = CompressionBlockSize
		}
		payload, err := nextBlock(b, &pos)
		if err != nil {
			return 0, err
		}
		if index < blockStart+n {
			block, err := decodeInt64Block(payload, n)
			if err != nil {
				return 0, err
			}
			return block[index-blockStart], nil
		}
		blockStart += n
	}
	return 0, core.Newf(core.KindValidation, "index %d out of range", index)
}

// EncodeRLEUint64 appends run-length encoded uint64 values to out. Each run is
// [uvarint runLen][uvarint value].
func EncodeRLEUint64(vals []uint64, out *[]byte) {
	var tmp [binary.MaxVarintLen64]byte
	for i := 0; i < len(vals); {
		j := i + 1
		for j < len(vals) && vals[j] == vals[i] {
			j++
		}
		n := binary.PutUvarint(tmp[:], uint64(j-i))
		*out = append(*out, tmp[:n]...)
		n = binary.PutUvarint(tmp[:], vals[i])
		*out = append(*out, tmp[:n]...)
		i = j
	}
}

// DecodeRLEUint64 decodes count RLE uint64 values.
func DecodeRLEUint64(b []byte, count int) ([]uint64, error) {
	if err := validateCount(count); err != nil {
		return nil, err
	}
	if count == 0 {
		return []uint64{}, nil
	}
	out := make([]uint64, 0, count)
	pos := 0
	for len(out) < count {
		if pos >= len(b) {
			return nil, core.Newf(core.KindCorrupt, "RLE stream truncated")
		}
		run, n := binary.Uvarint(b[pos:])
		if n <= 0 {
			return nil, core.Newf(core.KindCorrupt, "invalid RLE run length")
		}
		pos += n
		if run == 0 || run > uint64(count-len(out)) {
			return nil, core.Newf(core.KindCorrupt, "RLE run length %d invalid for remaining %d values", run, count-len(out))
		}
		if pos >= len(b) {
			return nil, core.Newf(core.KindCorrupt, "RLE stream missing value")
		}
		val, n := binary.Uvarint(b[pos:])
		if n <= 0 {
			return nil, core.Newf(core.KindCorrupt, "invalid RLE value")
		}
		pos += n
		for i := uint64(0); i < run; i++ {
			out = append(out, val)
		}
	}
	return out, nil
}

// EncodeRLEInt64 appends RLE-compressed int64 values using zigzag values.
func EncodeRLEInt64(vals []int64, out *[]byte) {
	var tmp [binary.MaxVarintLen64]byte
	for i := 0; i < len(vals); {
		j := i + 1
		for j < len(vals) && vals[j] == vals[i] {
			j++
		}
		n := binary.PutUvarint(tmp[:], uint64(j-i))
		*out = append(*out, tmp[:n]...)
		n = binary.PutUvarint(tmp[:], zigzagEncode(vals[i]))
		*out = append(*out, tmp[:n]...)
		i = j
	}
}

// DecodeRLEInt64 decodes count RLE int64 values.
func DecodeRLEInt64(b []byte, count int) ([]int64, error) {
	u, err := DecodeRLEUint64(b, count)
	if err != nil {
		return nil, err
	}
	out := make([]int64, len(u))
	for i, v := range u {
		out[i] = zigzagDecode(v)
	}
	return out, nil
}

// DecodeRLEUint64At decodes one RLE value by scanning runs without expanding
// earlier values.
func DecodeRLEUint64At(b []byte, count, index int) (uint64, error) {
	if err := validateCount(count); err != nil {
		return 0, err
	}
	if index < 0 || index >= count {
		return 0, core.Newf(core.KindValidation, "index %d out of range [0,%d)", index, count)
	}
	pos, seen := 0, 0
	for seen <= index {
		if pos >= len(b) {
			return 0, core.Newf(core.KindCorrupt, "RLE stream truncated")
		}
		run, n := binary.Uvarint(b[pos:])
		if n <= 0 || run == 0 {
			return 0, core.Newf(core.KindCorrupt, "invalid RLE run length")
		}
		pos += n
		val, n := binary.Uvarint(b[pos:])
		if n <= 0 {
			return 0, core.Newf(core.KindCorrupt, "invalid RLE value")
		}
		pos += n
		if index < seen+int(run) {
			return val, nil
		}
		seen += int(run)
		if seen > count {
			return 0, core.Newf(core.KindCorrupt, "RLE run exceeds count")
		}
	}
	return 0, core.Newf(core.KindCorrupt, "RLE index not found")
}
