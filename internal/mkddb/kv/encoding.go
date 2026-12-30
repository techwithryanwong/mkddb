package kv

import (
	"encoding/binary"
	"math"
	"strconv"
)

// Listpack-style compact collection encoding.
//
// Layout: marker byte 0xF7, then a uvarint element count, then elements. A
// string is encoded as one uvarint header: low bit 1 means a canonical decimal
// integer stored zigzag-varint (no payload bytes); low bit 0 means
// (length << 1) followed by raw bytes. This is substantially smaller than the
// legacy 4-byte count + 4-byte per-element length format for small collections.
const compactCollMarker = byte(0xf7)

func appendCompactUvarint(dst []byte, v uint64) []byte {
	for v >= 0x80 {
		dst = append(dst, byte(v)|0x80)
		v >>= 7
	}
	return append(dst, byte(v))
}

func readCompactUvarint(b []byte, off int) (uint64, int, bool) {
	var v uint64
	var shift uint
	for i := off; i < len(b) && shift < 64; i++ {
		c := b[i]
		v |= uint64(c&0x7f) << shift
		if c&0x80 == 0 {
			return v, i + 1, true
		}
		shift += 7
	}
	return 0, off, false
}

func zigzagEncode(n int64) uint64 {
	return uint64(n<<1) ^ uint64(n>>63)
}

func zigzagDecode(v uint64) int64 {
	return int64(v>>1) ^ -int64(v&1)
}

func canonicalInt64(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	if b[0] == '0' && len(b) > 1 {
		return 0, false
	}
	if b[0] == '-' && (len(b) == 1 || (len(b) > 2 && b[1] == '0')) {
		return 0, false
	}
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return 0, false
	}
	// Ensure canonical textual form (no '+' prefix, no leading zeros).
	if strconv.FormatInt(n, 10) != string(b) {
		return 0, false
	}
	return n, true
}

func appendCompactStr(dst []byte, b []byte) []byte {
	if n, ok := canonicalInt64(b); ok {
		return appendCompactUvarint(dst, (zigzagEncode(n)<<1)|1)
	}
	dst = appendCompactUvarint(dst, uint64(len(b))<<1)
	return append(dst, b...)
}

func readCompactStr(b []byte, off int) ([]byte, int, bool) {
	h, next, ok := readCompactUvarint(b, off)
	if !ok {
		return nil, off, false
	}
	if h&1 == 1 {
		n := zigzagDecode(h >> 1)
		return []byte(strconv.FormatInt(n, 10)), next, true
	}
	l := int(h >> 1)
	if l < 0 || next+l > len(b) {
		return nil, off, false
	}
	out := make([]byte, l)
	copy(out, b[next:next+l])
	return out, next + l, true
}

func isCompactCollection(val []byte) bool {
	return len(val) > 0 && val[0] == compactCollMarker
}

func compactSizeOfString(b []byte) int {
	if n, ok := canonicalInt64(b); ok {
		v := (zigzagEncode(n) << 1) | 1
		size := 1
		for v >= 0x80 {
			size++
			v >>= 7
		}
		return size
	}
	n := len(b)
	v := uint64(n) << 1
	size := 1
	for v >= 0x80 {
		size++
		v >>= 7
	}
	return size + n
}

func appendCompactFloat(dst []byte, f float64) []byte {
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], math.Float64bits(f))
	return append(dst, tmp[:]...)
}
