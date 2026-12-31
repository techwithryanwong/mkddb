package index

import (
	"bytes"
	"encoding/binary"
	"math"
	"sort"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Approximate structures: per-block bloom filters (skip blocks without a key),
// zone maps / min-max summaries, and membership sketches (task M6-05).
//
// BloomFilter uses k independent double-hashed probes derived from two
// xxHash64 values over a uint64 word array. Sizing follows the classic formula
// m = -n*ln(p)/(ln 2)^2 bits and k = round((m/n)*ln 2), with a deterministic
// binary serialization.
//
// ZoneMap stores the minimum and maximum encoded values of a column in a block
// (bytes.Compare order) with inclusive range pruning; it also serializes
// deterministically for storage in warm-block headers.

// --- xxHash64 (standard XXH64, implemented locally and pinned) ---

const (
	xxhPrime1 uint64 = 0x9E3779B185EBCA87
	xxhPrime2 uint64 = 0xC2B2AE3D27D4EB4F
	xxhPrime3 uint64 = 0x165667B19E3779F9
	xxhPrime4 uint64 = 0x85EBCA77C2B2AE63
	xxhPrime5 uint64 = 0x27D4EB2F165667C5
)

func xxhRotl(x uint64, r uint) uint64 { return x<<r | x>>(64-r) }

func xxhRound(acc, input uint64) uint64 {
	acc += input * xxhPrime2
	acc = xxhRotl(acc, 31)
	acc *= xxhPrime1
	return acc
}

func xxhMergeRound(acc, val uint64) uint64 {
	val = xxhRound(0, val)
	acc ^= val
	acc = acc*xxhPrime1 + xxhPrime4
	return acc
}

// XXHash64 computes the standard 64-bit xxHash (XXH64) of data with seed.
// The algorithm is implemented locally (no external dependency) and pinned by
// known test vectors.
func XXHash64(data []byte, seed uint64) uint64 {
	n := len(data)
	var h uint64
	if n >= 32 {
		v1 := seed + xxhPrime1 + xxhPrime2
		v2 := seed + xxhPrime2
		v3 := seed
		v4 := seed - xxhPrime1
		for len(data) >= 32 {
			v1 = xxhRound(v1, binary.LittleEndian.Uint64(data[0:8]))
			v2 = xxhRound(v2, binary.LittleEndian.Uint64(data[8:16]))
			v3 = xxhRound(v3, binary.LittleEndian.Uint64(data[16:24]))
			v4 = xxhRound(v4, binary.LittleEndian.Uint64(data[24:32]))
			data = data[32:]
		}
		h = xxhRotl(v1, 1) + xxhRotl(v2, 7) + xxhRotl(v3, 12) + xxhRotl(v4, 18)
		h = xxhMergeRound(h, v1)
		h = xxhMergeRound(h, v2)
		h = xxhMergeRound(h, v3)
		h = xxhMergeRound(h, v4)
	} else {
		h = seed + xxhPrime5
	}
	h += uint64(n)
	for len(data) >= 8 {
		k1 := xxhRound(0, binary.LittleEndian.Uint64(data[0:8]))
		h ^= k1
		h = xxhRotl(h, 27)*xxhPrime1 + xxhPrime4
		data = data[8:]
	}
	if len(data) >= 4 {
		h ^= uint64(binary.LittleEndian.Uint32(data[0:4])) * xxhPrime1
		h = xxhRotl(h, 23)*xxhPrime2 + xxhPrime3
		data = data[4:]
	}
	for len(data) > 0 {
		h ^= uint64(data[0]) * xxhPrime5
		h = xxhRotl(h, 11) * xxhPrime1
		data = data[1:]
	}
	h ^= h >> 33
	h *= xxhPrime2
	h ^= h >> 29
	h *= xxhPrime3
	h ^= h >> 32
	return h
}

// BloomFilter is a classic k-hash bloom filter over uint64 words.
type BloomFilter struct {
	Bits []uint64
	K    uint8
}

const (
	bloomSecondSeed uint64 = 0x9E3779B97F4A7C15
	bloomMagic      string = "MKBLOOM1"
	bloomHeaderSize        = 8 + 1 + 3 + 4
	maxBloomWords          = 1 << 20 // 8 MiB of bits max
)

// NewBloomFilter sizes a bloom filter for expectedItems and fpRate. Invalid
// sizing inputs are clamped: expectedItems < 1 becomes 1; fpRate outside
// (0, 1) becomes 0.01; k is clamped to [1, 32].
func NewBloomFilter(expectedItems int, fpRate float64) *BloomFilter {
	if expectedItems < 1 {
		expectedItems = 1
	}
	if math.IsNaN(fpRate) || fpRate <= 0 || fpRate >= 1 {
		fpRate = 0.01
	}
	ln2 := math.Ln2
	mBits := math.Ceil(-float64(expectedItems) * math.Log(fpRate) / (ln2 * ln2))
	if mBits < 64 {
		mBits = 64
	}
	// Keep memory bounded on absurd expected-item counts.
	words := int(math.Ceil(mBits / 64.0))
	if words < 1 {
		words = 1
	}
	if words > maxBloomWords {
		words = maxBloomWords
	}
	mBits = float64(words) * 64
	k := int(math.Round((mBits / float64(expectedItems)) * ln2))
	if k < 1 {
		k = 1
	}
	if k > 32 {
		k = 32
	}
	return &BloomFilter{Bits: make([]uint64, words), K: uint8(k)}
}

// NumBits returns the bloom filter's bit capacity.
func (b *BloomFilter) NumBits() int {
	if b == nil {
		return 0
	}
	return len(b.Bits) * 64
}

// NumHashes returns the number of hash probes.
func (b *BloomFilter) NumHashes() uint8 {
	if b == nil {
		return 0
	}
	return b.K
}

func (b *BloomFilter) probes(key []byte) (h1, h2 uint64, ok bool) {
	if b == nil || len(b.Bits) == 0 || b.K == 0 {
		return 0, 0, false
	}
	h1 = XXHash64(key, 0)
	h2 = XXHash64(key, bloomSecondSeed)
	if h2 == 0 {
		h2 = 1
	}
	return h1, h2, true
}

// Insert adds key to the filter.
func (b *BloomFilter) Insert(key []byte) {
	h1, h2, ok := b.probes(key)
	if !ok {
		return
	}
	m := uint64(len(b.Bits)) * 64
	for i := uint64(0); i < uint64(b.K); i++ {
		idx := (h1 + i*h2) % m
		b.Bits[idx>>6] |= 1 << (idx & 63)
	}
}

// Add is an alias for Insert.
func (b *BloomFilter) Add(key []byte) { b.Insert(key) }

// MightContain reports whether key may be present (false means definitely
// absent).
func (b *BloomFilter) MightContain(key []byte) bool {
	h1, h2, ok := b.probes(key)
	if !ok {
		return false
	}
	m := uint64(len(b.Bits)) * 64
	for i := uint64(0); i < uint64(b.K); i++ {
		idx := (h1 + i*h2) % m
		if b.Bits[idx>>6]&(1<<(idx&63)) == 0 {
			return false
		}
	}
	return true
}

// Contains is an alias for MightContain.
func (b *BloomFilter) Contains(key []byte) bool { return b.MightContain(key) }

// Clone returns an independent copy.
func (b *BloomFilter) Clone() *BloomFilter {
	if b == nil {
		return nil
	}
	return &BloomFilter{Bits: append([]uint64(nil), b.Bits...), K: b.K}
}

// MarshalBinary encodes the bloom filter deterministically:
// magic[8] | k:u8 | reserved[3] | wordCount:u32 | words[wordCount] little-endian.
func (b *BloomFilter) MarshalBinary() ([]byte, error) {
	if b == nil {
		return nil, core.Newf(core.KindValidation, "nil bloom filter")
	}
	if len(b.Bits) > maxBloomWords {
		return nil, core.Newf(core.KindValidation, "bloom filter word count %d exceeds limit %d", len(b.Bits), maxBloomWords)
	}
	out := make([]byte, bloomHeaderSize+len(b.Bits)*8)
	copy(out[0:8], bloomMagic)
	out[8] = b.K
	binary.LittleEndian.PutUint32(out[12:16], uint32(len(b.Bits)))
	for i, w := range b.Bits {
		binary.LittleEndian.PutUint64(out[bloomHeaderSize+i*8:], w)
	}
	return out, nil
}

// UnmarshalBinary decodes a bloom filter produced by MarshalBinary.
func (b *BloomFilter) UnmarshalBinary(data []byte) error {
	if b == nil {
		return core.Newf(core.KindInternal, "nil bloom filter receiver")
	}
	if len(data) < bloomHeaderSize {
		return core.Newf(core.KindCorrupt, "bloom filter serialization truncated: %d bytes", len(data))
	}
	if string(data[0:8]) != bloomMagic {
		return core.Newf(core.KindCorrupt, "bloom filter magic is invalid")
	}
	k := data[8]
	if data[9] != 0 || data[10] != 0 || data[11] != 0 {
		return core.Newf(core.KindCorrupt, "bloom filter reserved bytes are nonzero")
	}
	words := binary.LittleEndian.Uint32(data[12:16])
	if words > maxBloomWords {
		return core.Newf(core.KindCorrupt, "bloom filter word count %d exceeds limit", words)
	}
	want := bloomHeaderSize + int(words)*8
	if len(data) != want {
		return core.Newf(core.KindCorrupt, "bloom filter serialization length %d does not match %d", len(data), want)
	}
	if k > 32 {
		return core.Newf(core.KindCorrupt, "bloom filter hash count %d exceeds limit", k)
	}
	bits := make([]uint64, words)
	for i := range bits {
		bits[i] = binary.LittleEndian.Uint64(data[bloomHeaderSize+i*8:])
	}
	b.Bits = bits
	b.K = k
	return nil
}

// EncodeBloomFilter encodes b to bytes.
func EncodeBloomFilter(b *BloomFilter) ([]byte, error) { return b.MarshalBinary() }

// DecodeBloomFilter decodes a serialized bloom filter.
func DecodeBloomFilter(data []byte) (*BloomFilter, error) {
	bf := &BloomFilter{}
	if err := bf.UnmarshalBinary(data); err != nil {
		return nil, err
	}
	return bf, nil
}

// --- ZoneMap ---

// ZoneMap holds min/max bounds of one column in a block (byte-lexicographic
// order, matching encoded index keys). A nil Min and Max denotes an empty map.
type ZoneMap struct {
	Min []byte
	Max []byte
}

const (
	zoneMagic      string = "MKZONE01"
	zoneHeaderSize        = 8 + 1 + 3 + 4 + 4
	maxZoneBytes          = 64 << 20
)

// NewZoneMap creates an empty zone map.
func NewZoneMap() *ZoneMap { return &ZoneMap{} }

// NewZoneMapFrom builds a zone map over values.
func NewZoneMapFrom(values [][]byte) *ZoneMap {
	z := &ZoneMap{}
	for _, v := range values {
		z.Update(v)
	}
	return z
}

// IsEmpty reports whether the map has no observed bounds.
func (z *ZoneMap) IsEmpty() bool {
	return z == nil || (z.Min == nil && z.Max == nil)
}

// Update adds v to the zone map bounds.
func (z *ZoneMap) Update(v []byte) {
	if z == nil {
		return
	}
	cp := make([]byte, len(v))
	copy(cp, v)
	if z.Min == nil && z.Max == nil {
		z.Min = cp
		z.Max = make([]byte, len(cp))
		copy(z.Max, cp)
		return
	}
	if bytes.Compare(cp, z.Min) < 0 {
		z.Min = cp
	}
	if bytes.Compare(cp, z.Max) > 0 {
		z.Max = cp
	}
}

// Add is an alias for Update.
func (z *ZoneMap) Add(v []byte) { z.Update(v) }

// Observe is an alias for Update.
func (z *ZoneMap) Observe(v []byte) { z.Update(v) }

// Bounds returns copies of (min, max). ok is false for an empty zone map.
func (z *ZoneMap) Bounds() (min, max []byte, ok bool) {
	if z.IsEmpty() {
		return nil, nil, false
	}
	min = make([]byte, len(z.Min))
	copy(min, z.Min)
	max = make([]byte, len(z.Max))
	copy(max, z.Max)
	return min, max, true
}

// Contains reports whether v lies within [Min, Max]. Empty maps contain
// nothing.
func (z *ZoneMap) Contains(v []byte) bool {
	if z.IsEmpty() {
		return false
	}
	return bytes.Compare(v, z.Min) >= 0 && bytes.Compare(v, z.Max) <= 0
}

// InRange is an alias for Contains.
func (z *ZoneMap) InRange(v []byte) bool { return z.Contains(v) }

// OverlapsRange reports whether any value in the inclusive range [lo, hi] could
// fall inside the zone bounds. A nil lo or hi is unbounded on that side.
// Empty zone maps overlap nothing.
func (z *ZoneMap) OverlapsRange(lo, hi []byte) bool {
	if z.IsEmpty() {
		return false
	}
	if lo != nil && bytes.Compare(z.Max, lo) < 0 {
		return false
	}
	if hi != nil && bytes.Compare(z.Min, hi) > 0 {
		return false
	}
	return true
}

// CanPrune reports whether a block with this zone map can be skipped for the
// inclusive range [lo, hi]. nil bounds are unbounded on that side. An empty
// zone map is always prunable.
func (z *ZoneMap) CanPrune(lo, hi []byte) bool {
	if z.IsEmpty() {
		return true
	}
	return !z.OverlapsRange(lo, hi)
}

// Prunes is an alias for CanPrune.
func (z *ZoneMap) Prunes(lo, hi []byte) bool { return z.CanPrune(lo, hi) }

// Merge expands z to include other's bounds.
func (z *ZoneMap) Merge(other *ZoneMap) {
	if z == nil || other == nil || other.IsEmpty() {
		return
	}
	z.Update(other.Min)
	z.Update(other.Max)
}

// Clone returns an independent copy.
func (z *ZoneMap) Clone() *ZoneMap {
	if z == nil {
		return nil
	}
	cp := &ZoneMap{}
	if z.Min != nil {
		cp.Min = make([]byte, len(z.Min))
		copy(cp.Min, z.Min)
	}
	if z.Max != nil {
		cp.Max = make([]byte, len(z.Max))
		copy(cp.Max, z.Max)
	}
	return cp
}

// MarshalBinary encodes the zone map deterministically:
// magic[8] | hasData:u8 | reserved[3] | minLen:u32 | maxLen:u32 | min | max.
func (z *ZoneMap) MarshalBinary() ([]byte, error) {
	if z == nil {
		return nil, core.Newf(core.KindValidation, "nil zone map")
	}
	if len(z.Min) > maxZoneBytes || len(z.Max) > maxZoneBytes {
		return nil, core.Newf(core.KindValidation, "zone map bound exceeds limit %d", maxZoneBytes)
	}
	has := byte(0)
	if !z.IsEmpty() {
		has = 1
		if bytes.Compare(z.Min, z.Max) > 0 {
			return nil, core.Newf(core.KindValidation, "zone map min is greater than max")
		}
	}
	out := make([]byte, zoneHeaderSize)
	copy(out[0:8], zoneMagic)
	out[8] = has
	binary.LittleEndian.PutUint32(out[12:16], uint32(len(z.Min)))
	binary.LittleEndian.PutUint32(out[16:20], uint32(len(z.Max)))
	if !z.IsEmpty() {
		out = append(out, z.Min...)
		out = append(out, z.Max...)
	} else {
		// Empty maps serialize lengths as zero and no body.
		binary.LittleEndian.PutUint32(out[12:16], 0)
		binary.LittleEndian.PutUint32(out[16:20], 0)
	}
	return out, nil
}

// UnmarshalBinary decodes a zone map produced by MarshalBinary.
func (z *ZoneMap) UnmarshalBinary(data []byte) error {
	if z == nil {
		return core.Newf(core.KindInternal, "nil zone map receiver")
	}
	if len(data) < zoneHeaderSize {
		return core.Newf(core.KindCorrupt, "zone map serialization truncated: %d bytes", len(data))
	}
	if string(data[0:8]) != zoneMagic {
		return core.Newf(core.KindCorrupt, "zone map magic is invalid")
	}
	if data[8] != 0 && data[8] != 1 {
		return core.Newf(core.KindCorrupt, "zone map has invalid flags 0x%02x", data[8])
	}
	if data[9] != 0 || data[10] != 0 || data[11] != 0 {
		return core.Newf(core.KindCorrupt, "zone map reserved bytes are nonzero")
	}
	minLen := binary.LittleEndian.Uint32(data[12:16])
	maxLen := binary.LittleEndian.Uint32(data[16:20])
	if minLen > maxZoneBytes || maxLen > maxZoneBytes {
		return core.Newf(core.KindCorrupt, "zone map bound length exceeds limit")
	}
	if data[8] == 0 {
		if len(data) != zoneHeaderSize || minLen != 0 || maxLen != 0 {
			return core.Newf(core.KindCorrupt, "empty zone map has unexpected payload")
		}
		z.Min, z.Max = nil, nil
		return nil
	}
	want := zoneHeaderSize + int(minLen) + int(maxLen)
	if len(data) != want {
		return core.Newf(core.KindCorrupt, "zone map serialization length %d does not match %d", len(data), want)
	}
	min := make([]byte, minLen)
	copy(min, data[zoneHeaderSize:zoneHeaderSize+int(minLen)])
	max := make([]byte, maxLen)
	copy(max, data[zoneHeaderSize+int(minLen):])
	if bytes.Compare(min, max) > 0 {
		return core.Newf(core.KindCorrupt, "zone map min is greater than max")
	}
	z.Min = min
	z.Max = max
	return nil
}

// EncodeZoneMap encodes z to bytes.
func EncodeZoneMap(z *ZoneMap) ([]byte, error) { return z.MarshalBinary() }

// DecodeZoneMap decodes a serialized zone map.
func DecodeZoneMap(data []byte) (*ZoneMap, error) {
	z := &ZoneMap{}
	if err := z.UnmarshalBinary(data); err != nil {
		return nil, err
	}
	return z, nil
}

// SortedValues is a small helper used by tests/block builders to build zone
// maps deterministically from a column's values.
func SortedValues(values [][]byte) [][]byte {
	out := make([][]byte, len(values))
	copy(out, values)
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i], out[j]) < 0 })
	return out
}
