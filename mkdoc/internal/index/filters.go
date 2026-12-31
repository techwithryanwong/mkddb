package index

// Approximate structures: per-block bloom filters (skip blocks without a key),
// zone maps / min-max summaries, and hash-based membership sketches.
//
// TODO(M6): bloom sizing from expected entries/false-positive rate, hashing
// (double hashing with FNV/xxhash), serialization; zone maps per block per column;
// used by warm-tier scans and index block pruning.

// ZoneMap holds min/max bounds of one column in a block.
type ZoneMap struct {
	Min []byte
	Max []byte
}

// BloomFilter is a classic k-hash bloom filter over uint64 words.
type BloomFilter struct {
	Bits []uint64
	K    uint8
}

// NewBloomFilter sizes a bloom filter for expectedItems and fpRate.
func NewBloomFilter(expectedItems int, fpRate float64) *BloomFilter {
	panic("TODO(M6): bloom sizing")
}

// Insert adds key to the filter.
func (b *BloomFilter) Insert(key []byte) { panic("TODO(M6): bloom insert") }

// MightContain reports whether key may be present.
func (b *BloomFilter) MightContain(key []byte) bool { panic("TODO(M6): bloom query") }
