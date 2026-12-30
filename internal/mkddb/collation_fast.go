package mkddb

import (
	"encoding/binary"
	"strings"
	"sync"
)

// asciiWeightCache caches per-collation weight sequences for the 128 ASCII
// code points so grouping/distinct keys for ASCII strings do not allocate
// per-rune weight slices on every row.
type asciiWeightCache struct {
	weights [128][][]uint16
}

var asciiWeightCaches sync.Map // map[*collationPlan]*asciiWeightCache

func asciiWeightsForPlan(p *collationPlan) *asciiWeightCache {
	if v, ok := asciiWeightCaches.Load(p); ok {
		return v.(*asciiWeightCache)
	}
	c := &asciiWeightCache{}
	for b := 0; b < 128; b++ {
		c.weights[b] = make([][]uint16, p.levels)
		for li := 0; li < p.levels; li++ {
			ws := p.runeSeq(uint32(b), li)
			if len(ws) > 0 {
				cp := make([]uint16, len(ws))
				copy(cp, ws)
				c.weights[b][li] = cp
			}
		}
	}
	actual, _ := asciiWeightCaches.LoadOrStore(p, c)
	return actual.(*asciiWeightCache)
}

// appendCollationWeightKey writes a canonical collation key segment (ending in
// '|') into b, matching MySQL's weight semantics for the collation. ASCII
// strings under weight-table collations avoid all per-string allocations.
func appendCollationWeightKey(b *strings.Builder, s, coll string) bool {
	p, ok := collationPlanFor(coll)
	if !ok {
		return false
	}
	switch p.kind {
	case "binary", "binary0900":
		b.WriteByte('W')
		b.WriteByte('B')
		b.WriteString(s)
		b.WriteByte('|')
		return true
	case "latin1_bytes", "ascii_bytes", "charset_bytes":
		var raw []byte
		if p.byteEnc != nil {
			raw = p.byteEnc(s)
		} else {
			raw = []byte(s)
		}
		if p.pad {
			raw = []byte(strings.TrimRight(string(raw), " "))
		}
		b.WriteByte('W')
		b.WriteByte('b')
		b.Write(raw)
		b.WriteByte('|')
		return true
	case "codepoint_bin":
		if p.pad {
			s = strings.TrimRight(s, " ")
		}
		b.WriteByte('W')
		b.WriteByte('c')
		b.WriteString(s)
		b.WriteByte('|')
		return true
	case "tolower":
		if p.pad {
			s = strings.TrimRight(s, " ")
		}
		b.WriteByte('W')
		b.WriteByte('l')
		b.WriteString(strings.ToLower(s))
		b.WriteByte('|')
		return true
	}
	if len(p.base) > 0 && p.maxContLen < 2 && p.levels <= 8 {
		trimmed := s
		if p.pad {
			trimmed = strings.TrimRight(s, " ")
		}
		ascii := true
		for i := 0; i < len(trimmed); i++ {
			if trimmed[i] >= 0x80 {
				ascii = false
				break
			}
		}
		if ascii {
			cache := asciiWeightsForPlan(p)
			var counts [8]int
			for i := 0; i < len(trimmed); i++ {
				ws := cache.weights[trimmed[i]]
				for li := 0; li < p.levels; li++ {
					if li < len(ws) {
						counts[li] += len(ws[li])
					}
				}
			}
			b.WriteByte('W')
			var lenb [10]byte
			for li := 0; li < p.levels; li++ {
				n := binary.PutUvarint(lenb[:], uint64(counts[li]))
				b.Write(lenb[:n])
				for i := 0; i < len(trimmed); i++ {
					ws := cache.weights[trimmed[i]]
					if li < len(ws) {
						for _, w := range ws[li] {
							b.WriteByte(byte(w >> 8))
							b.WriteByte(byte(w))
						}
					}
				}
			}
			b.WriteByte('|')
			return true
		}
	}
	// General weight-table path (non-ASCII or contraction-bearing collation).
	b.WriteByte('W')
	lv := p.weightLevels(s)
	var lenb [10]byte
	for li := 0; li < p.levels; li++ {
		var ws []uint16
		if li < len(lv) {
			ws = lv[li]
		}
		n := binary.PutUvarint(lenb[:], uint64(len(ws)))
		b.Write(lenb[:n])
		for _, w := range ws {
			b.WriteByte(byte(w >> 8))
			b.WriteByte(byte(w))
		}
	}
	b.WriteByte('|')
	return true
}
