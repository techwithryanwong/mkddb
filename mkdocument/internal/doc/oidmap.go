package doc

import (
	"encoding/binary"
	"math"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// oidMap is a compact open-addressing DocID map for ObjectID primary keys.
// Go's generic map[string]DocID costs ~50-60 bytes per entry for 12-byte IDs;
// this stores 12-byte keys and 8-byte values in parallel arrays (~27 bytes per
// entry at 0.7 load) and hashes directly without canonical-key allocations.
type oidMap struct {
	keys []core.ObjectID
	vals []core.DocID // 0 = empty, MaxUint64 = tombstone
	n    int
	tomb int
}

const oidTombstone = core.DocID(math.MaxUint64)

func (m *oidMap) Len() int { return m.n }

func oidHash(k core.ObjectID) uint64 {
	lo := binary.LittleEndian.Uint64(k[0:8])
	hi := uint32(binary.LittleEndian.Uint32(k[8:12]))
	x := lo ^ (uint64(hi) << 32) ^ uint64(hi)*0x9e3779b97f4a7c15
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func (m *oidMap) Get(k core.ObjectID) (core.DocID, bool) {
	if len(m.keys) == 0 {
		return 0, false
	}
	mask := uint64(len(m.keys) - 1)
	i := oidHash(k) & mask
	for {
		v := m.vals[i]
		if v == 0 {
			return 0, false
		}
		if v != oidTombstone && m.keys[i] == k {
			return v, true
		}
		i = (i + 1) & mask
	}
}

func (m *oidMap) grow(minSize int) {
	size := 16
	if len(m.keys) > 0 {
		size = len(m.keys) * 2
	}
	for size < minSize {
		size *= 2
	}
	keys := make([]core.ObjectID, size)
	vals := make([]core.DocID, size)
	mask := uint64(size - 1)
	for i, v := range m.vals {
		if v == 0 || v == oidTombstone {
			continue
		}
		k := m.keys[i]
		j := oidHash(k) & mask
		for vals[j] != 0 {
			j = (j + 1) & mask
		}
		keys[j] = k
		vals[j] = v
	}
	m.keys, m.vals = keys, vals
	m.tomb = 0
}

func (m *oidMap) Set(k core.ObjectID, v core.DocID) {
	if v == 0 || v == oidTombstone {
		return
	}
	if len(m.keys) == 0 || (m.n+m.tomb+1)*10 >= len(m.keys)*7 {
		m.grow((m.n + m.tomb + 1) * 2)
	}
	mask := uint64(len(m.keys) - 1)
	i := oidHash(k) & mask
	firstTomb := -1
	for {
		cur := m.vals[i]
		if cur == 0 {
			if firstTomb >= 0 {
				i = uint64(firstTomb)
			}
			m.keys[i] = k
			m.vals[i] = v
			m.n++
			return
		}
		if cur == oidTombstone {
			if firstTomb < 0 {
				firstTomb = int(i)
			}
		} else if m.keys[i] == k {
			m.vals[i] = v
			return
		}
		i = (i + 1) & mask
	}
}

func (m *oidMap) Delete(k core.ObjectID) {
	if len(m.keys) == 0 {
		return
	}
	mask := uint64(len(m.keys) - 1)
	i := oidHash(k) & mask
	for {
		v := m.vals[i]
		if v == 0 {
			return
		}
		if v != oidTombstone && m.keys[i] == k {
			m.vals[i] = oidTombstone
			m.n--
			m.tomb++
			return
		}
		i = (i + 1) & mask
	}
}
