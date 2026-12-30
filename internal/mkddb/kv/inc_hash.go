package kv

// incHashMap is a chained hash map that resizes incrementally: a resize moves
// buckets from the old table to the new one over successive operations instead
// of pausing to rebuild the entire structure.
type incHashNode[V any] struct {
	key  string
	val  V
	next *incHashNode[V]
}

type incHashBucket[V any] struct {
	head *incHashNode[V]
}

type incHashMap[V any] struct {
	buckets   []incHashBucket[V]
	old       []incHashBucket[V]
	rehashIdx int
	count     int
}

const incHashMinBuckets = 4

func incHashKey(key string) uint64 {
	// FNV-1a 64-bit
	var h uint64 = 1469598103934665603
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= 1099511628211
	}
	return h
}

func (m *incHashMap[V]) initBuckets(n int) {
	if n < incHashMinBuckets {
		n = incHashMinBuckets
	}
	// round up to power of two
	p := incHashMinBuckets
	for p < n {
		p <<= 1
	}
	m.buckets = make([]incHashBucket[V], p)
	if m.old == nil {
		m.rehashIdx = -1
	}
}

func (m *incHashMap[V]) Len() int { return m.count }

func (m *incHashMap[V]) rehashStep() {
	if m.rehashIdx < 0 || m.rehashIdx >= len(m.old) {
		return
	}
	newMask := uint64(len(m.buckets) - 1)
	idx := m.rehashIdx
	n := m.old[idx].head
	for n != nil {
		next := n.next
		bi := int(incHashKey(n.key) & newMask)
		n.next = m.buckets[bi].head
		m.buckets[bi].head = n
		n = next
	}
	m.old[idx].head = nil
	m.rehashIdx++
	if m.rehashIdx >= len(m.old) {
		m.old = nil
		m.rehashIdx = -1
	}
}

func (m *incHashMap[V]) maybeResize() {
	if m.rehashIdx >= 0 {
		return
	}
	if len(m.buckets) == 0 {
		m.initBuckets(incHashMinBuckets)
		return
	}
	if m.count >= len(m.buckets) {
		m.startRehash(len(m.buckets) * 2)
		return
	}
	if len(m.buckets) > incHashMinBuckets && m.count*4 <= len(m.buckets) {
		m.startRehash(len(m.buckets) / 2)
	}
}

func (m *incHashMap[V]) startRehash(newSize int) {
	var next []incHashBucket[V]
	if newSize < incHashMinBuckets {
		newSize = incHashMinBuckets
	}
	p := incHashMinBuckets
	for p < newSize {
		p <<= 1
	}
	next = make([]incHashBucket[V], p)
	if len(m.buckets) == 0 {
		m.buckets = next
		return
	}
	m.old = m.buckets
	m.buckets = next
	m.rehashIdx = 0
}

func (m *incHashMap[V]) Get(key string) (V, bool) {
	var zero V
	if len(m.buckets) == 0 {
		return zero, false
	}
	m.rehashStep()
	mask := uint64(len(m.buckets) - 1)
	for n := m.buckets[incHashKey(key)&mask].head; n != nil; n = n.next {
		if n.key == key {
			return n.val, true
		}
	}
	if m.rehashIdx >= 0 && m.old != nil {
		oldMask := uint64(len(m.old) - 1)
		for n := m.old[incHashKey(key)&oldMask].head; n != nil; n = n.next {
			if n.key == key {
				return n.val, true
			}
		}
	}
	return zero, false
}

func (m *incHashMap[V]) Set(key string, val V) (old V, existed bool) {
	var zero V
	if len(m.buckets) == 0 {
		m.initBuckets(incHashMinBuckets)
	} else {
		m.rehashStep()
	}
	// Update in old table if still present there (avoids duplicate keys).
	if m.rehashIdx >= 0 && m.old != nil {
		oldMask := uint64(len(m.old) - 1)
		for n := m.old[incHashKey(key)&oldMask].head; n != nil; n = n.next {
			if n.key == key {
				prev := n.val
				n.val = val
				return prev, true
			}
		}
	}
	mask := uint64(len(m.buckets) - 1)
	bi := incHashKey(key) & mask
	for n := m.buckets[bi].head; n != nil; n = n.next {
		if n.key == key {
			prev := n.val
			n.val = val
			return prev, true
		}
	}
	n := &incHashNode[V]{key: key, val: val, next: m.buckets[bi].head}
	m.buckets[bi].head = n
	m.count++
	m.maybeResize()
	return zero, false
}

func (m *incHashMap[V]) Delete(key string) (V, bool) {
	var zero V
	if len(m.buckets) == 0 {
		return zero, false
	}
	m.rehashStep()
	mask := uint64(len(m.buckets) - 1)
	bi := incHashKey(key) & mask
	var prev *incHashNode[V]
	for n := m.buckets[bi].head; n != nil; n = n.next {
		if n.key == key {
			if prev == nil {
				m.buckets[bi].head = n.next
			} else {
				prev.next = n.next
			}
			m.count--
			m.maybeResize()
			return n.val, true
		}
		prev = n
	}
	if m.rehashIdx >= 0 && m.old != nil {
		oldMask := uint64(len(m.old) - 1)
		obi := incHashKey(key) & oldMask
		prev = nil
		for n := m.old[obi].head; n != nil; n = n.next {
			if n.key == key {
				if prev == nil {
					m.old[obi].head = n.next
				} else {
					prev.next = n.next
				}
				m.count--
				m.maybeResize()
				return n.val, true
			}
			prev = n
		}
	}
	return zero, false
}

func (m *incHashMap[V]) Clear() {
	m.buckets = nil
	m.old = nil
	m.rehashIdx = -1
	m.count = 0
}

func (m *incHashMap[V]) ForEach(fn func(key string, val V) bool) {
	for i := range m.buckets {
		for n := m.buckets[i].head; n != nil; n = n.next {
			if !fn(n.key, n.val) {
				return
			}
		}
	}
	if m.rehashIdx >= 0 {
		for i := m.rehashIdx; i < len(m.old); i++ {
			for n := m.old[i].head; n != nil; n = n.next {
				if !fn(n.key, n.val) {
					return
				}
			}
		}
	}
}

// rehashProgress reports whether a rehash is in progress and how many old
// buckets remain, useful for tests and stats.
func (m *incHashMap[V]) rehashProgress() (active bool, remaining int) {
	if m.rehashIdx < 0 {
		return false, 0
	}
	return true, len(m.old) - m.rehashIdx
}
