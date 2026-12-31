package storage

import (
	"math"
	"math/bits"
	"sync"
	"unsafe"
)

// Arena allocates from retained slabs. Reset invalidates all returned slices.
// An Arena belongs to a single caller.
type Arena struct {
	slabs      [][]byte
	slab, used int
}

func NewArena(capacity int) *Arena {
	return &Arena{slabs: [][]byte{make([]byte, capacity)}}
}

// Alloc returns zeroed bytes aligned to the requested power of two.
func (a *Arena) Alloc(size, align int) []byte {
	if size < 0 || align <= 0 || align&(align-1) != 0 || size > math.MaxInt-align+1 {
		panic("invalid arena size or alignment")
	}
	if size == 0 {
		return nil
	}
	need := size + (align - 1)
	for {
		if a.slab == len(a.slabs) {
			capacity := need
			if a.slab > 0 {
				previous := len(a.slabs[a.slab-1])
				if previous <= math.MaxInt/2 {
					capacity = max(capacity, 2*previous)
				}
			}
			a.slabs = append(a.slabs, make([]byte, capacity))
		}
		slab := a.slabs[a.slab]
		if a.used < len(slab) {
			addr := uintptr(unsafe.Pointer(&slab[a.used]))
			pad := int(-addr & uintptr(align-1))
			if pad <= len(slab)-a.used && size <= len(slab)-a.used-pad {
				start := a.used + pad
				a.used = start + size
				out := slab[start:a.used:a.used]
				clear(out)
				return out
			}
		}
		a.slab++
		a.used = 0
	}
}

func (a *Arena) Reset() { a.slab, a.used = 0, 0 }

// BytePool uses power-of-two buckets through 1 MiB. sync.Pool shards each
// bucket per P. Its zero value is ready to use and must not be copied after use.
type BytePool struct {
	buckets [21]sync.Pool
}

func (p *BytePool) Acquire(size int) []byte {
	if size <= 0 || size > 1<<20 {
		return make([]byte, 0, size)
	}
	bucket := bits.Len(uint(size - 1))
	if entry := p.buckets[bucket].Get(); entry != nil {
		return unsafe.Slice(entry.(*byte), 1<<bucket)[:0]
	}
	return make([]byte, 0, 1<<bucket)
}

func (p *BytePool) Release(buf []byte) {
	n := cap(buf)
	if n > 0 && n <= 1<<20 && n&(n-1) == 0 {
		clear(buf[:n])
		// Store a pointer to the backing array without boxing a slice header.
		p.buckets[bits.Len(uint(n))-1].Put(unsafe.SliceData(buf))
	}
}
