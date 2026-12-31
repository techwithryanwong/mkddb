package storage

// Allocation strategy: arenas for per-request/per-operator work, pooled buffers
// for hot paths, and size-class free lists. Goal: zero malloc/free on hot paths
// (verified by allocation-count tests).
//
// TODO(M1): implement Arena (bump allocator) and BytePool (power-of-two buckets,
// sharded per worker). Add a counting allocator test helper (testing.AllocsPerRun
// plus custom hooks) for hot-path assertions.

// Arena is a bump allocator reset between batches.
type Arena struct {
	buf []byte
}

// NewArena creates an arena with the given initial capacity.
func NewArena(capacity int) *Arena { return &Arena{buf: make([]byte, 0, capacity)} }

// Alloc returns an aligned slice of size bytes. TODO(M1): implement bump allocation;
// this stub delegates to the Go allocator so the signature exists.
func (a *Arena) Alloc(size, align int) []byte {
	return make([]byte, size)
}

// Reset clears the arena for reuse.
func (a *Arena) Reset() { a.buf = a.buf[:0] }

// BytePool is a power-of-two buffer pool (sharded per worker to avoid contention).
type BytePool struct{}

// Acquire gets a buffer with at least size capacity. TODO(M1): pool implementation.
func (p *BytePool) Acquire(size int) []byte { return make([]byte, 0, size) }

// Release returns a buffer to the pool. TODO(M1): pool implementation.
func (p *BytePool) Release(buf []byte) {}
