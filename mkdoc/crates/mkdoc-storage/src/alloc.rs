//! Allocation strategy: arenas for per-request/per-operator work, pooled buffers
//! for hot paths, and size-class free lists. Goal: zero malloc/free on hot paths
//! (verified by counting allocator tests).
//!
//! TODO(M1): implement `Arena` (bump allocator) and `BytePool` (power-of-two buckets,
//! thread-local or sharded). Add `#[global_allocator]` counting wrapper for tests.

pub struct Arena {
    pub buf: Vec<u8>,
}

impl Arena {
    pub fn new(capacity: usize) -> Self {
        Arena {
            buf: Vec::with_capacity(capacity),
        }
    }

    /// TODO(M1): bump-allocate aligned slice; reset between batches.
    pub fn alloc(&mut self, size: usize, align: usize) -> &mut [u8] {
        todo!("M1: arena bump allocation")
    }

    pub fn reset(&mut self) {
        self.buf.clear();
    }
}

/// Power-of-two buffer pool (sharded per thread to avoid contention).
pub struct BytePool;

impl BytePool {
    pub fn acquire(&self, _size: usize) -> Vec<u8> {
        todo!("M1: pooled buffer acquire")
    }

    pub fn release(&self, _buf: Vec<u8>) {
        todo!("M1: pooled buffer release")
    }
}
