package kv

import (
	"sort"
	"sync"
	"sync/atomic"
)

const defaultKVShardCount = 64

// kvShard owns a shard of the keyspace. Each shard has its own mutex, entry
// map (with incremental rehashing) and WATCH version map. Single-key commands
// touch exactly one shard; multi-key commands lock their shards in ascending
// index order.
type kvShard struct {
	mu       sync.Mutex
	entries  incHashMap[*Entry]
	versions incHashMap[uint64]
}

func kvHashKey(key string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return h
}

func (s *Store) shardIndexForKey(key string) int {
	return int(kvHashKey(key) % uint32(len(s.shards)))
}

func (s *Store) shardIndexForBytes(key []byte) int {
	return int(kvHashKey(string(key)) % uint32(len(s.shards)))
}

func (s *Store) shardForKey(key string) *kvShard {
	return s.shards[s.shardIndexForKey(key)]
}

func (s *Store) shardForBytes(key []byte) *kvShard {
	return s.shards[s.shardIndexForBytes(key)]
}

// shardForBytesLocked returns the shard for a key that is already locked by
// the caller holding all (or the relevant) shard locks.
func (s *Store) shardForBytesUnlocked(key []byte) *kvShard {
	return s.shardForBytes(key)
}

func (s *Store) lockAllShards() func() {
	for _, sh := range s.shards {
		sh.mu.Lock()
	}
	return func() {
		for i := len(s.shards) - 1; i >= 0; i-- {
			s.shards[i].mu.Unlock()
		}
	}
}

func (s *Store) lockShardIndices(indices []int) func() {
	sort.Ints(indices)
	for _, idx := range indices {
		s.shards[idx].mu.Lock()
	}
	return func() {
		for i := len(indices) - 1; i >= 0; i-- {
			s.shards[indices[i]].mu.Unlock()
		}
	}
}

func (s *Store) lockShardsForByteKeys(keys ...[]byte) func() {
	seen := make(map[int]struct{}, len(keys))
	indices := make([]int, 0, len(keys))
	for _, k := range keys {
		idx := s.shardIndexForBytes(k)
		if _, ok := seen[idx]; !ok {
			seen[idx] = struct{}{}
			indices = append(indices, idx)
		}
	}
	return s.lockShardIndices(indices)
}

func (s *Store) lockShardsForStringKeys(keys []string) func() {
	seen := make(map[int]struct{}, len(keys))
	indices := make([]int, 0, len(keys))
	for _, k := range keys {
		idx := s.shardIndexForKey(k)
		if _, ok := seen[idx]; !ok {
			seen[idx] = struct{}{}
			indices = append(indices, idx)
		}
	}
	return s.lockShardIndices(indices)
}

func (s *Store) lockTwoKeys(a, b []byte) func() {
	return s.lockShardsForByteKeys(a, b)
}

// allEntriesForEach iterates every live-ish entry across all shards; the caller
// must hold all shard locks. Deletions during iteration are deferred by the
// caller collecting keys.
func (s *Store) allEntriesForEach(fn func(sh *kvShard, key string, e *Entry) bool) {
	for _, sh := range s.shards {
		sh.entries.ForEach(func(key string, e *Entry) bool {
			return fn(sh, key, e)
		})
	}
}

func (s *Store) entryCountAllLocked() int {
	n := 0
	for _, sh := range s.shards {
		n += sh.entries.Len()
	}
	return n
}

func (s *Store) nextAccessSeq() uint64 {
	return s.accessSeq.Add(1)
}

func (s *Store) currentEpoch() uint64 {
	return s.epoch.Load()
}

func (s *Store) bumpEpoch() {
	s.epoch.Add(1)
}

var _ atomic.Uint64
