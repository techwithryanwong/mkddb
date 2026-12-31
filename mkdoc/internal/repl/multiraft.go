package repl

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// MultiRaft runs one Raft group per shard (shard id = group id).
//
// TODO(M8):
//   - group registry: shard id -> RaftNode + apply state machine (collection shard)
//   - metadata group (config): shards, collections, chunks, zones (used by M9 sharding)
//   - message routing: RPC carries group id; unknown group -> error/reject
//   - group creation/removal (shard split -> new groups via Raft config change)
//   - per-group leader leases and read-index reads; follower reads with bounded
//     staleness (local applied index + max staleness config)
//   - snapshot transfer per group (chunked, throttled)
type MultiRaft struct{}

// HandleGroupRPC routes an RPC addressed to a shard group.
func (m *MultiRaft) HandleGroupRPC(shard core.ShardID, rpc []byte) ([]byte, error) {
	panic("TODO(M8): multi-raft group RPC dispatch")
}
