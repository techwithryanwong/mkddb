package shard

// Router is the client-facing sharded-cluster entry point (mongos-like).
//
// TODO(M9):
//   - namespace -> shard collection metadata (cached, versioned; invalidate on a
//     config epoch bump)
//   - target parsing: extract shard key values from find/insert/update/delete/
//     aggregate; if present + equality/range -> prune shards (targeted), else
//     scatter-gather to all shards
//   - merge: sorted/ordered cursors via k-way merge (skip/limit across shards),
//     group/aggregate merge where possible (combine partial aggregates), or
//     scatter then re-aggregate at the router
//   - transactions: anchor shard chosen from the first operation; coordinator
//     forwards startTransaction/commit/abort; cross-shard 2PC via internal/txn
//   - retry on StaleConfig/ChunkNotFound with metadata refresh and backoff
//   - change streams across shards: merged ordered stream using cluster time
//   - cursor management: cursors backed by per-shard sub-cursors
//   - write concern/replies merging (count, n, upserted, writeErrors)
type Router struct{}

// Dispatch routes a command to the relevant shard(s) and merges replies.
func (r *Router) Dispatch(namespace, command string) ([]byte, error) {
	panic("TODO(M9): shard routing + reply merge")
}
