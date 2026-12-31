package index

// Index crash consistency and startup verification (task M3-10, audit G3).
//
// Commit rule: index delta records (RecIndexOp) are part of the same node-level
// WAL batch as the data mutation. Recovery replays them idempotently in commit
// order. On startup each index is verified (header format/epoch/entry count/CRC,
// WAL tail replay); if corrupt or missing it is rebuilt from collection data
// deterministically.
// TODO(M3-10): implement VerifyOrRebuild and hook into DiskEngine/catalog open.

// IndexVerifyResult reports the outcome of opening an index file.
type IndexVerifyResult struct {
	Replayed bool
	Rebuilt  bool
	Entries  uint64
}

// VerifyOrRebuild verifies an index at path and calls rebuild when corrupt or
// missing. idx is the opened index handle (or nil when rebuilt through rebuild).
func VerifyOrRebuild(spec IndexSpec, path string, rebuild func() error) (IndexVerifyResult, error) {
	panic("TODO(M3-10): verify or rebuild index")
}
