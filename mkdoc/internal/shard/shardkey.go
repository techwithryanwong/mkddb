package shard

// ShardKeyStrategy selects hash vs range sharding.
type ShardKeyStrategy uint8

const (
	ShardHashed ShardKeyStrategy = iota
	ShardRange
)

// ShardKeySpec defines a collection's shard key.
//
// TODO(M9):
//   - key path(s) + strategy: Hashed (default for monotonic `_id`) or Range
//   - stable 64-bit hash of encoded key tuple
//   - shard key validation on insert/update (immutable unless resharding; the
//     document must include the shard key; `_id` uniqueness via hashed `_id` optional)
//   - uniqueness enforcement: unique secondary indexes must include the shard key
//     prefix, or be enforced per-shard only (document the tradeoff like Mongo)
//   - bounds extraction from query predicates for pruning + explain shard info
type ShardKeySpec struct {
	Fields   []string
	Strategy ShardKeyStrategy
}
