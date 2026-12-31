package shard

// Zone sharding: tag shards with zones (e.g. "us-east", "eu-west"), pin key
// ranges to zones so documents are stored near their users / data-residency zone.
//
// TODO(M9):
//   - zones: {_id, shard_tags: [...], key_ranges: [{min, max}]} in config
//   - validation: zone ranges must not overlap for the same collection/namespace,
//     must be covered by shards that have the matching tag
//   - balancer respects zones (only migrate chunks within the allowed zone set)
//   - data residency guarantees: reject writes whose shard key maps outside the
//     allowed zone when policy is strict (compliance feature)
type Zone struct {
	Name      string
	ShardTags []string
}

// AssignZone assigns a key range to a zone.
func AssignZone(rangeMin, rangeMax []byte, zone string) error {
	panic("TODO(M9): zone range assignment")
}
