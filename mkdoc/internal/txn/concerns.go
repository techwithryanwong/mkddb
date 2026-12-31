package txn

// ReadConcern is the per-read consistency requirement.
type ReadConcern uint8

const (
	// ReadLocal reads current committed data, no cross-node guarantee. Default.
	ReadLocal ReadConcern = iota
	// ReadMajority reads data acknowledged by a majority of replicas.
	ReadMajority
	// ReadSnapshot reads a point-in-time snapshot at a timestamp.
	ReadSnapshot
	// ReadLinearizable reads from the leader with a read-index barrier.
	ReadLinearizable
)

// ClusterTime is a logical cluster timestamp (hybrid logical clock). Replica-set
// sessions carry a causal token: `$clusterTime` (latest seen time) and reads use
// `afterClusterTime` / `atClusterTime` so a client can request read-your-writes
// and causal consistency across replica sets. TODO(M7/M8): wire into sessions
// and the protocol layer (`operationTime`, `$clusterTime`, `readConcern`).
type ClusterTime struct {
	Time uint64
	Inc  uint32
}

// WriteConcern is the per-write acknowledgement requirement.
type WriteConcern struct {
	W          uint32
	Majority   bool
	Journal    bool // wait for fsync
	WTimeoutMS uint32
}

// DefaultWriteConcern returns w:1, no journal, 10s timeout.
func DefaultWriteConcern() WriteConcern {
	return WriteConcern{W: 1, WTimeoutMS: 10_000}
}

// RequiredAcks maps the concern to the replication acknowledgement count.
// TODO(M7): majority ack requires replica set membership; map to
// core.DurabilityLevel + replication barrier.
func (w WriteConcern) RequiredAcks() uint32 {
	if w.Majority {
		panic("TODO(M7): majority ack requires replica set membership")
	}
	return w.W
}
