package txn

import (
	"context"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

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

// String returns the canonical Mongo readConcern level name.
func (r ReadConcern) String() string {
	switch r {
	case ReadLocal:
		return "local"
	case ReadMajority:
		return "majority"
	case ReadSnapshot:
		return "snapshot"
	case ReadLinearizable:
		return "linearizable"
	default:
		return "unknown"
	}
}

// ParseReadConcern converts a wire readConcern level to a ReadConcern.
func ParseReadConcern(level string) (ReadConcern, error) {
	switch level {
	case "", "local", "available":
		return ReadLocal, nil
	case "majority":
		return ReadMajority, nil
	case "snapshot":
		return ReadSnapshot, nil
	case "linearizable":
		return ReadLinearizable, nil
	default:
		return ReadLocal, core.Newf(core.KindValidation, "unsupported readConcern level %q", level)
	}
}

// ClusterTime is a logical cluster timestamp (hybrid logical clock). Replica-set
// sessions carry a causal token: `$clusterTime` (latest seen time) and reads use
// `afterClusterTime` / `atClusterTime` so a client can request read-your-writes
// and causal consistency across replica sets. Time is the logical wall-clock
// component (milliseconds); Inc orders operations within the same clock tick.
type ClusterTime struct {
	Time uint64
	Inc  uint32
}

// IsZero reports whether the timestamp is unset.
func (c ClusterTime) IsZero() bool { return c.Time == 0 && c.Inc == 0 }

// CompareClusterTime orders two cluster timestamps: -1, 0, or +1.
func CompareClusterTime(a, b ClusterTime) int {
	if a.Time < b.Time {
		return -1
	}
	if a.Time > b.Time {
		return 1
	}
	if a.Inc < b.Inc {
		return -1
	}
	if a.Inc > b.Inc {
		return 1
	}
	return 0
}

// Compare orders c against other: -1, 0, or +1.
func (c ClusterTime) Compare(other ClusterTime) int { return CompareClusterTime(c, other) }

// MaxClusterTime returns the greater of a and b.
func MaxClusterTime(a, b ClusterTime) ClusterTime {
	if CompareClusterTime(a, b) >= 0 {
		return a
	}
	return b
}

// Timestamp packs the cluster time into a BSON timestamp (seconds<<32 | inc).
func (c ClusterTime) Timestamp() uint64 {
	return (c.Time/1000)<<32 | uint64(c.Inc)
}

// ClusterTimeFromTimestamp unpacks a BSON timestamp into a ClusterTime.
func ClusterTimeFromTimestamp(ts uint64) ClusterTime {
	return ClusterTime{Time: (ts >> 32) * 1000, Inc: uint32(ts)}
}

// ReadOptions carries read concern and causal consistency options for Begin.
type ReadOptions struct {
	Concern          ReadConcern
	AfterClusterTime *ClusterTime
	AtClusterTime    *ClusterTime
	MaxWait          time.Duration
}

// BeginOptions configures Begin. It is accepted by TxnManager.Begin in addition
// to the positional context.Context / IsolationLevel / ReadConcern forms.
type BeginOptions struct {
	Isolation        IsolationLevel
	ReadConcern      ReadConcern
	AfterClusterTime *ClusterTime
	AtClusterTime    *ClusterTime
	MaxWait          time.Duration
}

// ReadConcernOptions is an alias for ReadOptions.
type ReadConcernOptions = ReadOptions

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

// DefaultMajorityAcks is the acknowledgement count assumed for a majority write
// concern when replica-set membership is not supplied (3-member set majority).
const DefaultMajorityAcks uint32 = 2

// RequiredAcks maps the concern to the replication acknowledgement count.
// Majority maps to the default 3-member quorum unless the manager knows the
// replica-set size (use RequiredAcksForMembers there). It never panics.
func (w WriteConcern) RequiredAcks() uint32 {
	if w.Majority {
		if w.W > DefaultMajorityAcks {
			return w.W
		}
		return DefaultMajorityAcks
	}
	return w.W
}

// RequiredAcksForMembers maps the concern to the acknowledgement count for a
// replica set of members members. A non-positive membership falls back to the
// default majority quorum. For majority, an explicit larger w raises the bar.
func (w WriteConcern) RequiredAcksForMembers(members uint32) uint32 {
	if !w.Majority {
		return w.W
	}
	if members == 0 {
		members = 3
	}
	majority := members/2 + 1
	if majority == 0 {
		majority = 1
	}
	if w.W > majority {
		return w.W
	}
	return majority
}

// DurabilityLevel maps a write concern to the WAL durability level.
// j:true requests an fsync (Strict); w:0 is fire-and-forget (Ephemeral);
// otherwise Balanced is used.
func (w WriteConcern) DurabilityLevel() core.DurabilityLevel {
	if w.Journal {
		return core.DurabilityStrict
	}
	if !w.Majority && w.W == 0 {
		return core.DurabilityEphemeral
	}
	return core.DurabilityBalanced
}

// Validate checks write concern invariants.
func (w WriteConcern) Validate() error {
	if w.Majority && w.W > 0 {
		// Mongo allows w:"majority" and a numeric w as alternatives; a
		// numeric w combined with majority is ambiguous.
		return core.Newf(core.KindValidation, "writeConcern cannot set both numeric w and majority")
	}
	return nil
}

// Timeout returns the effective acknowledgement timeout.
func (w WriteConcern) Timeout() time.Duration {
	if w.WTimeoutMS == 0 {
		return 10 * time.Second
	}
	return time.Duration(w.WTimeoutMS) * time.Millisecond
}

// ReplicationHook is the replica-set seam used by WriteConcern/ReadConcern and
// causal consistency. Single-node managers may leave it nil.
type ReplicationHook interface {
	// ReplicaSetSize returns the configured member count (including arbiters).
	ReplicaSetSize() uint32
	// WaitForAcks waits until lsn is acknowledged by at least acks members or
	// timeout/ctx expires. It returns core.KindTimeout on timeout.
	WaitForAcks(ctx context.Context, acks uint32, lsn core.LSN, timeout time.Duration) error
	// ReadIndex returns the leader read-index (majority committed cluster time)
	// for ReadMajority/ReadLinearizable reads.
	ReadIndex(ctx context.Context) (ClusterTime, error)
	// WaitForClusterTime waits until the node has applied target for causal
	// afterClusterTime reads.
	WaitForClusterTime(ctx context.Context, target ClusterTime) error
}
