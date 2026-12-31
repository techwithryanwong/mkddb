package repl

// Replica set coordination (Mongo-compatible surface).
//
// TODO(M8):
//   - config: `_id` set name, members [{_id, host, priority, votes, arbiterOnly,
//     hidden, delayed, tags}], term, version, protocolVersion
//   - commands: replSetInitiate, replSetReconfig, replSetGetStatus,
//     replSetStepDown, replSetSyncFrom, hello topology fields
//   - roles: primary (accepts writes), secondary (replicates), arbiter (votes
//     only); hidden/delayed members; priority-driven elections (most up-to-date +
//     priority)
//   - write concern acks from majority replication state; read preference routing
//     (primary, primaryPreferred, secondary, secondaryPreferred, nearest +
//     maxStalenessSeconds)
//   - catch-up/initial sync: clone snapshot + apply oplog; chaining
//   - failover: election timeout, stepdown, new primary isMaster change event
//   - fencing: old primary steps down on higher term; clients redirected via
//     NotPrimary / PrimarySteppedDown errors (10107/11602)

// MemberRole is a replica set member role.
type MemberRole uint8

const (
	MemberPrimary MemberRole = iota
	MemberSecondary
	MemberArbiter
)

// ReplicaSetConfig configures a replica set.
type ReplicaSetConfig struct {
	Name    string
	Members []string
}

// ReplicaSet coordinates a replica set.
type ReplicaSet struct{}

// Initiate initiates a set from config.
func (r *ReplicaSet) Initiate(config ReplicaSetConfig) error { panic("TODO(M8): replSetInitiate") }
