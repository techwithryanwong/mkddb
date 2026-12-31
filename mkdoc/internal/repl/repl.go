// Package repl implements replication and high availability:
//
//   - raft.go: Raft consensus core (terms, election, log replication, commit/apply,
//     leader lease + read index, snapshots, membership changes, PreVote)
//   - multiraft.go: one Raft group per shard; metadata group; routing by shard id
//   - transport.go: framed binary RPC over TCP/TLS, batching, backpressure
//   - oplog.go: structured change log + resume tokens (HLC + op index)
//   - changestream.go: tailable change-stream cursors with `$changeStream` pipeline
//   - replicaset.go: replica set membership, roles, read preference, failover/stepdown
//   - crossregion.go: async replication, global tables, per-field conflict resolution
//
// Design decision D15: the Raft log is SEPARATE from the storage WAL.
//   - Raft needs an append/truncate log with (index, term) entries and conflict
//     suffix truncation; the storage WAL is append-only with head truncation on
//     checkpoint and idempotent replay.
//   - Ordering: leader appends a Raft entry -> replicated to a quorum -> commits
//     and applies the command to the storage state machine -> storage WAL/checkpoint
//     makes the local state durable. A follower that truncates uncommitted Raft
//     entries never has to rewrite the storage WAL (applied entries are committed).
//   - Snapshots = storage checkpoint + manifest + Raft snapshot metadata
//     (last included index/term + membership).
//
// Planned deps: encoding/binary, crypto/tls, net (stdlib). Revisit hashicorp/raft
// or etcd raft if the M8 timeline slips (see docs/DECISIONS.md D8).
package repl
