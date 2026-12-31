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
// Design: log entries are the same WAL records as single-node writes, so there is
// one ordering in WAL and replication; a snapshot = storage checkpoint + manifest.
//
// Planned deps: encoding/binary, crypto/tls, net (stdlib). Revisit hashicorp/raft
// or etcd raft if the M8 timeline slips (see docs/DECISIONS.md D8).
package repl
