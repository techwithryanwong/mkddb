// Package server contains the `mkdocumentd` daemon bootstrap:
//
//   - bootstrap.go: node modes (standalone, replica-set member, shard node,
//     router), config/flag loading, data-dir lock (flock), cluster join/initial sync
//   - runtime.go: worker pool (shard ownership), SO_REUSEPORT accept loops,
//     connection dispatch, graceful shutdown (drain, checkpoint, unlock)
//   - listeners: Mongo wire (default :27017), sync HTTP/SSE (/sync/v1 on the
//     companion port, default :27018), admin HTTP, SQL wire (later)
//
// TODO(M5): implement bootstrap + runtime; TODO(M8): replica set & shard modes.
package server
