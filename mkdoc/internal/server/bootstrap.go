package server

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// NodeMode is the server's cluster role.
type NodeMode uint8

const (
	ModeStandalone NodeMode = iota
	ModeReplicaSet
	ModeShard
	ModeRouter
)

// Bootstrap wires and starts a node.
//
// TODO(M5):
//   - parse config (file + env + flags) into core.Config (DefaultConfig defaults)
//   - acquire an exclusive lock on the data dir (flock) — error if another
//     process owns it
//   - open storage (WAL recovery first), open catalog, start background workers
//     (checkpoint, MVCC GC, vacuum/compaction, TTL sweeper, tiering)
//   - mode dispatch: --mode standalone | replset | shard | router
//   - memory: set GOMEMLIMIT to ~85% of the container/cgroup memory limit (or
//     Config.MemoryBudgetBytes + overhead) and size the page cache/warm block
//     cache/result caches from Config.MemoryBudgetBytes so budgets kick in before
//     the Go runtime is OOM-killed
//   - secure defaults: bind 127.0.0.1 unless explicitly overridden; non-loopback
//     listeners must have auth (and TLS unless explicitly disabled with a warning)
//   - start listeners; log "waiting for connections"; install signal handlers
//   - clean shutdown: stop accepting, drain in-flight, checkpoint, release lock
func Bootstrap(mode NodeMode, cfg core.Config) error {
	panic("TODO(M5): node bootstrap")
}
