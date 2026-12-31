package server

// RuntimeConfig configures the server runtime.
type RuntimeConfig struct {
	Workers        int
	MaxConnections int
}

// DefaultRuntimeConfig returns defaults.
func DefaultRuntimeConfig() RuntimeConfig {
	return RuntimeConfig{Workers: 1, MaxConnections: 1024}
}

// Runtime is the worker pool + listener accept loops.
//
// TODO(M5):
//   - actor-per-shard: one driver goroutine per shard owns that shard's writes and
//     mutable state; a routing table maps collection + shard key -> shard id.
//     Connection goroutines (any worker) send a request over a channel to the
//     owning shard and await a reply on a per-request channel (requests carry a
//     context for cancellation). Cross-shard/multi-shard operations are planned
//     by the router and dispatched as sub-requests. This removes cross-worker
//     data locks on the hot path at the cost of one channel hop; reads may be
//     served by per-shard read locks over MVCC snapshots later if profiling
//     shows actor serialization limits read throughput.
//   - accept loops with SO_REUSEPORT (net.ListenConfig Control setting
//     SO_REUSEPORT on Linux/macOS); accepted connections are handled by
//     goroutines; request routing (not connection placement) decides the shard
//   - per-connection state: protocol decoder, session, cursor registry, buffers
//   - graceful shutdown: stop accepting, wait for in-flight ops (with timeout), close
//   - backpressure: per-connection output buffer high-water mark; pause reads
//   - metrics: connections, bytes, requests/sec, queue depth
type Runtime struct {
	Config RuntimeConfig
}

// NewRuntime creates a runtime.
func NewRuntime(cfg RuntimeConfig) *Runtime { return &Runtime{Config: cfg} }

// Run starts workers/listeners until shutdown.
func (r *Runtime) Run() error { panic("TODO(M5): runtime accept/connection loop") }
