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
//   - one worker goroutine per configured worker; each worker owns its shard set
//     of collections (partition assignment; later from core count) so hot state
//     is not shared across workers — no mutex on the hot path
//   - accept loops with SO_REUSEPORT (net.ListenConfig Control setting
//     SO_REUSEPORT on Linux/macOS); accepted connections handed to a worker queue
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
