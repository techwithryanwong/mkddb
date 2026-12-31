package protocol

// Network transport: listeners, accept loops, per-connection state, TLS hooks.
//
// Performance model (D12, Go):
//   - one accept loop per configured worker goroutine; SO_REUSEPORT so each
//     worker owns a listener (net.ListenConfig with Control setting SO_REUSEPORT)
//   - connection handlers are goroutines; the Go runtime netpoller handles async
//     I/O (no thread-per-connection blocking model to tune)
//   - shard ownership: collections/partitions are owned by worker goroutines; a
//     worker's hot state is accessed only by that worker (messages for cross-
//     worker ops), avoiding shared locks on the hot path
//   - per-connection buffers pooled (sync.Pool); batched writes via bufio.Writer;
//     backpressure by pausing reads when the output buffer is full
//   - connection limits, idle timeouts, graceful shutdown (drain cursors/txns)
//   - TLS 1.3 termination via internal/security (crypto/tls); optional Unix socket
//
// TODO(M5): Stream trait (net.Conn adapter + in-memory test stream), AcceptLoop,
// ListenerConfig, graceful shutdown, loopback test harness.

// ListenerConfig configures a listener.
type ListenerConfig struct {
	Bind           string
	Workers        int
	MaxConnections int
	TLS            bool
}

// DefaultListenerConfig returns defaults.
func DefaultListenerConfig() ListenerConfig {
	return ListenerConfig{Bind: "127.0.0.1:27017", Workers: 1, MaxConnections: 1024}
}

// Stream is an abstract byte stream (TCP/Unix/TLS/in-memory test stream).
type Stream interface {
	Read(p []byte) (int, error)
	Write(p []byte) (int, error)
	Close() error
}
