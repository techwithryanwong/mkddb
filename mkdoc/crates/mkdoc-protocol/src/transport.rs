//! Network transport: listeners, accept loops, per-connection state, TLS hooks.
//!
//! Performance model (D12):
//! - thread-per-core: N worker threads (N = cores); each binds its own listener
//!   with SO_REUSEPORT (Linux/macOS) and accepts + handles connections on its core
//! - data-plane I/O uses blocking/pread or io_uring (Linux feature); control-plane
//!   RPC may use async runtime
//! - per-connection buffers pooled; batched writes (`writev`/buffered) with
//!   backpressure (pause reading when output buffer is full)
//! - connection limits, idle timeouts, graceful shutdown (drain cursors/txns)
//! - TLS 1.3 termination via mkdoc-security; optional Unix domain socket
//!
//! TODO(M5): trait `Stream` (`read`/`write`/`shutdown`), `AcceptLoop`, listener
//! config (`bind`, `workers`, `max_connections`, `tls`), test harness with
//! loopback client.

use mkdoc_core::Result;

#[derive(Debug, Clone)]
pub struct ListenerConfig {
    pub bind: String,
    pub workers: usize,
    pub max_connections: usize,
    pub tls: bool,
}

impl Default for ListenerConfig {
    fn default() -> Self {
        ListenerConfig {
            bind: "127.0.0.1:27017".to_string(),
            workers: 1,
            max_connections: 1024,
            tls: false,
        }
    }
}

/// Abstract byte stream (TCP/Unix/TLS/in-memory test stream).
pub trait Stream: Send {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize>;
    fn write_all(&mut self, buf: &[u8]) -> Result<()>;
    fn flush(&mut self) -> Result<()>;
    fn shutdown(&mut self) -> Result<()>;
}
