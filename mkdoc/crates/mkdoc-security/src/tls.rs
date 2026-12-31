//! TLS 1.3 termination and mTLS.
//!
//! TODO(M12): rustls config: server certs (PEM/PKCS#8), client CA bundle for
//! mTLS, ALPN, cipher suites; certificate hot-reload (SIGHUP/file watch);
//! SNI; config validation at startup; tests with self-signed certs (rcgen).
//! Per-connection auth: map client cert subject/DNS to a Principal; support
//! Mongo x.509 auth.

use mkdoc_core::Result;

#[derive(Debug, Clone, Default)]
pub struct TlsConfig {
    pub cert_path: Option<String>,
    pub key_path: Option<String>,
    pub client_ca_path: Option<String>,
    pub require_client_cert: bool,
}

pub fn build_server_config(_cfg: &TlsConfig) -> Result<()> {
    todo!("M12: build TLS 1.3 server config")
}
