package security

// TLS 1.3 termination and mTLS.
//
// TODO(M12): crypto/tls config: server certs (PEM/PKCS#8), client CA bundle for
// mTLS, ALPN, cipher suites; certificate hot-reload (SIGHUP/file watch); SNI;
// config validation at startup; tests with self-signed certs (crypto/x509).
// Per-connection auth: map client cert subject/DNS to a Principal; support Mongo
// x.509 auth.

// TLSConfig configures TLS.
type TLSConfig struct {
	CertPath          string
	KeyPath           string
	ClientCAPath      string
	RequireClientCert bool
}

// BuildServerConfig validates the TLS config and builds a *tls.Config.
// TODO(M12): return *tls.Config once implemented.
func BuildServerConfig(cfg TLSConfig) error { panic("TODO(M12): build TLS 1.3 server config") }
