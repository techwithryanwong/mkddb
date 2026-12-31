//go:build !tiny

package security

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// TLS 1.3 termination and mTLS with certificate hot reload and node identity
// helpers (task M12-01).

// TLSConfig configures TLS.
type TLSConfig struct {
	CertPath          string
	KeyPath           string
	ClientCAPath      string
	RequireClientCert bool
	// ALPN lists negotiated application protocols (e.g. "h2", "mongodb").
	ALPN []string
	// MinVersion optionally overrides the minimum TLS version; zero defaults to
	// TLS 1.3 and values below TLS 1.3 are rejected.
	MinVersion uint16
}

// CertReloader loads a certificate/key pair and reloads it when the files
// change on disk (or on explicit Reload, e.g. from SIGHUP).
type CertReloader struct {
	CertPath string
	KeyPath  string

	mu        sync.Mutex
	cert      *tls.Certificate
	certHash  [32]byte
	keyHash   [32]byte
	loaded    bool
	reloadCnt uint64
}

// NewCertReloader loads the initial certificate/key pair.
func NewCertReloader(certPath, keyPath string) (*CertReloader, error) {
	r := &CertReloader{CertPath: certPath, KeyPath: keyPath}
	if err := r.Reload(); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *CertReloader) readFiles() (certBytes, keyBytes []byte, err error) {
	if r.CertPath == "" || r.KeyPath == "" {
		return nil, nil, core.Newf(core.KindValidation, "certificate and key paths are required")
	}
	certBytes, err = os.ReadFile(r.CertPath)
	if err != nil {
		return nil, nil, core.Wrap(core.KindValidation, err, "read certificate %s", r.CertPath)
	}
	keyBytes, err = os.ReadFile(r.KeyPath)
	if err != nil {
		return nil, nil, core.Wrap(core.KindValidation, err, "read private key %s", r.KeyPath)
	}
	return certBytes, keyBytes, nil
}

// Reload forces loading of the certificate and key files from disk.
func (r *CertReloader) Reload() error {
	if r == nil {
		return core.Newf(core.KindValidation, "nil certificate reloader")
	}
	certBytes, keyBytes, err := r.readFiles()
	if err != nil {
		return err
	}
	cert, err := tls.X509KeyPair(certBytes, keyBytes)
	if err != nil {
		return core.Wrap(core.KindValidation, err, "load certificate/key pair")
	}
	if len(cert.Certificate) == 0 {
		return core.Newf(core.KindValidation, "certificate file contains no certificates")
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return core.Wrap(core.KindValidation, err, "parse server certificate")
	}
	cert.Leaf = leaf
	certHash := sha256.Sum256(certBytes)
	keyHash := sha256.Sum256(keyBytes)
	r.mu.Lock()
	r.cert = &cert
	r.certHash = certHash
	r.keyHash = keyHash
	r.loaded = true
	r.reloadCnt++
	r.mu.Unlock()
	return nil
}

// ReloadIfChanged reloads when certificate or key file contents changed.
func (r *CertReloader) ReloadIfChanged() error {
	if r == nil {
		return core.Newf(core.KindValidation, "nil certificate reloader")
	}
	certBytes, keyBytes, err := r.readFiles()
	if err != nil {
		return err
	}
	certHash := sha256.Sum256(certBytes)
	keyHash := sha256.Sum256(keyBytes)
	r.mu.Lock()
	unchanged := r.loaded && certHash == r.certHash && keyHash == r.keyHash
	r.mu.Unlock()
	if unchanged {
		return nil
	}
	cert, err := tls.X509KeyPair(certBytes, keyBytes)
	if err != nil {
		return core.Wrap(core.KindValidation, err, "load certificate/key pair")
	}
	if len(cert.Certificate) == 0 {
		return core.Newf(core.KindValidation, "certificate file contains no certificates")
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return core.Wrap(core.KindValidation, err, "parse server certificate")
	}
	cert.Leaf = leaf
	r.mu.Lock()
	r.cert = &cert
	r.certHash = certHash
	r.keyHash = keyHash
	r.loaded = true
	r.reloadCnt++
	r.mu.Unlock()
	return nil
}

// GetCertificate implements tls.Config.GetCertificate and refreshes the
// certificate from disk when the files changed (hot reload).
func (r *CertReloader) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	if err := r.ReloadIfChanged(); err != nil {
		// If a reload fails, keep serving the last good certificate unless none
		// was ever loaded.
		r.mu.Lock()
		loaded := r.loaded
		cert := r.cert
		r.mu.Unlock()
		if loaded && cert != nil {
			return cert, nil
		}
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cert == nil {
		return nil, core.Newf(core.KindInternal, "no certificate loaded")
	}
	return r.cert, nil
}

// Current returns the currently loaded certificate.
func (r *CertReloader) Current() (*tls.Certificate, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cert == nil {
		return nil, false
	}
	return r.cert, true
}

// ReloadCount returns how many times the pair was loaded.
func (r *CertReloader) ReloadCount() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reloadCnt
}

// LoadCAPool loads a PEM CA bundle into an x509.CertPool.
func LoadCAPool(path string) (*x509.CertPool, error) {
	if path == "" {
		return nil, core.Newf(core.KindValidation, "client CA path is required")
	}
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, core.Wrap(core.KindValidation, err, "read CA bundle %s", path)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, core.Newf(core.KindValidation, "CA bundle %s contains no valid PEM certificates", path)
	}
	return pool, nil
}

// BuildServerConfig validates the TLS config and builds a *tls.Config. The
// returned config uses TLS 1.3 minimum and hot-reloads the certificate when
// files change.
func BuildServerConfig(cfg TLSConfig) (*tls.Config, error) {
	tlsCfg, _, err := BuildServerConfigWithReloader(cfg)
	return tlsCfg, err
}

// BuildServerConfigWithReloader builds the server config and returns the
// underlying CertReloader for explicit Reload/SIGHUP handling.
func BuildServerConfigWithReloader(cfg TLSConfig) (*tls.Config, *CertReloader, error) {
	if cfg.CertPath == "" || cfg.KeyPath == "" {
		return nil, nil, core.Newf(core.KindValidation, "TLS requires both CertPath and KeyPath")
	}
	minVersion := cfg.MinVersion
	if minVersion == 0 {
		minVersion = tls.VersionTLS13
	} else if minVersion < tls.VersionTLS13 {
		return nil, nil, core.Newf(core.KindValidation, "TLS minimum version must be TLS 1.3 or newer")
	}
	reloader, err := NewCertReloader(cfg.CertPath, cfg.KeyPath)
	if err != nil {
		return nil, nil, err
	}
	out := &tls.Config{
		MinVersion:     minVersion,
		GetCertificate: reloader.GetCertificate,
	}
	if len(cfg.ALPN) > 0 {
		seen := make(map[string]bool, len(cfg.ALPN))
		protos := make([]string, 0, len(cfg.ALPN))
		for _, p := range cfg.ALPN {
			if p == "" {
				return nil, nil, core.Newf(core.KindValidation, "ALPN protocol must not be empty")
			}
			if !seen[p] {
				seen[p] = true
				protos = append(protos, p)
			}
		}
		out.NextProtos = protos
	}
	if cfg.ClientCAPath != "" {
		pool, err := LoadCAPool(cfg.ClientCAPath)
		if err != nil {
			return nil, nil, err
		}
		out.ClientCAs = pool
		if cfg.RequireClientCert {
			out.ClientAuth = tls.RequireAndVerifyClientCert
		} else {
			out.ClientAuth = tls.VerifyClientCertIfGiven
		}
	} else if cfg.RequireClientCert {
		return nil, nil, core.Newf(core.KindValidation, "RequireClientCert requires ClientCAPath")
	}
	return out, reloader, nil
}

// BuildClientConfig builds a TLS 1.3 client config for node/mTLS connections.
// Any of certPath/keyPath may be empty for a non-mTLS client; caPath must be
// present when verifying a private CA. serverName may be empty to use the dial
// address.
func BuildClientConfig(certPath, keyPath, caPath, serverName string) (*tls.Config, error) {
	out := &tls.Config{MinVersion: tls.VersionTLS13, ServerName: serverName}
	if caPath != "" {
		pool, err := LoadCAPool(caPath)
		if err != nil {
			return nil, err
		}
		out.RootCAs = pool
	}
	if (certPath == "") != (keyPath == "") {
		return nil, core.Newf(core.KindValidation, "client cert and key must both be provided")
	}
	if certPath != "" {
		cert, err := tls.LoadX509KeyPair(certPath, keyPath)
		if err != nil {
			return nil, core.Wrap(core.KindValidation, err, "load client certificate/key")
		}
		out.Certificates = []tls.Certificate{cert}
	}
	return out, nil
}

// NodeClientConfig builds a mutually-authenticated node client identity config.
func NodeClientConfig(certPath, keyPath, caPath, serverName string) (*tls.Config, error) {
	if certPath == "" || keyPath == "" || caPath == "" {
		return nil, core.Newf(core.KindValidation, "node identity requires cert, key and CA paths")
	}
	return BuildClientConfig(certPath, keyPath, caPath, serverName)
}

// GenerateSelfSignedCert generates a self-signed server+client auth certificate
// and PKCS#8 private key in PEM form.
func GenerateSelfSignedCert(cn string, dnsNames []string, validFor time.Duration) (certPEM, keyPEM []byte, err error) {
	if cn == "" {
		cn = "localhost"
	}
	if validFor <= 0 {
		validFor = 24 * time.Hour
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, core.Wrap(core.KindInternal, err, "generate key")
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, nil, core.Wrap(core.KindInternal, err, "generate serial")
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(validFor),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              append([]string(nil), dnsNames...),
	}
	if len(tmpl.DNSNames) == 0 {
		tmpl.DNSNames = []string{"localhost"}
	}
	tmpl.IPAddresses = parseTestIPs(cn, dnsNames)
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, nil, core.Wrap(core.KindInternal, err, "create certificate")
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, nil, core.Wrap(core.KindInternal, err, "marshal private key")
	}
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM, nil
}

func parseTestIPs(cn string, extra []string) []net.IP {
	out := make([]net.IP, 0, 2)
	seen := map[string]bool{}
	add := func(s string) {
		if s == "" || seen[s] {
			return
		}
		if ip := net.ParseIP(s); ip != nil {
			seen[s] = true
			out = append(out, ip)
		}
	}
	add(cn)
	for _, d := range extra {
		add(d)
	}
	return out
}

// GenerateTestCA creates a self-signed CA certificate/key pair.
func GenerateTestCA(cn string) (certPEM, keyPEM []byte, err error) {
	if cn == "" {
		cn = "mkdocument-test-ca"
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, core.Wrap(core.KindInternal, err, "generate CA key")
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, nil, core.Wrap(core.KindInternal, err, "generate CA serial")
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, nil, core.Wrap(core.KindInternal, err, "create CA certificate")
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, nil, core.Wrap(core.KindInternal, err, "marshal CA key")
	}
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM, nil
}

// GenerateTestCertSignedByCA creates a leaf certificate signed by the supplied
// CA certificate and key (PEM).
func GenerateTestCertSignedByCA(cn string, dnsNames []string, caCertPEM, caKeyPEM []byte) (certPEM, keyPEM []byte, err error) {
	caCertBlock, _ := pem.Decode(caCertPEM)
	if caCertBlock == nil {
		return nil, nil, core.Newf(core.KindValidation, "invalid CA certificate PEM")
	}
	caCert, err := x509.ParseCertificate(caCertBlock.Bytes)
	if err != nil {
		return nil, nil, core.Wrap(core.KindValidation, err, "parse CA certificate")
	}
	caKeyBlock, _ := pem.Decode(caKeyPEM)
	if caKeyBlock == nil {
		return nil, nil, core.Newf(core.KindValidation, "invalid CA key PEM")
	}
	caKeyAny, err := parsePrivateKey(caKeyBlock.Bytes)
	if err != nil {
		return nil, nil, err
	}
	signer, ok := caKeyAny.(crypto.Signer)
	if !ok {
		return nil, nil, core.Newf(core.KindValidation, "CA key cannot sign")
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, core.Wrap(core.KindInternal, err, "generate leaf key")
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, nil, core.Wrap(core.KindInternal, err, "generate leaf serial")
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		DNSNames:              append([]string(nil), dnsNames...),
		IPAddresses:           parseTestIPs(cn, dnsNames),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, signer)
	if err != nil {
		return nil, nil, core.Wrap(core.KindInternal, err, "sign leaf certificate")
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, nil, core.Wrap(core.KindInternal, err, "marshal leaf key")
	}
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM, nil
}

func parsePrivateKey(der []byte) (any, error) {
	if k, err := x509.ParsePKCS8PrivateKey(der); err == nil {
		return k, nil
	}
	if k, err := x509.ParseECPrivateKey(der); err == nil {
		return k, nil
	}
	if k, err := x509.ParsePKCS1PrivateKey(der); err == nil {
		return k, nil
	}
	return nil, core.Newf(core.KindValidation, "unsupported private key format")
}

// GenerateTestCertificate returns an in-memory self-signed tls.Certificate.
func GenerateTestCertificate(cn string, dnsNames ...string) (tls.Certificate, error) {
	certPEM, keyPEM, err := GenerateSelfSignedCert(cn, dnsNames, 24*time.Hour)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.X509KeyPair(certPEM, keyPEM)
}

// Node identity certificate helper: a self-signed server+client certificate.
func GenerateNodeIdentityCert(nodeID string) (certPEM, keyPEM []byte, err error) {
	return GenerateSelfSignedCert(nodeID, []string{nodeID, "localhost"}, 24*time.Hour)
}
