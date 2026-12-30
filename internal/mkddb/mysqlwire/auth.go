package mysqlwire

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
)

// ConfigureAuth sets the username/password required for handshake auth. With
// both empty (the default) any username/password is accepted, preserving the
// historical loopback-only behavior.
func (s *Server) ConfigureAuth(user, password string) {
	s.mu.Lock()
	s.authUser = user
	s.authPassword = password
	s.mu.Unlock()
}

// ConfigureTLS loads a PEM certificate/key and enables MySQL TLS (SSLRequest
// upgrade). The server advertises CLIENT_SSL and negotiates TLS 1.2+.
func (s *Server) ConfigureTLS(certFile, keyFile string) error {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return fmt.Errorf("load TLS cert/key: %w", err)
	}
	s.mu.Lock()
	s.tlsConfig = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	s.mu.Unlock()
	return nil
}

// SetTLSConfig installs a prebuilt TLS config (primarily for tests/embedders).
func (s *Server) SetTLSConfig(cfg *tls.Config) {
	s.mu.Lock()
	s.tlsConfig = cfg
	s.mu.Unlock()
}

// ConfigureTLSWithCA loads the server cert/key plus a CA bundle and policy for
// verifying client certificates (MySQL TLS certificate verification policy).
func (s *Server) ConfigureTLSWithCA(certFile, keyFile, caFile string, requireClientCert bool) error {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return fmt.Errorf("load TLS cert/key: %w", err)
	}
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return fmt.Errorf("read TLS CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return fmt.Errorf("parse TLS CA bundle %s", caFile)
		}
		cfg.ClientCAs = pool
		if requireClientCert {
			cfg.ClientAuth = tls.RequireAndVerifyClientCert
		} else {
			cfg.ClientAuth = tls.VerifyClientCertIfGiven
		}
	} else if requireClientCert {
		// Requiring a client certificate without a CA cannot verify chains; use
		// RequireAnyClientCert as an explicit handshake requirement.
		cfg.ClientAuth = tls.RequireAnyClientCert
	}
	s.mu.Lock()
	s.tlsConfig = cfg
	s.mu.Unlock()
	return nil
}

// ConfigureRequireSecureTransport rejects plaintext connections (MySQL
// require_secure_transport=ON behavior).
func (s *Server) ConfigureRequireSecureTransport(v bool) {
	s.mu.Lock()
	s.requireSecureTransport = v
	s.mu.Unlock()
}

func (s *Server) requireSecureTransportEnabled() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.requireSecureTransport {
		return true
	}
	if s.db != nil {
		if v, ok := s.db.GlobalVarText("require_secure_transport"); ok {
			switch strings.ToUpper(strings.TrimSpace(v)) {
			case "ON", "1", "TRUE", "YES":
				return true
			}
		}
	}
	return false
}

// ConfigureLocalInfile controls whether LOAD DATA LOCAL INFILE requests are
// accepted (default enabled for loopback/embedded use).
func (s *Server) ConfigureLocalInfile(v bool) {
	s.mu.Lock()
	s.localInfile = v
	db := s.db
	s.mu.Unlock()
	if db != nil {
		db.SetLocalInfileAllowed(v)
	}
}

func (s *Server) localInfileEnabled() bool {
	s.mu.Lock()
	db := s.db
	v := s.localInfile
	s.mu.Unlock()
	if db != nil {
		return db.LocalInfileAllowed()
	}
	return v
}

func cachingSHA2Token(password string, scramble []byte) []byte {
	s2 := sha256.Sum256([]byte(password))
	s3 := sha256.Sum256(s2[:])
	h := sha256.New()
	h.Write(s3[:])
	h.Write(scramble)
	mix := h.Sum(nil)
	out := make([]byte, sha256.Size)
	for i := range out {
		out[i] = s2[i] ^ mix[i]
	}
	return out
}

func verifyCachingSHA2Password(password string, scramble, response []byte) bool {
	if password == "" {
		return len(response) == 0
	}
	if len(response) != sha256.Size {
		return false
	}
	want := cachingSHA2Token(password, scramble)
	return subtle.ConstantTimeCompare(want, response) == 1
}

func (s *Server) authConfig() (user, password string, msg bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.authUser, s.authPassword, s.authUser != "" || s.authPassword != ""
}

func nativePasswordToken(password string, scramble []byte) []byte {
	s1 := sha1.Sum([]byte(password))
	s2 := sha1.Sum(s1[:])
	h := sha1.New()
	h.Write(scramble)
	h.Write(s2[:])
	sc := h.Sum(nil)
	out := make([]byte, sha1.Size)
	for i := range out {
		out[i] = s1[i] ^ sc[i]
	}
	return out
}

func verifyNativePassword(password string, scramble, response []byte) bool {
	if password == "" {
		return len(response) == 0
	}
	if len(response) != sha1.Size {
		return false
	}
	want := nativePasswordToken(password, scramble)
	return subtle.ConstantTimeCompare(want, response) == 1
}

// ReadPEMFiles is a small helper for CLI use.
func ReadPEMFiles(certFile, keyFile string) ([]byte, []byte, error) {
	c, err := os.ReadFile(certFile)
	if err != nil {
		return nil, nil, err
	}
	k, err := os.ReadFile(keyFile)
	if err != nil {
		return nil, nil, err
	}
	return c, k, nil
}

// bufferedConn presents buffered plaintext bytes already read into a bufio
// reader before switching the connection to TLS.
type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (b *bufferedConn) Read(p []byte) (int, error) { return b.r.Read(p) }

// AuthPlugin is a pluggable MySQL authentication plugin implementation.
type AuthPlugin interface {
	Name() string
	Verify(s *Server, user string, scramble, response []byte) bool
}

var authPluginRegistry = map[string]AuthPlugin{}

// RegisterAuthPlugin registers an authentication plugin by name. Servers
// advertise mysql_native_password by default; ConfigureAuthPlugin selects
// another registered plugin.
func RegisterAuthPlugin(p AuthPlugin) {
	if p == nil || p.Name() == "" {
		return
	}
	authPluginRegistry[strings.ToLower(p.Name())] = p
}

type nativePasswordPlugin struct{}

func (nativePasswordPlugin) Name() string { return "mysql_native_password" }

func (nativePasswordPlugin) Verify(s *Server, user string, scramble, response []byte) bool {
	authUser, authPass, authEnabled := s.authConfig()
	if authEnabled {
		if (authUser == "" || emailEqualFoldish(user, authUser)) && verifyNativePassword(authPass, scramble, response) {
			return true
		}
	}
	if ok, exists := s.db.AuthenticateNativeToken(user, scramble, response); exists {
		return ok
	}
	if authEnabled {
		return false
	}
	if s.db.HasAuthzUsers() {
		// Root remains usable as a bootstrap superuser with an empty password
		// when no explicit root user entry exists.
		if strings.EqualFold(user, "root") && len(response) == 0 {
			return true
		}
		return false
	}
	return true
}

type clearPasswordPlugin struct{}

func (clearPasswordPlugin) Name() string { return "mysql_clear_password" }

func (clearPasswordPlugin) Verify(s *Server, user string, scramble, response []byte) bool {
	pass := string(bytes.TrimRight(response, "\x00"))
	if ok, exists := s.db.VerifyUserPassword(user, pass); exists {
		return ok
	}
	authUser, authPass, authEnabled := s.authConfig()
	if authEnabled {
		return (authUser == "" || emailEqualFoldish(user, authUser)) && authPass == pass
	}
	if s.db.HasAuthzUsers() {
		return false
	}
	return true
}

type cachingSHA2Plugin struct{}

func (cachingSHA2Plugin) Name() string { return "caching_sha2_password" }

func (cachingSHA2Plugin) Verify(s *Server, user string, scramble, response []byte) bool {
	authUser, authPass, authEnabled := s.authConfig()
	if authEnabled {
		if (authUser == "" || emailEqualFoldish(user, authUser)) && verifyCachingSHA2Password(authPass, scramble, response) {
			return true
		}
	}
	if ok, exists := s.db.AuthenticateCachingSHA2Token(user, scramble, response); exists {
		return ok
	}
	if authEnabled {
		return false
	}
	if s.db.HasAuthzUsers() {
		if strings.EqualFold(user, "root") && len(response) == 0 {
			return true
		}
		return false
	}
	return true
}

func normalizeX509DN(s string) string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.ToUpper(strings.Join(strings.Fields(strings.TrimSpace(p)), " "))
		if p != "" {
			out = append(out, p)
		}
	}
	// insertion sort
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return strings.Join(out, ",")
}

func x509DNMatches(required string, actual string) bool {
	req := strings.TrimSpace(required)
	act := strings.TrimSpace(actual)
	if req == "" {
		return true
	}
	if strings.EqualFold(req, act) {
		return true
	}
	return normalizeX509DN(req) == normalizeX509DN(act)
}

func (sess *session) enforceAccountTLSRequirement() error {
	if sess.db == nil {
		return nil
	}
	requireSSL, requireX509, subject, issuer, exists := sess.db.AuthUserTLSRequirement(sess.user)
	if !exists {
		return nil
	}
	if !requireSSL && !requireX509 && subject == "" && issuer == "" {
		return nil
	}
	using := "NO"
	if sess.usingPassword {
		using = "YES"
	}
	denied := fmt.Errorf("Access denied for user '%s' (using password: %s)", sess.user, using)
	if !sess.usedTLS {
		return denied
	}
	if requireX509 && sess.peerCert == nil {
		return denied
	}
	if subject != "" {
		if sess.peerCert == nil || !x509DNMatches(subject, sess.peerCert.Subject.String()) {
			return denied
		}
	}
	if issuer != "" {
		if sess.peerCert == nil || !x509DNMatches(issuer, sess.peerCert.Issuer.String()) {
			return denied
		}
	}
	return nil
}

type x509AuthPlugin struct{}

func (x509AuthPlugin) Name() string { return "x509" }

func (x509AuthPlugin) Verify(s *Server, user string, scramble, response []byte) bool {
	return false
}

func (x509AuthPlugin) VerifySession(s *Server, sess *session, user string, scramble, response []byte) bool {
	if sess == nil || !sess.usedTLS || sess.peerCert == nil {
		return false
	}
	cn := strings.TrimSpace(sess.peerCert.Subject.CommonName)
	if cn == "" || !strings.EqualFold(cn, user) {
		return false
	}
	if s.db != nil && s.db.HasAuthzUsers() && !s.db.AuthUserAvailable(user) {
		return false
	}
	return true
}

type clientAuthPlugin interface {
	ClientPluginName() string
}

// clientPluginName returns the client-side plugin name advertised for a
// server-side auth plugin. PAM/LDAP authenticate over mysql_clear_password;
// most other plugins use the same name on both sides.
func clientPluginName(serverPlugin string) string {
	serverPlugin = strings.ToLower(strings.TrimSpace(serverPlugin))
	if p, ok := authPluginRegistry[serverPlugin]; ok {
		if cp, ok2 := p.(clientAuthPlugin); ok2 {
			if n := strings.ToLower(strings.TrimSpace(cp.ClientPluginName())); n != "" {
				return n
			}
		}
	}
	return serverPlugin
}

func init() {
	RegisterAuthPlugin(nativePasswordPlugin{})
	RegisterAuthPlugin(clearPasswordPlugin{})
	RegisterAuthPlugin(cachingSHA2Plugin{})
	RegisterAuthPlugin(sha256PasswordPlugin{})
	RegisterAuthPlugin(authSocketPlugin{})
	RegisterAuthPlugin(x509AuthPlugin{})
	RegisterAuthPlugin(pamAuthPlugin{})
	RegisterAuthPlugin(ldapSimpleAuthPlugin{})
	RegisterAuthPlugin(ldapSASLAuthPlugin{})
	RegisterAuthPlugin(kerberosAuthPlugin{})
}

// ConfigureAuthPlugin selects the advertised authentication plugin. The plugin
// must have been registered with RegisterAuthPlugin (mysql_native_password and
// mysql_clear_password are built in).
func (s *Server) ConfigureAuthPlugin(name string) error {
	name = strings.ToLower(strings.TrimSpace(name))
	if _, ok := authPluginRegistry[name]; !ok {
		return fmt.Errorf("unknown auth plugin %q", name)
	}
	s.mu.Lock()
	s.authPluginName = name
	s.mu.Unlock()
	return nil
}

func (s *Server) authPlugin() AuthPlugin {
	s.mu.Lock()
	name := s.authPluginName
	s.mu.Unlock()
	if p, ok := authPluginRegistry[strings.ToLower(name)]; ok {
		return p
	}
	return authPluginRegistry["mysql_native_password"]
}

func (s *Server) verifyAuth(sess *session, user string, scramble, response []byte, pluginName string) bool {
	name := strings.ToLower(strings.TrimSpace(pluginName))
	if p, ok := authPluginRegistry[name]; ok {
		if sp, ok2 := p.(sessionAuthPlugin); ok2 && sess != nil {
			return sp.VerifySession(s, sess, user, scramble, response)
		}
		return p.Verify(s, user, scramble, response)
	}
	return s.authPlugin().Verify(s, user, scramble, response)
}

// ---- full interactive auth flows (RSA public key + secure transport) ----

type serverAuthRSA struct {
	once sync.Once
	key  *rsa.PrivateKey
	pem  []byte
	err  error
}

func (s *Server) rsaKeys() (*rsa.PrivateKey, []byte, error) {
	s.authRSA.once.Do(func() {
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			s.authRSA.err = err
			return
		}
		der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
		if err != nil {
			s.authRSA.err = err
			return
		}
		s.authRSA.key = key
		s.authRSA.pem = pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
	})
	return s.authRSA.key, s.authRSA.pem, s.authRSA.err
}

func (s *Server) decryptAuthPassword(enc, scramble []byte) (string, error) {
	key, _, err := s.rsaKeys()
	if err != nil {
		return "", err
	}
	if len(enc) != key.Size() {
		return "", fmt.Errorf("invalid encrypted auth payload length %d", len(enc))
	}
	plain, err := rsa.DecryptOAEP(sha1.New(), rand.Reader, key, enc, nil)
	if err != nil {
		plain, err = rsa.DecryptPKCS1v15(rand.Reader, key, enc)
		if err != nil {
			return "", err
		}
	}
	for i := range plain {
		plain[i] ^= scramble[i%len(scramble)]
	}
	return strings.TrimRight(string(plain), "\x00"), nil
}

func (s *Server) cachingUserSeen(user string) bool {
	s.cachingMu.Lock()
	defer s.cachingMu.Unlock()
	return s.cachingSeen[strings.ToLower(user)]
}

func (s *Server) markCachingUserSeen(user string) {
	s.cachingMu.Lock()
	if s.cachingSeen == nil {
		s.cachingSeen = map[string]bool{}
	}
	s.cachingSeen[strings.ToLower(user)] = true
	s.cachingMu.Unlock()
}

type authOutcome struct {
	ok            bool
	fastCaching   bool
	usingPassword bool
}

func (sess *session) authWrite(seq *byte, payload []byte) error {
	if err := sess.pc.writePacket(*seq, payload); err != nil {
		return err
	}
	*seq = *seq + 1
	return sess.pc.flush()
}

func (sess *session) authRead(seq *byte) ([]byte, error) {
	cseq, payload, err := sess.pc.readPacket()
	if err != nil {
		return nil, err
	}
	*seq = cseq + 1
	return payload, nil
}

func (sess *session) verifyPlainPasswordCandidate(user, candidate string) bool {
	s := sess.srv
	authUser, authPass, authEnabled := s.authConfig()
	if authEnabled {
		if authUser == "" || emailEqualFoldish(user, authUser) {
			if candidate == authPass {
				return true
			}
			if !s.db.HasAuthzUsers() {
				return false
			}
		}
	}
	if ok, exists := s.db.VerifyUserPlainPassword(user, candidate); exists {
		return ok
	}
	if authEnabled {
		return false
	}
	if s.db.HasAuthzUsers() {
		return strings.EqualFold(user, "root") && candidate == ""
	}
	return true
}

func (sess *session) verifyCachingFast(user string, scramble, response []byte) (ok, denyDirect, dbUser bool) {
	s := sess.srv
	authUser, authPass, authEnabled := s.authConfig()
	cliMatch := authEnabled && (authUser == "" || emailEqualFoldish(user, authUser))
	_, dbUser = s.db.AuthUserPlugin(user)
	if cliMatch {
		if verifyCachingSHA2Password(authPass, scramble, response) {
			return true, false, dbUser
		}
		if !dbUser {
			return false, true, false
		}
		// configured password mismatch but DB user exists: allow full auth
		// against the DB verifier.
		return false, false, true
	}
	if dbUser {
		if s.cachingUserSeen(user) {
			if ok, _ := s.db.AuthenticateCachingSHA2Token(user, scramble, response); ok {
				return true, false, true
			}
		}
		return false, false, true
	}
	if authEnabled {
		return false, true, false
	}
	if s.db.HasAuthzUsers() {
		if strings.EqualFold(user, "root") && len(response) == 0 {
			return true, false, false
		}
		return false, true, false
	}
	return true, false, false
}

func (sess *session) authCaching(scramble, response []byte, secure bool, seq *byte) (authOutcome, error) {
	user := sess.user
	ok, deny, dbUser := sess.verifyCachingFast(user, scramble, response)
	if ok {
		return authOutcome{ok: true, fastCaching: true, usingPassword: len(response) > 0}, nil
	}
	if deny {
		return authOutcome{ok: false, usingPassword: len(response) > 0}, nil
	}
	if err := sess.authWrite(seq, []byte{0x01, 0x04}); err != nil {
		return authOutcome{}, err
	}
	pkt, err := sess.authRead(seq)
	if err != nil {
		return authOutcome{}, err
	}
	var pass string
	if secure {
		pass = strings.TrimRight(string(pkt), "\x00")
	} else {
		if len(pkt) == 1 && pkt[0] == 0x02 {
			_, pub, kerr := sess.srv.rsaKeys()
			if kerr != nil {
				return authOutcome{}, kerr
			}
			msg := append([]byte{0x01}, pub...)
			if err := sess.authWrite(seq, msg); err != nil {
				return authOutcome{}, err
			}
			enc, rerr := sess.authRead(seq)
			if rerr != nil {
				return authOutcome{}, rerr
			}
			pkt = enc
		}
		plain, derr := sess.srv.decryptAuthPassword(pkt, scramble)
		if derr != nil {
			return authOutcome{ok: false, usingPassword: true}, nil
		}
		pass = plain
	}
	ok = sess.verifyPlainPasswordCandidate(user, pass)
	if ok && dbUser {
		sess.srv.markCachingUserSeen(user)
	}
	return authOutcome{ok: ok, fastCaching: false, usingPassword: true}, nil
}

func (sess *session) authSHA256(scramble, response []byte, secure bool, seq *byte) (authOutcome, error) {
	user := sess.user
	if secure {
		pass := strings.TrimRight(string(response), "\x00")
		ok := sess.verifyPlainPasswordCandidate(user, pass)
		return authOutcome{ok: ok, usingPassword: pass != ""}, nil
	}
	enc := response
	if len(response) == 1 && response[0] == 0 {
		ok := sess.verifyPlainPasswordCandidate(user, "")
		return authOutcome{ok: ok, usingPassword: false}, nil
	}
	if (len(response) == 1 && response[0] == 1) || len(response) == 0 {
		_, pub, err := sess.srv.rsaKeys()
		if err != nil {
			return authOutcome{}, err
		}
		msg := append([]byte{0x01}, pub...)
		if err := sess.authWrite(seq, msg); err != nil {
			return authOutcome{}, err
		}
		pkt, rerr := sess.authRead(seq)
		if rerr != nil {
			return authOutcome{}, rerr
		}
		enc = pkt
	}
	pass, err := sess.srv.decryptAuthPassword(enc, scramble)
	if err != nil {
		return authOutcome{ok: false, usingPassword: true}, nil
	}
	ok := sess.verifyPlainPasswordCandidate(user, pass)
	return authOutcome{ok: ok, usingPassword: true}, nil
}

type sessionAuthPlugin interface {
	VerifySession(s *Server, sess *session, user string, scramble, response []byte) bool
}

func (sess *session) authenticatePlugin(plugin string, scramble, response []byte, secure bool, seq *byte) (authOutcome, error) {
	name := strings.ToLower(strings.TrimSpace(plugin))
	p := authPluginRegistry[name]
	if p == nil {
		return authOutcome{ok: sess.srv.verifyAuth(sess, sess.user, scramble, response, plugin), usingPassword: len(response) > 0}, nil
	}
	switch name {
	case "caching_sha2_password":
		return sess.authCaching(scramble, response, secure, seq)
	case "sha256_password":
		return sess.authSHA256(scramble, response, secure, seq)
	case "auth_socket", "x509":
		if sp, ok := p.(sessionAuthPlugin); ok {
			return authOutcome{ok: sp.VerifySession(sess.srv, sess, sess.user, scramble, response)}, nil
		}
	}
	return authOutcome{ok: p.Verify(sess.srv, sess.user, scramble, response), usingPassword: len(response) > 0}, nil
}

type sha256PasswordPlugin struct{}

func (sha256PasswordPlugin) Name() string { return "sha256_password" }

func (sha256PasswordPlugin) Verify(s *Server, user string, scramble, response []byte) bool {
	pass := strings.TrimRight(string(response), "\x00")
	authUser, authPass, authEnabled := s.authConfig()
	if authEnabled && (authUser == "" || emailEqualFoldish(user, authUser)) && pass == authPass {
		return true
	}
	if ok, exists := s.db.VerifyUserPlainPassword(user, pass); exists {
		return ok
	}
	if authEnabled {
		return false
	}
	if s.db.HasAuthzUsers() {
		return strings.EqualFold(user, "root") && pass == ""
	}
	return true
}

type authSocketPlugin struct{}

func (authSocketPlugin) Name() string { return "auth_socket" }

func (authSocketPlugin) Verify(s *Server, user string, scramble, response []byte) bool {
	authUser, _, authEnabled := s.authConfig()
	if authEnabled && (authUser == "" || emailEqualFoldish(user, authUser)) {
		return true
	}
	if s.db.AuthUserAvailable(user) {
		return true
	}
	if authEnabled {
		return false
	}
	if s.db.HasAuthzUsers() {
		return strings.EqualFold(user, "root")
	}
	return true
}

func (authSocketPlugin) VerifySession(s *Server, sess *session, user string, scramble, response []byte) bool {
	if sess != nil && sess.pc != nil && sess.pc.conn != nil {
		if ra := sess.pc.conn.RemoteAddr(); ra != nil {
			if tcp, ok := ra.(*net.TCPAddr); ok && !tcp.IP.IsLoopback() {
				return false
			}
		}
	}
	return authSocketPlugin{}.Verify(s, user, scramble, response)
}
