package protocol

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/x509"
	"encoding/base64"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"golang.org/x/text/unicode/norm"
)

// Authentication: SCRAM-SHA-256 (RFC 5802/7677) for Mongo wire; x.509 client
// certificates; PLAIN (for local/trusted setups).
//
// SCRAM-SHA-256 flow:
//
//	client-first:  n,,n=user,r=clientNonce   (GS2 header + bare message)
//	server-first:  r=clientNonce+serverNonce,s=salt(base64),i=iterations
//	client-final:  c=biws,r=...,p=proof
//	server-final:  v=serverSignature
//
// Stored verifier: salt + iterations (default 15000) + StoredKey/ServerKey
// (PBKDF2-HMAC-SHA256). Lookup goes through the SCRAMLookup callback defined
// here (adapting internal/security.UserStore) so protocol does not import
// security. Channel binding (SCRAM-SHA-256-PLUS) is not supported and "-PLUS"
// mechanisms return a clear error. Error messages never include secrets.

// Mechanism is a SASL authentication mechanism.
type Mechanism uint8

const (
	MechScramSHA256 Mechanism = iota
	MechPlain
	MechX509
)

// MechanismName returns the Mongo/SASL name of the mechanism.
func (m Mechanism) String() string {
	switch m {
	case MechScramSHA256:
		return "SCRAM-SHA-256"
	case MechPlain:
		return "PLAIN"
	case MechX509:
		return "MONGODB-X509"
	default:
		return "UNKNOWN"
	}
}

// MechanismName is an alias for String.
func (m Mechanism) MechanismName() string { return m.String() }

// ParseMechanism parses a Mongo authentication mechanism name. Channel binding
// mechanisms (-PLUS) are explicitly rejected as unsupported.
func ParseMechanism(name string) (Mechanism, error) {
	switch name {
	case "SCRAM-SHA-256":
		return MechScramSHA256, nil
	case "PLAIN":
		return MechPlain, nil
	case "MONGODB-X509":
		return MechX509, nil
	case "SCRAM-SHA-256-PLUS":
		return 0, core.Newf(core.KindUnsupported, "SCRAM-SHA-256-PLUS channel binding is not supported")
	default:
		if strings.HasSuffix(name, "-PLUS") {
			return 0, core.Newf(core.KindUnsupported, "channel binding mechanism %q is not supported", name)
		}
		return 0, core.Newf(core.KindValidation, "unsupported authentication mechanism %q", name)
	}
}

// NeedsChannelBinding reports whether the mechanism name requests channel binding.
func NeedsChannelBinding(name string) bool {
	return strings.HasSuffix(name, "-PLUS")
}

// SCRAMCredential holds the stored SCRAM-SHA-256 verifier material for a user.
type SCRAMCredential struct {
	Salt       []byte
	Iterations int
	StoredKey  []byte
	ServerKey  []byte
}

// SCRAMLookup resolves a username/source to its stored SCRAM credential.
// Returning ok=false means the user does not exist. It is defined here (rather
// than importing internal/security) to avoid an import cycle.
type SCRAMLookup func(username, source string) (SCRAMCredential, bool, error)

const (
	defaultSCRAMSource      = "admin"
	maxSCRAMIterations      = 10_000_000
	maxSCRAMFieldLength     = 1024
	defaultServerNonceBytes = 18
)

// authFailed returns a uniform authentication failure without secret material.
func authFailed() error {
	return core.Newf(core.KindValidation, "Authentication failed")
}

// ScramServer is one SCRAM-SHA-256 handshake state.
type ScramServer struct {
	// Lookup resolves credentials; must be set before Start.
	Lookup SCRAMLookup
	// BeginAttempt optionally reserves a throttled attempt before lookup.
	// An auth service can provide this callback with the connection's source IP.
	BeginAttempt func(username, source string) (func(bool), error) // Source is the authentication database/source (default "admin").
	Source       string
	// ServerNonceFunc, when set, generates the server nonce (tests use a fixed
	// value to reproduce RFC vectors). Default is 18 random bytes base64-encoded.
	ServerNonceFunc func() (string, error)

	started         bool
	awaitingFinal   bool
	authenticated   bool
	failed          bool
	username        string
	userSource      string
	gs2Header       string
	clientFirstBare string
	serverFirst     string
	combinedNonce   string
	cred            SCRAMCredential
	finishAttempt   func(bool)
}

// NewScramServer creates a SCRAM server using lookup and the default admin source.
func NewScramServer(lookup SCRAMLookup) *ScramServer {
	return &ScramServer{Lookup: lookup}
}

// NewScramServerForSource creates a SCRAM server resolving users from source.
func NewScramServerForSource(lookup SCRAMLookup, source string) *ScramServer {
	return &ScramServer{Lookup: lookup, Source: source}
}

// Start processes a saslStart payload and returns the server-first message.
func (s *ScramServer) Start(mechanism Mechanism, payload []byte) (_ []byte, resultErr error) {
	if s == nil {
		return nil, authFailed()
	}
	if mechanism != MechScramSHA256 {
		return nil, core.Newf(core.KindUnsupported, "mechanism %s cannot start a SCRAM conversation", mechanism)
	}
	if s.started {
		return nil, core.Newf(core.KindValidation, "SCRAM conversation already started")
	}
	s.started = true
	if s.Lookup == nil {
		s.failed = true
		return nil, core.Newf(core.KindInternal, "SCRAM credential lookup is not configured")
	}
	if len(payload) == 0 || len(payload) > maxSCRAMFieldLength*4 {
		s.failed = true
		return nil, authFailed()
	}
	// Parse GS2 header: <cbind-flag>[,<authzid>],<bare-message>
	firstComma := strings.IndexByte(string(payload), ',')
	if firstComma < 0 {
		s.failed = true
		return nil, authFailed()
	}
	secondRel := strings.IndexByte(string(payload[firstComma+1:]), ',')
	if secondRel < 0 {
		s.failed = true
		return nil, authFailed()
	}
	secondComma := firstComma + 1 + secondRel
	cbind := string(payload[:firstComma])
	authzid := string(payload[firstComma+1 : secondComma])
	if strings.HasPrefix(cbind, "p=") || cbind == "p" {
		s.failed = true
		return nil, core.Newf(core.KindUnsupported, "SCRAM channel binding is not supported")
	}
	if cbind != "n" && cbind != "y" {
		s.failed = true
		return nil, authFailed()
	}
	if authzid != "" {
		// GS2 authzid must be empty for Mongo SCRAM; reject to avoid ambiguity.
		s.failed = true
		return nil, authFailed()
	}
	s.gs2Header = string(payload[:secondComma+1])
	bare := string(payload[secondComma+1:])
	if len(bare) == 0 || len(bare) > maxSCRAMFieldLength {
		s.failed = true
		return nil, authFailed()
	}
	attrs, err := parseSCRAMAttrs(bare)
	if err != nil {
		s.failed = true
		return nil, authFailed()
	}
	rawUser, ok := attrs["n"]
	if !ok || rawUser == "" {
		s.failed = true
		return nil, authFailed()
	}
	clientNonce, ok := attrs["r"]
	if !ok || !validNonce(clientNonce) {
		s.failed = true
		return nil, authFailed()
	}
	for k := range attrs {
		if k != "n" && k != "r" {
			s.failed = true
			return nil, authFailed()
		}
	}
	username, err := unescapeSCRAMUsername(rawUser)
	if err != nil {
		s.failed = true
		return nil, authFailed()
	}
	prepped, err := saslprep(username)
	if err != nil || prepped == "" {
		s.failed = true
		return nil, authFailed()
	}
	username = prepped
	source := s.Source
	if source == "" {
		source = defaultSCRAMSource
	}
	if s.BeginAttempt != nil {
		finish, err := s.BeginAttempt(username, source)
		if err != nil {
			s.failed = true
			return nil, err
		}
		s.finishAttempt = finish
		defer func() {
			if resultErr != nil {
				s.completeAttempt(false)
			}
		}()
	}
	cred, found, lerr := s.Lookup(username, source)
	if lerr != nil {
		s.failed = true
		return nil, core.Wrap(core.KindInternal, lerr, "SCRAM credential lookup failed")
	}
	if !found {
		s.failed = true
		return nil, authFailed()
	}
	if len(cred.Salt) == 0 || cred.Iterations <= 0 || cred.Iterations > maxSCRAMIterations ||
		len(cred.StoredKey) != sha256.Size || len(cred.ServerKey) != sha256.Size {
		s.failed = true
		return nil, core.Newf(core.KindValidation, "invalid SCRAM credential for user")
	}
	serverNonce, err := s.makeServerNonce()
	if err != nil {
		s.failed = true
		return nil, core.Wrap(core.KindInternal, err, "generate SCRAM server nonce")
	}
	if serverNonce == "" || !validNonce(serverNonce) {
		s.failed = true
		return nil, core.Newf(core.KindInternal, "generated SCRAM server nonce is invalid")
	}
	s.username = username
	s.userSource = source
	s.clientFirstBare = bare
	s.combinedNonce = clientNonce + serverNonce
	s.cred = SCRAMCredential{
		Salt:       append([]byte(nil), cred.Salt...),
		Iterations: cred.Iterations,
		StoredKey:  append([]byte(nil), cred.StoredKey...),
		ServerKey:  append([]byte(nil), cred.ServerKey...),
	}
	s.serverFirst = "r=" + s.combinedNonce + ",s=" + base64.StdEncoding.EncodeToString(s.cred.Salt) + ",i=" + strconv.Itoa(s.cred.Iterations)
	s.awaitingFinal = true
	return []byte(s.serverFirst), nil
}

func (s *ScramServer) makeServerNonce() (string, error) {
	if s.ServerNonceFunc != nil {
		return s.ServerNonceFunc()
	}
	buf := make([]byte, defaultServerNonceBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return base64.RawStdEncoding.EncodeToString(buf), nil
}

// ContinueSASL processes saslContinue, verifies the client proof in constant
// time, and returns the server-final message.
func (s *ScramServer) ContinueSASL(payload []byte) (_ []byte, resultErr error) {
	if s == nil {
		return nil, authFailed()
	}
	if !s.started || !s.awaitingFinal || s.failed {
		return nil, core.Newf(core.KindValidation, "SCRAM conversation is not in progress")
	}
	defer func() { s.completeAttempt(resultErr == nil) }()
	if len(payload) == 0 || len(payload) > maxSCRAMFieldLength*4 {
		s.failed = true
		return nil, authFailed()
	}
	msg := string(payload)
	// Find the proof attribute; it must be the last attribute ("...,p=...").
	proofMarker := ",p="
	idx := strings.LastIndex(msg, proofMarker)
	if idx <= 0 {
		s.failed = true
		return nil, authFailed()
	}
	withoutProof := msg[:idx]
	proofB64 := msg[idx+len(proofMarker):]
	if strings.ContainsAny(proofB64, ",") {
		s.failed = true
		return nil, authFailed()
	}
	attrs, err := parseSCRAMAttrs(withoutProof)
	if err != nil {
		s.failed = true
		return nil, authFailed()
	}
	if len(attrs) != 2 {
		s.failed = true
		return nil, authFailed()
	}
	cVal, okC := attrs["c"]
	rVal, okR := attrs["r"]
	if !okC || !okR {
		s.failed = true
		return nil, authFailed()
	}
	expectedC := base64.StdEncoding.EncodeToString([]byte(s.gs2Header))
	if subtle.ConstantTimeCompare([]byte(cVal), []byte(expectedC)) != 1 {
		s.failed = true
		return nil, authFailed()
	}
	if subtle.ConstantTimeCompare([]byte(rVal), []byte(s.combinedNonce)) != 1 {
		s.failed = true
		return nil, authFailed()
	}
	proof, err := base64.StdEncoding.DecodeString(proofB64)
	if err != nil || len(proof) != sha256.Size {
		s.failed = true
		return nil, authFailed()
	}
	authMessage := s.clientFirstBare + "," + s.serverFirst + "," + withoutProof
	clientSig := hmacSHA256Bytes(s.cred.StoredKey, []byte(authMessage))
	clientKey := make([]byte, sha256.Size)
	for i := range clientKey {
		clientKey[i] = proof[i] ^ clientSig[i]
	}
	recovered := sha256.Sum256(clientKey)
	okProof := subtle.ConstantTimeCompare(recovered[:], s.cred.StoredKey) == 1
	zeroBytes(clientKey)
	if !okProof {
		s.failed = true
		return nil, authFailed()
	}
	if s.finishAttempt != nil {
		current, ok, err := s.Lookup(s.username, s.userSource)
		if err != nil || !ok || subtle.ConstantTimeCompare(current.StoredKey, s.cred.StoredKey) != 1 {
			s.failed = true
			return nil, authFailed()
		}
	}
	serverSig := hmacSHA256Bytes(s.cred.ServerKey, []byte(authMessage))
	s.awaitingFinal = false
	s.authenticated = true
	return []byte("v=" + base64.StdEncoding.EncodeToString(serverSig)), nil
}

// Abort ends an unfinished conversation, including its audit attempt.
func (s *ScramServer) Abort() {
	if s != nil && !s.authenticated {
		s.failed = true
		s.completeAttempt(false)
	}
}
func (s *ScramServer) completeAttempt(success bool) {
	if finish := s.finishAttempt; finish != nil {
		s.finishAttempt = nil
		finish(success)
	}
}

// Done reports whether the handshake has completed successfully.
func (s *ScramServer) Done() bool {
	return s != nil && s.started && !s.awaitingFinal && s.authenticated && !s.failed
}

// Authenticated reports whether the client proof was verified.
func (s *ScramServer) Authenticated() bool { return s != nil && s.authenticated && !s.failed }

// Username returns the authenticated username (empty before proof verification).
func (s *ScramServer) Username() string {
	if s == nil || !s.authenticated {
		return ""
	}
	return s.username
}

// Source returns the authentication source/database used for the conversation.
func (s *ScramServer) SourceDB() string {
	if s == nil {
		return ""
	}
	if s.userSource != "" {
		return s.userSource
	}
	if s.Source != "" {
		return s.Source
	}
	return defaultSCRAMSource
}

func hmacSHA256Bytes(key, data []byte) []byte {
	h := hmac.New(sha256.New, key)
	h.Write(data)
	return h.Sum(nil)
}

func zeroBytes(b []byte) {
	for i := range b {
		b[i] = 0
	}
}

// parseSCRAMAttrs parses comma-separated "k=v" SCRAM attributes, rejecting
// malformed, duplicate, or empty-key entries.
func parseSCRAMAttrs(s string) (map[string]string, error) {
	out := make(map[string]string)
	if s == "" {
		return out, nil
	}
	parts := strings.Split(s, ",")
	for _, p := range parts {
		if len(p) < 2 || p[1] != '=' {
			return nil, core.Newf(core.KindValidation, "malformed SCRAM attribute")
		}
		k := p[:1]
		v := p[2:]
		if k == "" || strings.ContainsAny(k, " =,") {
			return nil, core.Newf(core.KindValidation, "malformed SCRAM attribute key")
		}
		if _, dup := out[k]; dup {
			return nil, core.Newf(core.KindValidation, "duplicate SCRAM attribute %q", k)
		}
		out[k] = v
	}
	return out, nil
}

func validNonce(nonce string) bool {
	if nonce == "" || len(nonce) > maxSCRAMFieldLength {
		return false
	}
	if !utf8.ValidString(nonce) {
		return false
	}
	for _, r := range nonce {
		if r == ',' || r < 0x21 || r > 0x7e {
			return false
		}
	}
	return true
}

func unescapeSCRAMUsername(s string) (string, error) {
	if !utf8.ValidString(s) {
		return "", core.Newf(core.KindValidation, "username is not valid UTF-8")
	}
	if len(s) > maxSCRAMFieldLength {
		return "", core.Newf(core.KindValidation, "username too long")
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '=' {
			if i+2 >= len(s) {
				return "", core.Newf(core.KindValidation, "truncated SCRAM username escape")
			}
			switch s[i+1 : i+3] {
			case "2C":
				b.WriteByte(',')
			case "3D":
				b.WriteByte('=')
			default:
				return "", core.Newf(core.KindValidation, "invalid SCRAM username escape")
			}
			i += 2
			continue
		}
		if s[i] == 0 || s[i] == ',' || s[i] == '\r' || s[i] == '\n' || s[i] == 0x7f {
			return "", core.Newf(core.KindValidation, "invalid character in SCRAM username")
		}
		b.WriteByte(s[i])
	}
	return b.String(), nil
}

func escapeSCRAMUsername(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '=':
			b.WriteString("=3D")
		case ',':
			b.WriteString("=2C")
		default:
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

// EscapeSCRAMUsername is the exported escaping helper used by client tests.
func EscapeSCRAMUsername(s string) string { return escapeSCRAMUsername(s) }

// saslprep implements the relevant RFC 4013 mapping/normalization/prohibition
// subset for SCRAM usernames/passwords (ASCII fast path).
func saslprep(s string) (string, error) {
	if !utf8.ValidString(s) {
		return "", core.Newf(core.KindValidation, "string is not valid UTF-8")
	}
	ascii := true
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			ascii = false
			break
		}
		if s[i] < 0x20 || s[i] == 0x7f {
			return "", core.Newf(core.KindValidation, "control character not allowed")
		}
	}
	if ascii {
		return s, nil
	}
	var b strings.Builder
	for _, r := range s {
		switch {
		case r == 0x00AD || r == 0x034F || r == 0x1806 || (r >= 0x180B && r <= 0x180D) ||
			(r >= 0x200B && r <= 0x200D) || r == 0x2060 || (r >= 0xFE00 && r <= 0xFE0F) || r == 0xFEFF:
			// B.1 commonly mapped to nothing.
			continue
		case unicode.Is(unicode.Zs, r) && r != ' ':
			// Non-ASCII space mapped to ASCII space (C.1.2).
			b.WriteByte(' ')
		case unicode.IsControl(r) || r >= 0xD800 && r <= 0xDFFF || (r >= 0xFDD0 && r <= 0xFDEF) ||
			(r&0xFFFF) == 0xFFFE || (r&0xFFFF) == 0xFFFF:
			return "", core.Newf(core.KindValidation, "prohibited character in SASLprep input")
		default:
			b.WriteRune(r)
		}
	}
	out := norm.NFKC.String(b.String())
	if out == "" {
		return "", core.Newf(core.KindValidation, "empty SASLprep result")
	}
	return out, nil
}

// SASLprep is the exported helper used by protocol tests and callers preparing
// SCRAM credentials.
func SASLprep(s string) (string, error) { return saslprep(s) }

// AuthTransport describes the connection security used for PLAIN admission.
type AuthTransport struct {
	TLS      bool
	Loopback bool
}

// AllowsPlain reports whether PLAIN authentication is permitted for transport
// (only over TLS or loopback).
func (t AuthTransport) AllowsPlain() bool { return t.TLS || t.Loopback }

// WebSocket/HTTP may pass explicit booleans; helper constructors:
func TLSOrLoopback(tls, loopback bool) AuthTransport {
	return AuthTransport{TLS: tls, Loopback: loopback}
}

// AuthenticatePlain verifies a SASL PLAIN payload ([authzid]\x00authcid\x00password).
// It refuses PLAIN on remote plaintext connections. Errors never contain the
// password or payload.
func AuthenticatePlain(payload []byte, transport AuthTransport, verify func(username, password string) (bool, error)) (string, error) {
	if !transport.AllowsPlain() {
		return "", core.Newf(core.KindValidation, "PLAIN authentication is only allowed over TLS or loopback")
	}
	if verify == nil {
		return "", core.Newf(core.KindInternal, "PLAIN verifier is not configured")
	}
	if len(payload) == 0 || len(payload) > maxSCRAMFieldLength*4 {
		return "", authFailed()
	}
	parts := strings.Split(string(payload), "\x00")
	if len(parts) != 3 {
		return "", authFailed()
	}
	authzid, authcid, password := parts[0], parts[1], parts[2]
	if authcid == "" || !utf8.ValidString(authcid) || !utf8.ValidString(authzid) {
		return "", authFailed()
	}
	if authzid != "" && authzid != authcid {
		return "", authFailed()
	}
	ok, err := verify(authcid, password)
	if err != nil {
		return "", core.Wrap(core.KindInternal, err, "PLAIN authentication verifier failed")
	}
	if !ok {
		return "", authFailed()
	}
	return authcid, nil
}

// PlainAuth is an alias for AuthenticatePlain.
func PlainAuth(payload []byte, transport AuthTransport, verify func(username, password string) (bool, error)) (string, error) {
	return AuthenticatePlain(payload, transport, verify)
}

// X509Mapper maps a verified client certificate to a user principal. Returning
// an error rejects authentication. Implementations inspect Subject/SAN as
// appropriate for the deployment.
type X509Mapper interface {
	MapX509(cert *x509.Certificate) (username, source string, err error)
}

// X509MapperFunc adapts a function to X509Mapper.
type X509MapperFunc func(cert *x509.Certificate) (username, source string, err error)

// MapX509 implements X509Mapper.
func (f X509MapperFunc) MapX509(cert *x509.Certificate) (string, string, error) {
	return f(cert)
}

// DefaultX509Mapper maps the certificate Common Name (or full subject if CN is
// empty) to a username in the admin source.
func DefaultX509Mapper(cert *x509.Certificate) (string, string, error) {
	if cert == nil {
		return "", "", authFailed()
	}
	username := strings.TrimSpace(cert.Subject.CommonName)
	if username == "" {
		username = strings.TrimSpace(cert.Subject.String())
	}
	if username == "" {
		return "", "", authFailed()
	}
	return username, defaultSCRAMSource, nil
}

// AuthenticateX509 maps a verified client certificate to a principal via mapper
// (or DefaultX509Mapper when mapper is nil).
func AuthenticateX509(cert *x509.Certificate, mapper X509Mapper) (username, source string, err error) {
	if cert == nil {
		return "", "", authFailed()
	}
	if mapper == nil {
		return DefaultX509Mapper(cert)
	}
	username, source, err = mapper.MapX509(cert)
	if err != nil {
		return "", "", core.Wrap(core.KindValidation, err, "X.509 authentication failed")
	}
	if username == "" {
		return "", "", authFailed()
	}
	if source == "" {
		source = defaultSCRAMSource
	}
	return username, source, nil
}

// ParseSASLUserSpec parses "db.username" (Mongo's saslSupportedMechs request
// format) into source and username. A bare username uses the admin source.
func ParseSASLUserSpec(spec string) (source, username string, err error) {
	if spec == "" || !utf8.ValidString(spec) || len(spec) > maxSCRAMFieldLength*2 {
		return "", "", core.Newf(core.KindValidation, "invalid user specification")
	}
	i := strings.IndexByte(spec, '.')
	if i < 0 {
		return defaultSCRAMSource, spec, nil
	}
	source = spec[:i]
	username = spec[i+1:]
	if source == "" || username == "" {
		return "", "", core.Newf(core.KindValidation, "invalid user specification")
	}
	return source, username, nil
}

// SASLSupportedMechs returns the mechanism names advertised for a user spec.
// PLAIN and X.509 are enabled per deployment and not advertised by default;
// SCRAM-SHA-256 is always supported.
func SASLSupportedMechs(userSpec string) ([]string, error) {
	if _, _, err := ParseSASLUserSpec(userSpec); err != nil {
		return nil, err
	}
	return []string{"SCRAM-SHA-256"}, nil
}

// SaslSupportedMechs is a compatibility alias for SASLSupportedMechs.
func SaslSupportedMechs(userSpec string) ([]string, error) {
	return SASLSupportedMechs(userSpec)
}
