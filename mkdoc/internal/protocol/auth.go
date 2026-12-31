package protocol

// Authentication: SCRAM-SHA-256 (RFC 5802/7677) for Mongo wire; x.509 client
// certificates; PLAIN (for local/trusted setups).
//
// TODO(M5) SCRAM-SHA-256:
//   - client-first: n,,n=user,r=clientNonce (SASLprep username)
//   - server-first: r=clientNonce+serverNonce,s=salt(base64),i=iterations
//   - client-final: c=biws,r=...,p=proof
//   - server-final: v=serverSignature
//   - store: salt + iterations (default 15000) + StoredKey/ServerKey
//     (PBKDF2-HMAC-SHA256); secrets in the users collection with credentials
//     encrypted at rest (internal/security)
//   - channel binding (SCRAM-SHA-256-PLUS) later
//
// TODO(M5) x.509: verify the client cert chain, map subject DN to a user.
// TODO: auth plugin registry, mechanism negotiation via `saslSupportedMechs`.

// Mechanism is a SASL authentication mechanism.
type Mechanism uint8

const (
	MechScramSHA256 Mechanism = iota
	MechPlain
	MechX509
)

// ScramServer is one SCRAM handshake state.
// TODO(M5): include server nonce, salt, iteration count, stored keys, step.
type ScramServer struct{}

// Start processes a saslStart payload and returns the server response + state.
func (s *ScramServer) Start(mechanism Mechanism, payload []byte) ([]byte, error) {
	panic("TODO(M5): SASL start")
}

// ContinueSASL processes saslContinue, verifies the proof, and returns the final
// server message.
func (s *ScramServer) ContinueSASL(payload []byte) ([]byte, error) {
	panic("TODO(M5): SASL continue")
}
