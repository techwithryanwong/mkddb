package security

// Authentication primitives: users, password hashing (Argon2id for new creds;
// SCRAM-SHA-256 stored keys for Mongo-wire auth), API keys, session tokens.
//
// Sequencing: a MINIMAL credential store + createUser/dropUser/usersInfo +
// SCRAM-SHA-256 is required in M5 (the Mongo wire cannot authenticate without
// it). Full RBAC/ABAC, roles, document-level policies, audit, and encryption are
// M12. Secure defaults (see docs/SECURITY.md): bind 127.0.0.1 by default;
// non-loopback listeners refuse to start without auth + TLS configured.
//
// TODO(M5): minimal user store + SCRAM credentials persisted (authz.json or
// system users collection), password never logged.
// TODO(M12):
//   - users collection: {_id, mechanisms: {SCRAM-SHA-256: {salt, iterations,
//     storedKey, serverKey}}, roles: [...], customData}
//   - createUser/updateUser/dropUser/usersInfo admin commands
//   - passwords never logged; Argon2id for internal storage of non-wire secrets;
//     API keys stored hashed (SHA-256) + prefix for lookup
//   - session tokens: random 256-bit, hashed at rest, expiry, revocation
//   - brute-force protection: per-user/IP throttling, lockout backoff

// Credential identifies a user to authenticate.
type Credential struct {
	Username string
	Source   string
}

// AuthService verifies credentials.
type AuthService struct{}

// Authenticate verifies credentials for a mechanism and returns a Principal.
func (s *AuthService) Authenticate(cred Credential, secret []byte) (Principal, error) {
	panic("TODO(M12): authenticate")
}
