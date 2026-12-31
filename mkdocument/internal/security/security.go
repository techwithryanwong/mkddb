// Package security provides:
//
//   - tls.go: TLS 1.3 listeners, mTLS, certificate rotation (crypto/tls)
//   - encryption.go: at-rest encryption (AES-256-GCM per page/block) with key
//     hierarchy + KMS adapter + rotation (crypto/aes + cipher.NewGCM)
//   - fieldencryption.go: client-side field-level encryption metadata (CSFLE-like)
//   - searchable.go: searchable encryption — deterministic encryption for equality
//     and order-preserving encryption for range queries on encrypted fields, with
//     encrypted index keys
//   - auth.go: user credentials, password hashing (Argon2id), MFA hooks, API
//     keys, session tokens (golang.org/x/crypto/argon2, crypto/rand)
//   - authz.go: RBAC + ABAC, document-level security policies (compiled to
//     filters), per-tenant isolation
//   - audit.go: tamper-evident audit log (hash chain) of auth/DDL/DML/admin events
//   - ratelimit.go: rate limiting, IP allowlists, query cost limits, per-tenant
//     resource governance + admission control
//
// Planned deps: crypto/tls, crypto/aes, crypto/cipher, crypto/sha256, crypto/hmac,
// crypto/rand, golang.org/x/crypto/argon2, golang.org/x/crypto/hkdf.
package security
