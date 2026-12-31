package security

// Searchable encryption: query encrypted data without decrypting it on the server.
//
// Techniques:
//   - Deterministic encryption (SIV-like: HMAC-derived nonce) for equality
//     lookups: same plaintext -> same ciphertext; the index stores the ciphertext
//     token; the server can match equality but learns equality patterns
//   - Order-preserving encryption (OPE) or order-revealing encoding (ORE) for
//     range queries: ciphertext preserves plaintext order; use bucketed /
//     precision-limited OPE to reduce leakage
//   - Optional: equality + range via an encrypted index tree with blinded keys
//
// Tradeoffs must be documented (leakage profiles). Combine with standard at-rest
// encryption for non-indexed fields.
//
// TODO(M12): implement with crypto/aes + crypto/hmac (HKDF for key derivation);
// tests: equality/range queries on an encrypted field return the same result
// set as plaintext (for the supported query set); index entries carry algorithm/
// key-version tags for key rotation.

// EncryptedFieldQuery describes a query on an encrypted field.
type EncryptedFieldQuery struct {
	Kind string // "eq" | "range"
	Eq   []byte
	Lo   []byte
	Hi   []byte
}

// EncryptDeterministic produces an equality-searchable token (HMAC-derived nonce
// + AES-GCM or SIV construction).
func EncryptDeterministic(key [32]byte, plaintext []byte) ([]byte, error) {
	panic("TODO(M12): deterministic encryption token")
}

// EncryptOrderPreserving produces a bucketed order-preserving ciphertext.
func EncryptOrderPreserving(key [32]byte, plaintext []byte) ([]byte, error) {
	panic("TODO(M12): order-preserving encryption (bucketed OPE)")
}
