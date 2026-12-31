package security

// Searchable encryption: query encrypted data without decrypting it on the server.
//
// Techniques (and their leakage — documented in docs/SECURITY.md):
//   - Deterministic equality tokens: use a misuse-resistant SIV construction
//     (AES-SIV / RFC 5297, or HMAC-SHA256-derived synthetic IV + AES-CTR) rather
//     than plain deterministic AES-GCM. Same plaintext -> same token; the server
//     can match equality but learns equality patterns (frequency analysis).
//   - Range queries: bucketed order-preserving encoding (fixed-precision OPE
//     over buckets, or an order-revealing encoding). Leaks approximate order and
//     bucket membership; add random padding/optional false-positive buckets.
//   - Never market this as "fully secure computation": it is application-level
//     searchable encryption with an explicit leakage profile. For the strongest
//     privacy use client-side randomized encryption + client-side filtering, and
//     combine with standard at-rest encryption for non-indexed fields.
//   - Key rotation: index entries carry algorithm + key-version tags; rotation
//     rewrites tokens in the background.
//
// TODO(M12): implement AES-SIV (or HMAC-SHA256 SIV + AES-CTR) with crypto/aes +
// crypto/hmac + HKDF key derivation; tests: equality/range queries on an
// encrypted field return the same result set as plaintext (for the supported
// query set) and do not leak plaintext in index bytes.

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
