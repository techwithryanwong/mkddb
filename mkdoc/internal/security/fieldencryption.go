package security

// Client-side field-level encryption (CSFLE-like) support metadata + server
// enforcement hooks.
//
// Model:
//   - Encrypted fields are marked in the collection schema (encryptMetadata:
//     key id, algorithm, deterministic vs randomized)
//   - Client SDKs encrypt/decrypt; the server stores ciphertext and cannot read
//     randomized fields; deterministic encrypted fields can be indexed for
//     equality (see searchable.go)
//   - The server validates schema + key ids; stores data key metadata (encrypted
//     DEK per data key, wrapped by the user master key)
//
// TODO(M12): schema metadata + key vault collections (`encryption.__keyVault`),
// validation hooks, SDK helpers (Go/TS/Python).

// EncryptedFieldSpec describes one encrypted field.
type EncryptedFieldSpec struct {
	KeyID         string
	Algorithm     string
	Deterministic bool
}
