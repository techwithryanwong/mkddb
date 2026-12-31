//! Client-side field-level encryption (CSFLE-like) support metadata + server
//! enforcement hooks.
//!
//! Model:
//! - Encrypted fields marked in collection schema (encryptMetadata: key id,
//!   algorithm, deterministic vs randomized)
//! - Client SDKs encrypt/decrypt; server stores ciphertext and cannot read
//!   randomized fields; deterministic encrypted fields can be indexed for
//!   equality (see `searchable`)
//! - Server validates schema + key ids; stores data key metadata (encrypted DEK
//!   per data key, wrapped by user master key)
//!
//! TODO(M12): schema metadata + key vault collections (`encryption.__keyVault`),
//! validation hooks, SDK helpers (Rust/TS/Python).
