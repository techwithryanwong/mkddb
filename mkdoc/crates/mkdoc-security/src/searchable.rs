//! Searchable encryption: query encrypted data without decrypting it on the server.
//!
//! Techniques:
//! - Deterministic encryption (SIV-like: HMAC-derived nonce) for equality
//!   lookups: same plaintext -> same ciphertext; index stores ciphertext token;
//!   server can match equality but learns equality patterns
//! - Order-preserving encryption (OPE) or order-revealing encoding (ORE) for
//!   range queries: ciphertext preserves plaintext order; use with bucketed /
//!   precision-limited OPE to reduce leakage
//! - Optional: equality + range via encrypted index tree with blinded keys
//!
//! Tradeoffs must be documented (leakage profiles). Combine with standard
//! at-rest encryption for non-indexed fields.
//!
//! TODO(M12): implement ops with a clear leakage note; tests: equality/range
//! queries on encrypted field return the same result set as plaintext (for the
//! supported query set); index entries carry algorithm/key-version tags for
//! key rotation.

use mkdoc_core::Result;

pub enum EncryptedFieldQuery {
    Eq(Vec<u8>),
    Range { lo: Vec<u8>, hi: Vec<u8> },
}

pub fn encrypt_deterministic(_key: &[u8; 32], _plaintext: &[u8]) -> Result<Vec<u8>> {
    todo!("M12: deterministic encryption token")
}

pub fn encrypt_order_preserving(_key: &[u8; 32], _plaintext: &[u8]) -> Result<Vec<u8>> {
    todo!("M12: order-preserving encryption (bucketed OPE)")
}
