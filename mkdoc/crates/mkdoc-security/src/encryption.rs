//! At-rest encryption and key management.
//!
//! Key hierarchy:
//!   master key (KMS / env / file with 0600) -> data-encryption keys (DEKs, per
//!   collection/segment, wrapped by master) -> per-page/block nonce+ciphertext
//!
//! TODO(M12):
//! - AES-256-GCM per 4 KiB page/block; random 96-bit nonce (never reuse!), tag
//!   verified on read; key id stored in page header
//! - `Kms` trait: wrap/unwrap/rotate; impls: local file KMS, AWS KMS/GCP KMS
//!   adapters (feature-gated), env-based for tests
//! - key rotation: rewrap DEKs, background re-encrypt of data with crash-safe
//!   progress tracking; read old keys until complete
//! - WAL encryption too (records encrypted with same scheme)
//! - backup encryption; secure erase on drop (zeroization)

use mkdoc_core::Result;

pub trait Kms: Send + Sync {
    fn wrap(&self, plaintext_key: &[u8; 32]) -> Result<Vec<u8>>;
    fn unwrap(&self, wrapped: &[u8]) -> Result<[u8; 32]>;
}

pub struct LocalKms {
    pub master_key: [u8; 32],
}

impl Kms for LocalKms {
    fn wrap(&self, _plaintext_key: &[u8; 32]) -> Result<Vec<u8>> {
        todo!("M12: wrap DEK with master key")
    }
    fn unwrap(&self, _wrapped: &[u8]) -> Result<[u8; 32]> {
        todo!("M12: unwrap DEK")
    }
}
