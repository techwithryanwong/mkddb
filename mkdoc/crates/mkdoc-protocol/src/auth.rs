//! Authentication: SCRAM-SHA-256 (RFC 5802/7677) for Mongo wire; x.509 client
//! certificates; PLAIN (for local/trusted setups).
//!
//! TODO(M5) SCRAM-SHA-256:
//! - client-first: n,,n=user,r=clientNonce  (SASLprep username)
//! - server-first: r=clientNonce+serverNonce,s=salt(base64),i=iterations
//! - client-final: c=biws,r=...,p=proof
//! - server-final: v=serverSignature
//! - Store: salt + iterations (default 15000 for SCRAM-SHA-256) + StoredKey/
//!   ServerKey (PBKDF2-HMAC-SHA256); secrets in a users collection with
//!   credentials encrypted at rest (see mkdoc-security).
//! - Channel binding (SCRAM-SHA-256-PLUS) later.
//!
//! TODO(M5) x.509: verify client cert chain, map subject DN to user.
//! TODO: auth plugin registry, mechanism negotiation via `saslSupportedMechs`.

use mkdoc_core::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mechanism {
    ScramSha256,
    Plain,
    X509,
}

pub struct ScramServer;

impl ScramServer {
    /// TODO(M5): process a `saslStart` payload, return server response + state.
    pub fn start(_mechanism: Mechanism, _payload: &[u8]) -> Result<Vec<u8>> {
        todo!("M5: SASL start")
    }

    /// TODO(M5): process `saslContinue`, verify proof, return final server message.
    pub fn continue_sasl(_payload: &[u8]) -> Result<Vec<u8>> {
        todo!("M5: SASL continue")
    }
}
