//! Authentication primitives: users, password hashing (Argon2id for new creds;
//! SCRAM-SHA-256 stored keys for Mongo-wire auth), API keys, session tokens.
//!
//! TODO(M12):
//! - users collection: `{ _id, mechanisms: { SCRAM-SHA-256: { salt, iterations,
//!   storedKey, serverKey } }, roles: [...], customData }`
//! - `createUser`/`updateUser`/`dropUser`/`usersInfo` (admin commands)
//! - password never logged; Argon2id for internal storage of non-wire secrets;
//!   API keys stored hashed (SHA-256) + prefix for lookup
//! - session tokens: random 256-bit, hashed at rest, expiry, revocation
//! - brute-force protection: per-user/IP throttling, lockout backoff

use mkdoc_core::Result;

#[derive(Debug, Clone)]
pub struct Credential {
    pub username: String,
    pub source: String,
}

pub struct AuthService;

impl AuthService {
    /// TODO(M12): verify credentials for a mechanism; returns principal or error.
    pub fn authenticate(_cred: &Credential, _secret: &[u8]) -> Result<crate::authz::Principal> {
        todo!("M12: authenticate")
    }
}
