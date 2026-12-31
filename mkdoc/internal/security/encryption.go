package security

// At-rest encryption and key management.
//
// Key hierarchy:
//
//	master key (KMS / env / file with 0600) -> data-encryption keys (DEKs, per
//	collection/segment, wrapped by master) -> per-page/block nonce+ciphertext
//
// TODO(M12):
//   - AES-256-GCM per 4 KiB page/block; random 96-bit nonce (never reuse!), tag
//     verified on read; key id stored in the page header
//   - KMS interface: wrap/unwrap/rotate; impls: local file KMS, AWS KMS/GCP KMS
//     adapters (build-tagged), env-based for tests
//   - key rotation: rewrap DEKs, background re-encrypt of data with crash-safe
//     progress tracking; read old keys until complete
//   - WAL encryption too (records encrypted with the same scheme)
//   - backup encryption; secure erase on drop (zeroization)

// KMS wraps and unwraps data encryption keys.
type KMS interface {
	Wrap(plaintextKey [32]byte) ([]byte, error)
	Unwrap(wrapped []byte) ([32]byte, error)
}

// LocalKMS wraps DEKs with a local master key (tests / single-node).
type LocalKMS struct {
	MasterKey [32]byte
}

func (l *LocalKMS) Wrap(plaintextKey [32]byte) ([]byte, error) { panic("TODO(M12): wrap DEK") }
func (l *LocalKMS) Unwrap(wrapped []byte) ([32]byte, error)    { panic("TODO(M12): unwrap DEK") }
