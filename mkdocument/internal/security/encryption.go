package security

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// At-rest encryption and key management (task M12-02).
//
// Key hierarchy:
//
//	master key (KMS / env / file with 0600) -> data-encryption keys (DEKs, per
//	collection/segment, wrapped by master) -> AES-256-GCM per 4 KiB block
//
// Ciphertext block format:
//
//	magic "MKD1" (4) | keyID (u32 LE) | nonce (12) | ciphertext || GCM tag (16)
//
// The magic+keyID header is authenticated as AES-GCM additional data. A fresh
// random 96-bit nonce is generated for every encryption; reads look up the key
// id so rotated-away keys remain readable until old ciphertext is re-encrypted.

const (
	EncryptionPageSize   = 4096
	NonceSize            = 12
	GCMTagSize           = 16
	DEKSize              = 32
	encryptionHeaderSize = 4 + 4 + NonceSize
	encryptionMagic      = "MKD1"
	MaxEncryptedBlock    = 64 * 1024 * 1024
)

// KMS wraps and unwraps data encryption keys.
type KMS interface {
	Wrap(plaintextKey [32]byte) ([]byte, error)
	Unwrap(wrapped []byte) ([32]byte, error)
}

// LocalKMS wraps DEKs with a local AES-256 master key (tests / single-node).
// Wrapped output is nonce(12) || ciphertext(32) || tag(16).
type LocalKMS struct {
	MasterKey [32]byte
}

func (l *LocalKMS) aead() (cipher.AEAD, error) {
	if l == nil {
		return nil, core.Newf(core.KindValidation, "nil LocalKMS")
	}
	block, err := aes.NewCipher(l.MasterKey[:])
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "initialize master cipher")
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "initialize master GCM")
	}
	return gcm, nil
}

func (l *LocalKMS) Wrap(plaintextKey [32]byte) ([]byte, error) {
	gcm, err := l.aead()
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, NonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, core.Wrap(core.KindInternal, err, "generate KMS nonce")
	}
	out := make([]byte, 0, NonceSize+DEKSize+GCMTagSize)
	out = append(out, nonce...)
	out = gcm.Seal(out, nonce, plaintextKey[:], nil)
	return out, nil
}

func (l *LocalKMS) Unwrap(wrapped []byte) ([32]byte, error) {
	var out [32]byte
	gcm, err := l.aead()
	if err != nil {
		return out, err
	}
	if len(wrapped) != NonceSize+DEKSize+GCMTagSize {
		return out, core.Newf(core.KindCorrupt, "wrapped DEK has invalid length %d", len(wrapped))
	}
	nonce := wrapped[:NonceSize]
	plain, err := gcm.Open(nil, nonce, wrapped[NonceSize:], nil)
	if err != nil {
		return out, core.Wrap(core.KindCorrupt, err, "unwrap DEK failed (wrong master key or corrupt data)")
	}
	if len(plain) != DEKSize {
		return out, core.Newf(core.KindCorrupt, "unwrapped DEK has invalid length %d", len(plain))
	}
	copy(out[:], plain)
	zeroize(plain)
	return out, nil
}

// GenerateMasterKey returns a random 256-bit master key.
func GenerateMasterKey() ([32]byte, error) {
	var k [32]byte
	if _, err := rand.Read(k[:]); err != nil {
		return k, core.Wrap(core.KindInternal, err, "generate master key")
	}
	return k, nil
}

type keyRecord struct {
	id          uint32
	key         [32]byte
	wrapped     []byte
	createdAtMs int64
}

type keyStateEntry struct {
	ID      uint32 `json:"id"`
	Wrapped []byte `json:"wrapped"`
}

type keyStateFile struct {
	Version int             `json:"version"`
	Active  uint32          `json:"active"`
	Next    uint32          `json:"next"`
	Keys    []keyStateEntry `json:"keys"`
}

// KeyManager manages DEKs wrapped by a KMS plus encrypted block operations.
type KeyManager struct {
	mu        sync.RWMutex
	kms       KMS
	statePath string
	nextID    uint32
	activeID  uint32
	keys      map[uint32]*keyRecord
}

// NewKeyManager creates an ephemeral key manager with one active DEK.
func NewKeyManager(kms KMS) (*KeyManager, error) { return OpenKeyManager(kms, "") }

// OpenKeyManager opens or initializes a key manager. When statePath is
// non-empty, the wrapped DEKs and active key id are persisted atomically there
// (0600) and reloaded on restart, so rotated old keys remain readable.
func OpenKeyManager(kms KMS, statePath string) (*KeyManager, error) {
	if kms == nil {
		return nil, core.Newf(core.KindValidation, "nil KMS")
	}
	km := &KeyManager{
		kms:       kms,
		statePath: statePath,
		nextID:    1,
		keys:      make(map[uint32]*keyRecord),
	}
	if statePath != "" {
		data, err := os.ReadFile(statePath)
		if err == nil {
			if err := km.loadState(data); err != nil {
				return nil, err
			}
			return km, nil
		}
		if !os.IsNotExist(err) {
			return nil, core.Wrap(core.KindIO, err, "read key state")
		}
	}
	if _, err := km.CreateDEK(); err != nil {
		return nil, err
	}
	km.mu.Lock()
	km.activeID = 1
	km.mu.Unlock()
	if statePath != "" {
		if err := km.persist(); err != nil {
			return nil, err
		}
	}
	return km, nil
}

func (km *KeyManager) loadState(data []byte) error {
	var sf keyStateFile
	if err := json.Unmarshal(data, &sf); err != nil {
		return core.Wrap(core.KindCorrupt, err, "parse key state")
	}
	if sf.Version != 0 && sf.Version != 1 {
		return core.Newf(core.KindCorrupt, "unsupported key state version %d", sf.Version)
	}
	if len(sf.Keys) == 0 {
		return core.Newf(core.KindCorrupt, "key state has no keys")
	}
	for _, ke := range sf.Keys {
		if ke.ID == 0 {
			return core.Newf(core.KindCorrupt, "key state contains key id 0")
		}
		if _, dup := km.keys[ke.ID]; dup {
			return core.Newf(core.KindCorrupt, "duplicate key id %d", ke.ID)
		}
		plain, err := km.kms.Unwrap(ke.Wrapped)
		if err != nil {
			return core.Wrap(core.KindCorrupt, err, "unwrap key %d from state", ke.ID)
		}
		km.keys[ke.ID] = &keyRecord{
			id:      ke.ID,
			key:     plain,
			wrapped: append([]byte(nil), ke.Wrapped...),
		}
		if ke.ID >= km.nextID {
			km.nextID = ke.ID + 1
		}
	}
	if _, ok := km.keys[sf.Active]; !ok {
		return core.Newf(core.KindCorrupt, "active key id %d missing from key state", sf.Active)
	}
	km.activeID = sf.Active
	if sf.Next > km.nextID {
		km.nextID = sf.Next
	}
	return nil
}

func (km *KeyManager) stateFileLocked() keyStateFile {
	ids := make([]uint32, 0, len(km.keys))
	for id := range km.keys {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	entries := make([]keyStateEntry, 0, len(ids))
	for _, id := range ids {
		r := km.keys[id]
		entries = append(entries, keyStateEntry{ID: id, Wrapped: append([]byte(nil), r.wrapped...)})
	}
	return keyStateFile{Version: 1, Active: km.activeID, Next: km.nextID, Keys: entries}
}

func (km *KeyManager) persistStateLocked() error {
	if km.statePath == "" {
		return nil
	}
	data, err := json.MarshalIndent(km.stateFileLocked(), "", "  ")
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode key state")
	}
	data = append(data, '\n')
	dir := filepath.Dir(km.statePath)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return core.Wrap(core.KindIO, err, "create key state dir")
		}
	}
	tmp, err := os.CreateTemp(dir, ".keyring-*.tmp")
	if err != nil {
		return core.Wrap(core.KindIO, err, "create key state temp file")
	}
	name := tmp.Name()
	fail := func(e error) error {
		_ = tmp.Close()
		_ = os.Remove(name)
		return core.Wrap(core.KindIO, e, "write key state")
	}
	if err := tmp.Chmod(0o600); err != nil {
		return fail(err)
	}
	if _, err := tmp.Write(data); err != nil {
		return fail(err)
	}
	if err := tmp.Sync(); err != nil {
		return fail(err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(name)
		return core.Wrap(core.KindIO, err, "close key state temp file")
	}
	if err := os.Rename(name, km.statePath); err != nil {
		_ = os.Remove(name)
		return core.Wrap(core.KindIO, err, "rename key state")
	}
	_ = os.Chmod(km.statePath, 0o600)
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func (km *KeyManager) persist() error {
	km.mu.Lock()
	defer km.mu.Unlock()
	return km.persistStateLocked()
}

// CreateDEK generates and wraps a new DEK, returning its key id. The active key
// is unchanged.
func (km *KeyManager) CreateDEK() (uint32, error) {
	km.mu.Lock()
	defer km.mu.Unlock()
	if km.kms == nil {
		return 0, core.Newf(core.KindValidation, "nil KMS")
	}
	id := km.nextID
	if id == 0 {
		id = 1
	}
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return 0, core.Wrap(core.KindInternal, err, "generate DEK")
	}
	wrapped, err := km.kms.Wrap(key)
	if err != nil {
		zeroize(key[:])
		return 0, err
	}
	km.keys[id] = &keyRecord{id: id, key: key, wrapped: wrapped}
	km.nextID = id + 1
	if km.activeID == 0 {
		km.activeID = id
	}
	if err := km.persistStateLocked(); err != nil {
		delete(km.keys, id)
		km.nextID = id
		return 0, err
	}
	return id, nil
}

// ActiveKeyID returns the key id used for new encryptions.
func (km *KeyManager) ActiveKeyID() uint32 {
	km.mu.RLock()
	defer km.mu.RUnlock()
	return km.activeID
}

// KeyIDs returns all retained key ids in ascending order (active + old).
func (km *KeyManager) KeyIDs() []uint32 {
	km.mu.RLock()
	defer km.mu.RUnlock()
	ids := make([]uint32, 0, len(km.keys))
	for id := range km.keys {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// RotateKey creates a new DEK and makes it active. Old keys remain available
// for decrypting existing ciphertext.
func (km *KeyManager) RotateKey() (uint32, error) {
	km.mu.Lock()
	defer km.mu.Unlock()
	id := km.nextID
	if id == 0 {
		id = 1
	}
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return 0, core.Wrap(core.KindInternal, err, "generate DEK")
	}
	wrapped, err := km.kms.Wrap(key)
	if err != nil {
		zeroize(key[:])
		return 0, err
	}
	oldActive := km.activeID
	km.keys[id] = &keyRecord{id: id, key: key, wrapped: wrapped}
	km.nextID = id + 1
	km.activeID = id
	if err := km.persistStateLocked(); err != nil {
		delete(km.keys, id)
		km.nextID = id
		km.activeID = oldActive
		zeroize(key[:])
		return 0, err
	}
	return id, nil
}

// RotateDEK is an alias for RotateKey.
func (km *KeyManager) RotateDEK() (uint32, error) { return km.RotateKey() }

// RewrapAll rewraps every retained DEK with newKMS (master-key rotation) and
// atomically persists the new state. Existing ciphertext remains readable.
func (km *KeyManager) RewrapAll(newKMS KMS) error {
	if newKMS == nil {
		return core.Newf(core.KindValidation, "nil new KMS")
	}
	km.mu.Lock()
	defer km.mu.Unlock()
	rewrapped := make(map[uint32][]byte, len(km.keys))
	for id, rec := range km.keys {
		w, err := newKMS.Wrap(rec.key)
		if err != nil {
			return err
		}
		rewrapped[id] = w
	}
	old := make(map[uint32][]byte, len(km.keys))
	for id, rec := range km.keys {
		old[id] = rec.wrapped
		rec.wrapped = rewrapped[id]
	}
	if err := km.persistStateLocked(); err != nil {
		for id, rec := range km.keys {
			rec.wrapped = old[id]
		}
		return err
	}
	km.kms = newKMS
	return nil
}

// RewrapDEKs is an alias for RewrapAll.
func (km *KeyManager) RewrapDEKs(newKMS KMS) error { return km.RewrapAll(newKMS) }

// DestroyKey removes an inactive key after old ciphertext has been migrated. It
// zeroizes the plaintext key material.
func (km *KeyManager) DestroyKey(id uint32) error {
	km.mu.Lock()
	defer km.mu.Unlock()
	if id == km.activeID {
		return core.Newf(core.KindValidation, "cannot destroy active key %d", id)
	}
	rec, ok := km.keys[id]
	if !ok {
		return core.Newf(core.KindNotFound, "key %d not found", id)
	}
	delete(km.keys, id)
	if err := km.persistStateLocked(); err != nil {
		km.keys[id] = rec
		return err
	}
	zeroize(rec.key[:])
	zeroize(rec.wrapped)
	return nil
}

func (km *KeyManager) keyFor(id uint32) (keyRecord, bool) {
	km.mu.RLock()
	defer km.mu.RUnlock()
	rec, ok := km.keys[id]
	if !ok {
		return keyRecord{}, false
	}
	cp := keyRecord{id: rec.id, key: rec.key, createdAtMs: rec.createdAtMs}
	return cp, true
}

func newGCM(key [32]byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "initialize block cipher")
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "initialize GCM")
	}
	return gcm, nil
}

// EncryptBlock encrypts plaintext under the active key using AES-256-GCM with a
// fresh random 96-bit nonce, placing the key id in the header.
func (km *KeyManager) EncryptBlock(plaintext []byte) ([]byte, error) {
	if km == nil {
		return nil, core.Newf(core.KindValidation, "nil key manager")
	}
	if len(plaintext) > MaxEncryptedBlock {
		return nil, core.Newf(core.KindValidation, "plaintext length %d exceeds max %d", len(plaintext), MaxEncryptedBlock)
	}
	km.mu.RLock()
	rec := km.keys[km.activeID]
	km.mu.RUnlock()
	if rec == nil {
		return nil, core.Newf(core.KindInternal, "no active encryption key")
	}
	gcm, err := newGCM(rec.key)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, NonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, core.Wrap(core.KindInternal, err, "generate block nonce")
	}
	out := make([]byte, encryptionHeaderSize, encryptionHeaderSize+len(plaintext)+GCMTagSize)
	copy(out[0:4], encryptionMagic)
	binary.LittleEndian.PutUint32(out[4:8], rec.id)
	copy(out[8:20], nonce)
	out = gcm.Seal(out, nonce, plaintext, out[0:8])
	return out, nil
}

// DecryptBlock authenticates and decrypts a block produced by EncryptBlock,
// looking up the key id from the header (old rotated keys remain readable).
func (km *KeyManager) DecryptBlock(ciphertext []byte) ([]byte, error) {
	if km == nil {
		return nil, core.Newf(core.KindValidation, "nil key manager")
	}
	if len(ciphertext) < encryptionHeaderSize+GCMTagSize {
		return nil, core.Newf(core.KindCorrupt, "encrypted block too short: %d bytes", len(ciphertext))
	}
	if string(ciphertext[0:4]) != encryptionMagic {
		return nil, core.Newf(core.KindCorrupt, "encrypted block has invalid magic")
	}
	id := binary.LittleEndian.Uint32(ciphertext[4:8])
	nonce := ciphertext[8:20]
	rec, ok := km.keyFor(id)
	if !ok {
		return nil, core.Newf(core.KindCorrupt, "encryption key id %d not found", id)
	}
	gcm, err := newGCM(rec.key)
	if err != nil {
		return nil, err
	}
	plain, err := gcm.Open(nil, nonce, ciphertext[encryptionHeaderSize:], ciphertext[0:8])
	if err != nil {
		zeroize(rec.key[:])
		return nil, core.Wrap(core.KindCorrupt, err, "encrypted block authentication failed")
	}
	zeroize(rec.key[:])
	return plain, nil
}

// EncryptPage encrypts a single at-rest page (<= 4 KiB).
func (km *KeyManager) EncryptPage(plaintext []byte) ([]byte, error) {
	if len(plaintext) > EncryptionPageSize {
		return nil, core.Newf(core.KindValidation, "page plaintext length %d exceeds %d", len(plaintext), EncryptionPageSize)
	}
	return km.EncryptBlock(plaintext)
}

// DecryptPage decrypts a page produced by EncryptPage.
func (km *KeyManager) DecryptPage(ciphertext []byte) ([]byte, error) {
	return km.DecryptBlock(ciphertext)
}

// Encrypt encrypts an arbitrary block (used for WAL records/backups).
func (km *KeyManager) Encrypt(plaintext []byte) ([]byte, error) { return km.EncryptBlock(plaintext) }

// Decrypt decrypts a block produced by Encrypt.
func (km *KeyManager) Decrypt(ciphertext []byte) ([]byte, error) { return km.DecryptBlock(ciphertext) }

// ReencryptBlock decrypts a block with its embedded key id and re-encrypts it
// with the current active key (used by background rotation).
func (km *KeyManager) ReencryptBlock(ciphertext []byte) ([]byte, error) {
	plain, err := km.DecryptBlock(ciphertext)
	if err != nil {
		return nil, err
	}
	defer zeroize(plain)
	return km.EncryptBlock(plain)
}

// EncryptWALRecord encrypts a WAL record payload with the same AEAD scheme.
func (km *KeyManager) EncryptWALRecord(record []byte) ([]byte, error) { return km.EncryptBlock(record) }

// DecryptWALRecord decrypts a WAL record payload.
func (km *KeyManager) DecryptWALRecord(record []byte) ([]byte, error) {
	return km.DecryptBlock(record)
}

// EncryptWAL is an alias for EncryptWALRecord.
func (km *KeyManager) EncryptWAL(record []byte) ([]byte, error) { return km.EncryptBlock(record) }

// DecryptWAL is an alias for DecryptWALRecord.
func (km *KeyManager) DecryptWAL(record []byte) ([]byte, error) { return km.DecryptBlock(record) }

// EncryptBackup encrypts a backup chunk (same scheme; callers chunk by 4 KiB).
func (km *KeyManager) EncryptBackup(chunk []byte) ([]byte, error) { return km.EncryptBlock(chunk) }

// DecryptBackup decrypts a backup chunk.
func (km *KeyManager) DecryptBackup(chunk []byte) ([]byte, error) { return km.DecryptBlock(chunk) }

// Zeroize overwrites a byte slice with zeros.
func Zeroize(b []byte) { zeroize(b) }

// ZeroizeKey overwrites a 32-byte key with zeros.
func ZeroizeKey(k *[32]byte) {
	if k == nil {
		return
	}
	zeroize(k[:])
}

func zeroize(b []byte) {
	for i := range b {
		b[i] = 0
	}
}

// NonceFromBlock extracts the 12-byte nonce from an encrypted block (test and
// diagnostics helper).
func NonceFromBlock(ciphertext []byte) ([]byte, bool) {
	if len(ciphertext) < encryptionHeaderSize {
		return nil, false
	}
	out := make([]byte, NonceSize)
	copy(out, ciphertext[8:20])
	return out, true
}

// KeyIDFromBlock extracts the key id embedded in a ciphertext block.
func KeyIDFromBlock(ciphertext []byte) (uint32, bool) {
	if len(ciphertext) < encryptionHeaderSize {
		return 0, false
	}
	return binary.LittleEndian.Uint32(ciphertext[4:8]), true
}
