package security

// Client-side field-level encryption (CSFLE-like) support metadata + server
// enforcement hooks (task M12-03).
//
// Model:
//   - Encrypted fields are marked in the collection schema (encryptMetadata:
//     key id, algorithm, deterministic vs randomized, key-version tag).
//   - Client SDKs encrypt/decrypt; the server stores ciphertext and cannot read
//     randomized fields; deterministic encrypted fields can be indexed for
//     equality (see searchable.go). Plaintext values on encrypted fields are
//     rejected when RejectPlaintext is configured on the schema.
//   - Data keys are stored in the `encryption.__keyVault` namespace (or the
//     file-backed vault used by embedded mode), wrapped by a user master key so
//     the server cannot unwrap them.
//   - Key rotation: tokens/values carry a key-version tag; the rotation helpers
//     rewrite equality/OPE tokens (see searchable.go) and randomized values can
//     be re-encrypted after client-side decryption.
//   - Leakage of searchable encryption is documented in docs/SECURITY.md §5; no
//     plaintext is ever embedded in index bytes.

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

const (
	// KeyVaultNamespace is the reserved collection namespace for data keys.
	KeyVaultNamespace = "encryption.__keyVault"

	// Common CSFLE algorithm identifiers (metadata only; the server is oblivious).
	AlgorithmAES256GCMRandomized    = "AEAD_AES_256_GCM_HMAC_SHA_512"
	AlgorithmAES256GCMDeterministic = "AEAD_AES_256_CTR_HMAC_SHA_256"
	AlgorithmAES256GCM              = "AEAD_AES_256_GCM"
	AlgorithmMKDOCUMENTHmacSIV      = "MKDOCUMENT_HMAC_SHA256_SIV_AES_CTR"

	encryptedFieldSubtype = byte(6) // BSON Binary subtype 6 = encrypted
	randomizedTokenMagic  = "MKR1"
	randomizedHeaderSize  = 4 + 4 + NonceSize
	maxFieldEncryptBytes  = 16 * 1024 * 1024
)

// EncryptedFieldSpec describes one encrypted field.
type EncryptedFieldSpec struct {
	KeyID         string `json:"keyID"`
	Algorithm     string `json:"algorithm"`
	Deterministic bool   `json:"deterministic"`
	KeyVersion    uint32 `json:"keyVersion,omitempty"`
}

// FieldEncryptionSchema is the per-collection CSFLE metadata.
type FieldEncryptionSchema struct {
	Fields          map[string]EncryptedFieldSpec `json:"fields"`
	RejectPlaintext bool                          `json:"rejectPlaintext,omitempty"`
}

func validateFieldPath(path string) error {
	if path == "" {
		return core.Newf(core.KindValidation, "encrypted field path must not be empty")
	}
	if len(path) > core.MaxFieldNameBytes*4 {
		return core.Newf(core.KindValidation, "encrypted field path too long")
	}
	if strings.ContainsRune(path, 0) || strings.ContainsRune(path, '$') {
		return core.Newf(core.KindValidation, "encrypted field path %q contains forbidden characters", path)
	}
	if path == "_id" {
		return core.Newf(core.KindValidation, "the _id field cannot be encrypted")
	}
	for _, seg := range strings.Split(path, ".") {
		if seg == "" {
			return core.Newf(core.KindValidation, "encrypted field path %q has an empty segment", path)
		}
		if err := core.ValidateFieldName(seg); err != nil {
			return err
		}
	}
	return nil
}

// Validate checks schema metadata (field paths, key ids, algorithms).
func (s *FieldEncryptionSchema) Validate() error {
	if s == nil {
		return core.Newf(core.KindValidation, "nil field encryption schema")
	}
	for field, spec := range s.Fields {
		if err := validateFieldPath(field); err != nil {
			return err
		}
		if strings.TrimSpace(spec.KeyID) == "" {
			return core.Newf(core.KindValidation, "encrypted field %q requires a key id", field)
		}
		if strings.TrimSpace(spec.Algorithm) == "" {
			return core.Newf(core.KindValidation, "encrypted field %q requires an algorithm", field)
		}
		if !utf8Valid(spec.KeyID) || !utf8Valid(spec.Algorithm) {
			return core.Newf(core.KindValidation, "encrypted field %q metadata must be valid UTF-8", field)
		}
	}
	return nil
}

func utf8Valid(s string) bool { return utf8.ValidString(s) }

// ParseFieldEncryptionSchema parses JSON CSFLE metadata and validates it.
func ParseFieldEncryptionSchema(spec string) (*FieldEncryptionSchema, error) {
	if strings.TrimSpace(spec) == "" {
		return nil, core.Newf(core.KindValidation, "field encryption schema must not be empty")
	}
	if len(spec) > 1<<20 {
		return nil, core.Newf(core.KindValidation, "field encryption schema too large")
	}
	dec := json.NewDecoder(strings.NewReader(spec))
	dec.DisallowUnknownFields()
	var s FieldEncryptionSchema
	if err := dec.Decode(&s); err != nil {
		return nil, core.Wrap(core.KindValidation, err, "invalid field encryption schema JSON")
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, core.Newf(core.KindValidation, "trailing data after field encryption schema")
		}
		return nil, core.Wrap(core.KindValidation, err, "trailing data after field encryption schema")
	}
	if s.Fields == nil {
		s.Fields = map[string]EncryptedFieldSpec{}
	}
	if err := s.Validate(); err != nil {
		return nil, err
	}
	return &s, nil
}

// SpecFor returns the encryption spec for field.
func (s *FieldEncryptionSchema) SpecFor(field string) (EncryptedFieldSpec, bool) {
	if s == nil {
		return EncryptedFieldSpec{}, false
	}
	spec, ok := s.Fields[field]
	return spec, ok
}

func lookupFieldPath(doc core.Document, path string) (core.Value, bool) {
	parts := strings.Split(path, ".")
	cur := doc
	for i, part := range parts {
		found := false
		for _, f := range cur {
			if f.Key == part {
				if i == len(parts)-1 {
					return f.Value, true
				}
				if f.Value.Kind != core.KindDocument {
					return core.Value{}, false
				}
				cur = f.Value.Doc
				found = true
				break
			}
		}
		if !found {
			return core.Value{}, false
		}
	}
	return core.Value{}, false
}

// ValidateDocument enforces the CSFLE write hook: when RejectPlaintext is set,
// every present encrypted field must hold ciphertext (BSON Binary), never a
// plaintext string/number/document. Absent fields are allowed.
func (s *FieldEncryptionSchema) ValidateDocument(doc core.Document) error {
	if s == nil {
		return core.Newf(core.KindValidation, "nil field encryption schema")
	}
	if !s.RejectPlaintext {
		return nil
	}
	fields := make([]string, 0, len(s.Fields))
	for field := range s.Fields {
		fields = append(fields, field)
	}
	sort.Strings(fields)
	for _, field := range fields {
		val, ok := lookupFieldPath(doc, field)
		if !ok {
			continue
		}
		if val.Kind != core.KindBinary {
			return core.Newf(core.KindValidation, "encrypted field %q must contain ciphertext, not plaintext", field).WithDetail("field", field)
		}
		if len(val.Bytes) == 0 {
			return core.Newf(core.KindValidation, "encrypted field %q contains empty ciphertext", field).WithDetail("field", field)
		}
	}
	return nil
}

// ValidateWrite is an alias for ValidateDocument used as a write hook.
func (s *FieldEncryptionSchema) ValidateWrite(doc core.Document) error {
	return s.ValidateDocument(doc)
}

// EncryptFieldValue encrypts plaintext according to spec and wraps the result as
// a BSON Binary subtype-6 value (CSFLE ciphertext). Deterministic specs produce
// equality-searchable tokens; randomized specs produce fresh random ciphertext.
func EncryptFieldValue(key [32]byte, spec EncryptedFieldSpec, plaintext []byte) (core.Value, error) {
	version := spec.KeyVersion
	if version == 0 {
		version = TokenDefaultKeyVersion
	}
	var token []byte
	var err error
	if spec.Deterministic {
		token, err = EncryptDeterministicVersioned(key, version, plaintext)
	} else {
		token, err = EncryptFieldRandomizedVersioned(key, version, plaintext)
	}
	if err != nil {
		return core.Value{}, err
	}
	return core.Value{Kind: core.KindBinary, Subtype: encryptedFieldSubtype, Bytes: token}, nil
}

// DecryptFieldValue unwraps and decrypts a CSFLE ciphertext value.
func DecryptFieldValue(key [32]byte, spec EncryptedFieldSpec, val core.Value) ([]byte, error) {
	if val.Kind != core.KindBinary || len(val.Bytes) == 0 {
		return nil, core.Newf(core.KindValidation, "value is not encrypted ciphertext")
	}
	if spec.Deterministic {
		return DecryptDeterministic(key, val.Bytes)
	}
	return DecryptFieldRandomized(key, val.Bytes)
}

// EncryptFieldRandomized produces randomized (non-searchable) ciphertext using
// AES-256-GCM with a fresh random nonce. Layout:
// magic "MKR1" | keyVersion u32 | nonce (12) | ciphertext || GCM tag (16).
func EncryptFieldRandomized(key [32]byte, plaintext []byte) ([]byte, error) {
	return EncryptFieldRandomizedVersioned(key, TokenDefaultKeyVersion, plaintext)
}

// EncryptFieldRandomizedVersioned is the key-versioned randomized encryptor.
func EncryptFieldRandomizedVersioned(key [32]byte, keyVersion uint32, plaintext []byte) ([]byte, error) {
	if len(plaintext) > maxFieldEncryptBytes {
		return nil, core.Newf(core.KindValidation, "field plaintext length %d exceeds limit %d", len(plaintext), maxFieldEncryptBytes)
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "initialize field cipher")
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "initialize field GCM")
	}
	header := make([]byte, randomizedHeaderSize)
	copy(header[0:4], randomizedTokenMagic)
	binary.LittleEndian.PutUint32(header[4:8], keyVersion)
	if _, err := rand.Read(header[8:]); err != nil {
		return nil, core.Wrap(core.KindInternal, err, "generate field nonce")
	}
	out := make([]byte, 0, randomizedHeaderSize+len(plaintext)+GCMTagSize)
	out = append(out, header...)
	out = gcm.Seal(out, header[8:], plaintext, header[0:8])
	return out, nil
}

// DecryptFieldRandomized authenticates and decrypts randomized ciphertext.
func DecryptFieldRandomized(key [32]byte, token []byte) ([]byte, error) {
	if len(token) < randomizedHeaderSize+GCMTagSize {
		return nil, core.Newf(core.KindCorrupt, "randomized ciphertext too short: %d bytes", len(token))
	}
	if string(token[0:4]) != randomizedTokenMagic {
		return nil, core.Newf(core.KindCorrupt, "randomized ciphertext has invalid magic")
	}
	header := token[:randomizedHeaderSize]
	nonce := token[8:randomizedHeaderSize]
	ct := token[randomizedHeaderSize:]
	if len(ct)-GCMTagSize > maxFieldEncryptBytes {
		return nil, core.Newf(core.KindValidation, "randomized ciphertext too large")
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "initialize field cipher")
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "initialize field GCM")
	}
	plain, err := gcm.Open(nil, nonce, ct, header[0:8])
	if err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "randomized ciphertext authentication failed")
	}
	return plain, nil
}

// KeyVaultEntry is one wrapped data-encryption-key record. WrappedKey is
// opaque ciphertext from the client's master key; the server never unwraps it.
type KeyVaultEntry struct {
	KeyID       string `json:"keyID"`
	MasterKeyID string `json:"masterKeyID,omitempty"`
	WrappedKey  []byte `json:"wrappedKey"`
	Algorithm   string `json:"algorithm,omitempty"`
	KeyVersion  uint32 `json:"keyVersion,omitempty"`
	CreatedAtMs int64  `json:"createdAtMs,omitempty"`
	RotatedAtMs int64  `json:"rotatedAtMs,omitempty"`
	Revoked     bool   `json:"revoked,omitempty"`
}

type keyVaultFile struct {
	Version int             `json:"version"`
	Keys    []KeyVaultEntry `json:"keys"`
}

// KeyVault stores data-key metadata for the encryption.__keyVault collection
// (in-memory and optional atomic file persistence for embedded mode).
type KeyVault struct {
	mu      sync.RWMutex
	path    string
	entries map[string]KeyVaultEntry
}

// NewKeyVault creates an empty in-memory key vault.
func NewKeyVault() *KeyVault {
	return &KeyVault{entries: make(map[string]KeyVaultEntry)}
}

// OpenKeyVault opens/creates a persisted key vault. An empty path creates an
// in-memory vault. When path is an existing directory, keyvault.json is used.
func OpenKeyVault(path string) (*KeyVault, error) {
	if path == "" {
		return NewKeyVault(), nil
	}
	resolved := path
	if fi, err := os.Stat(path); err == nil && fi.IsDir() {
		resolved = filepath.Join(path, "keyvault.json")
	} else if strings.HasSuffix(path, string(os.PathSeparator)) {
		if err := os.MkdirAll(path, 0o700); err != nil {
			return nil, core.Wrap(core.KindIO, err, "create key vault directory")
		}
		resolved = filepath.Join(path, "keyvault.json")
	}
	v := &KeyVault{path: resolved, entries: make(map[string]KeyVaultEntry)}
	data, err := os.ReadFile(resolved)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return v, nil
		}
		return nil, core.Wrap(core.KindIO, err, "read key vault %q", resolved)
	}
	if len(data) == 0 {
		return v, nil
	}
	var f keyVaultFile
	if err := json.Unmarshal(data, &f); err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "parse key vault %q", resolved)
	}
	if f.Version != 1 {
		return nil, core.Newf(core.KindCorrupt, "unsupported key vault version %d", f.Version)
	}
	for _, e := range f.Keys {
		if err := validateKeyVaultEntry(e); err != nil {
			return nil, core.Wrap(core.KindCorrupt, err, "invalid key vault entry")
		}
		if _, dup := v.entries[e.KeyID]; dup {
			return nil, core.Newf(core.KindCorrupt, "duplicate key id %q in key vault", e.KeyID)
		}
		cp := e
		cp.WrappedKey = append([]byte(nil), e.WrappedKey...)
		v.entries[cp.KeyID] = cp
	}
	if fi, err := os.Stat(resolved); err == nil && fi.Mode().Perm() != 0o600 {
		_ = os.Chmod(resolved, 0o600)
	}
	return v, nil
}

func validateKeyVaultEntry(e KeyVaultEntry) error {
	if strings.TrimSpace(e.KeyID) == "" || len(e.KeyID) > 255 {
		return core.Newf(core.KindValidation, "key vault entry requires a valid keyID")
	}
	if len(e.WrappedKey) == 0 {
		return core.Newf(core.KindValidation, "key vault entry %q requires wrapped key bytes", e.KeyID)
	}
	return nil
}

func cloneKeyVaultEntry(e KeyVaultEntry) KeyVaultEntry {
	cp := e
	cp.WrappedKey = append([]byte(nil), e.WrappedKey...)
	return cp
}

func (v *KeyVault) persistLocked() error {
	if v.path == "" {
		return nil
	}
	keys := make([]KeyVaultEntry, 0, len(v.entries))
	for _, e := range v.entries {
		keys = append(keys, cloneKeyVaultEntry(e))
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].KeyID < keys[j].KeyID })
	data, err := json.MarshalIndent(keyVaultFile{Version: 1, Keys: keys}, "", "  ")
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode key vault")
	}
	data = append(data, '\n')
	dir := filepath.Dir(v.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return core.Wrap(core.KindIO, err, "create key vault dir")
	}
	tmp, err := os.CreateTemp(dir, ".keyvault-*.tmp")
	if err != nil {
		return core.Wrap(core.KindIO, err, "create key vault temp")
	}
	name := tmp.Name()
	fail := func(e error) error {
		_ = tmp.Close()
		_ = os.Remove(name)
		return core.Wrap(core.KindIO, e, "write key vault")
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
		return core.Wrap(core.KindIO, err, "close key vault temp")
	}
	if err := os.Rename(name, v.path); err != nil {
		_ = os.Remove(name)
		return core.Wrap(core.KindIO, err, "rename key vault")
	}
	_ = os.Chmod(v.path, 0o600)
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// Create adds a new key entry, rejecting duplicate key ids.
func (v *KeyVault) Create(e KeyVaultEntry) error {
	if v == nil {
		return core.Newf(core.KindInternal, "nil key vault")
	}
	if err := validateKeyVaultEntry(e); err != nil {
		return err
	}
	e = cloneKeyVaultEntry(e)
	v.mu.Lock()
	defer v.mu.Unlock()
	if _, exists := v.entries[e.KeyID]; exists {
		return core.Newf(core.KindDuplicateKey, "key id %q already exists", e.KeyID).WithKey(e.KeyID)
	}
	v.entries[e.KeyID] = e
	if err := v.persistLocked(); err != nil {
		delete(v.entries, e.KeyID)
		return err
	}
	return nil
}

// Put inserts or updates a key entry.
func (v *KeyVault) Put(e KeyVaultEntry) error {
	if v == nil {
		return core.Newf(core.KindInternal, "nil key vault")
	}
	if err := validateKeyVaultEntry(e); err != nil {
		return err
	}
	e = cloneKeyVaultEntry(e)
	v.mu.Lock()
	defer v.mu.Unlock()
	old, existed := v.entries[e.KeyID]
	v.entries[e.KeyID] = e
	if err := v.persistLocked(); err != nil {
		if existed {
			v.entries[e.KeyID] = old
		} else {
			delete(v.entries, e.KeyID)
		}
		return err
	}
	return nil
}

// Get returns the entry for keyID.
func (v *KeyVault) Get(keyID string) (KeyVaultEntry, bool, error) {
	if v == nil {
		return KeyVaultEntry{}, false, core.Newf(core.KindInternal, "nil key vault")
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	e, ok := v.entries[keyID]
	if !ok {
		return KeyVaultEntry{}, false, nil
	}
	return cloneKeyVaultEntry(e), true, nil
}

// Delete removes a key entry, returning KindNotFound if absent.
func (v *KeyVault) Delete(keyID string) error {
	if v == nil {
		return core.Newf(core.KindInternal, "nil key vault")
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	old, ok := v.entries[keyID]
	if !ok {
		return core.Newf(core.KindNotFound, "key id %q not found", keyID).WithKey(keyID)
	}
	delete(v.entries, keyID)
	if err := v.persistLocked(); err != nil {
		v.entries[keyID] = old
		return err
	}
	return nil
}

// List returns all entries sorted by key id.
func (v *KeyVault) List() ([]KeyVaultEntry, error) {
	if v == nil {
		return nil, core.Newf(core.KindInternal, "nil key vault")
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	out := make([]KeyVaultEntry, 0, len(v.entries))
	for _, e := range v.entries {
		out = append(out, cloneKeyVaultEntry(e))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].KeyID < out[j].KeyID })
	return out, nil
}

// Count returns the number of key entries.
func (v *KeyVault) Count() int {
	if v == nil {
		return 0
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	return len(v.entries)
}

// ValidateSchema checks that every encrypted field's key id exists in the vault
// and is not revoked.
func (v *KeyVault) ValidateSchema(schema *FieldEncryptionSchema) error {
	if v == nil {
		return core.Newf(core.KindInternal, "nil key vault")
	}
	if err := schema.Validate(); err != nil {
		return err
	}
	fields := make([]string, 0, len(schema.Fields))
	for f := range schema.Fields {
		fields = append(fields, f)
	}
	sort.Strings(fields)
	v.mu.RLock()
	defer v.mu.RUnlock()
	for _, field := range fields {
		spec := schema.Fields[field]
		entry, ok := v.entries[spec.KeyID]
		if !ok {
			return core.Newf(core.KindValidation, "encrypted field %q references unknown key id %q", field, spec.KeyID).WithDetail("field", field).WithDetail("keyID", spec.KeyID)
		}
		if entry.Revoked {
			return core.Newf(core.KindValidation, "encrypted field %q references revoked key id %q", field, spec.KeyID).WithDetail("field", field).WithDetail("keyID", spec.KeyID)
		}
	}
	return nil
}
