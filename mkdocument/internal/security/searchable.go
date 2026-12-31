package security

// Searchable encryption: query encrypted data without decrypting it on the server.
//
// Techniques (and their leakage — documented in docs/SECURITY.md §5):
//   - Deterministic equality tokens: HMAC-SHA256-derived synthetic IV + AES-CTR
//     (a misuse-resistant SIV construction; never plain deterministic AES-GCM).
//     Token layout: version:u8 | alg:u8 | keyVersion:u32 LE | tag[16] | AES-CTR
//     ciphertext. Same plaintext/key/keyVersion -> same token; the server can
//     match equality but learns equality patterns and approximate length.
//   - Range queries: bucketed order-preserving encoding over the first two
//     plaintext bytes (padded with NUL). Each bucket is mapped monotonically with
//     a keyed positive affine transform so byte comparison of tokens preserves
//     bucket order. Leaks approximate order and bucket membership; values sharing
//     the first two bytes collide by design. Add application-level bucketing or
//     randomized client-side encryption when stronger privacy is required.
//   - Key rotation: tokens carry algorithm + key-version tags; rotation helpers
//     rewrite equality tokens (decrypt+re-encrypt) and OPE tokens (bucket remap).
//   - For the strongest privacy use client-side randomized encryption + client-
//     side filtering, combined with at-rest encryption for non-indexed fields.
//
// Encryption keys are 32 bytes derived/held by the caller (client or key vault).
// No plaintext is embedded in tokens or index bytes.

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

const (
	TokenFormatVersion      = uint8(1)
	TokenHeaderSize         = 1 + 1 + 4 // format version + algorithm + keyVersion
	TokenTagSize            = 16
	TokenAlgDeterministic   = uint8(1)
	TokenAlgOrderPreserving = uint8(2)
	TokenDefaultKeyVersion  = uint32(1)
	MaxSearchablePlaintext  = 16 * 1024 * 1024
)

const (
	searchableMacLabel = "mkdocument/searchable/v1/mac"
	searchableEncLabel = "mkdocument/searchable/v1/enc"
	opeALabel          = "mkdocument/ope/v1/a"
	opeCLabel          = "mkdocument/ope/v1/c"
)

// EncryptedFieldQuery describes a query on an encrypted field.
type EncryptedFieldQuery struct {
	Kind string // "eq" | "range"
	Eq   []byte
	Lo   []byte
	Hi   []byte
}

// TokenHeader is the parsed token metadata prefix.
type TokenHeader struct {
	Version    uint8
	Algorithm  uint8
	KeyVersion uint32
}

func searchableSubkey(key [32]byte, label string) [32]byte {
	mac := hmac.New(sha256.New, key[:])
	mac.Write([]byte(label))
	var out [32]byte
	copy(out[:], mac.Sum(nil))
	return out
}

func makeTokenHeader(alg uint8, keyVersion uint32) []byte {
	h := make([]byte, TokenHeaderSize)
	h[0] = TokenFormatVersion
	h[1] = alg
	binary.LittleEndian.PutUint32(h[2:6], keyVersion)
	return h
}

// ParseTokenHeader extracts and validates token metadata.
func ParseTokenHeader(token []byte) (TokenHeader, error) {
	if len(token) < TokenHeaderSize {
		return TokenHeader{}, core.Newf(core.KindCorrupt, "searchable token too short: %d bytes", len(token))
	}
	h := TokenHeader{Version: token[0], Algorithm: token[1], KeyVersion: binary.LittleEndian.Uint32(token[2:6])}
	if h.Version != TokenFormatVersion {
		return TokenHeader{}, core.Newf(core.KindValidation, "unsupported searchable token format version %d", h.Version)
	}
	if h.Algorithm != TokenAlgDeterministic && h.Algorithm != TokenAlgOrderPreserving {
		return TokenHeader{}, core.Newf(core.KindValidation, "unknown searchable token algorithm %d", h.Algorithm)
	}
	return h, nil
}

// TokenKeyVersion returns the key-version tag of a token.
func TokenKeyVersion(token []byte) (uint32, error) {
	h, err := ParseTokenHeader(token)
	if err != nil {
		return 0, err
	}
	return h.KeyVersion, nil
}

// TokenAlgorithm returns the algorithm tag of a token.
func TokenAlgorithm(token []byte) (uint8, error) {
	h, err := ParseTokenHeader(token)
	if err != nil {
		return 0, err
	}
	return h.Algorithm, nil
}

// EncryptDeterministic produces an equality-searchable token using
// HMAC-SHA256-derived SIV + AES-CTR with the default key version (1).
func EncryptDeterministic(key [32]byte, plaintext []byte) ([]byte, error) {
	return EncryptDeterministicVersioned(key, TokenDefaultKeyVersion, plaintext)
}

// EncryptDeterministicVersioned produces an equality token carrying keyVersion.
func EncryptDeterministicVersioned(key [32]byte, keyVersion uint32, plaintext []byte) ([]byte, error) {
	if len(plaintext) > MaxSearchablePlaintext {
		return nil, core.Newf(core.KindValidation, "searchable plaintext length %d exceeds limit %d", len(plaintext), MaxSearchablePlaintext)
	}
	macKey := searchableSubkey(key, searchableMacLabel)
	encKey := searchableSubkey(key, searchableEncLabel)
	header := makeTokenHeader(TokenAlgDeterministic, keyVersion)

	// Synthetic IV: HMAC-SHA256(macKey, header || plaintext) truncated to 128 bits.
	mac := hmac.New(sha256.New, macKey[:])
	mac.Write(header)
	mac.Write(plaintext)
	tag := mac.Sum(nil)[:TokenTagSize]

	block, err := aes.NewCipher(encKey[:])
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "initialize searchable cipher")
	}
	ct := make([]byte, len(plaintext))
	stream := cipher.NewCTR(block, tag) // 16-byte IV = full SIV tag
	stream.XORKeyStream(ct, plaintext)

	out := make([]byte, 0, TokenHeaderSize+TokenTagSize+len(ct))
	out = append(out, header...)
	out = append(out, tag...)
	out = append(out, ct...)
	zeroize(macKey[:])
	zeroize(encKey[:])
	return out, nil
}

// EncryptDeterministicToken is an alias kept for callers who prefer explicit
// naming; it behaves exactly like EncryptDeterministic.
func EncryptDeterministicToken(key [32]byte, plaintext []byte) ([]byte, error) {
	return EncryptDeterministic(key, plaintext)
}

// DecryptDeterministic reverses EncryptDeterministic/Versioned and authenticates
// the token in constant time.
func DecryptDeterministic(key [32]byte, token []byte) ([]byte, error) {
	return DecryptDeterministicVersioned(key, 0, token)
}

// DecryptDeterministicVersioned decrypts a token; when expectedVersion != 0 the
// token keyVersion must match it.
func DecryptDeterministicVersioned(key [32]byte, expectedVersion uint32, token []byte) ([]byte, error) {
	h, err := ParseTokenHeader(token)
	if err != nil {
		return nil, err
	}
	if h.Algorithm != TokenAlgDeterministic {
		return nil, core.Newf(core.KindValidation, "token algorithm %d is not deterministic equality", h.Algorithm)
	}
	if expectedVersion != 0 && h.KeyVersion != expectedVersion {
		return nil, core.Newf(core.KindValidation, "token key version %d does not match expected %d", h.KeyVersion, expectedVersion)
	}
	if len(token) < TokenHeaderSize+TokenTagSize {
		return nil, core.Newf(core.KindCorrupt, "deterministic token too short: %d bytes", len(token))
	}
	header := token[:TokenHeaderSize]
	tag := token[TokenHeaderSize : TokenHeaderSize+TokenTagSize]
	ct := token[TokenHeaderSize+TokenTagSize:]
	if len(ct) > MaxSearchablePlaintext {
		return nil, core.Newf(core.KindValidation, "token ciphertext length %d exceeds limit", len(ct))
	}
	encKey := searchableSubkey(key, searchableEncLabel)
	macKey := searchableSubkey(key, searchableMacLabel)
	block, err := aes.NewCipher(encKey[:])
	if err != nil {
		zeroize(encKey[:])
		zeroize(macKey[:])
		return nil, core.Wrap(core.KindInternal, err, "initialize searchable cipher")
	}
	plain := make([]byte, len(ct))
	stream := cipher.NewCTR(block, tag)
	stream.XORKeyStream(plain, ct)
	mac := hmac.New(sha256.New, macKey[:])
	mac.Write(header)
	mac.Write(plain)
	want := mac.Sum(nil)[:TokenTagSize]
	ok := subtle.ConstantTimeCompare(want, tag) == 1
	zeroize(encKey[:])
	zeroize(macKey[:])
	if !ok {
		zeroize(plain)
		return nil, core.Newf(core.KindCorrupt, "deterministic token authentication failed")
	}
	return plain, nil
}

// RotateDeterministicToken rewrites an equality token under newKey and
// newKeyVersion. The plaintext is zeroized after re-encryption.
func RotateDeterministicToken(oldKey, newKey [32]byte, oldToken []byte, newKeyVersion uint32) ([]byte, error) {
	plain, err := DecryptDeterministic(oldKey, oldToken)
	if err != nil {
		return nil, err
	}
	defer zeroize(plain)
	return EncryptDeterministicVersioned(newKey, newKeyVersion, plain)
}

// RotateDeterministicTokens rewrites a slice of equality tokens.
func RotateDeterministicTokens(oldKey, newKey [32]byte, oldTokens [][]byte, newKeyVersion uint32) ([][]byte, error) {
	out := make([][]byte, len(oldTokens))
	for i, tok := range oldTokens {
		nt, err := RotateDeterministicToken(oldKey, newKey, tok, newKeyVersion)
		if err != nil {
			return nil, err
		}
		out[i] = nt
	}
	return out, nil
}

func opePrefixBucket(plaintext []byte) uint16 {
	var b0, b1 byte
	if len(plaintext) > 0 {
		b0 = plaintext[0]
	}
	if len(plaintext) > 1 {
		b1 = plaintext[1]
	}
	return uint16(b0)<<8 | uint16(b1)
}

func opeParams(key [32]byte) (a, c uint64) {
	am := hmac.New(sha256.New, key[:])
	am.Write([]byte(opeALabel))
	sumA := am.Sum(nil)
	cm := hmac.New(sha256.New, key[:])
	cm.Write([]byte(opeCLabel))
	sumC := cm.Sum(nil)
	// Positive multiplier small enough that bucket*a+c cannot overflow uint64.
	a = (binary.LittleEndian.Uint64(sumA[:8]) & 0x000000000FFFFFFF) + 1
	c = binary.LittleEndian.Uint64(sumC[:8]) & 0x000000000FFFFFFF
	return a, c
}

func encodeOPEToken(key [32]byte, keyVersion uint32, bucket uint16) []byte {
	a, c := opeParams(key)
	val := a*uint64(bucket) + c
	out := make([]byte, TokenHeaderSize+8)
	copy(out[:TokenHeaderSize], makeTokenHeader(TokenAlgOrderPreserving, keyVersion))
	binary.BigEndian.PutUint64(out[TokenHeaderSize:], val)
	return out
}

func decodeOPEBucket(key [32]byte, token []byte) (uint16, error) {
	h, err := ParseTokenHeader(token)
	if err != nil {
		return 0, err
	}
	if h.Algorithm != TokenAlgOrderPreserving {
		return 0, core.Newf(core.KindValidation, "token algorithm %d is not order-preserving", h.Algorithm)
	}
	if len(token) != TokenHeaderSize+8 {
		return 0, core.Newf(core.KindCorrupt, "order-preserving token has invalid length %d", len(token))
	}
	val := binary.BigEndian.Uint64(token[TokenHeaderSize:])
	a, c := opeParams(key)
	if val < c {
		return 0, core.Newf(core.KindCorrupt, "order-preserving token value out of range")
	}
	diff := val - c
	if diff%a != 0 {
		return 0, core.Newf(core.KindCorrupt, "order-preserving token failed key validation")
	}
	bucket := diff / a
	if bucket > 0xFFFF {
		return 0, core.Newf(core.KindCorrupt, "order-preserving bucket out of range")
	}
	return uint16(bucket), nil
}

// EncryptOrderPreserving produces a bucketed order-preserving ciphertext (token
// layout: header | 8-byte big-endian keyed monotone bucket encoding). Tokens for
// the same key/version compare lexicographically in the same order as their
// first-two-byte buckets; values sharing a bucket produce equal tokens.
func EncryptOrderPreserving(key [32]byte, plaintext []byte) ([]byte, error) {
	return EncryptOrderPreservingVersioned(key, TokenDefaultKeyVersion, plaintext)
}

// EncryptOrderPreservingVersioned is the versioned order-preserving encoder.
func EncryptOrderPreservingVersioned(key [32]byte, keyVersion uint32, plaintext []byte) ([]byte, error) {
	if len(plaintext) > MaxSearchablePlaintext {
		return nil, core.Newf(core.KindValidation, "searchable plaintext length %d exceeds limit %d", len(plaintext), MaxSearchablePlaintext)
	}
	return encodeOPEToken(key, keyVersion, opePrefixBucket(plaintext)), nil
}

// OrderPreservingBucket returns the bucket encoded in an OPE token (used for
// diagnostics/rotation).
func OrderPreservingBucket(key [32]byte, token []byte) (uint16, error) {
	return decodeOPEBucket(key, token)
}

// RotateOrderPreservingToken remaps an OPE token from oldKey to newKey with
// newKeyVersion, preserving its bucket.
func RotateOrderPreservingToken(oldKey, newKey [32]byte, oldToken []byte, newKeyVersion uint32) ([]byte, error) {
	bucket, err := decodeOPEBucket(oldKey, oldToken)
	if err != nil {
		return nil, err
	}
	return encodeOPEToken(newKey, newKeyVersion, bucket), nil
}

// RotateOrderPreservingTokens rewrites a slice of OPE tokens.
func RotateOrderPreservingTokens(oldKey, newKey [32]byte, oldTokens [][]byte, newKeyVersion uint32) ([][]byte, error) {
	out := make([][]byte, len(oldTokens))
	for i, tok := range oldTokens {
		nt, err := RotateOrderPreservingToken(oldKey, newKey, tok, newKeyVersion)
		if err != nil {
			return nil, err
		}
		out[i] = nt
	}
	return out, nil
}

// OrderPreservingEqual compares two OPE tokens by their encoded order.
func OrderPreservingEqual(a, b []byte) bool { return subtle.ConstantTimeCompare(a, b) == 1 }
