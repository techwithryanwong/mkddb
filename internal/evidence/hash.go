package evidence

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// HexDigest returns the lowercase hex SHA-256 of data.
func HexDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// Digest returns the canonical digest string "sha256:<hex>".
func Digest(data []byte) string {
	return "sha256:" + HexDigest(data)
}

// DigestHex strips an optional scheme/URI prefix and returns lowercase hex.
func DigestHex(ref string) string {
	s := strings.TrimSpace(ref)
	s = strings.TrimPrefix(s, "evidence://")
	s = strings.TrimPrefix(s, "sha256:")
	s = strings.TrimPrefix(s, "/")
	if strings.Contains(s, "/") {
		parts := strings.Split(s, "/")
		s = parts[len(parts)-1]
	}
	return strings.ToLower(s)
}

// IsDigest reports whether ref is a syntactically valid sha256 reference.
func IsDigest(ref string) bool {
	h := DigestHex(ref)
	if len(h) != 64 {
		return false
	}
	for _, c := range h {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}
