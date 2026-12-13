package crypto

import (
	"crypto/sha256"
	"encoding/hex"
)

// TokenKind is the context label mixed into the hash of a secret that is looked
// up by its hash. A value of one kind never hashes to the stored form of another
// kind, so it cannot be used as one.
//
// The labels are part of every stored hash: changing one invalidates all stored
// secrets of that kind.
type TokenKind string

// Kinds of secrets that are looked up by hash.
const (
	TokenKindAPIKey       TokenKind = "api_key"
	TokenKindDeviceCode   TokenKind = "device_code"
	TokenKindApprovalLink TokenKind = "approval_link"
)

const tokenHashDomain = "strait/token/v1"

// HashToken returns the lower-case hex SHA-256 of a high-entropy secret under
// the label of its kind. It is deterministic so the hash can be indexed. It is
// not for low-entropy values: use HashHiddenField for those.
func HashToken(kind TokenKind, token string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(tokenHashDomain))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(kind))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(token))
	return hex.EncodeToString(h.Sum(nil))
}
