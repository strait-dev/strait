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
	TokenKindSupportKey   TokenKind = "support_key"
)

const tokenHashDomain = "strait/token/v1"

// HashToken returns the lower-case hex SHA-256 of a high-entropy secret under
// the label of its kind. It is deterministic so the hash can be indexed. It is
// not for low-entropy values: use HashHiddenField for those.
var tokenHashSeparator = []byte{0}

func HashToken(kind TokenKind, token string) string {
	// The hash state and its write buffer come from the same scratch pool as
	// HMAC, so hashing an API key on every request does not allocate a
	// sha256.Digest or convert each part to a byte slice.
	scratch := takeHMACScratch()
	h := scratch.hash
	h.Reset()
	hmacWriteString(scratch, tokenHashDomain)
	_, _ = h.Write(tokenHashSeparator)
	hmacWriteString(scratch, string(kind))
	_, _ = h.Write(tokenHashSeparator)
	hmacWriteString(scratch, token)
	h.Sum(scratch.inner[:0])
	h.Reset()
	var out [sha256.Size * 2]byte
	hex.Encode(out[:], scratch.inner[:])
	hmacScratchPool.Put(scratch)
	return string(out[:])
}
