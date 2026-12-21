package crypto

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

// HashAPIKey returns the stored form of a raw API key. This is the single
// canonical hashing function for API keys: the HTTP API, the gRPC worker plane,
// key auto-rotation, and the pentest seeding tool all delegate to it so their
// hashes cannot silently diverge (a divergence would make seeded or worker keys
// unauthable against the rest of the system).
func HashAPIKey(key string) string {
	return HashToken(TokenKindAPIKey, key)
}

// apiKeyRandomBytes is the entropy of a new API key: 256 bits.
const apiKeyRandomBytes = 32

// NewAPIKey returns a new raw API key: "strait_" and 64 hex characters of random bytes. The HTTP API and the
// development seed make their keys with it, so every key has the shape the secret scanners look for.
func NewAPIKey() (string, error) {
	b := make([]byte, apiKeyRandomBytes)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate api key: %w", err)
	}
	return "strait_" + hex.EncodeToString(b), nil
}
