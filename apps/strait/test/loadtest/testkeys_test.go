//go:build loadtest && integration

package loadtest

import (
	"crypto/rand"
	"encoding/hex"
)

// The keys are generated once per test binary. This avoids hardcoded keys that
// trigger secret scanners.
var (
	testJWTSigningKey = randomKey(32)
	testEncryptionKey = randomKey(16)
)

// randomKey returns n random bytes as 2n hexadecimal characters.
func randomKey(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic("failed to generate test key: " + err.Error())
	}
	return hex.EncodeToString(b)
}
