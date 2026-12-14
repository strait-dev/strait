package crypto

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
)

// SHA256String returns the SHA-256 digest of s without copying s to a byte
// slice. The pooled hash state keeps the call free of the digest allocation.
func SHA256String(s string) [sha256.Size]byte {
	scratch := takeHMACScratch()
	h := scratch.hash
	h.Reset()
	hmacWriteString(scratch, s)
	h.Sum(scratch.inner[:0])
	h.Reset()
	var sum [sha256.Size]byte
	copy(sum[:], scratch.inner[:])
	hmacScratchPool.Put(scratch)
	return sum
}

// SHA256Hex returns the lower-case hex SHA-256 digest of data.
func SHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// SHA256HexReader returns the lower-case hex SHA-256 digest of everything r
// yields. It gives the same result as SHA256Hex over the same bytes however
// the reader splits them.
func SHA256HexReader(r io.Reader) (string, error) {
	h := sha256.New()
	if _, err := io.Copy(h, r); err != nil {
		return "", fmt.Errorf("hash stream: %w", err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
