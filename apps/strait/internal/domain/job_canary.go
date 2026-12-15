package domain

import (
	"crypto/sha256"
	"encoding/binary"
)

// CanaryBucket places a run in one of 100 buckets by its idempotency key, or by
// its id when it has none. A canary sends the buckets below its traffic percent
// to the target version, so the same key always lands on the same side of a split.
func CanaryBucket(key string) int {
	// A run and idempotency key is normally a UUID. Copying it into a stack
	// buffer keeps the per-run hash free of the []byte(key) allocation; longer
	// caller keys still take the plain conversion.
	var buf [64]byte
	var sum [sha256.Size]byte
	if len(key) <= len(buf) {
		n := copy(buf[:], key)
		sum = sha256.Sum256(buf[:n])
	} else {
		sum = sha256.Sum256([]byte(key))
	}
	return int(binary.BigEndian.Uint64(sum[:8]) % 100)
}
