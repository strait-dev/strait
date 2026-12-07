package domain

import (
	"crypto/sha256"
	"encoding/binary"
)

// CanaryBucket places a run in one of 100 buckets by its idempotency key, or by
// its id when it has none. A canary sends the buckets below its traffic percent
// to the target version, so the same key always lands on the same side of a split.
func CanaryBucket(key string) int {
	sum := sha256.Sum256([]byte(key))
	return int(binary.BigEndian.Uint64(sum[:8]) % 100)
}
