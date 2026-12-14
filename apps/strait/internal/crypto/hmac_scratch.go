package crypto

import (
	"crypto/sha256"
	"hash"
	"sync"
)

// hmacScratch is the reusable state of the HMAC helpers. Its buffers live on
// the heap once per pool entry, so slices handed to the hash.Hash interface do
// not escape on every call.
type hmacScratch struct {
	hash  hash.Hash
	key   [sha256.BlockSize]byte
	pad   [sha256.BlockSize]byte
	inner [sha256.Size]byte
	outer [sha256.BlockSize + sha256.Size]byte
	stamp [sha256.BlockSize]byte
}

var hmacScratchPool = sync.Pool{New: func() any { return &hmacScratch{hash: sha256.New()} }}

func hmacBeginString(secret string) *hmacScratch {
	s := hmacScratchPool.Get().(*hmacScratch)
	clear(s.key[:])
	if len(secret) > sha256.BlockSize {
		sum := sha256.Sum256([]byte(secret))
		copy(s.key[:], sum[:])
	} else {
		copy(s.key[:], secret)
	}
	for i := range s.key {
		s.pad[i] = s.key[i] ^ 0x36
	}
	s.hash.Reset()
	_, _ = s.hash.Write(s.pad[:])
	return s
}

func hmacBegin(key []byte) *hmacScratch {
	s := hmacScratchPool.Get().(*hmacScratch)
	clear(s.key[:])
	if len(key) > sha256.BlockSize {
		sum := sha256.Sum256(key)
		copy(s.key[:], sum[:])
	} else {
		copy(s.key[:], key)
	}
	for i := range s.key {
		s.pad[i] = s.key[i] ^ 0x36
	}
	s.hash.Reset()
	_, _ = s.hash.Write(s.pad[:])
	return s
}

func hmacEnd(s *hmacScratch) [sha256.Size]byte {
	s.hash.Sum(s.inner[:0])
	s.hash.Reset()
	for i := range s.key {
		s.pad[i] = s.key[i] ^ 0x5c
	}
	copy(s.outer[:sha256.BlockSize], s.pad[:])
	copy(s.outer[sha256.BlockSize:], s.inner[:])
	sum := sha256.Sum256(s.outer[:])
	hmacScratchPool.Put(s)
	return sum
}

// hmacWriteString writes value to the scratch hash without converting it to a
// heap byte slice.
func hmacWriteString(s *hmacScratch, value string) {
	for len(value) > 0 {
		n := copy(s.stamp[:], value)
		_, _ = s.hash.Write(s.stamp[:n])
		value = value[n:]
	}
}
