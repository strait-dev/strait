package store

import (
	"bytes"
	"slices"
	"sync"
)

type auditSigningKeyCacheKey struct {
	projectID string
	epoch     int
}

// openedSigningKey is a signing key and the stored row it was opened from.
type openedSigningKey struct {
	material []byte
	key      []byte
}

// auditSigningKeyCache saves opening a stored signing key again for every append. It
// never says which key an epoch has, only what the key of a stored row opens to. A row is
// sealed with a random nonce, so a key from a transaction that rolled back matches no row
// that another transaction stores later.
type auditSigningKeyCache struct {
	mu   sync.RWMutex
	keys map[auditSigningKeyCacheKey]openedSigningKey
}

func newAuditSigningKeyCache() *auditSigningKeyCache {
	return &auditSigningKeyCache{
		keys: make(map[auditSigningKeyCacheKey]openedSigningKey),
	}
}

// Get returns the key that was opened from material, the row the caller has read.
func (c *auditSigningKeyCache) Get(projectID string, epoch int, material []byte) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.RLock()
	opened, ok := c.keys[auditSigningKeyCacheKey{projectID: projectID, epoch: epoch}]
	c.mu.RUnlock()
	if !ok || !bytes.Equal(opened.material, material) {
		return nil, false
	}
	return slices.Clone(opened.key), true
}

func (c *auditSigningKeyCache) Set(projectID string, epoch int, material, key []byte) {
	if c == nil || key == nil {
		return
	}
	opened := openedSigningKey{material: slices.Clone(material), key: slices.Clone(key)}
	c.mu.Lock()
	c.keys[auditSigningKeyCacheKey{projectID: projectID, epoch: epoch}] = opened
	c.mu.Unlock()
}

func (c *auditSigningKeyCache) Clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.keys = make(map[auditSigningKeyCacheKey]openedSigningKey)
	c.mu.Unlock()
}
