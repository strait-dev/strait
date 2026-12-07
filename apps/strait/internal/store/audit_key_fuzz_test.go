package store_test

import (
	"testing"

	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// FuzzDeriveAuditSigningKey asserts that DeriveAuditSigningKey is total
// for any input secret: empty returns an error, anything else returns a
// 32-byte key deterministically. Never panics.
func FuzzDeriveAuditSigningKey(f *testing.F) {
	seeds := []string{
		"",
		"a",
		"secret",
		"01HXABCXYZ1234567890ABCDEF",
		"very-long-secret-with-unicode-\u00e9\u00e8\u00e7-\u4e2d\u6587",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, secret string) {
		key, err := store.DeriveAuditSigningKey(secret)
		if secret == "" {
			assert.Error(t, err)

			return
		}
		require.NoError(t, err)
		assert.Len(t, key, 32)

		// Determinism: same input produces same key.
		key2, _ := store.DeriveAuditSigningKey(secret)
		assert.Equal(t, string(key2), string(
			key))
	})
}
