//go:build integration

package store_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// The claim of a key stores the hash of the request that made it, and a request
// with another hash is told so whether the first is still running or done.
func TestIdempotencyKeyHoldsItsRequestHash(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	q.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	scope := scopedProject(newID())

	acquire := func(t *testing.T, key, hash string, ttl time.Duration) (string, []byte) {
		t.Helper()
		status, _, _, body, err := q.TryAcquireIdempotencyKey(ctx, scope, key, hash, ttl)
		require.NoError(t, err)
		return status, body
	}

	t.Run("REST-061 another hash is a mismatch while the key is pending", func(t *testing.T) {
		status, _ := acquire(t, "pending", "hash-a", time.Hour)
		require.Equal(t, store.IdempotencyAcquired, status)

		status, _ = acquire(t, "pending", "hash-b", time.Hour)
		assert.Equal(t, store.IdempotencyMismatch, status)
		status, _ = acquire(t, "pending", "hash-a", time.Hour)
		assert.Equal(t, store.IdempotencyPending, status)
	})

	t.Run("REST-061 SEC-065 another hash never gets the stored response", func(t *testing.T) {
		status, _ := acquire(t, "done", "hash-a", time.Hour)
		require.Equal(t, store.IdempotencyAcquired, status)
		require.NoError(t, q.CompleteIdempotencyKey(ctx, scope, "done", http.StatusCreated, nil, []byte(`{"id":"1"}`)))

		status, body := acquire(t, "done", "hash-b", time.Hour)
		assert.Equal(t, store.IdempotencyMismatch, status)
		assert.Empty(t, body)

		status, body = acquire(t, "done", "hash-a", time.Hour)
		assert.Equal(t, store.IdempotencyComplete, status)
		assert.JSONEq(t, `{"id":"1"}`, string(body))
	})

	t.Run("a claim without a hash is not compared", func(t *testing.T) {
		status, _ := acquire(t, "unhashed", "", time.Hour)
		require.Equal(t, store.IdempotencyAcquired, status)
		status, _ = acquire(t, "unhashed", "hash-a", time.Hour)
		assert.Equal(t, store.IdempotencyPending, status)
	})

	t.Run("an expired key takes the hash of the next request", func(t *testing.T) {
		status, _ := acquire(t, "expired", "hash-a", -time.Minute)
		require.Equal(t, store.IdempotencyAcquired, status)

		status, _ = acquire(t, "expired", "hash-b", time.Hour)
		require.Equal(t, store.IdempotencyAcquired, status)
		status, _ = acquire(t, "expired", "hash-a", time.Hour)
		assert.Equal(t, store.IdempotencyMismatch, status)
	})
}
