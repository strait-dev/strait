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
	"strait/internal/testutil"
)

// idempotencyAnswerBound is how long an answer may take while another session
// keeps a lock of the key for the whole test.
const idempotencyAnswerBound = 2 * time.Second

// holdAdvisoryLocks keeps the locks in a transaction of another session until
// the test ends.
func holdAdvisoryLocks(t *testing.T, locks ...int64) {
	t.Helper()
	tx, err := testDB.Pool.Begin(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	for _, lock := range locks {
		_, err = tx.Exec(context.Background(), "SELECT pg_advisory_xact_lock($1)", lock)
		require.NoError(t, err)
	}
}

func TestIdempotency_LockOfAnotherKey(t *testing.T) {
	cleanIdempotencyKeys(t, context.Background())
	q := mustStore(t)

	for name, held := range map[string]int{"first": 0, "second": 1} {
		t.Run("REST-443 a key whose "+name+" lock another key holds is taken, not refused", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), idempotencyAnswerBound)
			defer cancel()
			projectID := testutil.ID("proj-shared-lock-" + newID())
			holdAdvisoryLocks(t, store.IdempotencyLocksForTest(projectID, "order-1")[held])

			status, _, _, _, err := q.TryAcquireIdempotencyKey(ctx, scopedProject(projectID), "order-1", "", time.Minute)
			require.NoError(t, err)
			assert.Equal(t, store.IdempotencyAcquired, status)

			status, _, _, _, err = q.TryAcquireIdempotencyKey(ctx, scopedProject(projectID), "order-1", "", time.Minute)
			require.NoError(t, err)
			assert.Equal(t, store.IdempotencyPending, status, "the key now has an owner, whoever holds the lock")
		})
	}
}

// A replay holds the key's locks until its response is sent, so a second replay
// must not read them as a request in progress.
func TestIdempotency_ReplayWhileAnotherReplayHoldsTheLocks(t *testing.T) {
	cleanIdempotencyKeys(t, context.Background())
	q := mustStore(t)
	q.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	ctx, cancel := context.WithTimeout(t.Context(), idempotencyAnswerBound)
	defer cancel()
	projectID := testutil.ID("proj-replays-" + newID())
	scope := scopedProject(projectID)
	status, _, _, _, err := q.TryAcquireIdempotencyKey(ctx, scope, "order-1", "body-1", time.Minute)
	require.NoError(t, err)
	require.Equal(t, store.IdempotencyAcquired, status)
	require.NoError(t, q.CompleteIdempotencyKey(ctx, scope, "order-1", http.StatusCreated, nil, []byte(`{"id":"run-1"}`)))
	locks := store.IdempotencyLocksForTest(projectID, "order-1")
	holdAdvisoryLocks(t, locks[:]...)

	t.Run("REST-444 the same request is replayed", func(t *testing.T) {
		status, code, _, body, err := q.TryAcquireIdempotencyKey(ctx, scope, "order-1", "body-1", time.Minute)
		require.NoError(t, err)
		assert.Equal(t, store.IdempotencyComplete, status)
		assert.Equal(t, http.StatusCreated, code)
		assert.JSONEq(t, `{"id":"run-1"}`, string(body))
	})

	t.Run("REST-444 a different request is refused", func(t *testing.T) {
		status, _, _, body, err := q.TryAcquireIdempotencyKey(ctx, scope, "order-1", "body-2", time.Minute)
		require.NoError(t, err)
		assert.Equal(t, store.IdempotencyMismatch, status)
		assert.Empty(t, body)
	})
}
