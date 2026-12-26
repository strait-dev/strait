//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// earlierRotationLock stands for the lock an earlier release rotates under.
const earlierRotationLock = int64(424_242)

func dueRotationKey(project string, since time.Duration) *domain.APIKey {
	days, due := 1, time.Now().Add(-since)
	key := rotationKey(project)
	key.RotationIntervalDays, key.NextRotationAt = &days, &due
	key.RotationWebhookURL = "https://example.com/rotate"
	return key
}

func claimRotations(t *testing.T, ctx context.Context, q *store.Queries, limit int) []domain.APIKey {
	t.Helper()
	keys, err := q.ClaimAPIKeysDueRotation(ctx, store.NewSystemScope("test"), earlierRotationLock, limit)
	require.NoError(t, err)
	return keys
}

// The keys of one project that can never rotate do not keep the key of another project from its turn.
func TestClaimAPIKeysDueRotation_SEC105_ProjectsTakeTurns(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	noisy, quiet := testutil.ID("proj-noisy-"+newID()), testutil.ID("proj-quiet-"+newID())
	for range 100 {
		require.NoError(t, q.CreateAPIKey(ctx, dueRotationKey(noisy, 24*time.Hour)))
	}
	waiting := dueRotationKey(quiet, time.Hour)
	require.NoError(t, q.CreateAPIKey(ctx, waiting))

	first := claimRotations(t, ctx, q, 10)

	require.Len(t, first, 10)
	assert.Contains(t, lo.Map(first, func(k domain.APIKey, _ int) string { return k.ID }), waiting.ID,
		"the quiet project has its turn in the first claim")

	seen := map[string]int{}
	for _, k := range first {
		seen[k.ID]++
	}
	for range 10 {
		for _, k := range claimRotations(t, ctx, q, 10) {
			seen[k.ID]++
		}
	}
	assert.Len(t, seen, 101, "every key has its turn")
	assert.Equal(t, 101, lo.Sum(lo.Values(seen)), "no key is claimed twice while its claim holds")
}

func TestClaimAPIKeysDueRotation_SEC105_AKeyThatFailedWaitsLonger(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	key := dueRotationKey(testutil.ID("proj-failing-"+newID()), time.Hour)
	require.NoError(t, q.CreateAPIKey(ctx, key))

	var waits []time.Duration
	for range 9 {
		require.Len(t, claimRotations(t, ctx, q, 10), 1)
		assert.Empty(t, claimRotations(t, ctx, q, 10), "the key is off the list while it waits")
		var seconds float64
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT EXTRACT(EPOCH FROM next_rotation_at - now())::float8 FROM api_keys WHERE id = $1`, key.ID).Scan(&seconds))
		waits = append(waits, time.Duration(seconds*float64(time.Second)).Round(time.Minute))
		_, err := testDB.Pool.Exec(ctx, `UPDATE api_keys SET next_rotation_at = now() WHERE id = $1`, key.ID)
		require.NoError(t, err)
	}

	assert.Equal(t, []time.Duration{
		5 * time.Minute, 10 * time.Minute, 20 * time.Minute, 40 * time.Minute, 80 * time.Minute,
		160 * time.Minute, 320 * time.Minute, 6 * time.Hour, 6 * time.Hour,
	}, waits)
}

// An earlier release reads the due keys and rotates them one by one under its lock, and has no claim of a key.
func TestClaimAPIKeysDueRotation_SEC106_AnEarlierReleaseRotatesBeside(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	key := dueRotationKey(testutil.ID("proj-deploy-"+newID()), time.Hour)
	require.NoError(t, q.CreateAPIKey(ctx, key))
	earlierReads := func() (n int) {
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT count(*) FROM api_keys
			WHERE rotation_interval_days IS NOT NULL AND next_rotation_at <= now()
			  AND revoked_at IS NULL AND replaced_by_key_id IS NULL`).Scan(&n))
		return n
	}
	earlier, err := testDB.Pool.Acquire(ctx)
	require.NoError(t, err)
	defer earlier.Release()
	_, err = earlier.Exec(ctx, `SELECT pg_advisory_lock($1)`, earlierRotationLock)
	require.NoError(t, err)

	require.Equal(t, 1, earlierReads())
	assert.Empty(t, claimRotations(t, ctx, q, 10), "the earlier release may have the key in its list")
	assert.Equal(t, 1, earlierReads(), "a claim that takes nothing changes nothing")

	_, err = earlier.Exec(ctx, `SELECT pg_advisory_unlock($1)`, earlierRotationLock)
	require.NoError(t, err)
	assert.Len(t, claimRotations(t, ctx, q, 10), 1)
	assert.Zero(t, earlierReads(), "the earlier release does not see a claimed key")
	var free bool
	require.NoError(t, earlier.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, earlierRotationLock).Scan(&free))
	assert.True(t, free, "the claim does not hold the lock of the run recovery")
	_, err = earlier.Exec(ctx, `SELECT pg_advisory_unlock_all()`)
	require.NoError(t, err)
}
