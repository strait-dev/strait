//go:build integration

package store_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

func TestDISP188_IdleCircuitsAreSwept(t *testing.T) {
	ctx := t.Context()
	mustClean(t, ctx)
	q := store.New(testDB.Pool)
	system := store.NewSystemScope("sweep_test")
	circuit := func(key, state, idle, until string) {
		sweepExec(t, ctx, `
			INSERT INTO endpoint_circuit_state (endpoint_url, state, consecutive_failures, half_open_until, updated_at)
			VALUES ($1, $2, 3, now() + $4::interval, now() - $3::interval)`, key, state, idle, until)
	}
	circuit("endpoint:closed-idle", "closed", "31 days", "-31 days")
	circuit("endpoint:closed-used", "closed", "29 days", "-29 days")
	circuit("endpoint:open-idle", "open", "31 days", "-31 days")
	circuit("endpoint:open-holding", "open", "31 days", "1 hour")
	sweepExec(t, ctx, `UPDATE endpoint_circuit_state SET half_open_until = NULL WHERE state = 'closed'`)

	one, err := q.SweepIdleCircuits(ctx, system, 1)
	require.NoError(t, err)
	assert.EqualValues(t, 1, one, "a pass takes no more than its limit")
	rest, err := q.SweepIdleCircuits(ctx, system, 100)
	require.NoError(t, err)
	assert.EqualValues(t, 1, rest)

	for key, kept := range map[string]int{
		"endpoint:closed-idle": 0, "endpoint:closed-used": 1, "endpoint:open-idle": 0, "endpoint:open-holding": 1,
	} {
		assert.Equal(t, kept, sweepCount(t, ctx, `SELECT count(*) FROM endpoint_circuit_state WHERE endpoint_url = $1`, key), key)
	}
}
