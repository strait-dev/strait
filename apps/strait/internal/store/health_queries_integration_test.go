//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

func TestREST170_HealthQueriesDoNotGrowWithTheBacklog(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-health-queries"))
	for range 5 {
		run := baseRun(job, newID())
		run.Status = domain.RunStateQueued
		require.NoError(t, q.CreateRun(ctx, run))
	}

	t.Run("REST-170 the database check answers", func(t *testing.T) {
		require.NoError(t, q.Ping(ctx))
	})

	t.Run("REST-170 the queued count stops at its limit", func(t *testing.T) {
		counted, err := q.QueuedRunsUpTo(ctx, 3)

		require.NoError(t, err)
		assert.EqualValues(t, 3, counted)
	})

	t.Run("REST-170 a short backlog is counted exactly", func(t *testing.T) {
		counted, err := q.QueuedRunsUpTo(ctx, 100)

		require.NoError(t, err)
		assert.EqualValues(t, 5, counted)
	})
}
