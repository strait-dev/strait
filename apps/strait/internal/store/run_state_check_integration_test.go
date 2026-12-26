//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

func TestRunStateChecksRejectBadRows(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-run-state-check"))
	run := baseRun(job, newID())
	require.NoError(t, q.CreateRun(ctx, run))

	rejects := func(t *testing.T, statement string) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, statement, run.ID)
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr, "%s: error = %v", statement, err)
		assert.Equal(t, "23514", pgErr.Code, statement)
	}

	for _, retired := range []string{"delayed", "dequeued", "executing", "crashed", "system_failed", "replay_staged"} {
		t.Run("the retired state "+retired+" is rejected", func(t *testing.T) {
			rejects(t, "UPDATE runs SET state = '"+retired+"' WHERE id = $1")
		})
	}

	t.Run("failed and dead_letter require a failure reason", func(t *testing.T) {
		rejects(t, "UPDATE runs SET state = 'failed' WHERE id = $1")
		rejects(t, "UPDATE runs SET state = 'dead_letter' WHERE id = $1")
	})

	t.Run("a state that is not a failure carries no reason", func(t *testing.T) {
		rejects(t, "UPDATE runs SET failure_reason = 'job_error' WHERE id = $1")
	})

	t.Run("code_changed belongs to dead_letter only", func(t *testing.T) {
		rejects(t, "UPDATE runs SET state = 'failed', failure_reason = 'code_changed' WHERE id = $1")
	})

	t.Run("an unknown reason is rejected", func(t *testing.T) {
		rejects(t, "UPDATE runs SET state = 'failed', failure_reason = 'transient' WHERE id = $1")
	})
}
