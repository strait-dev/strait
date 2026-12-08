//go:build integration

package queue_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The claim reaches runs by the ids its ready events name. A row level security
// policy adds a condition to that read; it must not turn it into a scan of the
// table.
func TestClaimUsesItsIndexUnderRowLevelSecurity(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)
	q := mustQueue(t)
	projectID := testutil.ID("project-claim-plan")
	job := mustCreateJob(t, ctx, st, projectID)

	runs := make([]*domain.JobRun, 2000)
	for i := range runs {
		runs[i] = &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID}
	}
	_, err := q.EnqueueBatch(ctx, runs)
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(ctx, `ANALYZE runs, jobs`)
	require.NoError(t, err)

	ids := make([]string, 10)
	generations := make([]int64, len(ids))
	for i := range ids {
		ids[i], generations[i] = runs[i].ID, 1
	}

	explain := func(t *testing.T, scope string) string {
		t.Helper()
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		_, err = tx.Exec(ctx, `SET LOCAL ROLE strait_app`)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, `SELECT set_config('app.current_project_id', $1, true)`, scope)
		require.NoError(t, err)

		rows, err := tx.Query(ctx, `EXPLAIN (COSTS OFF) `+queue.ClaimSQLForTest,
			ids, generations, len(ids), string(domain.ExecutionModeHTTP), "",
			[]string{}, []string{}, []string{}, time.Minute)
		require.NoError(t, err)
		lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)
		return strings.Join(lines, "\n")
	}

	for name, scope := range map[string]string{
		// The claim runs with no project, which the policy lets through.
		"DB-099 the claim of every project uses the index with row level security on": "",
		"DB-099 a claim held to one project uses the index too":                       projectID,
	} {
		t.Run(name, func(t *testing.T) {
			plan := explain(t, scope)
			require.Contains(t, plan, "app.current_project_id", "the policy is part of the plan:\n%s", plan)
			assert.NotContains(t, plan, "Seq Scan on runs", plan)
			assert.Contains(t, plan, "runs_pkey", plan)
		})
	}
}
