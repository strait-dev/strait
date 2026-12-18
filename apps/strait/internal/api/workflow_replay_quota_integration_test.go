//go:build integration

package api

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/workflows"
)

// REST-542: the replay of a dead workflow run is a run like any other to the quotas of its project: at the quota it is
// answered 429 and nothing is made, and with room it starts.
func TestREST542_AWorkflowReplayAtTheRunQuota(t *testing.T) {
	a := newBigInputAPI(t)
	queries, ok := a.srv.store.(*store.Queries)
	require.True(t, ok)
	replays, err := workflows.NewReplays(queries, store.WorkflowReplayRunCreator(
		func(ctx context.Context, tx store.DBTX, run *domain.WorkflowRun) error {
			return a.queue.WorkflowRunCreatedInTx(ctx, tx, queue.WorkflowRunReady{
				RunID: run.ID, ProjectID: run.ProjectID, Priority: run.Priority, Mode: run.DispatchMode,
			})
		}))
	require.NoError(t, err)
	a.srv.SetWorkflowReplays(replays)
	for range 2 {
		rec := a.send(http.MethodPost, "/v1/workflows/"+a.workflow+"/trigger", `{"payload":{}}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	}
	var dead string
	require.NoError(t, a.db.Pool.QueryRow(t.Context(), `
		UPDATE runs SET state = 'dead_letter', failure_reason = 'job_error', finished_at = now()
		WHERE id = (SELECT min(id::text)::uuid FROM runs WHERE project_id = $1 AND kind = 'workflow') RETURNING id::text`, a.project).Scan(&dead))
	limit := 1
	a.srv.quotaCache = newQuotaCache(time.Nanosecond, func(_ context.Context, projectID string) (*store.ProjectQuota, error) {
		return &store.ProjectQuota{ProjectID: projectID, MaxQueuedRuns: limit}, nil
	})
	setLimit := func(n int) {
		limit = n
		_, err := a.db.Pool.Exec(t.Context(), `INSERT INTO project_settings (project_id, max_queued_runs) VALUES ($1, $2)
			ON CONFLICT (project_id) DO UPDATE SET max_queued_runs = $2`, a.project, n)
		require.NoError(t, err)
	}
	replayed := func() int { return a.count(t, `SELECT count(*) FROM runs WHERE replay_of_run_id = $1`, dead) }

	setLimit(1)
	rec := a.send(http.MethodPost, "/v1/workflows/runs/"+dead+"/replay", `{}`)
	assert.Equal(t, http.StatusTooManyRequests, rec.Code, rec.Body.String())
	assert.Zero(t, replayed())

	setLimit(2)
	rec = a.send(http.MethodPost, "/v1/workflows/runs/"+dead+"/replay", `{}`)
	assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, 1, replayed())
}
