//go:build integration

package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// bulkTriggerRequestTx runs handleBulkTriggerJob the way the router does for a
// project-scoped caller: inside the request transaction that rlsTxMiddleware
// opens, with the caller's project and actor on the context. It returns the
// handler error and the status the middleware sent, which for a refusal is the
// error's own: the middleware rolls back on a client error.
func bulkTriggerRequestTx(t *testing.T, srv *Server, projectID, jobID string, items []BulkTriggerItem) (*BulkTriggerJobOutput, int, error) {
	t.Helper()
	var out *BulkTriggerJobOutput
	var handlerErr error
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		out, handlerErr = srv.handleBulkTriggerJob(r.Context(), &BulkTriggerJobInput{
			JobID: jobID,
			Body:  BulkTriggerRequest{Items: items},
		})
		if handlerErr != nil {
			// The request transaction rolls back on a 4xx, so the status must be the real one.
			status := http.StatusInternalServerError
			if statusErr, ok := errors.AsType[huma.StatusError](handlerErr); ok {
				status = statusErr.GetStatus()
			}
			w.WriteHeader(status)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs/"+jobID+"/bulk-trigger", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, projectID)
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:bulk-trigger-test")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req.WithContext(ctx))
	return out, rec.Code, handlerErr
}

func TestBulkTriggerRequestTx(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	st := store.NewWithContextRouting(appRoleScopedPool(t, db))
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "test-secret-value",
			MaxBulkTriggerItems: 500,
			JWTSigningKey:       testJWTSigningKey,
		},
		Store:  st,
		Queue:  newTriggerLimitPgQueQueue(t, db),
		TxPool: appRoleScopedPool(t, db),
	})
	closeOnCleanup(t, srv)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-bulk-trigger-tx", Name: "bulk trigger tx project"}))
	job := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})

	t.Run("strait-v2-plan#11 a bulk trigger scoped to a project creates its batch and runs", func(t *testing.T) {
		out, status, err := bulkTriggerRequestTx(t, srv, projectID, job.ID, []BulkTriggerItem{
			{Payload: []byte(`{"n":1}`)},
			{Payload: []byte(`{"n":2}`)},
			{Payload: []byte(`{"n":3}`)},
		})
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, status)
		require.NotNil(t, out)
		assert.Equal(t, 3, out.Body.Created)

		var batchRuns int
		require.NoError(t, db.Pool.QueryRow(ctx,
			`SELECT count(*) FROM runs WHERE batch_id = $1 AND project_id = $2`,
			out.Body.BatchID, projectID).Scan(&batchRuns))
		assert.Equal(t, 3, batchRuns, "every run of the batch is stored with the batch id")

		var itemCount, created int
		require.NoError(t, db.Pool.QueryRow(ctx,
			`SELECT item_count, created_count FROM batch_operations WHERE id = $1`,
			out.Body.BatchID).Scan(&itemCount, &created))
		assert.Equal(t, 3, itemCount)
		assert.Equal(t, 3, created)
	})

	t.Run("strait-v2-plan#11 a rejected bulk trigger stores no run", func(t *testing.T) {
		var before int
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE project_id = $1`, projectID).Scan(&before))

		_, status, err := bulkTriggerRequestTx(t, srv, projectID, job.ID, []BulkTriggerItem{
			{Payload: []byte(`{"n":1}`)},
			{Payload: []byte(`{"n":2}`), IdempotencyKey: string(make([]byte, maxIdempotencyKeyLength+1))},
		})
		require.Error(t, err)
		assert.Equal(t, http.StatusBadRequest, status)

		var after int
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE project_id = $1`, projectID).Scan(&after))
		assert.Equal(t, before, after, "a rejected bulk trigger stores no run")
	})

	t.Run("strait-v2-plan#11 a repeated idempotency key in one batch makes one run", func(t *testing.T) {
		out, status, err := bulkTriggerRequestTx(t, srv, projectID, job.ID, []BulkTriggerItem{
			{Payload: []byte(`{"n":1}`), IdempotencyKey: "bulk-same-key"},
			{Payload: []byte(`{"n":2}`), IdempotencyKey: "bulk-same-key"},
		})
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, status)
		require.Len(t, out.Body.Results, 2)
		assert.Equal(t, 1, out.Body.Created)
		assert.True(t, out.Body.Results[1].IdempotencyHit)
		assert.Equal(t, out.Body.Results[0].ID, out.Body.Results[1].ID)

		var stored int
		require.NoError(t, db.Pool.QueryRow(ctx,
			`SELECT count(*) FROM runs WHERE project_id = $1 AND idempotency_key = 'bulk-same-key'`,
			projectID).Scan(&stored))
		assert.Equal(t, 1, stored)
	})

	t.Run("RUNS-241 one invalid item refuses the whole request and the error names it", func(t *testing.T) {
		past := time.Now().Add(-time.Hour)
		var before int
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE project_id = $1`, projectID).Scan(&before))

		// The first item carries a key, so it is written before the second is validated.
		_, status, err := bulkTriggerRequestTx(t, srv, projectID, job.ID, []BulkTriggerItem{
			{Payload: []byte(`{"n":1}`), IdempotencyKey: "runs-241"},
			{Payload: []byte(`{"n":2}`), ScheduledAt: &past},
		})
		require.Error(t, err)
		assert.Equal(t, http.StatusBadRequest, status)
		assert.Contains(t, err.Error(), "item 1")

		var after, keys, batches int
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE project_id = $1`, projectID).Scan(&after))
		assert.Equal(t, before, after, "the valid earlier item is not kept")
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*) FROM trigger_keys WHERE project_id = $1 AND key = 'runs-241'`, projectID).Scan(&keys))
		assert.Zero(t, keys, "the key of the rolled back item is free")
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*) FROM batch_operations WHERE project_id = $1 AND created_count = 0`, projectID).Scan(&batches))
		assert.Zero(t, batches, "a refused request leaves no batch operation behind")
	})

	t.Run("strait-v2-plan#11 a bulk trigger under a queued run quota stores its runs on the guard transaction", func(t *testing.T) {
		quotaProject := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
		require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: quotaProject, OrgID: "org-bulk-trigger-tx", Name: "bulk trigger quota project"}))
		_, err := db.Pool.Exec(ctx, `INSERT INTO project_settings (project_id, max_queued_runs) VALUES ($1, 10)`, quotaProject)
		require.NoError(t, err)
		quotaJob := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &quotaProject})

		out, status, err := bulkTriggerRequestTx(t, srv, quotaProject, quotaJob.ID, []BulkTriggerItem{
			{Payload: []byte(`{"n":1}`)},
			{Payload: []byte(`{"n":2}`)},
		})
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, status)
		assert.Equal(t, 2, out.Body.Created)

		var stored int
		require.NoError(t, db.Pool.QueryRow(ctx,
			`SELECT count(*) FROM runs WHERE batch_id = $1`, out.Body.BatchID).Scan(&stored))
		assert.Equal(t, 2, stored)
	})

	t.Run("TRIG-103 an item with an unmet dependency is stored waiting in the batch", func(t *testing.T) {
		// The quota project writes on the admission guard's transaction, the other on the request's.
		for name, quota := range map[string]bool{"request transaction": false, "guard transaction": true} {
			t.Run(name, func(t *testing.T) {
				project := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
				require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-bulk-trigger-tx", Name: "bulk dependency project"}))
				if quota {
					_, err := db.Pool.Exec(ctx, `INSERT INTO project_settings (project_id, max_queued_runs) VALUES ($1, 10)`, project)
					require.NoError(t, err)
				}
				upstreamSlug, downstreamSlug := "upstream", "downstream"
				upstream := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &project, Slug: &upstreamSlug})
				downstream := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &project, Slug: &downstreamSlug})
				require.NoError(t, st.CreateJobDependency(ctx, &domain.JobDependency{
					JobID: downstream.ID, DependsOnJobID: upstream.ID, Condition: "completed",
				}))

				out, status, err := bulkTriggerRequestTx(t, srv, project, downstream.ID, []BulkTriggerItem{
					{Payload: []byte(`{"dependency_key":"order-1"}`)},
					{Payload: []byte(`{"dependency_key":"order-2"}`), IdempotencyKey: "held-key"},
				})
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, status)
				assert.Equal(t, 2, out.Body.Created)

				var waiting int
				require.NoError(t, db.Pool.QueryRow(ctx,
					`SELECT count(*) FROM runs WHERE batch_id = $1 AND state = 'waiting' AND metadata->>'dependency_key' LIKE 'order-%'`,
					out.Body.BatchID).Scan(&waiting))
				assert.Equal(t, 2, waiting)

				again, _, err := bulkTriggerRequestTx(t, srv, project, downstream.ID, []BulkTriggerItem{
					{Payload: []byte(`{"dependency_key":"order-2"}`), IdempotencyKey: "held-key"},
				})
				require.NoError(t, err)
				assert.True(t, again.Body.Results[0].IdempotencyHit, "the held run keeps its key")
				assert.Equal(t, out.Body.Results[1].ID, again.Body.Results[0].ID)
			})
		}
	})
}
