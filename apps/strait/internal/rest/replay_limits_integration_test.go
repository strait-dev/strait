//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
)

// A replay starts a run, so it passes the limits a trigger of the same job passes.
func TestLimits_ReplayHoldsTheLimitsOfATrigger(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)

	type fixture struct {
		srv       *Server
		st        *store.Queries
		projectID string
		job       *domain.Job
	}
	setup := func(t *testing.T) fixture {
		t.Helper()
		require.NoError(t, db.CleanTables(ctx))
		st := store.NewWithContextRouting(appRoleScopedPool(t, db))
		srv := NewServer(ServerDeps{
			Config: &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
			Store:  st,
			Queue:  newTriggerLimitPgQueQueue(t, db),
		})
		closeOnCleanup(t, srv)
		withRunControls(t, srv)
		projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
		_, err := db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, 'replay limit project')`, projectID)
		require.NoError(t, err)
		job := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
		return fixture{srv: srv, st: st, projectID: projectID, job: job}
	}
	ended := func(t *testing.T, f fixture, state string) string {
		t.Helper()
		id := uuid.Must(uuid.NewV7()).String()
		run := &domain.JobRun{ID: id, JobID: f.job.ID, ProjectID: f.projectID, Status: domain.RunStateQueued, Attempt: 1, TriggeredBy: domain.TriggerManual}
		require.NoError(t, f.st.CreateRun(ctx, run))
		_, err := db.Pool.Exec(ctx, `UPDATE runs SET state = $2, failure_reason = 'job_error', finished_at = now() WHERE id = $1`, id, state)
		require.NoError(t, err)
		return id
	}
	send := func(f fixture, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		publicidtest.Customer(f.srv).ServeHTTP(w, authedProjectRequest(http.MethodPost, path, body, f.projectID))
		return w
	}
	quota := func(t *testing.T, f fixture, queued int) {
		t.Helper()
		_, err := db.Pool.Exec(ctx, `INSERT INTO project_settings (project_id, max_queued_runs) VALUES ($1, $2)`, f.projectID, queued)
		require.NoError(t, err)
	}
	queued := func(t *testing.T, f fixture) int {
		t.Helper()
		n, err := f.st.CountProjectQueuedRuns(ctx, f.projectID)
		require.NoError(t, err)
		return n
	}

	t.Run("RUNS-182 a replay at the queued quota is refused as a trigger is", func(t *testing.T) {
		f := setup(t)
		quota(t, f, 1)
		original := ended(t, f, "failed")
		require.Equal(t, http.StatusCreated, send(f, "/v2/jobs/"+f.job.ID+"/trigger", `{"payload":{}}`).Code)
		require.Equal(t, http.StatusTooManyRequests, send(f, "/v2/jobs/"+f.job.ID+"/trigger", `{"payload":{}}`).Code)

		w := send(f, "/v2/runs/"+original+"/replay", `{"from":"start"}`)

		assert.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		assert.Equal(t, 1, queued(t, f))
	})

	t.Run("RUNS-182 a bulk replay stops at the queued quota", func(t *testing.T) {
		f := setup(t)
		quota(t, f, 1)
		first, second, third := ended(t, f, "failed"), ended(t, f, "failed"), ended(t, f, "failed")

		send(f, "/v2/runs/bulk-replay", `{"run_ids":["`+first+`","`+second+`","`+third+`"],"from":"start"}`)

		assert.LessOrEqual(t, queued(t, f), 1)
	})

	t.Run("RUNS-182 a dead letter replay at the queued quota is refused", func(t *testing.T) {
		f := setup(t)
		quota(t, f, 1)
		original := ended(t, f, "dead_letter")
		require.Equal(t, http.StatusCreated, send(f, "/v2/jobs/"+f.job.ID+"/trigger", `{"payload":{}}`).Code)

		w := send(f, "/v2/runs/"+original+"/replay", `{"from":"start"}`)

		assert.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		assert.Equal(t, 1, queued(t, f))
	})

	t.Run("RUNS-182 a replay counts against the rate limit of the job", func(t *testing.T) {
		f := setup(t)
		_, err := db.Pool.Exec(ctx, `UPDATE jobs SET rate_limit_max = 2, rate_limit_window_secs = 3600 WHERE id = $1`, f.job.ID)
		require.NoError(t, err)
		original := ended(t, f, "failed")

		require.Equal(t, http.StatusCreated, send(f, "/v2/runs/"+original+"/replay", `{"from":"start"}`).Code)
		w := send(f, "/v2/runs/"+original+"/replay", `{"from":"start"}`)

		assert.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), "job rate limit exceeded")
		assert.NotEmpty(t, w.Header().Get("Retry-After"))
		assert.Equal(t, 1, queued(t, f))
	})

	t.Run("RUNS-182 a bulk dead letter replay starts what fits and leaves the rest in the queue", func(t *testing.T) {
		f := setup(t)
		quota(t, f, 1)
		first, second := ended(t, f, "dead_letter"), ended(t, f, "dead_letter")

		w := send(f, "/v2/runs/bulk-replay", `{"run_ids":["`+first+`","`+second+`"],"from":"start"}`)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var got BulkReplayResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		assert.Equal(t, 1, got.Replayed)
		require.Equal(t, 1, got.Failed, w.Body.String())
		assert.Equal(t, 1, queued(t, f))

		w = send(f, "/v2/runs/"+got.Results[1].RunID+"/replay", `{"from":"start"}`)
		assert.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
	})
}
