//go:build integration

package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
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
	setup := func(t *testing.T, edit func(*testutil.JobOpts)) fixture {
		t.Helper()
		require.NoError(t, db.CleanTables(ctx))
		st := store.NewWithContextRouting(appRoleScopedPool(t, db))
		srv := NewServer(ServerDeps{
			Config: &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
			Store:  st,
			Queue:  newTriggerLimitPgQueQueue(t, db),
		})
		closeOnCleanup(t, srv)
		projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
		_, err := db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, 'replay limit project')`, projectID)
		require.NoError(t, err)
		opts := &testutil.JobOpts{ProjectID: &projectID}
		if edit != nil {
			edit(opts)
		}
		return fixture{srv: srv, st: st, projectID: projectID, job: testutil.MustCreateJob(t, ctx, st, opts)}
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
		f.srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, path, body, f.projectID))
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
		f := setup(t, nil)
		quota(t, f, 1)
		original := ended(t, f, "failed")
		require.Equal(t, http.StatusCreated, send(f, "/v1/jobs/"+f.job.ID+"/trigger", `{"payload":{}}`).Code)
		require.Equal(t, http.StatusTooManyRequests, send(f, "/v1/jobs/"+f.job.ID+"/trigger", `{"payload":{}}`).Code)

		w := send(f, "/v1/runs/"+original+"/replay", `{}`)

		assert.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		assert.Equal(t, 1, queued(t, f))
	})

	t.Run("RUNS-182 a bulk replay stops at the queued quota", func(t *testing.T) {
		f := setup(t, nil)
		quota(t, f, 1)
		first, second, third := ended(t, f, "failed"), ended(t, f, "failed"), ended(t, f, "failed")

		send(f, "/v1/runs/bulk-replay", `{"run_ids":["`+first+`","`+second+`","`+third+`"]}`)

		assert.LessOrEqual(t, queued(t, f), 1)
	})

	t.Run("RUNS-182 a dead letter replay at the queued quota is refused", func(t *testing.T) {
		f := setup(t, nil)
		quota(t, f, 1)
		original := ended(t, f, "dead_letter")
		require.Equal(t, http.StatusCreated, send(f, "/v1/jobs/"+f.job.ID+"/trigger", `{"payload":{}}`).Code)

		w := send(f, "/v1/runs/"+original+"/dlq-replay", `{}`)

		assert.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		assert.Equal(t, 1, queued(t, f))
	})
}
