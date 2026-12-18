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
	"strait/internal/usage"
)

// A project's cron_schedules limit holds on every route that adds a schedule, not only on create.
func TestLimits_CronSchedulesLimitHoldsOnUpdateAndClone(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)

	setup := func(t *testing.T) (srv *Server, st *store.Queries, projectID string) {
		t.Helper()
		require.NoError(t, db.CleanTables(ctx))
		limits, err := usage.ParseLimits(`{"default":{"cron_schedules":1}}`)
		require.NoError(t, err)
		svc, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: db.Pool, Limits: limits})
		require.NoError(t, err)
		st = store.NewWithContextRouting(appRoleScopedPool(t, db))
		srv = NewServer(ServerDeps{
			Config:        &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
			Store:         st,
			Queue:         newTriggerLimitPgQueQueue(t, db),
			ResourceLimit: svc,
		})
		closeOnCleanup(t, srv)
		projectID = testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
		_, err = db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, 'cron limit project')`, projectID)
		require.NoError(t, err)
		return srv, st, projectID
	}
	send := func(srv *Server, method, path, body, projectID string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(method, path, body, projectID))
		return w
	}
	schedules := func(t *testing.T, projectID string) int64 {
		t.Helper()
		n, err := usage.CountResource(ctx, db.Pool, projectID, usage.LimitCronSchedules)
		require.NoError(t, err)
		return n
	}
	pipeline := func(t *testing.T, st *store.Queries, projectID, slug, cron string) *domain.Pipeline {
		t.Helper()
		p := &domain.Pipeline{ProjectID: projectID, Name: slug, Slug: slug, Enabled: true, Cron: cron}
		require.NoError(t, st.CreatePipeline(ctx, p))
		return p
	}

	t.Run("USE-124 a job update that adds a schedule at the limit is refused", func(t *testing.T) {
		srv, st, projectID := setup(t)
		pipeline(t, st, projectID, "scheduled", "0 * * * *")
		job := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})

		w := send(srv, http.MethodPatch, "/v1/jobs/"+job.ID, `{"cron":"0 * * * *"}`, projectID)

		assert.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		assert.EqualValues(t, 1, schedules(t, projectID))
	})

	t.Run("USE-124 a pipeline update that adds a schedule at the limit is refused", func(t *testing.T) {
		srv, st, projectID := setup(t)
		pipeline(t, st, projectID, "scheduled", "0 * * * *")
		other := pipeline(t, st, projectID, "plain", "")

		w := send(srv, http.MethodPatch, "/v1/pipelines/"+other.ID, `{"cron":"0 * * * *"}`, projectID)

		assert.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		assert.EqualValues(t, 1, schedules(t, projectID))
	})

	t.Run("USE-124 an edit at the limit that adds no schedule is accepted", func(t *testing.T) {
		srv, st, projectID := setup(t)
		scheduled := pipeline(t, st, projectID, "scheduled", "0 * * * *")
		plain := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})

		moved := send(srv, http.MethodPatch, "/v1/pipelines/"+scheduled.ID, `{"cron":"30 * * * *"}`, projectID)
		assert.Equal(t, http.StatusOK, moved.Code, moved.Body.String())
		renamed := send(srv, http.MethodPatch, "/v1/jobs/"+plain.ID, `{"name":"renamed"}`, projectID)
		assert.Equal(t, http.StatusOK, renamed.Code, renamed.Body.String())

		// Removing the schedule frees its place.
		removed := send(srv, http.MethodPatch, "/v1/pipelines/"+scheduled.ID, `{"cron":""}`, projectID)
		require.Equal(t, http.StatusOK, removed.Code, removed.Body.String())
		added := send(srv, http.MethodPatch, "/v1/jobs/"+plain.ID, `{"cron":"0 * * * *"}`, projectID)
		assert.Equal(t, http.StatusOK, added.Code, added.Body.String())
		assert.EqualValues(t, 1, schedules(t, projectID))
	})

	t.Run("USE-124 a clone of a scheduled pipeline at the limit is refused", func(t *testing.T) {
		srv, st, projectID := setup(t)
		source := pipeline(t, st, projectID, "scheduled", "0 * * * *")

		w := send(srv, http.MethodPost, "/v1/pipelines/"+source.ID+"/clone", `{"name":"copy"}`, projectID)

		assert.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		assert.EqualValues(t, 1, schedules(t, projectID))
	})
}
