//go:build integration

package rest

import (
	"context"
	"errors"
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

// The trigger admission guard runs in a savepoint of the request transaction.
// Its short statement and lock budgets belong to the guard only: SET LOCAL
// outlives RELEASE SAVEPOINT, which would bound every later statement of the
// request.
func TestTriggerLimitGuardKeepsTimeoutsInsideTheGuard(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	st := store.NewWithContextRouting(appRoleScopedPool(t, db))
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  st,
		Queue:  newTriggerLimitPgQueQueue(t, db),
		TxPool: appRoleScopedPool(t, db),
	})
	closeOnCleanup(t, srv)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-guard-timeouts", Name: "guard timeouts"}))
	_, err := db.Pool.Exec(ctx,
		`INSERT INTO project_settings (project_id, max_queued_runs, max_running_runs) VALUES ($1, 100, 100)`, projectID)
	require.NoError(t, err)
	job := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
	job.RateLimitMax, job.RateLimitWindowSecs = 100, 60
	quota := &store.ProjectQuota{ProjectID: projectID, MaxQueuedRuns: 100, MaxExecutingRuns: 100}

	timeouts := func(t *testing.T, ctx context.Context) (statement, lock string) {
		t.Helper()
		tx, ok := store.TxFromContext(ctx)
		require.True(t, ok, "no request transaction")
		require.NoError(t, tx.QueryRow(ctx,
			`SELECT current_setting('statement_timeout'), current_setting('lock_timeout')`).Scan(&statement, &lock))
		return statement, lock
	}

	errGuarded := errors.New("guarded work failed")
	for _, tt := range []struct {
		name    string
		guarded error
	}{
		{name: "REST-180 an admitted trigger leaves the request timeouts as they were"},
		{name: "REST-180 a refused trigger leaves the request timeouts as they were", guarded: errGuarded},
	} {
		t.Run(tt.name, func(t *testing.T) {
			handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				wantStatement, wantLock := timeouts(t, r.Context())

				err := srv.withTriggerLimitGuard(r.Context(), job, quota, func(guardCtx context.Context, _ store.DBTX) error {
					statement, lock := timeouts(t, guardCtx)
					assert.Equal(t, "250ms", statement, "guard statement budget")
					assert.Equal(t, "2500ms", lock, "guard lock budget")
					return tt.guarded
				})
				assert.ErrorIs(t, err, tt.guarded)

				statement, lock := timeouts(t, r.Context())
				assert.Equal(t, wantStatement, statement, "statement_timeout after the guard")
				assert.Equal(t, wantLock, lock, "lock_timeout after the guard")

				// A statement longer than the guard's budget still runs.
				tx, _ := store.TxFromContext(r.Context())
				_, err = tx.Exec(r.Context(), `SELECT pg_sleep(0.4)`)
				assert.NoError(t, err)
				w.WriteHeader(http.StatusNoContent)
			}))

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs/"+job.ID+"/trigger", nil)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req.WithContext(context.WithValue(req.Context(), ctxProjectIDKey, projectID)))
			require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
		})
	}
}
