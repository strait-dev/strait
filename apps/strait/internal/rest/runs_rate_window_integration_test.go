//go:build integration

package rest

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestIntegration_RunsRateLimitWindowSlides(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	st := store.NewWithContextRouting(appRoleScopedPool(t, db))
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:  st,
		Queue:  newTriggerLimitPgQueQueue(t, db),
	})
	closeOnCleanup(t, srv)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	_, err := db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, "rate window project")
	require.NoError(t, err)
	job := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
	job.RateLimitMax = 2
	job.RateLimitWindowSecs = 60
	require.NoError(t, st.UpdateJob(ctx, testutil.AccessProjectScope(job.ProjectID), job))

	reqCtx := context.WithValue(ctx, ctxProjectIDKey, projectID)
	reqCtx = context.WithValue(reqCtx, ctxActorTypeKey, "api_key")
	reqCtx = context.WithValue(reqCtx, ctxActorIDKey, "apikey:test")
	trigger := func() error {
		_, err := srv.handleTriggerJob(reqCtx, &TriggerJobInput{JobID: job.ID, Body: TriggerRequest{Payload: []byte(`{"ok":true}`)}})
		return err
	}
	rateLimited := func(err error) bool {
		var statusErr huma.StatusError
		return errors.As(err, &statusErr) && statusErr.GetStatus() == http.StatusTooManyRequests
	}

	t.Run("RUNS-199 a trigger is accepted again once the oldest run ages out of the window", func(t *testing.T) {
		require.NoError(t, trigger())
		require.NoError(t, trigger())
		require.True(t, rateLimited(trigger()), "the window is full")

		_, err := db.Pool.Exec(ctx, `
			UPDATE runs SET created_at = NOW() - interval '61 seconds'
			WHERE id = (SELECT id FROM runs WHERE definition_id = $1 ORDER BY created_at ASC LIMIT 1)`, job.ID)
		require.NoError(t, err)

		assert.NoError(t, trigger(), "one run left the window, so one slot is free")
		assert.True(t, rateLimited(trigger()), "the slot is used again and the window is full")
	})
}
