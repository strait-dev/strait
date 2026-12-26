//go:build integration

package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/usage"
)

// TestIntegration_ResourceLimit_SerializesCreates runs creates the way the API does: each
// request holds its own transaction, which the handler's limit check and insert share.
func TestIntegration_ResourceLimit_SerializesCreates(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	limits, err := usage.ParseLimits(`{"default":{"environments":3}}`)
	require.NoError(t, err)
	svc, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: db.Pool, Limits: limits})
	require.NoError(t, err)

	srv := NewServer(ServerDeps{
		Config:        &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:         store.NewWithContextRouting(appRoleScopedPool(t, db)),
		Queue:         newTriggerLimitPgQueQueue(t, db),
		ResourceLimit: svc,
	})
	closeOnCleanup(t, srv)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	_, err = db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, "resource limit project")
	require.NoError(t, err)

	create := func(slug string) error {
		tx, beginErr := db.Pool.Begin(ctx)
		if beginErr != nil {
			return beginErr
		}
		reqCtx := store.ContextWithTx(ctx, tx)
		reqCtx = context.WithValue(reqCtx, ctxProjectIDKey, projectID)
		reqCtx = context.WithValue(reqCtx, ctxActorTypeKey, "api_key")
		reqCtx = context.WithValue(reqCtx, ctxActorIDKey, "apikey:test")
		_, handlerErr := srv.handleCreateEnvironment(reqCtx, &CreateEnvironmentInput{
			Body: CreateEnvironmentRequest{ProjectID: projectID, Name: slug, Slug: slug},
		})
		if handlerErr != nil {
			_ = tx.Rollback(ctx)
			return handlerErr
		}
		return tx.Commit(ctx)
	}

	t.Run("USE-043 two creates at limit minus one: exactly one succeeds", func(t *testing.T) {
		require.NoError(t, create("env-a"))
		require.NoError(t, create("env-b"))

		wg := tasks.New(t)
		var ok, refused atomic.Int64
		for i := range 6 {
			wg.Go(func() {
				createErr := create(fmt.Sprintf("race-%d", i))
				var statusErr huma.StatusError
				switch {
				case createErr == nil:
					ok.Add(1)
				case errors.As(createErr, &statusErr) && statusErr.GetStatus() == http.StatusTooManyRequests:
					refused.Add(1)
				default:
					assert.NoError(t, createErr)
				}
			})
		}
		wg.Wait()

		assert.EqualValues(t, 1, ok.Load())
		assert.EqualValues(t, 5, refused.Load())
		count, countErr := usage.CountResource(ctx, db.Pool, projectID, usage.LimitEnvironments)
		require.NoError(t, countErr)
		assert.EqualValues(t, 3, count)
	})

	t.Run("USE-124 at the limit the next create is refused and writes nothing", func(t *testing.T) {
		createErr := create("env-over")
		var statusErr huma.StatusError
		require.ErrorAs(t, createErr, &statusErr)
		assert.Equal(t, http.StatusTooManyRequests, statusErr.GetStatus())
		count, countErr := usage.CountResource(ctx, db.Pool, projectID, usage.LimitEnvironments)
		require.NoError(t, countErr)
		assert.EqualValues(t, 3, count)
	})
}
